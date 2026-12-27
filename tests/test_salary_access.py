"""Exercise the actual session middleware and user routes, including role transitions."""

from base64 import b64encode
import re
from urllib.parse import urljoin

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from src.redmine import app as web, db, salaries
from src.redmine.user_access import INITIAL_CFO_LOGIN, provision_cfo

LOGIN = {1: INITIAL_CFO_LOGIN, 2: "admin@example.test", 3: "finance@example.test",
         4: "viewer@example.test", 5: "combined@example.test"}


@pytest.fixture
def accounts(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(web.config, "databaseUrl", "test")
    monkeypatch.setattr(web, "_ensureAuthStorage", lambda: None)
    with engine.begin() as conn:
        conn.execute(text("""CREATE TABLE app_users (
            id INTEGER PRIMARY KEY, login TEXT UNIQUE, password_hash TEXT NOT NULL,
            roles TEXT, must_change_password BOOLEAN DEFAULT FALSE, receive_sync_status BOOLEAN DEFAULT FALSE,
            reset_password_token_hash TEXT, reset_password_expires_at TIMESTAMP, dashboard_settings TEXT,
            created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP)
        """))
        roles = ["User,Admin", "User,Admin", "User,Finance", "User", "User,Admin,Finance"]
        conn.execute(text("""INSERT INTO app_users (id,login,password_hash,roles)
            VALUES (:id,:login,:password,:roles)"""),
            [{"id": uid, "login": login, "password": web._hashPassword("demo"), "roles": roles[uid-1]}
             for uid, login in LOGIN.items()])
        provision_cfo(conn)
    yield engine
    engine.dispose()


def browser(uid=None):
    client = TestClient(web.app, base_url="https://testserver", follow_redirects=False)
    if uid:
        assert client.post("/api/auth/login", json={"login": LOGIN[uid], "password": "demo"}).status_code == 200
    return client


def change(client, uid, roles, **extra):
    return client.put(f"/api/admin/users/{uid}", json={"login": LOGIN[uid], "roles": roles, **extra})


def post_file(client, data=b"invalid", **headers):
    return client.put("/api/salaries/years/2027", content=data, headers={"Content-Type": "application/octet-stream", **headers})


def test_initial_cfo_exact_match_and_no_regrant(accounts):
    assert [u["login"] for u in db.listUsers() if "CFO" in u["roles"]] == [INITIAL_CFO_LOGIN]
    with accounts.begin() as conn:
        conn.execute(text("UPDATE app_users SET roles='Admin', login='renamed@example.test' WHERE id=1"))
        conn.execute(text("UPDATE app_users SET login=:owner WHERE id=2"), {"owner": INITIAL_CFO_LOGIN})
        provision_cfo(conn)
    assert all("CFO" not in u["roles"] for u in db.listUsers())


def test_authentication_and_role_matrix(accounts):
    anonymous = browser()
    team_costs = "/api/year-model/team-costs?year=2027"
    assert anonymous.get(team_costs).status_code == 401
    assert anonymous.put(team_costs, json={}).status_code == 401
    response = anonymous.get("/salaries?year=2027")
    assert response.status_code == 303 and response.headers["location"].startswith("/login")
    assert anonymous.get("/api/salaries/access").status_code == 401
    assert anonymous.get("/api/salaries/years/2027").status_code == 401
    assert post_file(anonymous).status_code == 401
    for uid in (2, 3, 4, 5):
        client = browser(uid)
        assert client.get("/salaries").status_code == 403
        assert client.get("/api/salaries/access").status_code == 403
        assert client.get(team_costs).status_code == 403
        assert client.put(team_costs, json={}).status_code == 403
        assert client.get("/api/salaries/years/2027").status_code == 403
        assert post_file(client).status_code == 403
        model = client.get("/year-model")
        assert model.status_code == (403 if uid == 4 else 200)
        assert "/salaries" not in model.text and "salaryUpload" not in model.text
    owner = browser(1)
    model = owner.get("/year-model").text
    assert model.index('id="salaryUpload"') < model.index("Загрузка з/п") < model.index("+ Направление") < model.index("В Excel")
    assert "% отклон." in model
    response = owner.get("/salaries?year=2027")
    assert response.status_code == 200 and 'value="2027"' in response.text
    assert "no-store" in response.headers["cache-control"]
    assert owner.get("/api/salaries/access").status_code == 200
    assert owner.get(team_costs).json() == {"owner": 1, "year": 2027, "teams": []}
    assert owner.put(team_costs, json={}, headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403
    assert owner.put(team_costs, json={}, headers={"Origin": "https://other.example.test"}).status_code == 403
    assert post_file(owner, origin="https://other.example.test").status_code == 403
    assert post_file(owner, **{"Sec-Fetch-Site": "cross-site"}).status_code == 403
    assert owner.get("/logout").status_code == 303
    assert post_file(owner).status_code == 401


def test_payroll_imports_are_versioned_together(accounts):
    client = browser(1)
    page = client.get("/salaries?year=2027")
    root = salaries.ASSET_ROOT
    assert f'href="{root}/salaries.css"' in page.text
    assert f'src="{root}/payroll-start.js"' in page.text
    assert 'id="retry" href="/salaries?year=2027"' in page.text
    assert "Проверяем доступ" not in page.text
    assert client.get(f"{root}/salaries.css").headers["content-type"].startswith("text/css")
    assert client.get(f"{root}/salaries.html").status_code == 404
    # Follow the entry point, dynamic import and all static ES imports.
    pending = {f"{root}/payroll-start.js"}
    seen = set()
    while pending:
        path = pending.pop()
        assert path.startswith(root + "/")
        response = client.get(path)
        assert response.status_code == 200
        assert response.headers["content-type"].startswith("text/javascript")
        assert "immutable" in response.headers["cache-control"]
        seen.add(path)
        for spec in re.findall(r'(?:from\s+|import\()["\x27]([^"\x27]+)', response.text):
            target = urljoin(path, spec)
            if target not in seen:
                pending.add(target)
    assert {f"{root}/{name}" for name in salaries._ASSETS if name.endswith(".js")} == seen
    changed = salaries._ASSETS.copy()
    changed["payroll-tables.js"] += b"// changed"
    assert salaries._asset_root(changed) != root


def test_admin_without_cfo_cannot_assign_or_take_over(accounts):
    admin = browser(2)
    guide = admin.get("/admin/users").text
    assert "Какие формы доступны каждой роли" in guide
    assert "сравнение срезов</td><td>—</td><td>Да</td><td>Да</td><td>Да</td>" in guide
    assert "<tr><td>Загрузка и просмотр зарплат сотрудников</td><td>—</td><td>—</td><td>—</td><td>Да</td></tr>" in guide
    assert ".role-guide .salary" not in guide
    assert 'value="CFO" class="role-checkbox" disabled' in guide
    assert "const canManageCfo = false" in guide
    assert admin.post("/api/admin/users", json={
        "login": "new@example.test", "roles": ["CFO"], "password": "demo"}).status_code == 403
    assert change(admin, 2, ["CFO", "Admin"]).status_code == 403
    assert change(admin, 3, ["CFO", "Finance"]).status_code == 403
    assert change(admin, 1, ["Admin"], password="replaced").status_code == 403
    assert change(admin, 1, ["Admin"], login="other@example.test").status_code == 403
    assert admin.delete("/api/admin/users/1").status_code == 403
    assert change(admin, 3, ["Finance", "User"]).status_code == 200
    assert db.getUserByLogin("new@example.test") is None
    assert browser(1).get("/salaries").status_code == 200
    assert admin.post("/api/admin/users", headers={"origin": "https://other.example.test"},
                      json={"login": "test@example.test", "password": "demo"}).status_code == 403


def test_grant_revoke_and_session_binding(accounts):
    owner = browser(1)
    old = browser(4)
    guide = owner.get("/admin/users").text
    assert 'value="CFO" class="role-checkbox">' in guide
    assert change(owner, 1, ["Admin"]).status_code == 403
    assert change(owner, 4, ["CFO"]).status_code == 200
    assert old.get("/api/salaries/access").status_code == 401
    cfo = browser(4)
    assert cfo.get("/salaries").status_code == 200
    assert cfo.get("/year-model").status_code == 200
    assert cfo.get("/Bitrix").status_code == 200
    assert cfo.get("/admin/users").status_code == 403
    assert change(cfo, 3, ["CFO"]).status_code == 403
    assert change(owner, 4, ["User"]).status_code == 200
    assert post_file(cfo).status_code == 401
    regular = browser(4)
    assert regular.get("/salaries").status_code == 403
    assert regular.get("/Bitrix").status_code == 403
    before = browser(1)
    assert owner.post("/api/auth/change-password", json={"new_password": "updated-demo"}).status_code == 200
    assert before.get("/api/salaries/access").status_code == 401
    assert owner.get("/api/salaries/access").status_code == 200


def test_privileged_provisioning_does_not_follow_login_or_password_reset(accounts):
    owner = browser(1)
    db.storeUserPasswordResetToken(4, web._hashResetToken("example"), "2099-01-01")
    assert change(owner, 4, ["CFO"]).status_code == 200
    assert browser().post("/api/auth/reset-password", json={"token": "example", "new_password": "other"}).status_code == 400
    assert owner.post("/api/admin/users", json={
        "login": "new@example.test", "roles": ["CFO"], "password": "test-only", "must_change_password": True
    }).status_code == 200
    new = browser()
    assert new.post("/api/auth/login", json={"login": "new@example.test", "password": "test-only"}).status_code == 200
    assert new.get("/salaries").headers["location"] == "/change-password"
    assert post_file(new).status_code == 403
    assert new.post("/api/auth/change-password", json={"new_password": "new-example"}).status_code == 200
    assert new.get("/salaries").status_code == 200


def test_cfo_can_transfer_responsibility_without_regrant_on_restart(accounts):
    owner = browser(1)
    assert change(owner, 2, ["Admin", "CFO"]).status_code == 200
    assert change(owner, 1, ["Admin"]).status_code == 200
    with accounts.begin() as conn:
        provision_cfo(conn)
    assert browser(1).get("/salaries").status_code == 403
    assert browser(2).get("/salaries").status_code == 200


def payload(owner=1, revision=0):
    def binary(length):
        return b64encode(b"a" * length).decode("ascii")

    return {"owner": owner, "revision": revision, "keyId": binary(32), "action": "save",
            "months": {"2": {"iv": binary(12), "wrappedKey": binary(40), "ciphertext": binary(80)}}}


def test_server_accepts_only_envelopes(accounts):
    owner = browser(1)
    page = owner.get("/salaries")
    assert "connect-src 'self'" in page.headers["content-security-policy"]
    assert owner.post("/api/salaries/preview", content=b"test").status_code == 404
    assert post_file(owner).status_code == 415
    url = "/api/salaries/years/2027"
    assert owner.get("/api/salaries/years/2222").status_code == 422
    assert owner.get(url).json() == {"owner": 1, "year": 2027, "revision": 0, "keyId": None, "months": {}}
    naive = payload()
    naive["months"]["2"]["name"] = "private-example"
    for body in (naive, {"employees": ["private-example"]}, dict(payload(), action="delete_year"),
                 dict(payload(), months={}), dict(payload(), months={"13": payload()["months"]["2"]}),
                 dict(payload(), keyId="invalid"), dict(payload(), revision=False)):
        response = owner.put(url, json=body)
        assert response.status_code == 422 and "private-example" not in response.text
    assert owner.put(url, json=payload(4)).status_code == 403
    assert owner.get(url).json()["revision"] == 0


def test_month_removal_requires_exact_explicit_selection_and_current_revision(accounts):
    owner = browser(1)
    url = "/api/salaries/years/2027"
    initial = payload()
    envelope = initial["months"]["2"]
    initial["months"].update({"1": envelope, "12": envelope})
    assert owner.put(url, json=initial).json() == {"revision": 1}
    request = dict(payload(revision=1), action="delete_months", deleted=["1", "12"])
    for invalid in ([], ["1", "1"], ["1", "2"], ["13"], [1], "1"):
        assert owner.put(url, json=dict(request, deleted=invalid)).status_code == 422
    assert owner.put(url, json=dict(request, deleted=["1"])).status_code == 409
    assert owner.put(url, json=dict(request, deleted=["1", "3", "12"])).status_code == 409
    assert owner.get(url).json()["months"] == initial["months"]
    assert owner.put(url, json=request).json() == {"revision": 2}
    assert owner.get(url).json()["months"] == {"2": envelope}
    assert owner.put(url, json=request).status_code == 409
    last = dict(request, revision=2, deleted=["2"], months={})
    assert owner.put(url, json=last).json() == {"revision": 3}
    assert owner.get(url).json()["months"] == {}


def test_private_storage_conflicts_and_year_deletion(accounts):
    owner = browser(1)
    url = "/api/salaries/years/2027"
    other = "/api/salaries/years/2028"
    assert owner.put(url, json=payload()).json() == {"revision": 1}
    response = owner.get(url)
    assert response.json()["months"] == payload()["months"]
    assert "no-store" in response.headers["cache-control"]
    assert owner.put(url, json=payload()).status_code == 409
    wrong_key = b64encode(b"b" * 32).decode()
    assert owner.put(other, json=dict(payload(), keyId=wrong_key)).status_code == 409
    assert owner.put(other, json=payload()).status_code == 200
    assert owner.put(url, json=dict(payload(revision=1), months={"3": payload()["months"]["2"]})).status_code == 409
    assert change(owner, 4, ["CFO"]).status_code == 200
    colleague = browser(4)
    assert colleague.get(url).json()["months"] == {}
    assert colleague.put(url, json=payload()).status_code == 403
    assert colleague.put(url, json=payload(4)).status_code == 200
    assert owner.put(url, json=dict(payload(revision=1), action="delete_year", months={})).json() == {"revision": 2}
    assert owner.get(url).json()["months"] == {}
    assert owner.get(other).json()["months"] == payload()["months"]
    assert colleague.get(url).json()["months"] == payload()["months"]
    assert owner.put(url, json=payload(revision=1)).status_code == 409
    with accounts.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM salary_audit WHERE action = 'delete_year'")).scalar() == 1
        assert conn.execute(text("SELECT key_id FROM salary_encrypted_years WHERE owner = 1 AND year = 2027")).scalar() is None
