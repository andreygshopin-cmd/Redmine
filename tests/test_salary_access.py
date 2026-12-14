"""Exercise the actual session middleware and user routes, including role transitions."""

from io import BytesIO

import pytest
from fastapi.testclient import TestClient
from openpyxl import Workbook
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from src.redmine import app as web, db
from src.redmine.salaries import XLSX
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
    return client.post("/api/salaries/preview", content=data, headers={"Content-Type": XLSX, **headers})


def test_initial_cfo_exact_match_and_no_regrant(accounts):
    assert [u["login"] for u in db.listUsers() if "CFO" in u["roles"]] == [INITIAL_CFO_LOGIN]
    with accounts.begin() as conn:
        conn.execute(text("UPDATE app_users SET roles='Admin', login='renamed@example.test' WHERE id=1"))
        conn.execute(text("UPDATE app_users SET login=:owner WHERE id=2"), {"owner": INITIAL_CFO_LOGIN})
        provision_cfo(conn)
    assert all("CFO" not in u["roles"] for u in db.listUsers())


def test_authentication_and_role_matrix(accounts):
    anonymous = browser()
    response = anonymous.get("/salaries?year=2027")
    assert response.status_code == 303 and response.headers["location"].startswith("/login")
    assert anonymous.get("/api/salaries/access").status_code == 401
    assert post_file(anonymous).status_code == 401
    for uid in (2, 3, 4, 5):
        client = browser(uid)
        assert client.get("/salaries").status_code == 403
        assert client.get("/api/salaries/access").status_code == 403
        assert post_file(client).status_code == 403
        model = client.get("/year-model")
        assert model.status_code == (403 if uid == 4 else 200)
        assert "/salaries" not in model.text and "salaryUpload" not in model.text
    owner = browser(1)
    model = owner.get("/year-model").text
    assert model.index("+ Направление") < model.index('id="salaryUpload"') < model.index("В Excel")
    assert "% отклон." in model
    response = owner.get("/salaries?year=2027")
    assert response.status_code == 200 and 'value="2027"' in response.text
    assert "no-store" in response.headers["cache-control"]
    assert owner.get("/api/salaries/access").status_code == 200
    assert post_file(owner, origin="https://other.example.test").status_code == 403
    assert post_file(owner, **{"Sec-Fetch-Site": "cross-site"}).status_code == 403
    assert owner.get("/logout").status_code == 303
    assert post_file(owner).status_code == 401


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


def test_workbook_preview_has_no_fixed_columns_or_persisted_data(accounts):
    owner = browser(1)
    book = Workbook()
    book.active.sheet_state = "hidden"
    sheet = book.create_sheet("Example")
    sheet.append(["Name", "Month", "Custom", "Other"])
    sheet.append(["<example>", 1, 1200.15, "=1+1"])
    content = BytesIO()
    book.save(content)
    response = post_file(owner, content.getvalue())
    assert response.status_code == 200 and "no-store" in response.headers["cache-control"]
    assert response.json() == {"sheet": "Example", "columns": ["A", "B", "C", "D"],
                               "rows": [["Name", "Month", "Custom", "Other"], ["<example>", "1", "1200,15"]]}
    assert "<example>" not in owner.get("/salaries").text
    assert "1200,15" not in owner.get("/api/year-model?year=2027").text
    broken = post_file(owner, b"private-example")
    assert broken.status_code == 422 and "private-example" not in broken.text
    assert post_file(owner, b"x" * (5 * 1024 * 1024 + 1)).status_code == 413
    assert owner.post("/api/salaries/preview", json={"file": "example"}).status_code == 415
