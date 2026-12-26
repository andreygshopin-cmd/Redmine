from datetime import UTC, datetime

from sqlalchemy import create_engine, select, text

from src.redmine import cost_centers, db, year_model_store as store
from tests.test_year_model import create_center, environment, sample_import, snapshot


API = "/api/year-model/cost-centers"
LINKS = "/api/year-model/redmine/centers"


def test_old_schema_backfill_keeps_history_and_costs_and_is_idempotent(monkeypatch):
    engine = create_engine("sqlite://")
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(store, "_ready_engine", None)
    with engine.begin() as conn:
        store.metadata.create_all(conn)
        conn.execute(text("CREATE TABLE year_model_project_centers (project_key VARCHAR(512) PRIMARY KEY, "
                          "project VARCHAR(255) NOT NULL, center VARCHAR(255) NOT NULL)"))
        conn.execute(text("INSERT INTO year_model_project_centers VALUES "
                          "('a', 'A', 'КОТ'), ('b', 'B', 'кот'), ('c', 'C', 'Разработка')"))
        now = datetime.now(UTC)
        direction = store._create(conn, 2027, "direction", {"name": "D"}, "test", now)
        ids = [store._create(conn, 2027, "team", {"name": name, "direction_id": direction, "monthly_cost": "-2"},
                            "test", now) for name in ("кот", "Без проекта")]
    for _ in range(2):
        store._ready_engine = None
        catalog = {item["name"]: item for item in store.list_cost_centers()}
        assert set(catalog) == {"КОТ", "Разработка", "Без проекта"}
        assert catalog["КОТ"]["projects"] == 2 and catalog["КОТ"]["teams"] == 1
        assert catalog["Без проекта"]["teams"] == 1
        with engine.connect() as conn:
            links = dict(conn.execute(select(cost_centers.projects.c.project, cost_centers.projects.c.center_id)).all())
            assert links["A"] == links["B"] == catalog["КОТ"]["id"]
            teams = [t for t in store.snapshot(conn, 2027) if t["id"] in ids]
            assert len(teams) == 2
            for team in teams:
                assert team["revision"] == 2 and team["monthly_cost"] == "-2"
                assert team["center_id"] == catalog[team["name"]]["id"]
            old = conn.scalar(select(store.versions.c.data).where(
                store.versions.c.entity_id == ids[0], store.versions.c.revision == 1))
            assert old["name"] == "кот" and "center_id" not in old


def test_shared_rename_all_plans_and_project_references(environment):
    client, _, _ = environment
    assert client.post("/api/year-model/import", json={**sample_import(), "year": 2028}).status_code == 200
    items = client.get(API).json()["items"]
    assert len(items) == 3
    center = next(c for c in items if c["name"] == "Team 0")
    assert center["teams"] == 2
    key = center["id"]
    url = API+"/"+key
    assert client.put(LINKS, json={"items": [{"project": "A", "center_id": key}]}).status_code == 200
    assert client.delete(url).status_code == 422
    assert client.put(url, json={"name": "Накладные и АХЧ"}).status_code == 422
    assert client.put(url, json={"name": "TEAM   1"}).status_code == 422
    assert client.put(url, json={"name": "Группа", "expected_name": "Team 0"}).status_code == 200
    assert client.put(url, json={"name": "Другое", "expected_name": "Team 0"}).status_code == 409
    assert client.get(LINKS).json()["items"] == [{"project": "A", "product": None, "center": "Группа", "center_id": key}]
    for year in (2027, 2028):
        team = next(t for t in snapshot(client, year=year)["items"] if t.get("center_id") == key)
        assert team["name"] == "Группа" and team["monthly_cost"] == "-2"
        history = client.get(f'/api/year-model/items/{team["id"]}/history').json()["versions"]
        assert [v["name"] for v in history] == ["Группа", "Team 0"]
        assert history[0]["monthly_costs"] == history[1]["monthly_costs"]


def test_project_import_confirmation_and_rollback(environment):
    client, _, _ = environment
    a = {"project": "A", "center": "Новый центр"}
    b = {"project": "B", "center": "новый  ЦЕНТР"}
    assert client.put(LINKS, json={"items": [a]}).status_code == 422
    assert client.put(LINKS, json={"items": [a], "create_missing": True, "only_unassigned": True}).status_code == 422
    assert client.put(LINKS, json={"items": [a, {**a, "center": "Другой"}], "create_missing": True}).status_code == 422
    assert len(client.get(API).json()["items"]) == 3
    assert client.put(LINKS, json={"items": [a, b], "create_missing": True}).json() == {"saved": 2}
    added = next(i for i in client.get(API).json()["items"] if i["name"] == a["center"])
    assert added["projects"] == 2 and added["teams"] == 0
    assert client.delete(API+"/"+added["id"]).status_code == 422
    assert client.put(LINKS, json={"items": [{"project": "A", "center_id": "bad"}]}).status_code == 422
    assert {i["center_id"] for i in client.get(LINKS).json()["items"]} == {added["id"]}


def test_center_links_match_counts_and_use_only_current_records(environment):
    client, user, _ = environment
    assert client.post("/api/year-model/import", json={**sample_import(), "year": 2028}).status_code == 200
    team = next(i for i in snapshot(client)["items"] if i["name"] == "Team 0")
    key = team["center_id"]
    url = API+"/"+key
    assert client.get(url+"/projects").json() == {"name": "Team 0", "items": []}
    assert client.put(LINKS, json={"items": [{"project": project, "center_id": key}
                                           for project in ("Янтарь", "Альфа")]}).status_code == 200
    assert client.put(url, json={"name": "Новая команда"}).status_code == 200
    center = next(c for c in client.get(API).json()["items"] if c["id"] == key)
    projects = client.get(url+"/projects").json()
    assert projects["items"] == [{"product": None, "project": "Альфа"}, {"product": None, "project": "Янтарь"}]
    assert len(projects["items"]) == center["projects"]
    teams = client.get(url+"/teams").json()
    assert teams["name"] == projects["name"] == "Новая команда"
    assert len(teams["items"]) == center["teams"]
    assert teams["items"] == [{"year": year, "direction": "Alpha", "team": "Новая команда"}
                              for year in (2028, 2027)]
    deleted = client.request("DELETE", "/api/year-model/items/"+team["id"],
                             json={"year": 2027, "kind": "team", "revision": 2, "data": {}})
    assert deleted.status_code == 200
    assert client.get(url+"/teams").json()["items"] == teams["items"][:1]
    assert client.get(API+"/unknown/teams").status_code == 404
    assert client.get(url+"/other").status_code == 422
    user["roles"] = []
    assert client.get(url+"/projects").status_code == client.get(url+"/teams").status_code == 403


def test_team_selection_and_access(environment):
    client, user, _ = environment
    page = client.get("/year-model/redmine/centers").text
    assert "<h1>Привязка проектов Redmine к центрам затрат</h1>" in page
    assert 'href="/year-model/cost-centers"' in page
    assert "<h1>Центры затрат</h1>" in client.get("/year-model/cost-centers").text
    key = create_center(client, "Новый центр")
    assert client.post(API, json={"name": " новый  ЦЕНТР "}).status_code == 422
    assert client.delete(API+"/"+key).status_code == 200
    direction = snapshot(client)["directions"][0]["id"]
    for data in ({"name": "Неизвестный"}, {"name": "Team 1", "center_id": key}):
        response = client.post("/api/year-model/items", json={"year": 2027, "kind": "team",
                               "data": {**data, "direction_id": direction}})
        assert response.status_code == 422
    assert client.delete(API+"/"+client.get(API).json()["items"][0]["id"]).status_code == 422
    assert client.post(API, json={"name": "A"}, headers={"Origin": "https://other.test"}).status_code == 403
    user["must_change_password"] = True
    assert client.post(API, json={"name": "A"}).status_code == 403
    user["roles"] = []
    for endpoint in (API, "/year-model/cost-centers"):
        assert client.get(endpoint).status_code == 403
