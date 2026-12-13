from datetime import UTC, datetime
from io import BytesIO

import pytest
from openpyxl import load_workbook
from sqlalchemy import delete, select, update

from src.redmine import year_model_store as store
from tests.test_year_model import environment, snapshot


TRANSFER_NAMES = {"Сотрудники с других направлений", "Отдали другим направлениям"}
COMPANY_NAMES = TRANSFER_NAMES | {"Накладные", "АЧХ", "Распределяем по другим направлениям"}


def edit_cost(client, direction_id, name, amount, month=1, copy_forward=True):
    item = next(item for item in snapshot(client)["items"]
                if item.get("direction_id") == direction_id and item["name"] == name)
    return client.put(f'/api/year-model/items/{item["id"]}', json={
        "year": 2027, "kind": "team", "revision": item["revision"], "data": {
            "name": name, "direction_id": direction_id, "monthly_cost": amount,
            "cost_month": month, "copy_forward": copy_forward,
        }})


def test_existing_and_new_directions_have_exact_required_rows(environment):
    client, _, _ = environment
    for direction in snapshot(client)["directions"]:
        defaults = [team for team in direction["teams"] if team.get("team_role")]
        assert {team["name"] for team in defaults} == (COMPANY_NAMES if direction["company"] else TRANSFER_NAMES)
        assert all(team["monthly_costs"] == [0] * 12 for team in defaults)
    response = client.post("/api/year-model/items", json={"year": 2028, "kind": "direction", "data": {"name": "New"}})
    assert response.status_code == 200
    data = snapshot(client, year=2028)
    assert len(data["directions"]) == 2
    assert {team["name"] for team in data["directions"][0]["teams"]} == TRANSFER_NAMES
    assert {team["name"] for team in data["directions"][1]["teams"]} == COMPANY_NAMES
    assert all(item["name"] != "Накладные и АХЧ" for item in data["items"])


def test_backfill_preserves_existing_named_row_history_and_amounts(environment):
    client, _, engine = environment
    original = snapshot(client)
    defaults = [item for item in original["items"] if item.get("team_role")]
    keep = next(item for item in defaults if item["team_role"] == "staff_received")
    remove_ids = [item["id"] for item in defaults if item["id"] != keep["id"]]
    with engine.begin() as conn:
        conn.execute(delete(store.versions).where(store.versions.c.entity_id.in_(remove_ids)))
        conn.execute(delete(store.entities).where(store.entities.c.id.in_(remove_ids)))
        data = conn.execute(select(store.versions.c.data).where(store.versions.c.entity_id == keep["id"])).scalar_one()
        data.pop("team_role")
        data.update(monthly_cost="-0.25", monthly_costs=["-0.25"] * 12, note="Keep this comment", attention=True)
        conn.execute(update(store.versions).where(store.versions.c.entity_id == keep["id"]).values(data=data))
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 1, 1, tzinfo=UTC)))
    historical = snapshot(client, as_of="2026-01-02")
    store._ready_engine = None
    migrated = snapshot(client)
    assert len(migrated["items"]) == 20
    adopted = next(item for item in migrated["items"] if item["id"] == keep["id"])
    assert adopted["monthly_costs"] == ["-0.25"] * 12
    assert adopted["note"] == "Keep this comment" and adopted["attention"]
    assert adopted["revision"] == 2 and adopted["team_role"] == "staff_received"
    assert snapshot(client, as_of="2026-01-02") == historical
    store._ready_engine = None
    repeated = snapshot(client)
    assert repeated == migrated
    assert len(client.get(f'/api/year-model/items/{keep["id"]}/history').json()["versions"]) == 2


def test_distribution_recalculates_each_month_with_opposite_sign_and_exports(environment):
    client, _, engine = environment
    company = snapshot(client)["directions"][-1]
    assert edit_cost(client, company["id"], "Накладные", "-0,123456").status_code == 200
    assert edit_cost(client, company["id"], "АЧХ", "-0,234567").status_code == 200
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 1, 1, tzinfo=UTC)))
    assert edit_cost(client, company["id"], "Накладные", "-0,5", month=7).status_code == 200
    current = snapshot(client)["directions"][-1]
    rows = {team["name"]: team for team in current["teams"]}
    distributed = rows["Распределяем по другим направлениям"]
    assert distributed["calculated"] is True
    assert distributed["monthly_costs"] == [0.358023] * 6 + [0.734567] * 6
    assert distributed["annual_cost"] == 6.55554
    assert sum(rows[name]["annual_cost"] for name in ["Накладные", "АЧХ", "Распределяем по другим направлениям"]) == pytest.approx(0)
    assert current["monthly_costs"] == [-6] * 12
    assert current["summary"]["costs"] == [-80, 0, 0]
    old = snapshot(client, as_of="2026-01-02")["directions"][-1]
    assert next(team for team in old["teams"] if team["calculated"])["monthly_costs"] == [0.358023] * 12
    filtered = snapshot(client, confidence="", without_crm=True)["directions"][-1]
    assert next(team for team in filtered["teams"] if team["calculated"])["monthly_costs"] == distributed["monthly_costs"]
    book = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))
    exported = next(row for row in book["Команды"].values if row[1] == "Распределяем по другим направлениям")
    assert list(exported[2:14]) == distributed["monthly_costs"]
    assert exported[14] == distributed["annual_cost"]


@pytest.mark.parametrize("change", [
    {"monthly_cost": "1"}, {"monthly_costs": ["1"] * 12}, {"cost_month": 2},
    {"team_role": "staff_given"}, {"name": "Renamed"},
])
def test_distribution_cannot_be_overridden_through_api(environment, change):
    client, _, _ = environment
    item = next(item for item in snapshot(client)["items"] if item.get("team_role") == "overhead_distribution")
    payload = {"year": 2027, "kind": "team", "revision": item["revision"],
               "data": {"name": item["name"], "direction_id": item["direction_id"], **change}}
    path = f'/api/year-model/items/{item["id"]}'
    assert client.put(path, json=payload).status_code == 422
    assert client.request("DELETE", path, json=payload).status_code == 422
    assert len(client.get(path + "/history").json()["versions"]) == 1


def test_transfer_rows_allow_signed_month_costs_and_consolidate_once(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    assert edit_cost(client, alpha["id"], "Отдали другим направлениям", "1,5", month=4).status_code == 200
    assert edit_cost(client, company["id"], "Сотрудники с других направлений", "-1,5", month=4).status_code == 200
    after = snapshot(client)["directions"]
    assert after[0]["monthly_costs"] == [-5] * 3 + [-3.5] * 9
    assert after[-1]["monthly_costs"] == [-6] * 12
    assert after[-1]["summary"]["costs"] == company["summary"]["costs"]
    assert edit_cost(client, beta["id"], "Отдали другим направлениям", "0,3", month=8, copy_forward=False).status_code == 200
    beta_row = next(team for team in snapshot(client)["directions"][1]["teams"] if team["name"] == "Отдали другим направлениям")
    assert beta_row["monthly_costs"] == [0] * 7 + [0.3] + [0] * 4
    assert edit_cost(client, company["id"], "Накладные", "0,3").status_code == 422


def test_empty_direction_can_be_removed_with_default_rows_but_nonempty_cannot(environment):
    client, _, _ = environment
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": "direction", "data": {"name": "Temporary"}})
    direction_id = response.json()["id"]
    payload = {"year": 2027, "kind": "direction", "revision": 1, "data": {}}
    assert edit_cost(client, direction_id, "Сотрудники с других направлений", "-1").status_code == 200
    assert client.request("DELETE", f"/api/year-model/items/{direction_id}", json=payload).status_code == 422
    assert edit_cost(client, direction_id, "Сотрудники с других направлений", "0").status_code == 200
    assert client.request("DELETE", f"/api/year-model/items/{direction_id}", json=payload).status_code == 200
    assert all(item["id"] != direction_id and item.get("direction_id") != direction_id for item in snapshot(client)["items"])
    store._ready_engine = None
    assert all(item.get("direction_id") != direction_id for item in snapshot(client)["items"])
