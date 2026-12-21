from datetime import UTC, datetime
from itertools import combinations

import pytest
from sqlalchemy import update

from src.redmine import year_model_store as store
from tests.test_year_model import environment, snapshot


SAVE = "/api/year-model/save-plan"
IMPORT = "/api/year-model/import"
KINDS = ["direction", "team", "topic", "decision"]


def save(client, **options):
    payload = {"year": 2027, "target_year": 2026, "as_of": snapshot(client)["today"], "kinds": KINDS}
    return client.post(SAVE, json={**payload, **options})


def change(client, row, **fields):
    payload = {"kind": row["kind"], "year": row["year"], "revision": row["revision"], "data": {**row, **fields}}
    response = client.put("/api/year-model/items/" + row["id"], json=payload)
    assert response.status_code == 200, response.text


def test_plan_download_round_trip_keeps_company_teams_dates_and_notes(environment):
    client, _, _ = environment
    alpha, _, company = snapshot(client)["directions"]
    change(client, company, target="41", attention=True, note="Компания 2027")
    transfer = next(t for t in alpha["teams"] if t.get("team_role") == "staff_given")
    change(client, transfer, monthly_costs=["1.123456"] * 12, previous_year_cost="1", next_year_cost="-3")
    overhead = next(t for t in company["teams"] if t.get("team_role") == "company_overhead")
    change(client, overhead, monthly_costs=["-1.3"] * 12, note="Общие расходы")
    change(client, alpha["events"][0], expected_date="2027-03-15", date_precision="day",
           amount="0.12345678", note="- Deal: Beta.Topic 3\nTODO: проверить 2027", attention=True)
    change(client, alpha["events"][1], expected_date="2028-02-29", date_precision="day", confidence="none")
    change(client, company["events"][0], adjust_revenue=True, expected_date="2026-03-01")
    before = snapshot(client)
    response = save(client)
    assert response.status_code == 200, response.text
    assert 'filename="plan-2026-from-2027.json"' in response.headers["content-disposition"]
    assert "no-store" in response.headers["cache-control"]
    assert not snapshot(client, year=2026)["items"]
    assert not any(key in response.text for key in ('"actor"', '"recorded_at"', '"revision"', '"direction_id"'))
    payload = response.json()
    assert payload["year"] == 2026
    imported = client.post(IMPORT, json=payload)
    assert imported.status_code == 200, imported.text
    after = snapshot(client, year=2026)
    assert len(before["items"]) == len(after["items"])
    assert not {r["id"] for r in before["items"]}.intersection(r["id"] for r in after["items"])
    assert all(r["revision"] == 1 for r in after["items"])
    assert [d["summary"] for d in after["directions"]] == [d["summary"] for d in before["directions"]]
    saved = {r["name"]: r for r in after["items"]}
    assert saved["Компания"]["company"] and saved["Компания"]["target"] == "41"
    assert saved["Компания"]["note"] == "Компания 2027" and saved["Компания"]["attention"]
    assert saved["Topic 0"]["expected_date"] == "2026-03-15"
    assert saved["Topic 0"]["date_precision"] == "day" and saved["Topic 0"]["attention"]
    assert saved["Topic 0"]["note"] == "- Deal: Beta.Topic 3\nTODO: проверить 2027"
    assert saved["Topic 0"]["amount"] == "0.12345678"
    assert saved["Topic 1"]["expected_date"] == "2027-02-28" and saved["Topic 1"]["confidence"] == "none"
    assert saved["Example decision"]["expected_date"] == "2025-03-01"
    assert saved["Example decision"]["adjust_revenue"]
    assert saved["Example decision"]["direction_id"] == saved["Компания"]["id"]
    team = next(r for r in after["items"] if r.get("team_role") == "staff_given" and r["direction_id"] == saved["Alpha"]["id"])
    assert team["monthly_costs"] == ["1.123456"] * 12
    assert team["previous_year_cost"] == "1" and team["next_year_cost"] == "-3"
    assert client.post(IMPORT, json=payload).json()["already_imported"]
    assert snapshot(client, year=2026)["items"] == after["items"]
    assert snapshot(client)["items"] == before["items"]


@pytest.mark.parametrize("kinds", [list(c) for size in range(1, 5) for c in combinations(KINDS, size)])
def test_selected_sections_import_with_required_parent_directions(environment, kinds):
    client, _, _ = environment
    response = save(client, kinds=kinds, shift_dates=False)
    assert response.status_code == 200
    loaded = client.post(IMPORT, json=response.json())
    assert loaded.status_code == 200, loaded.text
    result = snapshot(client, year=2026)
    directions = result["directions"]
    assert len(directions) == (1 if kinds == ["decision"] else 3)
    assert sum(float(d["target"]) for d in directions) == (200 if "direction" in kinds else 0)
    rows = result["items"]
    assert len([r for r in rows if r["kind"] == "team" and not r.get("team_role")]) == (3 if "team" in kinds else 0)
    assert sum(r["kind"] == "topic" for r in rows) == (4 if "topic" in kinds else 0)
    assert sum(r["kind"] == "decision" for r in rows) == (1 if "decision" in kinds else 0)
    assert all(r["expected_date"].startswith("2027-") for r in rows if "expected_date" in r)


def test_plan_file_uses_selected_snapshot_and_refuses_to_replace_existing_year(environment):
    client, _, engine = environment
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2024, 1, 1, tzinfo=UTC)))
    change(client, snapshot(client)["directions"][0], name="New name")
    response = save(client, as_of="2024-01-02", kinds=["direction"])
    assert response.status_code == 200
    assert response.json()["items"][0]["data"]["name"] == "Alpha"
    request = {"year": 2026, "kind": "direction", "data": {"name": "Already here"}}
    assert client.post("/api/year-model/items", json=request).status_code == 200
    original = snapshot(client, year=2026)["items"]
    assert client.post(IMPORT, json=response.json()).status_code == 409
    assert snapshot(client, year=2026)["items"] == original


def test_invalid_transfer_and_permissions(environment):
    client, user, _ = environment
    assert save(client, kinds=[]).status_code == 422
    assert save(client, kinds=["other"]).status_code == 422
    assert save(client, target_year=1999).status_code == 422
    assert save(client, year=2026).status_code == 422
    payload = save(client).json()
    team = next(row for row in payload["items"] if row["data"].get("team_role") == "direction_overhead")
    team["data"]["monthly_cost"] = "9"
    assert client.post(IMPORT, json=payload).status_code == 422
    assert not snapshot(client, year=2026)["items"]
    user["roles"] = []
    assert client.post(SAVE, json={"year": 2027, "as_of": "2026-01-01", "target_year": 2026,
                                  "kinds": KINDS}).status_code == 403
