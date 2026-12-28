from datetime import UTC, date, datetime
from io import BytesIO

import pytest
from openpyxl import load_workbook
from sqlalchemy import delete, select, update

from src.redmine import year_model, year_model_store as store
from tests.test_year_model import create_center, environment, seed_transfer, snapshot


TRANSFER_NAMES = {"Сотрудники с других направлений", "Отдали другим направлениям"}
DIRECTION_NAMES = TRANSFER_NAMES | {"Накладные и АХЧ"}
COMPANY_NAMES = TRANSFER_NAMES | {"Накладные", "АХЧ", "Распределяем по другим направлениям"}


def edit_team(client, direction_id, name, **changes):
    item = next(item for item in snapshot(client)["items"]
                if item.get("direction_id") == direction_id and item["name"] == name)
    return client.put(f'/api/year-model/items/{item["id"]}', json={
        "year": 2027, "kind": "team", "revision": item["revision"],
        "data": {"name": name, "direction_id": direction_id, **changes}})


def edit_cost(client, direction_id, name, amount, month=1, copy_forward=True):
    return edit_team(client, direction_id, name, monthly_cost=amount, cost_month=month, copy_forward=copy_forward)


def allocated(direction):
    row, = [team for team in direction["teams"] if team.get("team_role") == "direction_overhead"]
    assert row["calculated"] and row["name"] == "Накладные и АХЧ"
    return row


def test_bulk_team_costs_convert_rubles_keep_metadata_and_record_one_version_per_team(environment):
    client, user, _ = environment
    user.update(roles=["CFO"], id=7)
    path = "/api/year-model/team-costs?year=2027"
    alpha = snapshot(client)["directions"][0]
    assert edit_team(client, alpha["id"], "Team 0", note="Keep", attention=True).status_code == 200
    result = client.get(path)
    assert "no-store" in result.headers["cache-control"]
    teams = {t["name"]: t for t in result.json()["teams"]}
    assert set(teams) == {"Team 0", "Team 1", "Team 2", "АХЧ"}
    assert result.json()["overhead_team"]["name"] == "Накладные"
    assert teams["Team 0"]["rubles"] == [0] + [-2000000] * 12 + [0]
    assert "note" not in teams["Team 0"]
    change = {"id": teams["Team 0"]["id"], "revision": 2,
              "rubles": [123, 0, -1234567] + [None] * 9 + [-123, -1]}
    payload = {"owner": 7, "teams": [change]}
    assert client.put(path, json=dict(payload, owner=9)).status_code == 403
    assert client.put(path, json=dict(payload, employees=[])).status_code == 422
    assert client.put(path, json=payload).json() == {"updated": 1}
    saved = next(t for t in snapshot(client)["directions"][0]["teams"] if t["id"] == change["id"])
    assert saved["revision"] == 3 and saved["note"] == "Keep" and saved["attention"]
    assert saved["monthly_costs"] == [0, -1.234567] + [-2] * 9 + [-0.000123]
    assert saved["previous_year_cost"] == 0.000123 and saved["next_year_cost"] == -0.000001
    assert client.put(path, json=payload).status_code == 409
    change["revision"] = 3
    assert client.put(path, json=payload).json() == {"updated": 0}
    history = client.get(f"/api/year-model/items/{change['id']}/history").json()["versions"]
    assert [v["revision"] for v in history] == [3, 2, 1]
    assert client.get("/api/year-model/team-costs?year=2028").json()["teams"] == []


def test_payroll_monthly_correction_survives_reads_and_edits_of_other_months(environment):
    client, user, _ = environment
    user.update(roles=["CFO"], id=7)
    path = "/api/year-model/team-costs?year=2027"
    team = next(t for t in client.get(path).json()["teams"] if t["name"] == "Team 0")
    costs = [3268716] + [-11338075]*10 + [9651032, -11338075, 0]
    edit = {"id": team["id"], "revision": team["revision"], "rubles": costs}
    assert client.put(path, json={"owner": 7, "teams": [edit]}).json() == {"updated": 1}
    saved = next(t for t in client.get(path).json()["teams"] if t["id"] == team["id"])
    assert saved["rubles"] == costs
    direction = snapshot(client)["directions"][0]
    row = next(t for t in direction["teams"] if t["id"] == team["id"])
    assert row["monthly_costs"] == [-11.338075]*10 + [9.651032, -11.338075]
    assert allocated(direction)["overhead_percent"][10] == 0
    assert edit_cost(client, direction["id"], "Team 0", "-2", month=1, copy_forward=False).is_success
    assert edit_cost(client, direction["id"], "Team 0", "2", month=1, copy_forward=False).status_code == 422
    saved = next(t for t in client.get(path).json()["teams"] if t["id"] == team["id"])
    assert saved["rubles"][11] == 9651032


def test_company_office_and_overhead_transfer_recalculates_distribution(environment):
    client, user, _ = environment
    user.update(roles=["CFO"], id=7)
    path = "/api/year-model/team-costs?year=2027"
    company = snapshot(client)["directions"][-1]
    assert edit_cost(client, company["id"], "Накладные", "-2", month=2, copy_forward=False).status_code == 200
    preview = client.get(path).json()
    office, = [team for team in preview["teams"] if team["direction"] == "Компания"]
    overhead = preview["overhead_team"]
    assert overhead["direction"] == "Компания" and overhead["rubles"][2] == -2000000
    assert office["name"] == "АХЧ" and office["rubles"] == [0] * 14
    edit = {"id": office["id"], "revision": office["revision"],
            "rubles": [300000, -1250000] + [-400000] * 11 + [-500000]}
    expense = {"id": overhead["id"], "revision": overhead["revision"],
               "rubles": [-100000, -2000000, None] + [-2000000] * 10 + [200000]}
    payload = {"owner": 7, "teams": [edit, expense]}
    assert client.put(path, json=payload).json() == {"updated": 2}
    alpha, beta, after = snapshot(client)["directions"]
    teams = {t["name"]: t for t in after["teams"]}
    assert teams["АХЧ"]["team_role"] == "company_achh"
    assert teams["АХЧ"]["monthly_costs"] == [-1.25] + [-0.4] * 11
    assert teams["Накладные"]["monthly_costs"] == [-2] * 12
    distribution = teams["Распределяем по другим направлениям"]
    assert distribution["monthly_costs"] == [3.25] + [2.4] * 11
    assert (distribution["previous_year_cost"], distribution["next_year_cost"]) == (-0.2, 0.3)
    assert allocated(alpha)["monthly_costs"] == [-2.708333] + [-2] * 11
    assert allocated(beta)["monthly_costs"] == [-0.541667] + [-0.4] * 11
    assert after["team_annual_cost"] == -101.75
    assert after["summary"]["costs"] == [-109.75, 0, 0]
    assert after["summary"]["balance"] == [-77.41, -62.41, -55.41]
    assert after["summary"]["financial_result"] == [-77.31, -62.31, -55.31]


def test_overhead_is_independent_of_named_teams_and_checks_revision(environment):
    client, user, _ = environment
    user.update(roles=["CFO"], id=7)
    path = "/api/year-model/team-costs?year=2027"
    alpha = snapshot(client)["directions"][0]
    assert client.post("/api/year-model/items", json={"year": 2027, "kind": "team",
        "data": {"center_id": create_center(client, "Накладные"), "direction_id": alpha["id"]}}).status_code == 200
    preview = client.get(path).json()
    overhead = preview["overhead_team"]
    other, = [t for t in preview["teams"] if t["name"] == "Накладные"]
    assert other["direction"] == "Alpha" and other["id"] != overhead["id"]
    change = {"id": overhead["id"], "revision": overhead["revision"], "rubles": [-150] * 14}
    assert client.put(path, json={"owner": 7, "teams": [change]}).json() == {"updated": 1}
    also = {"id": other["id"], "revision": other["revision"], "rubles": [-200] * 14}
    assert client.put(path, json={"owner": 7, "teams": [also, change]}).status_code == 409
    current = client.get(path).json()
    assert current["overhead_team"]["rubles"] == [-150] * 14
    assert current["teams"] == preview["teams"]


def test_payroll_rejects_new_ambiguity_even_if_case_and_whitespace_differ():
    team = {"kind": "team", "name": "ЗВК.NET Центр", "id": "T", "direction_id": "Alpha", "revision": 1}
    other = {**team, "id": "U", "direction_id": "Beta", "name": "ЗВК.Net\u00a0  центр"}
    edit = year_model.TeamCosts(id="T", revision=1, rubles=[-100] * 14)
    with pytest.raises(FileExistsError, match="Состав или затраты команд изменились"):
        year_model.prepare_team_costs(2027, [team, other], [edit])


def test_team_cost_batch_rejects_stale_ambiguous_and_invalid_edits_atomically(environment):
    client, user, _ = environment
    user.update(roles=["CFO"], id=7)
    path = "/api/year-model/team-costs?year=2027"
    first, second = [t for t in client.get(path).json()["teams"] if t["direction"] == "Alpha"]
    def row(team):
        return {"id": team["id"], "revision": team["revision"], "rubles": [-100] * 14}
    def write(other):
        return client.put(path, json={"owner": 7, "teams": [row(first), other]})
    before = snapshot(client)
    for role in ("overhead_distribution", "direction_overhead", "staff_given", "staff_received"):
        built_in = next(t for t in before["items"] if t.get("team_role") == role)
        assert write(row(built_in)).status_code == 409
        assert snapshot(client) == before
    for edit, expected in [(row(first), 409), (dict(row(second), revision=99), 409),
                           (dict(row(second), rubles=[0] * 13), 422), (dict(row(second), rubles=[10**16] * 14), 422),
                           (dict(row(second), rubles=[-0.1] * 14), 422), (dict(row(second), name="unexpected"), 422)]:
        assert write(edit).status_code == expected
        assert snapshot(client) == before
    company = before["directions"][-1]
    assert client.post("/api/year-model/items", json={"year": 2027, "kind": "team",
        "data": {"name": second["name"], "direction_id": company["id"]}}).status_code == 200
    assert write(row(second)).status_code == 409
    assert edit_team(client, company["id"], second["name"], note="unchanged").status_code == 200
    assert next(t for t in snapshot(client)["items"] if t["id"] == first["id"])["revision"] == 1


def test_company_team_saved_after_midnight_is_only_in_current_plan(environment, monkeypatch):
    client, _, engine = environment
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 12, 14, 12, tzinfo=UTC)))
    yesterday = date(2026, 12, 14)
    today = date(2026, 12, 15)
    midnight = store.cutoff_for(yesterday)
    monkeypatch.setattr(year_model, "getSnapshotBusinessDate", lambda: yesterday)
    original = snapshot(client)
    assert original["next_day_at"] == midnight.isoformat()
    company = original["directions"][-1]

    monkeypatch.setattr(year_model, "getSnapshotBusinessDate", lambda: today)
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": "team", "data": {
        "direction_id": company["id"], "center_id": create_center(client, "Поддержка продаж"), "monthly_cost": "-1",
        "cost_month": "1", "copy_forward": True,
    }})
    assert response.status_code == 200
    team_id = response.json()["id"]
    with engine.begin() as conn:
        conn.execute(update(store.versions).where(store.versions.c.entity_id == team_id).values(recorded_at=midnight))

    current = snapshot(client)
    assert current["as_of"] == current["today"] == today.isoformat()
    assert current["next_day_at"] == store.cutoff_for(today).isoformat()
    teams = current["directions"][-1]["teams"]
    assert [team["name"] for team in teams if team["id"] == team_id] == ["Поддержка продаж"]
    assert current["directions"][-1]["team_annual_cost"] == company["team_annual_cost"] - 12
    historical = snapshot(client, as_of=original["as_of"])
    assert historical["as_of"] < historical["today"]
    assert historical["directions"][-1] == company


def test_adjacent_years_are_signed_independent_and_versioned(environment):
    client, _, engine = environment
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 1, 1, tzinfo=UTC)))
    alpha = snapshot(client)["directions"][0]
    team = alpha["teams"][0]
    assert edit_team(client, alpha["id"], team["name"], previous_year_cost="-5,125").status_code == 200
    assert edit_team(client, alpha["id"], team["name"], next_year_cost="+3,125").status_code == 200
    current, beta, company = snapshot(client)["directions"]
    row = current["teams"][0]
    assert (row["previous_year_cost"], row["next_year_cost"]) == (-5.125, 3.125)
    assert row["monthly_costs"] == [-2] * 12
    assert row["annual_cost"] == -26
    assert current["team_annual_cost"] == -62
    assert current["summary"]["costs"] == [-62, 0, 0]
    assert beta["previous_year_cost"] == beta["next_year_cost"] == 0
    assert (company["previous_year_cost"], company["next_year_cost"]) == (-5.125, 3.125)
    assert company["monthly_costs"] == [-6] * 12
    assert company["team_annual_cost"] == -74
    assert company["summary"]["costs"] == [-82, 0, 0]
    assert company["summary"]["balance"] == [-49.66, -34.66, -27.66]
    assert company["summary"]["financial_result"] == [-47.66, -32.66, -25.66]
    assert snapshot(client, as_of="2026-01-02")["directions"][0] == alpha
    assert edit_cost(client, alpha["id"], team["name"], "-4", month=11).status_code == 200
    assert edit_team(client, alpha["id"], team["name"], note="Updated").status_code == 200
    history = client.get(f'/api/year-model/items/{team["id"]}/history').json()["versions"]
    assert [v["next_year_cost"] for v in history[:4]] == ["3.125", "3.125", "3.125", "0"]
    book = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))
    headers, exported = list(book["Команды"].values)[:2]
    assert headers[2:4] == ("2026, млн ₽", "Январь, млн ₽")
    assert headers[14:17] == ("Декабрь, млн ₽", "2028, млн ₽", "Затраты за год, млн ₽")
    assert exported[2:18] == (-5.125, *([-2] * 10), -4, -4, 3.125, -30, "Updated")
    assert snapshot(client, year=2028)["directions"] == []


def test_adjacent_years_distribution_and_validation(environment):
    client, _, _ = environment
    company = snapshot(client)["directions"][-1]
    for key in ("previous_year_cost", "next_year_cost"):
        assert edit_team(client, company["id"], "Накладные", **{key: "NaN"}).status_code == 422
    assert edit_team(client, company["id"], "Накладные", previous_year_cost="-1,3", next_year_cost="0,6").status_code == 200
    assert edit_team(client, company["id"], "АХЧ", previous_year_cost="-0,1", next_year_cost="-0,2").status_code == 200
    alpha, beta, current = snapshot(client)["directions"]
    assert [allocated(d)["previous_year_cost"] for d in (alpha, beta)] == [-1.166667, -0.233333]
    assert [allocated(d)["next_year_cost"] for d in (alpha, beta)] == [0.333333, 0.066667]
    calculated = next(team for team in current["teams"] if team["calculated"])
    assert (calculated["previous_year_cost"], calculated["next_year_cost"]) == (1.4, -0.4)
    assert calculated["annual_cost"] == 1
    assert (current["previous_year_cost"], current["next_year_cost"]) == (-1.4, 0.4)
    assert current["summary"]["balance"] == [-48.66, -33.66, -26.66]
    assert current["summary"]["financial_result"] == company["summary"]["balance"]


def test_adjacent_overhead_uses_january_and_annual_payroll_not_adjacent_amounts(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    # January 3:3, February to December 5:3; annual shares differ from the mean of monthly shares.
    seed_transfer(client, alpha["id"], "Отдали другим направлениям", "2", 1, False)
    seed_transfer(client, beta["id"], "Сотрудники с других направлений", "-2", 1, False)
    assert edit_cost(client, beta["id"], "Team 2", "-3", 2).status_code == 200
    assert edit_team(client, company["id"], "Накладные", previous_year_cost="-2", next_year_cost="-9.4").status_code == 200
    a, b, c = snapshot(client)["directions"]
    for direction, share in [(a, 58), (b, 36)]:
        row = allocated(direction)
        assert row["previous_year_cost"] == -1
        assert row["previous_year_percent"] == row["overhead_percent"][0] == 50
        assert row["next_year_cost"] == -share / 10
        assert row["next_year_percent"] == pytest.approx(100 * share / 94)
        assert row["monthly_costs"] == [0] * 12
    assert c["unallocated_years"] == []
    assert c["team_annual_cost"] == -105.4
    assert a["summary"]["financial_result"] == [-25.66, -10.66, -10.66]
    assert b["summary"]["financial_result"] == [-36, -36, -29]
    assert c["summary"]["financial_result"] == [-69.66, -54.66, -47.66]
    assert edit_team(client, beta["id"], "Team 2", previous_year_cost="-90", next_year_cost="100").status_code == 200
    updated = snapshot(client)["directions"]
    assert [allocated(d) for d in updated[:2]] == [allocated(a), allocated(b)]
    assert [d["summary"]["financial_result"] for d in updated] == [
        d["summary"]["financial_result"] for d in (a, b, c)]


def test_adjacent_overhead_without_payroll_stays_in_company_balance_only(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    assert edit_team(client, company["id"], "АХЧ", previous_year_cost="-2", next_year_cost="-6").status_code == 200
    for d, amount in [(alpha, "5"), (beta, "1")]:
        seed_transfer(client, d["id"], "Отдали другим направлениям", amount, 1, False)
    a, b, c = snapshot(client)["directions"]
    assert c["unallocated_years"] == [2026] and not c["unallocated_months"]
    assert [allocated(d)["previous_year_cost"] for d in (a, b)] == [0, 0]
    assert [allocated(d)["next_year_cost"] for d in (a, b)] == [-5, -1]
    assert c["summary"]["balance"][0] == -49.66
    assert c["summary"]["financial_result"][0] == -41.66
    for d, amount in [(alpha, "5"), (beta, "1")]:
        seed_transfer(client, d["id"], "Отдали другим направлениям", amount)
    a, b, c = snapshot(client)["directions"]
    assert c["unallocated_years"] == [2026, 2028]
    assert [allocated(d)["annual_cost"] for d in (a, b)] == [0, 0]
    assert c["summary"]["balance"][0] == 16.34
    assert c["summary"]["financial_result"][0] == 24.34


def test_existing_and_new_directions_have_exact_required_rows(environment):
    client, _, _ = environment
    for direction in snapshot(client)["directions"]:
        defaults = [team for team in direction["teams"] if team.get("team_role")]
        expected = COMPANY_NAMES if direction["company"] else DIRECTION_NAMES
        assert {team["name"] for team in defaults} == expected
        assert len(defaults) == len(expected)
        assert all(team["monthly_costs"] == [0] * 12 for team in defaults)
    response = client.post("/api/year-model/items", json={"year": 2028, "kind": "direction", "data": {"name": "New"}})
    assert response.status_code == 200
    data = snapshot(client, year=2028)
    assert len(data["directions"]) == 2
    assert {team["name"] for team in data["directions"][0]["teams"]} == DIRECTION_NAMES
    assert {team["name"] for team in data["directions"][1]["teams"]} == COMPANY_NAMES
    assert sum(item.get("team_role") == "direction_overhead" for item in data["items"]) == 1


@pytest.mark.parametrize("has_role", [True, False])
def test_company_office_rename_preserves_costs_and_history(environment, has_role):
    client, _, engine = environment
    plan = snapshot(client)
    office = next(t for t in plan["items"] if t.get("team_role") == "company_achh")
    with engine.begin() as conn:
        match = store.versions.c.entity_id == office["id"]
        data = conn.execute(select(store.versions.c.data).where(match)).scalar_one()
        data.update(name="АЧХ", monthly_cost="-1", monthly_costs=["-1"] * 11 + ["-2"],
                    previous_year_cost="-3", next_year_cost="4", note="Keep", attention=True)
        if not has_role:
            data.pop("team_role")
        conn.execute(update(store.versions).where(match).values(data=data))
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 1, 1, tzinfo=UTC)))
    store._ready_engine = None
    current = snapshot(client)
    assert len(current["items"]) == len(plan["items"])
    company = current["directions"][-1]
    assert company["summary"]["costs"] == [-92, 0, 0]
    assert company["summary"]["financial_result"][0] == -60.66
    assert company["monthly_costs"] == [-7] * 11 + [-8]
    renamed, = [team for team in company["teams"] if team["name"] == "АХЧ"]
    assert renamed["id"] == office["id"] and renamed["revision"] == 2
    assert renamed["attention"] and renamed["note"] == "Keep"
    assert renamed["monthly_costs"] == [-1] * 11 + [-2]
    assert (renamed["previous_year_cost"], renamed["next_year_cost"]) == (-3, 4)
    old = snapshot(client, as_of="2026-01-02")
    assert next(t for t in old["items"] if t["id"] == office["id"])["name"] == "АЧХ"
    store._ready_engine = None
    assert snapshot(client) == current
    history = client.get(f'/api/year-model/items/{office["id"]}/history').json()["versions"]
    assert [v["name"] for v in history] == ["АХЧ", "АЧХ"]
    assert edit_cost(client, company["id"], "АХЧ", "-2", month=11).status_code == 200
    book = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))
    exported = [row[1] for row in book["Команды"].values]
    assert exported.count("АХЧ") == 1 and "АЧХ" not in exported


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
    assert len(migrated["items"]) == 22
    adopted = next(item for item in migrated["items"] if item["id"] == keep["id"])
    assert adopted["monthly_costs"] == ["-0.25"] * 12
    assert adopted["note"] == "Keep this comment" and adopted["attention"]
    assert adopted["revision"] == 2 and adopted["team_role"] == "staff_received"
    assert snapshot(client, as_of="2026-01-02") == historical
    store._ready_engine = None
    repeated = snapshot(client)
    assert repeated == migrated
    assert len(client.get(f'/api/year-model/items/{keep["id"]}/history').json()["versions"]) == 2


def test_existing_year_gets_allocation_once_without_changing_past_snapshots(environment):
    client, _, engine = environment
    alpha, beta, company = snapshot(client)["directions"]
    assert edit_cost(client, company["id"], "Накладные", "-6").status_code == 200
    existing_id, missing_id = allocated(alpha)["id"], allocated(beta)["id"]
    # Simulate a previous release with a manually entered namesake in Alpha.
    with engine.begin() as conn:
        conn.execute(delete(store.versions).where(store.versions.c.entity_id == missing_id))
        conn.execute(delete(store.entities).where(store.entities.c.id == missing_id))
        conn.execute(update(store.versions).where(store.versions.c.entity_id == existing_id).values(data={
            "direction_id": alpha["id"], "name": "Накладные и АХЧ", "monthly_cost": "-0.5",
            "previous_year_cost": "2", "next_year_cost": "-3", "note": "Check", "attention": True,
        }))
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 1, 1, tzinfo=UTC)))
    original = snapshot(client, as_of="2026-01-02")
    store._ready_engine = None
    migrated = snapshot(client)
    a, b, c = migrated["directions"]
    assert allocated(a)["id"] == existing_id and allocated(a)["revision"] == 2
    assert allocated(a)["note"] == "Check" and allocated(a)["attention"]
    assert allocated(a)["monthly_costs"] == [-5] * 12 and allocated(b)["monthly_costs"] == [-1] * 12
    assert c["monthly_costs"] == [-12] * 12
    assert snapshot(client, as_of="2026-01-02") == original
    history = client.get(f"/api/year-model/items/{existing_id}/history").json()["versions"]
    assert history[1]["monthly_cost"] == "-0.5" and history[1]["previous_year_cost"] == "2"
    store._ready_engine = None
    assert snapshot(client) == migrated


def test_distribution_recalculates_each_month_with_opposite_sign_and_exports(environment):
    client, _, engine = environment
    company = snapshot(client)["directions"][-1]
    assert edit_cost(client, company["id"], "Накладные", "-0,123456").status_code == 200
    assert edit_cost(client, company["id"], "АХЧ", "-0,234567").status_code == 200
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 1, 1, tzinfo=UTC)))
    assert edit_cost(client, company["id"], "Накладные", "-0,5", month=7).status_code == 200
    alpha, beta, current = snapshot(client)["directions"]
    rows = {team["name"]: team for team in current["teams"]}
    distributed = rows["Распределяем по другим направлениям"]
    assert distributed["calculated"] is True
    assert distributed["monthly_costs"] == [0.358023] * 6 + [0.734567] * 6
    assert distributed["annual_cost"] == 6.55554
    assert sum(rows[name]["annual_cost"] for name in ["Накладные", "АХЧ", "Распределяем по другим направлениям"]) == pytest.approx(0)
    assert allocated(alpha)["monthly_costs"] == [-0.298353] * 6 + [-0.612139] * 6
    assert allocated(beta)["monthly_costs"] == [-0.059670] * 6 + [-0.122428] * 6
    assert current["monthly_costs"] == [-6.358023] * 6 + [-6.734567] * 6
    assert current["summary"]["costs"] == [-86.55554, 0, 0]
    old_alpha, _, old = snapshot(client, as_of="2026-01-02")["directions"]
    assert allocated(old_alpha)["monthly_costs"] == [-0.298353] * 12
    assert next(team for team in old["teams"] if team["calculated"])["monthly_costs"] == [0.358023] * 12
    filtered = snapshot(client, confidence="", without_crm=True)["directions"][-1]
    assert next(team for team in filtered["teams"] if team["calculated"])["monthly_costs"] == distributed["monthly_costs"]
    book = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))
    exported = next(row for row in book["Команды"].values if row[1] == "Распределяем по другим направлениям")
    assert list(exported[3:15]) == distributed["monthly_costs"]
    assert exported[16] == distributed["annual_cost"]
    shares = [row for row in book["Команды"].values if row[1] == "Накладные и АХЧ"]
    assert [row[0] for row in shares] == ["Alpha", "Beta"]
    for direction, row in zip([alpha, beta], shares):
        assert list(row[3:15]) == allocated(direction)["monthly_costs"]
        assert row[16] == allocated(direction)["annual_cost"]
    assert next(row[2] for row in book["Резюме"].values if row[:2] == ("Компания", "Затраты")) == -86.55554


def test_salary_shares_follow_each_month_and_signed_transfers_only(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    assert edit_cost(client, company["id"], "Накладные", "-1").status_code == 200
    assert edit_cost(client, company["id"], "АХЧ", "-0.2").status_code == 200
    seed_transfer(client, alpha["id"], "Отдали другим направлениям", "2", 2, False)
    seed_transfer(client, beta["id"], "Сотрудники с других направлений", "-2", 2, False)
    assert edit_cost(client, alpha["id"], "Team 0", "0", 3, False).status_code == 200
    assert edit_team(client, beta["id"], "Team 2", previous_year_cost="-50", next_year_cost="10").status_code == 200
    assert client.post("/api/year-model/items", json={"year": 2027, "kind": "team",
        "data": {"center_id": create_center(client, "Direct company cost"), "direction_id": company["id"], "monthly_cost": "-8"}}).status_code == 200
    assert client.post("/api/year-model/items", json={"year": 2027, "kind": "decision",
        "data": {"name": "Cost", "direction_id": alpha["id"], "amount": "-30",
                 "expected_date": "2027-01-01", "confidence": "high"}}).status_code == 200
    a, b, consolidated = snapshot(client)["directions"]
    assert allocated(a)["monthly_costs"] == [-7.666667, -4.6, -6.9] + [-7.666667] * 9
    assert allocated(b)["monthly_costs"] == [-1.533333, -4.6, -2.3] + [-1.533333] * 9
    assert allocated(a)["overhead_percent"][:3] == pytest.approx([100 * 5 / 6, 50, 75])
    assert a["monthly_costs"][:3] == [-12.666667, -7.6, -9.9]
    assert a["summary"]["costs"] == [-174.16667, 0, 0]
    assert consolidated["monthly_costs"] == [-15.2, -15.2, -13.2] + [-15.2] * 9
    filtered = snapshot(client, confidence="", without_crm=True)["directions"]
    assert allocated(filtered[0]) == allocated(a)
    assert allocated(filtered[1]) == allocated(b)


def test_no_payroll_keeps_expense_in_company_without_negative_weights(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    assert edit_cost(client, company["id"], "АХЧ", "-1").status_code == 200
    seed_transfer(client, alpha["id"], "Отдали другим направлениям", "5", 1, False)
    seed_transfer(client, beta["id"], "Отдали другим направлениям", "1", 1, False)
    seed_transfer(client, alpha["id"], "Отдали другим направлениям", "6", 2, False)
    a, b, c = snapshot(client)["directions"]
    assert allocated(a)["monthly_costs"][:2] == [0, 0]
    assert allocated(b)["monthly_costs"][:2] == [0, -1]
    assert c["unallocated_months"] == [1]
    assert next(t for t in c["teams"] if t["calculated"])["monthly_costs"] == [1] * 12
    assert c["monthly_costs"] == [0, -1] + [-7] * 10
    assert c["team_annual_cost"] == a["team_annual_cost"] + b["team_annual_cost"] == -71
    assert c["summary"]["costs"] == [-80, 0, 0]  # 71 allocated, 1 unallocated, 8 decision


def test_company_total_is_sum_of_direction_subtotals_and_exports_each_period(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    assert edit_team(client, alpha["id"], "Team 0", previous_year_cost="-1.5").status_code == 200
    assert edit_team(client, beta["id"], "Team 2", next_year_cost="0.25").status_code == 200
    assert client.post("/api/year-model/items", json={"year": 2027, "kind": "team",
        "data": {"center_id": create_center(client, "Company team"), "direction_id": company["id"], "monthly_cost": "-3",
                 "previous_year_cost": "-2", "next_year_cost": "3"}}).status_code == 200
    for name, amount in [("Накладные", "-1.25"), ("АХЧ", "-0.75"),
                         ("Сотрудники с других направлений", "-0.6"), ("Отдали другим направлениям", "0.8")]:
        if name in TRANSFER_NAMES:
            seed_transfer(client, company["id"], name, amount)
        else:
            assert edit_cost(client, company["id"], name, amount).status_code == 200
    # A net credit in December must also be distributed with its original sign.
    seed_transfer(client, company["id"], "Отдали другим направлениям", "6.8", 12)
    a, b, c = snapshot(client)["directions"]
    reversal, = [team for team in c["teams"] if team["calculated"]]
    assert reversal["monthly_costs"] == [4.8] * 11 + [-1.2]
    assert (reversal["previous_year_cost"], reversal["next_year_cost"]) == (2, -3)
    assert reversal["annual_cost"] == 50.6
    assert allocated(a)["monthly_costs"] == [-4] * 11 + [1]
    assert allocated(b)["monthly_costs"] == [-0.8] * 11 + [0.2]
    assert a["monthly_costs"] == [-9] * 11 + [-4]
    assert b["monthly_costs"] == [-1.8] * 11 + [-0.8]
    assert c["monthly_costs"] == [-10.8] * 11 + [-4.8]
    assert (c["previous_year_cost"], c["next_year_cost"]) == (-3.5, 3.25)
    assert [d["team_annual_cost"] for d in (a, b, c)] == [-103.666667, -20.183333, -123.85]
    assert c["summary"]["costs"] == [-131.85, 0, 0]
    assert snapshot(client, confidence="")["directions"][-1]["team_annual_cost"] == -123.85
    sheet = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))["Команды"]
    rows = list(sheet.values)
    totals = [i for i, row in enumerate(rows) if row[1] in ("Итого", "Затраты всех команд")]
    assert [rows[i][1] for i in totals] == ["Итого", "Итого", "Затраты всех команд"]
    for d, i in zip((a, b, c), totals):
        assert rows[i-1][1] == ("Распределяем по другим направлениям" if d["company"] else "Накладные и АХЧ")
        if not d.get("company"):
            assert (rows[i-1][2], rows[i-1][15]) == (allocated(d)["previous_year_cost"], allocated(d)["next_year_cost"])
        assert rows[i][0] == d["name"]
        assert rows[i][2:17] == (d["previous_year_cost"], *d["monthly_costs"], d["next_year_cost"], d["team_annual_cost"])
        assert sheet.cell(i+1, 2).font.bold
    for col in range(2, 17):
        assert rows[totals[-1]][col] == pytest.approx(sum(rows[i][col] for i in totals[:-1]))


def test_allocation_comment_survives_recalculation_without_storing_amounts(environment):
    client, _, _ = environment
    alpha, _, company = snapshot(client)["directions"]
    assert edit_team(client, alpha["id"], "Накладные и АХЧ", note="Review", attention=True).status_code == 200
    assert edit_cost(client, company["id"], "Накладные", "-6").status_code == 200
    model = snapshot(client)
    team = allocated(model["directions"][0])
    assert team["note"] == "Review" and team["attention"] and team["annual_cost"] == -60
    raw = next(item for item in model["items"] if item["id"] == team["id"])
    assert raw["revision"] == 2 and "monthly_costs" not in raw
    assert client.post("/api/year-model/items", json={"year": 2027, "kind": "team",
        "data": {"name": team["name"], "direction_id": alpha["id"]}}).status_code == 422


@pytest.mark.parametrize("change", [
    {"monthly_cost": "1"}, {"monthly_costs": ["1"] * 12}, {"cost_month": 2},
    {"previous_year_cost": "1"}, {"next_year_cost": "-1"},
    {"team_role": "staff_given"}, {"name": "Renamed"},
])
@pytest.mark.parametrize("role", ["overhead_distribution", "direction_overhead"])
def test_distribution_cannot_be_overridden_through_api(environment, change, role):
    client, _, _ = environment
    item = next(item for item in snapshot(client)["items"] if item.get("team_role") == role)
    payload = {"year": 2027, "kind": "team", "revision": item["revision"],
               "data": {"name": item["name"], "direction_id": item["direction_id"], **change}}
    path = f'/api/year-model/items/{item["id"]}'
    assert client.put(path, json=payload).status_code == 422
    assert client.request("DELETE", path, json=payload).status_code == 422
    assert len(client.get(path + "/history").json()["versions"]) == 1


def test_legacy_transfer_rows_keep_signed_costs_and_consolidate_once(environment):
    client, _, _ = environment
    alpha, beta, company = snapshot(client)["directions"]
    seed_transfer(client, alpha["id"], "Отдали другим направлениям", "1,5", month=4)
    seed_transfer(client, company["id"], "Сотрудники с других направлений", "-1,5", month=4)
    after = snapshot(client)["directions"]
    assert after[0]["monthly_costs"] == [-5] * 3 + [-4.666667] * 9
    assert after[1]["monthly_costs"] == [-1] * 3 + [-1.333333] * 9
    assert after[-1]["monthly_costs"] == [-6] * 12
    assert after[-1]["summary"]["costs"] == company["summary"]["costs"]
    seed_transfer(client, beta["id"], "Отдали другим направлениям", "0,3", month=8, copy_forward=False)
    beta_row = next(team for team in snapshot(client)["directions"][1]["teams"] if team["name"] == "Отдали другим направлениям")
    assert beta_row["monthly_costs"] == [0] * 7 + [0.3] + [0] * 4
    assert edit_cost(client, company["id"], "Накладные", "0,3").status_code == 422


def test_transfers_only_contribute_months_to_plan_and_excel(environment):
    client, user, _ = environment
    alpha, _, company = snapshot(client)["directions"]
    assert edit_team(client, alpha["id"], "Team 0", previous_year_cost="-2", next_year_cost="3").status_code == 200
    for direction, name, amount in [(alpha, "Отдали другим направлениям", "1"),
                                    (company, "Сотрудники с других направлений", "-1")]:
        seed_transfer(client, direction["id"], name, amount, month=3, copy_forward=False,
                      previous_year_cost="4", next_year_cost="-6")

    alpha, _, company = snapshot(client)["directions"]
    for direction, role, amount in [(alpha, "staff_given", 1), (company, "staff_received", -1)]:
        transfer = next(t for t in direction["teams"] if t.get("team_role") == role)
        assert transfer["monthly_costs"] == [0, 0, amount] + [0] * 9
        assert transfer["annual_cost"] == amount
        assert (direction["previous_year_cost"], direction["next_year_cost"]) == (-2, 3)
    assert company["team_annual_cost"] == -71
    book = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))
    rows = list(book["Команды"].values)
    transfers = [row for row in rows if row[1] in TRANSFER_NAMES]
    assert len(transfers) == 6
    assert all(row[2] is None and row[15] is None and row[16] == sum(row[3:15]) for row in transfers)
    regular = next(row for row in rows if row[1] == "Team 0")
    assert (regular[2], regular[15]) == (-2, 3)
    user.update(roles=["CFO"], id=7)
    preview = client.get("/api/year-model/team-costs?year=2027&with_transfers=true").json()
    assert all(t["rubles"][0] == t["rubles"][-1] == 0 for t in preview["transfers"]["teams"])


def test_empty_direction_can_be_removed_with_default_rows_but_nonempty_cannot(environment):
    client, _, _ = environment
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": "direction", "data": {"name": "Temporary"}})
    direction_id = response.json()["id"]
    payload = {"year": 2027, "kind": "direction", "revision": 1, "data": {}}
    seed_transfer(client, direction_id, "Сотрудники с других направлений", "-1")
    assert client.request("DELETE", f"/api/year-model/items/{direction_id}", json=payload).status_code == 422
    seed_transfer(client, direction_id, "Сотрудники с других направлений", "0")
    seed_transfer(client, direction_id, "Отдали другим направлениям", next_year_cost="1")
    assert client.request("DELETE", f"/api/year-model/items/{direction_id}", json=payload).status_code == 422
    seed_transfer(client, direction_id, "Отдали другим направлениям", next_year_cost="0")
    assert client.request("DELETE", f"/api/year-model/items/{direction_id}", json=payload).status_code == 200
    assert all(item["id"] != direction_id and item.get("direction_id") != direction_id for item in snapshot(client)["items"])
    store._ready_engine = None
    assert all(item.get("direction_id") != direction_id for item in snapshot(client)["items"])
