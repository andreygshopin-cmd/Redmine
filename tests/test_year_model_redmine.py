from datetime import UTC, date, datetime

import pytest
from sqlalchemy import insert, select, update

from src.redmine import redmine_hours as hours, year_model, year_model_transfers
from src.redmine.year_model_store import transfer_details
from tests.test_year_model import environment, sample_import, snapshot


PATH = "/api/year-model/team-costs?year=2027&with_transfers=true"


@pytest.fixture
def source(environment):
    client, user, engine = environment
    user.update(id=7, roles=["CFO"])
    hours.save_centers([{"product": product, "project": "Project", "center": center}
                        for product, center in [("A", "Team 0"), ("B", "Team 2"), ("C", "Team 2"),
                                                ("D", "<центр затрат сотрудника>")]], create_missing=True)
    entries = [{"user": f"Person {uid}", "user_id": uid, "project": "Project", "product": product,
                "monthly_hours": {"1": value}, "hours": value}
               for uid, product, value in [(1, "B", "2"), (1, "C", "1.5"), (2, "B", "2"), (1, "D", "5")]]
    with engine.begin() as conn:
        conn.execute(insert(hours.reports).values(day=date(2027, 1, 25), captured_at=datetime.now(UTC),
                                                  entries=len(entries), items=entries))
    return client.get(PATH).json()["transfers"]


def transfer_payload(source):
    origin = source["centers"]["team 0"]
    return {"owner": 7, "teams": [], "transfers": {"token": source["token"], "months": [1],
            "lines": [{"row": 0, "origin": origin, "origin_center": "team 0", "rubles": 3500},
                      {"row": 1, "origin": origin, "origin_center": "team 1", "rubles": 400}]}}


def project_time(product, hours, rubles, center="Team 2"):
    return {"product": product, "project": "Project", "hours": hours, "rubles": rubles, "project_center": center}


def test_cross_direction_transfer_and_private_details(environment, source):
    client, user, _ = environment
    assert [row["hours"] for row in source["rows"]] == ["3.5", "2"]
    assert all("projects" not in row for row in source["rows"])
    before = snapshot(client)
    response = client.put(PATH, json=transfer_payload(source))
    assert response.json() == {"updated": 2}
    current = snapshot(client)
    assert current["directions"][-1]["summary"] == before["directions"][-1]["summary"]
    assert "Person 1" not in str(current)
    assert "transfer_refs" not in str(current)
    for role, direction, sign in [("staff_given", "Alpha", 1), ("staff_received", "Beta", -1)]:
        d = next(d for d in current["directions"] if d["name"] == direction)
        row = next(t for t in d["teams"] if t.get("team_role") == role)
        assert row["monthly_costs"] == [sign * 0.0039]+[0]*11
        endpoint = "/api/year-model/transfer-details/"+row["id"]
        result = client.get(endpoint+"?month=1&revision=2")
        assert "no-store" in result.headers["cache-control"]
        centers = ["Team 0", "Team 1"]
        assert result.json()["detail"] == {"day": "2027-01-25", "rubles": sign * 3900, "people": [
            {"user_id": 1, "center": centers[0], "name": "Person 1", "rubles": sign * 3500, "hours": "3.5",
             "projects": [project_time("B", "2", sign * 2000), project_time("C", "1.5", sign * 1500)]},
            {"user_id": 2, "center": centers[1], "name": "Person 2", "rubles": sign * 400, "hours": "2",
             "projects": [project_time("B", "2", sign * 400)]}]}
        assert client.get(endpoint+"?revision=2").json()["detail"]["people"] == result.json()["detail"]["people"]
        assert client.get(endpoint+"?month=2").json()["detail"] is None
        assert client.get(endpoint+"?month=1&revision=1").status_code == 409
        assert client.get(endpoint+"?revision=1").status_code == 409
        history = client.get("/api/year-model/items/"+row["id"]+"/history").text
        assert "Person 1" not in history and "transfer_refs" not in history
        for roles in (["Admin"], ["Finance"]):
            user["roles"] = roles
            assert client.get(endpoint+"?month=1").status_code == 403
            assert client.get(endpoint).status_code == 403
        user["roles"] = ["CFO"]
    assert client.put(PATH, json=transfer_payload(client.get(PATH).json()["transfers"])).json() == {"updated": 0}


def make_legacy(engine):
    with engine.begin() as conn:
        for key, data in conn.execute(select(transfer_details.c.id, transfer_details.c.data)).all():
            employees = {}
            for row in data["people"]:
                person = employees.setdefault(row["name"], {"name": row["name"], "hours": "0", "rubles": 0})
                person["hours"] = str(float(person["hours"])+float(row["hours"]))
                person["rubles"] += row["rubles"]
            data["people"] = list(employees.values())
            conn.execute(update(transfer_details).where(transfer_details.c.id == key).values(data=data))


def test_legacy_projects_use_original_day_and_employee_centers_require_payroll(environment, source):
    client, _, engine = environment
    assert client.put(PATH, json=transfer_payload(source)).json() == {"updated": 2}
    make_legacy(engine)
    with engine.begin() as conn:
        original = conn.scalar(select(hours.reports.c["items"]))
        internal = dict(original[0], product="A", hours="40", monthly_hours={"1": "40"})
        conn.execute(update(hours.reports).values(items=original+[internal]))
        conn.execute(insert(hours.reports).values(day=date(2027, 2, 1), captured_at=datetime.now(UTC),
                                                  entries=0, items=[]))
    urls = {t["team_role"]: "/api/year-model/transfer-details/"+t["id"] for t in snapshot(client)["items"]
            if t.get("team_role") in ("staff_given", "staff_received") and float(t["monthly_costs"][0])}
    given = client.get(urls["staff_given"]+"?month=1").json()["detail"]
    assert given["restored"] and not any(p.get("center") for p in given["people"])
    assert given["people"][0]["projects"] == [project_time("B", "2", 2000), project_time("C", "1.5", 1500)]
    received = client.get(urls["staff_received"]).json()["detail"]
    assert received["rubles"] == -3900
    assert received["people"][0]["periods"][0]["projects"] == [
        project_time("B", "2", -2000), project_time("C", "1.5", -1500)]
    for person in received["people"]:
        assert not person["center"]
        assert person["periods"][0]["month"] == 1
        assert "choices" not in person["periods"][0]
    hours.save_centers([{"product": "B", "project": "Project", "center": "Team 0"}])
    changed = client.get(urls["staff_given"]).json()["detail"]
    assert changed["rubles"] == 3900 and not any(p["center"] for p in changed["people"])
    assert not any(p.get("projects") for p in changed["people"])
    with engine.connect() as conn:
        assert all("center" not in p for d in conn.scalars(select(transfer_details.c.data)) for p in d["people"])


def test_restore_only_matching_project_hours_and_preserve_saved_projects(environment, source):
    client, _, engine = environment
    assert client.put(PATH, json=transfer_payload(source)).json() == {"updated": 2}
    urls = ["/api/year-model/transfer-details/"+t["id"] for t in snapshot(client)["items"]
            if t.get("team_role") in ("staff_given", "staff_received") and float(t["monthly_costs"][0])]
    assert len(urls) == 2
    with engine.begin() as conn:
        for key, data in conn.execute(select(transfer_details.c.id, transfer_details.c.data)).all():
            del data["people"][0]["projects"]
            conn.execute(update(transfer_details).where(transfer_details.c.id == key).values(data=data))
    for url in urls:
        detail = client.get(url+"?month=1").json()["detail"]
        assert detail["restored"]
        sign = 1 if detail["rubles"] > 0 else -1
        assert detail["people"][0]["projects"] == [
            project_time("B", "2", sign * 2000), project_time("C", "1.5", sign * 1500)]
    hours.save_centers([{"product": "B", "project": "Project", "center": "Team 0"}])
    for url in urls:
        first, second = client.get(url).json()["detail"]["people"]
        assert "projects" not in first and first["hours"] == "3.5"
        assert second["projects"] == [project_time("B", "2", second["rubles"])]


def test_given_by_project_center_preserves_rounded_cost_and_annual_totals(environment, source):
    client, _, engine = environment
    hours.save_centers([{"product": product, "project": "Project", "center": center}
                        for product, center in [("B", "Team 0"), ("C", "Team 1")]])
    entries = [{"user": "Person", "user_id": 1, "project": "Project", "product": product,
                "monthly_hours": values, "hours": str(sum(map(float, values.values())))}
               for product, values in [("B", {"1": "2", "2": "1"}), ("C", {"1": "1.5"})]]
    with engine.begin() as conn:
        conn.execute(update(hours.reports).values(day=date(2027, 2, 20), items=entries))
    report = client.get(PATH).json()["transfers"]
    lines = [{"row": index, "origin": report["centers"]["team 2"], "origin_center": "team 2", "rubles": amount}
             for index, amount in enumerate([5, 10])]
    payload = {"owner": 7, "teams": [], "transfers": {"token": report["token"], "months": [1, 2], "lines": lines}}
    assert client.put(PATH, json=payload).json() == {"updated": 2}
    for role, name in [("staff_given", "Beta"), ("staff_received", "Alpha")]:
        direction = next(d for d in snapshot(client)["directions"] if d["name"] == name)
        team = next(t for t in direction["teams"] if t.get("team_role") == role)
        url = "/api/year-model/transfer-details/"+team["id"]
        annual = client.get(url).json()["detail"]
        assert annual["months"] == [1, 2] and annual["days"] == ["2027-02-20"]
        assert annual["rubles"] == round(team["annual_cost"] * 1_000_000)
        sign = 1 if role == "staff_given" else -1
        january = client.get(url+"?month=1").json()["detail"]
        assert [p["center"] for p in january["people"]] == ["Team 2"] * len(january["people"])
        assert [p["rubles"] for row in january["people"] for p in row["projects"]] == [3*sign, 2*sign]
        assert annual["people"] == [
            {"center": "Team 2", "name": "Person", "user_id": 1, "hours": "4.5", "rubles": 15*sign,
             "projects": [project_time("B", "3", 13*sign, "Team 0"), project_time("C", "1.5", 2*sign, "Team 1")]}]
    make_legacy(engine)
    for team in snapshot(client)["items"]:
        role = team.get("team_role")
        if role not in ("staff_given", "staff_received") or not float(team["monthly_costs"][0]):
            continue
        annual = client.get("/api/year-model/transfer-details/"+team["id"]).json()["detail"]
        if role == "staff_given":
            assert annual["restored"]
        expected = [("", 15)] if role == "staff_given" else [("", -15)]
        assert [(p["center"], p["rubles"]) for p in annual["people"]] == expected


def test_received_employee_center_changes_each_month_before_year_sum(environment, source):
    client, _, engine = environment
    entries = [{"user": "First", "user_id": 1, "project": "Project", "product": "B",
                "monthly_hours": {"1": "2", "2": "1.5", "3": "3"}, "hours": "6.5"}]
    with engine.begin() as conn:
        conn.execute(update(hours.reports).values(day=date(2027, 3, 31), items=entries))
    report = client.get(PATH).json()["transfers"]
    lines = [{"row": index, "origin": report["centers"][center], "origin_center": center, "rubles": amount}
             for index, (center, amount) in enumerate([("team 1", 10), ("team 0", 25), ("team 1", 40)])]
    payload = {"owner": 7, "teams": [], "transfers": {"token": report["token"], "months": [1, 2, 3], "lines": lines}}
    assert client.put(PATH, json=payload).is_success
    received = next(t for t in snapshot(client)["items"]
                    if t.get("team_role") == "staff_received" and float(t["monthly_costs"][0]))
    url = "/api/year-model/transfer-details/"+received["id"]
    assert client.get(url+"?month=1").json()["detail"]["people"][0]["center"] == "Team 1"
    assert client.get(url+"?month=2").json()["detail"]["people"][0]["center"] == "Team 0"
    detail = client.get(url).json()["detail"]
    assert detail["rubles"] == -75
    assert [(p["name"], p["center"], p["hours"], p["rubles"]) for p in detail["people"]] == [
        ("First", "Team 0", "1.5", -25), ("First", "Team 1", "5", -50)]
    assert [p["projects"] for p in detail["people"]] == [[project_time("B", "1.5", -25)], [project_time("B", "5", -50)]]
    given = next(t for t in snapshot(client)["items"]
                 if t.get("team_role") == "staff_given" and float(t["monthly_costs"][0]))
    given_url = "/api/year-model/transfer-details/"+given["id"]
    people = client.get(given_url).json()["detail"]["people"]
    assert [(p["center"], p["hours"], p["rubles"]) for p in people] == [("Team 0", "1.5", 25), ("Team 1", "5", 50)]
    # Simulate previous versions which only stored the project center on outgoing rows.
    with engine.begin() as conn:
        for key, data in conn.execute(select(transfer_details.c.id, transfer_details.c.data)).all():
            for person in data["people"]:
                person.pop("employee_center", None)
                for project in person["projects"]:
                    project.pop("project_center", None)
            conn.execute(update(transfer_details).where(transfer_details.c.id == key).values(data=data))
    assert client.get(given_url).json()["detail"]["people"] == people
    assert client.get(url).json()["detail"] == detail


def test_year_separates_changed_centers_and_legacy_details():
    def month(day, **fields):
        return {"day": day, "rubles": -20, "people": [dict(name="Person", hours="2", rubles=-20, **fields)]}
    detail = year_model_transfers.annual_detail({
        1: month("2027-01-31"), 2: month("2027-03-31", user_id=1, center="A"),
        3: month("2027-03-31", user_id=1, center="B")})
    assert [p["center"] for p in detail["people"]] == ["", "A", "B"]
    assert detail["rubles"] == -60 and detail["days"] == ["2027-01-31", "2027-03-31"]
    assert year_model_transfers.annual_detail({}) is None


def test_reject_stale_or_invalid_batch_without_writing_payroll(environment, source):
    client, _, _ = environment
    before = snapshot(client)
    team = client.get(PATH).json()["teams"][0]
    payload = transfer_payload(source)
    payload["teams"] = [{"id": team["id"], "revision": team["revision"], "rubles": [-100]*14}]
    payload["transfers"]["lines"][0]["origin_center"] = "team 2"
    assert client.put(PATH, json=payload).status_code == 422
    payload["transfers"]["lines"][0]["origin_center"] = "team 0"
    payload["transfers"]["lines"][0]["origin"] = source["centers"]["team 2"]
    assert client.put(PATH, json=payload).status_code == 422
    hours.save_centers([{"product": "B", "project": "Project", "center": "Team 0"}])
    assert client.put(PATH, json=payload).status_code == 409
    assert snapshot(client) == before


def test_old_report_does_not_spread_annual_hours(environment, source):
    client, _, engine = environment
    with engine.begin() as conn:
        conn.execute(update(hours.reports).values(items=[{"hours": "123"}]))
    assert "помесячных" in client.get(PATH).json()["transfers"]["warning"]


def test_hours_exclusions_use_snapshot_year_and_match_transfer_mapping(environment, source):
    client, user, _ = environment
    api = "/api/year-model/redmine"
    assert 'id="excluded" checked' in client.get("/year-model/redmine").text
    assert 'id="checkPayroll"' in client.get("/year-model/redmine").text
    user["roles"] = ["Finance"]
    assert 'id="checkPayroll"' not in client.get("/year-model/redmine").text
    data = client.get(api).json()
    b, c, other, special = data["items"]
    assert not b["reason"] and not c["reason"] and not other["reason"]
    assert not any(item["can_reassign"] for item in data["items"])
    assert special["center"] == "<центр затрат сотрудника>" and not special["reason"]
    assert data["destinations"] == source["centers"]
    assert data["center_options"][b["center_id"]]["direction"] == "Beta"
    assert "rubles" not in str(data) and "transfer_refs" not in str(data)

    hours.save_centers([{"product":"B","project":"Project","center":"Orphan"}], create_missing=True)
    orphan = client.get(api).json()["items"][0]
    assert "Нет команды" in orphan["reason"] and "2027" in orphan["reason"]
    assert orphan["can_reassign"]
    body = {"items":[{"product":"B","project":"Project","center_id":b["center_id"]}],
            "expected_center_id":orphan["center_id"]}
    assert client.put(api+"/centers", json=body).json() == {"saved":1}
    assert client.get(api).json()["items"] == data["items"]
    assert client.put(api+"/centers", json=body).status_code == 422
    assert client.get(api).json()["items"] == data["items"]


def test_analysis_cfo_only_defaults_and_old_snapshot_boundaries(environment, source, monkeypatch):
    client, user, _ = environment
    page = "/year-model/redmine/analysis"
    api = "/api"+page
    monkeypatch.setattr(year_model, "getSnapshotBusinessDate", lambda: date(2027, 1, 26))
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: date(2027, 1, 26))
    assert "Анализ списаний" in client.get("/year-model/redmine").text
    form = client.get(page)
    assert 'value="2026-12-01"' in form.text and 'value="2027-01-31"' in form.text
    assert "no-store" in form.headers["cache-control"]
    query = {"start": "2027-01-01", "end": "2027-01-31"}
    response = client.get(api, params=query)
    assert response.status_code == 200 and "no-store" in response.headers["cache-control"]
    result = response.json()
    assert result["through"] == "2027-01-25" and result["centers"]["team 0"] == "Alpha"
    assert result["people"][0] == {"user_id": 1, "user": "Person 1", "hours": {"Beta": 3.5},
                                  "own": 5, "unassigned": 0}
    for edit in [{"start": "2027-01-02"}, {"end": "2027-01-12"}]:
        partial = client.get(api, params={**query, **edit})
        assert partial.status_code == 422 and "новый срез" in partial.json()["detail"]
    stale = client.get(api, params={**query, "end": "2027-01-26"})
    assert stale.status_code == 422 and "25.01.2027" in stale.json()["detail"]
    for invalid in [{"end": "2026-12-31"}, {"start": "2026-12-01"}, {"end": "2027-02-01"}]:
        assert client.get(api, params={**query, **invalid}).status_code == 422
    for role in ["Admin", "Finance"]:
        user["roles"] = [role]
        assert "Анализ списаний" not in client.get("/year-model/redmine").text
        assert client.get(page).status_code == client.get(api, params=query).status_code == 403


def test_analysis_uses_latest_capture_once_per_year_and_exact_days(environment, source, monkeypatch):
    client, _, engine = environment
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: date(2027, 2, 15))
    assert client.post("/api/year-model/import", json={**sample_import(), "year": 2026}).is_success
    with engine.begin() as conn:
        initial = conn.scalar(select(hours.reports.c["items"]))[0]
        for day, dates in [(date(2026, 12, 31), {"2":"9", "20":"2", "31":"0.5"}),
                           (date(2027, 1, 31), {"1":"1", "10":"3", "11":"8"})]:
            month = str(day.month)
            total = str(sum(map(float,dates.values())))
            row = dict(initial, hours=total, monthly_hours={month:total}, daily_hours={month:dates})
            conn.execute(insert(hours.reports).values(day=day, captured_at=datetime.now(UTC), entries=3, items=[row]))
    result = client.get("/api/year-model/redmine/analysis?start=2026-12-20&end=2027-01-10").json()
    assert result["snapshots"] == ["2026-12-31","2027-01-31"]
    person, = result["people"]
    assert person["hours"] == {"Beta":6.5}
    assert "daily_hours" not in client.get("/api/year-model/redmine").json()["items"][0]


def test_employee_center_is_not_an_error_even_in_old_report(environment, source):
    client, _, engine = environment
    with engine.begin() as conn:
        conn.execute(update(hours.reports).values(items=[
            {"project": "Project", "product": product, "hours": "5"} for product in ("D", "B")
        ]))
    special, other = client.get("/api/year-model/redmine").json()["items"]
    assert special["reason"] == ""
    assert "Нужен новый срез" in other["reason"]
    assert not other["can_reassign"]


def test_hours_missing_exact_pair_and_upgrading_legacy_mapping(environment, source):
    client, _, engine = environment
    api = "/api/year-model/redmine"
    rows = client.get(api).json()["items"]
    appearances = [{"user_id": 1, "user":"X", "product":p, "project":name,
                    "hours":"2", "monthly_hours":{"1":"2"}}
                   for p,name in [("~B","Project"), ("B","Legacy"), ("C","Unbound")]]
    with engine.begin() as conn:
        conn.execute(update(hours.reports).values(items=appearances))
    hours.save_centers([{"project":"Legacy","center":"Team 0"}])
    different, legacy, missing = client.get(api).json()["items"]
    assert "другому продукту" in different["reason"]
    assert "без продукта" in legacy["reason"] and legacy["legacy_id"]
    assert "Не назначен" in missing["reason"]
    assert all(item["can_reassign"] for item in (different, legacy, missing))
    assign = {"items":[{"project":"Legacy","product":"B","center_id":rows[0]["center_id"]}]}
    assert client.put(api+"/centers", json=dict(assign,only_unassigned=True)).status_code == 422
    assert client.put(api+"/centers", json=dict(assign,expected_center_id=legacy["legacy_id"])).status_code == 200
    assert client.get(api).json()["items"][1]["reason"] == ""
    assert len(client.get(api+"/centers").json()["items"]) == 5


def test_hours_ambiguous_team_and_legacy_snapshot(environment, source, monkeypatch):
    client, _, engine = environment
    original = hours.year_model_store.snapshot

    def duplicate(conn, year, *, kind):
        items = original(conn, year, kind=kind)
        if kind == "team":
            items.append({"name":"Team 2","direction_id":source["centers"]["team 0"]})
        return items

    monkeypatch.setattr(hours.year_model_store, "snapshot", duplicate)
    report = hours.get_report()
    assert "Несколько направлений" in report["items"][0]["reason"]
    assert report["items"][0]["can_reassign"]
    assert "team 2" not in report["destinations"]
    with engine.begin() as conn:
        conn.execute(update(hours.reports).values(items=[{"project":"Project","hours":"8"}]))
    row, = hours.get_report()["items"]
    assert row["ambiguous"] and "Нужен новый срез" in row["reason"]


@pytest.mark.parametrize("role", ["staff_given", "staff_received"])
def test_no_manual_edit_even_for_cfo(environment, role):
    client, user, _ = environment
    user.update(id=7, roles=["CFO"])
    t = next(t for t in snapshot(client)["items"] if t.get("team_role") == role)
    path = "/api/year-model/items/"+t["id"]
    data = {"name": t["name"], "direction_id": t["direction_id"]}
    for change in ({"monthly_cost": "1", "cost_month": 1}, {"monthly_costs": ["-1"]*12},
                   {"next_year_cost": "2"}, {"previous_year_cost": "-3"}):
        result = client.put(path, json={"year": 2027, "revision": 1, "kind": "team", "data": {**data, **change}})
        assert result.status_code == 422 and "Ручной ввод" in result.text
    assert client.put(path, json={"year": 2027, "revision": 1, "kind": "team",
                                  "data": {**data, "note": "Note"}}).status_code == 200


def test_favicons(environment):
    client, user, _ = environment
    user.update(id=7, roles=["CFO"])
    for page in ("/year-model", "/year-model/redmine", "/year-model/redmine/centers",
                 "/year-model/cost-centers", "/salaries"):
        assert 'rel="icon"' in client.get(page).text
    icon = client.get("/static/sms-icon.png")
    assert icon.status_code == 200 and icon.headers["content-type"] == "image/png"
