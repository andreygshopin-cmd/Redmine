from datetime import UTC, date, datetime

import pytest
from sqlalchemy import insert, update

from src.redmine import redmine_hours as hours
from tests.test_year_model import environment, snapshot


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
            "lines": [{"row": 0, "origin": origin, "rubles": 3500}, {"row": 1, "origin": origin, "rubles": 400}]}}


def test_cross_direction_transfer_and_private_details(environment, source):
    client, user, _ = environment
    assert [row["hours"] for row in source["rows"]] == ["3.5", "2"]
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
        assert result.json()["detail"] == {"day": "2027-01-25", "rubles": sign * 3900, "people": [
            {"name": "Person 1", "rubles": sign * 3500, "hours": "3.5"},
            {"name": "Person 2", "rubles": sign * 400, "hours": "2"}]}
        assert client.get(endpoint+"?month=2").json()["detail"] is None
        assert client.get(endpoint+"?month=1&revision=1").status_code == 409
        history = client.get("/api/year-model/items/"+row["id"]+"/history").text
        assert "Person 1" not in history and "transfer_refs" not in history
        for roles in (["Admin"], ["Finance"]):
            user["roles"] = roles
            assert client.get(endpoint+"?month=1").status_code == 403
        user["roles"] = ["CFO"]
    assert client.put(PATH, json=transfer_payload(client.get(PATH).json()["transfers"])).json() == {"updated": 0}


def test_reject_stale_or_invalid_batch_without_writing_payroll(environment, source):
    client, _, _ = environment
    before = snapshot(client)
    team = client.get(PATH).json()["teams"][0]
    payload = transfer_payload(source)
    payload["teams"] = [{"id": team["id"], "revision": team["revision"], "rubles": [-100]*14}]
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
