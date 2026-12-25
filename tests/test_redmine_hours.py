from datetime import date
from threading import Event
from unittest.mock import MagicMock

import pytest

from src.redmine import capture_bitrix_snapshots as jobs, redmine_hours as hours
from src.redmine.config import Config
from tests.test_sync_notifications import deliveries
from tests.test_year_model import environment


API = "/api/year-model/redmine"
DAY = date(2026, 12, 25)


def entry(n, user=1, project=3, amount="1.25", spent="2026-01-01"):
    return {"id": n, "user": {"id": user, "name": "Example"},
            "project": {"id": project, "name": f"Project {project}"}, "hours": amount, "spent_on": spent}


def page(rows, total, offset=0):
    response = MagicMock(status_code=200)
    response.json.return_value = {"time_entries": rows, "total_count": total, "offset": offset}
    return response


@pytest.fixture
def redmine(monkeypatch):
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: DAY)
    monkeypatch.setattr(hours, "loadConfig", lambda: Config(redmineUrl="https://example.org/redmine/", apiKey="test"))
    session = MagicMock()
    session.__enter__.return_value = session
    monkeypatch.setattr(hours, "buildSession", lambda key: session)
    return session


def test_report_from_january_through_today_grouped_by_id_and_mailed(environment, redmine, deliveries):
    client, _, _ = environment
    assert client.get(API).json()["dates"] == []
    redmine.get.side_effect = [page([entry(1), entry(2, amount="0.35", spent=DAY.isoformat())], 4),
                               page([entry(3, user=2), entry(4, project=4)], 4, 2)]
    result = hours.capture_hours()
    assert result["total_hours"] == "4.10"
    assert result["hours_projects"] == result["hours_users"] == 2
    for call, offset in zip(redmine.get.call_args_list, (0, 2), strict=True):
        assert call.args[0] == "https://example.org/redmine/time_entries.json"
        params = call.kwargs["params"]
        assert (params["from"], params["to"], params["offset"]) == ("2026-01-01", DAY.isoformat(), offset)
        assert "project_id" not in params
    assert len(deliveries) == 1
    assert "Redmine: Успешно" in deliveries[0][1]
    assert "Всего часов: 4.10" in deliveries[0][2] and "Example" not in deliveries[0][2]
    data = client.get(API).json()
    assert data["day"] == "2026-12-25" and data["entries"] == 4
    assert [item["hours"] for item in data["items"]] == ["1.60", "1.25", "1.25"]
    assert client.get(API+"?day=2026-01-03").status_code == 404


def test_same_day_replaces_atomically_and_new_year_preserves_history(environment, redmine, deliveries, monkeypatch):
    client, _, _ = environment
    redmine.get.side_effect = [page([entry(1)], 1), page([entry(2, amount=4)], 1),
                               page([entry(4)], 2), page([], 2, 1), page([], 0)]
    hours.capture_hours()
    hours.capture_hours()
    with pytest.raises(ValueError):
        hours.capture_hours()
    assert "Ошибка" in deliveries[-1][1]
    assert client.get(API).json()["items"][0]["hours"] == "4"
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: date(2027, 1, 1))
    hours.capture_hours()
    assert redmine.get.call_args.kwargs["params"]["from"] == "2027-01-01"
    assert client.get(API).json() == {"dates": ["2027-01-01", "2026-12-25"], "items": [], "entries": 0, "day": "2027-01-01"}
    assert client.get(API+"?day=2026-12-25").json()["entries"] == 1


@pytest.mark.parametrize("last", [entry(1), entry(2, spent="2025-12-31"), entry(2, spent="2026-12-26")])
def test_reject_repeated_and_out_of_range_entries(redmine, last):
    redmine.get.side_effect = [page([entry(1)], 2), page([last], 2, 1)]
    with pytest.raises(ValueError):
        hours.read_hours(redmine, "https://example.org", DAY)


def test_centers_merge_and_match_without_touching_snapshots(environment, redmine, deliveries):
    client, user, _ = environment
    url = API+"/centers"
    assert 'href="/year-model/redmine"' in client.get("/year-model").text
    assert client.get("/year-model/redmine").status_code == 200
    assert client.get("/year-model/redmine/centers").status_code == 200
    redmine.get.return_value = page([entry(1)], 1)
    hours.capture_hours()
    assert client.get(url).json() == {"items": [], "projects": ["Project 3"]}
    a = {"project": "Project 3", "center": "One"}
    b = {"project": "Other", "center": "Two"}
    update = {"project": " project   3 ", "center": "Third"}
    assert client.put(url, json={"items": [a, b, a]}).json() == {"saved": 2}
    assert client.put(url, json={"items": [update, a]}).status_code == 422
    assert client.put(url, json={"items": [dict(a, center=" ")]}).status_code == 422
    assert client.get(API).json()["items"][0]["center"] == "One"
    assert client.put(url, json={"items": [update]}).json() == {"saved": 1}
    assert len(client.get(url).json()["items"]) == 2
    assert client.get(API).json()["items"][0]["center"] == "Third"
    assert client.put(url, json={"items": [a]}, headers={"Origin": "https://other.test"}).status_code == 403
    for role in ("CFO", "Finance"):
        user["roles"] = [role]
        assert client.get(API).status_code == 200
    user["roles"] = []
    for endpoint in (API, url, "/year-model/redmine", "/year-model/redmine/centers"):
        assert client.get(endpoint).status_code == 403
    assert client.put(url, json={"items": [a]}).status_code == 403


@pytest.mark.parametrize("failure", [None, "bitrix", "redmine"])
def test_cron_runs_both_even_on_failure(monkeypatch, failure):
    launched = Event()
    captured = []

    def read():
        launched.set()
        captured.append("redmine")
        if failure == "redmine":
            raise RuntimeError("redmine")
        return {}

    def crm():
        assert launched.wait(timeout=3)
        captured.append("bitrix")
        if failure == "bitrix":
            raise RuntimeError("bitrix")
        return {}

    monkeypatch.setattr(jobs, "runBitrixSnapshotCaptureJob", crm)
    monkeypatch.setattr(jobs, "capture_hours", read)
    monkeypatch.setattr("sys.argv", ["capture_bitrix_snapshots"])
    if failure:
        with pytest.raises(RuntimeError, match=failure):
            jobs.main()
    else:
        jobs.main()
    assert sorted(captured) == ["bitrix", "redmine"]
