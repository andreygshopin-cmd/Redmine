from datetime import date
from threading import Barrier, Event
from unittest.mock import MagicMock

import pytest
from requests import Timeout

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


def products_page(*values, offset=0, total=None):
    response = MagicMock(status_code=200)
    response.json.return_value = {
        "projects": [{"id": key, "custom_fields": [{"id": 70, "name": "Продукт", "value": name}]}
                     for key, name in values],
        "offset": offset, "total_count": len(values) if total is None else total,
    }
    return response


@pytest.fixture
def redmine(monkeypatch):
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: DAY)
    monkeypatch.setattr(hours, "sleep", lambda _: None)
    monkeypatch.setattr(hours, "_manual_status", {"state": "idle"})
    monkeypatch.setattr(hours, "loadConfig", lambda: Config(redmineUrl="https://example.org/redmine/", apiKey="test"))
    session = MagicMock()
    session.__enter__.return_value = session
    monkeypatch.setattr(hours, "buildSession", lambda key: session)
    return session


def test_report_from_january_through_today_grouped_by_id_and_mailed(environment, redmine, deliveries):
    client, _, _ = environment
    assert client.get(API).json()["dates"] == []
    redmine.get.side_effect = [page([entry(1)], 3), page([entry(3, user=2), entry(4, project=4)], 3, 1),
                               *[page([], 0) for _ in range(10)],
                               page([entry(2, amount="0.35", spent=DAY.isoformat())], 1),
                               products_page((3, "A"), (4, ""))]
    result = hours.capture_hours()
    assert result["total_hours"] == "4.10"
    assert result["hours_projects"] == result["hours_users"] == 2
    calls = redmine.get.call_args_list[:-1]
    assert redmine.get.call_args.args[0] == "https://example.org/redmine/projects.json"
    assert redmine.get.call_args.kwargs["params"]["limit"] == 100
    assert len(calls) == 13
    assert [call.kwargs["params"]["from"] for call in calls[1:]] == [f"2026-{m:02d}-01" for m in range(1, 13)]
    assert calls[0].kwargs["params"]["to"] == "2026-01-31"
    assert calls[2].kwargs["params"]["to"] == "2026-02-28"
    assert calls[-1].kwargs["params"]["to"] == DAY.isoformat()
    for index, call in enumerate(calls):
        assert call.args[0] == "https://example.org/redmine/time_entries.json"
        params = call.kwargs["params"]
        assert params["offset"] == (1 if index == 1 else 0)
        assert params["limit"] == 20_000
        assert "project_id" not in params
    assert len(deliveries) == 1
    assert "Redmine: Успешно" in deliveries[0][1]
    assert "Всего часов: 4.10" in deliveries[0][2] and "Example" not in deliveries[0][2]
    data = client.get(API).json()
    assert data["day"] == "2026-12-25" and data["entries"] == 4
    assert [item["hours"] for item in data["items"]] == ["1.60", "1.25", "1.25"]
    assert [item["product"] for item in data["items"]] == ["A", "A", "[отсутствует]"]
    assert client.get(API+"?day=2026-01-03").status_code == 404


def test_time_entry_batch_uses_twenty_thousand_then_remainder(redmine):
    first = page([entry(i) for i in range(20_000)], 20_001)
    first.json.return_value["limit"] = 20_000
    redmine.get.side_effect = [first, page([entry(20_000)], 20_001, 20_000)]
    items, count = hours.read_hours(redmine, "https://example.org", date(2026, 1, 31))
    assert count == 20_001 and items[0]["monthly_hours"] == {"1": "25001.25"}
    assert [(c.kwargs["params"]["offset"], c.kwargs["params"]["limit"])
            for c in redmine.get.call_args_list] == [(0, 20_000), (20_000, 20_000)]


def test_capped_server_fetches_three_pages_concurrently_and_counts_each_once(redmine):
    barrier = Barrier(3, timeout=5)
    third_ready = Event()
    sessions = [redmine, MagicMock(), MagicMock()]

    def respond(url, params, **kwargs):
        offset = params["offset"]
        assert params["limit"] == (100 if offset else 20_000)
        if offset in (100, 200, 300):
            barrier.wait()
            if offset == 100:
                assert third_ready.wait(5)
            elif offset == 300:
                third_ready.set()
        response = page([entry(i) for i in range(offset, min(offset+100, 451))], 451, offset)
        response.json.return_value["limit"] = 100
        return response

    for session in sessions:
        session.get.side_effect = respond
    progress = []
    items, count = hours.read_hours(redmine, "https://example.org", date(2026, 1, 31),
                                    progress.append, extra_sessions=sessions[1:])
    assert count == 451 and items[0]["monthly_hours"] == {"1": "563.75"}
    assert [len(s.get.call_args_list) for s in sessions] == [3, 1, 1]
    assert "Redmine выдаёт по 100" in progress[1]


@pytest.mark.parametrize("error", [MagicMock(status_code=413), Timeout()])
def test_large_request_rejected_retries_with_old_limit(redmine, error):
    redmine.get.side_effect = [error, page([entry(1)], 1)]
    _, count = hours.read_hours(redmine, "https://example.org", date(2026, 1, 31))
    assert count == 1
    assert [c.kwargs["params"]["limit"] for c in redmine.get.call_args_list] == [20_000, 100]


def test_same_day_replaces_atomically_and_new_year_preserves_history(environment, redmine, deliveries, monkeypatch):
    client, _, _ = environment
    empty = [page([], 0)] * 11 + [products_page((3, "A"))]
    redmine.get.side_effect = [page([entry(1)], 1), *empty, page([entry(2, amount=4)], 1), *empty,
                               *([page([entry(4)], 2), page([], 2, 1)] * 4), page([], 0)]
    hours.capture_hours()
    hours.capture_hours()
    with pytest.raises(ValueError):
        hours.capture_hours()
    assert "Ошибка" in deliveries[-1][1]
    assert len(deliveries) == 3
    for detail in ("Месяц 01.2026", "попытка 4/4", "Позиция: 1", "ожидалось 2", "Получено в пакете: 0"):
        assert detail in deliveries[-1][2]
    assert client.get(API).json()["items"][0]["hours"] == "4"
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: date(2027, 1, 1))
    hours.capture_hours()
    assert redmine.get.call_args.kwargs["params"]["from"] == "2027-01-01"
    assert client.get(API).json() == {"dates": ["2027-01-01", "2026-12-25"], "items": [], "entries": 0, "day": "2027-01-01"}
    assert client.get(API+"?day=2026-12-25").json()["entries"] == 1


@pytest.mark.parametrize("last", [entry(1), entry(2, spent="2025-12-31"), entry(2, spent="2026-12-26")])
def test_reject_repeated_and_out_of_range_entries(redmine, last):
    redmine.get.side_effect = [page([entry(1)], 2), page([last], 2, 1)] * 4
    with pytest.raises(ValueError):
        hours.read_hours(redmine, "https://example.org", DAY)


def test_assign_missing_center_applies_to_project_without_overwriting_other_edits(environment, redmine, deliveries):
    client, _, _ = environment
    model = client.get("/year-model").text
    assert "К проектам" not in model and '<a href="/" class="brand">' in model
    redmine.get.side_effect = [page([entry(1), entry(2, user=2), entry(3, project=5)], 3),
                               *[page([], 0) for _ in range(11)], products_page((3, "A"), (5, "B"))]
    hours.capture_hours()
    url = API + "/centers"
    assert '<select id="center" required>' in client.get("/year-model/redmine").text
    assert '<select id="center" required>' in client.get("/year-model/redmine/centers").text
    payload = {"only_unassigned": True, "items": [{"product": "A", "project": "project  3", "center": "Alpha"}]}
    assert client.put(url, json=payload).status_code == 422
    assert client.put(url, json={"create_missing": True, "items": [{"project": "Other", "center": "Alpha"}]}).status_code == 200
    assert client.put(url, json=payload).json() == {"saved": 1}
    payload["items"][0]["center"] = "Beta"
    conflict = client.put(url, json=payload)
    assert conflict.status_code == 422 and "уже назначен" in conflict.json()["detail"]
    report = client.get(API, params={"day": DAY.isoformat()}).json()
    assert [i["center"] for i in report["items"]] == ["Alpha", "Alpha", ""]
    assert report["entries"] == 3
    assert client.put(url, json={"create_missing": True, "items": payload["items"]}).status_code == 200
    assert client.get(API).json()["items"][0]["center"] == "Beta"


def test_centers_merge_and_match_without_touching_snapshots(environment, redmine, deliveries):
    client, user, _ = environment
    url = API+"/centers"
    assert 'href="/year-model/redmine"' in client.get("/year-model").text
    assert client.get("/year-model/redmine").status_code == 200
    assert client.get("/year-model/redmine/centers").status_code == 200
    redmine.get.side_effect = [page([entry(1)], 1), *[page([], 0) for _ in range(11)], products_page((3, "A"))]
    hours.capture_hours()
    assert client.get(url).json() == {"items": [], "projects": ["Project 3"], "products": ["A"]}
    a = {"product": "A", "project": "Project 3", "center": "One"}
    b = {"project": "Other", "center": "Two"}
    update = {"product": "a", "project": " project   3 ", "center": "Third"}
    assert client.put(url, json={"create_missing": True, "items": [a, b, a]}).json() == {"saved": 2}
    assert client.put(url, json={"items": [update, a]}).status_code == 422
    assert client.put(url, json={"items": [dict(a, center=" ")]}).status_code == 422
    assert client.get(API).json()["items"][0]["center"] == "One"
    assert client.put(url, json={"create_missing": True, "items": [update]}).json() == {"saved": 1}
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


@pytest.mark.parametrize("failure", [
    page([], 2, 1), page([], 3, 1), page([], 2, 0), page([entry(2), entry(3)], 2, 1),
    page(None, 2, 1), MagicMock(status_code=503), Timeout("secret"),
])
def test_retry_only_failed_month_and_discard_partial_rows(redmine, failure):
    jan = entry(1, spent="2024-01-31")
    feb = entry(2, spent="2024-02-29")
    redmine.get.side_effect = [page([jan], 1), page([feb], 2), failure, page([feb], 1), page([], 0)]
    progress = []
    items, count = hours.read_hours(redmine, "https://example.org", date(2024, 3, 1), progress.append)
    assert count == 2 and len(items) == 1 and items[0]["hours"] == 2.5
    assert items[0]["monthly_hours"] == {"1": "1.25", "2": "1.25"}
    calls = [call.kwargs["params"] for call in redmine.get.call_args_list]
    assert [(call["to"], call["offset"]) for call in calls] == [
        ("2024-01-31", 0), ("2024-02-29", 0), ("2024-02-29", 1), ("2024-02-29", 0), ("2024-03-01", 0)]
    assert "02.2024, попытка 2/4" in progress[3]


def test_no_duplicate_ids_between_months(redmine):
    redmine.get.side_effect = [page([entry(1)], 1)] + [page([entry(1, spent="2026-02-01")], 1)] * 4
    with pytest.raises(hours.HoursPageError, match="Повтор записи"):
        hours.read_hours(redmine, "https://example.org", DAY)


def test_manual_capture_only_admin_and_independent_of_bitrix(environment, redmine, deliveries, monkeypatch):
    client, user, _ = environment
    url = API + "/capture"
    for role in ("CFO", "Finance"):
        user["roles"] = [role]
        assert 'id="capture"' not in client.get("/year-model/redmine").text
        assert client.post(url).status_code == client.get(url).status_code == 403
    user["roles"] = ["Admin"]
    user["must_change_password"] = True
    assert client.post(url).status_code == 403
    user["must_change_password"] = False
    assert client.post(url, headers={"Origin": "https://other.test"}).status_code == 403
    assert client.post(url, headers={"Sec-Fetch-Site": "cross-site"}).status_code == 403
    assert 'id="capture"' in client.get("/year-model/redmine").text
    assert 'id="capture"' not in client.get("/year-model/redmine/centers").text
    assert client.get(url).json()["state"] == "idle"
    crm = MagicMock()
    monkeypatch.setattr(jobs, "runBitrixSnapshotCaptureJob", crm)
    redmine.get.side_effect = [MagicMock(status_code=401), page([entry(1)], 2), page([], 2, 1),
                               page([entry(1)], 1), *[page([], 0) for _ in range(11)], products_page((3, "A"))]
    assert client.post(url).status_code == 202
    assert redmine.get.call_count == 1
    assert "HTTP 401" in client.get(url).json()["message"]
    assert client.post(url).json()["state"] == "running"
    status = client.get(url).json()
    assert status["state"] == "done" and status["result"]["time_entries"] == 1
    assert client.get(API).json()["items"][0]["hours"] == "1.25"
    assert len(deliveries) == 2 and "Успешно" in deliveries[-1][1]
    crm.assert_not_called()


def test_same_project_name_in_two_products_has_two_independent_links(environment, redmine, deliveries):
    client, _, _ = environment
    other = entry(2, project=4, amount=5)
    other["project"]["name"] = "Project 3"
    redmine.get.side_effect = [page([entry(1), other], 2), *[page([], 0) for _ in range(11)],
                               products_page((3, "A"), total=2), products_page((4, "B"), offset=1, total=2)]
    hours.capture_hours()
    url = API+"/centers"
    a = {"product": "A", "project": "Project 3", "center": "Team 0"}
    b = {"product": "B", "project": "Project 3", "center": "Team 1"}
    legacy = {"project": "Project 3", "center": "Team 0"}
    assert client.put(url, json={"items": [legacy]}).status_code == 200
    assert client.put(url, json={"items": [a, b]}).json() == {"saved": 2}
    assert len(client.get(url).json()["items"]) == 2
    assert client.put(url, json={"items": [legacy]}).status_code == 422
    assert client.put(url, json={"items": [dict(a, product=" a ", center="Team 2")]}).status_code == 200
    assert [(row["product"], row["center"], row["hours"]) for row in client.get(API).json()["items"]] == [
        ("A", "Team 2", "1.25"), ("B", "Team 1", "5")]
    redmine.get.side_effect = [page([entry(3)], 1), *[page([], 0) for _ in range(11)], MagicMock(status_code=403)]
    with pytest.raises(hours.HoursPageError, match="403"):
        hours.capture_hours()
    assert len(client.get(API).json()["items"]) == 2


def test_product_details_fallback_and_multivalue(redmine):
    detail = MagicMock(status_code=200)
    detail.json.return_value = {"project": {"id": 11, "custom_fields": [{"id": 70, "value": ["A", "B"]}]}}
    redmine.get.side_effect = [products_page(), detail]
    rows = [{"project_id": 11}, {"project_id": 11}]
    hours.attach_products(redmine, "https://example.org", rows)
    assert redmine.get.call_args.args[0].endswith("/projects/11.json")
    assert [row["product"] for row in rows] == ["A,B", "A,B"]


def dated(n, stamp, **kwargs):
    return dict(entry(n, **kwargs), updated_on=f"2026-03-{stamp:02d}T10:00:00Z")


def test_project_list_500_uses_details_by_id_without_losing_month(environment, redmine, deliveries, monkeypatch):
    monkeypatch.setattr(hours, "getSnapshotBusinessDate", lambda: date(2026, 1, 31))
    rows = [dated(i, 10-i) for i in range(1, 6)]
    redmine.get.side_effect = [page(rows, 5), *[MagicMock(status_code=500)]*8]
    with pytest.raises(hours.HoursPageError, match="№3.*500"):
        hours.capture_hours()
    assert hours.get_report()["day"] is None
    detail = MagicMock(status_code=200)
    detail.json.return_value = {"project": {"id": 3, "name": "Renamed", "custom_fields": [{"id": 70, "value": "A"}]}}
    redmine.get.side_effect = [page(rows[:2], 5), *[MagicMock(status_code=500)]*4, detail]
    result = hours.capture_hours()
    assert result["incremental_months"] == 1
    assert result["downloaded"] == 2 and result["reused"] == 3
    assert result["total_hours"] == "6.25"
    assert "Повторно использовано записей: 3" in deliveries[-1][2]
    assert redmine.get.call_args.args[0].endswith("/projects/3.json")
    assert "status" not in redmine.get.call_args_list[-2].kwargs["params"]
    item, = hours.get_report()["items"]
    assert (item["product"], item["project"]) == ("A", "Renamed")


def test_pre_daily_checkpoint_is_refreshed_and_subsequent_date_edit_moves_hours(environment, redmine):
    start, day = date(2026, 1, 1), date(2026, 1, 31)
    with hours.storage().begin() as conn:
        conn.execute(hours.month_cache.insert().values(
            month=start, through=day, source="demo", data={"records": {"1": [3, 1, "1.25"]}}))
    rows = [dated(1, 5), dated(2, 4), dated(3, 3, spent="2026-01-15")]
    redmine.get.side_effect = [page(rows, 3)]
    stats = {}
    items, _ = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert stats["full_months"] == 1
    assert items[0]["daily_hours"] == {"1": {"1": "2.50", "15": "1.25"}}
    redmine.get.side_effect = [page([dated(1, 6, spent="2026-01-15"), rows[1]], 3)]
    items, _ = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert stats["reused"] == 1 and stats["incremental_months"] == 1
    assert items[0]["daily_hours"] == {"1": {"1": "1.25", "15": "2.50"}}
    assert items[0]["monthly_hours"] == {"1": "3.75"}


def test_incremental_edit_add_and_tied_update_boundary(environment, redmine):
    day = date(2026, 1, 31)
    rows = [dated(i, 10-i) for i in range(1, 6)]
    redmine.get.side_effect = [page(rows, 5)]
    hours.read_hours(redmine, "url", day, source="demo")
    assert redmine.get.call_args.kwargs["params"]["sort"].startswith("updated_on:desc")
    stats = {}
    redmine.get.side_effect = [page([dated(6, 14), rows[0]], 6),
                               page([dated(5, 9, amount="2.75"), rows[1]], 6, 2),
                               page([dated(6, 14)], 6)]
    items, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert count == 6 and items[0]["hours"] == 9
    assert stats["reused"] == 2 and stats["downloaded"] == 5
    redmine.get.side_effect = [page([dated(2, 15, project=7, amount="5"), dated(6, 14), rows[0]], 6)]
    items, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert {r["project_id"]: r["hours"] for r in items} == {3: 7.75, 7: 5}
    assert count == 6 and stats["reused"] == 3


def test_deletion_and_new_entry_with_same_count_refresh_only_affected_month(environment, redmine):
    day = date(2026, 2, 28)
    jan = [dated(1, 6), dated(2, 5), dated(3, 4)]
    feb = [dated(i, 13-i, spent="2026-02-01") for i in (4, 5, 6)]
    redmine.get.side_effect = [page(jan, 3), page(feb, 3)]
    hours.read_hours(redmine, "url", day, source="demo")
    stats = {}
    moved = dated(4, 12, amount="6")
    redmine.get.side_effect = [page([moved, *jan[:2]], 3), page([moved, *jan[:2]], 3),
                               page(feb[1:], 2), page(feb[1:], 2)]
    items, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert count == 5 and stats["full_months"] == 2
    assert items[0]["monthly_hours"] == {"1": "8.50", "2": "2.50"}
    assert items[0]["daily_hours"] == {"1": {"1":"8.50"}, "2": {"1":"2.50"}}
    redmine.get.side_effect = [page(jan[:2], 2), page(jan[:2], 2), page(feb[1:], 2)]
    items, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert count == 4 and stats["full_months"] == 1 and stats["incremental_months"] == 1


def test_edits_during_download_restart_month_before_caching(environment, redmine):
    changed = dated(1, 7, amount="4")
    redmine.get.side_effect = [page([dated(1, 5)], 2), page([dated(2, 4)], 2, 1),
                               page([changed], 2), page([changed, dated(2, 4)], 2)]
    stats = {}
    items, count = hours.read_hours(redmine, "url", date(2026, 1, 31), source="demo", stats=stats)
    assert count == 2 and items[0]["hours"] == 5.25
    assert redmine.get.call_args_list[2].kwargs["params"]["limit"] == 1
    assert stats["cached_months"] == 1


def test_legacy_server_reuses_history_but_refreshes_current_month_and_supports_full(environment, redmine):
    day = date(2026, 2, 20)
    jan = [entry(i) for i in range(1, 6)]
    feb = [entry(6, spent="2026-02-10")]
    stats = {}
    redmine.get.side_effect = [page(jan, 5), page(feb, 1)]
    hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert stats["cached_months"] == 2
    redmine.get.side_effect = [page(jan[:2], 5), page(feb, 1)]
    items, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert count == 6 and items[0]["hours"] == 7.5
    assert stats["sampled_months"] == 1 and stats["reused"] == 3 and stats["full_months"] == 1
    redmine.get.side_effect = [page(jan[:2], 4), page(jan[:4], 4), page(feb, 1)]
    _, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats)
    assert count == 5 and stats["full_months"] == 2
    redmine.get.side_effect = [page([*jan[:3], entry(4, amount=3)], 4), page(feb, 1)]
    items, count = hours.read_hours(redmine, "url", day, source="demo", stats=stats, full=True)
    assert items[0]["hours"] == 8 and stats["reused"] == 0
    redmine.get.side_effect = [page(jan[:4], 4), page(feb, 1)]
    items, count = hours.read_hours(redmine, "url", date(2026, 2, 21), source="demo", stats=stats)
    assert items[0]["hours"] == 6.25 and stats["full_months"] == 2


def test_unsorted_updates_and_other_source_cannot_reuse_checkpoint(environment, redmine):
    day = date(2026, 1, 31)
    stats = {}
    for source, stamps in [("demo", [1, 3]), ("demo", [3, 1]), ("other", [3, 1])]:
        redmine.get.side_effect = [page([dated(i, stamp) for i, stamp in enumerate(stamps)], 2)]
        hours.read_hours(redmine, "url", day, source=source, stats=stats)
        assert stats["full_months"] == 1


@pytest.mark.parametrize("options, expected_full", [({}, False), ({"full": True}, True)])
def test_manual_capture_cannot_be_started_twice(redmine, options, expected_full):
    tasks = MagicMock()
    assert hours.start_manual_capture(tasks, **options)["state"] == "running"
    assert hours.start_manual_capture(tasks)["state"] == "running"
    tasks.add_task.assert_called_once_with(hours._run_manual_capture, expected_full)


@pytest.mark.parametrize("failure", [None, "bitrix", "redmine"])
def test_cron_runs_both_even_on_failure(monkeypatch, failure):
    launched = Event()
    captured = []

    def read(*, full):
        assert full is True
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
