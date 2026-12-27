from datetime import UTC, datetime
from itertools import combinations

import pytest
from sqlalchemy import update

from src.redmine import year_model_crm as crm, year_model_store as store
from src.redmine.year_model import team_period_costs
from tests.test_year_model import environment, sample_import, seed_transfer, snapshot


SAVE = "/api/year-model/save-plan"
COPY = "/api/year-model/copy-plan"
IMPORT = "/api/year-model/import"
DELETE = "/api/year-model/plans/2027"
KINDS = ["direction", "team", "topic", "decision"]


def save(client, path=SAVE, **options):
    payload = {"year": 2027, "target_year": 2026, "as_of": snapshot(client)["today"], "kinds": KINDS}
    return client.post(path, json={**payload, **options})


def change(client, row, **fields):
    payload = {"kind": row["kind"], "year": row["year"], "revision": row["revision"], "data": {**row, **fields}}
    response = client.put("/api/year-model/items/" + row["id"], json=payload)
    assert response.status_code == 200, response.text


def confirmation(client, year=2027):
    return {"confirm_year": year, "revision": snapshot(client, year=year)["plan_revision"]}


def test_restore_team_from_backup_after_center_removed(environment):
    client, _, _ = environment
    backup = save(client, target_year=2027).json()
    team = next(i["data"] for i in backup["items"] if i["data"]["name"] == "Team 0")
    assert client.request("DELETE", DELETE, json=confirmation(client)).status_code == 200
    assert client.delete("/api/year-model/cost-centers/"+team["center_id"]).status_code == 200
    assert client.post(IMPORT, json=backup).status_code == 200
    restored = next(i for i in snapshot(client)["items"] if i["name"] == "Team 0")
    assert restored["center_id"] != team["center_id"]
    assert restored["monthly_costs"] == team["monthly_costs"]
    assert restored["center_id"] in {i["id"] for i in client.get("/api/year-model/cost-centers").json()["items"]}


def test_admin_can_delete_only_confirmed_current_plan_and_reuse_year(environment):
    client, _, engine = environment
    page = client.get("/year-model").text
    assert page.index('id="savePlan"') < page.index('id="deletePlan"') < page.index('id="export"')
    assert 'id="deletePlan" class="button"' in page
    assert "Экспорт плана" in page and "Сохранить план" not in page
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2024, 1, 1, tzinfo=UTC)))
    before = snapshot(client)
    assert save(client, COPY).status_code == 200
    other = snapshot(client, year=2026)
    request = confirmation(client)
    assert client.request("DELETE", DELETE, json={}).status_code == 422
    assert client.request("DELETE", DELETE, json={**request, "confirm_year": 2026}).status_code == 422
    assert client.request("DELETE", DELETE, json=request, headers={"Sec-Fetch-Site":"cross-site"}).status_code == 403
    assert snapshot(client)["items"] == before["items"]
    response = client.request("DELETE", DELETE, json=request)
    assert response.json() == {"year": 2027, "deleted": len(before["items"])}
    assert snapshot(client)["items"] == [] and snapshot(client)["plan_revision"] is None
    assert snapshot(client, year=2026)["items"] == other["items"]
    assert snapshot(client, as_of="2024-01-02")["items"] == before["items"]
    assert client.request("DELETE", DELETE, json=request).status_code == 409
    store._ready_engine = None
    assert snapshot(client)["items"] == []
    assert not client.post(IMPORT, json=sample_import()).json()["already_imported"]
    assert len(snapshot(client)["items"]) == len(before["items"])
    assert client.request("DELETE", DELETE, json=request).status_code == 409
    assert client.request("DELETE", DELETE, json=confirmation(client)).status_code == 200
    created = client.post("/api/year-model/items", json={"year":2027,"kind":"direction","data":{"name":"New"}})
    assert created.status_code == 200
    assert [d["name"] for d in snapshot(client)["directions"]] == ["New","Компания"]


@pytest.mark.parametrize("roles", [["Finance"], ["CFO"], ["Finance", "CFO"]])
def test_non_admin_cannot_delete_or_overwrite_even_with_revision(environment, roles):
    client, user, _ = environment
    user["roles"] = roles
    page = client.get("/year-model").text
    assert 'id="deletePlan"' not in page and "Экспорт плана" in page
    assert client.request("DELETE", DELETE, json=confirmation(client)).status_code == 403
    assert save(client, COPY).status_code == 200
    old = snapshot(client, year=2026)["items"]
    blocked = save(client, COPY)
    assert blocked.status_code == 409 and "X-Plan-Revision" not in blocked.headers
    assert save(client, COPY, replace=confirmation(client, 2026)).status_code == 403
    assert snapshot(client, year=2026)["items"] == old


@pytest.mark.parametrize("imported", [True, False])
def test_replace_only_the_confirmed_destination_with_selected_sections(environment, imported):
    client, _, _ = environment
    source = snapshot(client)["items"]
    if imported:
        assert save(client, COPY).status_code == 200
    else:
        assert client.post("/api/year-model/items", json={
            "year":2026,"kind":"direction","data":{"name":"Existing"}}).status_code == 200
    old = snapshot(client, year=2026)["items"]
    conflict = save(client, COPY, kinds=["decision"])
    assert conflict.status_code == 409
    replace = {"confirm_year":2026, "revision":conflict.headers["X-Plan-Revision"]}
    assert save(client, COPY, replace={**replace,"confirm_year":2027}).status_code == 422
    assert save(client, COPY, target_year=2027, replace=confirmation(client)).status_code == 422
    assert save(client, SAVE, replace=replace).status_code == 422
    assert client.post(IMPORT, json={**sample_import(), "replace":replace}).status_code == 422
    assert snapshot(client, year=2026)["items"] == old
    assert save(client, COPY, replace=replace, kinds=["decision"]).status_code == 200
    result = snapshot(client, year=2026)["items"]
    assert not {i["id"] for i in old} & {i["id"] for i in result}
    assert not any(i["kind"] == "topic" for i in result)
    assert [i["expected_date"] for i in result if i["kind"] == "decision"] == ["2026-03-01"]
    assert snapshot(client)["items"] == source
    assert save(client, COPY, replace=replace).status_code == 409
    assert snapshot(client, year=2026)["items"] == result


def test_plan_revision_detects_edits_while_confirming(environment):
    client, _, _ = environment
    assert save(client, COPY).status_code == 200
    revision = confirmation(client)
    change(client, snapshot(client)["directions"][0], note="Concurrent edit")
    assert client.request("DELETE", DELETE, json=revision).status_code == 409
    conflict = save(client, COPY, year=2026, target_year=2027)
    assert conflict.status_code == 409
    change(client, snapshot(client)["directions"][0]["events"][0], amount="78")
    before = snapshot(client)["items"]
    response = save(client, COPY, year=2026, target_year=2027,
                    replace={"confirm_year":2027,"revision":conflict.headers["X-Plan-Revision"]})
    assert response.status_code == 409 and "X-Plan-Revision" not in response.headers
    assert snapshot(client)["items"] == before


def test_replacement_rolls_back_deletion_and_partial_import_on_validation_error(environment, monkeypatch):
    client, _, _ = environment
    assert save(client, COPY).status_code == 200
    before = snapshot(client, year=2026)["items"]
    from src.redmine import year_model
    validate = year_model.validate_item

    def reject_topic(kind, *args):
        if kind == "topic":
            raise ValueError("Invalid topic")
        return validate(kind, *args)

    monkeypatch.setattr(year_model, "validate_item", reject_topic)
    response = save(client, COPY, replace=confirmation(client, 2026))
    assert response.status_code == 422 and "Invalid topic" in response.text
    assert snapshot(client, year=2026)["items"] == before
    assert client.post(IMPORT, json=save(client).json()).json()["already_imported"]


def test_plan_download_round_trip_keeps_company_teams_dates_and_notes(environment):
    client, _, _ = environment
    alpha, _, company = snapshot(client)["directions"]
    change(client, company, target="41", attention=True, note="Компания 2027")
    transfer = next(t for t in alpha["teams"] if t.get("team_role") == "staff_given")
    seed_transfer(client, alpha["id"], transfer["name"], monthly_costs=["1.123456"] * 12,
                  previous_year_cost="1", next_year_cost="-3")
    overhead = next(t for t in company["teams"] if t.get("team_role") == "company_overhead")
    change(client, overhead, monthly_costs=["-1.3"] * 12, note="Общие расходы")
    change(client, alpha["events"][0], expected_date="2027-03-15", date_precision="day",
           amount="0.12345678", note="- Deal: Beta.Topic 3\nTODO: проверить 2027", attention=True)
    change(client, alpha["events"][1], expected_date="2028-02-29", date_precision="day", confidence="none")
    change(client, company["events"][0], adjust_revenue=True, expected_date="2026-03-01")
    before = snapshot(client)
    response = save(client, skip_deals=False, transfer_costs=True, transfer_targets=True)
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


@pytest.mark.parametrize("options", [{}, {"transfer_targets": True}])
def test_revenue_targets_are_opt_in_only_across_years(environment, options):
    client, _, _ = environment
    company = next(d for d in snapshot(client)["directions"] if d.get("company"))
    change(client, company, target="41", note="Company note", attention=True)
    original = {d["name"]: d["target"] for d in snapshot(client)["directions"]}
    backup = save(client, target_year=2027).json()
    assert backup["company"]["target"] == "41"
    assert all(i["data"]["target"] == original[i["data"]["name"]]
               for i in backup["items"] if i["kind"] == "direction")
    exported = save(client, **options).json()
    if not options:
        assert "target" not in exported["company"]
        assert all("target" not in i["data"] for i in exported["items"] if i["kind"] == "direction")
    assert client.post(IMPORT, json=exported).status_code == 200
    assert save(client, COPY, target_year=2028, **options).status_code == 200
    for year in (2026, 2028):
        directions = snapshot(client, year=year)["directions"]
        for d in directions:
            assert d["target"] == (original[d["name"]] if options else "0")
            if d.get("company"):
                assert d["note"] == "Company note" and d["attention"]
        assert all(not any(team_period_costs(i)) for i in snapshot(client, year=year)["items"] if i["kind"] == "team")


@pytest.mark.parametrize("options", [{}, {"transfer_costs": True}])
def test_cross_year_team_costs_are_opt_in_for_json_and_direct_copy(environment, options):
    client, _, _ = environment
    rows = snapshot(client)["items"]
    team = next(i for i in rows if i["kind"] == "team" and not i.get("team_role"))
    change(client, team, monthly_costs=[str(-i) for i in range(1, 13)], previous_year_cost="4",
           next_year_cost="-7", note="Team note", attention=True)
    overhead = next(i for i in rows if i.get("team_role") == "company_overhead")
    change(client, overhead, monthly_costs=["-2"] * 12, previous_year_cost="-1", next_year_cost="2")
    source = snapshot(client)["items"]
    exported = save(client, **options).json()
    if not options:
        keys = {"monthly_cost", "monthly_costs", "previous_year_cost", "next_year_cost"}
        assert all(keys.isdisjoint(i["data"]) for i in exported["items"] if i["kind"] == "team")
    assert client.post(IMPORT, json=exported).status_code == 200
    assert save(client, COPY, target_year=2028, **options).status_code == 200
    for year in (2026, 2028):
        copied = snapshot(client, year=year)["items"]
        assert all(i["target"] == "0" for i in copied if i["kind"] == "direction")
        teams = [i for i in copied if i["kind"] == "team"]
        regular = next(i for i in teams if i["name"] == team["name"])
        assert regular["note"] == "Team note" and regular["attention"]
        if options:
            assert team_period_costs(regular) == [4, *range(-1, -13, -1), -7]
            common = next(i for i in teams if i.get("team_role") == "company_overhead")
            assert team_period_costs(common) == [-1, *([-2] * 12), 2]
        else:
            assert all(not any(team_period_costs(i)) for i in teams)
        assert {i["name"]: i["amount"] for i in copied if i["kind"] in ("topic", "decision")} == {
            i["name"]: i["amount"] for i in source if i["kind"] in ("topic", "decision")}
    assert snapshot(client)["items"] == source


def test_same_year_export_keeps_team_costs_without_opt_in(environment):
    client, _, _ = environment
    team = next(i for i in snapshot(client)["items"] if i["kind"] == "team" and not i.get("team_role"))
    change(client, team, monthly_costs=["-8"] * 12, previous_year_cost="3", next_year_cost="-4")
    exported = save(client, target_year=2027, kinds=["team"]).json()
    saved = next(i["data"] for i in exported["items"] if i["data"]["name"] == team["name"])
    assert team_period_costs(saved) == [3, *([-8] * 12), -4]


@pytest.mark.parametrize("kinds", [list(c) for size in range(1, 5) for c in combinations(KINDS, size)])
def test_selected_sections_import_with_required_parent_directions(environment, kinds):
    client, _, _ = environment
    response = save(client, kinds=kinds, shift_dates=False, transfer_targets=True)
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
    assert client.post(COPY, json={"year": 2027, "as_of": "2026-01-01", "target_year": 2026,
                                  "kinds": KINDS}).status_code == 403


@pytest.mark.parametrize("keep", [False, True])
def test_direct_copy_matches_file_with_and_without_deal_links(environment, keep):
    client, _, _ = environment
    alpha, _, company = snapshot(client)["directions"]
    link = "https://crm.example.org/crm/deal/details/12/"
    rules = [link, "- " + link, "-" + link]
    unchanged = ["CRM: Продукты = Тест", "-CRM: Продукты = Другой", "- Deal: Beta.Topic*",
                 "Обычный текст", "TODO: " + link, "//" + link, "/* CRM: Продукты = Нет */",
                 "https://example.org/", "- https://example.org/docs"]
    note = "\n".join(rules + unchanged)
    change(client, alpha["events"][0], note=note)
    change(client, company["events"][0], note="Minus decision: Alpha.Бюджет")
    before = snapshot(client)
    options = {"skip_deals": False} if keep else {}
    file = save(client, **options).json()
    expected = note if keep else "\n".join(["//" + line for line in rules] + unchanged)
    assert next(i for i in file["items"] if i["data"]["name"] == "Topic 0")["data"]["note"] == expected
    result = save(client, COPY, **options)
    assert result.status_code == 200 and result.json()["year"] == 2026
    after = snapshot(client, year=2026)
    assert len(after["items"]) == len(before["items"])
    topic = next(row for row in after["items"] if row["name"] == "Topic 0")
    assert topic["note"] == expected and topic["amount"] == "12.34" and topic["expected_date"] == "2026-04-01"
    sources = crm.topic_sources(topic, "")
    assert sources["deal_ids"] == sources["excluded_deal_ids"] == ({12} if keep else set())
    assert sources["products"] == {"Тест"} and sources["excluded_products"] == {"Другой"}
    assert sources["references"] == [(6, "Beta.Topic*")]
    assert next(r for r in after["items"] if r["kind"] == "decision")["note"] == "Minus decision: Alpha.Бюджет"
    assert save(client, COPY, **options).status_code == 409
    assert snapshot(client, year=2026)["items"] == after["items"]
    assert snapshot(client)["items"] == before["items"]


def test_copy_only_selected_data_to_empty_year(environment):
    client, _, _ = environment
    assert save(client, COPY, target_year=2027).status_code == 422
    assert save(client, COPY, kinds=[]).status_code == 422
    assert save(client, COPY, kinds=["topic"], shift_dates=False).status_code == 200
    result = snapshot(client, year=2026)
    assert all(d["target"] == "0" for d in result["directions"])
    assert not any(i["kind"] == "decision" or i["kind"] == "team" and not i.get("team_role") for i in result["items"])
    assert [r["expected_date"] for r in result["items"] if r["kind"] == "topic"] == ["2027-04-01"] * 4
    assert client.post("/api/year-model/items", json={"year": 2025, "kind": "direction",
                                                     "data": {"name": "Не трогать"}}).status_code == 200
    saved = snapshot(client, year=2025)["items"]
    assert save(client, COPY, target_year=2025).status_code == 409
    assert snapshot(client, year=2025)["items"] == saved


def test_comments_survive_transfer_including_multiline_boundaries():
    url = "https://crm.example.org/crm/deal/details/12/"
    note = (f"{url} /* причины\n{url}\n*/ - Deal: Alpha.*\nПродукты: Старый формат\n"
            f"Ссылка: {url}, ещё {url}\nTODO: {url}\nобычный текст")
    updated = crm.comment_deal_links(note)
    parsed = crm.topic_sources({"note": updated}, "")
    assert not parsed["deal_ids"] and parsed["references"] == [(3, "Alpha.*")]
    assert parsed["products"] == {"Старый формат"}
    assert f"/* причины\n{url}\n*/" in updated
    assert updated.endswith(f"Ссылка: /* {url} */, ещё /* {url} */\nTODO: {url}\nобычный текст")
    assert crm.comment_deal_links(updated) == updated


def test_copy_does_not_truncate_long_note_or_partially_create_year(environment):
    client, _, _ = environment
    event = snapshot(client)["directions"][0]["events"][0]
    change(client, event, note="https://crm.example.org/crm/deal/details/12/\n".ljust(12000, "а"))
    for path in (COPY, SAVE):
        response = save(client, path)
        assert response.status_code == 422 and event["name"] in response.json()["detail"]
    assert not snapshot(client, year=2026)["items"]
