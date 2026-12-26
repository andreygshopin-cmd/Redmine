from datetime import UTC, datetime
from io import BytesIO
import json

import pytest
from openpyxl import load_workbook
from sqlalchemy import text, update

from src.redmine import bitrix_client, db, year_model_store as store
from tests.test_year_model import environment, snapshot


@pytest.fixture
def saved_model(environment, monkeypatch):
    client, _, engine = environment

    def unexpected(*args, **kwargs):
        pytest.fail("Historical CRM data must not depend on Bitrix or today's company dictionary")

    monkeypatch.setattr(bitrix_client, "callBitrixRestMethod", unexpected)
    monkeypatch.setattr(db, "getBitrixCompanyNamesByIds", unexpected)
    direction = snapshot(client)["directions"][0]["id"]
    data = {"name": "План", "amount": "5", "confidence": "high", "direction_id": direction,
            "note": "CRM: Продукты = АСУРЭО-ТП", "expected_date": "2027-01-01"}
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": "topic", "data": data})
    assert response.status_code == 200
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 9, 1, tzinfo=UTC)))
        conn.exec_driver_sql("""CREATE TABLE bitrix_deal_snapshot_runs (
            id INTEGER, captured_for_date DATE, total_deals INTEGER, stage_catalog TEXT)""")
        conn.exec_driver_sql("""CREATE TABLE bitrix_crm_snapshot_runs (
            id INTEGER, captured_for_date DATE, entity_type TEXT, total_items INTEGER)""")
        conn.exec_driver_sql("""CREATE TABLE bitrix_deal_snapshot_items (
            snapshot_run_id INTEGER, deal_id INTEGER, title TEXT, products TEXT, product_labels TEXT,
            category_id INTEGER, category_name TEXT, stage_id TEXT, stage_name TEXT, opportunity REAL,
            currency_id TEXT, company_id INTEGER, company_name TEXT, assigned_by_id INTEGER, assigned_by_name TEXT)""")
        conn.exec_driver_sql("""CREATE TABLE bitrix_crm_snapshot_items (
            snapshot_run_id INTEGER, item_id INTEGER, entity_type TEXT, title TEXT, deal_id INTEGER, begin_date DATE,
            amount_without_vat REAL, currency_id TEXT, kot_products TEXT, products TEXT, energy_products TEXT,
            product_labels TEXT, close_date DATE, opportunity REAL, amount_includes_vat TEXT, status_id TEXT,
            status_name TEXT, assigned_by_id INTEGER, assigned_by_name TEXT, company_id INTEGER, company_name TEXT,
            pipeline_stage_invoice TEXT)""")
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_runs VALUES
            (20, '2026-10-01', 1, '{"2":{"A":{"name":"В работе","semantics":"P"}}}'),
            (10, '2026-10-11', 1, '{"2":{"B":{"name":"Подписано","semantics":"P"}}}')""")
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_runs VALUES
            (5, '2026-10-03', 'invoice', 2), (6, '2026-10-04', 'lead', 0),
            (3, '2026-10-09', 'invoice', 1)""")
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_items VALUES
            (20, 42, 'Первая', 'Postgres, АСУРЭО', NULL, 2, 'План', 'A', 'В работе', 9000000, 'RUB', 8, 'Первый', 7, 'Иванов'),
            (10, 42, 'Новая', NULL, '["АСУРЭО-ТП крупные"]', 2, 'План', 'B', 'Подписано', 7000000, 'RUB', 8, 'Второй', 9, 'Петров')""")
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_items
            (snapshot_run_id, item_id, entity_type, title, deal_id, begin_date, amount_without_vat, currency_id,
             kot_products, products, energy_products, product_labels) VALUES
            (5, 1, 'invoice', 'Старый', 42, '2027-01-01', 1234567.89, 'RUB', NULL, 'А, АСУРЭО-ТП', NULL, NULL),
            (5, 2, 'invoice', 'За другой год', 42, '2026-02-01', 999, 'RUB', NULL, 'АСУРЭО-ТП', NULL, NULL),
            (3, 1, 'invoice', 'Новый', 42, '2027-08-01', 3000000, 'RUB', NULL, 'АСУРЭО-ТП', NULL, '["АСУРЭО-ТП"]')""")
    return client, engine, direction, data["note"]


@pytest.mark.parametrize("as_of,deal_day,invoice_day,title,customer,amount", [
    ("2026-10-03", "2026-10-01", "2026-10-03", "Первая", "Первый", 1.23456789),
    ("2026-10-08", "2026-10-01", "2026-10-03", "Первая", "Первый", 1.23456789),
    ("2026-10-09", "2026-10-01", "2026-10-09", "Первая", "Первый", 3),
    ("2026-10-12", "2026-10-11", "2026-10-09", "Новая", "Второй", 3),
])
def test_check_preview_copy_and_excel_use_the_same_as_of_snapshots(
        saved_model, as_of, deal_day, invoice_day, title, customer, amount):
    client, _, direction, note = saved_model
    params = {"year": 2027, "as_of": as_of}
    report = client.get("/api/year-model/crm-check", params=params).json()
    preview = client.post("/api/year-model/crm-deals", json={**params, "note": note + " /* пояснение */"}).json()
    assert report["as_of"] == preview["as_of"] == as_of
    assert report["snapshot_dates"] == preview["snapshot_dates"] == {"deals": deal_day, "invoices": invoice_day}
    row, = report["rows"]
    assert row["crm_amount"] == preview["crm_amount"] == amount
    assert row["copy_amount"] == preview["copy_amount"] == str(amount)
    assert row["deals"] == preview["deals"]
    assert row["deals"][0]["title"] == title
    assert not report["coverage"]["deals"]
    response = client.get(f"/api/year-model/directions/{direction}/export", params=params)
    sheet = load_workbook(BytesIO(response.content)).active
    assert deal_day in sheet["A1"].value and invoice_day in sheet["A1"].value
    deal, = (row for row in sheet.values if row[0] == "Сделка")
    assert deal[1] == title and deal[4:7] == (amount, 42, customer)


@pytest.mark.parametrize("semantic,group", [
    ("process", "Сделка в работе"), ("success", "Сделка успешна"),
    ("failure", "Сделка провалена"), ("apology", "Сделка провалена"),
])
def test_model_reads_saved_bitrix_ui_semantics_without_recapture(saved_model, semantic, group):
    client, engine, _, note = saved_model
    with engine.begin() as conn:
        catalog = {"2": {"A": {"name": "Стадия", "semantics": semantic}}}
        conn.execute(text("UPDATE bitrix_deal_snapshot_runs SET stage_catalog = :catalog WHERE id = 20"),
                     {"catalog": json.dumps(catalog)})
    params = {"year": 2027, "as_of": "2026-10-04"}
    row, = client.get("/api/year-model/crm-check", params=params).json()["rows"]
    assert not row["problems"]
    assert row["crm_amount"] == (1.23456789 if semantic == "process" else 0)
    data = {**params, "note": f"{note}; Группа стадий = {group}"}
    result = client.post("/api/year-model/crm-deals", json=data).json()
    assert not result["problems"] and result["crm_amount"] == 1.23456789
    assert [deal["id"] for deal in result["deals"]] == [42]


@pytest.mark.parametrize("catalog", [None, '{"2":{"A":{"semantics":null}}}', '{"2":{"A":{"semantics":"unknown"}}}'])
def test_old_snapshot_without_groups_never_returns_a_misleading_total(saved_model, catalog):
    client, engine, direction, note = saved_model
    with engine.begin() as conn:
        conn.execute(text("UPDATE bitrix_deal_snapshot_runs SET stage_catalog = :catalog WHERE id = 20"),
                     {"catalog": catalog})
    params = {"year": 2027, "as_of": "2026-10-04"}
    row, = client.get("/api/year-model/crm-check", params=params).json()["rows"]
    assert row["crm_amount"] is None and "новый срез" in row["problems"][0]
    for line in (note, "CRM: Группа стадий = Сделка успешна", "CRM: Стадия = Пустая стадия"):
        preview = client.post("/api/year-model/crm-deals", json={**params, "note": line}).json()
        assert preview["crm_amount"] is None and preview.get("copy_amount") is None
        rule, = client.post("/api/year-model/crm-note-validation", json={**params, "note": line}).json()["lines"]
        assert "новый срез" in rule["error"]
    response = client.get(f"/api/year-model/directions/{direction}/export", params=params)
    sheet = load_workbook(BytesIO(response.content)).active
    entry, = (r for r in sheet.values if r[1] == "План")
    assert entry[4] is None and "новый срез" in entry[10]


def test_stage_filter_uses_order_saved_with_each_deal_run(saved_model):
    client, engine, _, _ = saved_model
    with engine.begin() as conn:
        for run, stage, order in [(20, "A", 10), (10, "B", 30)]:
            catalog = {"2": {stage: {"name": "В работе", "sort": order, "semantics": "P"},
                             "EMPTY": {"name": "В бюджете на след. год", "sort": 20}}}
            conn.execute(text("UPDATE bitrix_deal_snapshot_runs SET stage_catalog = :catalog WHERE id = :id"),
                         {"catalog": json.dumps(catalog), "id": run})
    for day, expected in [("2026-10-09", []), ("2026-10-12", [42])]:
        data = {"year": 2027, "note": "CRM: Стадия >= В бюджете на след. год", "as_of": day}
        result = client.post("/api/year-model/crm-deals", json=data).json()
        assert not result["problems"]
        assert [d["id"] for d in result["deals"]] == expected


def test_note_validation_endpoint_uses_plan_and_crm_on_selected_date(saved_model, environment):
    client, _, direction, _ = saved_model
    path = "/api/year-model/crm-note-validation"
    data = {"year": 2027, "name": "Черновик", "direction_id": direction,
            "note": "CRM: Название компании = Первый\n- CRM: Продукты = АСУРЭО-ТП кр*\n"
                    "CRM: Продукты = АСУРЭО-ТП\n- Deal: Alpha.План\nCRM: Ошибка"}
    for day, expected in [("2026-10-04", [2, 5]), ("2026-10-12", [1, 5])]:
        response = client.post(path, json={**data, "as_of": day})
        assert response.status_code == 200
        assert [row["line"] for row in response.json()["lines"] if row["error"]] == expected
    result = client.post(path, json={**data, "as_of": "2026-09-10"}).json()
    assert result["warning"] and [row["line"] for row in result["lines"]] == [4, 5]
    assert not any(item["name"] == "Черновик" for item in snapshot(client)["items"])
    assert client.post(path, json={**data, "topic_id": "missing"}).status_code == 409
    environment[1]["roles"] = []
    assert client.post(path, json=data).status_code == 403


def test_deal_mask_uses_plan_amount_even_when_crm_totals_change_or_snapshots_are_missing(saved_model):
    client, _, _, _ = saved_model
    for day in ("2026-09-10", "2026-10-04", "2026-10-12"):
        response = client.post("/api/year-model/crm-note-validation", json={
            "year": 2027, "as_of": day, "note": "- Deal: Alpha.Пл*"})
        row, = response.json()["lines"]
        assert row["matched_topics"] == ["Alpha.План"]
        assert row["matched_amounts"] == ["5"] and row["total_amount"] == "5"


def test_company_uses_name_in_historical_deal_not_current_dictionary(saved_model):
    client, _, _, _ = saved_model

    def preview(day):
        response = client.post("/api/year-model/crm-deals", json={
            "year": 2027, "note": "CRM: Название компании = Первый", "as_of": day})
        assert response.status_code == 200
        return response.json()

    assert preview("2026-10-09")["copy_amount"] == "3"
    assert preview("2026-10-12")["deals"] == []


def test_company_filter_in_check_preview_and_direction_export(saved_model):
    client, _, direction, _ = saved_model
    data = {"name": "По компании", "amount": "3", "confidence": "high", "direction_id": direction,
            "note": "CRM: Название компании = Второй", "expected_date": "2027-01-01"}
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": "topic", "data": data})
    assert response.status_code == 200
    topic_id = response.json()["id"]
    report = client.get("/api/year-model/crm-check?year=2027").json()
    row = next(item for item in report["rows"] if item["id"] == topic_id)
    assert row["deal_ids"] == [42] and row["crm_amount"] == 3
    assert report["duplicate_pairs"][0]["deals"][0]["id"] == 42
    preview = client.post("/api/year-model/crm-deals", json={
        "year": 2027, "topic_id": topic_id, "note": data["note"]}).json()
    assert preview["deals"] == row["deals"] and preview["copy_amount"] == "3"
    response = client.get(f"/api/year-model/directions/{direction}/export?year=2027")
    rows = list(load_workbook(BytesIO(response.content)).active.values)
    index = next(i for i, record in enumerate(rows) if record[1] == data["name"])
    assert rows[index][4] == 3
    assert rows[index + 1][4:7] == (3, 42, "Второй")


def test_historical_pipeline_products_and_exclusions_do_not_use_current_deal(saved_model):
    client, _, _, _ = saved_model
    def preview(day, stage, exclusion):
        note = f"CRM: Воронка = План; Стадия = {stage}\n- CRM: Продукты = {exclusion}"
        return client.post("/api/year-model/crm-deals", json={"year": 2027, "note": note, "as_of": day}).json()
    assert preview("2026-10-04", "В работе", "АСУРЭО-ТП крупные")["crm_amount"] == 1.23456789
    assert preview("2026-10-04", "В работе", "АСУРЭО")["crm_amount"] == 0
    assert preview("2026-10-12", "Подписано", "АСУРЭО-ТП крупные")["crm_amount"] == 0


@pytest.mark.parametrize("as_of,missing", [("2026-09-10", "сделок и счетов"), ("2026-10-02", "счетов")])
def test_missing_snapshot_is_not_zero_or_a_later_value(saved_model, as_of, missing):
    client, _, direction, note = saved_model
    params = {"year": 2027, "as_of": as_of}
    for response in (client.get("/api/year-model/crm-check", params=params),
                     client.post("/api/year-model/crm-deals", json={**params, "note": note}),
                     client.get(f"/api/year-model/directions/{direction}/export", params=params)):
        assert response.status_code == 409
        assert missing in response.json()["detail"] and as_of in response.json()["detail"]


def test_incomplete_run_never_substitutes_deal_amount(saved_model):
    client, engine, _, _ = saved_model
    with engine.begin() as conn:
        conn.execute(text("DELETE FROM bitrix_crm_snapshot_items WHERE snapshot_run_id = 3"))
    response = client.get("/api/year-model/crm-check?year=2027&as_of=2026-10-12")
    assert response.status_code == 409
    assert "неполный" in response.json()["detail"]


def compare(client, **params):
    response = client.get("/api/year-model/crm-check", params={
        "year": 2027, "as_of": "2026-10-12", "compare_deals": True, **params})
    assert response.status_code == 200, response.text
    return response.json()["deal_changes"]


def test_plan_deal_changes_default_dates_and_current_crm_check(saved_model):
    client, _, _, _ = saved_model
    params = {"year": 2027, "as_of": "2026-10-12", "compare_deals": True}
    report = client.get("/api/year-model/crm-check", params=params).json()
    changes = report["deal_changes"]
    assert (changes["before"], changes["after"]) == ("2026-10-01", "2026-10-11")
    assert "нет среза счетов" in changes["warnings"][0]
    row, = changes["rows"]
    assert row["id"] == 42 and row["url"].endswith("/crm/deal/details/42/")
    assert row["topic_ids"] == [report["rows"][0]["id"]]
    assert row["before"] == {"title": "Первая", "responsible": "Иванов", "company": "Первый",
                             "stage": "В работе", "opportunity": 9000000, "category": "План",
                             "products": "Postgres, АСУРЭО"}
    assert row["after"]["title"] == "Новая" and row["after"]["opportunity"] == 7000000
    assert row["after"]["responsible"] == "Петров"
    assert not row["invoices"]  # An unavailable baseline does not make all invoices new.
    assert report["rows"][0]["crm_amount"] == 3 and not report["rows"][0]["problems"]
    assert not compare(client, confidence="fact")["rows"]
    assert not compare(client, without_crm=True)["rows"]


def topic_comparison(client, **overrides):
    item = next(i for i in snapshot(client, as_of="2026-10-12")["items"] if i["name"] == "План")
    params = {"year": 2027, "as_of": "2026-10-12", "comparison_date": "2026-10-08",
              "topic_id": item["id"], "note": item["note"], **overrides}
    return client.post("/api/year-model/crm-deals/compare", json=params)


def test_topic_comparison_invoice_only_change_and_same_day(saved_model):
    client, _, _, _ = saved_model
    result = topic_comparison(client, as_of="2026-10-09").json()
    assert result["before_snapshots"] == {"deals": "2026-10-01", "invoices": "2026-10-03"}
    assert result["after_snapshots"] == {"deals": "2026-10-01", "invoices": "2026-10-09"}
    assert result["before_count"] == result["after_count"] == 1
    row, = result["rows"]
    assert row["type"] == "changed" and row["id"] == 42
    assert row["difference_rub"] == result["difference_rub"] == "1765432.11"
    assert row["before"]["invoices"][0]["title"] == "Старый"
    assert row["after"]["invoices"][0]["title"] == "Новый"
    same = topic_comparison(client, comparison_date="2026-10-12").json()
    assert not same["rows"] and same["before_rub"] == same["after_rub"]


def test_topic_comparison_uses_current_rules_unless_note_changes_requested(saved_model):
    client, _, _, _ = saved_model
    params = {"note": "CRM: Название компании = Другой", "name": "Переименовано"}
    assert not topic_comparison(client, **params).json()["rows"]
    result = topic_comparison(client, **params, current_rules=False).json()
    row, = result["rows"]
    assert row["type"] == "removed" and row["difference_rub"] == "-1234567.89"
    assert not topic_comparison(client, **params, current_rules=True).json()["rows"]
    assert not topic_comparison(client, **params, topic_id=None).json()["rows"]
    assert not topic_comparison(client, note="").json()["rows"]
    assert topic_comparison(client, note="", current_rules=False).json()["rows"][0]["type"] == "removed"
    assert topic_comparison(client).json()["rows"][0]["type"] == "changed"


def test_topic_comparison_keeps_equal_total_replacements_and_unchanged_deals(saved_model):
    client, engine, _, _ = saved_model
    with engine.begin() as conn:
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_items
            (snapshot_run_id, deal_id, title, category_id, stage_id, opportunity, currency_id) VALUES
            (20, 43, 'Было', 2, 'A', 100.5, 'RUB'), (10, 44, 'А стало', 2, 'B', 100.5, 'RUB'),
            (20, 45, 'Та же', 2, 'A', 5, 'RUB'), (10, 45, 'Та же', 2, 'B', 5, 'RUB')""")
        conn.exec_driver_sql("UPDATE bitrix_deal_snapshot_runs SET total_deals=3")
    links = "\n".join(f"https://sms-it.bitrix24.ru/crm/deal/details/{key}/" for key in (43, 44, 45))
    result = topic_comparison(client, current_rules=True, note=links).json()
    assert [(r["id"], r["type"]) for r in result["rows"]] == [(44, "added"), (43, "removed")]
    assert result["before_count"] == result["after_count"] == 2
    assert result["before_rub"] == result["after_rub"] == "105.5"
    assert float(result["difference_rub"]) == 0
    assert topic_comparison(client, note=links.replace("43/", "47/")).status_code == 409


def test_topic_comparison_missing_baseline_and_invalid_dates(saved_model, environment):
    client, engine, _, _ = saved_model
    assert topic_comparison(client, comparison_date="1999-10-01").status_code == 422
    assert topic_comparison(client, topic_id="no-such-id").status_code == 409
    assert topic_comparison(client, comparison_date="2026-09-01").status_code == 409
    assert "среза счетов" in topic_comparison(client, comparison_date=None).json()["detail"]
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE bitrix_crm_snapshot_runs SET captured_for_date='2026-10-01' WHERE id=5")
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 10, 5, tzinfo=UTC)))
    result = topic_comparison(client, comparison_date=None, current_rules=False).json()
    assert result["before_date"] == "2026-10-01" and not result["existed"]
    assert result["rows"][0]["type"] == "added"
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE bitrix_deal_snapshot_runs SET stage_catalog=NULL WHERE id=20")
    assert topic_comparison(client, comparison_date=None, current_rules=True).status_code == 409
    environment[1]["roles"] = []
    assert client.post("/api/year-model/crm-deals/compare", json={"year": 2027}).status_code == 403


def test_plan_deal_changes_baseline_is_as_of_and_nonblocking(saved_model):
    client, engine, _, _ = saved_model
    result = compare(client, comparison_date="2026-10-08")
    assert result["before"] == "2026-10-01" and len(result["rows"]) == 1 and not result["warnings"]
    assert compare(client, comparison_date="2026-10-11") == {
        "before": "2026-10-11", "after": "2026-10-11", "invoice_before": "2026-10-09",
        "invoice_after": "2026-10-09", "rows": [], "warnings": []}
    for missing in [compare(client, as_of="2026-10-09"), compare(client, comparison_date="2026-09-30")]:
        assert missing["before"] is None and not missing["rows"] and missing["warnings"]
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE bitrix_deal_snapshot_runs SET stage_catalog=NULL WHERE id=20")
    result = compare(client, comparison_date="2026-10-08")
    assert "группах стадий" in result["warnings"][0] and result["rows"][0]["before"]["title"] == "Первая"
    with engine.begin() as conn:
        conn.exec_driver_sql("UPDATE bitrix_deal_snapshot_runs SET total_deals=2 WHERE id=20")
    broken = compare(client)
    assert broken["warnings"] and not broken["rows"]


def test_plan_changes_only_include_linked_deals_on_either_side_once(saved_model):
    client, engine, direction, _ = saved_model
    def topic(name, rule):
        data = {"name": name, "amount": "3", "confidence": "high", "direction_id": direction,
                "note": rule, "expected_date": "2027-01-01"}
        response = client.post("/api/year-model/items", json={"year": 2027, "kind": "topic", "data": data})
        assert response.status_code == 200
        return response.json()["id"]

    left = topic("До перехода", "CRM: Название компании = Первый")
    right = topic("После перехода", "CRM: Название компании = Второй")
    topic("Исключение", "CRM: Название компании = Первый\n- Deal: Alpha.До перехода")
    with engine.begin() as conn:
        conn.execute(update(store.versions).values(recorded_at=datetime(2026, 9, 1, tzinfo=UTC)))
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_items
            (snapshot_run_id, deal_id, title, category_id, stage_id, company_name, opportunity, currency_id) VALUES
            (20, 43, 'Старая', 2, 'A', 'Первый', 100, 'RUB'),
            (10, 43, 'Старая', 2, 'B', 'Другой', 100, 'RUB'),
            (10, 44, 'Посторонняя', 2, 'B', 'Другой', 100, 'RUB'),
            (20, 45, 'Удалённая', 2, 'A', 'Первый', 100, 'RUB'),
            (10, 46, 'Добавленная', 2, 'B', 'Второй', 100, 'RUB'),
            (20, 47, 'Та же', 2, 'A', 'Первый', 100.1, 'RUB'),
            (10, 47, 'Та же', 2, 'A', 'Первый', 100.2, 'RUB')""")
        conn.exec_driver_sql("UPDATE bitrix_deal_snapshot_runs SET total_deals = CASE WHEN id=20 THEN 4 ELSE 5 END")
    result = compare(client, comparison_date="2026-10-08")
    assert [row["id"] for row in result["rows"]] == [46, 42, 43, 45]
    added, shared, departed, removed = result["rows"]
    assert added["before"] is None and added["topic_ids"] == [right]
    assert removed["after"] is None and removed["topic_ids"] == [left]
    assert departed["after"]["company"] == "Другой" and departed["topic_ids"] == [left]
    assert len(shared["topic_ids"]) == 3 and {left, right} <= set(shared["topic_ids"])


def test_invoice_changes_with_unchanged_deal_and_separate_invoice_snapshots(saved_model):
    client, engine, _, _ = saved_model
    with engine.begin() as conn:
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_items
            (snapshot_run_id, item_id, entity_type, title, deal_id, begin_date, amount_without_vat,
             currency_id, products, status_name, close_date) VALUES
            (5, 3, 'invoice', 'Пропал', 42, '2027-01-02', 20, 'RUB', 'Другое', NULL, NULL),
            (3, 4, 'invoice', 'Новый', 42, '2027-01-02', 0, 'RUB', 'Другое', NULL, NULL),
            (5, 5, 'invoice', 'Из 2027', 42, '2027-12-10', 100, 'RUB', NULL, NULL, NULL),
            (3, 5, 'invoice', 'Из 2027', 42, '2028-01-10', 100, 'RUB', NULL, NULL, NULL),
            (5, 6, 'invoice', 'В 2027', 42, '2026-12-10', 100, 'RUB', NULL, NULL, NULL),
            (3, 6, 'invoice', 'В 2027', 42, '2027-01-10', 100, 'RUB', NULL, NULL, NULL),
            (5, 7, 'invoice', 'Тот же', 42, '2027-05-01', 15, 'RUB', NULL, NULL, NULL),
            (3, 7, 'invoice', 'Тот же', 42, '2027-05-01', 15, 'RUB', NULL, NULL, NULL),
            (5, 8, 'invoice', 'Оплата', 42, '2027-06-01', 15, 'RUB', NULL, 'Новый', '2027-07-01'),
            (3, 8, 'invoice', 'Оплата', 42, '2027-06-01', 15, 'RUB', NULL, 'Оплачен', '2027-08-01'),
            (3, 9, 'invoice', 'Другая сделка', 999, '2027-01-10', 100, 'RUB', NULL, NULL, NULL)""")
        conn.exec_driver_sql("UPDATE bitrix_crm_snapshot_runs SET total_items = 7 WHERE entity_type='invoice'")
    changes = compare(client, as_of="2026-10-10", comparison_date="2026-10-08")
    assert changes["before"] == changes["after"] == "2026-10-01"
    assert (changes["invoice_before"], changes["invoice_after"]) == ("2026-10-03", "2026-10-09")
    deal, = changes["rows"]
    assert deal["id"] == 42 and deal["before"] == deal["after"]
    invoices = {row["id"]: row for row in deal["invoices"]}
    assert set(invoices) == {1, 3, 4, 5, 6, 7, 8}
    assert invoices[1]["url"].endswith("/crm/type/31/details/1/")
    assert invoices[1]["before"]["amount_without_vat"] == 1234567.89
    assert invoices[1]["after"]["amount_without_vat"] == 3000000
    assert invoices[3]["after"] is None
    assert invoices[4]["before"] is None and invoices[4]["after"]["amount_without_vat"] == 0
    assert invoices[5]["before"]["begin_date"] == "2027-12-10" and invoices[5]["after"]["begin_date"] == "2028-01-10"
    assert invoices[6]["before"]["begin_date"] == "2026-12-10" and invoices[6]["after"]["begin_date"] == "2027-01-10"
    assert not invoices[7]["changed"] and deal["invoices"][-1]["id"] == 7
    assert invoices[8]["changed"] and invoices[8]["after"]["status"] == "Оплачен"
    assert invoices[8]["before"]["close_date"] == "2027-07-01"


def test_unchanged_year_invoices_do_not_create_change_rows(saved_model):
    client, engine, _, _ = saved_model
    with engine.begin() as conn:
        conn.exec_driver_sql("DELETE FROM bitrix_crm_snapshot_items WHERE snapshot_run_id=3")
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_items
            (snapshot_run_id, item_id, entity_type, title, deal_id, begin_date, amount_without_vat,
             currency_id, kot_products, products, energy_products, product_labels)
            SELECT 3, item_id, entity_type, title, deal_id, begin_date, amount_without_vat,
                   currency_id, kot_products, products, energy_products, product_labels
            FROM bitrix_crm_snapshot_items WHERE snapshot_run_id=5 AND item_id=1""")
    assert not compare(client, as_of="2026-10-10", comparison_date="2026-10-08")["rows"]
    row, = compare(client, comparison_date="2026-10-08")["rows"]
    assert not row["invoices"]


def test_year_plan_comparison_controls_and_action_placement(saved_model):
    client, _, _, _ = saved_model
    page = client.get("/year-model").text
    header, body = page.split("</header>", 1)
    for path in ("/year-model/redmine", "/year-model/cost-centers"):
        assert f'href="{path}"' in header and f'href="{path}"' not in body
    assert '<details id="dealChanges" class="crm-check" open>' in page
    assert '<summary><h2 id="dealChangesTitle">' in page
    assert page.index('id="dealChangeFields"') < page.index('id="dealChangesRows"') < page.index('id="crmCheck"')
    assert page.index('id="snapshotLabel"') < page.index('id="addDirection"') < page.index('id="export"') < page.index('id="board"')
    assert page.count('id="invoiceChangesDialog"') == 1


def test_new_product_labels_keep_commas_in_individual_names():
    metadata = {"invoice_extra_field_names": {"products": "ufProducts", "energy_products": "ufEnergy"}}
    item, = db._normalizeBitrixCrmSnapshotItems("invoice", [
        {"id": 1, "ufProducts": ["Первый, уточнение", "Второй"], "ufEnergy": "Третий"},
    ], metadata)
    assert store._snapshot_item(item)["product_labels"] == ["Первый, уточнение", "Второй", "Третий"]
