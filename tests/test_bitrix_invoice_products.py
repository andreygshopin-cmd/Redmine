import sqlite3

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

from src.redmine import app, db


@pytest.fixture
def invoices(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool, native_datetime=True, connect_args={
        "check_same_thread": False, "detect_types": sqlite3.PARSE_DECLTYPES,
    })
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureBitrixDealSnapshotTables", lambda: None)
    monkeypatch.setattr(app.config, "databaseUrl", "sqlite://")
    monkeypatch.setattr(app, "_ensureAuthStorage", lambda: None)
    monkeypatch.setattr(app, "_getCurrentUser", lambda request: {
        "login": "tester", "roles": ["Admin"], "must_change_password": False,
    })
    with engine.begin() as conn:
        conn.connection.create_function("SPLIT_PART", 3, lambda s, sep, i: (s.split(sep) + [""])[i - 1])
        conn.exec_driver_sql("CREATE TABLE bitrix_deal_snapshot_runs (id, captured_for_date DATE)")
        conn.exec_driver_sql("""CREATE TABLE bitrix_deal_snapshot_items (
            id, snapshot_run_id, deal_id, title, products, product_labels)""")
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_runs VALUES
            (20, '2026-10-01'), (10, '2026-12-26')""")
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_items VALUES
            (1, 20, 42, 'Курс', 'Обучения', NULL), (2, 10, 42, 'Курс', NULL, '["0","Новый продукт"]'),
            (3, 20, 43, 'Доработка', '0, КОТ РАБОТЫ', NULL), (4, 10, 43, 'Доработка', '391', '["391"]')""")
        conn.exec_driver_sql("""CREATE TABLE bitrix_crm_snapshot_runs (
            id, captured_for_date DATE, entity_type, captured_at, total_items)""")
        conn.exec_driver_sql("""CREATE TABLE bitrix_crm_snapshot_items (
            id, snapshot_run_id, entity_type, item_id, title, status_id, status_name,
            assigned_by_id, assigned_by_name, opportunity, amount_includes_vat, amount_without_vat,
            currency_id, deal_id, company_id, company_name, category_id, category_name, begin_date DATE,
            close_date DATE, kot_products, products, energy_products, stage_group, pipeline_stage_invoice,
            created_time, updated_time)""")
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_runs VALUES
            (1, '2026-09-01', 'invoice', NULL, 1), (2, '2026-10-24', 'invoice', NULL, 5),
            (3, '2026-12-26', 'invoice', NULL, 2)""")
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_items
            (snapshot_run_id, entity_type, item_id, deal_id, kot_products, products, begin_date, close_date,
             opportunity, amount_without_vat, pipeline_stage_invoice) VALUES
            (1, 'invoice', 1, 42, '0', '643', '2026-09-01', NULL, 120, 100, 'A/B'),
            (2, 'invoice', 1, 42, '0', '643', '2026-09-01', '2026-10-01', 120, 100, 'A/B'),
            (2, 'invoice', 2, 42, NULL, 'Обучения', '2026-09-25', '2026-10-12', 60, 50, 'A/B'),
            (2, 'invoice', 3, 42, 'КОТ', '1513', '2026-10-01', '2027-01-03', 12, 10, 'A/B'),
            (2, 'invoice', 4, 43, '0', NULL, '2026-06-25', NULL, 24, 20, 'C/D'),
            (2, 'invoice', 5, NULL, NULL, NULL, '2026-07-07', NULL, 36, 30, 'C/D'),
            (3, 'invoice', 1, 42, '0', '643', '2026-09-01', NULL, 120, 100, 'A/B'),
            (3, 'invoice', 4, 43, '0', NULL, '2026-06-25', NULL, 24, 20, 'C/D')""")
    yield TestClient(app.app)
    engine.dispose()


def test_report_uses_deal_at_snapshot_date_and_preserves_totals(invoices):
    early = db.getBitrixInvoiceSummary(2026, capturedForDate="2026-09-01")
    assert early["rows"][0]["product"] == "Продукт не определён"
    old = db.getBitrixInvoiceSummary(2026, capturedForDate="2026-10-24")
    assert {row["product"]: row["year_total"] for row in old["rows"]} == {
        "Обучения": 180, "КОТ": 12, "КОТ РАБОТЫ": 24, "Продукт не определён": 36,
    }
    assert old["totals"]["year_total"] == 252
    assert old["totals"]["months"]["9"] == 180
    current = db.getBitrixInvoiceSummary(2026)
    assert {row["deal_id"]: row["product"] for row in current["rows"]} == {
        42: "Новый продукт", 43: "Продукт не определён",
    }
    filtered = db.getBitrixInvoiceSummary(2026, capturedForDate="2026-10-24",
                                          dateField="close_date", amountMode="without_vat", pipelineStages=["A/B"])
    assert filtered["totals"]["year_total"] == filtered["totals"]["months"]["10"] == 150


def test_report_product_filter_precedes_paging_and_preserves_original_fields(invoices):
    result = db.getBitrixCrmSnapshotItems("invoice", "2026-10-24", filters={"product": "ОБУЧЕНИЯ"},
                                         pageSize=1, page=2)
    assert result["total_count"] == 2
    assert set(result["filter_options"]["product"]) == {"Обучения", "КОТ", "КОТ РАБОТЫ", "Продукт не определён"}
    row, = result["items"]
    assert (row["item_id"], row["kot_products"], row["products"], row["product"]) == (1, "0", "643", "Обучения")
    assert not db.getBitrixCrmSnapshotItems("invoice", filters={"product": "643"})["items"]


def test_both_invoice_exports_use_the_same_resolved_product(invoices):
    base = "/api/bitrix/invoice-snapshots/"
    summary = invoices.get(base + "summary/export.csv?year=2026&captured_for_date=2026-10-24")
    assert summary.status_code == 200
    body = summary.content.decode("cp1251")
    assert "Обучения;;;;;;;;;180" in body
    assert "Продукт не определён;" in body
    detail = invoices.get(base + "export?captured_for_date=2026-10-24&product=Обучения")
    assert detail.status_code == 200
    assert ";0;643;;Обучения;" in detail.content.decode("cp1251")

def test_bdds_uses_due_dates_vat_and_adjacent_years_in_one_snapshot(invoices):
    with db.engine.begin() as conn:
        conn.exec_driver_sql("UPDATE bitrix_crm_snapshot_items SET title = 'Счёт за курс' WHERE item_id = 1")
        conn.exec_driver_sql("""INSERT INTO bitrix_crm_snapshot_items
            (snapshot_run_id, entity_type, item_id, deal_id, close_date, opportunity, products) VALUES
            (2, 'invoice', 6, 42, '2025-01-01', 11.12, 'Обучения'),
            (2, 'invoice', 7, 42, '2027-12-31', 32.10, 'Обучения'),
            (2, 'invoice', 8, 42, '2024-12-31', 555, 'Обучения'),
            (2, 'invoice', 9, 42, '2028-01-01', 666, 'Обучения'),
            (2, 'invoice', 10, 42, '2026-12-31', 0.01, 'Обучения')""")
    response = invoices.get("/api/bitrix/bdds?year=2026&captured_for_date=2026-10-24")
    assert response.status_code == 200
    data = response.json()
    assert data["snapshot"] == data["as_of"] == "2026-10-24"
    assert data["dates"][0] == "2026-12-26"
    by_product = {row["product"]: row for row in data["rows"]}
    assert by_product["Обучения"]["amounts"] == [1112] + [0] * 9 + [18000, 0, 1, 3210]
    assert by_product["КОТ"]["amounts"] == [0] * 13 + [1200]
    assert by_product["Обучения"]["deal"] == "Курс"
    assert by_product["Обучения"]["deal_id"] == 42
    bills = {bill["id"]: bill for bill in by_product["Обучения"]["invoices"]}
    assert set(bills) == {1, 2, 6, 7, 10}
    assert bills[1] == {"id": 1, "title": "Счёт за курс", "due": "2026-10-01", "period": 10, "amount": 12000}
    for row in data["rows"]:
        for period, amount in enumerate(row["amounts"]):
            assert amount == sum(b["amount"] for b in row["invoices"] if b["period"] == period)
    reference = db.getBitrixInvoiceSummary(2026, dateField="close_date", capturedForDate="2026-10-24")
    assert all("invoices" not in row for row in reference["rows"])
    assert data["report_total"] == round(reference["totals"]["year_total"] * 100) == 18001
    assert invoices.get("/api/bitrix/bdds?year=2026&captured_for_date=2026-01-01").status_code == 404


def test_bdds_versioned_amounts_and_annual_categories(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    base = "/api/bitrix/bdds"
    today = date(2026, 10, 24)
    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: today)
    initial = invoices.get(base).json()
    assert initial["year"] == 2026 and initial["snapshot"] == "2026-12-26"
    assert initial["plan"]["revision"] == 0
    values = initial["plan"]["values"]
    assert len(values["sber"]) == len(values["raiff"]) == 13
    assert all(len(values[k]) == 14 for k in flow.EXPENSES | flow.FINANCE)
    values["sber"][0], values["salary"][1], values["credit"][1] = 100, -500, 300
    payload = {"revision": 0, "categories": [], "values": values}
    url = base + "?year=2026&as_of=2026-10-24"
    assert invoices.put(url, json=payload).status_code == 200
    assert invoices.put(url, json=payload).status_code == 409
    today = date(2026, 12, 29)
    payload["revision"] = 1
    assert invoices.put(url, json=payload).status_code == 409
    url = base + "?year=2026&as_of=2026-12-29"
    payload["categories"] = [{"name": "Курсы", "note": "CRM: Продукт = Обуч*", "border": True}]
    values["sber"][0], values["salary"][1], values["credit"][1] = 0, -800, None
    assert invoices.put(url, json=payload).status_code == 200
    payload["revision"] = 2
    values["sber"][0] = 600
    assert invoices.put(url, json=payload).status_code == 200
    last = invoices.get(base).json()
    assert last["snapshot"] == last["as_of"] == "2026-12-26"
    assert last["plan"]["values_date"] == "2026-10-24"
    old = last["plan"]["values"]
    assert (old["sber"][0], old["salary"][1], old["credit"][1]) == (100, -500, 300)
    assert last["plan"]["categories"] == payload["categories"]
    assert invoices.get(base + "?captured_for_date=2026-09-01").json()["plan"]["values_date"] is None
    categories = [{"name": "Другое", "note": "CRM: Продукт = *", "border": False}]
    assert invoices.put(base + "?year=2026&as_of=2026-12-26",
                        json={"revision": 3, "categories": categories}).status_code == 200
    current = invoices.get(base + "?current=true").json()
    assert current["snapshot"] == "2026-12-26" and current["as_of"] == "2026-12-29"
    assert current["plan"]["values"] == values and current["plan"]["categories"] == categories
    assert invoices.get(base + "?year=2027&current=true").json()["plan"]["revision"] == 0


def test_bdds_access_validation_and_empty_snapshot(invoices, monkeypatch):
    page, api = "/Bitrix/bdds", "/api/bitrix/bdds"
    assert 'href="/Bitrix/bdds">БДДС' in invoices.get("/Bitrix").text
    assert "Бюджет движения денежных средств" in invoices.get(page).text
    with db.engine.begin() as conn:
        conn.exec_driver_sql("DELETE FROM bitrix_crm_snapshot_runs")
    empty = invoices.get(api).json()
    assert empty["current"] and not empty["rows"] and empty["snapshot"] is None
    url = api + "?year=2026&as_of=" + empty["today"]
    category = {"name": "А", "note": "CRM: Продукт = *"}
    for change in ({"categories": [category, category]}, {"values": {}},
                   {"categories": [{"name": "А", "note": "CRM: Продукт = "}]},
                   {"values": {**empty["plan"]["values"], "sber": [None] * 14}},
                   {"values": {**empty["plan"]["values"], "tax": [1.01] * 14}}):
        assert invoices.put(url, json={"revision": 0, "categories": [], **change}).status_code == 422
    assert invoices.put(url, json={"revision": 0, "categories": []},
                        headers={"Origin": "https://other.invalid"}).status_code == 403
    monkeypatch.setattr(app, "_getCurrentUser", lambda _: {"login": "tester", "roles": ["User"]})
    assert invoices.get(page).status_code == invoices.get(api).status_code == 403
    assert invoices.put(url, json={"revision": 0, "categories": []}).status_code == 403
