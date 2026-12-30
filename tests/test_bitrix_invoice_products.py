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
    assert initial["columns"]["expenses"]["unplanned"] == "HR/ PR, неплановые"
    assert initial["columns"]["expenses"]["hr"] == "Бонусы, премии"
    assert initial["columns"]["fund"] == {"fund": "НВФ СМС"}
    assert "fund" not in initial["columns"]["expenses"]
    assert list(initial["columns"]["expenses"].items())[-3:] == [
        ("expense_fund", "НВФ СМС"), ("license", "Лиценз. платежи и дивиденды"), ("tax", "НДС и др. налоги")]
    values = initial["plan"]["values"]
    assert len(values["sber"]) == len(values["raiff"]) == 13
    assert all(len(values[k]) == 14 for k in flow.EXPENSES | flow.FINANCE | flow.FUND)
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


def test_bdds_old_snapshot_keeps_loan_interest_and_adds_empty_deposit_interest(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    today = date(2026, 12, 26)
    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: today)
    api = "/api/bitrix/bdds?year=2026"
    initial = invoices.get(api).json()
    assert list(initial["columns"]["finance"]) == ["credit", "interest", "deposit", "deposit_interest"]
    assert "interest" not in initial["columns"]["expenses"]
    old = initial["plan"]["values"]
    del old["expense_fund"]
    del old["deposit_interest"]
    del old["license"]
    old["interest"][1] = -25000000
    old["_comments"] = {"interest-1": "За январь"}
    with db.engine.begin() as conn:
        conn.execute(flow.plans.insert().values(year=2026, revision=1, business_date=today,
                     recorded_at=flow.datetime.now(flow.UTC), actor="tester", categories=[], amounts=old))
    for mode in ("&captured_for_date=2026-12-26", "&current=true"):
        plan = invoices.get(api + mode).json()["plan"]
        assert plan["values"]["interest"][1] == -25000000
        assert plan["comments"] == {"interest-1": "За январь"}
        assert plan["values"]["deposit_interest"] == [None] * 14
    plan["values"]["deposit_interest"][1] = 10000000
    plan["comments"]["deposit_interest-1"] = "Возврат"
    payload = {key: plan[key] for key in ("categories", "values", "comments", "revision")}
    assert invoices.put(api + "&as_of=2026-12-26", json=payload).status_code == 200
    saved = invoices.get(api).json()["plan"]
    assert saved["values"] == plan["values"] and saved["comments"] == plan["comments"]


def test_bdds_same_day_old_tab_can_save_twice_without_overwriting_newer_data(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: date(2026, 12, 30))
    api = "/api/bitrix/bdds?year=2026"
    url = api + "&as_of=2026-12-30"
    initial = invoices.get(api + "&current=true").json()
    assert initial["snapshot"] == "2026-12-26"
    values = initial["plan"]["values"]
    del values["expense_fund"]
    del values["license"]
    del values["deposit_interest"]
    values["interest"][2] = -250
    body = {"revision": 0, "categories": [], "values": values, "comments": {"interest-2": "Платёж"},
            "edited_on": initial["as_of"], "edit_token": initial["edit_token"]}
    first = invoices.put(url, json=body).json()
    assert first["revision"] == 1 and first["edit_token"] != body["edit_token"]
    body["revision"] = first["revision"]
    values["interest"][2] = -400
    # The tab still has its original opening token, but the correct current revision.
    second = invoices.put(url, json=body).json()
    assert second["revision"] == 2
    assert invoices.put(url, json=body).status_code == 409
    current = invoices.get(api + "&current=true").json()["plan"]
    assert current["values"]["interest"][2] == -400 and current["comments"] == body["comments"]
    assert current["values"]["deposit_interest"] == [None] * 14
    current["values"]["deposit_interest"][2] = 300
    assert invoices.put(url, json={**body, "values": current["values"], "revision": 2}).status_code == 200
    assert invoices.put(url, json={**body, "revision": 3}).status_code == 409
    assert invoices.get(api + "&current=true").json()["plan"]["values"]["deposit_interest"][2] == 300


def test_bdds_fund_keeps_values_and_notes_when_license_column_is_added(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: date(2026, 12, 30))
    api = "/api/bitrix/bdds?year=2026&current=true"
    url = "/api/bitrix/bdds?year=2026&as_of=2026-12-30"
    old = invoices.get(api).json()["plan"]["values"]
    del old["expense_fund"]
    del old["license"]
    old["fund"][1] = -150000000
    body = {"revision": 0, "categories": [], "values": old, "comments": {"fund-1": "Январь"},
            "formulas": {"fund-1": "-3/2"}}
    assert invoices.put(url, json=body).status_code == 200
    plan = invoices.get(api).json()["plan"]
    assert plan["values"]["license"] == [None] * 14
    assert plan["values"]["fund"] == old["fund"]
    assert plan["comments"] == body["comments"] and plan["formulas"] == body["formulas"]
    plan["values"]["license"][1] = -30000000
    assert invoices.put(url, json={**body, "values": plan["values"], "revision": 1}).status_code == 200
    assert invoices.put(url, json={**body, "revision": 2}).status_code == 409
    assert invoices.get(api).json()["plan"]["values"]["license"][1] == -30000000


def test_bdds_two_fund_columns_persist_independently(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: date(2026, 12, 30))
    api = "/api/bitrix/bdds?year=2026&current=true"
    url = "/api/bitrix/bdds?year=2026&as_of=2026-12-30"
    values = invoices.get(api).json()["plan"]["values"]
    values["fund"][1] = 100000000
    values["expense_fund"][1] = -50000000
    values["license"][1] = -12000000
    body = {"revision": 0, "categories": [], "values": values,
            "comments": {"fund-1": "Отдельный блок", "expense_fund-1": "Расход"},
            "formulas": {"fund-1": "3-2", "expense_fund-1": "=-1/2"}}
    assert invoices.put(url, json=body).status_code == 200
    saved = invoices.get(api).json()["plan"]
    for key in ("values", "comments", "formulas"):
        assert saved[key] == body[key]
    saved["values"]["expense_fund"][1] = -25000000
    saved["formulas"]["expense_fund-1"] = "=-1/4"
    changes = {key: saved[key] for key in ("revision", "categories", "values", "comments", "formulas")}
    assert invoices.put(url, json=changes).status_code == 200
    current = invoices.get(api).json()["plan"]
    assert current["values"]["fund"] == values["fund"] and current["values"]["license"] == values["license"]
    assert current["comments"] == body["comments"] and current["formulas"] == changes["formulas"]
    assert current["values"]["expense_fund"][1] == -25000000
    del values["expense_fund"]
    assert invoices.put(url, json={"revision": 2, "categories": [], "values": values}).status_code == 409


def test_bdds_overnight_draft_preserves_day_and_checks_view(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    today = date(2026, 12, 26)
    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: today)
    api = "/api/bitrix/bdds?year=2026"
    assert "edit_token" not in invoices.get(api).json()
    initial = invoices.get(api + "&current=true").json()
    values = initial["plan"]["values"]
    values["sber"][1] = 200000000
    today = date(2026, 12, 27)
    url = api + "&as_of=2026-12-26"
    body = {"revision": 0, "categories": [], "values": values, "comments": {"sber-1": "Вчера"},
            "edited_on": "2026-12-26", "edit_token": initial["edit_token"]}
    for changed in [{"edit_token": ""}, {"edit_token": "invalid"}, {"edited_on": "2026-12-25"},
                    {"edited_on": "2026-12-28"}]:
        assert invoices.put(url, json={**body, **changed}).status_code == 409
    assert invoices.put(url.replace("year=2026", "year=2027"), json=body).status_code == 409
    assert invoices.put(url, json={**body, "comments": {"sber-13": "Нет периода"}}).status_code == 422
    result = invoices.put(url, json=body).json()
    assert result["today"] == "2026-12-27" and result["values_date"] == "2026-12-26"
    assert invoices.put(url, json=body).status_code == 409
    plan = invoices.get(api).json()["plan"]
    assert plan["comments"] == body["comments"] and plan["values"] == values
    assert plan["values_date"] == "2026-12-26"
    body.update(revision=result["revision"], edit_token=result["edit_token"], edited_on="2026-12-27",
                comments={"sber-1": "Сегодня"})
    assert invoices.put(api + "&as_of=2026-12-27", json=body).status_code == 200
    assert invoices.get(api + "&current=true").json()["plan"]["comments"] == body["comments"]
    assert invoices.get(api).json()["plan"] == {**plan, "revision": 2}


def test_bdds_formula_validation_and_old_tabs(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: date(2026, 12, 26))
    api = "/api/bitrix/bdds?year=2026"
    url = api + "&as_of=2026-12-26"
    plan = invoices.get(api + "&current=true").json()["plan"]
    assert plan["formulas"] == {}
    values = plan["values"]
    values["interest"][1] = -100000000
    values["deposit_interest"][1] = 30000000
    values["sber"][0] = 0
    formulas = {"interest-1": "=−(2,5 + 0.5) / 3", "deposit_interest-1": "2*0,15", "sber-0": "=0"}
    body = {"revision": 0, "categories": [], "values": values, "comments": {"interest-1": "Январь"}}
    for cell, formula in [("sber-13", "=0"), ("sber-1", "=0"), ("interest-1", "=1+2"),
                          ("interest-1", "-1/0"), ("interest-1", "=A1"), ("interest-1", "-1 //текст"),
                          ("interest-1", "1-" * 300 + "1"), ("interest-1", "(-1"), ("interest-1", "-1)")]:
        assert invoices.put(url, json={**body, "formulas": {cell: formula}}).status_code == 422
    assert invoices.put(url, json={"revision": 0, "categories": [], "formulas": formulas}).status_code == 422
    assert invoices.put(url, json={**body, "formulas": formulas}).status_code == 200
    saved = invoices.get(api + "&current=true").json()["plan"]
    assert saved["formulas"] == formulas and saved["comments"] == body["comments"]
    assert saved["values"] == values
    assert invoices.put(url, json={"revision": 1, "categories": []}).status_code == 200
    assert invoices.get(api).json()["plan"]["formulas"] == formulas
    values["interest"][1] = -200000000
    assert invoices.put(url, json={**body, "revision": 2}).status_code == 200
    assert invoices.get(api).json()["plan"]["formulas"] == {"deposit_interest-1": "2*0,15", "sber-0": "=0"}
    assert invoices.put(url, json={**body, "revision": 3, "formulas": {}}).status_code == 200
    assert invoices.get(api).json()["plan"]["formulas"] == {}


def test_bdds_save_two_days_in_one_request(invoices, monkeypatch):
    from datetime import date
    from src.redmine import bitrix_cash_flow as flow

    today = date(2026, 12, 26)
    monkeypatch.setattr(flow, "getSnapshotBusinessDate", lambda now=None: today)
    api = "/api/bitrix/bdds?year=2026"
    initial = invoices.get(api + "&current=true").json()
    values = initial["plan"]["values"]
    today = date(2026, 12, 27)
    body = {"revision": 0, "categories": [], "edit_token": initial["edit_token"],
            "edited_on": "2026-12-27", "values": {**values, "tax": [-200] * 14},
            "formulas": {"tax-1": "-.000006 / 3"},
            "earlier_versions": {"2026-12-26": {"values": {**values, "tax": [1] * 14},
                                                "comments": {"tax-1": "Проверить"},
                                                "formulas": {"tax-1": "0,000000009 * 2"}}}}
    result = invoices.put(api + "&as_of=2026-12-26", json=body).json()
    assert result["revision"] == 2
    previous = invoices.get(api).json()["plan"]
    current = invoices.get(api + "&current=true").json()["plan"]
    assert previous["values"]["tax"][1] == 1 and previous["comments"] == {"tax-1": "Проверить"}
    assert previous["formulas"] == {"tax-1": "0,000000009 * 2"}
    assert current["formulas"] == {"tax-1": "-.000006 / 3"}
    assert current["values"]["tax"][1] == -200 and current["comments"] == {}


def test_bdds_excel_numeric_values_and_comments(invoices, monkeypatch):
    from io import BytesIO
    from openpyxl import load_workbook

    api = "/api/bitrix/bdds/export"
    rows = [[None] * 18 for _ in range(15)]
    rows[1][0] = rows[13][0] = 123456789
    rows[1][1:5] = [100000000, -20000000, -300000000, 40000000]
    rows[1][5:7] = [50000000, -300000000]
    rows[1][9:14] = [-100000000, -200000000, -40000000, -70000000, -10000000]
    rows[1][-1] = 1
    for index, check in enumerate([1_999_999, -1_999_999, 2_000_000, -2_000_000], 2):
        rows[index][-1] = check
    rows[13][-1] = -123456789
    rows[1][-3] = 200000000
    data = {"year": 2026, "snapshot": "2026-12-26", "as_of": "2026-12-29",
            "categories": [{"name": "=1+1", "border": False}], "rows": rows, "report_total": 123456789,
            "comments": {"sber-1": "Сальдо", "credit-13": "Будущий год", "tax-0": "Налог",
                         "interest-1": "Кредит", "deposit_interest-1": "Депозит",
                         "fund-1": "Фонд", "expense_fund-1": "Расход", "license-1": "Лицензия"}}
    response = invoices.post(api, json=data)
    assert response.status_code == 200
    sheet = load_workbook(BytesIO(response.content)).active
    assert sheet.freeze_panes == "B5" and sheet.title == "БДДС"
    assert sheet["B4"].value == "=1+1" and sheet["B4"].data_type == "s"
    for row in (3, 4, 6, 18):
        assert all(sheet[f"{col}{row}"].border.right.style == "medium" for col in "ABFGOPR")
    assert all(cell.border.bottom.style == "medium" for cell in sheet[5])
    assert all(cell.border.top.style == "medium" for cell in sheet[18])
    assert sheet["B6"].value == sheet["B18"].value == 1.23456789
    assert [cell.value for cell in sheet[4][2:6]] == [
        "Кредиты", "% по кредиту\nи возвратные\nвыплаты", "Депозиты", "% по депозиту\nи возврат\nсредств"]
    assert [cell.value for cell in sheet[6][2:6]] == [1, -0.2, -3, 0.4]
    assert sheet["D6"].comment.text == "Кредит" and sheet["F6"].comment.text == "Депозит"
    assert sheet.column_dimensions["D"].width == sheet.column_dimensions["F"].width == 14
    assert all(sheet[cell].alignment.wrap_text for cell in ("D4", "F4"))
    assert sheet["Q3"].value == "Остатки на счетах"
    assert all(not sheet[cell].alignment.wrap_text for cell in ("C4", "E4", "Q3"))
    assert all(sheet[cell].font.sz < sheet["H4"].font.sz for cell in ("C4", "D4", "E4", "F4", "Q3"))
    assert sheet.column_dimensions["H"].width < sheet.column_dimensions["G"].width
    assert (sheet["G3"].value, sheet["G6"].value, sheet["G6"].comment.text) == ("НВФ СМС", 0.5, "Фонд")
    assert (sheet["H4"].value, sheet["H6"].value) == ("з/п", -3)
    assert (sheet["K4"].value, sheet["K6"].value) == ("HR/ PR, неплановые", -1)
    assert (sheet["L4"].value, sheet["L6"].value) == ("Бонусы, премии", -2)
    assert (sheet["M4"].value, sheet["M6"].value, sheet["M6"].comment.text) == ("НВФ СМС", -0.4, "Расход")
    assert (sheet["N4"].value, sheet["N6"].value, sheet["N6"].comment.text) == (
        "Лиценз. платежи и дивиденды", -0.7, "Лицензия")
    assert sheet["Q6"].value == 2 and sheet["Q6"].comment.text == "Сальдо"
    assert sheet["C19"].comment.text == "Будущий год" and sheet["C18"].comment is None
    assert sheet["O5"].comment.text == "Налог"
    for row in (6, 7, 8, 9, 10, 18):
        cell = sheet[f"S{row}"]
        assert cell.fill.fgColor.rgb.endswith("FFDFDE") == (row >= 9)
        assert cell.font.color.rgb.endswith("AF2424") == (row >= 9)
    assert sheet["S6"].value == 0.00000001 and sheet["S18"].value == -1.23456789
    assert sheet["S6"].number_format == sheet["S18"].number_format == "#,##0.000;-#,##0.000;0.000"
    assert sheet["B6"].number_format == sheet["B18"].number_format == "#,##0.0;-#,##0.0;0.0"
    assert sheet["B23"].value == 0
    single = [row[:6] + [row[12]] + row[6:11] + row[13:] for row in rows]
    single_export = invoices.post(api, json={**data, "rows": single, "comments": {"fund-1": "Фонд", "license-1": "Лицензия"}})
    one_fund = load_workbook(BytesIO(single_export.content)).active
    assert one_fund["G6"].value == 0.5 and one_fund["M6"].value is None
    assert one_fund["H6"].value == -3 and one_fund["O6"].value == -0.1
    assert one_fund["N6"].value == -0.7 and one_fund["N6"].comment.text == "Лицензия"
    previous = [row[:5] + row[6:11] + [row[5]] + row[13:] for row in rows]
    previous_export = invoices.post(api, json={**data, "rows": previous, "comments": {"fund-1": "Фонд"}})
    prior = load_workbook(BytesIO(previous_export.content)).active
    assert prior["G6"].value == 0.5 and prior["G6"].comment.text == "Фонд" and prior["N6"].value is None
    legacy = [row[:2] + [row[3]] + row[5:11] + [row[2]] + row[11:] for row in previous]
    legacy_export = invoices.post(api, json={**data, "rows": legacy, "comments": {"interest-1": "Кредит"}})
    old_sheet = load_workbook(BytesIO(legacy_export.content)).active
    assert [cell.value for cell in old_sheet[6][2:6]] == [1, -0.2, -3, None]
    assert old_sheet["D6"].comment.text == "Кредит" and old_sheet["K6"].value == -1
    assert invoices.post(api, json={**data, "categories": []}).status_code == 422
    monkeypatch.setattr(app, "_getCurrentUser", lambda _: {"login": "tester", "roles": ["User"]})
    assert invoices.post(api, json=data).status_code == 403


def test_bdds_access_validation_and_empty_snapshot(invoices, monkeypatch):
    page, api = "/Bitrix/bdds", "/api/bitrix/bdds"
    assert 'href="/Bitrix/bdds">БДДС' in invoices.get("/Bitrix").text
    assert "Бюджет движения денежных средств" in invoices.get(page).text
    with db.engine.begin() as conn:
        conn.exec_driver_sql("DELETE FROM bitrix_crm_snapshot_runs")
    empty = invoices.get(api).json()
    assert empty["check_threshold_kopecks"] == 2_000_000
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
