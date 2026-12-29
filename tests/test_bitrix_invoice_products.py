import sqlite3

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.pool import StaticPool

from src.redmine import app, db


@pytest.fixture
def invoices(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool, connect_args={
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
