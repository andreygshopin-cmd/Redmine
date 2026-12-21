from sqlalchemy import create_engine

from src.redmine import app, db


def test_bitrix_deal_order_precedes_pagination_and_includes_removed_titles(monkeypatch):
    engine = create_engine("sqlite://")
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureBitrixDealSnapshotTables", lambda: None)
    runs = [{"id": 2, "captured_for_date": "2026-03-02"}, {"id": 1, "captured_for_date": "2026-03-01"}]
    monkeypatch.setattr(db, "listBitrixDealSnapshotRuns", lambda limit: runs)
    with engine.begin() as conn:
        conn.exec_driver_sql("CREATE TABLE bitrix_deal_snapshot_runs (id, captured_for_date, captured_at, total_deals)")
        conn.exec_driver_sql("INSERT INTO bitrix_deal_snapshot_runs VALUES (2, '2026-03-02', '2026-03-02', 4)")
        conn.exec_driver_sql("""CREATE TABLE bitrix_deal_snapshot_items (
            id, snapshot_run_id, deal_id, title, products, stage_id, stage_name, assigned_by_id,
            assigned_by_name, opportunity, currency_id, company_id, company_name, category_id,
            category_name, created_time, updated_time)""")
        conn.exec_driver_sql("""INSERT INTO bitrix_deal_snapshot_items (snapshot_run_id, deal_id, title)
            VALUES (1, 25, 'Бета'), (1, 10, 'Альфа'), (2, 10, 'Янтарь'), (2, 20, 'Альфа'),
                   (2, 40, 'Альфа'), (2, 30, 'Гамма')""")
    pages = [db.getBitrixDealSnapshotItems(page=i, pageSize=2)["deals"] for i in [1, 2]]
    assert [[r["deal_id"] for r in page] for page in pages] == [[20, 40], [30, 10]]
    assert [r["deal_id"] for r in db.compareBitrixDealSnapshots()["changes"]] == [20, 40, 25, 30, 10]
    engine.dispose()


def test_comparison_defaults_to_name_for_deals_only():
    assert 'let compareSort = { field: "title", direction: "asc" };' in app.buildBitrixDealSnapshotComparePage()
    assert 'let compareSort = { field: "deal_id", direction: "desc" };' in app.buildBitrixLeadSnapshotComparePage()
