import json
from unittest.mock import MagicMock

import pytest
from fastapi import HTTPException

from src.redmine import app as app_module, bitrix_client as crm, db


PORTAL = "https://crm.example.org"


def test_invoice_metadata_failure_stops_capture_without_exposing_credentials(monkeypatch):
    def failed(*args):
        raise RuntimeError("secret-webhook")
    monkeypatch.setattr(crm, "fetchBitrixCrmItemFields", failed)
    with pytest.raises(RuntimeError, match="Срез не сохранен") as error:
        crm.buildBitrixInvoiceSelectFields(PORTAL, "test")
    assert "secret-webhook" not in str(error.value)


def test_invoice_metadata_must_include_net_amount(monkeypatch):
    monkeypatch.setattr(crm, "fetchBitrixCrmItemFields", lambda *args: {"products": {"title": "Продукты"}})
    with pytest.raises(RuntimeError, match="Цена без НДС"):
        crm.buildBitrixInvoiceSelectFields(PORTAL, "test")


def test_empty_metadata_is_not_cached_and_next_attempt_can_recover(monkeypatch):
    monkeypatch.setattr(crm, "_BITRIX_CRM_FIELD_CACHE", {})
    responses = iter([{"result": {}}, {"result": {"fields": {"net": {"title": "Цена без НДС"}}}}])
    monkeypatch.setattr(crm, "callBitrixRestMethod", lambda *args, **kwargs: next(responses))
    with pytest.raises(RuntimeError):
        crm.buildBitrixInvoiceSelectFields(PORTAL, "test")
    fields, metadata = crm.buildBitrixInvoiceSelectFields(PORTAL, "test")
    assert "net" in fields
    assert metadata["invoice_extra_field_names"]["amount_without_vat"] == "net"


@pytest.mark.parametrize("amount", [None, "", "not a number"])
def test_all_missing_net_amounts_never_replace_existing_snapshot(amount, monkeypatch):
    engine = MagicMock()
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureBitrixDealSnapshotTables", lambda: None)
    with pytest.raises(RuntimeError, match="прежний срез остается доступен"):
        db.createBitrixCrmSnapshot("invoice", [{"id": 1, "net": amount}], "2027-01-01",
            {"invoice_extra_field_names": {"amount_without_vat": "net"}})
    engine.begin.assert_not_called()


def test_zero_net_amount_is_valid_and_individual_missing_values_are_allowed(monkeypatch):
    engine = MagicMock()
    connection = engine.begin.return_value.__enter__.return_value
    connection.execute.return_value.scalar_one_or_none.return_value = 7
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureBitrixDealSnapshotTables", lambda: None)
    result = db.createBitrixCrmSnapshot("invoice", [{"id": 1, "net": "0|RUB"}, {"id": 2}], "2027-01-01",
        {"invoice_extra_field_names": {"amount_without_vat": "net"}})
    assert result["amount_without_vat_items"] == 1
    assert result["total_items"] == 2
    payload = connection.execute.call_args.args[1]
    assert payload[0]["amount_without_vat"] == 0
    assert payload[1]["amount_without_vat"] is None


@pytest.fixture
def capture_session(monkeypatch):
    monkeypatch.setattr(app_module.config, "databaseUrl", "postgresql://test")
    monkeypatch.setattr(app_module, "requireBitrixConfig", lambda: None)
    monkeypatch.setattr(app_module, "refreshBitrixUsersDictionary", lambda: {})
    monkeypatch.setattr(app_module, "refreshBitrixCompaniesDictionary", lambda: {})
    monkeypatch.setattr(app_module, "_bitrixCaptureSessions", {})
    def unexpected_delete(*args):
        pytest.fail("Existing snapshot was deleted before its replacement was ready")
    monkeypatch.setattr(app_module, "deleteBitrixDealSnapshotForDate", unexpected_delete)
    monkeypatch.setattr(app_module, "deleteBitrixCrmSnapshotForDate", unexpected_delete)
    return app_module.startBitrixSnapshotCapture(entities="deal,lead,invoice")


def test_deal_products_captured_as_labels_in_both_paths(capture_session, monkeypatch):
    fields = {
        "ufDeal": {"listLabel": "Продукты", "items": [
            {"ID": "5", "VALUE": "КОТ ПОДДЕРЖКА"}, {"ID": 9, "VALUE": "КОТ ПОДПИСКА"}]},
        "ufKot": {"title": "КОТ ПРОДУКТЫ", "items": [{"ID": "45", "VALUE": "КОТ ПОДДЕРЖКА"}]},
        "ufEnergy": {"formLabel": "Продукты (энергетика)"},
        "ufOther": {"title": "Продукты конкурентов"},
    }
    monkeypatch.setattr(crm, "fetchBitrixCrmItemFields", lambda *args: fields)
    def page(*args, **kwargs):
        assert kwargs["entityTypeId"] == 2
        assert {"ufDeal", "ufKot", "ufEnergy"} <= set(kwargs["selectFields"])
        assert "ufOther" not in kwargs["selectFields"]
        return {"items": [{"id": 1, "ufDeal": [5, "9", 5], "ufKot": 45},
                          {"id": 2, "ufDeal": []}, {"id": 3, "ufKot": "45"},
                          {"id": 4, "ufEnergy": ["АСУРЭО-ТП"]}], "total": 4}
    monkeypatch.setattr(crm, "fetchBitrixCrmItemsPage", page)
    monkeypatch.setattr(crm, "fetchAllBitrixCrmItems", page)
    full = crm.fetchAllBitrixDeals(PORTAL, "test", includeProducts=True)
    assert db.bitrixProductLabels(full["items"][0], full["deal_product_fields"]) == [
        "КОТ ПОДДЕРЖКА", "КОТ ПОДПИСКА"]
    monkeypatch.setattr(app_module, "getBitrixUserNamesByIds", lambda ids: {})
    monkeypatch.setattr(app_module, "getBitrixCompanyNamesByIds", lambda ids: {})
    monkeypatch.setattr(app_module, "fetchBitrixDealDictionaries", lambda **kwargs: {})
    engine = MagicMock()
    connection = engine.begin.return_value.__enter__.return_value
    connection.execute.return_value.scalar_one_or_none.return_value = 7
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureBitrixDealSnapshotTables", lambda: None)
    result = app_module.captureBitrixSnapshotPage(app_module.BitrixCapturePagePayload(
        session_id=capture_session["session_id"], entity="deal", start=0))
    assert result["done"] and result["snapshot"]["total_deals"] == 4
    sql, rows = connection.execute.call_args.args
    assert ":products" in str(sql)
    assert [row["products"] for row in rows] == [
        "КОТ ПОДДЕРЖКА, КОТ ПОДПИСКА", None, "КОТ ПОДДЕРЖКА", "АСУРЭО-ТП"]
    assert [json.loads(row["product_labels"]) for row in rows] == [
        ["КОТ ПОДДЕРЖКА", "КОТ ПОДПИСКА"], [], ["КОТ ПОДДЕРЖКА"], ["АСУРЭО-ТП"]]


def test_deal_missing_product_field_preserves_previous_snapshot(capture_session, monkeypatch):
    monkeypatch.setattr(crm, "fetchBitrixCrmItemFields", lambda *args: {"other": {"title": "Продукты конкурентов"}})
    save = MagicMock()
    monkeypatch.setattr(app_module, "createBitrixDealSnapshot", save)
    with pytest.raises(HTTPException, match="поля продуктов"):
        app_module.captureBitrixSnapshotPage(app_module.BitrixCapturePagePayload(
            session_id=capture_session["session_id"], entity="deal", start=0))
    save.assert_not_called()


def test_start_and_failed_invoice_page_preserve_previous_snapshots(capture_session, monkeypatch):
    def failed(*args, **kwargs):
        raise RuntimeError("Не удалось получить поля счетов CRM")
    monkeypatch.setattr(app_module, "fetchBitrixInvoicesPage", failed)
    finalize = MagicMock()
    monkeypatch.setattr(app_module, "finalizeBitrixCaptureEntity", finalize)
    with pytest.raises(HTTPException) as error:
        app_module.captureBitrixSnapshotPage(app_module.BitrixCapturePagePayload(
            session_id=capture_session["session_id"], entity="invoice", start=0))
    assert error.value.status_code == 502
    finalize.assert_not_called()


def test_truncated_invoice_response_is_not_saved(capture_session, monkeypatch):
    monkeypatch.setattr(app_module, "fetchBitrixInvoicesPage", lambda *args, **kwargs:
        {"items": [{"id": 1}], "total": 2, "next": None})
    finalize = MagicMock()
    monkeypatch.setattr(app_module, "finalizeBitrixCaptureEntity", finalize)
    with pytest.raises(HTTPException, match="неполный срез"):
        app_module.captureBitrixSnapshotPage(app_module.BitrixCapturePagePayload(
            session_id=capture_session["session_id"], entity="invoice", start=0))
    finalize.assert_not_called()


def test_complete_invoice_capture_keeps_vat_fields_across_pages(capture_session, monkeypatch):
    monkeypatch.setattr(crm, "fetchBitrixCrmItemFields", lambda *args:
        {"net": {"title": "Цена без НДС"}, "vat": {"title": "Сумма с НДС?"}})
    def page(*args, **kwargs):
        assert "net" in kwargs["selectFields"] and "vat" in kwargs["selectFields"]
        if kwargs["start"] == 0:
            return {"items": [{"id": 1, "net": "100,25|RUB", "vat": "1"}], "total": 2, "next": 1}
        return {"items": [{"id": 2, "net": "200|RUB", "vat": "0"}], "total": 2, "next": None}
    monkeypatch.setattr(crm, "fetchBitrixCrmItemsPage", page)
    monkeypatch.setattr(app_module, "getBitrixUserNamesByIds", lambda ids: {})
    monkeypatch.setattr(app_module, "getBitrixCompanyNamesByIds", lambda ids: {})
    monkeypatch.setattr(app_module, "fetchBitrixCrmItemDictionaries", lambda **kwargs:
        crm.resolveBitrixInvoiceExtraFields(PORTAL, "test"))
    stored = []
    def save(entity, items, date, dictionaries):
        stored.extend(db._normalizeBitrixCrmSnapshotItems(entity, items, dictionaries))
        return {"total_items": len(items), "amount_without_vat_items": len(items)}
    monkeypatch.setattr(app_module, "createBitrixCrmSnapshot", save)
    first = app_module.captureBitrixSnapshotPage(app_module.BitrixCapturePagePayload(
        session_id=capture_session["session_id"], entity="invoice", start=0))
    assert not first["done"] and not stored
    last = app_module.captureBitrixSnapshotPage(app_module.BitrixCapturePagePayload(
        session_id=capture_session["session_id"], entity="invoice", start=1))
    assert last["done"] and last["snapshot"]["amount_without_vat_items"] == 2
    assert [row["amount_without_vat"] for row in stored] == [100.25, 200]
    assert [row["amount_includes_vat"] for row in stored] == ["Да", "Нет"]
