import json
from unittest.mock import MagicMock

import pytest

from src.redmine import bitrix_client, db


@pytest.mark.parametrize("fields,expected", [
    ({"SEMANTICS": None, "EXTRA": {"SEMANTICS": "process"}}, "P"),
    ({"SEMANTICS": "S", "EXTRA": {"SEMANTICS": "success"}}, "S"),
    ({"SEMANTICS": "F", "EXTRA": {"SEMANTICS": "failure"}}, "F"),
    ({"SEMANTICS": "F", "EXTRA": {"SEMANTICS": "apology"}}, "F"),
    ({"SEMANTICS": "F", "EXTRA": {"SEMANTICS": "unexpected"}}, "F"),
    ({"SEMANTICS": None}, "P"),
    ({"EXTRA": {"SEMANTICS": "process"}}, "P"),
    ({"EXTRA": {"SEMANTICS": "unknown"}}, None),
    ({}, None),
])
def test_deal_stage_group_from_bitrix_status_response(monkeypatch, fields, expected):
    def request(portal, credential, method, params):
        if method == "crm.category.list":
            return {"result": {"categories": []}}
        assert method == "crm.status.list"
        return {"result": [{"STATUS_ID": "TEST", "NAME": "Стадия", **fields}]}

    monkeypatch.setattr(bitrix_client, "callBitrixRestMethod", request)
    data = bitrix_client.fetchBitrixDealDictionaries("https://crm.example.org", "test", [0])
    assert data["stage_catalog"]["0"]["TEST"]["semantics"] == expected


def test_deal_dictionary_reads_all_pages_and_preserves_sort_and_semantics(monkeypatch):
    def request(portal, credential, method, params):
        if method == "crm.category.list":
            return {"result": {"categories": [{"id": 2, "name": "КОТ"}]}}
        assert method == "crm.status.list"
        if params["filter"]["ENTITY_ID"] == "DEAL_STAGE":
            return {"result": [{"STATUS_ID": "NEW", "NAME": "Новая", "SORT": "10"}]}
        assert params["filter"]["ENTITY_ID"] == "DEAL_STAGE_2"
        if params["start"] == 0:
            return {"result": [{"STATUS_ID": "C2:LOST", "NAME": "Нет потребности", "SORT": "100",
                                "EXTRA": {"SEMANTICS": "F"}}], "next": 50}
        assert params["start"] == 50
        return {"result": [{"STATUS_ID": "C2:NEW", "NAME": "Начало", "SORT": "20", "EXTRA": {"SEMANTICS": "P"}},
                           {"STATUS_ID": "C2:WON", "NAME": "Выиграна", "SORT": "90", "SEMANTICS": "S"}]}

    monkeypatch.setattr(bitrix_client, "callBitrixRestMethod", request)
    data = bitrix_client.fetchBitrixDealDictionaries("https://crm.example.org", "test", [2, 2])
    assert data["stage_names"]["2:C2:NEW"] == "Начало"
    assert data["stage_catalog"]["0"]["NEW"]["sort"] == 10
    assert data["stage_catalog"]["2"] == {
        "C2:NEW": {"name": "Начало", "sort": 20, "semantics": "P"},
        "C2:WON": {"name": "Выиграна", "sort": 90, "semantics": "S"},
        "C2:LOST": {"name": "Нет потребности", "sort": 100, "semantics": "F"},
    }


@pytest.mark.parametrize("existing", [None, 42])
def test_stage_catalog_saved_on_insert_and_replaced_on_recapture(existing, monkeypatch):
    engine = MagicMock()
    connection = engine.begin.return_value.__enter__.return_value
    connection.execute.return_value.scalar_one_or_none.return_value = existing
    connection.execute.return_value.scalar_one.return_value = 42
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureBitrixDealSnapshotTables", lambda: None)
    catalog = {"0": {"NEW": {"name": "Новая", "sort": 10}, "EMPTY": {"name": "В бюджете", "sort": 30}}}
    assert "stageSemanticId" in bitrix_client.BITRIX_DEALS_SELECT_FIELDS
    db.createBitrixDealSnapshot([{"id": 1, "stageId": "NEW", "stageSemanticId": "P"}],
                                "2026-10-01", {"stage_catalog": catalog})
    write, = [call for call in connection.execute.call_args_list if "stage_catalog" in str(call.args[0])]
    assert ("UPDATE" if existing else "INSERT") in str(write.args[0])
    saved = json.loads(write.args[1]["stage_catalog"])
    assert saved["0"]["NEW"] == {**catalog["0"]["NEW"], "semantics": "P"}
    assert saved["0"]["EMPTY"] == catalog["0"]["EMPTY"]
