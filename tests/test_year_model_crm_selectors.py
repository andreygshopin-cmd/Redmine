from decimal import Decimal

import pytest

from src.redmine import year_model_crm as check
from tests.test_year_model_crm import PORTAL, crm, topic


def report(topics):
    return check.reconcile(topics, 2027, PORTAL, "test")


@pytest.mark.parametrize("url,note,expected", [
    ("", "", False), (" ", "Обычный комментарий", False),
    ("", "https://example.org/document", False),
    ("", "https://example.org：oops", False),
    (PORTAL + "/crm/deal/details/10/", "", True),
    ("https://example.org/source", "", True),
    ("", PORTAL + "/crm/deal/details/10/", True),
    ("", "CRM: Продукты = Test product", True),
    ("", "Продукты: Test product", True),
    ("", "CRM: Воронка = Pipeline A; Стадия = Signed", True),
    ("", "CRM: Воронка = Pipeline A", True),
])
def test_crm_reference_badge_uses_reconciliation_sources(url, note, expected):
    assert bool(check.has_crm_reference({"url": url, "note": note})) is expected


def test_multiple_canonical_product_and_pipeline_lines():
    source = check.topic_sources(topic(url="", note="\n".join([
        "CRM: Продукты = Test product", "CRM: Продукты = Other product",
        "CRM: Продукты = Test product",
        "CRM: Воронка = Pipeline A; Стадия = Next year budget",
        'crm: стадия = "Signed"; воронка = «Pipeline B»;',
        "CRM: Воронка = Pipeline A; Стадия = Next year budget",
    ])), PORTAL)
    assert source["products"] == {"Test product", "Other product"}
    assert source["pipelines"] == {("Pipeline A", "Next year budget"), ("Pipeline B", "Signed")}
    assert source["problems"] == []


@pytest.mark.parametrize("note", ["CRM: Воронка = Pipeline A", "CRM: Стадия = Signed",
    "CRM: Воронка = ; Стадия = Signed", "CRM: Воронка = Pipeline A; Стадия =",
    "CRM: Воронка = Pipeline A; Стадия = Signed; Стадия = Other",
    "CRM: Воронка: Pipeline A; Стадия: Signed"])
def test_incomplete_pipeline_line_is_reported_instead_of_ignored(note, crm):
    row = report([topic(note=note, url="")])["rows"][0]
    assert row["problems"]
    assert row["crm_amount"] is None
    assert not crm["rest_calls"]


def test_pipeline_and_stage_are_an_exact_pair(crm):
    row = report([topic(note="CRM: Воронка = pipeline a; Стадия = next year budget", url="")])["rows"][0]
    assert row["deal_ids"] == [10]
    assert row["invoice_count"] == 1
    assert row["crm_amount"] == 1
    assert row["fallback_deals"] == []
    assert next(call[1] for call in crm["calls"] if call[0] == 2) == {"categoryId": 2, "stageId": "C2:BUDGET"}


def test_multiple_pipelines_links_and_products_are_deduplicated(crm):
    note = "\n".join(["CRM: Продукты = Test product",
        "CRM: Воронка = Pipeline A; Стадия = Next year budget",
        "CRM: Воронка = Pipeline A; Стадия = Signed",
        "CRM: Воронка = Pipeline B; Стадия = Next year budget",
        PORTAL + "/crm/deal/details/30/"])
    result = report([topic(id="all", note=note), topic(id="link", url=PORTAL + "/crm/deal/details/30/")])
    row = result["rows"][0]
    assert row["deal_ids"] == [10, 20, 30]
    assert row["invoice_amount"] == 3.5
    assert row["fallback_deal_amount"] == 5
    assert row["crm_amount"] == 8.5
    assert len(row["fallback_deals"]) == 1
    assert [d["id"] for d in result["duplicate_pairs"][0]["deals"]] == [30]


@pytest.mark.parametrize("note", ["CRM: Воронка = Missing; Стадия = Signed",
                                   "CRM: Воронка = Pipeline A; Стадия = Missing"])
def test_unknown_pipeline_or_stage_is_incomplete(note, crm):
    row = report([topic(note=note, url="")])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"]
    assert crm["calls"] == []


def test_pipeline_dictionary_error_does_not_expose_credentials(crm, monkeypatch):
    def failed(*args):
        raise RuntimeError("https://secret-webhook.example.org/token")
    monkeypatch.setattr(check.crm, "callBitrixRestMethod", failed)
    row = report([topic(note="CRM: Воронка = Pipeline A; Стадия = Signed", url="")])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"]
    assert "secret-webhook" not in str(row)


def test_pipeline_categories_can_span_multiple_pages(crm, monkeypatch):
    original = check.crm.callBitrixRestMethod
    def paginated(portal, credential, method, payload):
        if method == "crm.category.list":
            if payload.get("start", 0) == 0:
                return {"result": {"categories": [{"id": 3, "name": "Pipeline B"}]}, "next": 50}
            return {"result": {"categories": [{"id": 2, "name": "Pipeline A"}]}}
        return original(portal, credential, method, payload)
    monkeypatch.setattr(check.crm, "callBitrixRestMethod", paginated)
    assert report([topic(note="CRM: Воронка = Pipeline A; Стадия = Signed", url="")])["rows"][0]["crm_amount"] == 2.5


def test_deal_without_any_invoices_uses_its_full_amount(crm):
    crm["invoices"] = []
    crm["deals"][0]["opportunity"] = "1 234 567,89"
    row = report([topic()])["rows"][0]
    assert row["invoice_amount"] == 0
    assert row["crm_amount"] == 1.23456789
    assert row["fallback_deals"][0]["amount_rub"] == "1234567.89"
    assert row["fallback_deals"][0]["url"] == PORTAL + "/crm/deal/details/10/"
    assert any(call[1] == {"@parentId2": [10]} and call[2] == ["id", "parentId2"] for call in crm["calls"])


@pytest.mark.parametrize("invoice_date", ["2026-12-31", "2028-01-01", None])
def test_invoice_outside_selected_year_or_without_date_prevents_fallback(invoice_date, crm):
    crm["invoices"] = [{"id": 1, "parentId2": 10, "begindate": invoice_date, "net": "1", "currencyId": "RUB"}]
    row = report([topic()])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["fallback_deals"] == []
    assert row["problems"] == []


def test_zero_invoice_is_not_replaced_by_deal_amount(crm):
    crm["invoices"][0]["net"] = "0"
    row = report([topic()])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["fallback_deals"] == []
    assert not any(call[0] == 31 and ">=begindate" not in call[1] for call in crm["calls"])


def test_invalid_invoice_is_not_replaced_by_deal_amount(crm):
    crm["invoices"][0]["net"] = None
    row = report([topic()])["rows"][0]
    assert row["crm_amount"] is None
    assert row["fallback_deals"] == []
    assert row["problems"]


def test_incomplete_topic_keeps_known_invoice_free_deal_subtotal(crm):
    crm["invoices"][0]["net"] = None
    row = report([topic(note=PORTAL + "/crm/deal/details/30/")])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"]
    assert row["fallback_deal_amount"] == 5
    assert [deal["id"] for deal in row["fallback_deals"]] == [30]


def test_failed_all_time_invoice_search_never_uses_fallback(crm, monkeypatch):
    crm["invoices"] = []
    original = check.crm.fetchAllBitrixCrmItems
    def failed(portal, credential, **kwargs):
        if kwargs["entityTypeId"] == 31 and ">=begindate" not in kwargs["filters"]:
            raise RuntimeError("secret-webhook")
        return original(portal, credential, **kwargs)
    monkeypatch.setattr(check.crm, "fetchAllBitrixCrmItems", failed)
    row = report([topic()])["rows"][0]
    assert row["crm_amount"] is None
    assert row["fallback_deals"] == []
    assert row["problems"] and "secret-webhook" not in str(row)


@pytest.mark.parametrize("value,currency", [(None, "RUB"), ("NaN", "RUB"), ("10", "USD"), ("10", None)])
def test_unusable_deal_amount_is_not_zero(value, currency, crm):
    crm["invoices"] = []
    crm["deals"][0].update(opportunity=value, currencyId=currency)
    row = report([topic()])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"]


def test_many_deals_fallback_is_checked_in_batches_and_counted_once(crm):
    crm["deals"] = [{"id": i, "categoryId": 2, "stageId": "C2:BUDGET", "opportunity": "1000000", "currencyId": "RUB"} for i in range(1, 55)]
    crm["invoices"] = [{"id": 1, "parentId2": 54, "begindate": "2026-01-01", "net": "100", "currencyId": "RUB"}]
    row = report([topic(note="CRM: Воронка = Pipeline A; Стадия = Next year budget")])["rows"][0]
    assert row["crm_amount"] == 53
    assert len(row["fallback_deals"]) == 53
    assert sum(Decimal(d["amount_rub"]) for d in row["fallback_deals"]) == Decimal("53000000")
    all_time = [call for call in crm["calls"] if call[0] == 31 and ">=begindate" not in call[1]]
    assert [len(call[1]["@parentId2"]) for call in all_time] == [50, 4]


def test_product_selection_does_not_start_using_deal_products_for_fallback(crm):
    crm["invoices"] = []
    row = report([topic(note="CRM: Продукты = Test product", url="")])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["fallback_deals"] == []
    assert all(call[0] == 31 for call in crm["calls"])
