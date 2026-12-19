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
    ("", " //CRM: Воронка = Pipeline A; Стадия = Signed", False),
    ("", "//CRM: Продукты = Test product", False),
    ("", "//" + PORTAL + "/crm/deal/details/10/", False),
    ("", "-CRM: Продукты = Test product", False),
    ("", "-CRM: Воронка = Pipeline A; Стадия = Signed", False),
    ("", "-" + PORTAL + "/crm/deal/details/10/", False),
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


def test_commented_lines_do_not_add_sources_or_errors(crm):
    note = "\n".join([
        "  //CRM:Воронка=Pipeline A;Стадия=Signed",
        "//CRM: Продукты = Test product",
        "//CRM: Воронка =",
        "//-" + PORTAL + "/crm/deal/details/10/",
        "//" + PORTAL + "/crm/deal/details/20/",
        "//https://foreign.example.org/crm/deal/details/42/",
    ])
    result = report([topic(note=note, url="")])
    assert result["skipped_topics"] == 1
    assert result["rows"] == []
    assert not crm["calls"] and not crm["rest_calls"]
    row = report([topic(note=note)])["rows"][0]
    assert row["deal_ids"] == [10]
    assert row["crm_amount"] == 1
    assert not row["problems"]


@pytest.mark.parametrize("exclude_first", [False, True])
def test_exclude_link_wins_over_all_inclusions_and_duplicate_pairs(crm, exclude_first):
    line = "-" + PORTAL + "/crm/deal/details/10/"
    inclusions = ["CRM: Продукты = Test product", "CRM: Воронка = Pipeline A; Стадия = Next year budget"]
    lines = [line, *inclusions] if exclude_first else [*inclusions, line]
    result = report([topic(id="excluded", note="\n".join(lines)), topic(id="included")])
    row = result["rows"][0]
    assert row["deal_ids"] == [20]
    assert [invoice["id"] for invoice in row["invoices"]] == [2]
    assert row["crm_amount"] == 2.5
    assert row["problems"] == []
    assert result["duplicate_pairs"] == []
    assert result["rows"][1]["deal_ids"] == [10]


def test_exclude_pipeline_removes_product_deals_and_invoice_free_deals(crm):
    note = "\n".join([
        "CRM: Продукты = Test product",
        "CRM: Воронка = Pipeline B; Стадия = Next year budget",
        "-CRM: Воронка = Pipeline A; Стадия = Next year budget",
        "-CRM: Воронка = Pipeline B; Стадия = Next year budget",
    ])
    row = report([topic(note=note)])["rows"][0]
    assert row["deal_ids"] == [20]
    assert row["crm_amount"] == 2.5
    assert row["fallback_deals"] == []
    assert row["problems"] == []


def test_exclude_product_removes_entire_deal_and_matching_unlinked_invoice(crm):
    crm["invoices"].extend([
        {"id": 5, "parentId2": 10, "begindate": "2027-01-02", "net": "100", "currencyId": "RUB", "product": [9]},
        {"id": 6, "parentId2": None, "begindate": "2027-01-02", "net": "100", "currencyId": "RUB", "product": [9]},
    ])
    crm["invoices"][0]["net"] = None
    note = "\n".join([
        "CRM: Продукты = Test product",
        "CRM: Продукты = Other product",
        "-CRM: Продукты = other PRODUCT",
    ])
    result = report([topic(id="excluded", note=note), topic(id="included")])
    row = result["rows"][0]
    assert row["deal_ids"] == [20]
    assert [invoice["id"] for invoice in row["invoices"]] == [2]
    assert row["crm_amount"] == 2.5
    assert row["problems"] == []
    assert result["duplicate_pairs"] == []
    assert result["rows"][1]["problems"]


def test_exclusion_product_fields_are_loaded_even_without_positive_product_filter(crm):
    crm["invoices"][0]["product"] = [9]
    row = report([topic(note="-CRM: Продукты = Other product")])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["invoices"] == []
    assert row["deal_ids"] == []
    assert row["fallback_deals"] == []
    assert row["problems"] == []
    assert "product" in next(call[2] for call in crm["calls"] if call[0] == 31)


def test_explicit_exclusion_does_not_fetch_missing_deal_or_fallback(crm):
    excluded = PORTAL + "/crm/deal/details/999/"
    row = report([topic(url=excluded, note="-" + excluded)])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["deal_ids"] == []
    assert row["problems"] == []
    assert crm["calls"] == []


def test_exclusion_only_topic_does_not_request_crm(crm):
    note = "\n".join(["-CRM: Продукты = Test product",
                      "-CRM: Воронка = Pipeline A; Стадия = Signed",
                      "-" + PORTAL + "/crm/deal/details/10/"])
    result = report([topic(url="", note=note)])
    assert result["skipped_topics"] == 1
    assert result["rows"] == []
    assert not crm["calls"] and not crm["rest_calls"]


def test_excluded_invoice_free_deal_is_not_counted_even_if_another_topic_uses_it(crm):
    link = PORTAL + "/crm/deal/details/30/"
    result = report([topic(id="excluded", url=link, note="-" + link),
                     topic(id="included", url=link)])
    assert [row["crm_amount"] for row in result["rows"]] == [0, 5]
    assert result["rows"][0]["fallback_deals"] == []
    assert result["rows"][1]["fallback_deals"][0]["id"] == 30
    assert result["duplicate_pairs"] == []


@pytest.mark.parametrize("note", [
    "-CRM: Воронка = Missing; Стадия = Signed",
    "-CRM: Воронка = Pipeline A",
    "-CRM: Продукты =",
    "-https://foreign.example.org/crm/deal/details/10/",
])
def test_invalid_exclusion_is_not_silently_ignored(note, crm):
    row = report([topic(note=note)])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"]


def test_preview_matches_reconciliation_and_fetches_product_deal_titles(crm):
    note = "\n".join(["CRM: Продукты = Test product",
                      "CRM: Воронка = Pipeline B; Стадия = Next year budget",
                      "//" + PORTAL + "/crm/deal/details/999/",
                      "-" + PORTAL + "/crm/deal/details/10/"])
    expected = report([topic(note=note)])["rows"][0]
    crm["calls"].clear()
    result = check.preview_deals(note, topic()["url"], 2027, PORTAL, "test")
    assert [deal["id"] for deal in result["deals"]] == expected["deal_ids"] == [20, 30]
    assert [deal["title"] for deal in result["deals"]] == ["Second contract", "Third contract"]
    assert result["deals"][0]["url"] == PORTAL + "/crm/deal/details/20/"
    assert not result["problems"]
    assert (2, {"@id": [20]}, ["id", "title"]) in crm["calls"]
    assert [deal["amount"] for deal in result["deals"]] == [2.5, 5]
    assert [deal["uses_deal_amount"] for deal in result["deals"]] == [False, True]
    assert [[item["id"] for item in deal["invoices"]] for deal in result["deals"]] == [[2], []]
    assert result["crm_amount"] == expected["crm_amount"] == 7.5


def test_preview_breakdown_only_includes_counted_invoices_in_date_order(crm):
    crm["invoices"][0].update(title="March", begindate="2027-03-20T00:00:00+04:00")
    crm["invoices"].extend([
        {**crm["invoices"][0], "id": 5, "title": "February", "begindate": "2027-02-01", "net": "3210,75|RUB"},
        {**crm["invoices"][0], "id": 6, "title": "Other product", "product": [9]},
        {**crm["invoices"][0], "id": 7, "title": "Zero", "begindate": "2027-03-21", "net": "0"},
    ])
    note = "CRM: Продукты = Test product"
    result = check.preview_deals(note, "", 2027, PORTAL, "test")
    first, second = result["deals"]
    assert [item["id"] for item in first["invoices"]] == [5, 1, 7]
    assert first["invoices"][0] == {
        "id": 5, "title": "February", "deal_id": 10, "date": "2027-02-01",
        "amount_without_vat_rub": "3210.75", "url": PORTAL + "/crm/type/31/details/5/",
    }
    assert first["invoices"][2]["amount_without_vat_rub"] == "0"
    assert first["amount"] == 1.00321075
    assert [item["id"] for item in second["invoices"]] == [2]
    assert result["unlinked_invoices"] == []
    invoice_calls = [fields for entity, _, fields in crm["calls"] if entity == 31]
    assert len(invoice_calls) == 1 and "title" in invoice_calls[0]
    expected = report([topic(note=note, url="")])["rows"][0]
    assert result["crm_amount"] == expected["crm_amount"]
    assert "url" not in expected["invoices"][0]


def test_preview_invalid_invoice_amount_is_not_zero(crm):
    crm["invoices"][0].update(net=None, currencyId="USD")
    result = check.preview_deals("CRM: Продукты = Test product", "", 2027, PORTAL, "test")
    assert [deal["id"] for deal in result["deals"]] == [10, 20]
    assert result["problems"]
    assert result["crm_amount"] is None
    assert [deal["amount"] for deal in result["deals"]] == [None, 2.5]
    assert result["deals"][0]["invoices"][0]["amount_without_vat_rub"] is None


def test_preview_link_only_calculates_selected_year_invoices(crm):
    result = check.preview_deals("", topic()["url"], 2027, PORTAL, "test")
    assert [deal["id"] for deal in result["deals"]] == [10]
    assert not result["problems"]
    assert result["deals"][0]["amount"] == result["crm_amount"] == 1
    assert [item["id"] for item in result["deals"][0]["invoices"]] == [1]
    assert any(call[0] == 31 for call in crm["calls"])


def test_preview_comments_only_is_empty(crm):
    result = check.preview_deals("//CRM: Продукты = Test product", "", 2027, PORTAL, "test")
    assert result == {"year": 2027, "deals": [], "problems": [],
                      "crm_amount": 0, "unlinked_invoice_count": 0, "unlinked_invoice_amount": 0,
                      "unlinked_invoices": []}
    assert not crm["calls"] and not crm["rest_calls"]


def test_preview_failed_product_exclusion_reports_incomplete(crm, monkeypatch):
    def unavailable(*args):
        raise RuntimeError("secret-webhook")
    monkeypatch.setattr(check.crm, "fetchBitrixCrmItemFields", unavailable)
    result = check.preview_deals("-CRM: Продукты = Test product", topic()["url"], 2027, PORTAL, "test")
    assert result["problems"]
    assert "secret-webhook" not in str(result)


def test_preview_includes_unlinked_invoices_in_crm_total(crm):
    crm["invoices"][0]["parentId2"] = None
    result = check.preview_deals("CRM: Продукты = Test product", "", 2027, PORTAL, "test")
    assert [deal["amount"] for deal in result["deals"]] == [2.5]
    assert result["unlinked_invoice_count"] == 1
    assert [item["id"] for item in result["unlinked_invoices"]] == [1]
    assert [item["id"] for item in result["deals"][0]["invoices"]] == [2]
    assert result["unlinked_invoice_amount"] == 1
    assert result["crm_amount"] == 3.5


def test_preview_deal_with_only_other_year_invoices_has_zero_contribution(crm):
    crm["invoices"] = [{"id": 1, "parentId2": 10, "begindate": "2026-01-01", "net": "100", "currencyId": "RUB"}]
    result = check.preview_deals("", topic()["url"], 2027, PORTAL, "test")
    assert result["deals"][0]["amount"] == 0
    assert result["deals"][0]["invoices"] == []
    assert not result["deals"][0]["uses_deal_amount"]
    assert result["crm_amount"] == 0
