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
    ("", "/* CRM: Продукты = Test product\n" + PORTAL + "/crm/deal/details/10/\n*/", False),
    ("", "/* CRM: Продукты = Test product", False),
    ("", "/* текст */" + PORTAL + "/crm/deal/details/10/", True),
    ("", "-CRM: Продукты = Test product", False),
    ("", "-CRM: Воронка = Pipeline A; Стадия = Signed", False),
    ("", "-" + PORTAL + "/crm/deal/details/10/", False),
])
def test_crm_reference_badge_uses_reconciliation_sources(url, note, expected):
    assert bool(check.has_crm_reference({"url": url, "note": note})) is expected


@pytest.mark.parametrize("value,pattern,expected", [
    ("АСУРЭО-ТП", "АСУРЭО-ТП*", True),
    ("асурэо-тп 2027", "АСУРЭО-ТП*", True),
    ("АСУРЭО-ТП 2027", "АСУРЭО-ТП", False),
    ("Другое АСУРЭО-ТП", "АСУРЭО-ТП*", False),
    ("АСУРЭО-ТП", "*ТП", True),
    ("ТП", "*ТП*", True),
    ("АСУРЭО-ТП (год)", "А*ЭО*ТП**(год)", True),
    ("АСУРЭО-ТП", "АСУРЭО*-ТП", True),
    ("ТП [1]?", "ТП*[1]?", True),
    ("ТП 1А", "ТП*[1]?", False),
    ("", "*", True),
])
def test_crm_name_only_star_is_special(value, pattern, expected):
    assert check.matches_name(value, pattern) is expected


def test_block_comments_hide_rules_exclusions_and_links_but_keep_line_numbers():
    note = "\r\n".join([
        " // /* строка отключена",
        "/* CRM: Воронка = Нет стадии",
        PORTAL + "/crm/deal/details/10/",
        "- CRM: Продукты = *",
        "*/ CRM: Продукты = АСУРЭО-ТП /* без крупных */",
        "/* игнорировать */ - CRM: Продукты = Test product /* текст */",
        PORTAL + "/crm/deal/details/20/ /* активная ссылка */",
        "CRM: Воронка = Без стадии",
    ])
    source = check.topic_sources(topic(url="", note=note), PORTAL)
    assert source["products"] == {"АСУРЭО-ТП"}
    assert source["deal_ids"] == {20}
    assert source["excluded_products"] == {"Test product"}
    assert len(source["problems"]) == 1 and "№8" in source["problems"][0]


def test_exact_and_wildcard_selection_and_exclusion_for_each_product(crm):
    crm["deals"][0]["product"] = ["Postgres", "Централизация"]
    crm["invoices"][0].update(product=["Postgres", {"VALUE": "АСУРЭО-ТП"}, "Централизация"])
    crm["invoices"][1].update(parentId2=10, product=["АСУРЭО-ТП крупные", 5])
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "product": [9, "асурэо-тп"], "kot": "АСУРЭО-ТП"})
    exact = "CRM: Продукты = АСУРЭО-ТП"
    rows = report([topic(id="only", note=exact, url=""),
                   topic(id="both", note=exact + "*\n" + exact, url=""),
                   topic(id="large", note="- " + exact),
                   topic(id="none", note="- " + exact + "*")])["rows"]
    assert [row["crm_amount"] for row in rows] == [2, 4.5, 2.5, 0]
    assert [[i["id"] for i in row["invoices"]] for row in rows] == [[1, 5], [1, 2, 5], [2], []]
    crm["deals"][0]["product"].append("АСУРЭО-ТП крупные")
    assert report([topic(note="- " + exact)])["rows"][0]["crm_amount"] == 2.5
    crm["deals"][0]["product"].append("АСУРЭО-ТП")
    assert report([topic(note="- " + exact)])["rows"][0]["deal_ids"] == []


def test_product_wildcard_deduplicates_and_matches_export(crm):
    crm["invoices"][0]["product"] = "АСУРЭО-ТП"
    crm["invoices"][1].update(product="АСУРЭО", energy="асурэо-тп 2027")
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "product": "Другое АСУРЭО-ТП"})
    note = ("CRM: Продукты = АСУРЭО-ТП* /* пояснение */\nCRM: Продукты = АСУРЭО-ТП\n"
            "/*\n-CRM: Продукты = *\nCRM: Продукты = Другое*\n*/")
    item = topic(note=note, url="", kind="topic")
    row = check.reconcile([item], 2027, PORTAL, "test", check_coverage=True)["rows"][0]
    assert [invoice["id"] for invoice in row["invoices"]] == [1, 2]
    assert row["crm_amount"] == 3.5
    assert check.preview_deals(note, "", 2027, PORTAL, "test")["crm_amount"] == 3.5
    assert check.direction_deals([item], 2027, PORTAL, "test")["t"]["deal_total"] == Decimal("3.5")


def test_wildcard_excludes_whole_deal_then_only_matching_invoices(crm):
    crm["deals"][0]["product"] = [5, "АСУРЭО-ТП 2027"]
    crm["invoices"].append({**crm["invoices"][1], "id": 5, "product": "АСУРЭО-ТП"})
    note = "CRM: Продукты = *\n- CRM: Продукты = АСУРЭО-ТП*"
    result = check.preview_deals(note, "", 2027, PORTAL, "test")
    assert not result["problems"]
    assert [deal["id"] for deal in result["deals"]] == [20]
    assert [invoice["id"] for invoice in result["deals"][0]["invoices"]] == [2]
    assert result["crm_amount"] == 2.5


def test_wildcard_excludes_linked_deal_without_invoices(crm):
    crm["invoices"] = []
    crm["deals"][0]["product"] = ["АСУРЭО-ТП"]
    row = report([topic(note="- CRM: Продукты = АСУРЭО-ТП*")])["rows"][0]
    assert row["deal_ids"] == [] and row["crm_amount"] == 0
    assert not any(call[0] == 31 for call in crm["calls"])


def test_star_alone_matches_empty_product_for_selection_and_exclusion(crm):
    crm["deals"][0]["product"] = []
    crm["invoices"][0]["product"] = None
    result = report([topic(url="", note="CRM: Продукты = *")])["rows"][0]
    assert result["deal_ids"] == [10, 20]
    crm["invoices"] = []
    row = report([topic(note="-CRM: Продукты = *")])["rows"][0]
    assert not row["deal_ids"]


def test_wildcards_combine_multiple_pipelines_and_stages_and_exclude_one(crm):
    note = ("CRM: Воронка = Pipeline *; Стадия = *\n"
            "CRM: Воронка = *A; Стадия = *e*\n"
            "-CRM: Воронка = Pipeline A; Стадия = Si*")
    item = topic(url="", note=note)
    for coverage in (True, False):
        row = check.reconcile([item], 2027, PORTAL, "test", check_coverage=coverage)["rows"][0]
        assert not row["problems"]
        assert row["deal_ids"] == [10, 30]
        assert row["crm_amount"] == 6
    assert any(filters.get("@stageId") == ["C2:BUDGET", "C2:SIGNED"] for _, filters, _ in crm["calls"])
    assert any(filters == {"@categoryId": [2, 3]} for _, filters, _ in crm["calls"])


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


@pytest.mark.parametrize("has_invoices", [False, True])
@pytest.mark.parametrize("product,expected", [
    ("КОТ ПОДПИСКА", []), ("КОТ ПОДДЕРЖКА", []), ("КОТ", [10]),
])
def test_kot_pipeline_excludes_either_selected_deal_product(crm, monkeypatch, product, expected, has_invoices):
    note = ("CRM: Воронка = КОТ; Стадия = Согласование договора\n"
            "- CRM: Продукты =  КОТ ПОДПИСКА\n- CRM: Продукты =  КОТ ПОДДЕРЖКА ")
    def rest(portal, credential, method, payload):
        if method == "crm.category.list":
            return {"result": {"categories": [{"id": 2, "name": "КОТ"}]}}
        return {"result": [{"STATUS_ID": "C2:BUDGET", "NAME": "Согласование договора"}]}
    monkeypatch.setattr(check.crm, "callBitrixRestMethod", rest)
    original = check.crm.fetchBitrixCrmItemFields
    def fields(portal, credential, entity):
        metadata = original(portal, credential, entity)
        if entity == 2:
            metadata["ufKot"] = {"title": "КОТ ПРОДУКТЫ", "items": [{"ID": 78, "VALUE": product}]}
        return metadata
    monkeypatch.setattr(check.crm, "fetchBitrixCrmItemFields", fields)
    crm["deals"][0].update(product=None, ufKot=["78"])
    if not has_invoices:
        crm["invoices"] = []
    row = report([topic(note=note, url="")])["rows"][0]
    assert not row["problems"]
    assert row["deal_ids"] == expected
    assert row["crm_amount"] == ((1 if has_invoices else 3) if expected else 0)
    preview = check.preview_deals(note, "", 2027, PORTAL, "test")
    assert [deal["id"] for deal in preview["deals"]] == expected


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
    crm["deals"][0]["product"] = ["Other product", 5]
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


def test_exclude_product_of_deal_without_invoices_and_no_fallback(crm):
    crm["deals"][0].update(id=9437, product=["АСУРЭО-ТП", 5])
    note = "CRM: Воронка = Pipeline A; Стадия = Next year budget\n- CRM: Продукты = асурэо-тп"
    result = check.preview_deals(note, "", 2027, PORTAL, "test")
    assert result["deals"] == [] and result["crm_amount"] == 0
    assert not result["problems"]
    assert not any(call[0] == 31 for call in crm["calls"])


def test_deal_product_excludes_invoices_of_a_different_product_even_for_product_only(crm):
    crm["invoices"][1]["product"] = [9]
    note = "CRM: Продукты = Other product\n-CRM: Продукты = Test product"
    result = check.preview_deals(note, "", 2027, PORTAL, "test")
    assert result["deals"] == [] and result["crm_amount"] == 0
    assert not result["problems"]
    assert (2, {"@id": [20]}, ["id", "title", "product"]) in crm["calls"]


def test_only_matching_invoices_excluded_if_deal_product_does_not_match(crm):
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "product": [9], "net": "130000"})
    result = check.preview_deals("- CRM: Продукты = Other product", topic()["url"], 2027, PORTAL, "test")
    assert not result["problems"]
    assert result["crm_amount"] == 1
    assert [invoice["id"] for invoice in result["deals"][0]["invoices"]] == [1]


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


def test_model_coverage_finds_only_unassigned_amounts_even_across_hidden_topics(crm):
    crm["invoices"].extend([
        {**crm["invoices"][0], "id": 5, "title": "Not assigned", "net": "1500.13", "product": [9]},
        {**crm["invoices"][0], "id": 6, "parentId2": 40, "net": "0", "product": [9]},
        {**crm["invoices"][0], "id": 7, "parentId2": 50, "begindate": "2026-03-01"},
        {**crm["invoices"][0], "id": 8, "parentId2": 60, "net": "31234", "product": [9]},
        {**crm["invoices"][0], "id": 9, "parentId2": None, "net": "9999", "product": [9]},
    ])
    crm["deals"].extend([
        {**crm["deals"][0], "id": 40}, {**crm["deals"][0], "id": 50},
        {**crm["deals"][0], "id": 60, "title": "Entirely missing", "closed": "Y"},
        {**crm["deals"][0], "id": 70, "stageSemanticId": "F"},
        {**crm["deals"][0], "id": 80, "opportunity": "0.00"},
    ])
    visible = topic(kind="topic", revision=2, note="- CRM: Продукты = Other product")
    hidden = topic(id="hidden", kind="topic", url="", note="CRM: Продукты = Test product")
    report = check.check_model({"year": 2027, "items": [visible, hidden, {"kind": "decision"}],
                                "directions": [{"events": [visible]}]}, PORTAL, "test")
    assert report["checked_topics"] == 1 and not report["duplicate_pairs"]
    row, = report["rows"]
    assert row["revision"] == 2 and row["crm_amount"] == 1
    assert [i["id"] for i in row["deals"][0]["invoices"]] == [1]
    coverage = report["coverage"]
    assert not coverage["problems"]
    assert Decimal(coverage["total_rub"]) == Decimal("32734.13")
    assert [(d["id"], d["partial"]) for d in coverage["deals"]] == [(60, False), (10, True)]
    whole, partial = coverage["deals"]
    assert whole["title"] == "Entirely missing" and whole["amount_rub"] == "31234"
    assert partial["amount_rub"] == "1500.13" and len(partial["invoices"]) == 1
    assert partial["topic_amount"] == "0.00150013"
    assert partial["invoices"][0]["url"] == PORTAL + "/crm/type/31/details/5/"
    assert len([c for c in crm["calls"] if c[0] == 2]) == 1
    assert len([c for c in crm["calls"] if c[0] == 31 and ">=begindate" in c[1]]) == 1


def test_coverage_even_without_any_topics_skips_zero_totals_and_other_years(crm):
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "net": "-1000000"})
    result = check.reconcile([], 2027, PORTAL, "test", check_coverage=True)
    assert not result["rows"]
    assert [d["id"] for d in result["coverage"]["deals"]] == [20]
    assert result["coverage"]["total_rub"] == "2500000"


def test_coverage_excluded_deal_without_invoices_can_be_assigned_to_another_topic(crm):
    note = "CRM: Воронка = Pipeline B; Стадия = Next year budget\n- CRM: Продукты = Test product"
    crm["deals"][2]["product"] = [5]
    topics = [topic(id="excluded", note=note, url=""), topic(id="included", url=PORTAL + "/crm/deal/details/30/")]
    result = check.reconcile(topics, 2027, PORTAL, "test", check_coverage=True)
    assert [row["crm_amount"] for row in result["rows"]] == [0, 5]
    assert [d["id"] for d in result["coverage"]["deals"]] == [20, 10]
    assert not result["duplicate_pairs"]
    assert [call[1] for call in crm["calls"] if call[0] == 2] == [{}]


def test_coverage_never_claims_missing_assignments_if_selection_failed(crm):
    bad = topic(note="CRM: Воронка = Missing; Стадия = Unknown")
    coverage = check.reconcile([bad], 2027, PORTAL, "test", check_coverage=True)["coverage"]
    assert coverage["problems"] and coverage["total_rub"] is None and not coverage["deals"]


def test_unknown_unassigned_invoice_amount_is_not_shown_as_zero(crm):
    crm["invoices"][1]["net"] = None
    coverage = check.reconcile([topic()], 2027, PORTAL, "test", check_coverage=True)["coverage"]
    assert "№2" in coverage["problems"][0]
    assert coverage["deals"] == []


def test_coverage_never_counts_deal_amounts_or_queries_other_years(crm):
    crm["deals"][2]["closed"] = "N"
    crm["invoices"] = [invoice for invoice in crm["invoices"] if invoice["begindate"][:4] != "2027"]
    coverage = check.reconcile([], 2027, PORTAL, "test", check_coverage=True)["coverage"]
    assert coverage == {"deals": [], "total_rub": "0", "problems": []}
    assert all(">=begindate" in filters for entity, filters, _ in crm["calls"] if entity == 31)


@pytest.mark.parametrize("broken_batch", [False, True])
def test_crm_page_batch_keeps_filter_and_falls_back_if_incomplete(monkeypatch, broken_batch):
    from urllib.parse import parse_qs, urlsplit

    calls = []
    def page(start):
        return {"items": [{"id": i} for i in range(start, min(start + 50, 537))]}

    def rest(portal, credential, method, payload, timeout):
        calls.append(method)
        if method == "crm.item.list":
            start = payload["start"]
            return {"result": page(start), "total": 537, **({"next": start + 50} if start + 50 < 537 else {})}
        assert method == "batch"
        assert len(payload["cmd"]) == 10
        pages = {}
        for key, command in payload["cmd"].items():
            params = parse_qs(urlsplit(command).query)
            assert params["filter[>=begindate]"] == ["2027-01-01"]
            assert params["filter[@parentId2][1]"] == ["20"]
            assert params["select[0]"] == ["id"]
            pages[key] = page(int(params["start"][0]))
        if broken_batch:
            pages.pop("page_100")
        return {"result": {"result": pages}}

    monkeypatch.setattr(check.crm, "callBitrixRestMethod", rest)
    result = check.crm.fetchAllBitrixCrmItems(PORTAL, "test", entityTypeId=31, selectFields=["id"],
        filters={">=begindate": "2027-01-01", "@parentId2": [10, 20]}, batchPages=True)
    assert [item["id"] for item in result["items"]] == list(range(537))
    assert len(calls) == (12 if broken_batch else 2)


def test_missing_pages_after_batch_failure_never_look_like_a_complete_selection(monkeypatch):
    def rest(portal, credential, method, payload, timeout):
        if method == "batch":
            return {"result": {"result_error": {"page_50": "unavailable"}}}
        if not payload["start"]:
            return {"total": 80, "next": 50, "result": {"items": [{"id": i} for i in range(50)]}}
        return {"result": {"items": []}}

    monkeypatch.setattr(check.crm, "callBitrixRestMethod", rest)
    with pytest.raises(RuntimeError, match="Неполная выборка"):
        check.crm.fetchAllBitrixCrmItems(PORTAL, "test", entityTypeId=2, selectFields=["id"], batchPages=True)
