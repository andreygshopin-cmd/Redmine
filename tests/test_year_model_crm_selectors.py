from decimal import Decimal

import pytest

from src.redmine import bitrix_client, year_model_crm as check, year_model_store as store
from tests.test_year_model_crm import AS_OF, PORTAL, crm, topic


def report(topics):
    return check.reconcile(topics, 2027, PORTAL, AS_OF)


@pytest.mark.parametrize("url,note,expected", [
    ("", "", False), (" ", "Обычный комментарий", False),
    ("", "https://example.org/document", False),
    ("", "- https://example.org/document", False),
    ("", "https://example.org：oops", False),
    (PORTAL + "/crm/deal/details/10/", "", True),
    ("https://example.org/source", "", True),
    ("", PORTAL + "/crm/deal/details/10/", True),
    ("", "CRM: Продукты = Test product", True),
    ("", "CRM: Название компании = Магнит", True),
    ("", "- CRM: Название компании = Магнит", False),
    ("", "//CRM: Название компании = Магнит", False),
    ("", "/* CRM: Название компании = Магнит */", False),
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
    row = check.reconcile([item], 2027, PORTAL, AS_OF, check_coverage=True)["rows"][0]
    assert [invoice["id"] for invoice in row["invoices"]] == [1, 2]
    assert row["crm_amount"] == 3.5
    assert check.preview_deals(note, "", 2027, AS_OF, PORTAL)["crm_amount"] == 3.5
    assert check.direction_deals([item], 2027, AS_OF, PORTAL)[0]["t"]["deal_total"] == Decimal("3.5")


def test_wildcard_excludes_whole_deal_then_only_matching_invoices(crm):
    crm["deals"][0]["product"] = [5, "АСУРЭО-ТП 2027"]
    crm["invoices"].append({**crm["invoices"][1], "id": 5, "product": "АСУРЭО-ТП"})
    note = "CRM: Продукты = *\n- CRM: Продукты = АСУРЭО-ТП*"
    result = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert not result["problems"]
    assert [deal["id"] for deal in result["deals"]] == [20]
    assert [invoice["id"] for invoice in result["deals"][0]["invoices"]] == [2]
    assert result["crm_amount"] == 2.5


def test_wildcard_excludes_linked_deal_without_invoices(crm):
    crm["invoices"] = []
    crm["deals"][0]["product"] = ["АСУРЭО-ТП"]
    row = report([topic(note="- CRM: Продукты = АСУРЭО-ТП*")])["rows"][0]
    assert row["deal_ids"] == [] and row["crm_amount"] == 0
    assert crm["reads"] == [AS_OF]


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
        row = check.reconcile([item], 2027, PORTAL, AS_OF, check_coverage=coverage)["rows"][0]
        assert not row["problems"]
        assert row["deal_ids"] == [10, 30]
        assert row["crm_amount"] == 6
    assert crm["reads"] == [AS_OF, AS_OF]


def test_company_name_selects_entire_deals_across_pipelines_once(crm):
    crm["deals"][0]["company_name"] = " МАГНИТ "
    crm["deals"][1].update(company_name="Магнит Плюс", title="Магнит")
    crm["deals"][2]["company_name"] = "Магнит"
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "product": [9]})
    note = "CRM: Название компании = Магнит"
    row, = report([topic(note=note, url="")])["rows"]
    assert row["deal_ids"] == [10, 30]
    assert [i["id"] for i in row["invoices"]] == [1, 5]
    assert row["crm_amount"] == 7 and row["fallback_deal_amount"] == 5
    result = check.preview_deals(note + '\ncrm: Название компании = «магнит» /* ещё раз */',
                                 topic()["url"], 2027, AS_OF, PORTAL)
    assert result["copy_amount"] == "7"
    assert [d["id"] for d in result["deals"]] == [10, 30]


def test_company_patterns_and_exclusions_also_remove_invoices_selected_by_product(crm):
    crm["deals"][0]["company_name"] = "Магнит"
    crm["deals"][1]["company_name"] = 'ООО "Магнит Плюс"'
    note = "CRM: Название компании = *Магнит*"
    row, = report([topic(note=note, url="")])["rows"]
    assert row["deal_ids"] == [10, 20]
    note += "\nCRM: Продукты = Test product\n- CRM: Название компании = *Плюс*"
    row, = report([topic(note=note, url="")])["rows"]
    assert row["deal_ids"] == [10] and row["crm_amount"] == 1
    assert [i["id"] for i in row["invoices"]] == [1]
    row, = report([topic(note='CRM: Название компании = ООО "Магнит Плюс"', url="")])["rows"]
    assert row["deal_ids"] == [20]


@pytest.mark.parametrize("line", ["CRM: Название компании =", "- CRM: Название компании = «»",
                                  "CRM: Название компании: Магнит"])
def test_malformed_company_lines_report_line_number(line, crm):
    row, = report([topic(note="Комментарий\n" + line)])["rows"]
    assert "№2" in row["problems"][0]
    assert row["crm_amount"] is None


def test_multiple_canonical_product_and_pipeline_lines():
    source = check.topic_sources(topic(url="", note="\n".join([
        "CRM: Продукты = Test product", "CRM: Продукты = Other product",
        "CRM: Продукты = Test product",
        "CRM: Воронка = Pipeline A; Стадия = Next year budget",
        'crm: стадия = "Signed"; воронка = «Pipeline B»;',
        "CRM: Воронка = Pipeline A; Стадия = Next year budget",
    ])), PORTAL)
    assert source["products"] == {"Test product", "Other product"}
    assert source["pipelines"] == {("Pipeline A", "Next year budget", "="), ("Pipeline B", "Signed", "=")}
    assert source["problems"] == []


@pytest.mark.parametrize("note", ["CRM: Воронка = Pipeline A", "CRM: Стадия >= ",
    "CRM: Стадия => Signed", "CRM: Стадия >> Signed", "CRM: Стадия < = Signed",
    "CRM: Воронка > Pipeline A; Стадия = Signed", "CRM: Стадия >= Si*",
    "CRM: Воронка = ; Стадия = Signed", "CRM: Воронка = Pipeline A; Стадия =",
    "CRM: Воронка = Pipeline A; Стадия = Signed; Стадия = Other",
    "CRM: Воронка: Pipeline A; Стадия: Signed"])
def test_incomplete_pipeline_line_is_reported_instead_of_ignored(note, crm):
    row = report([topic(note=note, url="")])["rows"][0]
    assert row["problems"]
    assert row["crm_amount"] is None


@pytest.mark.parametrize("has_invoices", [False, True])
@pytest.mark.parametrize("product,expected", [
    ("КОТ ПОДПИСКА", []), ("КОТ ПОДДЕРЖКА", []), ("КОТ", [10]),
])
def test_kot_pipeline_excludes_either_selected_deal_product(crm, product, expected, has_invoices):
    note = ("CRM: Воронка = КОТ; Стадия = Согласование договора\n"
            "- CRM: Продукты =  КОТ ПОДПИСКА\n- CRM: Продукты =  КОТ ПОДДЕРЖКА ")
    for deal in crm["deals"][:2]:
        deal["category_name"] = "КОТ"
    crm["deals"][0].update(stage_name="Согласование договора", product=None, ufKot=[product])
    if not has_invoices:
        crm["invoices"] = []
    row = report([topic(note=note, url="")])["rows"][0]
    assert not row["problems"]
    assert row["deal_ids"] == expected
    assert row["crm_amount"] == ((1 if has_invoices else 3) if expected else 0)
    preview = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert [deal["id"] for deal in preview["deals"]] == expected


@pytest.fixture
def grouped(crm):
    crm["stage_catalog"] = {
        "2": {"C2:BUDGET": {"name": "В бюджете", "sort": 10, "semantics": "P"},
              "C2:SIGNED": {"name": "Подписан", "sort": 20, "semantics": "S"},
              "C2:LOST": {"name": "Нет потребности", "sort": 30, "semantics": "F"}},
        "3": {"C3:BUDGET": {"name": "В бюджете", "sort": 10, "semantics": "P"}},
    }
    crm["deals"].extend([{**crm["deals"][0], "id": 40, "stageId": "C2:LOST"},
                         {**crm["deals"][0], "id": 50}])
    for deal in crm["deals"]:
        deal.update(company_name="Магнит", product=[5])
    crm["invoices"].extend([{**crm["invoices"][0], "id": 5, "parentId2": 40},
                            {**crm["invoices"][2], "id": 6, "parentId2": 50}])
    return crm


@pytest.mark.parametrize("line,ids,amount", [
    ("Стадия >= В бюджете", [10, 30, 50], 6),
    ("Группа стадий = Сделка в работе; Сделки с счетами = Любые", [10, 30, 50], 6),
    ("Сделки с счетами = С счетами", [10, 50], 1),
    ("Сделки с счетами = Без счетов", [30], 5),
    ("Группа стадий = Сделка успешна", [20], 2.5),
    ("Группа стадий = Все, кроме проваленных", [10, 20, 30, 50], 8.5),
    ("Группа стадий = Все, кроме проваленных; Сделки с счетами = С счетами", [10, 20, 50], 3.5),
    ("Продукты = Test product; Группа стадий = Все, кроме проваленных", [10, 20], 3.5),
    ("Воронка = Pipeline A; Группа стадий = Сделка провалена", [40], 1),
    ("Стадия >= В бюджете; Группа стадий = Сделка успешна; Сделки с счетами = С счетами", [20], 2.5),
    ("Сделки со счетами=без счётов; Название компании=магнит", [30], 5),
    ("Название компании = Магнит; Группа стадий = Сделка успешна; Сделки с счетами = Без счетов", [], 0),
    ("Продукты = Test product", [10], 1),
    ("Продукты = Test product; Сделки с счетами = Без счетов", [30], 5),
    ("Продукты = Test*; Группа стадий = Сделка провалена", [40], 1),
])
def test_group_and_invoice_fields_apply_to_each_rule(grouped, line, ids, amount):
    note = "CRM: " + line
    row, = report([topic(url="", note=note)])["rows"]
    assert not row["problems"] and row["deal_ids"] == ids
    assert row["crm_amount"] == amount
    assert check.validate_note(note, "", 2027, AS_OF, PORTAL)["lines"] == [{"line": 1, "error": ""}]


def test_separate_filters_do_not_mix_conditions_or_filter_explicit_links(grouped):
    note = ("CRM: Группа стадий = Сделка успешна; Сделки с счетами = С счетами\n"
            "CRM: Группа стадий = Сделка в работе; Сделки с счетами = Без счетов\n"
            "CRM: Название компании = Магнит; Группа стадий = Сделка успешна\n"
            + PORTAL + "/crm/deal/details/40/\n-CRM: Продукты = Test product")
    row, = report([topic(url="", note=note)])["rows"]
    assert row["deal_ids"] == [20, 40] and row["crm_amount"] == 3.5
    result = check.preview_deals(note + "\n- CRM: Группа стадий = Сделка провалена", "", 2027, AS_OF, PORTAL)
    assert [deal["id"] for deal in result["deals"]] == [20] and result["copy_amount"] == "2.5"


@pytest.mark.parametrize("line", [
    "Группа стадий = *", "Группа стадий = Сделка закрыта", "Сделки с счетами = Да",
    "Сделки с счетами > Любые", "Группа стадий = Сделка успешна; Группа стадий = Сделка провалена",
    "Продукты = Test product; Сделки с счетами = ", "Сделки с счетами = Любые; Название компании = ",
])
def test_invalid_optional_filters_are_not_treated_as_broader_matches(grouped, line):
    note = "CRM: " + line
    assert check.validate_note(note, "", 2027, AS_OF, PORTAL)["lines"][0]["error"]
    row, = report([topic(url="", note=note)])["rows"]
    assert row["problems"] and row["crm_amount"] is None


def test_non_failed_group_excludes_both_working_and_successful_deals(grouped):
    note = (PORTAL + "/crm/deal/details/40/\nCRM: Группа стадий = Все, кроме проваленных\n"
            "- CRM: Воронка = Pipeline A; Группа стадий = Все, кроме проваленных")
    row, = report([topic(url="", note=note)])["rows"]
    assert not row["problems"] and row["deal_ids"] == [30, 40]


def test_incomplete_group_data_only_blocks_relevant_filters(grouped):
    del grouped["stage_catalog"]["3"]["C3:BUDGET"]["semantics"]
    note = "CRM: Сделки с счетами = Без счетов"
    result = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert "новый срез" in result["problems"][0] and result["crm_amount"] is None
    combined = check.preview_deals("CRM: Группа стадий = Все, кроме проваленных", "", 2027, AS_OF, PORTAL)
    assert "новый срез" in combined["problems"][0] and combined["crm_amount"] is None
    scoped = check.preview_deals(note + "; Воронка = Pipeline A", "", 2027, AS_OF, PORTAL)
    assert scoped["crm_amount"] == 0 and not scoped["problems"]


def test_pipeline_and_stage_are_an_exact_pair(crm):
    row = report([topic(note="CRM: Воронка = pipeline a; Стадия = next year budget", url="")])["rows"][0]
    assert row["deal_ids"] == [10]
    assert row["invoice_count"] == 1
    assert row["crm_amount"] == 1
    assert row["fallback_deals"] == []
    assert crm["reads"] == [AS_OF]


@pytest.fixture
def ordered_stages(crm):
    crm["deals"].append({**crm["deals"][2], "id": 40, "stageId": "C3:SIGNED"})
    crm["deals"].append({**crm["deals"][2], "id": 50, "categoryId": 4, "stageId": "C4:SIGNED"})
    crm["stage_catalog"] = {
        "2": {"C2:BUDGET": {"name": "В бюджете на след. год", "sort": 10},
              "C2:EMPTY": {"name": "Без сделок", "sort": 15},
              "C2:SIGNED": {"name": "Signed", "sort": 20}},
        "3": {"C3:BUDGET": {"name": "В бюджете на след. год", "sort": 200},
              "C3:SIGNED": {"name": "Signed", "sort": 100}},
        "4": {"C4:SIGNED": {"name": "Signed", "sort": 500}},
    }
    for stages in crm["stage_catalog"].values():
        for stage in stages.values():
            stage["semantics"] = "P"
    return crm


@pytest.mark.parametrize("op,expected", [
    ("=", [10, 30]), (">", [20]), (">=", [10, 20, 30]), ("<", [40]), ("<=", [10, 30, 40]),
])
def test_stage_comparison_is_local_to_each_pipeline_with_the_boundary(ordered_stages, op, expected):
    note = f"CRM: Стадия {op} В бюджете на след. год"
    row = report([topic(note=note, url="")])["rows"][0]
    assert not row["problems"] and row["deal_ids"] == expected
    preview = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert sorted(d["id"] for d in preview["deals"]) == expected
    assert check.validate_note(note, "", 2027, AS_OF, PORTAL)["lines"] == [{"line": 1, "error": ""}]


@pytest.mark.parametrize("note,expected", [
    ("CRM: Стадия>«Без сделок»; Воронка=Pipeline A", [20]),
    ("CRM: Воронка = Pipeline A; Стадия <= Без сделок", [10]),
    ("CRM: Воронка = Pipeline A; Стадия > Signed", []),
    ("CRM: Стадия = Без сделок", []),
    ("CRM: Продукты = Test product\n- CRM: Стадия >= Signed; Воронка = Pipeline A", [10]),
    ("CRM: Стадия = *\n- CRM: Стадия < В бюджете на след. год", [10, 20, 30, 50]),
])
def test_empty_stage_and_ordered_exclusions(ordered_stages, note, expected):
    row = report([topic(note=note, url="")])["rows"][0]
    assert not row["problems"] and row["deal_ids"] == expected


def test_unknown_order_and_ambiguous_stage_never_produce_a_partial_amount(ordered_stages):
    note = "CRM: Стадия >= В бюджете на след. год"
    catalog = ordered_stages["stage_catalog"]["3"]
    catalog["C3:SIGNED"]["sort"] = None
    row = report([topic(note=note, url="")])["rows"][0]
    assert row["crm_amount"] is None and not row["deal_ids"]
    assert "неполный порядок" in row["problems"][0]
    catalog["duplicate"] = dict(catalog["C3:BUDGET"])
    assert "неоднозначна" in check.validate_note(note, "", 2027, AS_OF, PORTAL)["lines"][0]["error"]


def test_stage_alone_works_with_groups_but_order_requires_new_capture(crm):
    row = report([topic(note="CRM: Стадия = Signed", url="")])["rows"][0]
    assert row["deal_ids"] == [20]
    note = "CRM: Продукты = Test product\n- CRM: Стадия < Signed"
    row = report([topic(note=note, url="")])["rows"][0]
    assert row["crm_amount"] is None and "неполный порядок" in row["problems"][0]
    assert "неполный порядок" in check.validate_note(note, "", 2027, AS_OF, PORTAL)["lines"][1]["error"]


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
    assert crm["reads"] == [AS_OF]


def test_missing_stage_in_old_snapshot_does_not_match_another_pipeline(crm):
    crm["deals"][0]["stage_name"] = None
    row = report([topic(note="CRM: Воронка = Pipeline A; Стадия = Next year budget", url="")])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"] and not row["deal_ids"]


def test_pipeline_selection_detects_duplicate_stage_names_in_snapshot(crm):
    crm["deals"][0]["stage_name"] = "Signed"
    row = report([topic(note="CRM: Воронка = Pipeline A; Стадия = Signed", url="")])["rows"][0]
    assert row["problems"] and row["crm_amount"] is None


def test_deal_without_any_invoices_uses_its_full_amount(crm):
    crm["invoices"] = []
    crm["deals"][0]["opportunity"] = "1 234 567,89"
    row = report([topic()])["rows"][0]
    assert row["invoice_amount"] == 0
    assert row["crm_amount"] == 1.23456789
    assert row["fallback_deals"][0]["amount_rub"] == "1234567.89"
    assert row["fallback_deals"][0]["url"] == PORTAL + "/crm/deal/details/10/"
    assert crm["reads"] == [AS_OF]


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
    assert crm["reads"] == [AS_OF]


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


def test_failed_invoice_snapshot_read_never_uses_fallback(crm, monkeypatch):
    def failed(as_of):
        raise store.SnapshotUnavailable("Нет среза счетов")
    monkeypatch.setattr(store, "read_crm_snapshots", failed)
    with pytest.raises(store.SnapshotUnavailable, match="Нет среза счетов"):
        report([topic()])


@pytest.mark.parametrize("value,currency", [(None, "RUB"), ("NaN", "RUB"), ("10", "USD"), ("10", None)])
def test_unusable_deal_amount_is_not_zero(value, currency, crm):
    crm["invoices"] = []
    crm["deals"][0].update(opportunity=value, currencyId=currency)
    row = report([topic()])["rows"][0]
    assert row["crm_amount"] is None
    assert row["problems"]


def test_many_deals_fallback_reads_one_snapshot_and_counts_once(crm):
    crm["deals"] = [{"id": i, "categoryId": 2, "stageId": "C2:BUDGET", "opportunity": "1000000", "currencyId": "RUB"} for i in range(1, 55)]
    crm["invoices"] = [{"id": 1, "parentId2": 54, "begindate": "2026-01-01", "net": "100", "currencyId": "RUB"}]
    row = report([topic(note="CRM: Воронка = Pipeline A; Стадия = Next year budget")])["rows"][0]
    assert row["crm_amount"] == 53
    assert len(row["fallback_deals"]) == 53
    assert sum(Decimal(d["amount_rub"]) for d in row["fallback_deals"]) == Decimal("53000000")
    assert crm["reads"] == [AS_OF]


def test_product_selection_does_not_start_using_deal_products_for_fallback(crm):
    crm["invoices"] = []
    row = report([topic(note="CRM: Продукты = Test product", url="")])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["fallback_deals"] == []
    assert crm["reads"] == [AS_OF]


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
    assert not crm["reads"]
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
    result = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert result["deals"] == [] and result["crm_amount"] == 0
    assert not result["problems"]
    assert crm["reads"] == [AS_OF]


def test_deal_product_excludes_invoices_of_a_different_product_even_for_product_only(crm):
    crm["invoices"][1]["product"] = [9]
    note = "CRM: Продукты = Other product\n-CRM: Продукты = Test product"
    result = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert result["deals"] == [] and result["crm_amount"] == 0
    assert not result["problems"]
    assert crm["reads"] == [AS_OF]


def test_only_matching_invoices_excluded_if_deal_product_does_not_match(crm):
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "product": [9], "net": "130000"})
    result = check.preview_deals("- CRM: Продукты = Other product", topic()["url"], 2027, AS_OF, PORTAL)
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
    assert crm["reads"] == [AS_OF]


def test_explicit_exclusion_does_not_fetch_missing_deal_or_fallback(crm):
    excluded = PORTAL + "/crm/deal/details/999/"
    row = report([topic(url=excluded, note="-" + excluded)])["rows"][0]
    assert row["crm_amount"] == 0
    assert row["deal_ids"] == []
    assert row["problems"] == []
    assert crm["reads"] == [AS_OF]


def test_exclusion_only_topic_does_not_request_crm(crm):
    note = "\n".join(["-CRM: Продукты = Test product",
                      "-CRM: Воронка = Pipeline A; Стадия = Signed",
                      "-" + PORTAL + "/crm/deal/details/10/"])
    result = report([topic(url="", note=note)])
    assert result["skipped_topics"] == 1
    assert result["rows"] == []
    assert not crm["reads"]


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
    "- https://crm.example.org/crm/deal/details/invalid/",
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
    crm["reads"].clear()
    result = check.preview_deals(note, topic()["url"], 2027, AS_OF, PORTAL)
    assert [deal["id"] for deal in result["deals"]] == expected["deal_ids"] == [20, 30]
    assert [deal["title"] for deal in result["deals"]] == ["Second contract", "Third contract"]
    assert result["deals"][0]["url"] == PORTAL + "/crm/deal/details/20/"
    assert not result["problems"]
    assert crm["reads"] == [AS_OF]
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
    result = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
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
    assert crm["reads"] == [AS_OF]
    expected = report([topic(note=note, url="")])["rows"][0]
    assert result["crm_amount"] == expected["crm_amount"]
    assert "url" not in expected["invoices"][0]


def test_preview_invalid_invoice_amount_is_not_zero(crm):
    crm["invoices"][0].update(net=None, currencyId="USD")
    result = check.preview_deals("CRM: Продукты = Test product", "", 2027, AS_OF, PORTAL)
    assert [deal["id"] for deal in result["deals"]] == [10, 20]
    assert result["problems"]
    assert result["crm_amount"] is None
    assert [deal["amount"] for deal in result["deals"]] == [None, 2.5]
    assert result["deals"][0]["invoices"][0]["amount_without_vat_rub"] is None


def test_preview_link_only_calculates_selected_year_invoices(crm):
    result = check.preview_deals("", topic()["url"], 2027, AS_OF, PORTAL)
    assert [deal["id"] for deal in result["deals"]] == [10]
    assert not result["problems"]
    assert result["deals"][0]["amount"] == result["crm_amount"] == 1
    assert [item["id"] for item in result["deals"][0]["invoices"]] == [1]
    assert crm["reads"] == [AS_OF]


def test_preview_comments_only_is_empty(crm):
    result = check.preview_deals("//CRM: Продукты = Test product", "", 2027, AS_OF, PORTAL)
    assert result == {"year": 2027, "as_of": AS_OF, "snapshot_dates": None, "deals": [], "problems": [],
                      "crm_amount": 0, "unlinked_invoice_count": 0, "unlinked_invoice_amount": 0,
                      "unlinked_invoices": []}
    assert not crm["reads"]


def test_preview_failed_product_exclusion_reports_incomplete(crm):
    crm["missing_deal_products"] = True
    result = check.preview_deals("-CRM: Продукты = Test product", topic()["url"], 2027, AS_OF, PORTAL)
    assert result["problems"]
    assert result["crm_amount"] is None


def test_preview_includes_unlinked_invoices_in_crm_total(crm):
    crm["invoices"][0]["parentId2"] = None
    result = check.preview_deals("CRM: Продукты = Test product", "", 2027, AS_OF, PORTAL)
    assert [deal["amount"] for deal in result["deals"]] == [2.5]
    assert result["unlinked_invoice_count"] == 1
    assert [item["id"] for item in result["unlinked_invoices"]] == [1]
    assert [item["id"] for item in result["deals"][0]["invoices"]] == [2]
    assert result["unlinked_invoice_amount"] == 1
    assert result["crm_amount"] == 3.5


def test_preview_deal_with_only_other_year_invoices_has_zero_contribution(crm):
    crm["invoices"] = [{"id": 1, "parentId2": 10, "begindate": "2026-01-01", "net": "100", "currencyId": "RUB"}]
    result = check.preview_deals("", topic()["url"], 2027, AS_OF, PORTAL)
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
    report = check.check_model({"year": 2027, "as_of": AS_OF, "items": [visible, hidden, {"kind": "decision"}],
                                "directions": [{"events": [visible]}]}, PORTAL)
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
    assert crm["reads"] == [AS_OF]


def test_coverage_even_without_any_topics_skips_zero_totals_and_other_years(crm):
    crm["invoices"].append({**crm["invoices"][0], "id": 5, "net": "-1000000"})
    result = check.reconcile([], 2027, PORTAL, AS_OF, check_coverage=True)
    assert not result["rows"]
    assert [d["id"] for d in result["coverage"]["deals"]] == [20]
    assert result["coverage"]["total_rub"] == "2500000"


def test_coverage_excluded_deal_without_invoices_can_be_assigned_to_another_topic(crm):
    note = "CRM: Воронка = Pipeline B; Стадия = Next year budget\n- CRM: Продукты = Test product"
    crm["deals"][2]["product"] = [5]
    topics = [topic(id="excluded", note=note, url=""), topic(id="included", url=PORTAL + "/crm/deal/details/30/")]
    result = check.reconcile(topics, 2027, PORTAL, AS_OF, check_coverage=True)
    assert [row["crm_amount"] for row in result["rows"]] == [0, 5]
    assert [d["id"] for d in result["coverage"]["deals"]] == [10, 20]
    assert not result["duplicate_pairs"]
    assert crm["reads"] == [AS_OF]


def test_coverage_never_claims_missing_assignments_if_selection_failed(crm):
    bad = topic(note="CRM: Воронка = Missing; Стадия = Unknown")
    coverage = check.reconcile([bad], 2027, PORTAL, AS_OF, check_coverage=True)["coverage"]
    assert coverage["problems"] and coverage["total_rub"] is None and not coverage["deals"]


def test_unknown_unassigned_invoice_amount_is_not_shown_as_zero(crm):
    crm["invoices"][1]["net"] = None
    coverage = check.reconcile([topic()], 2027, PORTAL, AS_OF, check_coverage=True)["coverage"]
    assert "№2" in coverage["problems"][0]
    assert coverage["deals"] == []


def test_coverage_never_counts_deal_amounts_or_other_years(crm):
    crm["deals"][2]["closed"] = "N"
    crm["invoices"] = [invoice for invoice in crm["invoices"] if invoice["begindate"][:4] != "2027"]
    coverage = check.reconcile([], 2027, PORTAL, AS_OF, check_coverage=True)["coverage"]
    assert coverage == {"deals": [], "total_rub": "0", "problems": []}
    assert crm["reads"] == [AS_OF]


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

    monkeypatch.setattr(bitrix_client, "callBitrixRestMethod", rest)
    result = bitrix_client.fetchAllBitrixCrmItems(PORTAL, "test", entityTypeId=31, selectFields=["id"],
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

    monkeypatch.setattr(bitrix_client, "callBitrixRestMethod", rest)
    with pytest.raises(RuntimeError, match="Неполная выборка"):
        bitrix_client.fetchAllBitrixCrmItems(PORTAL, "test", entityTypeId=2, selectFields=["id"], batchPages=True)
