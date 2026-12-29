from decimal import Decimal
from io import BytesIO

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from src.redmine import bitrix_client, db, year_model_crm as check, year_model_store as store
from tests.test_year_model import environment, snapshot


PORTAL = "https://crm.example.org"
AS_OF = "2026-12-19"


def topic(**changes):
    return {"id": "t", "name": "Contract", "direction_id": "d", "amount": "3",
            "note": "", "url": PORTAL + "/crm/deal/details/10/", **changes}


@pytest.fixture
def crm(monkeypatch):
    state = {"invoices": [
        {"id": 1, "parentId2": 10, "begindate": "2027-01-01", "currencyId": "RUB", "net": "1000000", "product": [5]},
        {"id": 2, "parentId2": 20, "begindate": "2027-12-31", "currencyId": "RUB", "net": "2500000", "product": [5]},
        {"id": 3, "parentId2": 10, "begindate": "2026-12-31", "currencyId": "RUB", "net": "9999999"},
        {"id": 4, "parentId2": 10, "begindate": "2028-01-01", "currencyId": "RUB", "net": "9999999"},
    ], "deals": [
        {"id": 10, "title": "First contract", "product": [5], "categoryId": 2, "stageId": "C2:BUDGET", "opportunity": "3000000", "currencyId": "RUB"},
        {"id": 20, "title": "Second contract", "product": [5], "categoryId": 2, "stageId": "C2:SIGNED", "opportunity": "4000000", "currencyId": "RUB"},
        {"id": 30, "title": "Third contract", "product": [9], "categoryId": 3, "stageId": "C3:BUDGET", "opportunity": "5000000", "currencyId": "RUB"},
    ], "reads": []}
    state["invoice_fields"] = {
        "net": {"title": "Цена без НДС"},
        "product": {"title": "Продукты", "items": [{"ID": 5, "VALUE": "Test product"}, {"ID": 9, "VALUE": "Other product"}]},
        "kot": {"title": "КОТ ПРОДУКТЫ"}, "energy": {"title": "Продукты (энергетика)"}}

    def snapshots(as_of):
        state["reads"].append(as_of)
        deals = {}
        for item in state["deals"]:
            category = item.get("categoryId")
            stage = item.get("stageId", "").split(":")[-1]
            deals[item["id"]] = {
                "title": item.get("title"), "category_id": category, "stage_id": item.get("stageId"),
                "category_name": item.get("category_name", {2: "Pipeline A", 3: "Pipeline B"}.get(category)),
                "stage_name": item.get("stage_name", {"BUDGET": "Next year budget", "SIGNED": "Signed"}.get(stage)),
                "opportunity": item.get("opportunity"), "currency_id": item.get("currencyId"),
                "company_id": item.get("companyId"), "company_name": item.get("company_name"),
                "product_labels": db.bitrixProductLabels(item, {"product": {5: "Test product"}, "ufKot": {}})
                    if not state.get("missing_deal_products") else None,
            }
        metadata = bitrix_client.resolveBitrixInvoiceExtraFieldsFromMetadata(state["invoice_fields"])
        normalized = db._normalizeBitrixCrmSnapshotItems("invoice", state["invoices"], metadata)
        invoices = {}
        for raw, item in zip(state["invoices"], normalized):
            item["amount_without_vat"] = raw.get("net")
            invoices[item["item_id"]] = store._snapshot_item(item)
        catalog = {}
        for deal in deals.values():
            cat = str(deal["category_id"] or 0)
            catalog.setdefault(cat, {})[deal["stage_id"]] = {"semantics": "P", "name": deal["stage_name"]}
        return store.CrmSnapshots(as_of, as_of, deals, invoices, state.get("stage_catalog", catalog))

    monkeypatch.setattr(store, "read_crm_snapshots", snapshots)
    return state


def test_deal_lists_use_title_then_id_instead_of_amount_or_input_order(crm):
    for deal, name in zip(crm["deals"], ["Ярмарка", "Ёлка", "Апрель"]):
        deal["title"] = name
    crm["deals"].append({**crm["deals"][2], "id": 40, "title": "апрель"})
    note = "\n".join(f"{PORTAL}/crm/deal/details/{key}/" for key in [40, 10, 30, 20])
    topics = [topic(id="a", url="", note=note), topic(id="b", url="", note=note)]
    result = check.reconcile(topics, 2027, PORTAL, AS_OF, include_deal_details=True)
    assert [row["id"] for row in result["rows"][0]["deals"]] == [30, 40, 20, 10]
    assert [row["id"] for row in result["duplicate_pairs"][0]["deals"]] == [30, 40, 20, 10]
    assert [row["id"] for row in result["rows"][0]["fallback_deals"]] == [30, 40]


def test_note_validation_checks_each_active_rule_in_one_snapshot_read(crm):
    crm["deals"][0]["company_name"] = "Магнит"
    note = "\r\n".join([
        "Текст", "//" + topic()["url"], "/* начало", "CRM: Продукты = нет", "*/",
        "CRM: Продукты = test* /* комментарий */", "-CRM: Продукты = Нет такого",
        topic()["url"], "-" + PORTAL + "/crm/deal/details/888/",
        "CRM: Воронка = Pipeline A; Стадия = signed", "CRM: Воронка = Pipeline A; Стадия = ошибка",
        "CRM: Название компании = маг*", "- CRM: Название компании = Пусто",
    ])
    result = check.validate_note(note, "", 2027, AS_OF, PORTAL)
    assert not result["warning"]
    errors = {row["line"]: row["error"] for row in result["lines"]}
    assert list(errors) == list(range(6, 14))
    assert [n for n, error in errors.items() if not error] == [6, 8, 10, 12]
    assert "Нет такого" in errors[7] and "888" in errors[9]
    assert "стадии" in errors[11] and "Пусто" in errors[13]
    assert crm["reads"] == [AS_OF]


def test_note_validation_detects_invalid_syntax_without_reading_crm(crm):
    note = "\n".join(["CRM: Продукты =", "CRM: Неизвестно = тест", "- CRM: Воронка = Без стадии",
                      "CRM Продукты = Test product", "CRM: Продукты = Test product; мусор", "Deal: КОТ.Тема",
                      PORTAL + "/crm/deal/details/ID/", "https://foreign.example.org/crm/deal/details/10/"])
    result = check.validate_note(note, "", 2027, AS_OF, PORTAL)
    assert len(result["lines"]) == 8
    assert all(row["error"] for row in result["lines"])
    assert not crm["reads"]


def test_note_validation_does_not_change_reconciliation_of_unrelated_links(crm):
    note = topic()["url"] + "\n" + PORTAL + "/crm/deal/kanban/category/0/"
    report = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert not report["problems"] and report["copy_amount"] == "1"
    result = check.validate_note(note, "", 2027, AS_OF, PORTAL)
    assert [row["line"] for row in result["lines"] if row["error"]] == [2]


def test_note_validation_marks_all_cycles_on_edited_lines_only(crm):
    items = [{"kind": "direction", "name": "КОТ", "id": "d"}]
    for name, note in [("A", ""), ("B", "- Deal: КОТ.C"), ("C", "- Deal: КОТ.A"), ("D", ""), ("E", "- Deal: ошибка")]:
        items.append(topic(kind="topic", id=name, name=name, note=note, url=""))
    note = "- Deal: КОТ.B\n- Deal: КОТ.D\n- Deal: КОТ.C\n- Deal: КОТ.A\n- Deal: КОТ.Нет"
    result = check.validate_note(note, "", 2027, AS_OF, PORTAL, items=items, topic_id="A")
    errors = {row["line"]: row["error"] for row in result["lines"]}
    assert [n for n, problem in errors.items() if "Петля" in problem] == [1, 3, 4]
    assert not errors[2] and "Не найдено дело" in errors[5]
    assert not crm["reads"]


def test_sources_and_product_union_deduplicate_invoices(crm):
    row = check.reconcile([topic(note='CRM: Продукты="test PRODUCT"\n' + PORTAL + '/crm/deal/details/20/\n' + PORTAL + '/crm/deal/details/10/')], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] == 3.5
    assert row["invoice_count"] == 2
    assert row["deal_count"] == 2
    assert row["deviation_percent"] == pytest.approx(100 / 6)
    assert row["problems"] == []
    assert crm["reads"] == [AS_OF]


def test_product_selects_invoices_even_when_deal_product_differs(crm):
    crm["invoices"].extend([
        {"id": 5, "parentId2": 30, "begindate": "2027-03-31", "currencyId": "RUB", "net": "750000.25", "product": [5]},
        {"id": 6, "parentId2": 10, "begindate": "2027-06-30", "currencyId": "RUB", "net": None, "product": [9]},
    ])
    row = check.reconcile([topic(note="Продукты: Test product", url="")], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] == 4.25000025
    assert row["deal_ids"] == [10, 20, 30]
    assert [item["id"] for item in row["invoices"]] == [1, 2, 5]
    assert row["problems"] == []
    assert crm["reads"] == [AS_OF]


def test_product_and_deal_link_union_does_not_expand_other_product_deals(crm):
    crm["invoices"].extend([
        {"id": 5, "parentId2": 10, "begindate": "2027-03-31", "currencyId": "RUB", "net": "100000", "product": [9]},
        {"id": 6, "parentId2": 20, "begindate": "2027-06-30", "currencyId": "RUB", "net": "900000", "product": [9]},
    ])
    row = check.reconcile([topic(note="Продукты: Test product")], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] == 3.6  # Explicit link adds the other product of deal 10 only.
    assert [item["id"] for item in row["invoices"]] == [1, 2, 5]


def test_distinct_invoice_products_of_same_deal_still_show_shared_deal(crm):
    crm["invoices"][1].update(parentId2=10, product=[9])
    report = check.reconcile([topic(id="a", note="Продукты: Test product", url=""),
                              topic(id="b", note="Продукты: Other product", url="")], 2027, PORTAL, AS_OF)
    assert [row["invoice_amount"] for row in report["rows"]] == [1, 2.5]
    assert [deal["id"] for deal in report["duplicate_pairs"][0]["deals"]] == [10]


def test_invoice_products_are_not_joined_to_match_a_filter(crm):
    crm["invoices"][0]["product"] = [5, 9]
    rows = check.reconcile([topic(id="simple", note="Продукты: Test product", url=""),
                            topic(id="combined", note="Продукты: Test product, Other product", url="")], 2027, PORTAL, AS_OF)["rows"]
    assert [row["invoice_amount"] for row in rows] == [3.5, 0]


def test_invoice_product_filter_checks_all_fields_regardless_of_length(crm):
    crm["invoices"][0].update(kot="Test product", product=[9], energy="Longest energy product")
    crm["invoices"][1].update(kot="Same length!", product=[5])
    rows = check.reconcile([topic(id="energy", note="Продукты: Longest energy product", url=""),
                            topic(id="kot", note="Продукты: Same length!", url=""),
                            topic(id="simple", note="Продукты: Test product", url="")], 2027, PORTAL, AS_OF)["rows"]
    assert [row["invoice_amount"] for row in rows] == [1, 2.5, 3.5]


def test_invoice_without_deal_is_included_in_product_total(crm):
    crm["invoices"][0]["parentId2"] = None
    row = check.reconcile([topic(note="Продукты: Test product", url="")], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] == 3.5
    assert row["invoice_count"] == 2
    assert row["deal_ids"] == [20]
    assert row["invoices"][0]["deal_id"] is None


@pytest.mark.parametrize("kot, products, energy, deal, expected", [
    (None, None, None, None, "Продукт не определён"),
    (" ", "0", "643", "0, 391", "Продукт не определён"),
    ("0", "643", None, "Обучения", "Обучения"),
    ("Не заполнено", "не выбрано", "—", "Сервис", "Сервис"),
    ("0", None, "", "0, КОТ РАБОТЫ", "КОТ РАБОТЫ"),
    ("КОТ", "1513", None, "Длинное название", "КОТ"),
    ("A", "B", "C", None, "A"),
    ("A", "Long", "Longer", None, "Longer"),
    ("Первый", "Другой", "", None, "Первый"),
    ("", "643, Postgres, 701, 1С", None, "Сделка", "Postgres, 1С"),
    ("", None, None, "СУПА, 0, Postgres", "СУПА, Postgres"),
])
def test_invoice_product_priority(kot, products, energy, deal, expected):
    item = dict(kot_products=kot, products=products, energy_products=energy, deal_products=deal)
    assert db.bitrixInvoiceReportProduct(item) == expected


def test_missing_invoice_product_metadata_is_not_a_zero_total(crm):
    crm["invoice_fields"] = {"net": {"title": "Цена без НДС"}}
    row = check.reconcile([topic(note="Продукты: Test product", url="")], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] is None
    assert row["problems"]


@pytest.mark.parametrize("field_key,title", [("kot", "КОТ ПРОДУКТЫ"), ("product", "Продукты"),
                                             ("energy", "Продукты (энергетика)"), ("net", "Цена без НДС")])
@pytest.mark.parametrize("duplicate_label", ["title", "settings"])
def test_duplicate_invoice_fields_use_same_field_and_value_map_as_summary(crm, monkeypatch, field_key, title, duplicate_label):
    fields = crm["invoice_fields"]
    duplicate_key = "duplicate_" + field_key
    group = "Selected invoice product" if field_key != "net" else "Test product"
    if field_key != "net":
        fields[field_key] = {"title": title, "items": [{"ID": 42, "VALUE": group}]}
    fields[duplicate_key] = ({"title": title} if duplicate_label == "title" else {"settings": {"filterLabel": title}})
    fields[duplicate_key]["items"] = [{"ID": 42, "VALUE": "Incorrect duplicate product"}]
    for item in crm["invoices"]:
        if field_key != "net":
            item[field_key] = [42]
            item[duplicate_key] = [42]
        else:
            item[duplicate_key] = "99999999"
    monkeypatch.setattr(bitrix_client, "fetchBitrixCrmItemFields", lambda *args: fields)
    summary_select, summary_info = bitrix_client.buildBitrixInvoiceSelectFields(PORTAL, "test")
    normalized = db._normalizeBitrixCrmSnapshotItems("invoice", crm["invoices"], summary_info)
    summary_items = [item for item in normalized if str(item["begin_date"]).startswith("2027")
                     and db.bitrixInvoiceReportProduct(item) == group]
    assert len(summary_items) == 2
    row = check.reconcile([topic(note="Продукты: " + group, url="")], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["problems"] == []
    assert row["invoice_amount"] == sum(item["amount_without_vat"] for item in summary_items) / 1000000 == 3.5
    assert row["invoice_count"] == len(summary_items)
    assert field_key in summary_select and duplicate_key not in summary_select


def test_shared_deals_form_unique_topic_pairs_across_sources_and_directions(crm):
    topics = [topic(id="a", note="CRM: Продукты=Test product", amount="3.5"),
              topic(id="b", direction_id="other-direction", note=PORTAL + "/crm/deal/details/10/", url=PORTAL + "/crm/deal/details/20/", amount="3.5"),
              topic(id="c", direction_id="company", amount="1")]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF)
    pairs = {tuple(item["id"] for item in pair["topics"]): [deal["id"] for deal in pair["deals"]] for pair in report["duplicate_pairs"]}
    assert pairs == {("a", "b"): [10, 20], ("a", "c"): [10], ("b", "c"): [10]}
    assert report["duplicate_pairs"][0]["topics"][1]["direction_id"] == "other-direction"
    assert report["duplicate_pairs"][0]["deals"][0]["url"] == PORTAL + "/crm/deal/details/10/"
    # Even perfect invoice matches must still report the overlap.
    assert all(row["deviation_percent"] == 0 for row in report["rows"])


def test_invoice_breakdown_matches_total_and_preserves_exact_amounts(crm):
    crm["invoices"][0]["net"] = "1000000.17"
    row = check.reconcile([topic(note="Продукты: Test product")], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["deal_ids"] == [10, 20]
    assert row["invoices"] == [
        {"id": 1, "deal_id": 10, "date": "2027-01-01", "amount_without_vat_rub": "1000000.17"},
        {"id": 2, "deal_id": 20, "date": "2027-12-31", "amount_without_vat_rub": "2500000"},
    ]
    assert len(row["invoices"]) == row["invoice_count"]
    assert sum(Decimal(item["amount_without_vat_rub"]) for item in row["invoices"]) == Decimal(str(row["invoice_amount"])) * 1000000


def test_invalid_invoice_amount_remains_identifiable_in_breakdown(crm):
    crm["invoices"][0]["net"] = None
    row = check.reconcile([topic()], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoices"] == [{"id": 1, "deal_id": 10, "date": "2027-01-01", "amount_without_vat_rub": None}]
    assert row["invoice_amount"] is None
    assert row["problems"]


def test_repeated_link_within_one_topic_is_not_a_topic_pair(crm):
    topics = [topic(id="a", note=(PORTAL + "/crm/deal/details/10/\n") * 3),
              topic(id="b", url=PORTAL + "/crm/deal/details/20/")]
    assert check.reconcile(topics, 2027, PORTAL, AS_OF)["duplicate_pairs"] == []
    assert check.reconcile([topic(url="")], 2027, PORTAL, AS_OF)["duplicate_pairs"] == []


@pytest.mark.parametrize("invoice_state", ["none", "missing_net"])
def test_topic_pairs_remain_visible_without_complete_invoice_data(crm, invoice_state):
    if invoice_state == "none":
        crm["invoices"] = []
    else:
        crm["invoices"][0]["net"] = None
    report = check.reconcile([topic(id="a"), topic(id="b")], 2027, PORTAL, AS_OF)
    assert len(report["duplicate_pairs"]) == 1
    assert report["duplicate_pairs"][0]["deals"][0]["id"] == 10
    if invoice_state != "none":
        assert all(row["problems"] and row["invoice_amount"] is None for row in report["rows"])


def test_same_unavailable_deal_links_still_identify_duplicate_assignment(crm):
    report = check.reconcile([topic(id="a", url=PORTAL + "/crm/deal/details/999/"),
                              topic(id="b", url=PORTAL + "/crm/deal/details/999/")], 2027, PORTAL, AS_OF)
    assert len(report["duplicate_pairs"]) == 1
    assert report["duplicate_pairs"][0]["deals"][0]["id"] == 999
    assert all(row["problems"] for row in report["rows"])


@pytest.mark.parametrize("note", ['CRM: Продукты=Test product', 'CRM: Продукты=«Test product»', 'crm: продукты=Test product; пояснение',
                                  'Продукты: Test product', 'Продукты=Test product', 'CRM: Продукты: Test product',
                                  '  продукты : «Test product»', 'Комментарий\nПродукты: "Test product"\nЕще комментарий'])
def test_product_directive(note, crm):
    assert check.reconcile([topic(note=note, url="")], 2027, PORTAL, AS_OF)["rows"][0]["invoice_amount"] == 3.5


def test_short_product_note_overlaps_with_deal_link_list(crm):
    topics = [topic(id="product-topic", note="Продукты: Test product", url=""),
              topic(id="links-topic", note="\n".join([PORTAL + "/crm/deal/details/10/", PORTAL + "/crm/deal/details/20/", PORTAL + "/crm/deal/details/20/"]), url="")]
    report = check.reconcile(topics, 2027, PORTAL, AS_OF)
    assert report["checked_topics"] == 2
    assert report["skipped_topics"] == 0
    assert len(report["duplicate_pairs"]) == 1
    assert [deal["id"] for deal in report["duplicate_pairs"][0]["deals"]] == [10, 20]
    assert all(row["invoice_amount"] == 3.5 and row["problems"] == [] for row in report["rows"])


@pytest.mark.parametrize("note", ["Непродукты: Test product", "Продукты:\nКомментарий", "CRM: Продукты=\r\nКомментарий"])
def test_product_directive_requires_label_boundary_and_same_line_value(note):
    assert check.topic_sources(topic(note=note, url=""), PORTAL)["products"] == set()


@pytest.mark.parametrize("source", ["note", "url"])
def test_links_alone(source, crm):
    item = topic(url="", **({} if source == "url" else {"note": ""}))
    item[source] = f"{PORTAL}/crm/deal/details/10/"
    result = check.reconcile([item, topic(id="unlinked", url="")], 2027, PORTAL, AS_OF)
    assert result["checked_topics"] == result["skipped_topics"] == 1
    assert result["rows"][0]["invoice_amount"] == 1


@pytest.mark.parametrize("amount,net,percent,zero", [("0", "0", 0, False), ("0", "1", None, True), ("100", "101000000", 1, False), ("100", "101010000", 1.01, False), ("100", "99000000", 1, False)])
def test_percent_and_zero_base(amount, net, percent, zero, crm):
    crm["invoices"] = [{"id": 1, "parentId2": 10, "begindate": "2027-01-01", "currencyId": "RUB", "net": net}]
    row = check.reconcile([topic(amount=amount)], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["deviation_percent"] == percent
    assert row["zero_base"] is zero


@pytest.mark.parametrize("value,currency", [(None, "RUB"), ("", "RUB"), ("NaN", "RUB"), ("100", "USD"), ("10|USD", "RUB"), ("100", None)])
def test_missing_net_or_wrong_currency_are_not_zero(value, currency, crm):
    crm["invoices"][0].update(net=value, currencyId=currency)
    row = check.reconcile([topic()], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] is None
    assert row["deviation_percent"] is None
    assert row["problems"]


def test_missing_deal_and_foreign_host_are_incomplete_but_empty_product_group_is_zero(crm):
    items = [topic(id="missing", url=PORTAL + "/crm/deal/details/999/"),
             topic(id="unknown", note="CRM: Продукты=Unknown", url=""),
             topic(id="foreign", url="https://other.example.org/crm/deal/details/10/")]
    rows = check.reconcile(items, 2027, PORTAL, AS_OF)["rows"]
    assert all(row["problems"] and row["invoice_amount"] is None for row in (rows[0], rows[2]))
    assert rows[1]["invoice_amount"] == 0
    assert rows[1]["problems"] == []


def test_no_invoices_uses_deal_amount_and_no_links_needs_no_crm(crm):
    crm["invoices"] = []
    row = check.reconcile([topic()], 2027, PORTAL, AS_OF)["rows"][0]
    assert row["invoice_amount"] == 0
    assert row["crm_amount"] == 3
    assert row["deviation_percent"] == 0
    crm["reads"].clear()
    assert check.reconcile([topic(url="")], 2027, PORTAL, AS_OF)["rows"] == []
    assert crm["reads"] == []


def test_money_parser_and_currency():
    assert check.net_amount("1\u202f234,50|RUB", "RUB") == Decimal("1234.50")
    with pytest.raises(ValueError, match="валюта"):
        check.net_amount("1.00|USD", "RUB")


def test_comma_separated_links():
    source = check.topic_sources(topic(note=f'{PORTAL}/crm/deal/details/10/,{PORTAL}/crm/deal/details/20/'), PORTAL)
    assert source["deal_ids"] == {10, 20}


@pytest.mark.parametrize("rubles,millions", [("125000.13", "0.12500013"), ("0.01", "0.00000001"), ("10000000", "10")])
def test_create_topic_from_unassigned_deal_preserves_kopecks_and_link(environment, crm, rubles, millions):
    from openpyxl import load_workbook

    client, _, _ = environment
    crm["invoices"][0]["net"] = rubles
    plan = snapshot(client)
    deal = next(d for d in check.check_model(plan, PORTAL)["coverage"]["deals"] if d["id"] == 10)
    assert deal["topic_amount"] == millions
    data = {"name": deal["title"], "amount": deal["topic_amount"].replace(".", ","), "note": deal["url"],
            "direction_id": plan["directions"][0]["id"], "confidence": "high", "date_precision": "day",
            "expected_date": deal["invoices"][0]["date"][:10]}
    response = client.post("/api/year-model/items", json={"year": 2027, "kind": "topic", "data": data})
    assert response.status_code == 200
    updated = snapshot(client)
    item = next(row for row in updated["items"] if row["id"] == response.json()["id"])
    assert item["amount"] == millions
    assert item["note"] == PORTAL + "/crm/deal/details/10/"
    report = check.check_model(updated, PORTAL)
    assert [row["id"] for row in report["coverage"]["deals"]] == [20]
    assert report["rows"][0]["deviation_percent"] == 0
    book = load_workbook(BytesIO(client.get("/api/year-model/export?year=2027").content))
    exported = next(row for row in book["Темы и решения"].values if row[2] == deal["title"])
    assert Decimal(str(exported[4])) == Decimal(millions)
    assert exported[6] == deal["url"]


def test_preview_and_check_have_exact_amount_for_copy(crm):
    crm["invoices"][0]["net"] = "1234567.89"
    note = topic()["url"]
    result = check.preview_deals(note, "", 2027, AS_OF, PORTAL)
    assert result["copy_amount"] == "1.23456789"
    assert check.reconcile([topic()], 2027, PORTAL, AS_OF)["rows"][0]["copy_amount"] == result["copy_amount"]
    crm["invoices"][0]["net"] = None
    assert check.preview_deals(note, "", 2027, AS_OF, PORTAL)["copy_amount"] is None


def test_direction_excel_includes_all_events_and_groups_deals_without_other_directions(environment, crm, monkeypatch):
    from types import SimpleNamespace
    from openpyxl import load_workbook
    from src.redmine import year_model as model

    client, user, _ = environment
    monkeypatch.setattr(model, "loadConfig", lambda: SimpleNamespace(bitrixPortalUrl=PORTAL))
    plan = snapshot(client)
    direction = plan["directions"][0]
    crm["deals"][0].update(title="=unsafe", companyId="7")
    crm["deals"][1]["companyId"] = 8
    crm["deals"][0]["company_name"] = "Компания А"
    crm["deals"][1]["company_name"] = "=Компания Б"
    crm["invoices"][0]["net"] = "1234567.89"
    crm["invoices"].append({"id": 8, "begindate": "2027-01-03", "currencyId": "RUB",
                            "net": "250000", "product": [5]})
    for kind, name, note in [("topic", "Hidden topic", "CRM: Продукты = Test product"),
                             ("decision", "Decision", topic()["url"])]:
        data = {"name": name, "direction_id": direction["id"], "confidence": "none", "amount": "12.5",
                "expected_date": "2028-02-13", "note": note}
        assert client.post("/api/year-model/items", json={"year": 2027, "kind": kind, "data": data}).status_code == 200
    url = f"/api/year-model/directions/{direction['id']}/export?year=2027&confidence=fact&without_crm=true"
    response = client.get(url)
    assert response.status_code == 200
    sheet = load_workbook(BytesIO(response.content)).active
    assert [row[1] for row in sheet.values if row[0] == "Дело"] == ["Topic 0", "Topic 1", "Topic 2", "Hidden topic"]
    assert [row[1] for row in sheet.values if row[0] == "Решение"] == ["Decision"]
    assert sheet["G2"].value == "Заказчик"
    assert "Срез сделок:" in sheet["A1"].value and "Срез счетов:" in sheet["A1"].value
    assert next(row[4] for row in sheet.values if row[1] == "Hidden topic") == 3.73456789
    assert all(row[4] is None for row in sheet.values if row[1] in ("Decision", "Topic 0"))
    details = [row for row in sheet if row[0].value == "Сделка"]
    assert [(row[5].value, row[4].value) for row in details] == [(10, 1.23456789), (20, 2.5)]
    assert all(row[3].value is None for row in details)
    for row in sheet.iter_rows(min_row=3):
        assert all(cell.number_format == "#,##0.00" for cell in (row[2], row[4]) if cell.value is not None)
    assert all(row[5].number_format == "General" for row in details)
    assert all(cell.alignment.vertical == "top" for cell in sheet["F"][1:])
    assert all(row[0].alignment.indent == row[1].alignment.indent == 1 for row in details)
    assert all(row[5].border.bottom.style == "thin" for row in details)
    assert [row[6].value for row in details] == ["Компания А", "=Компания Б"]
    assert details[1][6].data_type == "s"
    assert details[0][5].hyperlink.target == topic()["url"]
    assert details[0][1].data_type == "s"
    assert sheet.row_dimensions[details[0][0].row].outlineLevel == 1
    assert [row[4] for row in sheet.values if row[0] == "Счета"] == [0.25]
    assert crm["reads"] == [plan["as_of"]]
    assert client.get(url.replace("2027", "2029")).status_code == 404
    user["roles"] = ["User"]
    assert client.get(url).status_code == 403


def test_direction_export_filters_empty_deals_but_keeps_negative_and_fallback_amounts(crm):
    crm["deals"].extend([{**crm["deals"][0], "id": 40, "companyId": 99},
                         {**crm["deals"][0], "id": 50, "companyId": 99}])
    crm["deals"][0]["companyId"] = 99
    crm["deals"][2]["companyId"] = 7
    crm["invoices"] = [
        {**crm["invoices"][0], "net": None},
        {**crm["invoices"][1], "net": "-999999.99"},
        {**crm["invoices"][0], "id": 4, "parentId2": 40, "begindate": "2026-07-01"},
        {**crm["invoices"][0], "id": 5, "parentId2": 50, "net": "0"},
    ]
    crm["deals"][2]["company_name"] = "Клиент"
    note = "\n".join(f"{PORTAL}/crm/deal/details/{i}/" for i in [10, 20, 30, 40, 50])
    result = check.direction_deals([topic(kind="topic", note=note)], 2027, AS_OF, PORTAL)[0]["t"]
    assert result["problems"] and "Счет №1" in result["problems"][0]
    assert [deal["id"] for deal in result["deals"]] == [20, 30]
    assert result["deals"][1]["customer"] == "Клиент"
    assert result["deal_total"] == Decimal("4.00000001")


def test_endpoint_checks_all_topics_but_filters_display_and_sanitizes_crm_errors(environment, monkeypatch):
    client, user, _ = environment
    seen = []
    def fake(topics, year, portal, as_of, *, check_coverage):
        assert check_coverage
        seen.append((topics, year))
        return {"rows": topics, "duplicate_pairs": [], "coverage": {"deals": []}}
    monkeypatch.setattr(check, "reconcile", fake)
    user["roles"] = ["Finance"]
    response = client.get("/api/year-model/crm-check?year=2027&confidence=fact")
    assert response.status_code == 200
    assert all(item["kind"] == "topic" for item in seen[0][0])
    assert len(seen[0][0]) > 1
    assert [row["confidence"] for row in response.json()["rows"]] == ["fact"]
    assert seen[0][1] == 2027
    def failed(*args, **kwargs):
        raise RuntimeError("https://secret-webhook.example.org/key")
    monkeypatch.setattr(check, "reconcile", failed)
    response = client.get("/api/year-model/crm-check?year=2027")
    assert response.status_code == 502
    assert "secret-webhook" not in response.text
    assert response.headers["cache-control"] == "private, no-store" or "no-store" in response.headers.get("cache-control", "")


def test_settings_migrate_existing_database(monkeypatch):
    engine = create_engine("sqlite://", poolclass=StaticPool)
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(store, "_ready_engine", None)
    with engine.begin() as connection:
        connection.execute(text("CREATE TABLE year_model_view_settings (user_login VARCHAR(320) PRIMARY KEY, selected_year INTEGER, collapsed_directions JSON NOT NULL)"))
        connection.execute(text("INSERT INTO year_model_view_settings VALUES ('old-user', 2027, '[]')"))
    assert store.read_view_settings("old-user")["deviation_percent"] == 1
    store.save_view_settings("old-user", deviation_percent=Decimal("0.5"))
    store.save_view_settings("old-user", selected_year=2028)
    store._ready_engine = None
    assert store.read_view_settings("old-user") == {"selected_year": 2028, "collapsed_directions": [], "deviation_percent": 0.5}
    engine.dispose()


def test_crm_deals_preview_endpoint_uses_draft_and_checks_access(environment, monkeypatch):
    client, user, _ = environment
    before = snapshot(client)
    captured = []
    def preview(note, url, year, as_of, portal, **kwargs):
        captured.append((note, url, year, as_of))
        return {"year": year, "deals": [], "problems": []}
    monkeypatch.setattr(check, "preview_deals", preview)
    data = {"year": 2027, "as_of": "2026-04-04", "note": "-CRM: Продукты = Test product", "url": PORTAL + "/crm/deal/details/10/"}
    for role in ("Admin", "Finance", "CFO"):
        user["roles"] = [role]
        response = client.post("/api/year-model/crm-deals", json=data)
        assert response.status_code == 200
        assert "no-store" in response.headers["cache-control"]
    assert captured == [(data["note"], data["url"], 2027, data["as_of"])] * 3
    assert snapshot(client)["items"] == before["items"]
    user["roles"] = ["User"]
    assert client.post("/api/year-model/crm-deals", json=data).status_code == 403
    user["roles"] = ["Admin"]
    assert client.post("/api/year-model/crm-deals", json={**data, "as_of": "1999-01-01"}).status_code == 422
    assert client.post("/api/year-model/crm-deals", json={**data, "year": 1999}).status_code == 422
    assert client.post("/api/year-model/crm-deals", json={**data, "note": "x" * 12002}).status_code == 422
    assert client.post("/api/year-model/crm-deals", json=data, headers={"Origin": "https://foreign.example.org"}).status_code == 403
    def failed(*args, **kwargs):
        raise RuntimeError("secret-webhook")
    monkeypatch.setattr(check, "preview_deals", failed)
    response = client.post("/api/year-model/crm-deals", json=data)
    assert response.status_code == 502 and "secret-webhook" not in response.text
