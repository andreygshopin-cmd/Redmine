from decimal import Decimal

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from src.redmine import db, year_model_crm as check, year_model_store as store
from tests.test_year_model import environment, snapshot


PORTAL = "https://crm.example.org"


def topic(**changes):
    return {"id": "t", "name": "Contract", "direction_id": "d", "amount": "3",
            "note": "", "url": PORTAL + "/crm/deal/details/10/", **changes}


@pytest.fixture
def crm(monkeypatch):
    state = {"invoices": [
        {"id": 1, "parentId2": 10, "begindate": "2027-01-01", "currencyId": "RUB", "net": "1000000"},
        {"id": 2, "parentId2": 20, "begindate": "2027-12-31", "currencyId": "RUB", "net": "2500000"},
        {"id": 3, "parentId2": 10, "begindate": "2026-12-31", "currencyId": "RUB", "net": "9999999"},
        {"id": 4, "parentId2": 10, "begindate": "2028-01-01", "currencyId": "RUB", "net": "9999999"},
    ], "calls": []}
    def fields(portal, credential, entity):
        return {"product": {"title": "Продукты", "items": [{"ID": 5, "VALUE": "Test product"}]}} if entity == 2 else {"net": {"title": "Цена без НДС"}}
    def fetch(portal, credential, *, entityTypeId, selectFields, filters):
        state["calls"].append((entityTypeId, filters, selectFields))
        if entityTypeId == 2:
            items = [{"id": 10, "product": [5]}, {"id": 20, "product": [5]}, {"id": 30, "product": [9]}]
            if "@id" in filters:
                items = [item for item in items if item["id"] in filters["@id"]]
        else:
            items = state["invoices"] + state["invoices"][:1]  # Repeated ID must not double the amount.
        return {"items": items}
    monkeypatch.setattr(check.crm, "fetchBitrixCrmItemFields", fields)
    monkeypatch.setattr(check.crm, "fetchAllBitrixCrmItems", fetch)
    return state


def test_sources_and_product_union_deduplicate_invoices(crm):
    row = check.reconcile([topic(note='CRM: Продукты="test PRODUCT"\n' + PORTAL + '/crm/deal/details/20/\n' + PORTAL + '/crm/deal/details/10/')], 2027, PORTAL, "test")["rows"][0]
    assert row["invoice_amount"] == 3.5
    assert row["invoice_count"] == 2
    assert row["deal_count"] == 2
    assert row["deviation_percent"] == pytest.approx(100 / 6)
    assert row["problems"] == []
    invoices_call = next(call for call in crm["calls"] if call[0] == 31)
    assert invoices_call[1] == {"@parentId2": [10, 20], ">=begindate": "2027-01-01", "<begindate": "2028-01-01"}
    assert "net" in invoices_call[2]


def test_shared_deals_form_unique_topic_pairs_across_sources_and_directions(crm):
    topics = [topic(id="a", note="CRM: Продукты=Test product", amount="3.5"),
              topic(id="b", direction_id="other-direction", note=PORTAL + "/crm/deal/details/10/", url=PORTAL + "/crm/deal/details/20/", amount="3.5"),
              topic(id="c", direction_id="company", amount="1")]
    report = check.reconcile(topics, 2027, PORTAL, "test")
    pairs = {tuple(item["id"] for item in pair["topics"]): [deal["id"] for deal in pair["deals"]] for pair in report["duplicate_pairs"]}
    assert pairs == {("a", "b"): [10, 20], ("a", "c"): [10], ("b", "c"): [10]}
    assert report["duplicate_pairs"][0]["topics"][1]["direction_id"] == "other-direction"
    assert report["duplicate_pairs"][0]["deals"][0]["url"] == PORTAL + "/crm/deal/details/10/"
    # Even perfect invoice matches must still report the overlap.
    assert all(row["deviation_percent"] == 0 for row in report["rows"])


def test_invoice_breakdown_matches_total_and_preserves_exact_amounts(crm):
    crm["invoices"][0]["net"] = "1000000.17"
    row = check.reconcile([topic(note="Продукты: Test product")], 2027, PORTAL, "test")["rows"][0]
    assert row["deal_ids"] == [10, 20]
    assert row["invoices"] == [
        {"id": 1, "deal_id": 10, "date": "2027-01-01", "amount_without_vat_rub": "1000000.17"},
        {"id": 2, "deal_id": 20, "date": "2027-12-31", "amount_without_vat_rub": "2500000"},
    ]
    assert len(row["invoices"]) == row["invoice_count"]
    assert sum(Decimal(item["amount_without_vat_rub"]) for item in row["invoices"]) == Decimal(str(row["invoice_amount"])) * 1000000


def test_invalid_invoice_amount_remains_identifiable_in_breakdown(crm):
    crm["invoices"][0]["net"] = None
    row = check.reconcile([topic()], 2027, PORTAL, "test")["rows"][0]
    assert row["invoices"] == [{"id": 1, "deal_id": 10, "date": "2027-01-01", "amount_without_vat_rub": None}]
    assert row["invoice_amount"] is None
    assert row["problems"]


def test_repeated_link_within_one_topic_is_not_a_topic_pair(crm):
    topics = [topic(id="a", note=(PORTAL + "/crm/deal/details/10/\n") * 3),
              topic(id="b", url=PORTAL + "/crm/deal/details/20/")]
    assert check.reconcile(topics, 2027, PORTAL, "test")["duplicate_pairs"] == []
    assert check.reconcile([topic(url="")], 2027, PORTAL, "test")["duplicate_pairs"] == []


@pytest.mark.parametrize("invoice_state", ["none", "missing_net", "unavailable"])
def test_topic_pairs_remain_visible_without_complete_invoice_data(crm, monkeypatch, invoice_state):
    if invoice_state == "none":
        crm["invoices"] = []
    elif invoice_state == "missing_net":
        crm["invoices"][0]["net"] = None
    else:
        fetch = check.crm.fetchAllBitrixCrmItems
        def broken(portal, credential, **kwargs):
            if kwargs["entityTypeId"] == 31:
                raise RuntimeError("secret-webhook-credential")
            return fetch(portal, credential, **kwargs)
        monkeypatch.setattr(check.crm, "fetchAllBitrixCrmItems", broken)
    report = check.reconcile([topic(id="a"), topic(id="b")], 2027, PORTAL, "test")
    assert len(report["duplicate_pairs"]) == 1
    assert report["duplicate_pairs"][0]["deals"][0]["id"] == 10
    if invoice_state != "none":
        assert all(row["problems"] and row["invoice_amount"] is None for row in report["rows"])
    assert "secret-webhook-credential" not in str(report)


def test_same_unavailable_deal_links_still_identify_duplicate_assignment(crm):
    report = check.reconcile([topic(id="a", url=PORTAL + "/crm/deal/details/999/"),
                              topic(id="b", url=PORTAL + "/crm/deal/details/999/")], 2027, PORTAL, "test")
    assert len(report["duplicate_pairs"]) == 1
    assert report["duplicate_pairs"][0]["deals"][0]["id"] == 999
    assert all(row["problems"] for row in report["rows"])


@pytest.mark.parametrize("note", ['CRM: Продукты=Test product', 'CRM: Продукты=«Test product»', 'crm: продукты=Test product; пояснение',
                                  'Продукты: Test product', 'Продукты=Test product', 'CRM: Продукты: Test product',
                                  '  продукты : «Test product»', 'Комментарий\nПродукты: "Test product"\nЕще комментарий'])
def test_product_directive(note, crm):
    assert check.reconcile([topic(note=note, url="")], 2027, PORTAL, "test")["rows"][0]["invoice_amount"] == 3.5


def test_short_product_note_overlaps_with_deal_link_list(crm):
    topics = [topic(id="product-topic", note="Продукты: Test product", url=""),
              topic(id="links-topic", note="\n".join([PORTAL + "/crm/deal/details/10/", PORTAL + "/crm/deal/details/20/", PORTAL + "/crm/deal/details/20/"]), url="")]
    report = check.reconcile(topics, 2027, PORTAL, "test")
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
    result = check.reconcile([item, topic(id="unlinked", url="")], 2027, PORTAL, "test")
    assert result["checked_topics"] == result["skipped_topics"] == 1
    assert result["rows"][0]["invoice_amount"] == 1


@pytest.mark.parametrize("amount,net,percent,zero", [("0", "0", 0, False), ("0", "1", None, True), ("100", "101000000", 1, False), ("100", "101010000", 1.01, False), ("100", "99000000", 1, False)])
def test_percent_and_zero_base(amount, net, percent, zero, crm):
    crm["invoices"] = [{"id": 1, "parentId2": 10, "begindate": "2027-01-01", "currencyId": "RUB", "net": net}]
    row = check.reconcile([topic(amount=amount)], 2027, PORTAL, "test")["rows"][0]
    assert row["deviation_percent"] == percent
    assert row["zero_base"] is zero


@pytest.mark.parametrize("value,currency", [(None, "RUB"), ("", "RUB"), ("NaN", "RUB"), ("100", "USD"), ("10|USD", "RUB"), ("100", None)])
def test_missing_net_or_wrong_currency_are_not_zero(value, currency, crm):
    crm["invoices"][0].update(net=value, currencyId=currency)
    row = check.reconcile([topic()], 2027, PORTAL, "test")["rows"][0]
    assert row["invoice_amount"] is None
    assert row["deviation_percent"] is None
    assert row["problems"]


def test_missing_deal_unknown_product_and_foreign_host(crm):
    items = [topic(id="missing", url=PORTAL + "/crm/deal/details/999/"),
             topic(id="unknown", note="CRM: Продукты=Unknown"),
             topic(id="foreign", url="https://other.example.org/crm/deal/details/10/")]
    rows = check.reconcile(items, 2027, PORTAL, "test")["rows"]
    assert all(row["problems"] and row["invoice_amount"] is None for row in rows)
    assert not any(call[0] == 2 and call[1].get("@product") == [] for call in crm["calls"])


def test_no_invoices_is_zero_and_no_links_needs_no_crm(crm):
    crm["invoices"] = []
    row = check.reconcile([topic()], 2027, PORTAL, "test")["rows"][0]
    assert row["invoice_amount"] == 0
    assert row["deviation_percent"] == 100
    crm["calls"].clear()
    assert check.reconcile([topic(url="")], 2027, PORTAL, "")["rows"] == []
    assert crm["calls"] == []


def test_money_parser_and_missing_field():
    assert check.net_amount("1\u202f234,50|RUB", "RUB") == Decimal("1234.50")
    with pytest.raises(check.ReconciliationError):
        check.find_field({"opportunity": {"title": "Сумма"}}, "Цена без НДС")


def test_comma_separated_links():
    source = check.topic_sources(topic(note=f'{PORTAL}/crm/deal/details/10/,{PORTAL}/crm/deal/details/20/'), PORTAL)
    assert source["deal_ids"] == {10, 20}


def test_endpoint_uses_visible_topics_and_sanitizes_crm_errors(environment, monkeypatch):
    client, user, _ = environment
    seen = []
    def fake(topics, year, portal, credential):
        seen.append((topics, year))
        return {"rows": []}
    monkeypatch.setattr(check, "reconcile", fake)
    user["roles"] = ["Finance"]
    assert client.get("/api/year-model/crm-check?year=2027&confidence=fact").status_code == 200
    assert len(seen[0][0]) == 1
    assert seen[0][0][0]["kind"] == "topic"
    assert seen[0][0][0]["confidence"] == "fact"
    assert seen[0][1] == 2027
    def failed(*args):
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
