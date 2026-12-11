"""Read-only reconciliation of annual-plan topics with current Bitrix invoices."""

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from itertools import combinations
import re
from urllib.parse import urlsplit

from src.redmine import bitrix_client as crm, db


class ReconciliationError(ValueError):
    pass


def topic_sources(topic, portal):
    note = topic.get("note") or ""
    products = set()
    for match in re.finditer(r'(?<!\w)(?:CRM[^\S\r\n]*:[^\S\r\n]*)?Продукты[^\S\r\n]*[:=][^\S\r\n]*(?:"([^"\r\n]+)"|«([^»\r\n]+)»|([^\r\n;]+))', note, re.I):
        value = next(value for value in match.groups() if value is not None)
        value = re.split(r"https?://", value, flags=re.I)[0].strip().rstrip("., ")
        if value:
            products.add(value)
    deal_ids = set()
    problems = []
    for url in re.findall(r'https?://[^\s<>"\[\],;]+', note + "\n" + (topic.get("url") or ""), re.I):
        parts = urlsplit(url.rstrip(".,;!)»"))
        match = re.fullmatch(r"/crm/deal/(?:details/|show/)?(\d+)/?", parts.path, re.I)
        if match:
            if parts.hostname != urlsplit(portal).hostname or parts.username or parts.password:
                problems.append("Ссылка на сделку ведет на другой CRM-портал")
            else:
                deal_ids.add(int(match[1]))
    return {"products": products, "deal_ids": deal_ids, "problems": problems}


def find_field(fields, title):
    matches = [(key, info) for key, info in fields.items()
               if crm.normalizeBitrixFieldLabel(title) in {
                   crm.normalizeBitrixFieldLabel(label) for label in crm.extractBitrixFieldLabels(info)}]
    if len(matches) != 1:
        raise ReconciliationError(f'В CRM не найдено однозначное поле «{title}». Сверка не выполнена.')
    return matches[0]


def invoice_product_fields(fields):
    names, maps = {}, {}
    for key in ("kot_products", "products", "energy_products"):
        title = crm.BITRIX_INVOICE_EXTRA_FIELD_LABELS[key]
        if any(crm.normalizeBitrixFieldLabel(title) in {
                crm.normalizeBitrixFieldLabel(label) for label in crm.extractBitrixFieldLabels(info)}
               for info in fields.values()):
            field, info = find_field(fields, title)
            names[key], maps[key] = field, crm.buildBitrixFieldValueMap(info)
    if not names:
        raise ReconciliationError("В CRM не найдены поля продукта счета. Сверка не выполнена.")
    return names, maps


def invoice_product(item, names, maps):
    formatted = {key: db._readBitrixInvoiceExtraField(item, key, names, maps) for key in names}
    return db.bitrixInvoiceReportProduct(formatted)


def net_amount(value, currency):
    if value is None or str(value).strip() == "":
        raise ValueError("не заполнена «Цена без НДС»")
    parts = str(value).split("|")
    if str(currency or "").upper() not in {"RUB", "RUR"} or (len(parts) > 1 and parts[1].upper() not in {"RUB", "RUR"}):
        raise ValueError("валюта счета отличается от ₽ или не указана")
    try:
        amount = Decimal(re.sub(r"[\s\u00a0\u202f]", "", parts[0]).replace(",", "."))
    except InvalidOperation:
        raise ValueError("некорректная «Цена без НДС»") from None
    if not amount.is_finite():
        raise ValueError("некорректная «Цена без НДС»")
    return amount


def duplicate_topic_pairs(topics, topic_deals, portal):
    by_id = {topic["id"]: topic for topic in topics}
    owners = {}
    for topic_id, deal_ids in topic_deals.items():
        for deal_id in deal_ids:
            owners.setdefault(deal_id, set()).add(topic_id)
    pairs = {}
    for deal_id, topic_ids in owners.items():
        for pair in combinations(sorted(topic_ids), 2):
            pairs.setdefault(pair, set()).add(deal_id)
    return [{"topics": [{key: by_id[topic_id][key] for key in ("id", "name", "direction_id")} for topic_id in pair],
             "deals": [{"id": deal_id, "url": f"{portal.rstrip('/')}/crm/deal/details/{deal_id}/"} for deal_id in sorted(deal_ids)]}
            for pair, deal_ids in sorted(pairs.items())]


def reconcile(topics, year, portal, credential):
    sources = {topic["id"]: topic_sources(topic, portal) for topic in topics}
    linked = [topic for topic in topics if any(sources[topic["id"]].values())]
    report = {"rows": [], "duplicate_pairs": [], "checked_topics": len(linked), "skipped_topics": len(topics) - len(linked),
              "checked_at": datetime.now(UTC).isoformat(), "year": year}
    if not linked:
        return report
    product_names = sorted({name for source in sources.values() for name in source["products"]})
    deals = {}

    def fetch(entity, select, filters):
        return crm.fetchAllBitrixCrmItems(portal, credential, entityTypeId=entity,
                                          selectFields=select, filters=filters)["items"]

    explicit_ids = sorted({item for source in sources.values() for item in source["deal_ids"]})
    for start in range(0, len(explicit_ids), 50):
        found = fetch(2, ["id"], {"@id": explicit_ids[start:start + 50]})
        deals.update({int(item["id"]): item for item in found})
    available_ids = sorted(set(explicit_ids) & deals.keys())
    invoices = {}
    invoice_error = None
    product_field_names, product_maps = {}, {}
    if product_names or available_ids:
        try:
            fields = crm.fetchBitrixCrmItemFields(portal, credential, 31)
            net_field, _ = find_field(fields, "Цена без НДС")
            if product_names:
                product_field_names, product_maps = invoice_product_fields(fields)
            select = ["id", "parentId2", "begindate", "currencyId", net_field, *product_field_names.values()]
            year_filter = {">=begindate": f"{year}-01-01", "<begindate": f"{year + 1}-01-01"}
            # Product topics select invoices directly. Never expand them to every invoice of their deals.
            filters = [year_filter] if product_names else [
                {**year_filter, "@parentId2": available_ids[start:start + 50]}
                for start in range(0, len(available_ids), 50)]
            for invoice_filter in filters:
                found = fetch(31, select, invoice_filter)
                for item in found:
                    if str(item.get("begindate", ""))[:4] == str(year) and (
                            product_names or int(item.get("parentId2") or 0) in available_ids):
                        invoices[int(item["id"])] = item
        except ReconciliationError as exc:
            invoice_error = str(exc)
            invoices = {}
        except Exception:
            invoice_error = "Не удалось получить полные данные счетов без НДС. Повторите сверку."
            invoices = {}

    by_product, by_deal = {}, {}
    for invoice_id, item in invoices.items():
        product = invoice_product(item, product_field_names, product_maps)
        if product:
            by_product.setdefault(product.strip().casefold(), set()).add(invoice_id)
        deal_id = int(item.get("parentId2") or 0)
        if deal_id > 0:
            by_deal.setdefault(deal_id, set()).add(invoice_id)
    topic_invoices, topic_deals = {}, {}
    for topic in linked:
        source = sources[topic["id"]]
        selected = set().union(*(by_product.get(name.casefold(), set()) for name in source["products"]))
        selected.update(set().union(*(by_deal.get(deal_id, set()) for deal_id in source["deal_ids"] & deals.keys())))
        topic_invoices[topic["id"]] = selected
        topic_deals[topic["id"]] = source["deal_ids"] | {
            int(invoices[invoice_id]["parentId2"]) for invoice_id in selected if int(invoices[invoice_id].get("parentId2") or 0) > 0}
    report["duplicate_pairs"] = duplicate_topic_pairs(linked, topic_deals, portal)

    amounts, errors, invoice_details = {}, {}, {}
    selected_ids = set().union(*topic_invoices.values())
    for invoice_id, item in invoices.items():
        if invoice_id not in selected_ids:
            continue
        detail = {"id": invoice_id, "deal_id": int(item.get("parentId2") or 0) or None, "date": item.get("begindate"),
                  "amount_without_vat_rub": None}
        try:
            amount = net_amount(item.get(net_field), item.get("currencyId"))
            amounts[invoice_id] = amount
            detail["amount_without_vat_rub"] = str(amount)
        except ValueError as exc:
            errors[invoice_id] = f"Счет №{invoice_id}: {exc}"
        invoice_details[invoice_id] = detail
    for topic in linked:
        source, ids = sources[topic["id"]], topic_deals[topic["id"]]
        selected = topic_invoices[topic["id"]]
        problems = list(source["problems"])
        if invoice_error and (source["products"] or source["deal_ids"] & deals.keys()):
            problems.append(invoice_error)
        problems.extend(f"Сделка №{deal_id} не найдена или недоступна" for deal_id in sorted(source["deal_ids"] - deals.keys()))
        problems.extend(errors[invoice_id] for invoice_id in sorted(selected) if invoice_id in errors)
        expected = Decimal(str(topic["amount"]))
        actual = sum((amounts.get(invoice_id, Decimal(0)) for invoice_id in selected), Decimal(0)) / Decimal(1000000)
        difference = actual - expected
        percent = abs(difference) / abs(expected) * 100 if expected else (Decimal(0) if actual == 0 else None)
        report["rows"].append({"id": topic["id"], "name": topic["name"], "direction_id": topic["direction_id"],
                               "topic_amount": float(expected), "invoice_amount": None if problems else float(actual),
                               "deviation_percent": None if problems or percent is None else float(percent),
                               "zero_base": not problems and expected == 0 and actual != 0,
                               "problems": problems, "deal_count": len(ids),
                               "invoice_count": len(selected),
                               "deal_ids": sorted(ids),
                               "invoices": [invoice_details[invoice_id] for invoice_id in sorted(selected)]})
    return report
