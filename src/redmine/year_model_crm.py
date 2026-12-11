"""Read-only reconciliation of annual-plan topics with current Bitrix invoices."""

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from itertools import combinations
import re
from urllib.parse import urlsplit

from src.redmine import bitrix_client as crm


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


def values(value):
    return value if isinstance(value, list) else [value]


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
    by_product, product_errors, deals = {}, {}, {}

    def fetch(entity, select, filters):
        return crm.fetchAllBitrixCrmItems(portal, credential, entityTypeId=entity,
                                          selectFields=select, filters=filters)["items"]

    if product_names:
        field, info = find_field(crm.fetchBitrixCrmItemFields(portal, credential, 2), "Продукты")
        options = crm.buildBitrixFieldValueMap(info)
        for name in product_names:
            option_ids = sorted({str(key) for key, label in options.items() if label.strip().casefold() == name.casefold()})
            if options and not option_ids:
                product_errors[name] = f'Продукт «{name}» не найден в CRM'
                by_product[name] = set()
                continue
            found = fetch(2, ["id", field], {"@" + field: option_ids} if options else {field: name})
            # Check exact membership too: CRM string filters can return partial matches.
            matched = [item for item in found if name.casefold() in {
                str(options.get(str(value), value)).strip().casefold() for value in values(item.get(field))}]
            by_product[name] = {int(item["id"]) for item in matched}
            deals.update({int(item["id"]): item for item in matched})
    explicit_ids = sorted({item for source in sources.values() for item in source["deal_ids"]} - deals.keys())
    for start in range(0, len(explicit_ids), 50):
        found = fetch(2, ["id"], {"@id": explicit_ids[start:start + 50]})
        deals.update({int(item["id"]): item for item in found})
    topic_deals = {}
    for topic in linked:
        source = sources[topic["id"]]
        topic_deals[topic["id"]] = source["deal_ids"] | set().union(*(by_product.get(name, set()) for name in source["products"]))
    report["duplicate_pairs"] = duplicate_topic_pairs(linked, topic_deals, portal)
    all_ids = sorted(set().union(*topic_deals.values()) & deals.keys())
    invoices = {}
    invoice_error = None
    if all_ids:
        try:
            net_field, _ = find_field(crm.fetchBitrixCrmItemFields(portal, credential, 31), "Цена без НДС")
            for start in range(0, len(all_ids), 50):
                found = fetch(31, ["id", "parentId2", "begindate", "currencyId", net_field], {
                    "@parentId2": all_ids[start:start + 50], ">=begindate": f"{year}-01-01", "<begindate": f"{year + 1}-01-01"})
                for item in found:
                    if str(item.get("begindate", ""))[:4] == str(year) and int(item.get("parentId2") or 0) in all_ids:
                        invoices[int(item["id"])] = item
        except Exception:
            # Deal overlaps are already known; invoice errors must not hide them.
            invoice_error = "Не удалось получить полные данные счетов без НДС. Повторите сверку."
            invoices = {}
    totals = {deal_id: Decimal(0) for deal_id in all_ids}
    counts = dict.fromkeys(all_ids, 0)
    errors = {deal_id: [] for deal_id in all_ids}
    invoice_details = {deal_id: [] for deal_id in all_ids}
    for invoice_id, item in invoices.items():
        deal_id = int(item["parentId2"])
        counts[deal_id] += 1
        detail = {"id": invoice_id, "deal_id": deal_id, "date": item.get("begindate"),
                  "amount_without_vat_rub": None}
        try:
            amount = net_amount(item.get(net_field), item.get("currencyId"))
            totals[deal_id] += amount
            detail["amount_without_vat_rub"] = str(amount)
        except ValueError as exc:
            errors[deal_id].append(f"Счет №{invoice_id}: {exc}")
        invoice_details[deal_id].append(detail)
    for topic in linked:
        source, ids = sources[topic["id"]], topic_deals[topic["id"]]
        problems = list(source["problems"])
        if invoice_error and ids & deals.keys():
            problems.append(invoice_error)
        problems.extend(product_errors[name] for name in source["products"] if name in product_errors)
        problems.extend(f"Сделка №{deal_id} не найдена или недоступна" for deal_id in sorted(ids - deals.keys()))
        problems.extend(error for deal_id in ids for error in errors.get(deal_id, []))
        expected = Decimal(str(topic["amount"]))
        actual = sum((totals.get(deal_id, Decimal(0)) for deal_id in ids), Decimal(0)) / Decimal(1000000)
        difference = actual - expected
        percent = abs(difference) / abs(expected) * 100 if expected else (Decimal(0) if actual == 0 else None)
        report["rows"].append({"id": topic["id"], "name": topic["name"], "direction_id": topic["direction_id"],
                               "topic_amount": float(expected), "invoice_amount": None if problems else float(actual),
                               "deviation_percent": None if problems or percent is None else float(percent),
                               "zero_base": not problems and expected == 0 and actual != 0,
                               "problems": problems, "deal_count": len(ids),
                               "invoice_count": sum(counts.get(deal_id, 0) for deal_id in ids),
                               "deal_ids": sorted(ids),
                               "invoices": sorted((item for deal_id in ids for item in invoice_details.get(deal_id, [])),
                                                  key=lambda item: item["id"])})
    return report
