"""Read-only reconciliation of annual-plan topics with current Bitrix invoices."""

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from itertools import combinations
import re
from urllib.parse import urlsplit

from src.redmine import bitrix_client as crm, db


class ReconciliationError(ValueError):
    pass


def has_crm_reference(item):
    """Indicate configured CRM sources, not the result of a live reconciliation."""
    return bool(str(item.get("url") or "").strip()) or has_included_source(topic_sources(item, ""))


def has_included_source(source):
    return any(source[key] for key in ("products", "deal_ids", "pipelines", "problems"))


def parse_source_line(line, number, portal, problems, excluded=False):
    products, pipelines, deal_ids = set(), set(), set()
    prefix = "-CRM" if excluded else "CRM"
    for match in re.finditer(r'(?<!\w)(?:CRM[^\S\r\n]*:[^\S\r\n]*)?Продукты[^\S\r\n]*[:=][^\S\r\n]*(?:"([^"\r\n]+)"|«([^»\r\n]+)»|([^\r\n;]+))', line, re.I):
        value = next(value for value in match.groups() if value is not None)
        value = re.split(r"https?://", value, flags=re.I)[0].strip().rstrip("., ")
        if value:
            products.add(value)
    if re.match(r"\s*CRM\s*:\s*(Воронка|Стадия)\b", line, re.I):
        parts = re.split(r"\s*;\s*", re.sub(r"^\s*CRM\s*:\s*", "", line, flags=re.I).strip().rstrip(";"))
        values = {}
        for part in parts:
            match = re.fullmatch(r"\s*(Воронка|Стадия)\s*=\s*(.+?)\s*", part, re.I)
            if not match or match[1].casefold() in values:
                break
            values[match[1].casefold()] = match[2].strip().strip('"«»').strip()
        else:
            if set(values) == {"воронка", "стадия"} and all(values.values()):
                pipelines.add((values["воронка"], values["стадия"]))
        if not pipelines:
            problems.append(f"Строка {prefix} №{number}: используйте «{prefix}: Воронка = Название; Стадия = Название»")
    for url in re.findall(r'https?://[^\s<>"\[\],;]+', line, re.I):
        try:
            parts = urlsplit(url.rstrip(".,;!)»"))
        except ValueError:
            if re.search(r"/crm/deal/", url, re.I):
                problems.append("Некорректная ссылка на сделку CRM")
            continue
        match = re.fullmatch(r"/crm/deal/(?:details/|show/)?(\d+)/?", parts.path, re.I)
        if match:
            if (portal and parts.hostname != urlsplit(portal).hostname) or parts.username or parts.password:
                problems.append("Ссылка на сделку ведет на другой CRM-портал")
            else:
                deal_ids.add(int(match[1]))
    return {"products": products, "deal_ids": deal_ids, "pipelines": pipelines}


def topic_sources(topic, portal):
    source = {key: set() for key in ("products", "deal_ids", "pipelines",
                                     "excluded_products", "excluded_deal_ids", "excluded_pipelines")}
    problems = source["problems"] = []
    note = topic.get("note") or ""
    for number, line in enumerate(note.splitlines() + [topic.get("url") or ""], 1):
        line = line.strip()
        if line.startswith("//"):
            continue
        negative = re.match(r"^-\s*(?=CRM\s*:|https?://)", line, re.I)
        if negative:
            line = line[negative.end():]
        previous_problem_count = len(problems)
        parsed = parse_source_line(line, number, portal, problems, excluded=bool(negative))
        if negative and not any(parsed.values()) and len(problems) == previous_problem_count:
            problems.append(f"Строка исключения CRM №{number}: укажите фильтр CRM или ссылку на сделку")
        for key, values in parsed.items():
            source["excluded_" + key if negative else key].update(values)
    return source


def invoice_fields(fields, include_products):
    resolved = crm.resolveBitrixInvoiceExtraFieldsFromMetadata(fields)
    all_names = resolved["invoice_extra_field_names"]
    net_field = all_names.get("amount_without_vat")
    if not net_field:
        raise ReconciliationError("В CRM не найдено поле «Цена без НДС». Сверка не выполнена.")
    names = {key: all_names[key] for key in ("kot_products", "products", "energy_products")
             if include_products and key in all_names}
    if include_products and not names:
        raise ReconciliationError("В CRM не найдены поля продукта счета. Сверка не выполнена.")
    maps = {key: resolved["invoice_extra_field_value_maps"][key] for key in names}
    return net_field, names, maps


def invoice_product(item, names, maps):
    formatted = {key: db._readBitrixInvoiceExtraField(item, key, names, maps) for key in names}
    return db.bitrixInvoiceReportProduct(formatted)


def crm_amount(value, currency, field, entity):
    if value is None or str(value).strip() == "":
        raise ValueError(f"не заполнена «{field}»")
    parts = str(value).split("|")
    if str(currency or "").upper() not in {"RUB", "RUR"} or (len(parts) > 1 and parts[1].upper() not in {"RUB", "RUR"}):
        raise ValueError(f"валюта {entity} отличается от ₽ или не указана")
    try:
        amount = Decimal(re.sub(r"[\s\u00a0\u202f]", "", parts[0]).replace(",", "."))
    except InvalidOperation:
        raise ValueError(f"некорректная «{field}»") from None
    if not amount.is_finite():
        raise ValueError(f"некорректная «{field}»")
    return amount


def net_amount(value, currency):
    return crm_amount(value, currency, "Цена без НДС", "счета")


DEAL_FIELDS = ["id", "title", "opportunity", "currencyId", "categoryId", "stageId"]


def pipeline_deals(selectors, portal, credential, fetch):
    matched, errors, deals = {}, {}, {}
    if not selectors:
        return matched, errors, deals
    try:
        categories = {0: "Общая воронка"}
        start = 0
        while True:
            payload = crm.callBitrixRestMethod(portal, credential, "crm.category.list", {"entityTypeId": 2, "start": start})
            result = payload.get("result") or {}
            items = result.get("categories", []) if isinstance(result, dict) else result
            categories.update({int(item["id"]): str(item.get("name") or item.get("title") or "") for item in items})
            next_start = payload.get("next", result.get("next") if isinstance(result, dict) else None)
            if next_start is None:
                break
            if int(next_start) <= start:
                raise ValueError("Invalid category pagination")
            start = int(next_start)
    except Exception:
        return {}, {selector: "Не удалось получить воронки CRM. Повторите сверку." for selector in selectors}, {}
    stages_by_category = {}
    for selector in sorted(selectors):
        pipeline, stage = selector
        category_ids = [key for key, name in categories.items() if name.strip().casefold() == pipeline.casefold()]
        if len(category_ids) != 1:
            errors[selector] = f'Воронка «{pipeline}» не найдена или ее название неоднозначно'
            continue
        category_id = category_ids[0]
        try:
            if category_id not in stages_by_category:
                entity = "DEAL_STAGE" if category_id == 0 else f"DEAL_STAGE_{category_id}"
                payload = crm.callBitrixRestMethod(portal, credential, "crm.status.list", {"filter": {"ENTITY_ID": entity}})
                stages_by_category[category_id] = payload.get("result") or []
            stage_ids = {str(item["STATUS_ID"]) for item in stages_by_category[category_id]
                         if str(item.get("NAME") or item.get("NAME_INIT") or "").strip().casefold() == stage.casefold()}
            if len(stage_ids) != 1:
                errors[selector] = f'Стадия «{stage}» не найдена или неоднозначна в воронке «{pipeline}»'
                continue
            stage_id = next(iter(stage_ids))
            found = fetch(2, DEAL_FIELDS, {"categoryId": category_id, "stageId": stage_id})
            selected = {int(item["id"]): item for item in found
                        if int(item.get("categoryId") or 0) == category_id and str(item.get("stageId")) == stage_id}
            matched[selector] = set(selected)
            deals.update(selected)
        except Exception:
            errors[selector] = f'Не удалось получить сделки: воронка «{pipeline}», стадия «{stage}». Повторите сверку.'
    return matched, errors, deals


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


def reconcile(topics, year, portal, credential, *, include_deal_details=False):
    sources = {topic["id"]: topic_sources(topic, portal) for topic in topics}
    linked = [topic for topic in topics if has_included_source(sources[topic["id"]])]
    report = {"rows": [], "duplicate_pairs": [], "checked_topics": len(linked), "skipped_topics": len(topics) - len(linked),
              "checked_at": datetime.now(UTC).isoformat(), "year": year}
    if not linked:
        return report
    linked_sources = [sources[topic["id"]] for topic in linked]
    product_names = {name for source in linked_sources for name in source["products"]}
    needs_product_fields = bool(product_names or any(source["excluded_products"] for source in linked_sources))

    def fetch(entity, select, filters):
        return crm.fetchAllBitrixCrmItems(portal, credential, entityTypeId=entity,
                                          selectFields=select, filters=filters)["items"]

    selectors = {selector for source in linked_sources for selector in source["pipelines"] | source["excluded_pipelines"]}
    by_pipeline, pipeline_errors, deals = pipeline_deals(selectors, portal, credential, fetch)
    excluded_deals, requested_deals = {}, {}
    for topic in linked:
        topic_id = topic["id"]
        source = sources[topic_id]
        excluded_deals[topic_id] = source["excluded_deal_ids"] | set().union(*(
            by_pipeline.get(selector, set()) for selector in source["excluded_pipelines"]))
        requested_deals[topic_id] = (source["deal_ids"] | set().union(*(
            by_pipeline.get(selector, set()) for selector in source["pipelines"]))) - excluded_deals[topic_id]
    explicit_ids = sorted(set().union(*requested_deals.values()) - deals.keys())
    for start in range(0, len(explicit_ids), 50):
        found = fetch(2, DEAL_FIELDS, {"@id": explicit_ids[start:start + 50]})
        deals.update({int(item["id"]): item for item in found})
    available_ids = sorted(set().union(*requested_deals.values()) & deals.keys())
    invoices = {}
    invoice_error = None
    product_field_names, product_maps = {}, {}
    if product_names or available_ids:
        try:
            fields = crm.fetchBitrixCrmItemFields(portal, credential, 31)
            net_field, product_field_names, product_maps = invoice_fields(fields, needs_product_fields)
            select = ["id", "parentId2", "begindate", "currencyId", net_field, *product_field_names.values()]
            if include_deal_details:
                select.append("title")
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
        topic_id = topic["id"]
        source = sources[topic_id]
        excluded_invoices = set().union(*(by_product.get(name.casefold(), set()) for name in source["excluded_products"]))
        # A matching product excludes the entire related deal, not just its matching invoice.
        excluded_deals[topic_id].update(
            int(invoices[invoice_id]["parentId2"]) for invoice_id in excluded_invoices
            if int(invoices[invoice_id].get("parentId2") or 0) > 0)
        requested_deals[topic_id].difference_update(excluded_deals[topic_id])
        selected = set().union(*(by_product.get(name.casefold(), set()) for name in source["products"]))
        selected.update(set().union(*(by_deal.get(deal_id, set()) for deal_id in requested_deals[topic_id] & deals.keys())))
        selected.difference_update(excluded_invoices)
        selected.difference_update(set().union(*(by_deal.get(deal_id, set()) for deal_id in excluded_deals[topic_id])))
        topic_invoices[topic_id] = selected
        topic_deals[topic_id] = requested_deals[topic_id] | {
            int(invoices[invoice_id]["parentId2"]) for invoice_id in selected if int(invoices[invoice_id].get("parentId2") or 0) > 0}
    report["duplicate_pairs"] = duplicate_topic_pairs(linked, topic_deals, portal)

    def selection_problems(topic_id):
        source = sources[topic_id]
        problems = list(source["problems"])
        if invoice_error and (source["products"] or requested_deals[topic_id] & deals.keys()):
            problems.append(invoice_error)
        problems.extend(pipeline_errors[selector] for selector in sorted(source["pipelines"] | source["excluded_pipelines"]) if selector in pipeline_errors)
        problems.extend(f"Сделка №{deal_id} не найдена или недоступна" for deal_id in sorted(requested_deals[topic_id] - deals.keys()))
        return problems

    titles = {}
    if include_deal_details:
        titles = {deal_id: item.get("title") for deal_id, item in deals.items()}
        missing_ids = sorted(deal_id for deal_id in set().union(*topic_deals.values()) if not titles.get(deal_id))
        for start in range(0, len(missing_ids), 50):
            chunk = missing_ids[start:start + 50]
            try:
                found = fetch(2, ["id", "title"], {"@id": chunk})
                titles.update({int(item["id"]): item.get("title") for item in found if int(item["id"]) in chunk})
            except Exception:
                continue

    # Only a successful all-time search can prove that a deal has no invoices.
    fallback_amounts, fallback_errors, fallback_details = {}, {}, {}
    candidates = sorted((set().union(*requested_deals.values()) & deals.keys()) - by_deal.keys()) if not invoice_error else []
    for start in range(0, len(candidates), 50):
        chunk = candidates[start:start + 50]
        try:
            existing = fetch(31, ["id", "parentId2"], {"@parentId2": chunk})
            with_invoices = {int(item.get("parentId2") or 0) for item in existing}
        except Exception:
            fallback_errors.update({deal_id: "Не удалось проверить наличие счетов за все годы. Повторите сверку." for deal_id in chunk})
            continue
        for deal_id in set(chunk) - with_invoices:
            item = deals[deal_id]
            try:
                amount = crm_amount(item.get("opportunity"), item.get("currencyId"), "Сумма", "сделки")
                fallback_amounts[deal_id] = amount
                fallback_details[deal_id] = {"id": deal_id, "title": str(item.get("title") or f"Сделка №{deal_id}"),
                    "amount_rub": str(amount), "url": f"{portal.rstrip('/')}/crm/deal/details/{deal_id}/"}
            except ValueError as exc:
                fallback_errors[deal_id] = str(exc)

    amounts, errors, invoice_details = {}, {}, {}
    selected_ids = set().union(*topic_invoices.values())
    for invoice_id, item in invoices.items():
        if invoice_id not in selected_ids:
            continue
        detail = {"id": invoice_id, "deal_id": int(item.get("parentId2") or 0) or None, "date": item.get("begindate"),
                  "amount_without_vat_rub": None}
        if include_deal_details:
            detail["title"] = item.get("title") or f"Счет №{invoice_id}"
            detail["url"] = f"{portal.rstrip('/')}/crm/type/31/details/{invoice_id}/"
        try:
            amount = net_amount(item.get(net_field), item.get("currencyId"))
            amounts[invoice_id] = amount
            detail["amount_without_vat_rub"] = str(amount)
        except ValueError as exc:
            errors[invoice_id] = f"Счет №{invoice_id}: {exc}"
        invoice_details[invoice_id] = detail
    for topic in linked:
        ids = topic_deals[topic["id"]]
        selected = topic_invoices[topic["id"]]
        problems = selection_problems(topic["id"])
        selection_incomplete = bool(problems)
        problems.extend(errors[invoice_id] for invoice_id in sorted(selected) if invoice_id in errors)
        problems.extend(f"Сделка №{deal_id}: {fallback_errors[deal_id]}" for deal_id in sorted(ids) if deal_id in fallback_errors)
        expected = Decimal(str(topic["amount"]))
        invoice_total = sum((amounts.get(invoice_id, Decimal(0)) for invoice_id in selected), Decimal(0)) / Decimal(1000000)
        deal_total = sum((fallback_amounts.get(deal_id, Decimal(0)) for deal_id in ids), Decimal(0)) / Decimal(1000000)
        actual = invoice_total + deal_total
        difference = actual - expected
        percent = abs(difference) / abs(expected) * 100 if expected else (Decimal(0) if actual == 0 else None)
        row = {"id": topic["id"], "name": topic["name"], "direction_id": topic["direction_id"],
                               "topic_amount": float(expected), "invoice_amount": None if problems else float(invoice_total),
                               "crm_amount": None if problems else float(actual),
                               "fallback_deal_amount": float(deal_total),
                               "fallback_deals": [fallback_details[deal_id] for deal_id in sorted(ids) if deal_id in fallback_details],
                               "deviation_percent": None if problems or percent is None else float(percent),
                               "zero_base": not problems and expected == 0 and actual != 0,
                               "problems": problems, "deal_count": len(ids),
                               "invoice_count": len(selected),
                               "deal_ids": sorted(ids),
                               "invoices": [invoice_details[invoice_id] for invoice_id in sorted(selected)]}
        if include_deal_details:
            totals_by_deal = {}
            invoices_by_deal = {}
            invalid_deals = set()
            for invoice in sorted(row["invoices"], key=lambda item: item["date"]):
                invoice_id, deal_id = invoice["id"], invoice["deal_id"]
                invoices_by_deal.setdefault(deal_id, []).append(invoice)
                totals_by_deal[deal_id] = totals_by_deal.get(deal_id, Decimal(0)) + amounts.get(invoice_id, Decimal(0))
                if invoice_id in errors:
                    invalid_deals.add(deal_id)
            row["deals"] = [
                {"id": deal_id, "title": titles.get(deal_id) or f"Сделка №{deal_id}",
                 "url": f"{portal.rstrip('/')}/crm/deal/details/{deal_id}/",
                 "invoices": invoices_by_deal.get(deal_id, []),
                 "amount": None if selection_incomplete or deal_id in invalid_deals or deal_id in fallback_errors
                 else float((totals_by_deal.get(deal_id, Decimal(0)) + fallback_amounts.get(deal_id, Decimal(0))) / Decimal(1000000)),
                 "uses_deal_amount": deal_id in fallback_amounts}
                for deal_id in sorted(ids)
            ]
            row["unlinked_invoices"] = invoices_by_deal.get(None, [])
            row["unlinked_invoice_count"] = len(row["unlinked_invoices"])
            row["unlinked_invoice_amount"] = (
                None if selection_incomplete or None in invalid_deals
                else float(totals_by_deal.get(None, Decimal(0)) / Decimal(1000000)))
            if any(not titles.get(deal_id) for deal_id in ids):
                row["problems"].append("Не удалось получить названия некоторых сделок CRM.")
        report["rows"].append(row)
    return report


def preview_deals(note, url, year, portal, credential):
    topic = {"id": "preview", "name": "", "direction_id": "", "amount": "0", "note": note, "url": url}
    report = reconcile([topic], year, portal, credential, include_deal_details=True)
    row = report["rows"][0] if report["rows"] else {}
    return {"year": year, "deals": row.get("deals", []), "problems": row.get("problems", []),
            "crm_amount": row.get("crm_amount", 0), "unlinked_invoice_count": row.get("unlinked_invoice_count", 0),
            "unlinked_invoices": row.get("unlinked_invoices", []),
            "unlinked_invoice_amount": row.get("unlinked_invoice_amount", 0)}
