"""Read-only reconciliation of annual-plan topics with current Bitrix invoices."""

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from fnmatch import fnmatchcase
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


# Keep in sync with noteParts in year-model-crm.js. Only a leading // comments out a line.
NOTE_COMMENTS = re.compile(r"^[^\S\n]*//[^\n]*|/\*.*?(?:\*/|\Z)", re.M | re.S)


def topic_sources(topic, portal):
    source = {key: set() for key in ("products", "deal_ids", "pipelines",
                                     "excluded_products", "excluded_deal_ids", "excluded_pipelines")}
    problems = source["problems"] = []
    note = (topic.get("note") or "").replace("\r\n", "\n").replace("\r", "\n")
    # Keep line numbers for diagnostics, even inside a multi-line block.
    note = NOTE_COMMENTS.sub(lambda match: "\n" * match[0].count("\n"), note)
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
    names = {key: all_names[key] for key in crm.BITRIX_PRODUCT_FIELD_LABELS
             if include_products and key in all_names}
    if include_products and not names:
        raise ReconciliationError("В CRM не найдены поля продукта счета. Сверка не выполнена.")
    return net_field, {name: resolved["invoice_extra_field_value_maps"][key] for key, name in names.items()}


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


def matches_name(value, pattern):
    value = value.strip().casefold()
    pattern = pattern.casefold()
    if "*" not in pattern:
        return value == pattern
    # Only '*' is special in CRM notes, not glob character classes or '?'.
    return fnmatchcase(value, pattern.replace("[", "[[]").replace("?", "[?]"))


def deal_product_matches(item, fields, patterns):
    labels = db.bitrixProductLabels(item, fields)
    return bool(fields) and any(matches_name(name, pattern) for name in labels or [""] for pattern in patterns)


def matching_invoices(by_product, patterns):
    ids = set()
    for pattern in patterns:
        if "*" not in pattern:
            ids.update(by_product.get(pattern.casefold(), ()))
        else:
            for name, invoices in by_product.items():
                if matches_name(name, pattern):
                    ids.update(invoices)
    return ids


def pipeline_deals(selectors, portal, credential, fetch, select, all_deals):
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
        category_ids = [key for key, name in categories.items() if matches_name(name, pipeline)]
        if not category_ids or ("*" not in pipeline and len(category_ids) != 1):
            errors[selector] = f'Воронка «{pipeline}» не найдена или ее название неоднозначно'
            continue
        try:
            stages = {}
            if stage.strip("*"):
                for category_id in category_ids:
                    if category_id not in stages_by_category:
                        entity = "DEAL_STAGE" if category_id == 0 else f"DEAL_STAGE_{category_id}"
                        payload = crm.callBitrixRestMethod(portal, credential, "crm.status.list", {"filter": {"ENTITY_ID": entity}})
                        stages_by_category[category_id] = payload.get("result") or []
                    stage_ids = {str(item["STATUS_ID"]) for item in stages_by_category[category_id]
                                 if matches_name(str(item.get("NAME") or item.get("NAME_INIT") or ""), stage)}
                    if len(stage_ids) > 1 and "*" not in stage:
                        errors[selector] = f'Стадия «{stage}» неоднозначна в воронке «{categories[category_id]}»'
                        break
                    if stage_ids:
                        stages[category_id] = stage_ids
                if selector in errors:
                    continue
                if not stages:
                    errors[selector] = f'Стадия «{stage}» не найдена в воронке «{pipeline}»'
                    continue
                category_ids = list(stages)

            filters = {"categoryId": category_ids[0]} if len(category_ids) == 1 else {"@categoryId": category_ids}
            if stages:
                ids = sorted(set().union(*stages.values()))
                filters.update({"stageId": ids[0]} if len(ids) == 1 else {"@stageId": ids})
            found = all_deals.values() if all_deals is not None else fetch(2, select, filters)
            # Keep each stage paired with its own pipeline even for a combined CRM request.
            selected = {}
            for item in found:
                category_id = int(item.get("categoryId") or 0)
                if category_id in category_ids and (not stages or str(item.get("stageId")) in stages[category_id]):
                    selected[int(item["id"])] = item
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


def topic_amount(millions):
    return format(millions, ".8f").rstrip("0").rstrip(".")


def deal_breakdown(ids, invoices, titles, portal, amounts, fallback, fallback_errors, incomplete=False):
    grouped, totals, invalid = {}, {}, set()
    for invoice in sorted(invoices, key=lambda item: (item["date"], item["id"])):
        invoice_id, deal_id = invoice["id"], invoice["deal_id"]
        grouped.setdefault(deal_id, []).append(invoice)
        if invoice_id not in amounts:
            invalid.add(deal_id)
        else:
            totals[deal_id] = totals.get(deal_id, Decimal(0)) + amounts[invoice_id]

    def amount(deal_id):
        if incomplete or deal_id in invalid or deal_id in fallback_errors:
            return None
        return totals.get(deal_id, Decimal(0)) + fallback.get(deal_id, Decimal(0))

    details = []
    for deal_id in sorted(ids):
        rubles = amount(deal_id)
        details.append({"id": deal_id, "title": titles.get(deal_id) or f"Сделка №{deal_id}",
                        "url": f"{portal.rstrip('/')}/crm/deal/details/{deal_id}/",
                        "invoices": grouped.get(deal_id, []),
                        "amount": None if rubles is None else float(rubles / 1_000_000),
                        "amount_rub": None if rubles is None else str(rubles),
                        "uses_deal_amount": deal_id in fallback})
    unlinked = grouped.get(None, [])
    unlinked_amount = amount(None)
    return {"deals": details, "unlinked_invoices": unlinked, "unlinked_invoice_count": len(unlinked),
            "unlinked_invoice_amount": None if unlinked_amount is None else float(unlinked_amount / 1_000_000)}


def reconcile(topics, year, portal, credential, *, include_deal_details=False, check_coverage=False,
              include_companies=False):
    sources = {topic["id"]: topic_sources(topic, portal) for topic in topics}
    linked = [topic for topic in topics if has_included_source(sources[topic["id"]])]
    report = {"rows": [], "duplicate_pairs": [], "checked_topics": len(linked), "skipped_topics": len(topics) - len(linked),
              "checked_at": datetime.now(UTC).isoformat(), "year": year}
    if not linked and not check_coverage:
        return report
    linked_sources = [sources[topic["id"]] for topic in linked]
    product_names = {name for source in linked_sources for name in source["products"]}
    needs_deal_products = any(source["excluded_products"] for source in linked_sources)
    needs_product_fields = bool(product_names or needs_deal_products)
    include_deal_details = include_deal_details or check_coverage

    def fetch(entity, select, filters):
        return crm.fetchAllBitrixCrmItems(portal, credential, entityTypeId=entity,
                                          selectFields=select, filters=filters, batchPages=True)["items"]

    product_fields = {}
    extra_fields = ["companyId"] if include_companies else []
    deal_select = [*DEAL_FIELDS, *extra_fields]
    if needs_deal_products:
        try:
            product_fields = crm.fetchBitrixDealProductFields(portal, credential)
        except Exception:
            product_fields = {}
        deal_select.extend(product_fields)
    # Full control uses one shared pool. Preview of an edited note only fetches the requested deals.
    all_deals = {int(item["id"]): item for item in fetch(2, deal_select, {})} if check_coverage else None
    selectors = {selector for source in linked_sources for selector in source["pipelines"] | source["excluded_pipelines"]}
    by_pipeline, pipeline_errors, deals = pipeline_deals(selectors, portal, credential, fetch, deal_select, all_deals)
    if check_coverage:
        deals = all_deals
    excluded_deals, requested_deals = {}, {}
    for topic in linked:
        topic_id = topic["id"]
        source = sources[topic_id]
        excluded_deals[topic_id] = source["excluded_deal_ids"] | set().union(*(
            by_pipeline.get(selector, set()) for selector in source["excluded_pipelines"]))
        requested_deals[topic_id] = (source["deal_ids"] | set().union(*(
            by_pipeline.get(selector, set()) for selector in source["pipelines"]))) - excluded_deals[topic_id]
    explicit_ids = [] if check_coverage else sorted(set().union(*requested_deals.values()) - deals.keys())
    for start in range(0, len(explicit_ids), 50):
        found = fetch(2, deal_select, {"@id": explicit_ids[start:start + 50]})
        deals.update({int(item["id"]): item for item in found})
    excluded_products = {key: sources[key]["excluded_products"] for key in requested_deals}
    for key, names in excluded_products.items():
        if names:
            excluded_deals[key].update(deal_id for deal_id in requested_deals[key] & deals.keys()
                                       if deal_product_matches(deals[deal_id], product_fields, names))
            requested_deals[key].difference_update(excluded_deals[key])
    available_ids = sorted(set().union(*requested_deals.values()) & deals.keys())
    invoices = {}
    invoice_error = None
    invoice_product_fields = {}
    all_year_invoices = check_coverage or bool(product_names)
    if all_year_invoices or available_ids:
        try:
            fields = crm.fetchBitrixCrmItemFields(portal, credential, 31)
            net_field, invoice_product_fields = invoice_fields(fields, needs_product_fields)
            select = ["id", "parentId2", "begindate", "currencyId", net_field, *invoice_product_fields]
            if include_deal_details:
                select.append("title")
            year_filter = {">=begindate": f"{year}-01-01", "<begindate": f"{year + 1}-01-01"}
            # Product topics select invoices directly. Never expand them to every invoice of their deals.
            filters = [year_filter] if all_year_invoices else [
                {**year_filter, "@parentId2": available_ids[start:start + 50]}
                for start in range(0, len(available_ids), 50)]
            for invoice_filter in filters:
                found = fetch(31, select, invoice_filter)
                for item in found:
                    if str(item.get("begindate", ""))[:4] == str(year) and (
                            all_year_invoices or int(item.get("parentId2") or 0) in available_ids):
                        invoices[int(item["id"])] = item
        except ReconciliationError as exc:
            invoice_error = str(exc)
            invoices = {}
        except Exception:
            invoice_error = "Не удалось получить полные данные счетов без НДС. Повторите сверку."
            invoices = {}

    by_product, by_deal = {}, {}
    for invoice_id, item in invoices.items():
        if needs_product_fields:
            # Index each Bitrix value, not the combined label used in the invoice report.
            for product in db.bitrixProductLabels(item, invoice_product_fields) or [""]:
                by_product.setdefault(product.casefold(), set()).add(invoice_id)
        deal_id = int(item.get("parentId2") or 0)
        if deal_id > 0:
            by_deal.setdefault(deal_id, set()).add(invoice_id)
    product_invoices = {key: matching_invoices(by_product, sources[key]["products"])
                        for key in requested_deals}
    # Product filters can select an invoice whose parent wasn't selected by link or pipeline.
    if not check_coverage and (include_deal_details or needs_deal_products):
        parents = set()
        for key, ids in product_invoices.items():
            if include_deal_details or excluded_products[key]:
                parents.update({int(invoices[i].get("parentId2") or 0) for i in ids} - excluded_deals[key])
        missing_ids = sorted(parents - deals.keys() - {0})
        for start in range(0, len(missing_ids), 50):
            chunk = missing_ids[start:start + 50]
            try:
                found = fetch(2, ["id", "title", *extra_fields, *product_fields], {"@id": chunk})
                deals.update({int(item["id"]): item for item in found if int(item["id"]) in chunk})
            except Exception:
                continue
    topic_invoices, topic_deals = {}, {}
    for topic in linked:
        topic_id = topic["id"]
        source = sources[topic_id]
        names = excluded_products[topic_id]
        selected = product_invoices[topic_id]
        if names:
            if not product_fields:
                source["problems"].append("В CRM не найдены поля продуктов сделки. Исключения не проверены.")
            excluded_invoices = matching_invoices(by_product, names)
            selected.difference_update(excluded_invoices)
            parents = {int(invoices[i].get("parentId2") or 0) for i in selected} - {0} - excluded_deals[topic_id]
            if parents - deals.keys():
                source["problems"].append("Не удалось проверить продукты некоторых сделок по счетам.")
            excluded_deals[topic_id].update(deal_id for deal_id in parents & deals.keys()
                                            if deal_product_matches(deals[deal_id], product_fields, names))
            # A deal with all its invoices excluded must not reappear as an invoice-free deal.
            requested_deals[topic_id].difference_update(
                deal_id for deal_id in requested_deals[topic_id] & by_deal.keys()
                if by_deal[deal_id] <= excluded_invoices)
        selected.update(set().union(*(by_deal.get(deal_id, set()) for deal_id in requested_deals[topic_id] & deals.keys())))
        if names:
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

    titles = {deal_id: item.get("title") for deal_id, item in deals.items()}

    # Only a successful all-time search can prove that a deal has no invoices.
    fallback_amounts, fallback_errors, fallback_details = {}, {}, {}
    requested = set().union(*requested_deals.values())
    candidates = sorted((requested & deals.keys()) - by_deal.keys()) if not invoice_error else []
    # For broad selections one paged list of parent IDs is cheaper than many all-time searches.
    chunks = [candidates] if len(candidates) > 100 else crm._chunkValues(candidates, 50)
    for chunk in chunks:
        try:
            existing = fetch(31, ["id", "parentId2"], {} if len(chunk) > 100 else {"@parentId2": chunk})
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
        if not check_coverage and invoice_id not in selected_ids:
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
                               "revision": topic.get("revision"),
                               "topic_amount": float(expected), "invoice_amount": None if problems else float(invoice_total),
                               "crm_amount": None if problems else float(actual),
                               "copy_amount": None if problems else topic_amount(actual),
                               "fallback_deal_amount": float(deal_total),
                               "fallback_deals": [fallback_details[deal_id] for deal_id in sorted(ids) if deal_id in fallback_details],
                               "deviation_percent": None if problems or percent is None else float(percent),
                               "zero_base": not problems and expected == 0 and actual != 0,
                               "problems": problems, "deal_count": len(ids),
                               "invoice_count": len(selected),
                               "deal_ids": sorted(ids),
                               "invoices": [invoice_details[invoice_id] for invoice_id in sorted(selected)]}
        if include_deal_details:
            row.update(deal_breakdown(ids, row["invoices"], titles, portal, amounts,
                                      fallback_amounts, fallback_errors, selection_incomplete))
            if include_companies:
                for detail in row["deals"]:
                    detail["company_id"] = crm._normalizeBitrixId(deals.get(detail["id"], {}).get("companyId"))
            if any(not titles.get(deal_id) for deal_id in ids):
                row["problems"].append("Не удалось получить названия некоторых сделок CRM.")
        report["rows"].append(row)
    if check_coverage:
        coverage = report["coverage"] = {"deals": [], "problems": [], "total_rub": None}
        if invoice_error or any(selection_problems(key) for key in topic_deals):
            coverage["problems"].append(invoice_error or "Отбор по части тем неполный. Проверьте правила CRM во всех темах.")
            return report
        covered = set().union(*topic_deals.values())
        remaining = [invoice for key, invoice in invoice_details.items()
                     if key not in selected_ids and invoice["deal_id"]]
        missing = {invoice["deal_id"] for invoice in remaining}
        details = deal_breakdown(missing, remaining, titles, portal, amounts, {}, {})
        for deal in details["deals"]:
            if deal["amount_rub"] is None:
                coverage["problems"].extend(errors[item["id"]] for item in deal["invoices"] if item["id"] in errors)
            elif Decimal(deal["amount_rub"]):
                deal["partial"] = deal["id"] in covered
                deal["topic_amount"] = topic_amount(Decimal(deal["amount_rub"]).scaleb(-6))
                coverage["deals"].append(deal)
        coverage["deals"].sort(key=lambda deal: -abs(Decimal(deal["amount_rub"])))
        coverage["total_rub"] = str(sum((Decimal(deal["amount_rub"]) for deal in coverage["deals"]), Decimal(0)))
    return report


def check_model(data, portal, credential):
    # Coverage is model-wide; confidence and "Нет CRM" only filter the existing variance/overlap checks.
    topics = [item for item in data["items"] if item["kind"] == "topic"]
    visible = {event["id"] for direction in data["directions"] for event in direction["events"]
               if event["kind"] == "topic"}
    report = reconcile(topics, data["year"], portal, credential, check_coverage=True)
    report["rows"] = [row for row in report["rows"] if row["id"] in visible]
    report["duplicate_pairs"] = [pair for pair in report["duplicate_pairs"]
                                 if all(topic["id"] in visible for topic in pair["topics"])]
    report["checked_topics"] = len(report["rows"])
    report["skipped_topics"] = len(visible) - len(report["rows"])
    return report


def direction_deals(events, year, portal, credential):
    topics = [item for item in events if item["kind"] == "topic"]
    report = reconcile(topics, year, portal, credential, include_deal_details=True, include_companies=True)
    for row in report["rows"]:
        row["deals"] = [deal for deal in row["deals"] if deal["amount"] not in (None, 0)]
        # Sum the exported deals in rubles, not the rounded cells or the separate unlinked invoices.
        total = sum((Decimal(deal["amount_rub"]) for deal in row["deals"]), Decimal(0))
        row["deal_total"] = total / 1_000_000 if row["deals"] or not row["problems"] else None
    deals = [deal for row in report["rows"] for deal in row["deals"] if deal["company_id"]]
    if deals:
        ids = {deal["company_id"] for deal in deals}
        names = db.getBitrixCompanyNamesByIds(sorted(ids))
        missing = ids - names.keys()
        if missing:
            names.update(crm.fetchBitrixCompanyNames(portal, credential, sorted(missing)))
        for deal in deals:
            company_id = deal["company_id"]
            deal["customer"] = names.get(company_id) or f"Компания №{company_id}"
    return {row["id"]: row for row in report["rows"]}


def preview_deals(note, url, year, portal, credential):
    topic = {"id": "preview", "name": "", "direction_id": "", "amount": "0", "note": note, "url": url}
    report = reconcile([topic], year, portal, credential, include_deal_details=True)
    row = report["rows"][0] if report["rows"] else {}
    return {"year": year, "deals": row.get("deals", []), "problems": row.get("problems", []),
            **({"copy_amount": row["copy_amount"]} if row else {}),
            "crm_amount": row.get("crm_amount", 0), "unlinked_invoice_count": row.get("unlinked_invoice_count", 0),
            "unlinked_invoices": row.get("unlinked_invoices", []),
            "unlinked_invoice_amount": row.get("unlinked_invoice_amount", 0)}
