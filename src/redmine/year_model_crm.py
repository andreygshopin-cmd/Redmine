"""Reconcile annual-plan topics against the Bitrix snapshots available on a business date."""

from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation, ROUND_FLOOR
from fnmatch import fnmatchcase
from itertools import combinations
import operator
import re
from urllib.parse import urlsplit

from src.redmine import year_model_store as store
from src.redmine.bitrix_client import normalizeBitrixDealStageGroup
from src.redmine.year_model_references import NOTE_COMMENTS, active_note, check_decisions, deal_mask_parts, reference_key


SOURCE_FIELDS = ("products", "deal_ids", "pipelines", "companies", "filters")
NOTE_URL = re.compile(r'https?://[^\s<>"\[\],;\0]+', re.I)
DEAL_PATH = re.compile(r"/crm/deal/(?:details/|show/)?(\d+)/?", re.I)
STAGE_COMPARISONS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le}
STAGE_GROUPS = {"сделка в работе": "P", "сделка успешна": "S", "сделка провалена": "F",
                "все, кроме проваленных": "PS"}
INVOICE_MODES = {"любые": "any", "с счетами": "with", "со счетами": "with", "без счетов": "without"}
MISSING_GROUP = "В срезе нет данных о группе стадий. Получите новый срез сделок."


@dataclass(frozen=True)
class CrmFilter:
    """Conditions on a single CRM line are intersected before combining lines."""
    pipeline: tuple | None = None
    company: str | None = None
    product: str | None = None
    group: str | None = None
    invoices: str = "any"


def parse_filter(text, *, validate):
    fields = {}
    comparison = "="
    for part in re.split(r"\s*;\s*", text.strip().removesuffix(";")):
        match = re.fullmatch(r"([^<>:=]+?)\s*(>=|<=|=|>|<|:)\s*([^<>=\s].*)", part)
        if not match:
            # Legacy product notes may have free text after a semicolon.
            if not validate and "продукты" in fields and not re.search(r"[<>=:]|группа\s+стадий|сделки\s+с", part, re.I):
                continue
            raise ValueError("проверьте формат условия «Поле = Значение»")
        key = " ".join(match[1].casefold().replace("ё", "е").split()).replace("сделки со счетами", "сделки с счетами")
        if key not in {"продукты", "название компании", "воронка", "стадия", "группа стадий", "сделки с счетами"}:
            raise ValueError(f"неизвестное поле «{match[1]}»")
        if key in fields:
            raise ValueError(f"поле «{match[1]}» указано дважды")
        op, value = match[2], match[3].strip()
        if value.startswith(("«", '"')):
            if not value.endswith("»" if value[0] == "«" else '"'):
                raise ValueError("проверьте кавычки")
            value = value[1:-1].strip()
        if not value:
            raise ValueError(f"заполните поле «{match[1]}»")
        if key == "стадия" and op in STAGE_COMPARISONS:
            if "*" in value:
                raise ValueError("для сравнения по порядку укажите точную стадию без звёздочки")
            comparison = op
        elif op != "=" and not (key == "продукты" and op == ":"):
            raise ValueError(f"для поля «{match[1]}» используйте «=»")
        if key in ("группа стадий", "сделки с счетами"):
            choices = STAGE_GROUPS if key == "группа стадий" else INVOICE_MODES
            choice = " ".join(value.casefold().replace("ё", "е").split())
            if choice not in choices:
                raise ValueError(f"для поля «{match[1]}» выберите: {', '.join(choices)}")
            value = choices[choice]
        fields[key] = value
    if fields.keys() == {"воронка"}:
        raise ValueError("укажите стадию, группу стадий или наличие счетов для воронки")
    pipeline = None
    if "стадия" in fields or "воронка" in fields:
        pipeline = (fields.get("воронка", "*"), fields.get("стадия", "*"), comparison)
    return CrmFilter(pipeline, fields.get("название компании"), fields.get("продукты"),
                     fields.get("группа стадий"), fields.get("сделки с счетами", "any"))


def has_crm_reference(item):
    """Indicate configured CRM sources independently of the available snapshots."""
    return bool(str(item.get("url") or "").strip()) or has_included_source(topic_sources(item, ""))


def has_included_source(source):
    return bool(source["problems"]) or any(source[key] for key in SOURCE_FIELDS)


def parse_source_line(line, number, portal, problems, excluded=False, *, validate=False):
    prefix = "-CRM" if excluded else "CRM"
    crm = re.match(r"^CRM\s*:\s*(.*)$", line, re.I)
    if crm:
        try:
            rule = parse_filter(crm[1], validate=validate)
        except ValueError as exc:
            problems.append(f"Строка {prefix} №{number}: {exc}")
            return {}
        return {"filters": {rule}, "companies": {rule.company} if rule.company else set(),
                "products": {rule.product} if rule.product else set(),
                "pipelines": {rule.pipeline} if rule.pipeline else set()}

    products, deal_ids = set(), set()
    for match in re.finditer(r'(?<!\w)(?:CRM[^\S\r\n]*:[^\S\r\n]*)?Продукты[^\S\r\n]*[:=][^\S\r\n]*(?:"([^"\r\n]+)"|«([^»\r\n]+)»|([^\r\n;]+))', line, re.I):
        value = next(value for value in match.groups() if value is not None)
        value = re.split(r"https?://", value, flags=re.I)[0].strip().rstrip("., ")
        if value:
            products.add(value)
    for url in NOTE_URL.findall(line):
        try:
            parts = urlsplit(url.rstrip(".,;!)»"))
        except ValueError:
            if re.search(r"/crm/deal/", url, re.I):
                problems.append("Некорректная ссылка на сделку CRM")
            continue
        match = DEAL_PATH.fullmatch(parts.path)
        if match and len(match[1]) <= 20:
            if (portal and parts.hostname != urlsplit(portal).hostname) or parts.username or parts.password:
                problems.append("Ссылка на сделку ведет на другой CRM-портал")
            else:
                deal_ids.add(int(match[1]))
        elif validate and re.search(r"/crm/deal/", parts.path, re.I):
            problems.append("Некорректная ссылка на сделку CRM: укажите числовой ID")
    return {"products": products, "deal_ids": deal_ids, "filters": {CrmFilter(product=p) for p in products}}


def source_lines(topic):
    note = active_note(topic.get("note"))
    for number, line in enumerate(note.split("\n") + [topic.get("url") or ""], 1):
        line = line.strip()
        if not line or line.startswith("//"):
            continue
        if re.match(r"^-\s*Deal\b", line, re.I):
            reference = re.fullmatch(r"-\s*Deal\s*:\s*(.*)", line, re.I)
            yield number, line, True, reference[1] if reference else ""
            continue
        negative = re.match(r"^-\s*(?=CRM\s*:|https?://\S+/crm/deal\b)", line, re.I)
        yield number, line[negative.end():] if negative else line, bool(negative), None


def comment_deal_links(note):
    """Keep CRM filters and topic references active, disabling only explicit deal URLs."""
    if "/crm/deal/" not in note.lower():
        return note
    text = note.replace("\r\n", "\n").replace("\r", "\n")
    # Mask comments without moving URL offsets, including lines crossing a block comment.
    masked = NOTE_COMMENTS.sub(lambda m: re.sub(r"[^\n]", "\0", m[0]), text).split("\n")
    lines = text.split("\n")
    for i, line in enumerate(masked):
        if re.match(r"^\s*-?\s*(?:CRM|Deal)\s*:", line.replace("\0", ""), re.I):
            continue
        for match in reversed(list(NOTE_URL.finditer(line))):
            url = match[0].rstrip(".,;!)»")
            try:
                if not DEAL_PATH.fullmatch(urlsplit(url).path):
                    continue
            except ValueError:
                continue
            start, end = match.start(), match.start() + len(url)
            if line[:start].strip() in {"", "-"} and not line[end:].strip():
                lines[i] = "//" + lines[i]
            else:
                lines[i] = lines[i][:start] + "/* " + url + " */" + lines[i][end:]
    return "\n".join(lines)


def topic_sources(topic, portal, *, rules=None):
    source = {prefix + key: set() for key in SOURCE_FIELDS for prefix in ("", "excluded_")}
    problems = source["problems"] = []
    references = source["references"] = []
    for number, line, negative, reference in source_lines(topic):
        if reference is not None:
            references.append((number, reference))
            continue
        errors = []
        parsed = parse_source_line(line, number, portal, errors, excluded=negative, validate=rules is not None)
        if negative and not any(parsed.values()) and not errors:
            errors.append(f"Строка исключения CRM №{number}: укажите фильтр CRM или ссылку на сделку")
        problems.extend(errors)
        if rules is not None and (errors or any(parsed.values()) or re.search(
                r"^-?\s*(?:CRM\b|Deal\b|Продукты\s*[:=])|/crm/deal\b", line, re.I)):
            rules[number] = (line, negative, parsed, errors)
        for key, values in parsed.items():
            source["excluded_" + key if negative else key].update(values)
    return source


class InvalidDealReferences(ValueError):
    def __init__(self, errors):
        self.errors = errors
        first = errors[0]
        super().__init__(f'Расчёт исключений остановлен. {first["topic"]}, строка {first["line"]}: '
                         f'{first["message"]} Проверьте раздел «Контроль изменений CRM».')


def plan_topics(items):
    directions = {item["id"]: item["name"] for item in items if item["kind"] == "direction"}
    return [{**item, "direction_name": directions.get(item["direction_id"], "")}
            for item in items if item["kind"] == "topic"]


def reference_graph(topics, sources):
    labels = {}
    index = {}
    by_direction = {}
    for topic in topics:
        key = topic["id"]
        direction, name = topic.get("direction_name"), topic["name"]
        labels[key] = f"{direction}.{name}" if direction and name else name or "Новая тема"
        if direction and name:
            index.setdefault(reference_key(labels[key]), []).append(key)
            by_direction.setdefault(reference_key(direction), {})[key] = reference_key(name)

    errors = []
    edges = {key: {} for key in sources}

    def problem(key, line, message):
        errors.append({"id": key, "topic": labels[key], "line": line, "message": message})

    for key, source in sources.items():
        for line, text in source["references"]:
            name = reference_key(text)
            if not all(name.partition(".")):
                problem(key, line, "Укажите ссылку в формате «- Deal: Направление.Тема».")
                continue
            if "*" in name:
                direction, mask = deal_mask_parts(name, by_direction)
                matches = [target for target, title in by_direction.get(direction, {}).items()
                           if matches_name(title, mask)]
            else:
                matches = index.get(name, [])
            if not matches:
                problem(key, line, f'Не найдено дело «{text}». Проверьте названия направления и темы.')
            elif "*" not in name and len(matches) > 1:
                problem(key, line, f'Ссылка «{text}» неоднозначна: найдено дел: {len(matches)}.')
            else:
                for target in matches:
                    edges[key].setdefault(target, []).append(line)
    return labels, edges, errors


def resolve_references(topics, sources):
    """Validate the entire plan before selecting any CRM data. Visit dependencies first."""
    labels, edges, errors = reference_graph(topics, sources)

    # An explicit stack also handles chains longer than Python's recursion limit.
    ordered = []
    done = set()
    for root in edges:
        if root in done:
            continue
        stack = [(root, iter(edges[root]))]
        active = {root: 0}
        while stack:
            key, children = stack[-1]
            child = next(children, None)
            if child is None:
                stack.pop()
                del active[key]
                done.add(key)
                ordered.append(key)
            elif child in active:
                path = [labels[node] for node, _ in stack[active[child]:]]
                errors.append({"id": key, "topic": labels[key], "line": edges[key][child][0],
                               "message": "Петля: " + " → ".join([*path, labels[child]])})
            elif child not in done:
                active[child] = len(stack)
                stack.append((child, iter(edges[child])))
    if errors:
        raise InvalidDealReferences(errors)
    return edges, ordered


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


def matches_name(value, pattern):
    value = value.strip().casefold()
    pattern = pattern.casefold()
    if "*" not in pattern:
        return value == pattern
    # Only '*' is special in CRM notes, not glob character classes or '?'.
    return fnmatchcase(value, pattern.replace("[", "[[]").replace("?", "[?]"))


def products_index(items):
    index = {}
    for item_id, item in items.items():
        for product in item["product_labels"] or [""]:
            index.setdefault(product.casefold(), set()).add(item_id)
    return index


def matching_ids(by_name, patterns):
    ids = set()
    for pattern in patterns:
        if "*" not in pattern:
            ids.update(by_name.get(pattern.casefold(), ()))
        else:
            for name, matches in by_name.items():
                if matches_name(name, pattern):
                    ids.update(matches)
    return ids


def pipeline_deals(selectors, deals, stage_catalog):
    matched, errors = {}, {}
    if not selectors:
        return matched, errors
    categories, stages, stage_deals = {}, {}, {}
    for deal_id, item in deals.items():
        category = item.get("category_id") or 0
        name = item.get("category_name") or ("Общая воронка" if not category else "")
        if name or category not in categories:
            categories[category] = name
        stage_id = item.get("stage_id")
        stages.setdefault(category, {})[stage_id] = item.get("stage_name") or ""
        stage_deals.setdefault((category, stage_id), set()).add(deal_id)
    for category, names in stages.items():
        names.update({key: entry["name"] for key, entry in stage_catalog.get(str(category), {}).items()
                      if entry.get("name")})

    for selector in selectors:
        pipeline, stage, comparison = selector
        category_ids = {key for key, name in categories.items() if matches_name(name, pipeline)}
        if not category_ids or ("*" not in pipeline and len(category_ids) != 1):
            errors[selector] = f'Воронка «{pipeline}» не найдена в срезе или ее название неоднозначно'
            continue
        found, has_boundary = set(), False
        for category in sorted(category_ids):
            names = stages[category]
            catalog = stage_catalog.get(str(category), {})
            if comparison != "=" and not catalog:
                errors[selector] = "В срезе нет порядка стадий. Получите новый срез сделок или используйте «=»."
                break
            candidates = [key for key, name in names.items() if matches_name(name, stage)]
            if not candidates:
                continue
            if "*" not in stage and len(candidates) != 1:
                errors[selector] = f'Стадия «{stage}» неоднозначна в воронке «{categories[category]}»'
                break
            has_boundary = True
            if comparison != "=":
                # SORT numbers are local to the pipeline. Never compare across pipelines.
                boundary = catalog.get(candidates[0], {}).get("sort")
                if boundary is None or any(catalog.get(s, {}).get("sort") is None for s in names
                                           if (category, s) in stage_deals):
                    errors[selector] = f'В срезе неполный порядок стадий воронки «{categories[category]}».'
                    break
                compare = STAGE_COMPARISONS[comparison]
                candidates = [s for s in names if (category, s) in stage_deals and compare(catalog[s]["sort"], boundary)]
            for stage_id in candidates:
                found.update(stage_deals.get((category, stage_id), ()))
        if selector in errors:
            continue
        if has_boundary:
            matched[selector] = found
        else:
            location = f' в воронке «{pipeline}»' if pipeline != "*" else ""
            errors[selector] = f'В срезе нет стадии «{stage}»{location}'
    return matched, errors


def stage_groups(snapshots):
    groups = {key: set() for key in ("P", "S", "F")}
    unknown = set()
    for deal_id, item in snapshots.deals.items():
        stages = snapshots.stage_catalog.get(str(item.get("category_id") or 0), {})
        semantic = stages.get(item.get("stage_id"), {}).get("semantics")
        groups.get(normalizeBitrixDealStageGroup(semantic), unknown).add(deal_id)
    groups["PS"] = groups["P"] | groups["S"]
    return groups, unknown


def invoice_scope(snapshots, year):
    # Presence is independent of the year used for the monetary calculation.
    with_invoices = {item["deal_id"] for item in snapshots.invoices.values() if item.get("deal_id")}
    invoices = {key: item for key, item in snapshots.invoices.items()
                if str(item.get("begin_date"))[:4] == str(year)}
    return invoices, with_invoices


def rule_selections(rules, snapshots, invoices, with_invoices):
    """Resolve each distinct rule once. Keep whole deals separate from individual invoices."""
    if not rules:
        return {}
    deals = snapshots.deals
    groups, unknown = stage_groups(snapshots)
    if not snapshots.stage_catalog or (deals and len(unknown) == len(deals)):
        return {key: (set(), set(), [MISSING_GROUP]) for key in rules}
    by_product = products_index(invoices) if any(r.product for r, _ in rules) else {}
    deals_by_product = products_index(deals) if any(r.product and (neg or r.invoices == "without") for r, neg in rules) else {}
    by_pipeline, pipeline_errors = pipeline_deals({r.pipeline for r, _ in rules if r.pipeline}, deals,
                                                 snapshots.stage_catalog)
    by_company = {}
    if any(r.company for r, _ in rules):
        for deal_id, deal in deals.items():
            name = (deal.get("company_name") or "").strip()
            if name:
                by_company.setdefault(name.casefold(), set()).add(deal_id)
    results = {}
    for rule, negative in rules:
        whole, selected, problems = set(), set(), []
        results[rule, negative] = whole, selected, problems
        if rule.pipeline in pipeline_errors:
            problems.append(pipeline_errors[rule.pipeline])
            continue
        scope = by_pipeline[rule.pipeline].copy() if rule.pipeline else set(deals)
        if rule.company:
            scope.intersection_update(matching_ids(by_company, [rule.company]))
        if rule.invoices == "with":
            scope.intersection_update(with_invoices)
        elif rule.invoices == "without":
            scope.difference_update(with_invoices)
        allowed = groups[rule.group or "P"]
        if not rule.product:
            if not scope.isdisjoint(unknown):
                problems.append(MISSING_GROUP)
                continue
            whole.update(scope & allowed)
            continue

        # A product rule normally selects invoices. For deals with no invoices
        # the only available product is the one recorded on the deal itself.
        if negative or rule.invoices == "without":
            whole.update(scope & matching_ids(deals_by_product, [rule.product]))
        if rule.invoices != "without":
            keep_unlinked = not (rule.group or rule.pipeline or rule.company) and rule.invoices == "any"
            for invoice_id in matching_ids(by_product, [rule.product]):
                parent = invoices[invoice_id].get("deal_id")
                if parent and parent not in deals:
                    problems.append(f"В срезе нет сделки №{parent} для проверки группы стадий.")
                elif not parent and keep_unlinked:
                    selected.add(invoice_id)
                elif parent in scope:
                    if parent in unknown:
                        problems.append(MISSING_GROUP)
                        break
                    if parent in allowed:
                        selected.add(invoice_id)
        if not whole.isdisjoint(unknown):
            problems.append(MISSING_GROUP)
        whole.intersection_update(allowed)
    return results


def deal_owners(topic_deals):
    owners = {}
    for topic_id, deal_ids in topic_deals.items():
        for deal_id in deal_ids:
            owners.setdefault(deal_id, set()).add(topic_id)
    return owners


def deal_order(title, deal_id):
    name = (title or "").strip().casefold().replace("ё", "е")
    return not name, name, deal_id


def sorted_deal_ids(ids, titles):
    return sorted(ids, key=lambda i: deal_order(titles.get(i), i))


def duplicate_topic_pairs(topics, topic_deals, portal, titles):
    by_id = {topic["id"]: topic for topic in topics}
    pairs = {}
    for deal_id, topic_ids in deal_owners(topic_deals).items():
        for pair in combinations(sorted(topic_ids), 2):
            pairs.setdefault(pair, set()).add(deal_id)
    return [{"topics": [{key: by_id[topic_id][key] for key in ("id", "name", "direction_id")} for topic_id in pair],
             "deals": [{"id": deal_id, "url": f"{portal.rstrip('/')}/crm/deal/details/{deal_id}/"}
                       for deal_id in sorted_deal_ids(deal_ids, titles)]}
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
    for deal_id in sorted_deal_ids(ids, titles):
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


def select_topic_deals(snapshots, sources, references, order, needed, invoices, with_invoices, *, other_deals=()):
    deals = snapshots.deals
    by_deal = {}
    for invoice_id, item in invoices.items():
        if item.get("deal_id"):
            by_deal.setdefault(item["deal_id"], set()).add(invoice_id)
    rules = {(rule, negative) for key in needed for negative, field in ((False, "filters"), (True, "excluded_filters"))
             for rule in sources[key][field]}
    selections = rule_selections(rules, snapshots, invoices, with_invoices)
    deal_products_known = not deals or any(item["product_labels"] is not None for item in deals.values())
    invoice_products_known = not invoices or any(item["product_labels"] is not None for item in snapshots.invoices.values())

    requested_deals, topic_invoices, topic_deals = set(), {}, {}
    for topic_id in order:
        source = sources[topic_id]
        if topic_id not in needed or not has_included_source(source):
            continue
        problems = source["problems"]
        names = source["excluded_products"]
        filters = source["filters"] | source["excluded_filters"]
        if not deal_products_known and (names or any(r.product and r.invoices == "without" for r in filters)):
            problems.append("В срезе сделок нет данных о продуктах. Отбор не проверен.")
        if not invoice_products_known and any(r.product and r.invoices != "without" for r in filters):
            problems.append("В срезе счетов нет данных о продуктах. Отбор не проверен.")
        requested, excluded = source["deal_ids"].copy(), source["excluded_deal_ids"].copy()
        selected, excluded_invoices = set(), set()
        for negative, field, target_deals, target_invoices in (
            (False, "filters", requested, selected), (True, "excluded_filters", excluded, excluded_invoices)
        ):
            for rule in source[field]:
                ids, items, errors = selections[rule, negative]
                target_deals.update(ids)
                target_invoices.update(items)
                problems.extend(error for error in errors if error not in problems)
        for target, lines in references[topic_id].items():
            if sources[target]["problems"]:
                problems.append(f"Строка №{lines[0]}: отбор сделок указанного дела неполный.")
            excluded.update(topic_deals.get(target, ()))
        requested.difference_update(excluded)
        # A direct link present only on the opposite side is an entry/exit, not an invalid ID.
        if other_deals:
            requested.difference_update((requested - deals.keys()).intersection(other_deals))
        problems.extend(f"Сделка №{key} не найдена в срезе" for key in sorted(requested - deals.keys()))
        selected.update(set().union(*(by_deal.get(key, set()) for key in requested & deals.keys())))
        selected.difference_update(excluded_invoices)
        selected = {i for i in selected if invoices[i].get("deal_id") not in excluded}
        parents = {invoices[i]["deal_id"] for i in selected if invoices[i].get("deal_id")}
        if names and parents - deals.keys():
            problems.append("Не удалось проверить продукты некоторых сделок по счетам.")
        if source["excluded_companies"] and parents - deals.keys():
            problems.append("Не удалось проверить компании некоторых сделок по счетам.")
        # Do not bring back a deal whose year invoices were all excluded.
        requested.difference_update((requested & by_deal.keys()) - parents)
        requested_deals.update(requested)
        topic_invoices[topic_id] = selected
        topic_deals[topic_id] = requested | parents
    return topic_deals, topic_invoices, requested_deals


def deal_values(item):
    if not item:
        return None

    def label(key):
        return str(item.get(f"{key}_name") or item.get(f"{key}_id") or "").strip()

    raw = item.get("opportunity")
    amount = None
    if raw not in (None, ""):
        try:
            # Match Math.round in the Bitrix snapshot comparison, including negative ties.
            amount = int((Decimal(str(raw)) + Decimal("0.5")).to_integral_value(rounding=ROUND_FLOOR))
        except (InvalidOperation, ValueError, OverflowError):
            amount = str(raw)
    return {"title": (item.get("title") or "").strip(), "stage": label("stage"),
            "responsible": label("assigned_by"), "opportunity": amount,
            "company": label("company"), "category": label("category"),
            "products": ", ".join(sorted(item.get("product_labels") or []))}


def invoice_values(item):
    if not item:
        return None
    fields = ("title", "amount_without_vat", "opportunity", "amount_includes_vat", "currency_id",
              "pipeline_stage_invoice", "kot_products", "products", "energy_products")
    values = {key: item.get(key) if item.get(key) != "" else None for key in fields}
    for key in ("begin_date", "close_date"):
        values[key] = str(item[key])[:10] if item.get(key) else None
    for key in ("status", "assigned_by", "company"):
        values[key] = item.get(f"{key}_name") or item.get(f"{key}_id") or None
    return values


def plan_invoice_changes(current, baseline, deal_ids, year, portal):
    if not baseline.invoice_date or baseline.invoice_date == current.invoice_date:
        return {}
    # Match IDs across both full snapshots before filtering dates, to keep moves across year boundaries.
    grouped = {}
    changed = set()
    for key in baseline.invoices.keys() | current.invoices.keys():
        old, new = baseline.invoices.get(key), current.invoices.get(key)
        parents = {item.get("deal_id") for item in (old, new)
                   if item and str(item.get("begin_date"))[:4] == str(year)}
        for deal_id in parents & deal_ids:
            before = invoice_values(old) if old and old.get("deal_id") == deal_id else None
            after = invoice_values(new) if new and new.get("deal_id") == deal_id else None
            if before != after:
                changed.add(deal_id)
            grouped.setdefault(deal_id, []).append({
                "id": key, "url": f"{portal.rstrip('/')}/crm/type/31/details/{key}/",
                "before": before, "after": after, "changed": before != after,
            })
    return {key: sorted(grouped[key], key=lambda row: (not row["changed"], -row["id"])) for key in changed}


def compare_plan_deals(current, baseline, warning, topic_deals, sources, references, order, year, portal):
    result = {"before": baseline.deal_date if baseline else None, "after": current.deal_date,
              "invoice_before": baseline.invoice_date if baseline else None, "invoice_after": current.invoice_date,
              "warnings": [warning] if warning else [], "rows": []}
    if not baseline or baseline.dates == current.dates:
        return result
    owners = deal_owners(topic_deals)
    previous = {}
    if baseline.invoice_date:
        # Reapply the same plan rules, so a change of stage can take a deal out of every topic.
        selected, _, _ = select_topic_deals(baseline, sources, references, order, set(sources),
                                            *invoice_scope(baseline, year))
        previous = deal_owners(selected)
        if any(MISSING_GROUP in sources[key]["problems"] for key in selected):
            result["warnings"].append("В старом срезе не хватает данных о группах стадий. Часть сделок могла не попасть в отбор.")
        elif any(sources[key]["problems"] for key in selected):
            result["warnings"].append("На дату сравнения не все правила дел удалось проверить. Список может быть неполным.")
    else:
        result["warnings"].append("На дату сравнения нет среза счетов. Показаны сделки из действующего отбора плана.")
    deal_ids = owners.keys() | previous.keys()
    invoices = plan_invoice_changes(current, baseline, deal_ids, year, portal)
    for key in deal_ids:
        before, after = deal_values(baseline.deals.get(key)), deal_values(current.deals.get(key))
        if before == after and (key not in invoices or not before):
            continue
        result["rows"].append({"id": key, "url": f"{portal.rstrip('/')}/crm/deal/details/{key}/",
                               "before": before, "after": after,
                               "invoices": invoices.get(key, []),
                               "topic_ids": sorted(owners.get(key, set()) | previous.get(key, set()))})
    result["rows"].sort(key=lambda row: deal_order((row["after"] or row["before"]).get("title"), row["id"]))
    return result


def reconcile(topics, year, portal, as_of, *, include_deal_details=False, check_coverage=False,
              include_companies=False, selected_topics=None, compare_deals=False, comparison_date=None,
              snapshots=None, other_deals=()):
    sources = {topic["id"]: topic_sources(topic, portal) for topic in topics}
    references, order = resolve_references(topics, sources)
    # Preview and direction export need the referenced topics, not the rest of the report.
    visible = set(sources) if selected_topics is None else set(selected_topics)
    needed = visible.copy()
    for key in reversed(order):
        if key in needed:
            needed.update(references[key])
    linked = [topic for topic in topics if topic["id"] in visible and has_included_source(sources[topic["id"]])]
    report = {"rows": [], "duplicate_pairs": [], "checked_topics": len(linked), "skipped_topics": len(topics) - len(linked),
              "checked_at": datetime.now(UTC).isoformat(), "year": year, "as_of": as_of, "snapshot_dates": None}
    if not linked and not check_coverage:
        return report
    if compare_deals:
        snapshots, baseline, warning = store.read_crm_comparison(as_of, comparison_date)
        old_sources = {key: {**source, "problems": source["problems"].copy()} for key, source in sources.items()}
    elif snapshots is None:
        snapshots = store.read_crm_snapshots(as_of)
    report["snapshot_dates"] = snapshots.dates
    deals = snapshots.deals
    include_deal_details = include_deal_details or check_coverage
    invoices, with_invoices = invoice_scope(snapshots, year)
    topic_deals, topic_invoices, requested_deals = select_topic_deals(
        snapshots, sources, references, order, needed, invoices, with_invoices, other_deals=other_deals)
    if compare_deals:
        comparison = compare_plan_deals(snapshots, baseline, warning, topic_deals, old_sources, references, order, year, portal)
        if baseline and any(sources[key]["problems"] for key in topic_deals):
            comparison["warnings"].append("Отбор сделок плана неполный. Проверьте ошибки в контроле изменений CRM.")
        report["deal_changes"] = comparison
    titles = {deal_id: item.get("title") for deal_id, item in deals.items()}
    report["duplicate_pairs"] = duplicate_topic_pairs(linked, {key: ids for key, ids in topic_deals.items()
                                                               if key in visible}, portal, titles)

    fallback_amounts, fallback_errors, fallback_details = {}, {}, {}
    for deal_id in (requested_deals & deals.keys()) - with_invoices:
        item = deals[deal_id]
        try:
            amount = crm_amount(item.get("opportunity"), item.get("currency_id"), "Сумма", "сделки")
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
        detail = {"id": invoice_id, "deal_id": item.get("deal_id") or None, "date": str(item["begin_date"]),
                  "amount_without_vat_rub": None}
        if include_deal_details:
            detail["title"] = item.get("title") or f"Счет №{invoice_id}"
            detail["url"] = f"{portal.rstrip('/')}/crm/type/31/details/{invoice_id}/"
        try:
            amount = net_amount(item.get("amount_without_vat"), item.get("currency_id"))
            amounts[invoice_id] = amount
            detail["amount_without_vat_rub"] = str(amount)
        except ValueError as exc:
            errors[invoice_id] = f"Счет №{invoice_id}: {exc}"
        invoice_details[invoice_id] = detail
    for topic in linked:
        ids = topic_deals[topic["id"]]
        selected = topic_invoices[topic["id"]]
        problems = list(sources[topic["id"]]["problems"])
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
                               "fallback_deals": [fallback_details[i] for i in sorted_deal_ids(ids & fallback_details.keys(), titles)],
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
                    deal = deals.get(detail["id"], {})
                    company_id = deal.get("company_id")
                    detail["customer"] = deal.get("company_name") or (f"Компания №{company_id}" if company_id else None)
            if any(not titles.get(deal_id) for deal_id in ids):
                row["problems"].append("В срезе нет названий некоторых сделок.")
        report["rows"].append(row)
    if check_coverage:
        coverage = report["coverage"] = {"deals": [], "problems": [], "total_rub": None}
        if any(sources[key]["problems"] for key in topic_deals):
            coverage["problems"].append("Отбор по части тем неполный. Проверьте правила CRM и доступные данные срезов.")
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
        coverage["total_rub"] = str(sum((Decimal(deal["amount_rub"]) for deal in coverage["deals"]), Decimal(0)))
    return report


def check_model(data, portal, *, compare_deals=False, comparison_date=None):
    # Coverage is model-wide; confidence and "Нет CRM" only filter the existing variance/overlap checks.
    topics = plan_topics(data["items"])
    decisions = data.get("decision_check") or check_decisions(data["items"])
    visible = {event["id"] for direction in data["directions"] for event in direction["events"]
               if event["kind"] == "topic"}
    try:
        options = {"compare_deals": True, "comparison_date": comparison_date} if compare_deals else {}
        report = reconcile(topics, data["year"], portal, data["as_of"], check_coverage=True, **options)
    except InvalidDealReferences as exc:
        return {"year": data["year"], "as_of": data["as_of"], "reference_errors": exc.errors,
                "decision_check": decisions,
                "rows": [], "duplicate_pairs": [], "coverage": None, "snapshot_dates": None}
    report["rows"] = [row for row in report["rows"] if row["id"] in visible]
    if "deal_changes" in report:
        changes = report["deal_changes"]
        for row in changes["rows"]:
            row["topic_ids"] = [key for key in row["topic_ids"] if key in visible]
        changes["rows"] = [row for row in changes["rows"] if row["topic_ids"]]
    report["decision_check"] = decisions
    report["duplicate_pairs"] = [pair for pair in report["duplicate_pairs"]
                                 if all(topic["id"] in visible for topic in pair["topics"])]
    report["checked_topics"] = len(report["rows"])
    report["skipped_topics"] = len(visible) - len(report["rows"])
    return report


def direction_deals(items, year, as_of, portal, *, direction_id=None):
    topics = plan_topics(items)
    selected = {t["id"] for t in topics if direction_id is None or t["direction_id"] == direction_id}
    report = reconcile(topics, year, portal, as_of, include_deal_details=True, include_companies=True,
                       selected_topics=selected)
    for row in report["rows"]:
        row["deals"] = [deal for deal in row["deals"] if deal["amount"] not in (None, 0)]
        # Sum the exported deals in rubles, not the rounded cells or the separate unlinked invoices.
        total = sum((Decimal(deal["amount_rub"]) for deal in row["deals"]), Decimal(0))
        row["deal_total"] = total / 1_000_000 if row["deals"] or not row["problems"] else None
    return {row["id"]: row for row in report["rows"]}, report["snapshot_dates"]


def draft_topics(note, url, items, topic_id, name, direction_id):
    key = topic_id or "preview"
    saved = next((item for item in items if item["kind"] == "topic" and item["id"] == key), {})
    draft = {"kind": "topic", "id": key, "amount": saved.get("amount", "0"), "note": note, "url": url,
             "name": name.strip() if name is not None else saved.get("name", ""),
             "direction_id": direction_id if direction_id is not None else saved.get("direction_id", "")}
    topics = plan_topics([item for item in items if item["id"] != key] + [draft])
    return key, topics


def draft_reference_checks(key, topics, source):
    # Find all paths back to the draft, so a cycle is marked on the edited line,
    # regardless of which edge the full reconciliation visits last.
    sources = {topic["id"]: {"references": [(n, ref) for n, _, _, ref in source_lines(topic) if ref is not None]}
               for topic in topics if topic["id"] != key}
    sources[key] = source
    labels, edges, errors = reference_graph(topics, sources)
    problems = {error["line"]: error["message"] for error in errors if error["id"] == key}
    amounts = {topic["id"]: Decimal(str(topic["amount"])) for topic in topics}
    matches = {number: [] for number, _ in source["references"]}
    parents = {}
    for parent, children in edges.items():
        for child in children:
            parents.setdefault(child, []).append(parent)
    reached, pending = {key}, [key]
    while pending:
        for parent in parents.get(pending.pop(), ()):
            if parent not in reached:
                reached.add(parent)
                pending.append(parent)
    for target, lines in edges[key].items():
        for number in lines:
            matches[number].append(target)
            if target in reached:
                problems.setdefault(number, f"Петля: дело «{labels[target]}» ссылается на текущее дело.")
    rows = []
    for number, text in source["references"]:
        targets = sorted(matches[number], key=lambda target: labels[target].casefold())
        total = sum((amounts[target] for target in targets), Decimal(0))
        rows.append({"line": number, "error": problems.get(number, ""), "mask": "*" in text,
                     "matched_topics": [labels[target] for target in targets],
                     "matched_amounts": [format(amounts[target], "f") for target in targets],
                     "total_amount": format(total, "f")})
    return rows


def rule_format_error(line, parsed, problems):
    if problems:
        return re.sub(r"^Строка [^:]+: ", "", problems[0])
    if parsed.get("filters") and re.match(r"^CRM\s*:", line, re.I):
        return ""
    if re.match(r"^-?\s*Deal\b", line, re.I):
        return "Используйте «- Deal: Направление.Тема»."
    if re.match(r"^-?\s*CRM\b", line, re.I):
        return "Проверьте формат фильтра CRM."
    if not any(parsed.values()):
        return "Проверьте ссылку на сделку." if "/crm/deal" in line.lower() else "Укажите значение фильтра CRM."
    if parsed.get("products") and re.match(r"^(?:CRM\s*:\s*)?Продукты\b", line, re.I):
        value = re.split(r"Продукты\s*[:=]", line, maxsplit=1, flags=re.I)[1].strip().removesuffix(";").strip()
        if not re.fullmatch(r'"[^"]+"|«[^»]+»|[^;="«»]+', value):
            return "Используйте «CRM: Продукты = Название»."
    return ""


def validate_note(note, url, year, as_of, portal, *, items=(), topic_id=None, name=None, direction_id=None):
    """Check individual rules without calculating amounts or saving the draft."""
    key, topics = draft_topics(note, url, items, topic_id, name, direction_id)
    rules = {}
    source = topic_sources(topics[-1], portal, rules=rules)
    errors = {n: rule_format_error(line, parsed, problems) for n, (line, _, parsed, problems) in rules.items()}
    references = draft_reference_checks(key, topics, source) if source["references"] else []
    pending = [n for n in rules if not errors[n]]
    warning = ""
    if pending:
        try:
            snapshots = store.read_crm_snapshots(as_of)
        except store.SnapshotUnavailable as exc:
            warning = str(exc)
            for number in pending:
                del errors[number]
        else:
            deals = snapshots.deals
            products = products_index(snapshots.invoices) if source["products"] or source["excluded_products"] else {}
            deal_products = products_index(deals) if source["excluded_products"] or any(
                r.product and r.invoices == "without" for r in source["filters"]) else {}
            companies = {item["company_name"] for item in deals.values() if item.get("company_name")}
            filters = {(r, rules[n][1]) for n in pending for r in rules[n][2].get("filters", ())}
            invoices, with_invoices = invoice_scope(snapshots, year)
            selections = rule_selections(filters, snapshots, invoices, with_invoices)
            for number in pending:
                _, negative, parsed, _ = rules[number]
                problems = [f"Сделка №{i} не найдена в срезе." for i in sorted(parsed.get("deal_ids", set()) - deals.keys())]
                for rule in parsed.get("filters", ()):
                    problems.extend(selections[rule, negative][2])
                for company in parsed.get("companies", ()):
                    if not any(matches_name(value, company) for value in companies):
                        problems.append(f"Компания «{company}» не найдена в срезе.")
                for rule in parsed.get("filters", ()):
                    product = rule.product
                    if not product:
                        continue
                    use_deals = negative or rule.invoices == "without"
                    if rule.invoices != "without" and matching_ids(products, [product]):
                        continue
                    if use_deals and matching_ids(deal_products, [product]):
                        continue
                    if (rule.invoices != "without" and snapshots.invoices and not any(products)) or (use_deals and deals and not any(deal_products)):
                        problems.append("В срезе нет данных о продуктах для проверки.")
                    else:
                        problems.append(f"Продукт «{product}» не найден в срезе.")
                errors[number] = " ".join(problems)
    lines = [{"line": n, "error": error} for n, error in errors.items()]
    return {"lines": sorted(lines + references, key=lambda row: row["line"]), "warning": warning}


def compare_topic_deals(note, url, year, as_of, portal, *, items, topic_id, name, direction_id,
                        comparison_date, current_rules):
    current, baseline, warning = store.read_crm_comparison(as_of, comparison_date)
    if not baseline:
        raise store.SnapshotUnavailable(warning or "Нет предыдущего среза сделок.")
    before_day = comparison_date or baseline.deal_date
    if not baseline.invoice_date:
        raise store.SnapshotUnavailable(f"Нет среза счетов на {before_day} или ранее.")
    key, topics = draft_topics(note, url, items, topic_id, name, direction_id)
    old_topics = topics
    if topic_id and not current_rules:
        old_items, _ = store.read_snapshot(year, date.fromisoformat(before_day))
        old_topics = plan_topics(old_items)
    existed = any(topic["id"] == key for topic in old_topics)

    def contributions(plan, day, snapshots, other):
        if not plan:
            return {}
        report = reconcile(plan, year, portal, day, include_deal_details=True, selected_topics={key},
                           snapshots=snapshots, other_deals=other.deals)
        if not report["rows"]:
            return {}
        row = report["rows"][0]
        if row["problems"]:
            raise store.SnapshotUnavailable(f"Отбор на {day} неполный: " + "; ".join(row["problems"]))
        deals = {deal["id"]: deal for deal in row["deals"]}
        if row["unlinked_invoices"]:
            total = sum(Decimal(i["amount_without_vat_rub"]) for i in row["unlinked_invoices"])
            deals[None] = {"title": "Счета без сделки", "invoices": row["unlinked_invoices"], "amount_rub": str(total)}
        return deals

    before = contributions(old_topics if existed else [], before_day, baseline, current)
    after = contributions(topics, as_of, current, baseline)

    def amounts(old, new):
        return {"before_rub": str(old), "after_rub": str(new), "difference_rub": str(new - old)}

    rows = []
    old_total = new_total = Decimal(0)
    for deal_id in before.keys() | after.keys():
        old, new = before.get(deal_id), after.get(deal_id)
        old_value = Decimal(old["amount_rub"]) if old else Decimal(0)
        new_value = Decimal(new["amount_rub"]) if new else Decimal(0)
        old_total += old_value
        new_total += new_value
        if old and new and old_value == new_value:
            continue
        rows.append({"id": deal_id, "title": (new or old)["title"], "url": (new or old).get("url"),
                     "type": "added" if not old else "removed" if not new else "changed",
                     "before": old, "after": new, **amounts(old_value, new_value)})
    rows.sort(key=lambda row: (row["id"] is None, deal_order(row["title"], row["id"])))
    return {"before_date": before_day, "after_date": as_of, "existed": existed,
            "before_snapshots": baseline.dates, "after_snapshots": current.dates,
            "before_count": len(before.keys() - {None}), "after_count": len(after.keys() - {None}),
            "rows": rows, **amounts(old_total, new_total)}


def preview_deals(note, url, year, as_of, portal, *, items=(), topic_id=None, name=None, direction_id=None):
    key, topics = draft_topics(note, url, items, topic_id, name, direction_id)
    report = reconcile(topics, year, portal, as_of, include_deal_details=True, selected_topics={key})
    row = report["rows"][0] if report["rows"] else {}
    return {"year": year, "as_of": as_of, "snapshot_dates": report["snapshot_dates"],
            "deals": row.get("deals", []), "problems": row.get("problems", []),
            **({"copy_amount": row["copy_amount"]} if row else {}),
            "crm_amount": row.get("crm_amount", 0), "unlinked_invoice_count": row.get("unlinked_invoice_count", 0),
            "unlinked_invoices": row.get("unlinked_invoices", []),
            "unlinked_invoice_amount": row.get("unlinked_invoice_amount", 0)}
