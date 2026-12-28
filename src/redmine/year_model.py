"""Annual company model: validation, scenario totals and protected HTTP routes."""

from calendar import monthrange
from collections import Counter, defaultdict
from copy import copy
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from io import BytesIO
from itertools import accumulate
import json
from pathlib import Path
from typing import Literal
from urllib.parse import urlsplit

from fastapi import BackgroundTasks, Depends, HTTPException, Query, Request
from fastapi.responses import Response
from pydantic import BaseModel, ConfigDict, Field, StrictInt

from src.redmine.dates import getSnapshotBusinessDate
from src.redmine import year_model_store as store
from src.redmine import cost_centers, redmine_hours, year_model_crm, year_model_transfers
from src.redmine.year_model_references import NOTE_COMMENTS, NOTE_LIMITS, check_decisions, reference_key
from src.redmine.config import loadConfig
from src.redmine.user_access import CFO_ROLE
from src.redmine.year_model_teams import CALCULATED_ROLES, SIGNED_ROLES, TEAM_NAMES, TRANSFER_ROLES, default_roles, split_overhead, team_sort_key

CONFIDENCE = {"none": "Нет", "low": "Низкая", "medium": "Средняя", "high": "Высокая", "fact": "Факт"}
DEFAULT_CONFIDENCE = ["low", "medium", "high", "fact"]
KINDS = {"direction", "team", "topic", "decision"}
TEMPLATE = Path(__file__).with_name("templates") / "year_model.html"
MONTHS = ["Январь", "Февраль", "Март", "Апрель", "Май", "Июнь", "Июль", "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь"]
YEAR_COST_KEYS = ("previous_year_cost", "next_year_cost")
EXCEL_AMOUNT_FORMAT = "#,##0.00"
EXCEL_ATTENTION = "FFFF0000"
EXCEL_CONFIDENCE_ORDER = {key: rank for rank, key in enumerate(reversed(CONFIDENCE))}


def money(value, *, places=6):
    try:
        amount = Decimal(str(value).replace(" ", "").replace("\u00a0", "").replace(",", "."))
    except (InvalidOperation, ValueError):
        raise ValueError("Введите корректную сумму в млн ₽") from None
    if not amount.is_finite() or abs(amount) > Decimal("1000000000"):
        raise ValueError("Сумма должна быть конечным числом в пределах ±1 000 000 000 млн ₽")
    if amount.as_tuple().exponent < -places:
        raise ValueError(f"Допустимо не более {places} знаков после запятой")
    return amount


def event_amount(kind, value):
    # One kopeck is 0.00000001 in the model's millions of rubles.
    return money(value, places=8 if kind == "topic" else 6)


def team_costs(item):
    values = item.get("monthly_costs", [item.get("monthly_cost", 0)] * 12)
    if not isinstance(values, list) or len(values) != 12:
        raise ValueError("Укажите затраты для всех 12 месяцев")
    return [money(value) for value in values]


def team_period_costs(item, *, include_legacy=False):
    """Signed adjustments belong to this plan, outside the 12-month schedule."""
    if item.get("team_role") in TRANSFER_ROLES and not include_legacy:
        return [Decimal(0), *team_costs(item), Decimal(0)]
    previous, following = (money(item.get(key, 0)) for key in YEAR_COST_KEYS)
    return [previous, *team_costs(item), following]


def period_fields(values):
    return {"previous_year_cost": float(values[0]), "monthly_costs": [float(value) for value in values[1:-1]],
            "next_year_cost": float(values[-1])}


def boolean_value(value, label):
    if not isinstance(value, bool):
        raise ValueError(f"{label}: укажите логическое значение")
    return value


def validate_item(kind, year, data, items, old, delete):
    if kind not in KINDS:
        raise ValueError("Неизвестный тип записи")
    if delete:
        if old.get("company"):
            raise ValueError("Направление «Компания» нельзя удалить")
        if old.get("team_role"):
            raise ValueError("Обязательную строку направления нельзя удалить")
        # Older plans can still hold manual transfer adjustments. Keep the deletion safeguard.
        if kind == "direction" and any(item.get("direction_id") == old["id"]
                and (not item.get("team_role") or any(team_period_costs(item, include_legacy=True))) for item in items):
            raise ValueError("Сначала перенесите или удалите команды, темы и решения направления")
        return {key: value for key, value in {**old, "deleted": True}.items()
                if key not in {"id", "kind", "year", "revision", "recorded_at", "actor"}}
    name = str(data.get("name") or "").strip()
    name_limit = 255 if kind == "team" else 250
    if not name or len(name) > name_limit:
        raise ValueError(f"Название обязательно и должно содержать не более {name_limit} символов")
    old_note = (old or {}).get("note", "")
    if kind == "topic" and "url" not in data:
        old_note = store.merge_crm_note(old_note, (old or {}).get("url"))
    note = str(data.get("note", old_note) or "").strip()
    if kind == "topic":
        url = str(data.get("url") or "").strip()
        try:
            parts = urlsplit(url)
            valid = parts.scheme in {"https", "http"} and parts.hostname and not parts.username and not parts.password
        except ValueError:
            valid = False
        if url and (len(url) > 2000 or not valid):
            raise ValueError("Ссылка CRM должна быть полным адресом http:// или https:// без логина и пароля")
        note = store.merge_crm_note(note, url)
    note_limit = NOTE_LIMITS.get(kind, 10000)
    if len(note) > note_limit:
        label = "Комментарий" if kind in {"direction", "team"} else "Примечание"
        raise ValueError(f"{label}: не более {note_limit} символов")
    clean = {"name": name, "note": note,
             "attention": boolean_value(data.get("attention", (old or {}).get("attention", False)), "Обратить внимание")}
    if kind == "direction":
        company = bool(old and old.get("company"))
        if company and name != "Компания":
            raise ValueError("Название направления «Компания» нельзя изменить")
        if not company and name.casefold() == "компания":
            raise ValueError("Направление «Компания» создается автоматически")
        if any(item["kind"] == kind and item["id"] != (old or {}).get("id")
               and item["name"].casefold() == name.casefold() for item in items):
            raise ValueError("Направление с таким названием уже существует")
        target = money(data.get("target", 0))
        if target < 0:
            raise ValueError("Целевая выручка не может быть отрицательной")
        clean.update(target=str(target), company=company, order=(old or {}).get("order", len(items)))
        if company and "cost_totals" in old:
            clean["cost_totals"] = old["cost_totals"]
        return clean
    direction = next((item for item in items if item["kind"] == "direction"
                      and item["id"] == data.get("direction_id")), None)
    if direction is None:
        raise ValueError("Выберите существующее направление этого года")
    clean.update(direction_id=direction["id"])
    if kind in {"topic", "decision"} and (
            not old or old["name"] != name or old["direction_id"] != direction["id"]):
        key = reference_key(name)
        for item in items:
            if (item["kind"] in {"topic", "decision"} and item["id"] != (old or {}).get("id")
                    and item["direction_id"] == direction["id"] and reference_key(item["name"]) == key):
                label = "дело" if item["kind"] == "topic" else "решение"
                raise ValueError(f'В направлении «{direction["name"]}» уже есть {label} «{item["name"]}». '
                                 'Укажите другое название.')
    if kind == "team":
        role = (old or {}).get("team_role")
        if data.get("team_role") is not None and data["team_role"] != role:
            raise ValueError("Тип обязательной строки нельзя изменить")
        if role:
            if name != TEAM_NAMES[role] or direction["id"] != old["direction_id"]:
                raise ValueError("Название и направление обязательной строки нельзя изменить")
            clean["team_role"] = role
        elif data.get("center_id") or (old or {}).get("center_id"):
            clean["center_id"] = data.get("center_id") or old["center_id"]
        if any(item["kind"] == "team" and item.get("team_role") and item["id"] != (old or {}).get("id")
               and item["direction_id"] == direction["id"] and item["name"].casefold() == name.casefold() for item in items):
            raise ValueError("Такая обязательная строка уже есть в направлении")
        if role in CALCULATED_ROLES:
            if any(key in data for key in ("cost_month", "copy_forward", "monthly_cost", "monthly_costs", *YEAR_COST_KEYS)):
                raise ValueError("Сумма рассчитывается автоматически из строк «Накладные» и «АХЧ»")
            return clean
        if "cost_month" in data:
            if str(data["cost_month"]) not in {str(month) for month in range(1, 13)}:
                raise ValueError("Выберите месяц от января до декабря")
            month = int(data["cost_month"]) - 1
            copy_forward = boolean_value(data.get("copy_forward", True), "Копирование на новые месяцы")
            costs = team_costs(old or {})
            cost = money(data.get("monthly_cost", 0))
            for index in range(month, 12 if copy_forward else month + 1):
                costs[index] = cost
            costs = team_costs({"monthly_costs": costs, "team_role": role})
        elif "monthly_costs" in data or "monthly_cost" in data:
            costs = team_costs({**data, "team_role": role})
        else:
            costs = team_costs(old or {})
        clean.update(monthly_cost=str(costs[0]), monthly_costs=[str(value) for value in costs])
        if role in TRANSFER_ROLES and old.get("transfer_refs"):
            previous = team_costs(old)
            clean["transfer_refs"] = {m: key for m, key in old["transfer_refs"].items()
                                      if previous[int(m)-1] == costs[int(m)-1]}
        for key in YEAR_COST_KEYS:
            clean[key] = str(money(data.get(key, (old or {}).get(key, 0))))
    else:
        confidence = data.get("confidence")
        if confidence not in CONFIDENCE:
            raise ValueError("Выберите уверенность: нет, низкая, средняя, высокая или факт")
        try:
            expected = date.fromisoformat(str(data.get("expected_date")))
        except ValueError:
            raise ValueError("Укажите корректную ожидаемую дату") from None
        precision = data.get("date_precision", "month" if expected.day == 1 else "day")
        if precision not in {"month", "day"}:
            raise ValueError("Неизвестная точность даты")
        amount = event_amount(kind, data.get("amount", 0))
        if kind == "topic" and amount < 0:
            raise ValueError("Стоимость темы не может быть отрицательной")
        clean.update(confidence=confidence, amount=format(amount, "f"), expected_date=expected.isoformat(), date_precision=precision)
        if kind == "decision":
            clean["adjust_revenue"] = boolean_value(
                data.get("adjust_revenue", (old or {}).get("adjust_revenue", False)), "Включить в выручку")
    return clean


def allocate_team_costs(directions, teams):
    """Calculate from the selected snapshot, before any summaries or event filters."""
    periods = len(MONTHS) + len(YEAR_COST_KEYS)
    costs = {}
    recipients = []
    payroll = {}
    company_costs = [Decimal(0)] * periods
    distribution = None
    for direction in directions:
        salaries = [Decimal(0)] * len(MONTHS)
        for team in teams[direction["id"]]:
            role = team.get("team_role")
            if role == "overhead_distribution":
                distribution = team["id"]
                continue
            if role == "direction_overhead":
                recipients.append(team)
                costs[team["id"]] = [Decimal(0)] * periods
                continue
            values = team_period_costs(team)
            costs[team["id"]] = values
            if direction.get("company"):
                # All direct company teams, including both signed transfers, exactly once.
                company_costs = [a + b for a, b in zip(company_costs, values)]
            else:
                salaries = [a + b for a, b in zip(salaries, values[1:-1])]
        # Adjacent adjustments are allocated by January and full-year payroll, not by their own amounts.
        bases = [salaries[0], *salaries, sum(salaries)]
        payroll[direction["id"]] = [max(0, -int(value.scaleb(6))) for value in bases]
    if distribution:
        costs[distribution] = [-value for value in company_costs]
    percent = {team["id"]: [] for team in recipients}
    unallocated = {}
    if not recipients and any(not d.get("company") for d in directions):
        # A snapshot from before the direction rows were introduced.
        return costs, percent, unallocated
    for period, amount in enumerate(company_costs):
        weights = [payroll[team["direction_id"]][period] for team in recipients]
        total = sum(weights)
        if not total and amount and distribution:
            # Keep the expense in the financial summary, outside direction totals.
            unallocated[period] = amount
        for team, weight, share in zip(recipients, weights, split_overhead(amount, weights)):
            costs[team["id"]][period] = share
            percent[team["id"]].append(100 * weight / total if total else 0)
    return costs, percent, unallocated


def summarize(items, confidence, *, year, without_crm=False):
    """Keep full precision; round only at the presentation boundary."""
    directions = sorted([dict(item) for item in items if item["kind"] == "direction"],
                        key=lambda item: (bool(item.get("company")), item.get("order", 0), item["name"]))
    grouped = defaultdict(list)
    for item in items:
        if item["kind"] == "team":
            grouped[item["direction_id"]].append(item)
    amounts, percent, unallocated = allocate_team_costs(directions, grouped)
    zero = Decimal(0)
    for direction in directions:
        children = [item for item in items if item.get("direction_id") == direction["id"]]
        teams = []
        periods = [zero] * (len(MONTHS) + len(YEAR_COST_KEYS))
        for item in sorted(grouped[direction["id"]], key=team_sort_key):
            calculated = item.get("team_role") in CALCULATED_ROLES
            values = amounts[item["id"]]
            periods = [a + b for a, b in zip(periods, values)]
            team = {**item, "calculated": calculated, **period_fields(values),
                    "annual_cost": float(sum(values, zero))}
            if item["id"] in percent:
                shares = percent[item["id"]]
                team.update(previous_year_percent=shares[0], overhead_percent=shares[1:-1], next_year_percent=shares[-1])
            teams.append(team)
        events = sorted([{**item, "has_crm": year_model_crm.has_crm_reference(item)}
                         for item in children if item["kind"] in {"topic", "decision"}
                         and item["confidence"] in confidence], key=lambda item: (item["expected_date"], item["name"]))
        if without_crm:
            events = [event for event in events if not event["has_crm"]]
        costs = [sum(periods, zero), zero, zero]
        outside_year = [periods[0] + periods[-1], zero, zero]
        revenue = [zero, zero, zero]
        decisions = [zero, zero, zero]
        for event in events:
            bucket = {"high": 0, "fact": 0, "medium": 1, "low": 2}.get(event["confidence"])
            if bucket is None:
                continue
            amount = event_amount(event["kind"], event["amount"])
            in_year = date.fromisoformat(event["expected_date"]).year == year
            if event["kind"] == "decision":
                totals = revenue if event.get("adjust_revenue", False) else costs
                totals[bucket] += amount
                if not in_year:
                    outside_year[bucket] += amount
                # Compatibility subtotal; already included in either revenue or costs.
                decisions[bucket] += amount
            elif in_year:
                revenue[bucket] += amount
        direction.update(teams=teams, events=events, period_costs=periods,
                         summary={"target": [money(direction["target"]), zero, zero],
                                  "costs": costs, "revenue": revenue, "decisions": decisions,
                                  "outside_year": outside_year})
    company = next((direction for direction in directions if direction.get("company")), None)
    if company:
        company["unallocated_months"] = [p for p in unallocated if 1 <= p <= len(MONTHS)]
        adjacent_years = {0: year - 1, len(MONTHS) + 1: year + 1}
        company["unallocated_years"] = [adjacent_years[p] for p in unallocated if p in adjacent_years]
        company["summary"]["costs"][0] += sum(unallocated.values(), zero)
        company["summary"]["outside_year"][0] += sum((unallocated.get(p, zero) for p in adjacent_years), zero)
        # "Затраты всех команд" is strictly the sum of non-company direction totals.
        company["period_costs"] = [zero] * len(company["period_costs"])
        for direction in directions:
            if direction is company:
                continue
            for key in ("target", "costs", "revenue", "decisions", "outside_year"):
                company["summary"][key] = [a + b for a, b in zip(company["summary"][key], direction["summary"][key])]
            company["period_costs"] = [a + b for a, b in zip(company["period_costs"], direction["period_costs"])]
    for direction in directions:
        summary = direction["summary"]
        balance = revenue_total = zero
        summary["balance"] = []
        summary["revenue_total"] = []
        for index in range(3):
            balance += summary["costs"][index] + summary["revenue"][index]
            summary["balance"].append(balance)
            revenue_total += summary["revenue"][index]
            summary["revenue_total"].append(revenue_total)
        excluded = accumulate(summary.pop("outside_year"))
        summary["financial_result"] = [total - other_years for total, other_years in zip(summary["balance"], excluded)]
        direction["summary"] = {key: [float(value) for value in values] for key, values in summary.items()}
        periods = direction.pop("period_costs")
        direction.update(period_fields(periods), team_annual_cost=float(sum(periods, zero)))
    return directions


def model_date(as_of):
    as_of = as_of or getSnapshotBusinessDate()
    if not 2000 <= as_of.year <= 2100:
        raise HTTPException(422, "Дата среза должна быть в диапазоне 2000–2100 годов")
    return as_of


def query_model(year, as_of, confidence, without_crm=False):
    today = getSnapshotBusinessDate()
    year = year or today.year
    as_of = model_date(as_of or today)
    selected = DEFAULT_CONFIDENCE if confidence is None else [v for v in confidence.split(",") if v]
    if any(value not in CONFIDENCE for value in selected):
        raise HTTPException(422, "Неизвестное значение уверенности")
    items, years = store.read_snapshot(year, as_of)
    for item in items:
        item.pop("transfer_refs", None)
    return {"year": year, "as_of": as_of.isoformat(), "today": today.isoformat(), "confidence": selected,
            "next_day_at": store.cutoff_for(today).isoformat(),
            "years": sorted(set(years + [year, today.year, today.year + 1])),
            "directions": summarize(items, selected, year=year, without_crm=without_crm),
            "items": items, "plan_revision": store.plan_revision(items) if items else None,
            "without_crm": without_crm, "decision_check": check_decisions(items),
            "unit": "млн ₽"}


class TeamCosts(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(min_length=1, max_length=36)
    revision: StrictInt = Field(ge=1)
    # Previous year, January to December, next year. Null preserves a period.
    rubles: list[StrictInt | None] = Field(min_length=14, max_length=14)


class CompanyCosts(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: str = Field(min_length=1, max_length=36)
    revision: StrictInt = Field(ge=1)
    duty: StrictInt | None = Field(ge=-(10**15), le=10**15)
    bonuses: StrictInt | None = Field(ge=-(10**15), le=10**15)
    premium: StrictInt | None = Field(ge=-(10**15), le=10**15)


class TeamCostBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    owner: StrictInt
    teams: list[TeamCosts] = Field(max_length=5000)
    transfers: year_model_transfers.AllocationBatch | None = None
    company_costs: CompanyCosts | None = None


def payroll_teams(items):
    # Keep overhead out of name matching, including for previously opened forms.
    by_name = [item for item in items if item["kind"] == "team"
               and item.get("team_role") in (None, "company_achh")]
    overhead = next((item for item in items if item["kind"] == "team"
                     and item.get("team_role") == "company_overhead"), None)
    return by_name, overhead


def prepare_team_costs(year, items, batch):
    by_name, overhead = payroll_teams(items)
    counts = Counter(cost_centers.normalized(team["name"]) for team in by_name)
    teams = {team["id"]: team for team in by_name if counts[cost_centers.normalized(team["name"])] == 1}
    if overhead:
        teams[overhead["id"]] = overhead
    changes = []
    for edit in batch:
        team = teams.pop(edit.id, None)
        if not team or team["revision"] != edit.revision:
            raise FileExistsError("Состав или затраты команд изменились. Проверьте совпадения заново.")
        previous = team_period_costs(team)
        costs = [old if amount is None else Decimal(amount).scaleb(-6)
                 for amount, old in zip(edit.rubles, previous)]
        if costs == previous:
            continue
        data = {"name": team["name"], "direction_id": team["direction_id"],
                "previous_year_cost": costs[0], "monthly_costs": costs[1:-1], "next_year_cost": costs[-1]}
        changes.append((team, validate_item("team", year, data, items, team, False)))
    return changes


class WritePayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    year: int = Field(ge=2000, le=2100)
    kind: str
    data: dict
    revision: int | None = Field(default=None, ge=1)


class ImportItem(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key: str = Field(min_length=1, max_length=250)
    kind: str
    direction_key: str | None = None
    data: dict


class ImportPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    year: int = Field(ge=2000, le=2100)
    items: list[ImportItem] = Field(max_length=1000)
    company: dict | None = None


class CenterName(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=255, pattern=r"^[^\x00-\x1f]+$")
    expected_name: str | None = None


class ProjectCenter(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    project: str = Field(min_length=1, max_length=255, pattern=r"^[^\x00-\x1f]+$")
    product: str | None = Field(None, min_length=1, max_length=255, pattern=r"^[^\x00-\x1f]+$")
    center: str | None = Field(None, min_length=1, max_length=255, pattern=r"^[^\x00-\x1f]+$")
    center_id: str | None = Field(None, min_length=1, max_length=36)


class CenterBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[ProjectCenter] = Field(min_length=1, max_length=5000)
    only_unassigned: bool = False
    create_missing: bool = False
    expected_center_id: str | None = Field(None, min_length=1, max_length=36)


class SavePlanPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    year: int = Field(ge=2000, le=2100)
    as_of: date
    target_year: int = Field(ge=2000, le=2100)
    kinds: set[str] = Field(min_length=1)
    shift_dates: bool = True
    skip_deals: bool = True
    transfer_costs: bool = False
    transfer_targets: bool = False


class PlanDeletion(BaseModel):
    model_config = ConfigDict(extra="forbid")
    confirm_year: StrictInt = Field(ge=2000, le=2100)
    revision: str = Field(pattern="^[0-9a-f]{64}$")


class CopyPlanPayload(SavePlanPayload):
    replace: PlanDeletion | None = None


def plan_for_transfer(items, options):
    if not options.kinds <= KINDS:
        raise ValueError("Неизвестный тип записи плана")
    children = [item for item in items if item["kind"] != "direction" and item["kind"] in options.kinds]
    required = {item["direction_id"] for item in children}
    include_directions = "direction" in options.kinds
    directions = sorted((item for item in items if item["kind"] == "direction"
                         and (include_directions or item["id"] in required)),
                        key=lambda item: (item.get("order", 0), item["name"]))
    if not directions:
        raise ValueError("В выбранных разделах нет записей для переноса.")
    records, keys = [], {}
    company = None
    # A same-year JSON export can be used to restore a historical plan.
    same_year = options.target_year == options.year
    for index, direction in enumerate(directions):
        data = {"name": direction["name"]}
        if include_directions:
            data.update(note=direction.get("note", ""), attention=direction.get("attention", False))
            if same_year or options.transfer_targets:
                data["target"] = direction["target"]
        if direction.get("company"):
            keys[direction["id"]] = "company"
            company = data
        else:
            key = keys[direction["id"]] = f"direction-{index}"
            records.append({"key": key, "kind": "direction", "data": data})
    delta = options.target_year - options.year if options.shift_dates else 0
    include_costs = same_year or options.transfer_costs
    for index, item in enumerate(children):
        kind = item["kind"]
        fields = ("name", "note", "attention")
        if kind == "team":
            fields += ("team_role", "center_id")
            if include_costs:
                fields += ("monthly_costs", "monthly_cost", *YEAR_COST_KEYS)
        else:
            fields += ("amount", "confidence", "expected_date", "date_precision", "adjust_revenue")
        data = {field: item[field] for field in fields if field in item}
        if options.skip_deals and kind == "topic" and data.get("note"):
            data["note"] = year_model_crm.comment_deal_links(data["note"])
            if len(data["note"]) > NOTE_LIMITS[kind]:
                raise ValueError(f'После комментирования сделок примечание дела «{item["name"]}» слишком длинное. '
                                 'Сократите его или снимите флажок «Не переносить сделки».')
        if delta and kind in {"topic", "decision"}:
            original = date.fromisoformat(item["expected_date"])
            year = original.year + delta
            day = min(original.day, monthrange(year, original.month)[1])
            data["expected_date"] = original.replace(year=year, day=day).isoformat()
        records.append({"key": f"item-{index}", "kind": kind, "direction_key": keys[item["direction_id"]],
                        "data": data})
    return {"year": options.target_year, "items": records, "company": company}


def import_plan(payload, actor, *, replace_revision=None):
    if not payload.items and not payload.company:
        raise ValueError("Нет записей для загрузки.")

    def validate(kind, data, current, old):
        if kind == "team" and data.get("team_role") is not None:
            # Validate built-ins like edits of their default rows, including signed transfers.
            parent = next((item for item in current if item["id"] == data["direction_id"]
                           and item["kind"] == "direction"), None)
            role = data["team_role"]
            if not parent or role not in default_roles(parent):
                raise ValueError("Обязательная команда не соответствует направлению.")
            if any(item.get("direction_id") == parent["id"] and item.get("team_role") == role for item in current):
                raise ValueError("Обязательная команда указана дважды.")
            old = {"team_role": role, "direction_id": parent["id"]}
        return validate_item(kind, payload.year, data, current, old, False)

    return store.import_initial(payload.year, [item.model_dump() for item in payload.items], actor, validate,
                                company=payload.company, replace_revision=replace_revision)


class ViewSettingsPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    selected_year: int | None = Field(default=None, ge=2000, le=2100)
    direction_id: str | None = Field(default=None, min_length=1, max_length=36)
    collapsed: bool | None = None
    deviation_percent: Decimal | None = Field(default=None, ge=0, le=1000000, max_digits=13, decimal_places=6)


class CrmDealPreviewPayload(BaseModel):
    model_config = ConfigDict(extra="forbid")
    year: int = Field(ge=2000, le=2100)
    as_of: date | None = None
    topic_id: str | None = Field(default=None, max_length=36)
    direction_id: str | None = Field(default=None, max_length=36)
    name: str | None = Field(default=None, max_length=250)
    note: str = Field(default="", max_length=12001)
    url: str = Field(default="", max_length=2000)


class CrmDealComparisonPayload(CrmDealPreviewPayload):
    comparison_date: date | None = None
    current_rules: bool = True


def excel_event_order(item):
    if item["kind"] == "decision":
        return (1,)
    name = item["name"].casefold().replace("ё", "е")
    return 0, EXCEL_CONFIDENCE_ORDER[item["confidence"]], name


def excel_todos(note):
    todos = []
    for match in NOTE_COMMENTS.finditer(note or ""):
        if not match["todo"]:
            continue
        text = note[match.end("todo"):match.end()].strip()
        if text:
            todos.append(text)
    return "\n".join(todos) or None


def highlight_excel_event(amount_cell, todo_cell=None):
    font = copy(amount_cell.font)
    font.color = EXCEL_ATTENTION
    amount_cell.font = font
    if todo_cell is not None and todo_cell.value:
        todo_cell.font = font


def excel_response(book, filename):
    from openpyxl.styles import Border, Side

    edge = Side(style="thin", color="FF9AABB8")
    grid = Border(top=edge, bottom=edge, left=edge, right=edge)
    for sheet in book:
        for row in sheet:
            for cell in row:
                cell.border = grid
    stream = BytesIO()
    book.save(stream)
    return Response(stream.getvalue(), media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-Disposition": f'attachment; filename="{filename}.xlsx"', "Cache-Control": "no-store"})


def direction_workbook(direction, year, as_of, rows, snapshot_dates):
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill

    book = Workbook()
    sheet = book.active
    sheet.title = "Дела и решения"
    sheet.freeze_panes = "C3"
    sheet.sheet_properties.outlinePr.summaryBelow = False
    sheet.merge_cells("A1:K1")
    sheet["A1"] = f"{direction['name']} · план на {year} год · на {as_of} · суммы в млн ₽"
    if snapshot_dates:
        sheet["A1"].value += f" · Срез сделок: {snapshot_dates['deals']} · Срез счетов: {snapshot_dates['invoices']}"
    sheet["A1"].data_type = "s"
    sheet["A1"].font = Font(bold=True, size=14, color="24475E")
    sheet.row_dimensions[1].height = 28
    sheet.append(["Тип", "Название", "План, млн ₽", "TODO", "CRM, млн ₽", "ID сделки", "Заказчик", "Уверенность",
                  "Ожидаемая дата", "Примечание", "Уточнение"])
    widths = {"Тип": len("Решение") + 2, "Название": 83.2, "TODO": 32,
              "Заказчик": 18, "Примечание": 52, "Уточнение": 22}
    for cell in sheet[2]:
        sheet.column_dimensions[cell.column_letter].width = widths.get(cell.value, len(cell.value) + 2)
        cell.fill = PatternFill("solid", fgColor="375D77")
        cell.font = Font(bold=True, color="FFFFFF")
        if cell.value == "ID сделки":
            cell.alignment = Alignment(vertical="top")

    index = 2

    def append(values, *, detail=False, link=None):
        nonlocal index
        index += 1
        if detail:
            sheet.row_dimensions[index].outlineLevel = 1
        for column, value in enumerate(values, 1):
            cell = sheet.cell(index, column, value)
            if isinstance(value, str):
                cell.data_type = "s"
            if cell.column in (3, 5):
                cell.number_format = EXCEL_AMOUNT_FORMAT
            if link and column == 6:
                cell.hyperlink = link
                cell.style = "Hyperlink"
            cell.alignment = Alignment(vertical="top", wrap_text=cell.column in (1, 2, 4, 7, 10, 11),
                                       indent=1 if detail and cell.column in (1, 2) else 0)
            if not detail:
                cell.fill = PatternFill("solid", fgColor="E4EFF5")
                cell.font = Font(bold=True, color="24475E")

    for item in sorted(direction["events"], key=excel_event_order):
        decision = item["kind"] == "decision"
        row = rows.get(item["id"])
        if decision:
            status = "Выручка" if item.get("adjust_revenue") else "Затраты"
        elif not row:
            status = "Без привязки к CRM"
        else:
            status = "; ".join(row["problems"])
            if not status and not row["deals"] and not row["unlinked_invoice_count"]:
                status = "Нет сделок с ненулевой суммой" if row["deal_count"] else "Нет сделок"
        note = item.get("note", "")
        append(["Решение" if decision else "Дело", item["name"], event_amount(item["kind"], item["amount"]),
                excel_todos(note), row["deal_total"] if row else None, None, None, CONFIDENCE[item["confidence"]],
                item["expected_date"], note, status])
        if item.get("attention"):
            highlight_excel_event(sheet.cell(index, 3), sheet.cell(index, 4))
        if not row:
            continue
        for deal in row["deals"]:
            append(["Сделка", deal["title"], None, None, deal["amount"], deal["id"], deal.get("customer"), None, None, None,
                    "Сумма сделки без счетов" if deal["uses_deal_amount"] else f'Счетов: {len(deal["invoices"])}'],
                   detail=True, link=deal["url"])
        if row["unlinked_invoice_count"]:
            append(["Счета", "Счета без сделки", None, None, row["unlinked_invoice_amount"], None], detail=True)
    return book


def register_year_model(app, require_user, has_roles, render_html):
    def access(request: Request, response: Response):
        response.headers["Cache-Control"] = "private, no-store"
        user = require_user(request)
        if not has_roles(user, ("Admin", "Finance", CFO_ROLE)):
            raise HTTPException(403, "Модель года доступна только пользователям с правами Admin, Finance или CFO")
        if request.method not in {"GET", "HEAD"}:
            origin = request.headers.get("origin")
            if origin and origin != str(request.base_url).rstrip("/"):
                raise HTTPException(403, "Недопустимый источник запроса")
        return user

    def can_delete_plan(user):
        return not user.get("must_change_password") and has_roles(user, ("Admin",))

    def check_deletion(request, user, year, confirmation):
        if not can_delete_plan(user):
            raise HTTPException(403, "Удалять и заменять планы может только администратор.")
        if request.headers.get("sec-fetch-site") == "cross-site":
            raise HTTPException(403, "Недопустимый источник запроса")
        if confirmation.confirm_year != year:
            raise HTTPException(422, "Год подтверждения не совпадает с годом удаляемого плана.")

    @app.get("/year-model")
    def page(user=Depends(access)):
        upload = '<a id="salaryUpload" class="button" href="/salaries">Загрузка з/п</a>' if has_roles(user, (CFO_ROLE,)) else ""
        delete_button = ('<button id="deletePlan" class="button" disabled>Удалить план</button>'
                         if can_delete_plan(user) else "")
        html = TEMPLATE.read_text(encoding="utf-8").replace("<!-- salary-upload -->", upload)
        response = render_html(html.replace("<!-- delete-plan -->", delete_button))
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/api/year-model", dependencies=[Depends(access)])
    def model(year: int | None = Query(None, ge=2000, le=2100), as_of: date | None = None, confidence: str | None = None, without_crm: bool = False):
        return query_model(year, as_of, confidence, without_crm)

    def can_capture_hours(user):
        return not user.get("must_change_password") and has_roles(user, ("Admin",))

    @app.get("/year-model/redmine")
    @app.get("/year-model/redmine/centers")
    def redmine_page(request: Request, user=Depends(access)):
        centers = request.url.path.endswith("/centers")
        html = TEMPLATE.with_name("redmine_hours.html").read_text(encoding="utf-8")
        if not centers and not user.get("must_change_password") and has_roles(user, (CFO_ROLE,)):
            html = html.replace("<!-- analysis -->", '<a class="button analysis-link" '
                                'href="/year-model/redmine/analysis">Анализ списаний</a>')
            html = html.replace("<!-- payroll-check -->",
                                '<button type="button" class="button" id="checkPayroll">Проверить с зарплатами</button>'
                                '<input id="payrollKey" type="file" accept=".key" hidden>')
        if not centers and can_capture_hours(user):
            html = html.replace("<!-- capture-hours -->",
                                '<button class="button primary" id="capture" disabled>Получить срез Redmine</button>'
                                '<label class="unmapped hours" title="Проверить каждую запись с начала года, в том числе старые исправления">'
                                '<input type="checkbox" id="fullCapture"> Полная сверка</label>')
        title = "Привязка проектов Redmine к центрам затрат" if centers else "Данные Redmine"
        response = render_html(html.replace("{{title}}", title)
                               .replace("{{mode}}", "centers" if centers else "hours"))
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/api/year-model/redmine", dependencies=[Depends(access)])
    def redmine_report(day: date | None = None):
        try:
            return redmine_hours.get_report(day)
        except LookupError as error:
            raise HTTPException(404, str(error)) from error

    @app.post("/api/year-model/redmine/capture", status_code=202)
    def capture_redmine_hours(request: Request, tasks: BackgroundTasks, full: bool = False, user=Depends(access)):
        if not can_capture_hours(user) or request.headers.get("sec-fetch-site") == "cross-site":
            raise HTTPException(403, "Недопустимый запрос")
        return redmine_hours.start_manual_capture(tasks, full=full)

    @app.get("/api/year-model/redmine/capture")
    def redmine_capture_status(user=Depends(access)):
        if not can_capture_hours(user):
            raise HTTPException(403, "Недопустимый запрос")
        return redmine_hours.manual_status()

    @app.get("/year-model/cost-centers")
    def cost_centers_page(user=Depends(access)):
        response = render_html(TEMPLATE.with_name("cost_centers.html").read_text(encoding="utf-8"))
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/api/year-model/cost-centers", dependencies=[Depends(access)])
    def cost_center_list():
        return {"items": store.list_cost_centers()}

    @app.get("/api/year-model/cost-centers/{center_id}/{kind}", dependencies=[Depends(access)])
    def center_links(center_id: str, kind: Literal["projects", "teams"]):
        try:
            return store.cost_center_links(center_id, kind)
        except LookupError as error:
            raise HTTPException(404, str(error)) from error

    def center_editor(request: Request, user=Depends(access)):
        if user.get("must_change_password") or request.headers.get("sec-fetch-site") == "cross-site":
            raise HTTPException(403, "Недопустимый запрос")
        return user

    def change_center(user, **kwargs):
        try:
            return store.edit_cost_center(str(user["login"]), **kwargs)
        except LookupError as error:
            raise HTTPException(404, str(error)) from error
        except FileExistsError as error:
            raise HTTPException(409, str(error)) from error
        except ValueError as error:
            raise HTTPException(422, str(error)) from error

    @app.post("/api/year-model/cost-centers")
    def create_center(payload: CenterName, user=Depends(center_editor)):
        return change_center(user, name=payload.name)

    @app.put("/api/year-model/cost-centers/{center_id}")
    def rename_center(center_id: str, payload: CenterName, user=Depends(center_editor)):
        return change_center(user, center_id=center_id, name=payload.name, expected_name=payload.expected_name)

    @app.delete("/api/year-model/cost-centers/{center_id}")
    def delete_center(center_id: str, expected_name: str | None = None, user=Depends(center_editor)):
        return change_center(user, center_id=center_id, expected_name=expected_name, delete=True)

    @app.get("/api/year-model/redmine/centers", dependencies=[Depends(access)])
    def project_centers():
        return redmine_hours.list_centers()

    @app.put("/api/year-model/redmine/centers")
    def update_project_centers(payload: CenterBatch, user=Depends(center_editor)):
        try:
            return redmine_hours.save_centers([row.model_dump() for row in payload.items],
                                              only_unassigned=payload.only_unassigned, create_missing=payload.create_missing,
                                              expected_center_id=payload.expected_center_id)
        except ValueError as error:
            raise HTTPException(422, str(error)) from error

    def cfo_access(request: Request, user=Depends(access)):
        if user.get("must_change_password") or not has_roles(user, (CFO_ROLE,)):
            raise HTTPException(403, "Требуется право CFO.")
        if request.headers.get("sec-fetch-site") == "cross-site":
            raise HTTPException(403, "Недопустимый источник запроса")
        return user

    @app.get("/year-model/redmine/analysis", dependencies=[Depends(cfo_access)])
    def analysis_page():
        today = getSnapshotBusinessDate()
        start = (today.replace(day=1) - timedelta(days=1)).replace(day=1)
        end = today.replace(day=monthrange(today.year, today.month)[1])
        html = TEMPLATE.with_name("redmine_analysis.html").read_text(encoding="utf-8")
        response = render_html(html.replace("{{start}}", start.isoformat()).replace("{{end}}", end.isoformat())
                               .replace("{{today}}", today.isoformat()))
        response.headers["Cache-Control"] = "private, no-store"
        return response

    @app.get("/api/year-model/redmine/analysis", dependencies=[Depends(cfo_access)])
    def redmine_analysis(start: date, end: date):
        try:
            return redmine_hours.analysis(start, end)
        except ValueError as error:
            raise HTTPException(422, str(error)) from error

    @app.get("/api/year-model/team-costs")
    def team_costs_preview(year: int = Query(ge=2000, le=2100), with_transfers: bool = False, user=Depends(cfo_access)):
        items, _ = store.read_snapshot(year, getSnapshotBusinessDate())
        directions = {item["id"]: item["name"] for item in items if item["kind"] == "direction"}
        by_name, overhead = payroll_teams(items)

        def preview(team):
            return {"id": team["id"], "revision": team["revision"], "name": team["name"],
                    "direction": directions[team["direction_id"]],
                    "rubles": [int(amount * 1_000_000) for amount in team_period_costs(team)]}

        result = {"owner": user["id"], "year": year, "teams": [preview(team) for team in by_name]}
        company = next((i for i in items if i.get("company")), None)
        if company:
            result["company_costs"] = {"id": company["id"], "revision": company["revision"],
                                       **company.get("cost_totals", {})}
        if overhead:
            result["overhead_team"] = preview(overhead)
        if with_transfers:
            with redmine_hours.storage().connect() as conn:
                source = year_model_transfers.source(conn, year, items)
            # The payroll preview only needs grouped hours; keep project names on the server.
            for row in source.get("rows", []):
                row.pop("projects", None)
            source["teams"] = [dict(preview(t), role=t["team_role"], direction_id=t["direction_id"])
                               for t in items if t.get("team_role") in TRANSFER_ROLES]
            result["transfers"] = source
        return result

    @app.get("/api/year-model/transfer-details/{team_id}", dependencies=[Depends(cfo_access)])
    def transfer_details(team_id: str, month: int | None = Query(None, ge=1, le=12), as_of: date | None = None,
                         revision: int | None = None):
        try:
            return {"detail": year_model_transfers.read_detail(team_id, month, model_date(as_of), revision)}
        except LookupError as error:
            raise HTTPException(404, str(error)) from error
        except FileExistsError as error:
            raise HTTPException(409, str(error)) from error

    @app.put("/api/year-model/team-costs")
    def publish_team_costs(payload: TeamCostBatch, year: int = Query(ge=2000, le=2100), user=Depends(cfo_access)):
        if payload.owner != user["id"]:
            raise HTTPException(403, "Учётная запись изменилась.")
        if not payload.teams and not payload.transfers and not payload.company_costs:
            raise HTTPException(422, "Нет изменений для переноса.")
        if payload.transfers:
            redmine_hours.storage()

        def prepare(conn, items):
            changes = prepare_team_costs(year, items, payload.teams)
            if payload.transfers:
                changes.extend(year_model_transfers.prepare(conn, year, items, payload.transfers,
                                                           validate_item, team_costs))
            if payload.company_costs:
                costs = payload.company_costs
                company = next((i for i in items if i.get("company")), None)
                if not company or company["id"] != costs.id or company["revision"] != costs.revision:
                    raise FileExistsError("Данные компании изменились. Повторите проверку.")
                totals = costs.model_dump(exclude={"id", "revision"})
                if company.get("cost_totals") != totals:
                    data = validate_item("direction", year, company, items, company, False)
                    changes.append((company, {**data, "cost_totals": totals}))
            return changes

        try:
            updated = store.update_team_costs(year, str(user["login"]), prepare, transfers=bool(payload.transfers))
            return {"updated": updated}
        except FileExistsError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    def run_crm_check(operation, *args, **kwargs):
        try:
            return operation(*args, loadConfig().bitrixPortalUrl, **kwargs)
        except (store.SnapshotUnavailable, year_model_crm.InvalidDealReferences) as exc:
            raise HTTPException(409, str(exc), headers={"Cache-Control": "private, no-store"}) from None
        except Exception:
            raise HTTPException(502, "Не удалось прочитать сохраненные срезы сделок и счетов. Повторите сверку.", headers={"Cache-Control": "private, no-store"}) from None

    @app.get("/api/year-model/crm-check", dependencies=[Depends(access)])
    def crm_check(year: int | None = Query(None, ge=2000, le=2100), as_of: date | None = None,
                  confidence: str | None = None, without_crm: bool = False,
                  compare_deals: bool = False, comparison_date: date | None = None):
        data = query_model(year, as_of, confidence, without_crm)
        if compare_deals or comparison_date:
            day = model_date(comparison_date).isoformat() if comparison_date else None
            return run_crm_check(year_model_crm.check_model, data, compare_deals=True, comparison_date=day)
        return run_crm_check(year_model_crm.check_model, data)

    def check_draft(payload, operation, **options):
        as_of = model_date(payload.as_of)
        items, _ = store.read_snapshot(payload.year, as_of)
        if payload.topic_id and not any(item["kind"] == "topic" and item["id"] == payload.topic_id for item in items):
            raise HTTPException(409, "Дело не найдено на выбранную дату. Обновите план.")
        return run_crm_check(operation, payload.note, payload.url, payload.year, as_of.isoformat(),
                             items=items, topic_id=payload.topic_id, name=payload.name, direction_id=payload.direction_id,
                             **options)

    @app.post("/api/year-model/crm-deals", dependencies=[Depends(access)])
    def crm_deals(payload: CrmDealPreviewPayload):
        return check_draft(payload, year_model_crm.preview_deals)

    @app.post("/api/year-model/crm-deals/compare", dependencies=[Depends(access)])
    def compare_topic_deals(payload: CrmDealComparisonPayload):
        day = model_date(payload.comparison_date).isoformat() if payload.comparison_date else None
        return check_draft(payload, year_model_crm.compare_topic_deals, comparison_date=day,
                           current_rules=payload.current_rules)

    @app.post("/api/year-model/crm-note-validation", dependencies=[Depends(access)])
    def crm_note_validation(payload: CrmDealPreviewPayload):
        return check_draft(payload, year_model_crm.validate_note)

    @app.get("/api/year-model/view-settings")
    def get_view(user=Depends(access)):
        return store.read_view_settings(str(user["login"]))

    @app.put("/api/year-model/view-settings")
    def save_view(payload: ViewSettingsPayload, user=Depends(access)):
        if (payload.direction_id is None) != (payload.collapsed is None):
            raise HTTPException(422, "Передайте направление и его состояние вместе")
        if payload.selected_year is None and payload.direction_id is None and payload.deviation_percent is None:
            raise HTTPException(422, "Нет настроек для сохранения")
        try:
            return store.save_view_settings(str(user["login"]), **payload.model_dump())
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc

    @app.get("/api/year-model/items/{entity_id}/history", dependencies=[Depends(access)])
    def history(entity_id: str, as_of: date | None = None):
        if as_of is not None and not 2000 <= as_of.year <= 2100:
            raise HTTPException(422, "Дата среза должна быть в диапазоне 2000–2100 годов")
        rows = store.read_history(entity_id, as_of or getSnapshotBusinessDate())
        if not rows:
            raise HTTPException(404, "Запись не найдена на выбранную дату")
        for row in rows:
            row.pop("transfer_refs", None)
        return {"versions": rows}

    def write(payload, user, entity_id=None, delete=False):
        def validate(data, items, old, deleted):
            if (old and old.get("team_role") in TRANSFER_ROLES and not deleted
                    and any(k in data for k in ("cost_month", "monthly_cost", "monthly_costs", *YEAR_COST_KEYS))):
                raise ValueError("Списания между направлениями рассчитываются по данным Redmine. Ручной ввод запрещён.")
            clean = validate_item(payload.kind, payload.year, data, items, old, deleted)
            # A manual edit of another month must preserve existing payroll adjustments.
            if payload.kind == "team" and not deleted and clean.get("team_role") not in SIGNED_ROLES:
                previous = team_costs(old or {})
                if any(value > 0 and value != before for value, before in zip(team_costs(clean), previous)):
                    raise ValueError("Затраты команды указываются отрицательным числом или нулем")
            return clean

        try:
            item_id = store.save(payload.year, payload.kind, payload.data, str(user["login"]), validate,
                                 entity_id, payload.revision, delete)
            return {"id": item_id}
        except LookupError as exc:
            raise HTTPException(404, str(exc)) from exc
        except FileExistsError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.post("/api/year-model/items")
    def create(payload: WritePayload, user=Depends(access)):
        return write(payload, user)

    def prepare_transfer(payload):
        items, _ = store.read_snapshot(payload.year, model_date(payload.as_of))
        try:
            plan = plan_for_transfer(items, payload)
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc
        if len(plan["items"]) > 1000:
            raise HTTPException(422, "В плане больше 1 000 записей. Выберите меньше разделов.")
        return plan

    @app.post("/api/year-model/save-plan", dependencies=[Depends(access)])
    def save_plan(payload: SavePlanPayload):
        plan = prepare_transfer(payload)
        content = json.dumps(plan, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        if len(content) > 2_000_000:
            raise HTTPException(422, "Размер файла превышает 2 МБ. Сохраните план напрямую или выберите меньше разделов.")
        return Response(content, media_type="application/json", headers={
            "Content-Disposition": f'attachment; filename="plan-{payload.target_year}-from-{payload.year}.json"',
            "Cache-Control": "private, no-store"})

    @app.delete("/api/year-model/plans/{year}")
    def delete_plan(year: int, payload: PlanDeletion, request: Request, user=Depends(access)):
        check_deletion(request, user, year, payload)
        try:
            return {"year": year, "deleted": store.delete_plan(year, payload.revision, str(user["login"]))}
        except FileExistsError as exc:
            raise HTTPException(409, str(exc)) from exc

    def write_initial_plan(payload, user, *, direct=False, replace=None):
        try:
            return import_plan(payload, str(user["login"]), replace_revision=replace.revision if replace else None)
        except store.PlanExists as exc:
            if not direct and exc.imported:
                return {"already_imported": True}
            headers = {"X-Plan-Revision": exc.revision} if direct and can_delete_plan(user) else {}
            raise HTTPException(409, str(exc), headers=headers) from exc
        except FileExistsError as exc:
            raise HTTPException(409, str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(422, str(exc)) from exc

    @app.post("/api/year-model/import")
    def initial_import(payload: ImportPayload, user=Depends(access)):
        return write_initial_plan(payload, user)

    @app.post("/api/year-model/copy-plan")
    def copy_plan(payload: CopyPlanPayload, request: Request, user=Depends(access)):
        if payload.year == payload.target_year:
            raise HTTPException(422, "Выберите год, отличный от исходного.")
        if payload.replace:
            check_deletion(request, user, payload.target_year, payload.replace)
        plan = ImportPayload.model_validate(prepare_transfer(payload))
        result = write_initial_plan(plan, user, direct=True, replace=payload.replace)
        return {"year": plan.year, "created": result["created"]}

    @app.put("/api/year-model/items/{entity_id}")
    def update(entity_id: str, payload: WritePayload, user=Depends(access)):
        return write(payload, user, entity_id)

    @app.delete("/api/year-model/items/{entity_id}")
    def delete(entity_id: str, payload: WritePayload, user=Depends(access)):
        return write(payload, user, entity_id, True)

    @app.get("/api/year-model/directions/{direction_id}/export", dependencies=[Depends(access)])
    def export_direction(direction_id: str, year: int = Query(ge=2000, le=2100), as_of: date | None = None):
        plan = query_model(year, as_of, ",".join(CONFIDENCE))
        direction = next((item for item in plan["directions"] if item["id"] == direction_id), None)
        if not direction:
            raise HTTPException(404, "Направление не найдено в выбранном срезе")
        rows, dates = {}, None
        if any(event["kind"] == "topic" for event in direction["events"]):
            rows, dates = run_crm_check(year_model_crm.direction_deals, plan["items"], year, plan["as_of"],
                                        direction_id=direction_id)
        book = direction_workbook(direction, year, plan["as_of"], rows, dates)
        return excel_response(book, f"direction-{year}")

    @app.get("/api/year-model/export", dependencies=[Depends(access)])
    def export(year: int | None = Query(None, ge=2000, le=2100), as_of: date | None = None, confidence: str | None = None, without_crm: bool = False):
        from openpyxl import Workbook
        from openpyxl.styles import Alignment, Font, PatternFill
        payload = query_model(year, as_of, confidence, without_crm)
        book = Workbook()
        summary = book.active
        summary.title = "Резюме"
        summary.append([f"Модель {payload['year']} · на {payload['as_of']} · млн ₽"])
        summary.append(["Направление", "Показатель", "Высокая + факт", "Средняя", "Низкая"])
        events = book.create_sheet("Темы и решения")
        events.append(["Направление", "Тип", "Название", "Уверенность", "Сумма, млн ₽", "Ожидаемая дата", "Примечание", "Обратить внимание", "Включить в выручку"])
        teams = book.create_sheet("Команды")
        periods = [payload["year"] - 1, *MONTHS, payload["year"] + 1]
        teams.append(["Направление", "Команда", *[f"{period}, млн ₽" for period in periods],
                      "Затраты за год, млн ₽", "Комментарий", "Обратить внимание"])
        directions = book.create_sheet("Направления")
        directions.append(["Направление", "Собственная целевая выручка, млн ₽", "Комментарий", "Обратить внимание"])
        for direction in payload["directions"]:
            directions.append([direction["name"], float(money(direction["target"])), direction.get("note", ""),
                               "Да" if direction.get("attention") else "Нет"])
            for key, label in [("target", "Цель по выручке"), ("costs", "Затраты"), ("revenue", "Выручка"),
                               ("revenue_total", "Выручка (нар. итог)"), ("balance", "Баланс"),
                               ("financial_result", "Фин. результат")]:
                values = [None if index > 0 and (key == "target" or key == "costs" and value == 0) else value
                          for index, value in enumerate(direction["summary"][key])]
                summary.append([direction["name"], label, *values])
            for item in direction["teams"]:
                transfer = item.get("team_role") in TRANSFER_ROLES
                teams.append([direction["name"], item["name"], None if transfer else item["previous_year_cost"],
                              *item["monthly_costs"], None if transfer else item["next_year_cost"],
                              item["annual_cost"], item.get("note", ""), "Да" if item.get("attention") else "Нет"])
            label = "Затраты всех команд" if direction.get("company") else "Итого"
            teams.append([direction["name"], label, direction["previous_year_cost"], *direction["monthly_costs"],
                          direction["next_year_cost"], direction["team_annual_cost"]])
            for cell in teams[teams.max_row]:
                cell.font = Font(bold=True, color="24475E")
                cell.fill = PatternFill("solid", fgColor="D4E5EF" if direction.get("company") else "E4EFF5")
        plan_events = (item for direction in payload["directions"] for item in direction["events"])
        direction_names = {d["id"]: d["name"] for d in payload["directions"]}
        for index, item in enumerate(sorted(plan_events, key=excel_event_order), 2):
            decision = item["kind"] == "decision"
            events.append([direction_names[item["direction_id"]], "Решение" if decision else "Тема", item["name"],
                           CONFIDENCE[item["confidence"]], float(event_amount(item["kind"], item["amount"])),
                           item["expected_date"], item.get("note", ""), "Да" if item.get("attention") else "Нет",
                           ("Да" if item.get("adjust_revenue") else "Нет") if decision else None])
            events.cell(index, 7).alignment = Alignment(wrap_text=True, vertical="top")
            if item.get("attention"):
                highlight_excel_event(events.cell(index, 5))
        for sheet in book:
            sheet.freeze_panes = "C3" if sheet is summary else "C2"
            for row in sheet:
                for cell in row:
                    if isinstance(cell.value, str):
                        cell.data_type = "s"  # User text is never an Excel formula.
                    elif isinstance(cell.value, (int, float, Decimal)):
                        cell.number_format = EXCEL_AMOUNT_FORMAT
            for cell in sheet[2 if sheet is summary else 1]:
                cell.font = Font(bold=True, color="FFFFFF")
                cell.fill = PatternFill("solid", fgColor="375D77")
            for column in sheet.columns:
                sheet.column_dimensions[column[0].column_letter].width = min(58, max(18, max(len(str(c.value or "")) for c in column) + 2))
        summary.merge_cells("A1:E1")
        return excel_response(book, f"year-model-{payload['year']}")
