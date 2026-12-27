"""Paired Redmine allocations. Hourly payroll rates stay in the CFO's browser."""

from collections import defaultdict
from decimal import Decimal
from hashlib import sha256
import json

from pydantic import BaseModel, ConfigDict, Field, StrictInt

from . import cost_centers, redmine_hours, year_model_store as store
from .year_model_teams import TRANSFER_ROLES, split_rubles


class Allocation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    row: StrictInt = Field(ge=0)
    origin: str = Field(min_length=1, max_length=36)
    origin_center: str = Field(min_length=1, max_length=255)
    rubles: StrictInt = Field(ge=0, le=10**15)


class AllocationBatch(BaseModel):
    model_config = ConfigDict(extra="forbid")
    token: str = Field(pattern="^[a-f0-9]{64}$")
    months: list[StrictInt] = Field(min_length=1, max_length=12)
    lines: list[Allocation] = Field(max_length=100000)


def source(conn, year, items):
    report = redmine_hours.transfer_source(conn, year)
    if "warning" in report:
        return report
    teams = [i for i in items if i["kind"] == "team"]
    centers = cost_centers.unique_directions(cost_centers.team_directions(teams))
    totals = defaultdict(lambda: defaultdict(Decimal))
    users = {}
    for row in report.pop("rows"):
        destination = centers.get(cost_centers.normalized(row["center"]))
        problem = "" if destination else (row["center"] or f'{row["product"]} / {row["project"]}')
        users[row["user_id"]] = row["user"]
        for month, amount in row["monthly_hours"].items():
            totals[int(month), row["user_id"], destination, problem][row["center"]] += Decimal(amount)
    rows = []
    for (month, uid, dest, problem), by_center in totals.items():
        hours = sum(by_center.values())
        if hours:
            rows.append({"month": month, "user_id": uid, "user": users[uid], "hours": str(hours),
                         "destination": dest, "problem": problem,
                         "project_hours": {k: str(v) for k, v in sorted(by_center.items()) if v}})
    rows.sort(key=lambda r: (r["month"], r["user_id"], r["destination"] or "", r["problem"]))
    report.update(centers=centers, rows=rows)
    report["token"] = sha256(json.dumps([report, store.plan_revision(teams)], sort_keys=True).encode()).hexdigest()
    return report


def _add_person(people, center, uid, name, hours, rubles):
    person = people.setdefault((center, uid), {"center": center, "user_id": uid, "hours": "0", "rubles": 0})
    person["name"] = name
    person["hours"] = str(Decimal(person["hours"]) + Decimal(hours))
    person["rubles"] += rubles


def _sorted_people(people):
    return sorted(people.values(), key=lambda p: (p["center"].casefold(), p["name"].casefold()))


def annual_detail(months):
    if not months:
        return None
    people = {}
    for month, detail in sorted(months.items()):
        for person in detail["people"]:
            # Legacy entries have neither a Redmine ID nor a cost center.
            uid = person.get("user_id", person["name"])
            _add_person(people, person.get("center", ""), uid, person["name"], person["hours"], person["rubles"])
    return {"days": sorted({d["day"] for d in months.values()}), "months": sorted(months),
            "people": _sorted_people(people), "rubles": sum(d["rubles"] for d in months.values())}


def prepare(conn, year, items, batch, validate, team_costs):
    report = source(conn, year, items)
    if report.get("token") != batch.token:
        raise FileExistsError("Срез, назначение центров или команды изменились. Повторите расчёт.")
    months = set(batch.months)
    if len(months) != len(batch.months) or not months <= {r["month"] for r in report["rows"]}:
        raise ValueError("Неверные месяцы списаний.")
    team_index = {(i["direction_id"], i["team_role"]): i for i in items if i.get("team_role") in TRANSFER_ROLES}
    center_names = {cost_centers.normalized(i["name"]): i["name"] for i in items
                    if i["kind"] == "team" and i.get("team_role") in (None, "company_achh")}
    details = defaultdict(dict)
    used = set()
    origins = {}
    for line in batch.lines:
        if line.row >= len(report["rows"]) or line.row in used:
            raise ValueError("Повтор или неизвестная строка Redmine.")
        used.add(line.row)
        row = report["rows"][line.row]
        month, uid, dest = row["month"], row["user_id"], row["destination"]
        center = cost_centers.normalized(line.origin_center)
        if (month not in months or not dest or dest == line.origin or Decimal(row["hours"]) <= 0
                or report["centers"].get(center) != line.origin
                or origins.setdefault((month, uid), center) != center):
            raise ValueError("Некорректная пара направлений или часы.")
        if (line.origin, "staff_given") not in team_index or (dest, "staff_received") not in team_index:
            raise ValueError("Не найдено направление для списания.")
        _add_person(details[dest, "staff_received", month], center_names[center], uid,
                    row["user"], row["hours"], -line.rubles)
        # Keep the original per-destination rounding, even across several project centers.
        project_hours = row["project_hours"]
        shares = split_rubles(line.rubles, [Decimal(h) for h in project_hours.values()])
        for (project_center, hours), share in zip(project_hours.items(), shares):
            _add_person(details[line.origin, "staff_given", month], project_center, uid, row["user"], hours, share)

    changes = []
    for (direction, role), team in team_index.items():
        costs = team_costs(team)
        refs = dict(team.get("transfer_refs", {}))
        for month in sorted(months):
            people = _sorted_people(details[direction, role, month])
            amount = sum(p["rubles"] for p in people)
            if not people and not costs[month-1] and str(month) not in refs:
                continue
            costs[month-1] = Decimal(amount).scaleb(-6)
            detail = {"day": report["day"], "people": people, "rubles": amount}
            refs[str(month)] = store.save_transfer_detail(conn, team, month, detail)
        if refs == team.get("transfer_refs", {}) and costs == team_costs(team):
            continue
        data = validate("team", year, {"name": team["name"], "direction_id": direction, "monthly_costs": costs},
                        items, team, False)
        data["transfer_refs"] = refs
        changes.append((team, data))
    return changes
