"""Paired Redmine allocations. Hourly payroll rates stay in the CFO's browser."""

from collections import defaultdict
from decimal import Decimal
from hashlib import sha256
import json

from pydantic import BaseModel, ConfigDict, Field, StrictInt

from . import cost_centers, redmine_hours, year_model_store as store
from .year_model_teams import TRANSFER_ROLES


class Allocation(BaseModel):
    model_config = ConfigDict(extra="forbid")
    row: StrictInt = Field(ge=0)
    origin: str = Field(min_length=1, max_length=36)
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
    directions = defaultdict(set)
    for team in teams:
        if team.get("team_role") in (None, "company_achh"):
            directions[cost_centers.normalized(team["name"])].add(team["direction_id"])
    centers = {name: next(iter(ids)) for name, ids in directions.items() if len(ids) == 1}
    totals = defaultdict(Decimal)
    users = {}
    for row in report.pop("rows"):
        destination = centers.get(cost_centers.normalized(row["center"]))
        problem = "" if destination else (row["center"] or f'{row["product"]} / {row["project"]}')
        users[row["user_id"]] = row["user"]
        for month, amount in row["monthly_hours"].items():
            totals[int(month), row["user_id"], destination, problem] += Decimal(amount)
    rows = [{"month": month, "user_id": uid, "user": users[uid], "hours": str(hours),
             "destination": dest, "problem": problem}
            for (month, uid, dest, problem), hours in totals.items() if hours]
    rows.sort(key=lambda r: (r["month"], r["user_id"], r["destination"] or "", r["problem"]))
    report.update(centers=centers, rows=rows)
    report["token"] = sha256(json.dumps([report, store.plan_revision(teams)], sort_keys=True).encode()).hexdigest()
    return report


def prepare(conn, year, items, batch, validate, team_costs):
    report = source(conn, year, items)
    if report.get("token") != batch.token:
        raise FileExistsError("Срез, назначение центров или команды изменились. Повторите расчёт.")
    months = set(batch.months)
    if len(months) != len(batch.months) or not months <= {r["month"] for r in report["rows"]}:
        raise ValueError("Неверные месяцы списаний.")
    team_index = {(i["direction_id"], i["team_role"]): i for i in items if i.get("team_role") in TRANSFER_ROLES}
    details = defaultdict(dict)
    used = set()
    origins = {}
    for line in batch.lines:
        if line.row >= len(report["rows"]) or line.row in used:
            raise ValueError("Повтор или неизвестная строка Redmine.")
        used.add(line.row)
        row = report["rows"][line.row]
        month, uid, dest = row["month"], row["user_id"], row["destination"]
        if (month not in months or not dest or dest == line.origin or Decimal(row["hours"]) <= 0
                or origins.setdefault((month, uid), line.origin) != line.origin):
            raise ValueError("Некорректная пара направлений или часы.")
        for direction, role, sign in ((line.origin, "staff_given", 1), (dest, "staff_received", -1)):
            if (direction, role) not in team_index:
                raise ValueError("Не найдено направление для списания.")
            people = details[direction, role, month]
            person = people.setdefault(uid, {"name": row["user"], "hours": "0", "rubles": 0})
            person["hours"] = str(Decimal(person["hours"]) + Decimal(row["hours"]))
            person["rubles"] += sign * line.rubles

    changes = []
    for (direction, role), team in team_index.items():
        costs = team_costs(team)
        refs = dict(team.get("transfer_refs", {}))
        for month in sorted(months):
            people = sorted(details[direction, role, month].values(), key=lambda p: p["name"].casefold())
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
