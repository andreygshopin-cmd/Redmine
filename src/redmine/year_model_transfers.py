"""Paired Redmine allocations. Hourly payroll rates stay in the CFO's browser."""

from collections import defaultdict
from datetime import date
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


def source(conn, year, items, *, day=None):
    report = redmine_hours.transfer_source(conn, year, day=day)
    if "warning" in report:
        return report
    teams = [i for i in items if i["kind"] == "team"]
    centers = cost_centers.unique_directions(cost_centers.team_directions(teams))
    totals = defaultdict(lambda: defaultdict(lambda: defaultdict(Decimal)))
    users = {}
    for row in report.pop("rows"):
        destination = centers.get(cost_centers.normalized(row["center"]))
        problem = "" if destination else (row["center"] or f'{row["product"]} / {row["project"]}')
        users[row["user_id"]] = row["user"]
        for month, amount in row["monthly_hours"].items():
            by_center = totals[int(month), row["user_id"], destination, problem]
            by_center[row["center"]][row["product"], row["project"]] += Decimal(amount)
    rows = []
    for (month, uid, dest, problem), by_center in totals.items():
        center_hours = {k: sum(v.values()) for k, v in sorted(by_center.items())}
        hours = sum(center_hours.values())
        if hours:
            rows.append({"month": month, "user_id": uid, "user": users[uid], "hours": str(hours),
                         "destination": dest, "problem": problem,
                         "project_hours": {k: str(v) for k, v in center_hours.items() if v},
                         "projects": {k: _project_list(v) for k, v in by_center.items()}})
    rows.sort(key=lambda r: (r["month"], r["user_id"], r["destination"] or "", r["problem"]))
    report.update(centers=centers, rows=rows)
    report["token"] = sha256(json.dumps([report, store.plan_revision(teams)], sort_keys=True).encode()).hexdigest()
    return report


def _project_list(totals):
    return [{"product": product, "project": project, "hours": str(hours)}
            for (product, project), hours in sorted(totals.items()) if hours]


def _add_person(people, center, uid, name, hours, rubles, projects):
    person = people.setdefault((center, uid), {"center": center, "user_id": uid, "hours": "0", "rubles": 0})
    person["name"] = name
    person["hours"] = str(Decimal(person["hours"]) + Decimal(hours))
    person["rubles"] += rubles
    for project in projects:
        key = project["product"], project["project"]
        person.setdefault("projects", defaultdict(Decimal))[key] += Decimal(project["hours"])


def _sorted_people(people):
    for person in people.values():
        if "projects" in person:
            person["projects"] = _project_list(person["projects"])
    return sorted(people.values(), key=lambda p: (p["center"].casefold(), p["name"].casefold()))


def _project_shares(people, row, rubles):
    # Keep the original per-destination rounding, even across several project centers.
    project_hours = row["project_hours"]
    shares = split_rubles(rubles, [Decimal(h) for h in project_hours.values()])
    for (center, hours), share in zip(project_hours.items(), shares):
        _add_person(people, center, row["user_id"], row["user"], hours, share, row["projects"][center])


def _legacy_projects(conn, team, teams, legacy):
    rows = defaultdict(list)
    given = team["team_role"] == "staff_given"
    for day in {d["day"] for d in legacy.values()}:
        report = source(conn, team["year"], teams, day=date.fromisoformat(day))
        for row in report.get("rows", []):
            destination = row["destination"]
            if not destination:
                continue
            # Outgoing work is on other directions' projects; incoming work is on our own.
            if given and destination == team["direction_id"]:
                continue
            if not given and destination != team["direction_id"]:
                continue
            month = row["month"]
            if month in legacy and legacy[month]["day"] == day:
                rows[month, row["user_id"]].append(row)
                rows[month, row["user"]].append(row)
    return rows


def _match_projects(person, rows, pairs):
    # Check each receiving direction and the total before splitting any rubles.
    by_dest = {dest: p for dest, p in pairs}
    if len(rows) != len(pairs) or len(by_dest) != len(pairs) or len({r["user_id"] for r in rows}) != 1:
        return []
    if (sum(Decimal(r["hours"]) for r in rows) != Decimal(person["hours"])
            or sum(p["rubles"] for _, p in pairs) != -person["rubles"]):
        return []
    parts = {}
    for row in rows:
        receiving = by_dest.get(row["destination"])
        if not receiving or Decimal(row["hours"]) != Decimal(receiving["hours"]):
            return []
        _project_shares(parts, row, -receiving["rubles"])
    return _sorted_people(parts)


def _restore_projects(conn, team, details, cutoff):
    """Reconcile old rows against the original capture without changing the saved plan."""
    legacy = {m: d for m, d in details.items() if any("projects" not in p for p in d["people"])}
    if not legacy:
        return
    given = team["team_role"] == "staff_given"
    teams = store.snapshot(conn, team["year"], cutoff, kind="team")
    opposite = defaultdict(list)
    if given and any(not p.get("center") for d in legacy.values() for p in d["people"]):
        partners = {t["id"]: t for t in teams if t.get("team_role") == "staff_received"
                    and t["direction_id"] != team["direction_id"]}
        for tid, month, detail in store.transfer_rows(conn, partners.values(), legacy):
            if detail["day"] == legacy[month]["day"]:
                for person in detail["people"]:
                    opposite[month, person["name"]].append((partners[tid]["direction_id"], person))
    projects = _legacy_projects(conn, team, teams, legacy)
    for month, detail in legacy.items():
        restored = []
        for person in detail["people"]:
            if "projects" in person:
                restored.append(person)
                continue
            rows = projects[month, person.get("user_id", person["name"])]
            if given and not person.get("center"):
                parts = _match_projects(person, rows, opposite[month, person["name"]])
                if parts:
                    detail["restored"] = True
                restored.extend(parts or [person])
                continue
            matches = [p for row in rows
                       for center, entries in row["projects"].items() if not given or center == person["center"]
                       for p in entries]
            if (matches and len({row["user_id"] for row in rows}) == 1
                    and sum(Decimal(p["hours"]) for p in matches) == Decimal(person["hours"])):
                person = dict(person, projects=matches)
                detail["restored"] = True
            restored.append(person)
        detail["people"] = sorted(restored, key=lambda p: (p.get("center", "").casefold(), p["name"].casefold()))


def read_detail(team_id, month, as_of, revision):
    store.ensure_storage()
    cutoff = store.cutoff_for(as_of)
    with store.get_engine().connect() as conn:
        team = store.transfer_team(conn, team_id, cutoff, revision)
        months = [month] if month else range(1, 13)
        details = {m: d for _, m, d in store.transfer_rows(conn, [team], months)}
        if details:
            _restore_projects(conn, team, details, cutoff)
    if month:
        return details.get(month)
    result = annual_detail(details)
    if result and any(d.get("restored") for d in details.values()):
        result["restored"] = True
    return result


def annual_detail(months):
    if not months:
        return None
    people = {}
    for month, detail in sorted(months.items()):
        for person in detail["people"]:
            # Legacy entries have neither a Redmine ID nor a cost center.
            uid = person.get("user_id", person["name"])
            center = person.get("center", "")
            _add_person(people, center, uid, person["name"], person["hours"], person["rubles"],
                        person.get("projects", []))
            if not center:
                people[center, uid].setdefault("periods", []).append({"month": month, **person})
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
                    row["user"], row["hours"], -line.rubles,
                    (p for entries in row["projects"].values() for p in entries))
        _project_shares(details[line.origin, "staff_given", month], row, line.rubles)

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
