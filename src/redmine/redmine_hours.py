"""Year-to-date hours by Redmine project and user, independent of tracked issue snapshots."""

from datetime import UTC, date, datetime
from decimal import Decimal
from threading import Lock

from requests.adapters import HTTPAdapter
from sqlalchemy import Column, Date, DateTime, Integer, JSON, MetaData, String, Table, delete, insert, select, text
from urllib3.util.retry import Retry

from . import db
from .config import loadConfig
from .dates import getSnapshotBusinessDate
from .redmine_client import buildSession
from .sync_notifications import notify_sync


metadata = MetaData()
reports = Table(
    "year_model_redmine_hours", metadata,
    Column("day", Date, primary_key=True),
    Column("captured_at", DateTime(timezone=True), nullable=False),
    Column("entries", Integer, nullable=False),
    Column("items", JSON, nullable=False),
)
centers = Table(
    "year_model_project_centers", metadata,
    Column("project_key", String(512), primary_key=True),
    Column("project", String(255), nullable=False),
    Column("center", String(255), nullable=False),
)
_schema_lock = Lock()
_ready_engine = None


def storage():
    global _ready_engine
    engine = db.engine
    if engine is None:
        raise RuntimeError("DATABASE_URL is not set")
    with _schema_lock:
        if engine is not _ready_engine:
            with engine.begin() as conn:
                if conn.dialect.name == "postgresql":
                    conn.execute(text("SELECT pg_advisory_xact_lock(7352010)"))
                metadata.create_all(conn)
            _ready_engine = engine
    return engine


def project_key(name):
    return " ".join(name.split()).casefold()


def read_hours(session, url, day):
    start = day.replace(month=1, day=1)
    totals, seen = {}, set()
    expected = None
    while expected is None or len(seen) < expected:
        offset = len(seen)
        response = session.get(url.rstrip("/") + "/time_entries.json", params={
            "from": start.isoformat(), "to": day.isoformat(), "sort": "id:asc",
            "limit": 100, "offset": offset,
        }, timeout=(10, 90), allow_redirects=False)
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError("Не удалось открыть API учёта времени Redmine.")
        page = response.json(parse_float=Decimal)
        rows = page["time_entries"]
        if expected is None:
            expected = int(page["total_count"])
        if (not isinstance(rows, list) or int(page["total_count"]) != expected
                or int(page["offset"]) != offset or offset + len(rows) > expected
                or (not rows and offset < expected)):
            raise ValueError("Состав записей времени изменился или Redmine вернул неполную страницу.")
        for row in rows:
            entry_id = int(row["id"])
            if entry_id in seen or not start <= date.fromisoformat(row["spent_on"]) <= day:
                raise ValueError("Redmine вернул повтор или запись вне периода отчёта.")
            seen.add(entry_id)
            project, user = row["project"], row["user"]
            key = (int(project["id"]), int(user["id"]))
            item = totals.setdefault(key, {
                "project_id": key[0], "project": project["name"].strip(),
                "user_id": key[1], "user": user["name"].strip(), "hours": Decimal(0),
            })
            amount = Decimal(str(row["hours"]))
            if not amount.is_finite() or not item["project"] or not item["user"]:
                raise ValueError("В записи Redmine отсутствует проект, пользователь или время.")
            item["hours"] += amount
        if offset % 5000 == 0 or len(seen) == expected:
            print(f"Redmine hours: {len(seen)} / {expected}", flush=True)
    return list(totals.values()), len(seen)


@notify_sync("Redmine", "Затраченное время с начала года")
def capture_hours():
    config = loadConfig()
    if not config.redmineUrl or not config.apiKey:
        raise RuntimeError("Не настроены REDMINE_URL и REDMINE_API_KEY.")
    day = getSnapshotBusinessDate()
    with buildSession(config.apiKey) as session:
        retry = Retry(total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504))
        session.mount("https://", HTTPAdapter(max_retries=retry))
        items, count = read_hours(session, config.redmineUrl, day)
    hours = sum((item["hours"] for item in items), Decimal(0))
    for item in items:
        item["hours"] = str(item["hours"])
    with storage().begin() as conn:
        if conn.dialect.name == "postgresql":
            conn.execute(text("SELECT pg_advisory_xact_lock(7352011)"))
        conn.execute(delete(reports).where(reports.c.day == day))
        conn.execute(insert(reports).values(day=day, captured_at=datetime.now(UTC), entries=count, items=items))
    return {
        "captured_for_date": day.isoformat(), "hours_from": day.replace(month=1, day=1).isoformat(),
        "time_entries": count, "hours_projects": len({r["project_id"] for r in items}),
        "hours_users": len({r["user_id"] for r in items}), "total_hours": str(hours),
    }


def get_report(day=None):
    with storage().connect() as conn:
        dates = conn.scalars(select(reports.c.day).order_by(reports.c.day.desc())).all()
        if day is None and dates:
            day = dates[0]
        report = conn.execute(select(reports).where(reports.c.day == day)).mappings().first() if day else None
        if day and not report:
            raise LookupError("За выбранную дату нет среза Redmine.")
        mapping = dict(conn.execute(select(centers.c.project_key, centers.c.center)).all())
    items = report["items"] if report else []
    for item in items:
        item["center"] = mapping.get(project_key(item["project"]), "")
    return {"dates": dates, "day": day, "items": items, "entries": report["entries"] if report else 0}


def list_centers():
    with storage().connect() as conn:
        existing = conn.execute(select(centers.c.project, centers.c.center)).mappings().all()
        latest = conn.scalar(select(reports.c["items"]).order_by(reports.c.day.desc()).limit(1)) or []
    return {"items": [dict(row) for row in existing], "projects": sorted({r["project"] for r in latest})}


def save_centers(rows):
    unique = {}
    for row in rows:
        key = project_key(row["project"])
        if key in unique and unique[key]["center"] != row["center"]:
            raise ValueError(f'Для проекта «{row["project"]}» указаны разные центры затрат.')
        unique[key] = {"project_key": key, **row}
    with storage().begin() as conn:
        if conn.dialect.name == "postgresql":
            conn.execute(text("SELECT pg_advisory_xact_lock(7352012)"))
        keys = list(unique)
        for i in range(0, len(keys), 500):
            conn.execute(delete(centers).where(centers.c.project_key.in_(keys[i:i+500])))
        conn.execute(insert(centers), list(unique.values()))
    return {"saved": len(unique)}
