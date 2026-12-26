"""Year-to-date hours by Redmine project and user, independent of tracked issue snapshots."""

from calendar import monthrange
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from threading import Lock
from time import sleep

from requests import RequestException
from sqlalchemy import Column, Date, DateTime, Integer, JSON, MetaData, Table, delete, insert, select, text

from . import cost_centers, db, year_model_store
from .cost_centers import directory, projects as centers
from .config import loadConfig
from .dates import getSnapshotBusinessDate
from .redmine_client import REDMINE_PROJECTS_PAGE_SIZE, buildSession
from .sync_notifications import notify_sync, safe_error


metadata = MetaData()
reports = Table(
    "year_model_redmine_hours", metadata,
    Column("day", Date, primary_key=True),
    Column("captured_at", DateTime(timezone=True), nullable=False),
    Column("entries", Integer, nullable=False),
    Column("items", JSON, nullable=False),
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


NO_PRODUCT = "[отсутствует]"


def project_key(name, product=None):
    # Unqualified keys belong to old imports. The separator cannot occur in user input.
    project = cost_centers.normalized(name)
    if not product:
        return project
    pair = cost_centers.normalized(product) + "\x1f" + project
    return "\x1f" + sha256(pair.encode()).hexdigest()


TIME_PAGE_SIZE = 20_000
RETRY_PAGE_SIZE = 100
TIME_WORKERS = 3
MONTH_RETRIES = 3


class HoursPageError(ValueError):
    """A failed month can be discarded and fetched again from offset zero."""


def _time_page(session, url, start, end, offset, limit):
    return session.get(url.rstrip("/") + "/time_entries.json", params={
        "from": start.isoformat(), "to": end.isoformat(), "sort": "id:asc",
        "limit": limit, "offset": offset,
    }, timeout=(10, 90), allow_redirects=False)


def _read_month(sessions, url, start, end, previous_ids, progress, limit):
    with ThreadPoolExecutor(max_workers=len(sessions)) as pool:
        return _collect_month(sessions, pool, url, start, end, previous_ids, progress, limit)


def _collect_month(sessions, pool, url, start, end, previous_ids, progress, limit):
    totals, seen = {}, set()
    pending = deque()
    expected = None
    page_size = None
    while expected is None or len(seen) < expected:
        offset = len(seen)
        if progress:
            progress(offset, expected, page_size)
        total = actual_offset = received = None

        def problem(reason):
            return (f"{reason} Позиция: {offset}, ответ: {actual_offset if actual_offset is not None else 'нет'}. "
                    f"Записей за месяц: ожидалось {expected if expected is not None else 'неизвестно'}, "
                    f"Redmine указал {total if total is not None else 'неизвестно'}. "
                    f"Получено в пакете: {received if received is not None else 'нет данных'}.")

        try:
            # Only prefetch small pages of a confirmed size. One session per
            # in-flight request; consume in order before scheduling another batch.
            if not pending and page_size and page_size <= 1000 and len(sessions) > 1:
                for client, pos in zip(sessions, range(offset, expected, page_size)):
                    pending.append(pool.submit(_time_page, client, url, start, end, pos, page_size))
            response = pending.popleft().result() if pending else _time_page(
                sessions[0], url, start, end, offset, page_size or limit)
        except RequestException as error:
            raise HoursPageError(problem(f"Сбой запроса Redmine ({type(error).__name__}).")) from None
        if response.status_code != 200:
            message = problem(f"Redmine вернул HTTP {response.status_code}.")
            if (response.status_code in (408, 429) or response.status_code >= 500
                    or (limit > RETRY_PAGE_SIZE and response.status_code in (400, 413, 422))):
                raise HoursPageError(message)
            raise ValueError(f"Месяц {start:%m.%Y}. {message}")
        try:
            page = response.json(parse_float=Decimal)
            rows = page["time_entries"]
            total = int(page["total_count"])
            actual_offset = int(page["offset"])
        except (KeyError, ValueError, TypeError):
            raise HoursPageError(problem("Неверный формат ответа Redmine.")) from None
        if not isinstance(rows, list):
            raise HoursPageError(problem("Нет списка записей времени."))
        received = len(rows)
        if expected is None:
            expected = total
            if 0 < received < expected and page.get("limit") == received and received <= limit:
                page_size = received
        if total != expected:
            raise HoursPageError(problem("Изменилось число записей времени."))
        if actual_offset != offset:
            raise HoursPageError(problem("Неверная позиция пакета."))
        if offset + received > expected:
            raise HoursPageError(problem("Получено больше записей, чем заявлено."))
        if not rows and offset < expected:
            raise HoursPageError(problem("Пустой пакет до конца выгрузки."))
        for row in rows:
            try:
                entry_id = int(row["id"])
                spent = date.fromisoformat(row["spent_on"])
                project, user = row["project"], row["user"]
                key = (int(project["id"]), int(user["id"]))
                names = project["name"].strip(), user["name"].strip()
                amount = Decimal(str(row["hours"]))
            except (KeyError, TypeError, AttributeError, ValueError, InvalidOperation):
                raise HoursPageError(problem("Некорректная запись времени.")) from None
            if entry_id in seen or entry_id in previous_ids:
                raise HoursPageError(problem(f"Повтор записи времени №{entry_id}."))
            if not start <= spent <= end:
                raise HoursPageError(problem(f"Дата записи №{entry_id} вне периода {start}..{end}."))
            if not amount.is_finite() or not all(names):
                raise HoursPageError(problem(f"В записи №{entry_id} нет проекта, пользователя или времени."))
            seen.add(entry_id)
            item = totals.setdefault(key, {
                "project_id": key[0], "project": names[0],
                "user_id": key[1], "user": names[1], "hours": Decimal(0),
            })
            item["hours"] += amount
        if offset % 5000 == 0 or len(seen) == expected:
            print(f"Redmine hours: {start:%Y-%m} {len(seen)} / {expected}", flush=True)
    return totals, seen


def read_hours(session, url, day, progress=None, *, extra_sessions=()):
    totals, seen = {}, set()
    for month in range(1, day.month + 1):
        start = day.replace(month=month, day=1)
        end = day if month == day.month else start.replace(day=monthrange(day.year, month)[1])
        for attempt in range(1, MONTH_RETRIES + 2):
            label = f"Месяц {start:%m.%Y}, попытка {attempt}/{MONTH_RETRIES + 1}."

            limit = TIME_PAGE_SIZE if attempt == 1 else RETRY_PAGE_SIZE

            def report(offset, expected, page_size):
                count = f"{offset} из {expected}" if expected is not None else str(offset)
                size = f"Redmine выдаёт по {page_size}." if page_size else f"Запрашиваем до {limit}."
                progress(f"{label} Загружено: {count}. {size}")

            try:
                sessions = (session, *extra_sessions) if attempt == 1 else (session,)
                items, ids = _read_month(sessions, url, start, end, seen, report if progress else None, limit)
                break
            except HoursPageError as error:
                print(f"Redmine hours: {label} {error}", flush=True)
                if attempt > MONTH_RETRIES:
                    raise HoursPageError(f"{label} {error}") from None
                sleep(2 ** (attempt - 1))

        # Never merge a partial attempt into the annual totals.
        seen.update(ids)
        for key, item in items.items():
            item["monthly_hours"] = totals.get(key, {}).get("monthly_hours", {})
            item["monthly_hours"][str(month)] = str(item["hours"])
            if key in totals:
                item["hours"] += totals[key]["hours"]
            totals[key] = item
    return list(totals.values()), len(seen)


def _product(project):
    fields = project.get("custom_fields") or []
    field = next((f for f in fields if str(f.get("id")) == "70"), None)
    if field is None:
        field = next((f for f in fields if cost_centers.normalized(f.get("name")) == "продукт"), None)
    if field is None:
        return None
    value = field.get("value")
    if isinstance(value, list):
        value = ",".join(str(v).strip() for v in value if v)
    return str(value or "").strip() or NO_PRODUCT


def _project_response(session, url, params=None):
    for attempt in range(MONTH_RETRIES + 1):
        try:
            response = session.get(url, params=params, timeout=(10, 60), allow_redirects=False)
            if response.status_code == 200:
                return response.json()
            reason = f"HTTP {response.status_code}"
            if response.status_code < 500 and response.status_code not in (408, 429):
                break
        except (RequestException, ValueError) as error:
            reason = type(error).__name__
        if attempt < MONTH_RETRIES:
            sleep(2 ** attempt)
    raise HoursPageError(f"Не удалось получить продукты проектов Redmine: {reason}.")


def attach_products(session, url, items, progress=None):
    pending = {item["project_id"] for item in items}
    if not pending:
        return
    if progress:
        progress(f"Загружаем продукты проектов Redmine. Проектов: {len(pending)}.")
    base = url.rstrip("/") + "/projects"
    products = {}
    offset = 0
    while pending:
        page = _project_response(session, base + ".json", {"offset": offset, "limit": REDMINE_PROJECTS_PAGE_SIZE, "status": "*"})
        rows = page["projects"]
        if not rows or int(page.get("offset", offset)) != offset:
            break
        for project in rows:
            key = int(project["id"])
            if key in pending and (product := _product(project)) is not None:
                products[key] = product
                pending.remove(key)
        offset += len(rows)
        if offset >= int(page.get("total_count", offset)):
            break
    # Closed projects and custom fields can be missing from the list endpoint.
    for key in sorted(pending):
        project = _project_response(session, f"{base}/{key}.json")["project"]
        if int(project["id"]) != key:
            raise HoursPageError(f"Redmine вернул другой проект вместо №{key}.")
        products[key] = _product(project)
    if not any(products.values()):
        raise HoursPageError("В Redmine не найдено поле «Продукт» проектов (cf_70). Проверьте права доступа.")
    for item in items:
        item["product"] = products[item["project_id"]] or NO_PRODUCT


@notify_sync("Redmine", "Затраченное время с начала года")
def capture_hours(progress=None):
    config = loadConfig()
    if not config.redmineUrl or not config.apiKey:
        raise RuntimeError("Не настроены REDMINE_URL и REDMINE_API_KEY.")
    day = getSnapshotBusinessDate()
    with ExitStack() as stack:
        session, *extra = [stack.enter_context(buildSession(config.apiKey)) for _ in range(TIME_WORKERS)]
        items, count = read_hours(session, config.redmineUrl, day, progress, extra_sessions=extra)
        attach_products(session, config.redmineUrl, items, progress)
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


_manual_lock = Lock()
_manual_status = {"state": "idle"}


def manual_status():
    with _manual_lock:
        return _manual_status.copy()


def start_manual_capture(tasks):
    with _manual_lock:
        if _manual_status["state"] != "running":
            _manual_status.clear()
            _manual_status.update(state="running", message="Начинаю загрузку Redmine…")
            tasks.add_task(_run_manual_capture)
        return _manual_status.copy()


def _run_manual_capture():
    def progress(message):
        with _manual_lock:
            _manual_status.update(message=message)

    try:
        result = capture_hours(progress=progress)
    except Exception as error:
        with _manual_lock:
            _manual_status.update(state="error", message=safe_error(error))
    else:
        with _manual_lock:
            _manual_status.update(state="done", result=result)


def get_report(day=None):
    year_model_store.ensure_storage()
    with storage().connect() as conn:
        dates = conn.scalars(select(reports.c.day).order_by(reports.c.day.desc())).all()
        if day is None and dates:
            day = dates[0]
        report = conn.execute(select(reports).where(reports.c.day == day)).mappings().first() if day else None
        if day and not report:
            raise LookupError("За выбранную дату нет среза Redmine.")
        mapping, legacy_choices = {}, {}
        for key, project, center in conn.execute(select(centers.c.project_key, centers.c.project, directory.c.name)
                                                 .join(directory)):
            mapping[key] = center
            legacy_choices.setdefault(project_key(project), set()).add(center)
    items = report["items"] if report else []
    for item in items:
        if item.get("product"):
            item["center"] = mapping.get(project_key(item["project"], item["product"]), "")
        else:
            choices = legacy_choices.get(project_key(item["project"]), set())
            item["center"] = next(iter(choices)) if len(choices) == 1 else ""
            item["ambiguous"] = len(choices) > 1
    return {"dates": dates, "day": day, "items": items, "entries": report["entries"] if report else 0}


def transfer_source(conn, year):
    """Read one YTD capture, never derive monthly figures from older annual totals."""
    report = conn.execute(select(reports).where(
        reports.c.day.between(date(year, 1, 1), date(year, 12, 31))
    ).order_by(reports.c.day.desc()).limit(1)).mappings().first()
    if not report:
        return {"warning": f"Нет среза Redmine за {year} год."}
    if not report["items"] or any(not r.get("monthly_hours") or not r.get("product") for r in report["items"]):
        return {"warning": f"Нет помесячных часов. Получите новый срез Redmine за {year} год."}
    mapping = dict(conn.execute(select(centers.c.project_key, directory.c.name).join(directory)).all())
    rows = []
    for item in report["items"]:
        center = mapping.get(project_key(item["project"], item["product"]), "")
        if cost_centers.normalized(center) == "<центр затрат сотрудника>":
            continue
        rows.append({k: item[k] for k in ("user_id", "user", "product", "project", "monthly_hours")} | {"center": center})
    return {"day": report["day"].isoformat(), "captured_at": report["captured_at"].isoformat(), "rows": rows}


def list_centers():
    year_model_store.ensure_storage()
    with storage().connect() as conn:
        existing = conn.execute(select(centers.c.product, centers.c.project, centers.c.center_id, directory.c.name.label("center"))
                                .join(directory)).mappings().all()
        latest = conn.scalar(select(reports.c["items"]).order_by(reports.c.day.desc()).limit(1)) or []
    return {"items": [dict(row) for row in existing], "projects": sorted({r["project"] for r in latest}),
            "products": sorted({r["product"] for r in latest if r.get("product")})}


def save_centers(rows, *, only_unassigned=False, create_missing=False):
    year_model_store.ensure_storage()
    with storage().begin() as conn:
        cost_centers.lock(conn)
        keys = {project_key(row["project"], row.get("product")) for row in rows}
        legacy_keys = {project_key(row["project"]) for row in rows if row.get("product")}
        unqualified = {project_key(row["project"]) for row in rows if not row.get("product")}
        if unqualified:
            qualified = {project_key(p) for p in conn.scalars(select(centers.c.project)
                                                             .where(centers.c.product.is_not(None)))}
            if (qualified | legacy_keys) & unqualified:
                raise ValueError("Для проекта уже есть привязки по продуктам. Укажите продукт.")
        # Replace legacy name-only bindings in the same transaction as the first qualified rows.
        keys = list(keys | legacy_keys)
        for i in range(0, len(keys), 500):
            match = centers.c.project_key.in_(keys[i:i+500])
            if only_unassigned:
                if conn.scalar(select(centers.c.project).where(match).limit(1)):
                    raise ValueError("Центр затрат уже назначен. Обновите данные и проверьте привязку.")
            else:
                conn.execute(delete(centers).where(match))
        catalog = cost_centers.Catalog(conn)
        unique = {}
        for row in rows:
            key = project_key(row["project"], row.get("product"))
            if bool(row.get("center_id")) == bool(row.get("center")):
                raise ValueError("Выберите существующий центр затрат. При необходимости откройте список заново.")
            center_id, name = catalog.resolve(row.get("center_id"), row.get("center"),
                                              create=create_missing and not only_unassigned)
            if key in unique and unique[key]["center_id"] != center_id:
                raise ValueError(f'Для проекта «{row["project"]}» указаны разные центры затрат.')
            unique[key] = {"project_key": key, "product": row.get("product"), "project": row["project"],
                           "center_id": center_id, "center": name}
        conn.execute(insert(centers), list(unique.values()))
    return {"saved": len(unique)}
