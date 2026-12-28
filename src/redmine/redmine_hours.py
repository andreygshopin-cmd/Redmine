"""Year-to-date hours by Redmine project and user, independent of tracked issue snapshots."""

from calendar import monthrange
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import UTC, date, datetime
from decimal import Decimal, InvalidOperation
from hashlib import sha256
from threading import Lock
from time import monotonic, sleep

from requests import RequestException
from sqlalchemy import Column, Date, DateTime, Integer, JSON, MetaData, String, Table, delete, insert, select, text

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
# Checkpoints are separate from published reports: a project lookup failure
# must neither discard validated months nor expose an incomplete snapshot.
month_cache = Table(
    "year_model_redmine_time_cache", metadata,
    Column("month", Date, primary_key=True),
    Column("source", String(64), nullable=False),
    Column("through", Date, nullable=False),
    Column("data", JSON, nullable=False),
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
        "from": start.isoformat(), "to": end.isoformat(), "sort": "updated_on:desc,id:asc",
        "limit": limit, "offset": offset,
    }, timeout=(10, 90), allow_redirects=False)


def _checkpoint(start, end, source):
    if not source:
        return None
    with storage().connect() as conn:
        cached = conn.scalar(select(month_cache.c.data).where(
            month_cache.c.month == start, month_cache.c.source == source, month_cache.c.through <= end))
        # Older records omitted spent_on; never mix them with daily checkpoints.
        return cached if cached and cached.get("daily") else None


def _save_checkpoint(start, end, source, records, projects, users, newest, checked):
    data = {"daily": True, "records": records, "projects": projects, "users": users, "newest": newest,
            "checked": checked.isoformat(), "through": end.isoformat()}
    with storage().begin() as conn:
        if conn.dialect.name == "postgresql":
            conn.execute(text("SELECT pg_advisory_xact_lock(7352012)"))
        conn.execute(delete(month_cache).where(month_cache.c.month == start))
        if records:
            conn.execute(insert(month_cache).values(month=start, through=end, source=source, data=data))


def _updated(row):
    try:
        value = datetime.fromisoformat(row["updated_on"])
        return value.timestamp() if value.tzinfo else None
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def _aggregate(records, projects, users):
    totals = {}
    for project_id, user_id, hours, spent in records.values():
        item = totals.setdefault((project_id, user_id), {
            "project_id": project_id, "project": projects[str(project_id)],
            "user_id": user_id, "user": users[str(user_id)], "hours": Decimal(0), "daily_hours": {},
        })
        item["hours"] += Decimal(hours)
        daily = item["daily_hours"]
        daily[spent] = daily.get(spent, Decimal(0)) + Decimal(hours)
    return totals


class RefreshMonth(Exception):
    """Deletion, moved entry or unsupported change order: discard this month's checkpoint."""


def _verify_latest(session, url, start, end, expected, newest, stats):
    try:
        response = _time_page(session, url, start, end, 0, 1)
        if response.status_code != 200:
            raise HoursPageError(f"Контрольная проверка Redmine: HTTP {response.status_code}.")
        page = response.json()
        stats["downloaded"] += len(page["time_entries"])
        if int(page["total_count"]) == expected and _updated(page["time_entries"][0]) == newest:
            return
    except HoursPageError:
        raise
    except (RequestException, KeyError, TypeError, IndexError, ValueError):
        raise HoursPageError("Ошибка контрольной проверки месяца в Redmine.") from None
    raise HoursPageError("За время загрузки в Redmine изменились записи месяца.")


def _collect_month(sessions, pool, url, start, end, previous_ids, progress, limit, cached, stats):
    records = cached["records"].copy() if cached else {}
    projects = cached["projects"].copy() if cached else {}
    users = cached["users"].copy() if cached else {}
    seen = set()
    newest = previous_stamp = None
    ordered = True
    legacy = cached is not None and cached["newest"] is None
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
            if not cached and not pending and page_size and page_size <= 1000 and len(sessions) > 1:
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
        stats["downloaded"] += received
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
        if legacy and received == expected:
            records.clear()
            legacy = False
            cached = None
        if cached and (expected < len(records) or (legacy and expected != len(records))):
            raise RefreshMonth
        for row in rows:
            try:
                entry_id = int(row["id"])
                spent = date.fromisoformat(row["spent_on"])
                project, user = row["project"], row["user"]
                project_id, user_id = int(project["id"]), int(user["id"])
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
            stamp = _updated(row)
            if stamp is None or (previous_stamp is not None and stamp > previous_stamp):
                ordered = False
                if cached and not legacy:
                    raise RefreshMonth
            if newest is None:
                newest = stamp
            previous_stamp = stamp
            record = [project_id, user_id, str(amount), spent.day]
            if legacy and records.get(str(entry_id)) != record:
                raise RefreshMonth
            projects[str(project_id)], users[str(user_id)] = names
            records[str(entry_id)] = record
        # Include the entire timestamp boundary (Redmine timestamps can tie).
        # A count mismatch after merging by ID indicates deletions or moves.
        if legacy or (cached and rows and previous_stamp < cached["newest"]):
            break
        if offset % 5000 == 0 or len(seen) == expected:
            print(f"Redmine hours: {start:%Y-%m} {len(seen)} / {expected}", flush=True)
    if len(records) != expected:
        raise RefreshMonth
    ids = set(map(int, records))
    if not ids.isdisjoint(previous_ids):
        raise RefreshMonth
    if ordered and newest is not None and offset:
        _verify_latest(sessions[0], url, start, end, expected, newest, stats)
    return records, projects, users, newest if ordered and not legacy else None, ids, len(seen)


def read_hours(session, url, day, progress=None, *, extra_sessions=(), source=None, stats=None, full=False):
    if stats is None:
        stats = {}
    stats.update(downloaded=0, reused=0, incremental_months=0, full_months=0, cached_months=0, sampled_months=0)
    totals, seen = {}, set()
    for month in range(1, day.month + 1):
        start = day.replace(month=month, day=1)
        end = day if month == day.month else start.replace(day=monthrange(day.year, month)[1])
        cached = None if full else _checkpoint(start, end, source)
        if cached and cached["newest"] is None:
            # Older Redmine versions ignore updated_on sorting. Always read
            # the open month, rotate historical audits, and force a full
            # reread after a long gap (including the last day of the year).
            checked = date.fromisoformat(cached["checked"])
            if (month == day.month or cached["through"] != end.isoformat()
                    or (day - checked).days >= 14
                    or (day > checked and (day.toordinal() % (day.month-1) + 1 == month
                                           or (day.month, day.day) == (12, 31)))):
                cached = None
        for attempt in range(1, MONTH_RETRIES + 2):
            label = f"Месяц {start:%m.%Y}, попытка {attempt}/{MONTH_RETRIES + 1}."
            limit = TIME_PAGE_SIZE if attempt == 1 and not cached else RETRY_PAGE_SIZE

            def report(offset, expected, page_size):
                count = f"{offset} из {expected}" if expected is not None else str(offset)
                size = f"Redmine выдаёт по {page_size}." if page_size else f"Запрашиваем до {limit}."
                mode = "Проверяем изменения" if cached else "Загружено"
                progress(f"{label} {mode}: {count}. {size}")

            try:
                sessions = (session, *extra_sessions) if attempt == 1 else (session,)
                with ThreadPoolExecutor(max_workers=len(sessions)) as pool:
                    try:
                        result = _collect_month(sessions, pool, url, start, end, seen, report if progress else None,
                                                limit, cached, stats)
                    except RefreshMonth:
                        if not cached:
                            raise HoursPageError("Неполные данные за месяц.") from None
                        cached = None
                        limit = TIME_PAGE_SIZE
                        result = _collect_month(sessions, pool, url, start, end, seen, report if progress else None,
                                                limit, None, stats)
                records, projects, users, newest, ids, fetched = result
                if cached and cached["newest"] is None and fetched == len(records):
                    cached = None
                break
            except HoursPageError as error:
                cached = None
                print(f"Redmine hours: {label} {error}", flush=True)
                if attempt > MONTH_RETRIES:
                    raise HoursPageError(f"{label} {error}") from None
                sleep(2 ** (attempt - 1))

        # Never merge a partial attempt into the annual totals.
        if source and not (cached and cached["newest"] is None):
            if (not cached or newest != cached["newest"] or cached["records"] != records
                    or cached["projects"] != projects or cached["users"] != users):
                _save_checkpoint(start, end, source, records, projects, users, newest, day)
        stats["incremental_months" if cached else "full_months"] += 1
        if cached and newest is None:
            stats["sampled_months"] += 1
        if source and records:
            stats["cached_months"] += 1
        stats["reused"] += len(records) - fetched
        items = _aggregate(records, projects, users)
        seen.update(ids)
        for key, item in items.items():
            item["monthly_hours"] = totals.get(key, {}).get("monthly_hours", {})
            item["monthly_hours"][str(month)] = str(item["hours"])
            daily = item["daily_hours"]
            item["daily_hours"] = totals.get(key, {}).get("daily_hours", {})
            item["daily_hours"][str(month)] = {str(d): str(h) for d, h in daily.items()}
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


def _project_response(session, url, params=None, *, project_id=None):
    for attempt in range(MONTH_RETRIES + 1):
        try:
            response = session.get(url, params=params, timeout=(10, 60), allow_redirects=False)
            if response.status_code == 200:
                return response.json()
            reason = f"HTTP {response.status_code}"
            if response.status_code in (401, 403):
                raise PermissionError(f"Нет доступа к проектам Redmine: {reason}.")
            if response.status_code < 500 and response.status_code not in (408, 429):
                break
        except (RequestException, ValueError) as error:
            reason = type(error).__name__
        if attempt < MONTH_RETRIES:
            sleep(2 ** attempt)
    target = f"проект №{project_id}" if project_id else "список проектов"
    raise HoursPageError(f"Не удалось получить {target} Redmine: {reason}.")


def attach_products(session, url, items, progress=None):
    pending = {item["project_id"] for item in items}
    if not pending:
        return
    if progress:
        progress(f"Загружаем продукты проектов Redmine. Проектов: {len(pending)}.")
    base = url.rstrip("/") + "/projects"
    products = {}
    names = {}
    offset = 0
    while pending:
        try:
            page = _project_response(session, base + ".json", {"offset": offset, "limit": REDMINE_PROJECTS_PAGE_SIZE})
        except PermissionError as error:
            raise HoursPageError(str(error)) from None
        except HoursPageError as error:
            print(f"Redmine: {error} Fetching individual projects.", flush=True)
            if progress:
                progress(f"{error} Запрашиваем проекты по ID.")
            break
        rows = page.get("projects")
        if not rows or int(page.get("offset", offset)) != offset:
            break
        for project in rows:
            key = int(project["id"])
            if key in pending and (product := _product(project)) is not None:
                products[key] = product
                names[key] = project.get("name")
                pending.remove(key)
        offset += len(rows)
        if offset >= int(page.get("total_count", offset)):
            break
    # Closed projects and custom fields can be missing from the list endpoint.
    for index, key in enumerate(sorted(pending), 1):
        if progress:
            progress(f"Получаем продукт проекта №{key} по ID: {index} из {len(pending)}.")
        try:
            project = _project_response(session, f"{base}/{key}.json", project_id=key)["project"]
        except PermissionError as error:
            raise HoursPageError(f"Проект №{key}. {error}") from None
        if int(project["id"]) != key:
            raise HoursPageError(f"Redmine вернул другой проект вместо №{key}.")
        products[key] = _product(project)
        names[key] = project.get("name")
    if not any(products.values()):
        raise HoursPageError("В Redmine не найдено поле «Продукт» проектов (cf_70). Проверьте права доступа.")
    for item in items:
        item["product"] = products[item["project_id"]] or NO_PRODUCT
        if name := names[item["project_id"]]:
            item["project"] = name


@notify_sync("Redmine", "Затраченное время с начала года")
def capture_hours(progress=None, *, full=False):
    config = loadConfig()
    if not config.redmineUrl or not config.apiKey:
        raise RuntimeError("Не настроены REDMINE_URL и REDMINE_API_KEY.")
    day = getSnapshotBusinessDate()
    started = monotonic()
    stats = {}
    source = sha256((config.redmineUrl.rstrip("/") + "\0" + config.apiKey).encode()).hexdigest()
    with ExitStack() as stack:
        session, *extra = [stack.enter_context(buildSession(config.apiKey)) for _ in range(TIME_WORKERS)]
        items, count = read_hours(session, config.redmineUrl, day, progress, extra_sessions=extra,
                                  source=source, stats=stats, full=full)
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
        "duration_seconds": round(monotonic()-started, 1), **stats,
    }


_manual_lock = Lock()
_manual_status = {"state": "idle"}


def manual_status():
    with _manual_lock:
        return _manual_status.copy()


def start_manual_capture(tasks, *, full=False):
    with _manual_lock:
        if _manual_status["state"] != "running":
            _manual_status.clear()
            _manual_status.update(state="running", message="Начинаю загрузку Redmine…")
            tasks.add_task(_run_manual_capture, full)
        return _manual_status.copy()


def _run_manual_capture(full):
    def progress(message):
        with _manual_lock:
            _manual_status.update(message=message)

    try:
        result = capture_hours(progress=progress, full=full)
    except Exception as error:
        with _manual_lock:
            _manual_status.update(state="error", message=safe_error(error))
    else:
        with _manual_lock:
            _manual_status.update(state="done", result=result)


def _report_centers(conn, year):
    teams = year_model_store.snapshot(conn, year, kind="team")
    directions = cost_centers.team_directions(teams)
    names = {r["id"]: r["name"] for r in year_model_store.snapshot(conn, year, kind="direction")}
    options = {}
    for key, name in conn.execute(select(directory.c.id, directory.c.name)):
        normalized = cost_centers.normalized(name)
        ids = directions.get(normalized, set())
        reason = ""
        if normalized == cost_centers.EMPLOYEE_CENTER:
            reason = "Центр затрат сотрудника: по правилу переноса нет."
        elif not ids:
            reason = f"Нет команды этого центра в плане на {year} год."
        elif len(ids) > 1:
            reason = f"Несколько направлений в плане на {year} год: " + ", ".join(sorted(names[i] for i in ids))
        options[key] = {"name": name, "reason": reason, "direction": names[next(iter(ids))] if not reason else ""}
    return options, cost_centers.unique_directions(directions)


def _incomplete_report(items):
    return any(not r.get("monthly_hours") or not r.get("product") for r in items)


def get_report(day=None):
    year_model_store.ensure_storage()
    with storage().connect() as conn:
        dates = conn.scalars(select(reports.c.day).order_by(reports.c.day.desc())).all()
        if day is None and dates:
            day = dates[0]
        report = conn.execute(select(reports).where(reports.c.day == day)).mappings().first() if day else None
        if day and not report:
            raise LookupError("За выбранную дату нет среза Redmine.")
        items = report["items"] if report else []
        result = {"dates": dates, "day": day, "items": items, "entries": report["entries"] if report else 0}
        if not items:
            return result
        options, destinations = _report_centers(conn, day.year)
        result.update(center_options=options, destinations=destinations)
        mapping, legacy_choices = {}, {}
        for key, project, center_id in conn.execute(select(centers.c.project_key, centers.c.project, centers.c.center_id)):
            mapping[key] = center_id
            legacy_choices.setdefault(project_key(project), set()).add(center_id)
    incomplete = _incomplete_report(items)
    for item in items:
        item.pop("daily_hours", None)
        legacy = project_key(item["project"])
        center_id = mapping.get(project_key(item["project"], item.get("product")))
        if item.get("product"):
            if not center_id and legacy in mapping:
                item["legacy_id"] = mapping[legacy]
        else:
            choices = legacy_choices.get(legacy, set())
            center_id = next(iter(choices)) if len(choices) == 1 else None
            item["ambiguous"] = len(choices) > 1
        item["center_id"] = center_id
        item["center"] = options[center_id]["name"] if center_id else ""
        if cost_centers.normalized(item["center"]) == cost_centers.EMPLOYEE_CENTER:
            item["reason"] = ""
        elif incomplete:
            item["reason"] = "В срезе нет продуктов или помесячных часов. Нужен новый срез Redmine."
        elif center_id:
            item["reason"] = options[center_id]["reason"]
        elif "legacy_id" in item:
            item["reason"] = "Есть привязка без продукта. Уточните центр для этой пары."
        elif legacy in legacy_choices:
            item["reason"] = "Проект привязан к другому продукту. Нет привязки для этой пары."
        else:
            item["reason"] = "Не назначен центр затрат для продукта и проекта."
        item["can_reassign"] = bool(item["reason"]) and not incomplete
    return result


def _period_hours(item, start, end, captured):
    total = Decimal(0)
    for key, value in item["monthly_hours"].items():
        month = int(key)
        if not start.month <= month <= end.month:
            continue
        first = start.day if month == start.month else 1
        last = captured.day if month == captured.month else monthrange(start.year, month)[1]
        through = end.day if month == end.month else last
        if first == 1 and through == last:
            total += Decimal(value)
            continue
        daily = item.get("daily_hours", {}).get(key)
        if daily is None or sum(map(Decimal, daily.values())) != Decimal(value):
            raise ValueError(f"В срезе за {captured:%d.%m.%Y} нет точных часов по дням за {month:02d}.{start.year}. "
                             "Выберите полный месяц или получите новый срез Redmine за этот год.")
        total += sum(Decimal(h) for day, h in daily.items() if first <= int(day) <= through)
    return total


def analysis(start, end):
    """Resolve each year's project mappings, leaving employee matching to the CFO browser."""
    today = getSnapshotBusinessDate()
    if not 2000 <= start.year <= end.year <= 2100 or start > end:
        raise ValueError("Проверьте начало и конец периода.")
    month_end = today.replace(day=monthrange(today.year, today.month)[1])
    if start > today or end > month_end:
        raise ValueError("Начало периода не может быть позже сегодня, конец — позже конца текущего месяца.")
    year_model_store.ensure_storage()
    people, snapshots, directions = {}, [], set()
    with storage().connect() as conn:
        mapping = dict(conn.execute(select(centers.c.project_key, directory.c.name).join(directory)).all())
        for year in range(start.year, end.year + 1):
            first = max(start, date(year, 1, 1))
            last = min(end, date(year, 12, 31))
            report = conn.execute(select(reports.c.day, reports.c["items"]).where(
                reports.c.day.between(date(year, 1, 1), min(today, date(year, 12, 31)))
            ).order_by(reports.c.day.desc()).limit(1)).mappings().first()
            if not report or report["day"] < first:
                raise ValueError(f"Нет среза Redmine за выбранный период {year} года. "
                                 "Измените период или получите новый срез за этот год.")
            day = report["day"]
            # Only the default open month may end at the last available capture.
            if day < last and not (last == month_end and day.month == today.month):
                raise ValueError(f"Срез Redmine содержит данные только по {day:%d.%m.%Y}. "
                                 "Сократите период или получите новый срез за этот год.")
            if _incomplete_report(report["items"]):
                raise ValueError(f"В срезе за {day:%d.%m.%Y} нет продуктов или помесячных часов. Нужен новый срез Redmine.")
            snapshots.append(day)
            last = min(last, day)
            names = {d["id"]: d["name"] for d in year_model_store.snapshot(conn, year, kind="direction")}
            teams = year_model_store.snapshot(conn, year, kind="team")
            targets = cost_centers.unique_directions(cost_centers.team_directions(teams))
            by_center = {center: names[uid] for center, uid in targets.items() if uid in names}
            directions.update(names.values())
            for item in report["items"]:
                hours = _period_hours(item, first, last, day)
                if not hours:
                    continue
                uid = item["user_id"]
                person = people.setdefault(uid, {"user_id": uid, "hours": defaultdict(Decimal),
                                                  "own": Decimal(0), "unassigned": Decimal(0)})
                person["user"] = item["user"]
                center = cost_centers.normalized(mapping.get(project_key(item["project"], item["product"])))
                if center == cost_centers.EMPLOYEE_CENTER:
                    person["own"] += hours
                elif center in by_center:
                    person["hours"][by_center[center]] += hours
                else:
                    person["unassigned"] += hours
    return {"start": start, "end": end, "through": last, "snapshots": snapshots,
            "employee_directions": sorted(names.values()), "project_directions": sorted(directions),
            "centers": by_center, "people": list(people.values())}


def transfer_source(conn, year, *, day=None):
    """Read one YTD capture, never derive monthly figures from older annual totals."""
    query = select(reports).where(reports.c.day.between(date(year, 1, 1), date(year, 12, 31)))
    if day is not None:
        query = query.where(reports.c.day == day)
    report = conn.execute(query.order_by(reports.c.day.desc()).limit(1)).mappings().first()
    if not report:
        return {"warning": f"Нет среза Redmine за {year} год."}
    if not report["items"] or _incomplete_report(report["items"]):
        return {"warning": f"Нет помесячных часов. Получите новый срез Redmine за {year} год."}
    mapping = dict(conn.execute(select(centers.c.project_key, directory.c.name).join(directory)).all())
    rows = []
    for item in report["items"]:
        center = mapping.get(project_key(item["project"], item["product"]), "")
        if cost_centers.normalized(center) == cost_centers.EMPLOYEE_CENTER:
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


def save_centers(rows, *, only_unassigned=False, create_missing=False, expected_center_id=None):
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
        if expected_center_id is not None:
            if len(rows) != 1 or only_unassigned or create_missing:
                raise ValueError("Исправляйте по одной привязке за раз.")
            actual = conn.scalars(select(centers.c.center_id).where(centers.c.project_key.in_(keys))).all()
            if actual != [expected_center_id]:
                raise ValueError("Привязка уже изменилась. Обновите данные и повторите выбор.")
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
