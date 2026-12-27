"""Append-only annual planning storage, shared by all application users."""

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
import hashlib
import json
from threading import Lock
from uuid import uuid4

from sqlalchemy import (
    Column, DateTime, ForeignKey, Index, Integer, JSON, MetaData, String, Table,
    UniqueConstraint, func, insert, inspect, select, text, update,
)

from src.redmine import cost_centers, db
from src.redmine.dates import getSnapshotTimezone
from src.redmine.year_model_references import renamed_notes
from src.redmine.year_model_teams import CALCULATED_ROLES, LEGACY_TEAM_NAMES, TEAM_NAMES, default_roles

metadata = MetaData()
entities = Table(
    "year_model_entities", metadata,
    Column("id", String(36), primary_key=True),
    Column("year", Integer, nullable=False, index=True),
    Column("kind", String(16), nullable=False),
    Column("seed_key", String(80), unique=True),
)
versions = Table(
    "year_model_versions", metadata,
    Column("id", Integer, primary_key=True, autoincrement=True),
    Column("entity_id", String(36), ForeignKey("year_model_entities.id"), nullable=False),
    Column("revision", Integer, nullable=False),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
    Column("actor", String(320), nullable=False),
    Column("data", JSON, nullable=False),
    UniqueConstraint("entity_id", "revision", name="uq_year_model_entity_revision"),
)
Index("ix_year_model_versions_snapshot", versions.c.entity_id, versions.c.recorded_at, versions.c.id)
imports = Table(
    "year_model_initial_imports", metadata,
    Column("year", Integer, primary_key=True),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
    Column("actor", String(320), nullable=False),
)
transfer_details = Table(
    "year_model_transfer_details", metadata,
    Column("id", String(36), primary_key=True),
    Column("entity_id", ForeignKey(entities.c.id), nullable=False),
    Column("month", Integer, nullable=False),
    Column("data", JSON, nullable=False),
)
view_settings = Table(
    "year_model_view_settings", metadata,
    Column("user_login", String(320), primary_key=True),
    Column("selected_year", Integer, nullable=True),
    Column("collapsed_directions", JSON, nullable=False),
    Column("deviation_percent", String(40), nullable=False, server_default="1"),
)
_schema_lock = Lock()
_ready_engine = None


def merge_crm_note(note, url):
    note = str(note or "")
    url = str(url or "").strip()
    if not url:
        return note
    # Move only an identical active link, never a commented or excluded line.
    lines = note.splitlines(keepends=True)
    remainder = "".join(line for line in lines if line.strip() != url)
    return url + ("\n" + remainder if remainder else "")


def get_engine():
    if db.engine is None:
        raise RuntimeError("DATABASE_URL is not set")
    return db.engine


@dataclass
class CrmSnapshots:
    deal_date: str
    invoice_date: str | None
    deals: dict
    invoices: dict
    stage_catalog: dict = field(default_factory=dict)

    @property
    def dates(self):
        return {"deals": self.deal_date, "invoices": self.invoice_date}


class SnapshotUnavailable(ValueError):
    pass


def _snapshot_item(row):
    item = dict(row)
    labels = item.get("product_labels")
    if isinstance(labels, str):
        labels = json.loads(labels)
    if labels is None:
        # Older snapshots only kept the names joined by the capture formatter.
        labels = [label.strip() for key in ("kot_products", "products", "energy_products")
                  for label in (item.get(key) or "").split(", ") if label.strip()] or None
    item["product_labels"] = labels
    return item


@contextmanager
def _crm_connection():
    engine = get_engine()
    if engine.dialect.name == "postgresql":
        db.ensureBitrixDealSnapshotTables()
    with engine.connect() as conn:
        # Replacing a day's snapshot reuses its run ID. Read runs and items in one consistent view.
        if engine.dialect.name == "postgresql":
            conn = conn.execution_options(isolation_level="REPEATABLE READ")
        yield conn


def _read_crm_snapshots(conn, as_of, *, current=None, compare=False):
    params = {"as_of": date.fromisoformat(as_of)}
    deal_run = conn.execute(text("""
        SELECT id, captured_for_date, total_deals, stage_catalog FROM bitrix_deal_snapshot_runs
        WHERE captured_for_date <= :as_of ORDER BY captured_for_date DESC, id DESC LIMIT 1
    """), params).mappings().first()
    invoice_run = conn.execute(text("""
        SELECT id, captured_for_date, total_items FROM bitrix_crm_snapshot_runs
        WHERE entity_type = 'invoice' AND captured_for_date <= :as_of
        ORDER BY captured_for_date DESC, id DESC LIMIT 1
    """), params).mappings().first()
    if not deal_run or (not invoice_run and not current):
        missing = " и ".join(label for label, run in (("сделок", deal_run), ("счетов", invoice_run)) if not run)
        raise SnapshotUnavailable(f"Нет сохраненного среза {missing} на {as_of} или ранее. Выберите более позднюю дату.")
    deal_date = str(deal_run["captured_for_date"])
    if current and deal_date == current.deal_date:
        deals = current.deals
    else:
        deals = {row["deal_id"]: _snapshot_item(row) for row in conn.execute(text("""
            SELECT deal_id, title, products, product_labels, category_id, category_name, stage_id, stage_name,
                   opportunity, currency_id, company_id, company_name, assigned_by_id, assigned_by_name
            FROM bitrix_deal_snapshot_items WHERE snapshot_run_id = :run
        """), {"run": deal_run["id"]}).mappings()}
    invoice_date = str(invoice_run["captured_for_date"]) if invoice_run else None
    if not invoice_run:
        invoices = {}
    elif current and current.invoice_date == invoice_date:
        invoices = current.invoices
    else:
        # Even an undated invoice or an invoice for another year prevents using the deal amount.
        details = """ , close_date, opportunity, amount_includes_vat, status_id, status_name,
                      assigned_by_id, assigned_by_name, company_id, company_name, pipeline_stage_invoice""" if compare else ""
        invoices = {row["item_id"]: _snapshot_item(row) for row in conn.execute(text(f"""
            SELECT item_id, title, deal_id, begin_date, amount_without_vat, currency_id,
                   kot_products, products, energy_products, product_labels {details}
            FROM bitrix_crm_snapshot_items WHERE snapshot_run_id = :run AND entity_type = 'invoice'
        """), {"run": invoice_run["id"]}).mappings()}
    if len(deals) != deal_run["total_deals"] or (invoice_run and len(invoices) != invoice_run["total_items"]):
        raise SnapshotUnavailable("Сохраненный срез сделок или счетов неполный. Проверьте срезы за выбранную дату.")
    catalog = deal_run["stage_catalog"]
    if isinstance(catalog, str):
        catalog = json.loads(catalog)
    return CrmSnapshots(deal_date, invoice_date, deals, invoices, catalog or {})


def read_crm_snapshots(as_of):
    with _crm_connection() as conn:
        return _read_crm_snapshots(conn, as_of)


def read_crm_comparison(as_of, comparison_date):
    """Read both sides consistently; a missing baseline must not stop today's CRM check."""
    with _crm_connection() as conn:
        current = _read_crm_snapshots(conn, as_of, compare=True)
        if not comparison_date:
            previous = conn.execute(text("""
                SELECT MAX(captured_for_date) FROM bitrix_deal_snapshot_runs WHERE captured_for_date < :day
            """), {"day": date.fromisoformat(current.deal_date)}).scalar()
            if not previous:
                return current, None, "Нет предыдущего среза сделок."
            comparison_date = str(previous)
        try:
            baseline = _read_crm_snapshots(conn, comparison_date, current=current, compare=True)
        except SnapshotUnavailable as exc:
            return current, None, str(exc)
        return current, baseline, None


def ensure_storage():
    global _ready_engine
    engine = get_engine()
    if _ready_engine is engine:
        return
    with _schema_lock:
        if _ready_engine is engine:
            return
        with engine.begin() as conn:
            if engine.dialect.name == "postgresql":
                conn.execute(text("SELECT pg_advisory_xact_lock(7252027)"))
            metadata.create_all(conn)
            if "deviation_percent" not in {column["name"] for column in inspect(conn).get_columns("year_model_view_settings")}:
                conn.execute(text("ALTER TABLE year_model_view_settings ADD COLUMN deviation_percent VARCHAR(40) NOT NULL DEFAULT '1'"))
            catalog = cost_centers.ensure_schema(conn)
            # Backfill all existing years once per process. Year locks and role identities
            # make the operation safe to repeat, including across simultaneous workers.
            for year in conn.execute(select(entities.c.year).distinct().order_by(entities.c.year)).scalars().all():
                lock_year(conn, year)
                _ensure_default_teams(conn, year, "system:year-model-teams", datetime.now(UTC))
                _migrate_crm_links(conn, year)
            for team in _active_teams(conn):
                if not team.get("team_role") and not team.get("center_id"):
                    key, name = catalog.resolve(name=team["name"], create=True)
                    _link_team(conn, team, key, name, "system:cost-centers", datetime.now(UTC))
        _ready_engine = engine


def lock_year(conn, year):
    # Serializes parent/child edits as well as first-time year creation across workers.
    if conn.dialect.name == "postgresql":
        conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": 7260000 + year})


def _topic_with_crm_note(item):
    if item["kind"] != "topic" or "url" not in item:
        return item
    result = dict(item)
    result["note"] = merge_crm_note(result.get("note"), result.pop("url"))
    return result


def _migrate_crm_links(conn, year):
    now = datetime.now(UTC)
    for item in snapshot(conn, year):
        if item["kind"] != "topic" or not str(item.get("url") or "").strip():
            continue
        data = {key: value for key, value in _topic_with_crm_note(item).items()
                if key not in {"id", "kind", "year", "revision", "recorded_at", "actor"}}
        conn.execute(insert(versions).values(entity_id=item["id"], revision=item["revision"] + 1,
                                             recorded_at=now, actor="system:year-model-crm-note", data=data))


def read_view_settings(login):
    ensure_storage()
    with get_engine().connect() as conn:
        row = conn.execute(select(view_settings).where(view_settings.c.user_login == login)).mappings().first()
    return {"selected_year": row["selected_year"] if row else None,
            "collapsed_directions": row["collapsed_directions"] if row else [],
            "deviation_percent": float(row["deviation_percent"]) if row else 1}


def save_view_settings(login, selected_year=None, direction_id=None, collapsed=None, deviation_percent=None):
    ensure_storage()
    with get_engine().begin() as conn:
        if conn.dialect.name == "postgresql":
            # Also serializes the initial INSERT and independent patches from multiple tabs.
            key = int.from_bytes(hashlib.sha256(("year-model-view:" + login).encode()).digest()[:8], "big", signed=True)
            conn.execute(text("SELECT pg_advisory_xact_lock(:key)"), {"key": key})
        row = conn.execute(select(view_settings).where(view_settings.c.user_login == login).with_for_update()).mappings().first()
        saved = {"selected_year": row["selected_year"] if row else None,
                 "collapsed_directions": list(row["collapsed_directions"]) if row else [],
                 "deviation_percent": row["deviation_percent"] if row else "1"}
        if deviation_percent is not None:
            saved["deviation_percent"] = str(deviation_percent)
        if selected_year is not None:
            saved["selected_year"] = selected_year
        if direction_id is not None:
            if not conn.execute(select(entities.c.id).where(entities.c.id == direction_id, entities.c.kind == "direction")).first():
                raise LookupError("Направление не найдено")
            ids = set(saved["collapsed_directions"])
            ids.add(direction_id) if collapsed else ids.discard(direction_id)
            saved["collapsed_directions"] = sorted(ids)
        if row:
            conn.execute(update(view_settings).where(view_settings.c.user_login == login).values(**saved))
        else:
            conn.execute(insert(view_settings).values(user_login=login, **saved))
        return {**saved, "deviation_percent": float(saved["deviation_percent"])}


def _create(conn, year, kind, data, actor, now, seed_key=None):
    entity_id = str(uuid4())
    conn.execute(insert(entities).values(id=entity_id, year=year, kind=kind, seed_key=seed_key))
    conn.execute(insert(versions).values(
        entity_id=entity_id, revision=1, recorded_at=now, actor=actor, data=data,
    ))
    return entity_id


def _ensure_default_teams(conn, year, actor, now):
    current = snapshot(conn, year)
    added = 0
    for direction in (item for item in current if item["kind"] == "direction"):
        children = [item for item in current if item["kind"] == "team" and item["direction_id"] == direction["id"]]
        for role in default_roles(direction):
            existing = next((item for item in children if item.get("team_role") == role), None)
            if existing and existing["name"] != LEGACY_TEAM_NAMES.get(role):
                continue
            # Keep the original entity and append one revision for a renamed role.
            if not existing:
                names = (TEAM_NAMES[role], LEGACY_TEAM_NAMES.get(role))
                existing = next((item for item in children if not item.get("team_role") and item["name"] in names), None)
            if existing:
                data = {key: value for key, value in existing.items()
                        if key not in {"id", "kind", "year", "revision", "recorded_at", "actor"}}
                data.update(team_role=role, name=TEAM_NAMES[role])
                data.pop("center_id", None)
                if role in CALCULATED_ROLES:
                    for field in ("monthly_cost", "monthly_costs", "previous_year_cost", "next_year_cost"):
                        data.pop(field, None)
                conn.execute(insert(versions).values(entity_id=existing["id"], revision=existing["revision"] + 1,
                                                     recorded_at=now, actor=actor, data=data))
                existing["team_role"] = role
            else:
                data = {"name": TEAM_NAMES[role], "direction_id": direction["id"], "team_role": role,
                        "note": "", "attention": False}
                if role not in CALCULATED_ROLES:
                    data.update(monthly_cost="0", monthly_costs=["0"] * 12)
                _create(conn, year, "team", data, actor, now)
                added += 1
    return added


def plan_revision(items):
    """Bind confirmation to all active records, independent of filters and row order."""
    revisions = sorted((item["id"], item["revision"]) for item in items)
    return hashlib.sha256(json.dumps(revisions).encode()).hexdigest()


class PlanExists(FileExistsError):
    def __init__(self, year, items, imported):
        super().__init__(f"План на {year} год уже существует. Данные не изменены.")
        self.revision = plan_revision(items)
        self.imported = imported


def _delete_plan(conn, year, current, revision, actor, now):
    if not current or plan_revision(current) != revision:
        raise FileExistsError(f"План на {year} год изменился. Обновите данные и повторите операцию.")
    # Preserve dated snapshots and release the active plan's initialization markers.
    meta = {"id", "kind", "year", "revision", "recorded_at", "actor"}
    conn.execute(insert(versions), [
        {"entity_id": item["id"], "revision": item["revision"] + 1, "actor": actor, "recorded_at": now,
         "data": {**{k: v for k, v in item.items() if k not in meta}, "deleted": True}}
        for item in current
    ])
    conn.execute(update(entities).where(entities.c.year == year, entities.c.seed_key == f"company-{year}")
                 .values(seed_key=None))
    conn.execute(imports.delete().where(imports.c.year == year))


def delete_plan(year, revision, actor):
    ensure_storage()
    with get_engine().begin() as conn:
        lock_year(conn, year)
        current = snapshot(conn, year)
        _delete_plan(conn, year, current, revision, actor, datetime.now(UTC))
        return len(current)


def import_initial(year, records, actor, validate, *, company=None, replace_revision=None):
    """Keep confirmed replacement and creation under one year lock and transaction."""
    ensure_storage()
    with get_engine().begin() as conn:
        cost_centers.lock(conn)
        lock_year(conn, year)
        current = snapshot(conn, year)
        now = datetime.now(UTC)
        if replace_revision is not None:
            _delete_plan(conn, year, current, replace_revision, actor, now)
        elif current:
            imported = conn.execute(select(imports.c.year).where(imports.c.year == year)).first()
            raise PlanExists(year, current, imported is not None)
        company_data = {"name": "Компания", "target": "0", "company": True, "order": 9999, "note": "", "attention": False}
        if company is not None:
            company_data = validate("direction", company, [], company_data)
        company_id = _create(conn, year, "direction", company_data, actor, now, f"company-{year}")
        ids = {"company": company_id}
        current = [{**company_data, "id": company_id, "kind": "direction"}]
        catalog = cost_centers.Catalog(conn)
        for record in sorted(records, key=lambda item: item["kind"] != "direction"):
            key, kind = record["key"], record["kind"]
            if not key or key in ids:
                raise ValueError("Ключи импортируемых записей должны быть уникальными; company зарезервирован")
            data = dict(record["data"])
            if kind != "direction":
                if record.get("direction_key") not in ids:
                    raise ValueError("Не найдено направление импортируемой записи")
                data["direction_id"] = ids[record["direction_key"]]
            if kind == "team" and not data.get("team_role"):
                # A backup may outlive the center or come from a different database.
                key = data.get("center_id")
                if isinstance(key, str) and key not in catalog.by_id:
                    key = None
                data["center_id"], data["name"] = catalog.resolve(key, data.get("name"), create=True)
            clean = validate(kind, data, current, None)
            entity_id = _create(conn, year, kind, clean, actor, now)
            ids[key] = entity_id
            current.append({**clean, "id": entity_id, "kind": kind})
        conn.execute(insert(imports).values(year=year, recorded_at=now, actor=actor))
        added = _ensure_default_teams(conn, year, actor, now)
        return {"already_imported": False, "created": len(current) + added}


def cutoff_for(as_of: date):
    return datetime.combine(as_of + timedelta(days=1), time.min, getSnapshotTimezone()).astimezone(UTC)


def _serialize(row):
    stamp = row["recorded_at"]
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=UTC)
    return {**row["data"], "id": row["entity_id"], "kind": row["kind"], "year": row["year"],
            "revision": row["revision"], "recorded_at": stamp.isoformat(), "actor": row["actor"]}


def snapshot(conn, year, cutoff=None, include_deleted=False, *, kind=None):
    latest = select(versions.c.entity_id, func.max(versions.c.id).label("version_id")).join(
        entities, entities.c.id == versions.c.entity_id,
    )
    if year is not None:
        latest = latest.where(entities.c.year == year)
    if kind is not None:
        latest = latest.where(entities.c.kind == kind)
    if cutoff is not None:
        latest = latest.where(versions.c.recorded_at < cutoff)
    latest = latest.group_by(versions.c.entity_id).subquery()
    rows = conn.execute(select(versions, entities.c.kind, entities.c.year).join(
        latest, versions.c.id == latest.c.version_id,
    ).join(entities, entities.c.id == versions.c.entity_id)).mappings()
    items = [_serialize(row) for row in rows]
    return [item for item in items if include_deleted or not item.get("deleted")]


def _active_teams(conn):
    return snapshot(conn, None, kind="team")


def _link_team(conn, team, center_id, name, actor, now):
    data = {k: v for k, v in team.items() if k not in {"id", "kind", "year", "revision", "recorded_at", "actor"}}
    data.update(center_id=center_id, name=name)
    conn.execute(insert(versions).values(entity_id=team["id"], revision=team["revision"] + 1,
                                         recorded_at=now, actor=actor, data=data))


def list_cost_centers():
    ensure_storage()
    directory, projects = cost_centers.directory, cost_centers.projects
    with get_engine().connect() as conn:
        rows = conn.execute(select(directory.c.id, directory.c.name, func.count(projects.c.project_key))
                            .outerjoin(projects).group_by(directory.c.id, directory.c.name))
        result = {key: {"id": key, "name": name, "projects": count, "teams": 0} for key, name, count in rows}
        for team in _active_teams(conn):
            if team.get("center_id") in result:
                result[team["center_id"]]["teams"] += 1
    return sorted(result.values(), key=lambda row: row["name"].casefold())


def cost_center_links(center_id, kind):
    ensure_storage()
    directory, projects = cost_centers.directory, cost_centers.projects
    with get_engine().connect() as conn:
        name = conn.scalar(select(directory.c.name).where(directory.c.id == center_id))
        if name is None:
            raise LookupError("Центр затрат не найден.")
        if kind == "projects":
            rows = conn.execute(select(projects.c.product, projects.c.project).where(projects.c.center_id == center_id))
            items = [dict(row) for row in rows.mappings()]
            items.sort(key=lambda row: ((row["product"] or "").casefold(), row["project"].casefold()))
        else:
            teams = [team for team in _active_teams(conn) if team.get("center_id") == center_id]
            directions = {d["id"]: d["name"] for d in snapshot(conn, None, kind="direction")}
            items = [{"year": team["year"], "direction": directions.get(team["direction_id"], "Не найдено"),
                      "team": team["name"]} for team in teams]
            items.sort(key=lambda row: (-row["year"], row["direction"].casefold(), row["team"].casefold()))
    return {"name": name, "items": items}


def edit_cost_center(actor, name=None, *, center_id=None, delete=False, expected_name=None):
    ensure_storage()
    directory, projects = cost_centers.directory, cost_centers.projects
    with get_engine().begin() as conn:
        cost_centers.lock(conn)
        catalog = cost_centers.Catalog(conn)
        if center_id is not None:
            if center_id not in catalog.by_id:
                raise LookupError("Центр затрат не найден.")
            if expected_name is not None and expected_name != catalog.by_id[center_id]:
                raise FileExistsError("Название уже изменилось. Обновите страницу.")
        if not delete:
            values = cost_centers.center_values(name)
            if catalog.by_name.get(values["name_key"]) not in (None, center_id):
                raise ValueError("Центр затрат с таким названием уже есть.")
            if center_id is None:
                key, _ = catalog.resolve(name=name, create=True)
                return {"id": key}
            if values["name"] == catalog.by_id[center_id]:
                return {"id": center_id}
        years = select(entities.c.year).where(entities.c.kind == "team").distinct().order_by(entities.c.year)
        for year in conn.scalars(years).all():
            lock_year(conn, year)
        teams = _active_teams(conn)
        linked = [team for team in teams if team.get("center_id") == center_id]
        match = projects.c.center_id == center_id
        if delete:
            if linked or conn.scalar(select(projects.c.project_key).where(match).limit(1)):
                raise ValueError("Центр затрат используется в проектах или командах. Сначала измените привязки.")
            conn.execute(directory.delete().where(directory.c.id == center_id))
        else:
            directions = {team["direction_id"] for team in linked}
            if any(team.get("team_role") and team["direction_id"] in directions
                   and cost_centers.normalized(team["name"]) == values["name_key"] for team in teams):
                raise ValueError("В направлении уже есть обязательная строка с таким названием.")
            conn.execute(update(directory).where(directory.c.id == center_id).values(**values))
            conn.execute(update(projects).where(match).values(center=values["name"]))
            now = datetime.now(UTC)
            for team in linked:
                _link_team(conn, team, center_id, values["name"], actor, now)
        return {"id": center_id}


def read_snapshot(year, as_of):
    ensure_storage()
    with get_engine().connect() as conn:
        items = snapshot(conn, year, cutoff_for(as_of))
        years = list(conn.execute(select(entities.c.year).distinct().order_by(entities.c.year)).scalars())
    return [_topic_with_crm_note(item) for item in items], years


def read_history(entity_id, as_of):
    ensure_storage()
    with get_engine().connect() as conn:
        rows = conn.execute(select(versions, entities.c.kind, entities.c.year).join(
            entities, entities.c.id == versions.c.entity_id,
        ).where(versions.c.entity_id == entity_id, versions.c.recorded_at < cutoff_for(as_of)).order_by(
            versions.c.revision.desc(),
        )).mappings()
        return [_serialize(row) for row in rows]


def transfer_team(conn, team_id, cutoff, revision):
    row = conn.execute(select(versions, entities.c.year, entities.c.kind).join(
        entities, entities.c.id == versions.c.entity_id,
    ).where(versions.c.entity_id == team_id, versions.c.recorded_at < cutoff)
        .order_by(versions.c.id.desc()).limit(1)).mappings().first()
    if not row or row["data"].get("deleted"):
        raise LookupError("Команда не найдена.")
    if revision is not None and row["revision"] != revision:
        raise FileExistsError("План изменился. Обновите страницу для просмотра расшифровки.")
    return _serialize(row)


def transfer_rows(conn, teams, months):
    refs = {key: (team["id"], int(m)) for team in teams for m, key in team.get("transfer_refs", {}).items()
            if int(m) in months}
    if not refs:
        return
    t = transfer_details.c
    for row in conn.execute(select(transfer_details).where(t.id.in_(refs.keys()))):
        if refs[row.id] == (row.entity_id, row.month):
            yield row.entity_id, row.month, row.data


def save_transfer_detail(conn, team, month, detail):
    key = team.get("transfer_refs", {}).get(str(month))
    if key and conn.scalar(select(transfer_details.c.data).where(transfer_details.c.id == key)) == detail:
        return key
    key = str(uuid4())
    conn.execute(insert(transfer_details).values(id=key, entity_id=team["id"], month=month, data=detail))
    return key


def update_team_costs(year, actor, prepare, *, transfers=False):
    """Validate all team revisions under the year lock before appending any changes."""
    ensure_storage()
    with get_engine().begin() as conn:
        if transfers:
            cost_centers.lock(conn)
            if conn.dialect.name == "postgresql":
                conn.execute(text("SELECT pg_advisory_xact_lock(7352011)"))
        lock_year(conn, year)
        changes = prepare(conn, snapshot(conn, year))
        if changes:
            now = datetime.now(UTC)
            conn.execute(insert(versions), [
                {"entity_id": team["id"], "revision": team["revision"] + 1,
                 "recorded_at": now, "actor": actor, "data": data}
                for team, data in changes
            ])
        return sum(item["kind"] == "team" for item, _ in changes)


def save(year, kind, data, actor, validate, entity_id=None, revision=None, delete=False):
    ensure_storage()
    with get_engine().begin() as conn:
        if kind == "team":
            cost_centers.lock(conn)
        lock_year(conn, year)
        current = snapshot(conn, year)
        old = next((item for item in current if item["id"] == entity_id), None)
        if entity_id and (old is None or old["kind"] != kind):
            raise LookupError("Запись не найдена")
        if old and old["revision"] != revision:
            raise FileExistsError("Запись уже изменена другим пользователем. Обновите страницу и повторите изменения.")
        if kind == "team" and not delete and not (old or {}).get("team_role"):
            key, name = cost_centers.Catalog(conn).resolve(data.get("center_id"), data.get("name"))
            data = {**data, "center_id": key, "name": name}
        clean = validate(data, current, old, delete)
        now = datetime.now(UTC)
        if old:
            notes = {} if delete else renamed_notes(current, old, clean)
            if entity_id in notes:
                clean["note"] = notes.pop(entity_id)
            conn.execute(insert(versions).values(
                entity_id=entity_id, revision=revision + 1, recorded_at=now, actor=actor, data=clean,
            ))
            for item in current:
                if item["id"] not in notes:
                    continue
                updated = {key: value for key, value in item.items()
                           if key not in {"id", "kind", "year", "revision", "recorded_at", "actor"}}
                updated["note"] = notes[item["id"]]
                conn.execute(insert(versions).values(entity_id=item["id"], revision=item["revision"] + 1,
                                                     recorded_at=now, actor=actor, data=updated))
            if delete and kind == "direction":
                # Validation allows removing only empty built-in rows with their direction.
                for child in current:
                    if child.get("direction_id") == entity_id and child.get("team_role"):
                        child_data = {key: value for key, value in child.items()
                                      if key not in {"id", "kind", "year", "revision", "recorded_at", "actor"}}
                        conn.execute(insert(versions).values(entity_id=child["id"], revision=child["revision"] + 1,
                                                             recorded_at=now, actor=actor, data={**child_data, "deleted": True}))
        else:
            entity_id = _create(conn, year, kind, clean, actor, now)
        # Each populated year always has exactly one Company lane.
        if not any(item.get("company") for item in current) and not clean.get("company"):
            _create(conn, year, "direction", {
                "name": "Компания", "company": True, "order": 9999, "target": "0", "note": "", "attention": False,
            }, actor, now, f"company-{year}")
        _ensure_default_teams(conn, year, actor, now)
        return entity_id
