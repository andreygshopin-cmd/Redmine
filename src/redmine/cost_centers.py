"""Shared cost centers. Keep display names in plan revisions for historical reports."""

from uuid import uuid4

from sqlalchemy import Column, ForeignKey, MetaData, String, Table, insert, inspect, select, text, update


metadata = MetaData()
directory = Table(
    "year_model_cost_centers", metadata,
    Column("id", String(36), primary_key=True),
    Column("name", String(255), nullable=False),
    Column("name_key", String(765), nullable=False, unique=True),
)
projects = Table(
    "year_model_project_centers", metadata,
    Column("project_key", String(512), primary_key=True),
    Column("project", String(255), nullable=False),
    Column("product", String(255)),
    Column("center", String(255), nullable=False),  # Required by the original schema.
    Column("center_id", ForeignKey(directory.c.id), nullable=False),
)


def lock(conn):
    # Acquire before any year locks when changing or assigning a center.
    if conn.dialect.name == "postgresql":
        conn.execute(text("SELECT pg_advisory_xact_lock(7352012)"))


def normalized(name):
    if name is not None and not isinstance(name, str):
        raise ValueError("Название центра затрат должно быть строкой.")
    return " ".join((name or "").split()).casefold()


EMPLOYEE_CENTER = "<центр затрат сотрудника>"


def team_directions(teams):
    """The report and the payroll transfer must resolve the same destination."""
    directions = {}
    for team in teams:
        if team.get("team_role") in (None, "company_achh"):
            directions.setdefault(normalized(team["name"]), set()).add(team["direction_id"])
    return directions


def unique_directions(directions):
    return {name: next(iter(ids)) for name, ids in directions.items() if len(ids) == 1}


def center_values(name):
    name = (name or "").strip()
    if not name or len(name) > 255 or any(ord(c) < 32 for c in name):
        raise ValueError("Укажите название центра затрат длиной до 255 символов.")
    return {"name": name, "name_key": normalized(name)}


class Catalog:
    """Index once per transaction, including centers added earlier in the same batch."""

    def __init__(self, conn):
        self.conn = conn
        self.by_id = {r.id: r.name for r in conn.execute(select(directory))}
        self.by_name = {normalized(name): key for key, name in self.by_id.items()}

    def resolve(self, center_id=None, name=None, *, create=False):
        if center_id is None:
            center_id = self.by_name.get(normalized(name))
            if center_id is None and create:
                values = center_values(name)
                center_id = str(uuid4())
                self.conn.execute(insert(directory).values(id=center_id, **values))
                self.by_name[values["name_key"]] = center_id
                self.by_id[center_id] = values["name"]
        if not isinstance(center_id, str) or center_id not in self.by_id:
            raise ValueError("Выберите существующий центр затрат. При необходимости откройте список заново.")
        return center_id, self.by_id[center_id]


def ensure_schema(conn):
    lock(conn)
    metadata.create_all(conn)
    columns = {col["name"]: col for col in inspect(conn).get_columns(projects.name)}
    if "product" not in columns:
        conn.execute(text("ALTER TABLE year_model_project_centers ADD COLUMN product VARCHAR(255)"))
    if "center_id" not in columns:
        conn.execute(text("ALTER TABLE year_model_project_centers ADD COLUMN center_id VARCHAR(36) "
                          "REFERENCES year_model_cost_centers(id)"))
    catalog = Catalog(conn)
    missing = conn.execute(select(projects.c.center).where(projects.c.center_id.is_(None))
                           .distinct().order_by(projects.c.center)).scalars().all()
    for label in missing:
        key, name = catalog.resolve(name=label, create=True)
        conn.execute(update(projects).where(projects.c.center == label, projects.c.center_id.is_(None))
                     .values(center_id=key, center=name))
    if conn.dialect.name == "postgresql" and columns.get("center_id", {}).get("nullable", True):
        conn.execute(text("ALTER TABLE year_model_project_centers ALTER COLUMN center_id SET NOT NULL"))
    return catalog
