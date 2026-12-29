"""Bitrix cash flow: annual user inputs are separate from immutable invoice snapshots."""

from datetime import UTC, date, datetime
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
import re
from threading import Lock
from typing import Annotated

from fastapi import Depends, HTTPException, Query, Request, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, field_validator, model_validator
from sqlalchemy import JSON, Column, Date, DateTime, Integer, MetaData, String, Table, insert, select
from sqlalchemy.exc import IntegrityError

from src.redmine import db
from src.redmine.dates import getSnapshotBusinessDate


TEMPLATE = Path(__file__).with_name("templates") / "bitrix_cash_flow.html"
FINANCE = {"credit": "Кредиты", "deposit": "Депозиты"}
EXPENSES = {
    "salary": "з/п", "overtime": "переработки", "planned": "плановые",
    "unplanned": "неплановые", "hr": "HR/ PR, бонусы", "fund": "НВФ СМС",
    "interest": "% по кредиту", "tax": "НДС и др. налоги",
}
BALANCES = {"sber": "Сбер", "raiff": "Райф"}
plans = Table(
    "bitrix_cash_flow_versions", MetaData(),
    Column("year", Integer, primary_key=True, autoincrement=False),
    Column("revision", Integer, primary_key=True, autoincrement=False),
    Column("business_date", Date, nullable=False),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
    Column("actor", String(320), nullable=False),
    Column("categories", JSON, nullable=False),
    Column("amounts", JSON(none_as_null=True)),
)
_lock = Lock()
_ready = None


class Category(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    name: str = Field(min_length=1, max_length=250)
    note: str = Field(max_length=20000)
    border: StrictBool = False

    @field_validator("note")
    @classmethod
    def check_rules(cls, note):
        for line in note.splitlines():
            if re.match(r"^CRM\b", line.strip(), re.I | re.ASCII) and not re.fullmatch(
                    r"CRM\s*:\s*Продукт\s*=\s*.+", line.strip(), re.I):
                raise ValueError("Проверьте формат CRM: Продукт = Имя продукта.")
        return note


Kopecks = Annotated[StrictInt, Field(ge=-99999999999999, le=99999999999999)]


class CashPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: StrictInt = Field(ge=0)
    categories: list[Category] = Field(max_length=300)
    values: dict[str, list[Kopecks | None]] | None = None

    @model_validator(mode="after")
    def check_layout(self):
        if len({c.name.casefold() for c in self.categories}) != len(self.categories):
            raise ValueError("Названия категорий должны отличаться.")
        if self.values is None:
            return self
        if self.values.keys() != (FINANCE | EXPENSES | BALANCES).keys():
            raise ValueError("Неверный набор столбцов БДДС.")
        for key, amounts in self.values.items():
            if len(amounts) != (13 if key in BALANCES else 14):
                raise ValueError("Неверное количество периодов БДДС.")
        return self


def _engine():
    global _ready
    engine = db.engine
    if engine is None:
        raise HTTPException(503, "База данных недоступна.")
    with _lock:
        if _ready is not engine:
            plans.create(engine, checkfirst=True)
            _ready = engine
    return engine


def read_plan(year, as_of):
    # Categories always come from the latest revision, even for historical dates.
    # Category-only revisions have no amount payload and cannot change a balance.
    latest = select(plans.c.revision, plans.c.categories).where(
        plans.c.year == year).order_by(plans.c.revision.desc()).limit(1)
    with _engine().connect() as conn:
        row = conn.execute(latest).first()
        amounts = conn.execute(select(plans.c.business_date, plans.c.amounts).where(
            plans.c.year == year, plans.c.revision <= (row.revision if row else 0),
            plans.c.business_date <= as_of, plans.c.amounts.is_not(None),
        ).order_by(plans.c.business_date.desc(), plans.c.revision.desc()).limit(1)).first()
    return {
        "revision": row.revision if row else 0, "categories": row.categories if row else [],
        "values_date": amounts.business_date if amounts else None,
        "values": amounts.amounts if amounts else {
            key: [None] * (13 if key in BALANCES else 14) for key in FINANCE | EXPENSES | BALANCES
        },
    }


def save_plan(year, plan, actor, as_of):
    now = datetime.now(UTC)
    today = getSnapshotBusinessDate(now)
    if plan.values is not None and as_of != today:
        raise HTTPException(409, "Суммы можно изменить только на сегодня. Откройте актуальные данные.")
    conflict = HTTPException(409, "БДДС уже изменён другим пользователем. Обновите страницу перед сохранением.")
    with _engine().begin() as conn:
        revision = conn.scalar(select(plans.c.revision).where(
            plans.c.year == year).order_by(plans.c.revision.desc()).limit(1)) or 0
        if plan.revision != revision:
            raise conflict
        try:
            conn.execute(insert(plans).values(
                year=year, revision=revision + 1, business_date=today, recorded_at=now, actor=actor,
                categories=[c.model_dump() for c in plan.categories], amounts=plan.values,
            ))
        except IntegrityError:
            raise conflict from None
    return {"revision": plan.revision + 1}


def _kopecks(amount):
    return int((Decimal(str(amount)) * 100).to_integral_value(rounding=ROUND_HALF_UP))


def cash_flow(year, captured_for_date, current):
    today = getSnapshotBusinessDate()
    if current and captured_for_date:
        raise HTTPException(422, "Выберите срез или режим «На сегодня».")
    summary = db.getBitrixInvoiceSummary(
        year, dateField="close_date", amountMode="with_vat",
        capturedForDate=captured_for_date.isoformat() if captured_for_date else None,
        includeAdjacentYears=True, includeInvoices=True,
    )
    run = summary["snapshot_run"]
    if captured_for_date and not run:
        raise HTTPException(404, "Срез счетов за эту дату не найден.")
    snapshot = run["captured_for_date"] if run else None
    as_of = today if current or not snapshot else snapshot
    rows = []
    for row in summary["rows"]:
        amounts = [row.get("previous_year", 0), *(row["months"][str(m)] for m in range(1, 13)),
                   row.get("next_year", 0)]
        invoices = []
        for invoice in row["invoices"]:
            due = invoice["date"]
            period = due.month if due.year == year else (0 if due.year < year else 13)
            invoices.append({"id": invoice["id"], "title": invoice["title"], "due": due,
                             "period": period, "amount": _kopecks(invoice["amount"])})
        rows.append({"product": row["product"], "deal": row["deal_title"], "deal_id": row["deal_id"],
                     "amounts": [_kopecks(value) for value in amounts], "invoices": invoices})
    return {
        "year": year, "dates": summary["available_dates"],
        "snapshot": snapshot, "as_of": as_of, "today": today, "current": current or not snapshot,
        "portal": db.config.bitrixPortalUrl.rstrip("/"),
        "rows": rows, "report_total": _kopecks(summary["totals"]["year_total"]),
        "columns": {"finance": FINANCE, "expenses": EXPENSES, "balances": BALANCES},
        "plan": read_plan(year, as_of),
    }


def register_cash_flow(app, require_bitrix, top_nav, render_html):
    access = [Depends(require_bitrix)]

    @app.get("/Bitrix/bdds", dependencies=access)
    def page():
        return render_html(top_nav(TEMPLATE.read_text(encoding="utf-8")))

    @app.get("/api/bitrix/bdds", dependencies=access)
    def report(response: Response, year: int | None = Query(None, ge=2000, le=2100),
               captured_for_date: date | None = None, current: bool = False):
        response.headers["Cache-Control"] = "private, no-store"
        return cash_flow(year or getSnapshotBusinessDate().year, captured_for_date, current)

    @app.put("/api/bitrix/bdds", dependencies=access)
    def save(request: Request, plan: CashPlan, as_of: date, year: int = Query(ge=2000, le=2100)):
        return save_plan(year, plan, request.state.current_user["login"], as_of)
