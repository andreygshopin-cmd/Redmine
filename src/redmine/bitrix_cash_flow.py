"""Bitrix cash flow: annual user inputs are separate from immutable invoice snapshots."""

from datetime import UTC, date, datetime
from decimal import Decimal, ROUND_HALF_UP
from fractions import Fraction
from io import BytesIO
from pathlib import Path
import re
from threading import Lock
from typing import Annotated

from fastapi import Depends, HTTPException, Query, Request, Response
from itsdangerous import BadSignature, URLSafeSerializer
from pydantic import AfterValidator, BaseModel, ConfigDict, Field, StrictBool, StrictInt, field_validator, model_validator
from sqlalchemy import JSON, Column, Date, DateTime, Integer, MetaData, String, Table, insert, select
from sqlalchemy.exc import IntegrityError

from src.redmine import db
from src.redmine.dates import getSnapshotBusinessDate, getSnapshotTimezone


TEMPLATE = Path(__file__).with_name("templates") / "bitrix_cash_flow.html"
CHECK_THRESHOLD_KOPECKS = 20_000 * 100
FINANCE = {
    "credit": "Кредиты", "interest": "% по кредиту и возвратные выплаты",
    "deposit": "Депозиты", "deposit_interest": "% по депозиту и возврат средств",
}
FUND = {"fund": "НВФ СМС"}
EXPENSES = {
    "salary": "з/п", "overtime": "переработки", "planned": "плановые",
    "unplanned": "HR/ PR, неплановые", "hr": "Бонусы, премии",
    "expense_fund": "НВФ СМС", "license": "Лиценз. платежи и дивиденды", "tax": "НДС и др. налоги",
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
PERIODS = {key: 13 if key in BALANCES else 14 for key in FINANCE | FUND | EXPENSES | BALANCES}
SINGLE_FUND_PERIODS = {key: size for key, size in PERIODS.items() if key != "expense_fund"}
PRE_LICENSE_PERIODS = {key: size for key, size in SINGLE_FUND_PERIODS.items() if key != "license"}
LEGACY_PERIODS = {key: size for key, size in PRE_LICENSE_PERIODS.items() if key != "deposit_interest"}
CELL_IDS = {f"{key}-{period}" for key, size in PERIODS.items() for period in range(size)}


def _validate_amounts(values):
    layout = {key: len(amounts) for key, amounts in values.items()}
    if layout not in (PERIODS, SINGLE_FUND_PERIODS, PRE_LICENSE_PERIODS, LEGACY_PERIODS):
        raise ValueError("Неверный набор столбцов или периодов БДДС.")
    return values


def _validate_comments(comments):
    if not comments.keys() <= CELL_IDS:
        raise ValueError("Неверная ячейка для комментария БДДС.")
    return comments


Amounts = Annotated[dict[str, list[Kopecks | None]], AfterValidator(_validate_amounts)]
CommentText = Annotated[str, Field(min_length=1, max_length=2000, pattern=r"^[^\x00-\x1f]*$")]
Comments = Annotated[dict[str, CommentText], AfterValidator(_validate_comments)]
FormulaText = Annotated[str, Field(min_length=1, max_length=512, pattern=r"^[0-9., +*/()=−-]+$")]
Formulas = dict[str, FormulaText]


def _formula_amount(formula):
    """Match the editor's arithmetic exactly, truncating only the final fraction of a kopeck."""
    text = formula.replace(" ", "").replace("−", "-").replace(",", ".").removeprefix("=")
    tokens = iter(re.findall(r"[0-9]+(?:\.[0-9]*)?|\.[0-9]+|.", text))
    token = next(tokens, "")
    precedence = {"+": 1, "-": 1, "*": 2, "/": 2}

    def expression(minimum=1):
        nonlocal token
        negative = token == "-"
        if token in ("+", "-"):
            token = next(tokens, "")
        if token == "(":
            token = next(tokens, "")
            value = expression()
            if token != ")":
                raise ValueError
        else:
            value = Fraction(token)
        if negative:
            value = -value
        token = next(tokens, "")
        while precedence.get(token, 0) >= minimum:
            op = token
            token = next(tokens, "")
            right = expression(precedence[op] + 1)
            if op == "+":
                value += right
            elif op == "-":
                value -= right
            elif op == "*":
                value *= right
            else:
                value /= right
        return value

    result = expression()
    if token:
        raise ValueError
    return int(result * 100_000_000)


def _check_formulas(values, formulas):
    for cell, formula in formulas.items():
        if cell not in CELL_IDS:
            raise ValueError("Неверная ячейка для формулы БДДС.")
        key, period = cell.split("-")
        try:
            result = _formula_amount(formula)
        except (ValueError, ZeroDivisionError):
            raise ValueError(f"Недопустимая формула БДДС в ячейке {cell}.") from None
        if key not in values or result != values[key][int(period)]:
            raise ValueError(f"Результат формулы не совпадает с суммой в ячейке {cell}.")


class CashVersion(BaseModel):
    model_config = ConfigDict(extra="forbid")
    values: Amounts
    comments: Comments = Field(default_factory=dict)
    formulas: Formulas = Field(default_factory=dict)


class CashPlan(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: StrictInt = Field(ge=0)
    categories: list[Category] = Field(max_length=300)
    values: Amounts | None = None
    comments: Comments = Field(default_factory=dict)
    formulas: Formulas = Field(default_factory=dict)
    edit_token: str | None = None
    edited_on: date | None = None
    earlier_versions: dict[date, CashVersion] = Field(default_factory=dict, max_length=31)

    @model_validator(mode="after")
    def check_layout(self):
        if len({c.name.casefold() for c in self.categories}) != len(self.categories):
            raise ValueError("Названия категорий должны отличаться.")
        if self.values is None and (self.earlier_versions or self.edited_on or self.comments or self.formulas):
            raise ValueError("Отсутствуют суммы БДДС.")
        for version in (*self.earlier_versions.values(), self):
            _check_formulas(version.values, version.formulas)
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
    # Keep historical revisions intact and supply blank columns added since the snapshot.
    stored = amounts.amounts if amounts else {}
    return {
        "revision": row.revision if row else 0, "categories": row.categories if row else [],
        "values_date": amounts.business_date if amounts else None,
        "comments": stored.get("_comments", {}),
        "formulas": stored.get("_formulas", {}),
        "values": {key: stored.get(key, [None] * size) for key, size in PERIODS.items()},
    }


def save_plan(year, plan, actor, as_of, signer):
    now = datetime.now(UTC)
    today = getSnapshotBusinessDate(now)
    versions = [(today, None)]
    # The opening date needs proof only for overnight drafts. Same-day saves
    # already require an authenticated editor, today's date and the latest revision.
    if plan.values is not None and as_of != today:
        try:
            opened = signer.loads(plan.edit_token or "")
        except BadSignature:
            opened = None
        if opened != [actor, year, plan.revision, as_of.isoformat()]:
            raise HTTPException(409, "Не удалось подтвердить дату открытия БДДС. Сохраните копию в Excel перед обновлением страницы.")
    if plan.values is not None:
        edited_on = plan.edited_on or as_of
        if not as_of <= edited_on <= today or any(
                not as_of <= day < edited_on for day in plan.earlier_versions):
            raise HTTPException(409, "Дата правок не соответствует периоду работы с БДДС.")
        versions = [*sorted(plan.earlier_versions.items()), (edited_on, plan)]
    conflict = HTTPException(409, "БДДС уже изменён другим пользователем. Обновите страницу перед сохранением.")
    with _engine().begin() as conn:
        revision = conn.scalar(select(plans.c.revision).where(
            plans.c.year == year).order_by(plans.c.revision.desc()).limit(1)) or 0
        if plan.revision != revision:
            raise conflict
        # Older tabs do not send formulas. Preserve them on unchanged cells only.
        previous = {}
        missing = set(PERIODS) - plan.values.keys() if plan.values is not None else set()
        if missing or any(version and "formulas" not in version.model_fields_set for _, version in versions):
            previous = conn.scalar(select(plans.c.amounts).where(
                plans.c.year == year, plans.c.amounts.is_not(None),
            ).order_by(plans.c.revision.desc()).limit(1)) or {}
        if missing.intersection(previous) or any(
                version and (version.values.keys() != plan.values.keys() or
                             any(cell.split("-")[0] in missing for cell in version.comments))
                for _, version in versions):
            raise HTTPException(409, "Набор столбцов БДДС изменился. Сохраните копию в Excel и обновите страницу.")
        try:
            for day, version in versions:
                revision += 1
                amounts = version.values if version else None
                if version and version.comments:
                    amounts = {**amounts, "_comments": version.comments}
                if version:
                    formulas = version.formulas.copy()
                    if "formulas" not in version.model_fields_set:
                        for cell, formula in previous.get("_formulas", {}).items():
                            key, period = cell.split("-")
                            if key in amounts and amounts[key][int(period)] == previous[key][int(period)]:
                                formulas[cell] = formula
                    if formulas:
                        amounts = {**amounts, "_formulas": formulas}
                    previous = amounts
                conn.execute(insert(plans).values(
                    year=year, revision=revision, business_date=day, recorded_at=now, actor=actor,
                    categories=[c.model_dump() for c in plan.categories], amounts=amounts,
                ))
        except IntegrityError:
            raise conflict from None
    return {"revision": revision, "today": today, "values_date": versions[-1][0] if plan.values is not None else None}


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
        "check_threshold_kopecks": CHECK_THRESHOLD_KOPECKS,
        "columns": {"finance": FINANCE, "fund": FUND, "expenses": EXPENSES, "balances": BALANCES},
        "plan": read_plan(year, as_of),
    }


class ExportCategory(BaseModel):
    name: str = Field(min_length=1, max_length=250)
    border: StrictBool


class CashExport(BaseModel):
    year: int = Field(ge=2000, le=2100)
    snapshot: date | None
    as_of: date
    categories: list[ExportCategory] = Field(max_length=300)
    rows: list[list[StrictInt | None]] = Field(min_length=15, max_length=15)
    report_total: StrictInt | None
    comments: Comments = Field(default_factory=dict)

    @model_validator(mode="after")
    def check_columns(self):
        size = len(self.categories) + len(PERIODS) + 2
        if all(len(row) == size - 3 for row in self.rows):
            # Previous tabs exported loan interest immediately before tax.
            first = len(self.categories)
            for row in self.rows:
                row.insert(first + 1, row.pop(first + 8))
                row.insert(first + 3, None)
        if all(len(row) == size - 2 for row in self.rows):
            # Before license payments, fund was the penultimate expense (before tax).
            first = len(self.categories) + len(FINANCE)
            for row in self.rows:
                row.insert(first, row.pop(first + 5))
                row.insert(first + 1, None)
        if all(len(row) == size - 1 for row in self.rows):
            # Single-fund tabs placed license payments first in expenses.
            first = len(self.categories) + len(FINANCE) + len(FUND)
            for row in self.rows:
                license_amount = row.pop(first)
                row[first + 5:first + 5] = [None, license_amount]
        if any(len(row) != size for row in self.rows):
            raise ValueError("Неверное количество столбцов БДДС.")
        return self


def export_cash_flow(data: CashExport):
    """Render the same calculated rows as the browser, including unsaved edits."""
    from openpyxl import Workbook
    from openpyxl.comments import Comment
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    book = Workbook()
    sheet = book.active
    sheet.title = "БДДС"
    sheet.freeze_panes = "B5"
    sheet.sheet_view.showGridLines = False
    sheet.column_dimensions["A"].width = 19
    count = len(data.rows[0]) + 1
    total_col = count - len(BALANCES) - 1
    income_end = 1 + len(data.categories)
    finance_end = income_end + len(FINANCE)
    fund_end = finance_end + len(FUND)
    interest_cols = {i for i, key in enumerate(FINANCE, income_end + 1) if key in ("interest", "deposit_interest")}
    edges = {i for i, c in enumerate(data.categories, 2) if c.border}
    edges.update((1, income_end, finance_end, fund_end, total_col - 1, total_col, count - 1))
    thin = Side(style="thin", color="C8D9E2")
    thick = Side(style="medium", color="A1B9CA")

    def write(r, c, value, bg="FFFFFF", fg="16324A", bold=False, end_col=None):
        cell = sheet.cell(r, c, value)
        if isinstance(value, str):
            cell.data_type = "s"
        elif value is not None:
            cell.number_format = '#,##0.000;-#,##0.000;0.000' if c == count else '#,##0.0;-#,##0.0;0.0'
        cell.border = Border(left=thin, top=thick if r == 18 else thin, bottom=thick if r == 5 else thin,
                             right=thick if 3 <= r <= 19 and (end_col or c) in edges else thin)
        compact = (r == 4 and income_end < c <= finance_end) or (r == 3 and c == total_col + 1)
        cell.font = Font(name="Calibri", size=9 if compact else 11, bold=bold, color=fg)
        cell.fill = PatternFill("solid", fgColor=bg)
        cell.alignment = Alignment(horizontal="center" if r in (3, 4) else "left" if c == 1 else "right",
                                   vertical="center", wrap_text=r == 4 and (not compact or c in interest_cols))

    snapshot = data.snapshot.strftime("%d.%m.%Y") if data.snapshot else "нет"
    title = f"БДДС за {data.year} год, млн ₽    |    Срез счетов: {snapshot}    |    Состояние на {data.as_of:%d.%m.%Y}"
    sheet.merge_cells(start_row=1, start_column=1, end_row=1, end_column=count)
    write(1, 1, title, "16324A", "FFFFFF", True)
    sheet.row_dimensions[1].height = 26
    sheet.row_dimensions[4].height = 60
    col = 1
    for label, names in [
        ("Период", None), ("Доходы", [c.name for c in data.categories]),
        ("Финансы", list(FINANCE.values())), (FUND["fund"], None), ("Расходы", list(EXPENSES.values())),
        ("Итого", None), ("Остатки на счетах", list(BALANCES.values())), ("Проверка", None),
    ]:
        if names == []:
            continue
        width = len(names) if names else 1
        if width > 1 or names is None:
            sheet.merge_cells(start_row=3, start_column=col, end_row=3 if names else 4, end_column=col + width - 1)
        write(3, col, label, "166F77" if label == "Доходы" else "375D77", "FFFFFF", True, end_col=col + width - 1)
        for i, name in enumerate(names or [], col):
            if i in interest_cols:
                name = re.sub(r" и (\S+) ", r"\nи \1\n", name)
            write(4, i, name, "E0F3F1" if label == "Доходы" else "EFF5F8", bold=True)
        col += width
    for c in range(2, count + 1):
        width = 21 if c <= income_end else 15
        if c in interest_cols:
            width = 14
        sheet.column_dimensions[get_column_letter(c)].width = 11 if fund_end < c < total_col else width
    labels = [str(data.year - 1), "Январь", "Февраль", "Март", "Апрель", "Май", "Июнь", "Июль",
              "Август", "Сентябрь", "Октябрь", "Ноябрь", "Декабрь", "Итого за год", str(data.year + 1)]
    for r, (label, row) in enumerate(zip(labels, data.rows), 5):
        sheet.row_dimensions[r].height = 20
        color = "707780" if r in (5, 19) else "16324A"
        bg = "DCEBF4" if r == 18 else "EFF5F8" if r in (5, 19) else "FFFFFF"
        write(r, 1, label, bg, color, True)
        for c, amount in enumerate(row, 2):
            problem = c == count and amount is not None and abs(amount) >= CHECK_THRESHOLD_KOPECKS
            value = None if amount is None else Decimal(amount) / 100_000_000
            write(r, c, value, "FFDFDE" if problem else "E6EFF6" if c == total_col and r != 18 else bg,
                  "AF2424" if problem else color, r == 18 or c == total_col)
    for i, key in enumerate(PERIODS, 2 + len(data.categories)):
        col = i + int(key in BALANCES)  # Skip the total between expenses and balances.
        for period in range(PERIODS[key]):
            note = data.comments.get(f"{key}-{period}")
            if note:
                sheet.cell(19 if period == 13 else period + 5, col).comment = Comment(note, "БДДС")
    if data.report_total is not None:
        income = sum(value or 0 for value in data.rows[13][:len(data.categories)])
        for r, (label, amount) in enumerate([("Доходы за год", income), ("Сводный отчёт", data.report_total),
                                              ("Разница", income - data.report_total)], 21):
            write(r, 1, label, "EFF5F8", bold=True)
            write(r, 2, Decimal(amount) / 100_000_000, "FFDFDE" if r == 23 and amount else "EFF5F8")
    stream = BytesIO()
    book.save(stream)
    return Response(stream.getvalue(), media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    headers={"Content-Disposition": f'attachment; filename="bdds-{data.year}-{data.as_of}.xlsx"',
                             "Cache-Control": "private, no-store"})


def register_cash_flow(app, require_bitrix, top_nav, render_html, secret):
    access = [Depends(require_bitrix)]
    signer = URLSafeSerializer(secret, salt="bdds-current-view")
    app.post("/api/bitrix/bdds/export", dependencies=access)(export_cash_flow)

    @app.get("/Bitrix/bdds", dependencies=access)
    def page():
        return render_html(top_nav(TEMPLATE.read_text(encoding="utf-8")))

    @app.get("/api/bitrix/bdds", dependencies=access)
    def report(request: Request, response: Response, year: int | None = Query(None, ge=2000, le=2100),
               captured_for_date: date | None = None, current: bool = False):
        response.headers["Cache-Control"] = "private, no-store"
        data = cash_flow(year or getSnapshotBusinessDate().year, captured_for_date, current)
        if data["current"]:
            data["edit_token"] = signer.dumps([request.state.current_user["login"], data["year"],
                                               data["plan"]["revision"], data["as_of"].isoformat()])
            data["timezone"] = str(getSnapshotTimezone())
            data["server_time"] = datetime.now(UTC)
        return data

    @app.put("/api/bitrix/bdds", dependencies=access)
    def save(request: Request, plan: CashPlan, as_of: date, year: int = Query(ge=2000, le=2100)):
        actor = request.state.current_user["login"]
        result = save_plan(year, plan, actor, as_of, signer)
        if plan.edit_token:
            result["edit_token"] = signer.dumps([actor, year, result["revision"], result["today"].isoformat()])
        return result
