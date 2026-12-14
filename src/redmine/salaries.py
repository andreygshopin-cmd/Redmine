"""Private, transient workbook preview. No payroll data enters the planning tables."""

from datetime import date, datetime
from io import BytesIO
from pathlib import Path
from zipfile import BadZipFile, ZipFile

from fastapi import Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse
from starlette.concurrency import run_in_threadpool

from src.redmine.dates import getSnapshotBusinessDate
from src.redmine.user_access import CFO_ROLE


TEMPLATE = Path(__file__).with_name("templates") / "salaries.html"
MAX_FILE = 5 * 1024 * 1024
MAX_ROWS = 200
MAX_COLUMNS = 60
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
PRIVATE = {
    "Cache-Control": "private, no-store",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": (
        "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; "
        "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
    ),
}


def cell_text(value):
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.strftime("%d.%m.%Y %H:%M:%S" if value.time() != datetime.min.time() else "%d.%m.%Y")
    if isinstance(value, date):
        return value.strftime("%d.%m.%Y")
    if isinstance(value, float):
        return str(value).replace(".", ",")
    return str(value)


def workbook_preview(content):
    from openpyxl import load_workbook
    from openpyxl.utils import get_column_letter

    try:
        with ZipFile(BytesIO(content)) as archive:
            parts = archive.infolist()
            if len(parts) > 512 or sum(p.file_size for p in parts) > 25 * 1024 * 1024:
                raise HTTPException(413, "Книга слишком велика для просмотра. Выберите меньший файл.")
            if ("xl/workbook.xml" not in archive.namelist()
                    or any(p.filename.lower().endswith("vbaproject.bin") or p.flag_bits & 1 for p in parts)):
                raise BadZipFile
        workbook = load_workbook(BytesIO(content), read_only=True, data_only=True, keep_links=False)
        try:
            sheet = next((s for s in workbook.worksheets if s.sheet_state == "visible"), None)
            if sheet is None:
                raise HTTPException(422, "В книге нет видимых листов.")
            width = min(sheet.max_column or MAX_COLUMNS, MAX_COLUMNS)
            rows = []
            text_length = 0
            used = 0
            for values in sheet.iter_rows(max_row=MAX_ROWS, max_col=width, values_only=True):
                row = [cell_text(value) for value in values]
                while row and not row[-1]:
                    row.pop()
                text_length += sum(map(len, row))
                if text_length > 1_000_000:
                    raise HTTPException(413, "В таблице слишком много текста для просмотра.")
                used = max(used, len(row))
                rows.append(row)
            while rows and not rows[-1]:
                rows.pop()
            if not used:
                raise HTTPException(422, "В области просмотра нет заполненных ячеек.")
            return {"sheet": sheet.title, "rows": rows,
                    "columns": [get_column_letter(i) for i in range(1, used + 1)]}
        finally:
            workbook.close()
    except HTTPException:
        raise
    except Exception:
        # A parser exception can contain confidential cell values.
        raise HTTPException(422, "Не удалось открыть книгу. Выберите файл .xlsx без пароля и макросов.") from None


def register_salaries(app, require_user, has_role):
    def access(request: Request):
        user = require_user(request)
        if user.get("must_change_password") or not has_role(user, CFO_ROLE):
            raise HTTPException(403, "Для просмотра зарплат требуется право CFO.", headers=PRIVATE)

    @app.get("/salaries", dependencies=[Depends(access)], response_class=HTMLResponse)
    def salaries(year: int | None = None):
        selected = year if year is not None and 2000 <= year <= 2100 else getSnapshotBusinessDate().year
        return HTMLResponse(TEMPLATE.read_text(encoding="utf-8").replace("{{year}}", str(selected)), headers=PRIVATE)

    @app.get("/api/salaries/access", dependencies=[Depends(access)])
    def check_access():
        return JSONResponse({"ok": True}, headers=PRIVATE)

    @app.post("/api/salaries/preview", dependencies=[Depends(access)])
    async def preview(request: Request):
        if request.headers.get("content-type", "").split(";")[0] != XLSX:
            raise HTTPException(415, "Выберите файл .xlsx.", headers=PRIVATE)
        content = bytearray()
        async for part in request.stream():
            if len(content) + len(part) > MAX_FILE:
                raise HTTPException(413, "Файл должен быть не больше 5 МБ.", headers=PRIVATE)
            content.extend(part)
        result = await run_in_threadpool(workbook_preview, content)
        return JSONResponse(result, headers=PRIVATE)
