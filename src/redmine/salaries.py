"""CFO-only payroll storage. The server handles opaque monthly envelopes, never Excel."""

import base64
import binascii
from datetime import UTC, datetime
from hashlib import sha256
import json
from pathlib import Path
from threading import Lock

from fastapi import Depends, HTTPException, Request
from fastapi.responses import HTMLResponse, JSONResponse, Response
from sqlalchemy import Column, DateTime, Integer, JSON, MetaData, String, Table, insert, select, text, update
from starlette.concurrency import run_in_threadpool

from src.redmine import db
from src.redmine.dates import getSnapshotBusinessDate
from src.redmine.user_access import CFO_ROLE


TEMPLATE = Path(__file__).with_name("templates") / "salaries.html"


def _asset_root(assets):
    # A query string on salaries.js is not inherited by its relative imports.
    # Change the directory of the entire module graph whenever any file changes.
    digest = sha256(TEMPLATE.read_bytes())
    for name, content in sorted(assets.items()):
        digest.update(name.encode())
        digest.update(sha256(content).digest())
    return f"/static/payroll/{digest.hexdigest()[:16]}"


_STATIC = Path(__file__).with_name("static")
_ASSETS = {
    path.name: path.read_bytes()
    for path in [_STATIC / "salaries.js", _STATIC / "salaries.css", *_STATIC.glob("payroll-*.js")]
}
ASSET_ROOT = _asset_root(_ASSETS)


def register_salary_assets(app):
    @app.api_route(f"{ASSET_ROOT}/{{name}}", methods=["GET", "HEAD"], include_in_schema=False)
    async def salary_asset(name: str):
        if name not in _ASSETS:
            raise HTTPException(404)
        media = "text/css" if name.endswith(".css") else "text/javascript"
        return Response(_ASSETS[name], media_type=media, headers={
            "Cache-Control": "public, max-age=31536000, immutable",
            "X-Content-Type-Options": "nosniff",
        })


PRIVATE = {
    "Cache-Control": "private, no-store",
    "Referrer-Policy": "no-referrer",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Content-Security-Policy": (
        "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self'; "
        "connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
    ),
}
MAX_BODY = 24 * 1024 * 1024
metadata = MetaData()
years = Table(
    "salary_encrypted_years", metadata,
    Column("owner", Integer, primary_key=True),
    Column("year", Integer, primary_key=True),
    Column("revision", Integer, nullable=False),
    Column("key_id", String(44), nullable=True),
    Column("months", JSON, nullable=False),
    Column("saved_at", DateTime(timezone=True), nullable=False),
)
audit = Table(
    "salary_audit", metadata,
    Column("id", Integer, primary_key=True),
    Column("actor", Integer, nullable=False),
    Column("year", Integer, nullable=False),
    Column("action", String(24), nullable=False),
    Column("revision", Integer, nullable=False),
    Column("recorded_at", DateTime(timezone=True), nullable=False),
)
_schema_lock = Lock()
_ready_engine = None


def storage():
    global _ready_engine
    engine = db.engine
    if engine is None:
        raise HTTPException(503, "Хранилище недоступно.", headers=PRIVATE)
    with _schema_lock:
        if _ready_engine is not engine:
            with engine.begin() as conn:
                if engine.dialect.name == "postgresql":
                    conn.execute(text("SELECT pg_advisory_xact_lock(7352000)"))
                metadata.create_all(conn)
            _ready_engine = engine
    return engine


def binary_field(value, minimum, maximum):
    if not isinstance(value, str) or len(value) > 4 * ((maximum + 2) // 3):
        raise ValueError
    data = base64.b64decode(value, validate=True)
    if not minimum <= len(data) <= maximum or base64.b64encode(data).decode() != value:
        raise ValueError


def validate_payload(body):
    try:
        payload = json.loads(body)
        fields = {"owner", "revision", "keyId", "months", "action"}
        if not isinstance(payload, dict):
            raise ValueError
        if payload.get("action") == "delete_months":
            fields.add("deleted")
        if set(payload) != fields:
            raise ValueError
        if type(payload["owner"]) is not int:
            raise ValueError
        if type(payload["revision"]) is not int or not 0 <= payload["revision"] < 2**31 - 1:
            raise ValueError
        if payload["action"] not in ("save", "delete_year", "delete_months"):
            raise ValueError
        binary_field(payload["keyId"], 32, 32)
        months = payload["months"]
        if not isinstance(months, dict) or len(months) > 12:
            raise ValueError
        periods = {str(n) for n in range(1, 13)}
        if payload["action"] == "delete_months":
            deleted = payload["deleted"]
            if (not isinstance(deleted, list) or not 1 <= len(deleted) <= 12
                    or any(not isinstance(m, str) or m not in periods for m in deleted)
                    or len(set(deleted)) != len(deleted) or not set(deleted).isdisjoint(months)):
                raise ValueError
        elif bool(months) != (payload["action"] == "save"):
            raise ValueError
        for period, envelope in months.items():
            if period not in periods or not isinstance(envelope, dict):
                raise ValueError
            if set(envelope) != {"iv", "wrappedKey", "ciphertext"}:
                raise ValueError
            binary_field(envelope["iv"], 12, 12)
            binary_field(envelope["wrappedKey"], 40, 40)
            binary_field(envelope["ciphertext"], 17, 5 * 1024 * 1024)
        return payload
    except (ValueError, TypeError, binascii.Error, RecursionError):
        raise HTTPException(422, "Ожидаются зашифрованные данные по месяцам.", headers=PRIVATE) from None


def year_data(owner, year, payload=None):
    if not 2000 <= year <= 2100:
        raise HTTPException(422, "Выберите год от 2000 до 2100.", headers=PRIVATE)
    engine = storage()
    with engine.begin() as conn:
        if engine.dialect.name == "postgresql":
            conn.execute(text("SELECT pg_advisory_xact_lock(7352001, :owner)"), {"owner": owner})
        match = (years.c.owner == owner) & (years.c.year == year)
        row = conn.execute(select(years).where(match)).mappings().first()
        key_id = conn.execute(select(years.c.key_id).where(
            years.c.owner == owner, years.c.key_id.is_not(None)).limit(1)).scalar()
        revision = row["revision"] if row else 0
        now = datetime.now(UTC)
        if payload is None:
            action = "read"
            months = row["months"] if row else {}
        else:
            if payload["owner"] != owner:
                raise HTTPException(403, "Учётная запись изменилась.", headers=PRIVATE)
            if payload["revision"] != revision or (key_id and key_id != payload["keyId"]):
                raise HTTPException(409, "Данные или ключ изменились. Откройте год заново.", headers=PRIVATE)
            action = payload["action"]
            months = payload["months"]
            existing = row["months"] if row else {}
            if action != "delete_year" and existing.keys() - months.keys() != set(payload.get("deleted", [])):
                raise HTTPException(409, "В записи отсутствуют ранее сохранённые месяцы.", headers=PRIVATE)
            revision += 1
            values = dict(revision=revision, saved_at=now, months=months, key_id=payload["keyId"] if months else None)
            if row:
                result = conn.execute(update(years).where(match, years.c.revision == revision - 1).values(**values))
                if not result.rowcount:
                    raise HTTPException(409, "Данные изменились. Откройте год заново.", headers=PRIVATE)
            else:
                conn.execute(insert(years).values(owner=owner, year=year, **values))
        conn.execute(insert(audit).values(actor=owner, year=year, action=action, revision=revision, recorded_at=now))
        if payload is not None:
            return {"revision": revision}
        return {"owner": owner, "year": year, "keyId": key_id, "revision": revision, "months": months}


def register_salaries(app, require_user, has_role):
    def access(request: Request):
        user = require_user(request)
        if user.get("must_change_password") or not has_role(user, CFO_ROLE):
            raise HTTPException(403, "Для просмотра зарплат требуется право CFO.", headers=PRIVATE)
        return user

    @app.get("/salaries", dependencies=[Depends(access)], response_class=HTMLResponse)
    def salaries(year: int | None = None):
        today = getSnapshotBusinessDate()
        selected = year if year is not None and 2000 <= year <= 2100 else today.year
        month = today.month if selected == today.year else 1
        html = TEMPLATE.read_text(encoding="utf-8").replace("{{year}}", str(selected)).replace("{{month}}", str(month))
        return HTMLResponse(html.replace("{{salary_assets}}", ASSET_ROOT), headers=PRIVATE)

    @app.get("/api/salaries/access")
    def check_access(user=Depends(access)):
        return JSONResponse({"ok": True, "owner": user["id"]}, headers=PRIVATE)

    @app.get("/api/salaries/years/{year}")
    def get_year(year: int, user=Depends(access)):
        return JSONResponse(year_data(user["id"], year), headers=PRIVATE)

    @app.put("/api/salaries/years/{year}")
    async def put_year(year: int, request: Request, user=Depends(access)):
        if request.headers.get("content-type", "").split(";")[0] != "application/json":
            raise HTTPException(415, "Ожидаются зашифрованные данные.", headers=PRIVATE)
        body = bytearray()
        async for part in request.stream():
            if len(body) + len(part) > MAX_BODY:
                raise HTTPException(413, "Превышен размер данных за год.", headers=PRIVATE)
            body.extend(part)
        payload = await run_in_threadpool(validate_payload, body)
        result = await run_in_threadpool(year_data, user["id"], year, payload)
        return JSONResponse(result, headers=PRIVATE)
