from datetime import UTC, datetime
from html import escape
import csv
from functools import cmp_to_key
import hashlib
import hmac
import io
import json
import os
from email.message import EmailMessage
from pathlib import Path
import secrets
import smtplib
import requests
import uuid
from time import perf_counter
from datetime import date, timedelta
from urllib.parse import quote

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, Response
from starlette.middleware.sessions import SessionMiddleware
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

from src.redmine.bitrix_client import (
    BITRIX_INVOICE_ENTITY_TYPE_ID,
    buildBitrixDealAttentionReport,
    fetchAllBitrixDeals,
    fetchAllBitrixInvoices,
    fetchAllBitrixLeads,
    fetchBitrixCompanies,
    fetchBitrixCrmItemDictionaries,
    fetchBitrixDealDictionaries,
    fetchBitrixDealsPage,
    fetchBitrixDeals,
    fetchBitrixInvoicesPage,
    fetchBitrixLeadsPage,
    fetchBitrixProfile,
    fetchBitrixUsers,
)
from src.redmine.bitrix_analysis import (
    buildBitrixProductiveStaleDealReport,
    buildBitrixSalesAnalysisReport,
)
from src.redmine.year_model import register_year_model
from src.redmine.bitrix_cash_flow import register_cash_flow
from src.redmine.salaries import register_salaries, register_salary_assets
from src.redmine.user_access import AccountAccessDenied, CFO_ROLE
from src.redmine.sync_notifications import SyncReport, notify_sync, safe_error
from src.redmine.config import loadConfig
from src.redmine.dates import getSnapshotBusinessDateIso
from src.redmine.db import (
    checkDatabaseConnection,
    compareBitrixCrmSnapshots,
    compareBitrixDealSnapshots,
    countPlanningProjects,
    countIssueSnapshotRuns,
    createBitrixDealSnapshot,
    createBitrixCrmSnapshot,
    createPlanningProject,
    createUser,
    deleteBitrixDealSnapshotForDate,
    deleteBitrixCrmSnapshotForDate,
    deleteIssueSnapshotForProjectDate,
    deleteIssueSnapshotsForDate,
    deletePlanningProject,
    deleteUser,
    ensureIssueSnapshotTables,
    ensurePlanningProjectsTable,
    ensureProjectsTable,
    ensureUsersTable,
    getFilteredSnapshotIssuesForProjectByDate,
    getBitrixDealSnapshotItems,
    getBitrixDealSnapshotFilterOptions,
    getBitrixCrmSnapshotItems,
    getBitrixInvoiceSummary,
    getBitrixCompanyNamesByIds,
    getBitrixUserNamesByIds,
    getSnapshotRunsWithIssuesForProjectYear,
    getSnapshotRunsWithIssuesForProjectDateRange,
    getSnapshotIssuesForProjectByDate,
    getSnapshotTimeEntriesForProjectByDateRange,
    getUserByPasswordResetToken,
    humanizeBitrixCrmStatusId,
    getUserByLogin,
    listPlanningProjectIdentifiers,
    listPlanningProjectsByRedmineIdentifier,
    listFilteredSnapshotIssuesForProjectByDate,
    listLatestSnapshotIssuesWithParents,
    listIssueSnapshotCaptureErrors,
    listBitrixDealSnapshotRuns,
    listPlanningProjects,
    listProjectSettingsChangeLog,
    listRecentIssueSnapshotRuns,
    listSnapshotDatesForProject,
    listStoredProjects,
    listUsers,
    listWeeklyClosedFeatureReport,
    listWeeklyClosedTasksReport,
    listWeeklyFeatureMetricTrend,
    pruneUnchangedIssueSnapshots,
    seedInitialUsers,
    storeUserPasswordResetToken,
    syncProjects,
    updateUser,
    updateUserDashboardSettings,
    updateUserPassword,
    updatePlanningProject,
    updateProjectLoadSettings,
    listPlanningDirections,
    listProjectPlanningSummary,
    listProjectPlanningSummaryVersioned,
    upsertBitrixCompanies,
    upsertBitrixUsers,
)
from src.redmine.redmine_client import fetchAllProjectsFromRedmine
from src.redmine.snapshots import (
    getIssueSnapshotCaptureStatus,
    isIssueSnapshotCaptureRunning,
    startProjectIssueSnapshotCaptureInBackground,
    startIssueSnapshotCaptureInBackground,
)


config = loadConfig()
app = FastAPI(title="Redmine Snapshot Viewer")
_bitrixCaptureSessions: dict[str, dict[str, object]] = {}
STATIC_DIR = Path(__file__).resolve().parent / "static"
register_salary_assets(app)
app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
SESSION_SECRET = config.sessionSecret or secrets.token_hex(32)
APP_BUILD_ID = os.getenv("APP_BUILD_ID", "2026-04-28-verify-1")
USER_ROLE = "User"
FINANCE_ROLE = "Finance"
ADMIN_ROLE = "Admin"
ALL_ROLES = (USER_ROLE, FINANCE_ROLE, ADMIN_ROLE, CFO_ROLE)
BITRIX_ROLES = (ADMIN_ROLE, FINANCE_ROLE, CFO_ROLE)
BITRIX_ACCESS_DENIED = "Bitrix access requires Admin, Finance or CFO role"
DEFAULT_ADMIN_LOGINS = (
    "andrey.shopin@sms-a.ru",
    "stanislav.shidlovskiy@sms-a.ru",
    "sergey.laptev@sms-a.ru",
)
DASHBOARD_USER_CONFIGS: dict[str, dict[str, object]] = {
    "andrey.shopin@sms-a.ru": {
        "title": "Dashboard",
        "widgets": [
            {
                "id": "project-state-1",
                "type": "project_state",
                "title": "Состояние проекта",
                "default_project_offset": 0,
            },
            {
                "id": "project-state-2",
                "type": "project_state",
                "title": "Состояние проекта",
                "default_project_offset": 1,
            },
            {
                "id": "project-state-3",
                "type": "project_state",
                "title": "Состояние проекта",
                "default_project_offset": 2,
            },
            {
                "id": "project-state-4",
                "type": "project_state",
                "title": "Состояние проекта",
                "default_project_offset": 3,
            },
        ],
    },
    "stanislav.shidlovskiy@sms-a.ru": {
        "title": "Dashboard",
        "widgets": [
            {
                "id": "project-state-1",
                "type": "project_state",
                "title": "Состояние проекта",
                "default_project_offset": 0,
            },
            {
                "id": "project-state-2",
                "type": "project_state",
                "title": "Состояние проекта",
                "default_project_offset": 1,
            },
        ],
    },
}
DASHBOARD_WIDGET_MAX_PROJECTS = 8
DASHBOARD_WIDGET_MAX_INTERVAL_DAYS = 120

LOCAL_GOLOS_FONT_CSS = """
    @font-face {
      font-family: "Golos";
      font-style: normal;
      font-weight: 400;
      font-display: swap;
      src: url("/static/fonts/GolosText-400.ttf") format("truetype");
    }

    @font-face {
      font-family: "Golos";
      font-style: normal;
      font-weight: 500;
      font-display: swap;
      src: url("/static/fonts/GolosText-500.ttf") format("truetype");
    }

    @font-face {
      font-family: "Golos";
      font-style: normal;
      font-weight: 600;
      font-display: swap;
      src: url("/static/fonts/GolosText-600.ttf") format("truetype");
    }

    @font-face {
      font-family: "Golos";
      font-style: normal;
      font-weight: 700;
      font-display: swap;
      src: url("/static/fonts/GolosText-700.ttf") format("truetype");
    }

    @font-face {
      font-family: "Golos";
      font-style: normal;
      font-weight: 800;
      font-display: swap;
      src: url("/static/fonts/GolosText-800.ttf") format("truetype");
    }
""".strip()

GOOGLE_FONTS_SNIPPETS = (
    '  <link rel="preconnect" href="https://fonts.googleapis.com">\n',
    '  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>\n',
    '  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">\n',
)


def _renderHtmlPage(html: str) -> HTMLResponse:
    for snippet in GOOGLE_FONTS_SNIPPETS:
        html = html.replace(snippet, "")

    html = html.replace('"Golos Text"', '"Golos"')

    if LOCAL_GOLOS_FONT_CSS not in html:
        html = html.replace("<style>", f"<style>\n{LOCAL_GOLOS_FONT_CSS}\n", 1)

    return HTMLResponse(html)


def _hashPassword(password: str) -> str:
    salt = secrets.token_bytes(16)
    derived = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 260000)
    return f"pbkdf2_sha256$260000${salt.hex()}${derived.hex()}"


def _verifyPassword(password: str, passwordHash: str) -> bool:
    try:
        algorithm, iterationsRaw, saltHex, digestHex = passwordHash.split("$", 3)
        if algorithm != "pbkdf2_sha256":
            return False
        iterations = int(iterationsRaw)
        derived = hashlib.pbkdf2_hmac(
            "sha256",
            password.encode("utf-8"),
            bytes.fromhex(saltHex),
            iterations,
        )
        return hmac.compare_digest(derived.hex(), digestHex)
    except Exception:
        return False


def _normalizeRoles(roles: list[str] | tuple[str, ...] | set[str] | None) -> list[str]:
    normalized = [role for role in (roles or []) if role in ALL_ROLES]
    if normalized and USER_ROLE not in normalized:
        normalized.append(USER_ROLE)
    return [role for role in ALL_ROLES if role in normalized]


def _serializeRoles(roles: list[str] | tuple[str, ...] | set[str] | None) -> str:
    return ",".join(_normalizeRoles(roles))


def _normalizeDashboardLogin(login: object) -> str:
    return str(login or "").strip().lower()


def _getDashboardConfig(login: object) -> dict[str, object] | None:
    return DASHBOARD_USER_CONFIGS.get(_normalizeDashboardLogin(login))


def _userHasDashboard(login: object) -> bool:
    configValue = _getDashboardConfig(login)
    return bool(configValue and configValue.get("widgets"))


def _buildDashboardUrl(login: object) -> str:
    return f"/dashboards/{quote(str(login or '').strip())}"


def _parseDashboardSettings(rawSettings: object) -> dict[str, object]:
    if isinstance(rawSettings, dict):
        return rawSettings
    if isinstance(rawSettings, str) and rawSettings.strip():
        try:
            parsed = json.loads(rawSettings)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, dict) else {}
    return {}


def _parseRoles(rawRoles: object) -> list[str]:
    if not rawRoles:
        return []
    if isinstance(rawRoles, str):
        return _normalizeRoles([role.strip() for role in rawRoles.split(",") if role.strip()])
    if isinstance(rawRoles, (list, tuple, set)):
        return _normalizeRoles([str(role) for role in rawRoles])
    return []


def _hasRole(user: dict[str, object] | None, role: str) -> bool:
    if not user:
        return False
    roles = _parseRoles(user.get("roles"))
    return role in roles


def _hasAnyRole(user: dict[str, object] | None, roles: tuple[str, ...]) -> bool:
    return any(_hasRole(user, role) for role in roles)


def _buildIndexQuickLinks(user: dict[str, object] | None) -> str:
    links: list[str] = []
    userLogin = str((user or {}).get("login") or "").strip()
    if _userHasDashboard(userLogin):
        links.append(f'<a class="dashboard-nav-button" href="{escape(_buildDashboardUrl(userLogin))}">Dashboard</a>')
    if _hasAnyRole(user, BITRIX_ROLES):
        links.append('<a class="bitrix-nav-button" href="/Bitrix">Bitrix</a>')
    if _hasAnyRole(user, (FINANCE_ROLE, ADMIN_ROLE, CFO_ROLE)):
        links.append('<a class="year-model-nav-button" href="/year-model">Модель года</a>')
    if _hasRole(user, ADMIN_ROLE):
        links.append('<a id="adminPageButton" href="/admin/users">Администрирование</a>')
    return "\n          ".join(links)


def _bitrixProtectedPath(path: str) -> bool:
    normalizedPath = str(path or "").lower()
    return (
        normalizedPath == "/bitrix"
        or normalizedPath.startswith("/bitrix/")
        or normalizedPath == "/api/bitrix"
        or normalizedPath.startswith("/api/bitrix/")
        or normalizedPath == "/api/internal/bitrix"
        or normalizedPath.startswith("/api/internal/bitrix/")
    )


def _bitrixAccessDeniedResponse(path: str) -> Response:
    if str(path or "").startswith("/api/"):
        return JSONResponse({"detail": BITRIX_ACCESS_DENIED}, status_code=403)
    return HTMLResponse(
        """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <title>Доступ запрещен</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
</head>
<body>
  <h1>Доступ запрещен</h1>
  <p>Раздел Bitrix доступен только пользователям с правами Admin, Finance или CFO.</p>
</body>
</html>""",
        status_code=403,
    )


def _publicPath(path: str) -> bool:
    return path in {
        "/login",
        "/forgot-password",
        "/reset-password",
        "/logout",
        "/change-password",
        "/health",
        "/db-health",
        "/api/auth/login",
        "/api/auth/request-password-reset",
        "/api/auth/reset-password",
        "/api/auth/change-password",
    } or path.startswith("/static")


def _seedDefaultAdminUsers() -> None:
    ensureUsersTable()
    seedInitialUsers(
        [
            {
                "login": login,
                "password_hash": _hashPassword("123"),
                "roles": _serializeRoles([ADMIN_ROLE]),
                "must_change_password": True,
            }
            for login in DEFAULT_ADMIN_LOGINS
        ]
    )


def _ensureAuthStorage() -> None:
    ensureUsersTable()
    _seedDefaultAdminUsers()


def _sessionStamp(user: dict[str, object]) -> str:
    # A reassigned login or a promotion must not elevate an existing browser session.
    identity = json.dumps([user["id"], user["login"], user["password_hash"], _parseRoles(user["roles"])])
    return hmac.new(SESSION_SECRET.encode(), identity.encode(), hashlib.sha256).hexdigest()


def _startSession(request: Request, user: dict[str, object]) -> None:
    request.session.clear()
    request.session.update(user_login=user["login"], account_stamp=_sessionStamp(user))


def _getCurrentUser(request: Request) -> dict[str, object] | None:
    try:
        userLogin = request.session.get("user_login")
    except (AssertionError, RuntimeError):
        return None

    if not userLogin:
        return None

    user = getUserByLogin(str(userLogin))
    if not user or not hmac.compare_digest(str(request.session.get("account_stamp", "")), _sessionStamp(user)):
        request.session.clear()
        return None

    user["stored_roles"] = user.get("roles")
    user["roles"] = _parseRoles(user.get("roles"))
    return user


def _requireAuthenticatedUser(request: Request) -> dict[str, object]:
    user = getattr(request.state, "current_user", None) or _getCurrentUser(request)
    if not user:
        raise HTTPException(status_code=401, detail="Authentication required")
    return user


def _requireAdminUser(request: Request) -> dict[str, object]:
    user = _requireAuthenticatedUser(request)
    if not _hasRole(user, ADMIN_ROLE):
        raise HTTPException(status_code=403, detail="Admin access required")
    return user


def _requireBitrixAccess(request: Request) -> None:
    if not _hasAnyRole(_requireAuthenticatedUser(request), BITRIX_ROLES):
        raise HTTPException(status_code=403, detail=BITRIX_ACCESS_DENIED)


def _requireDashboardAccess(request: Request, dashboardLogin: str) -> dict[str, object]:
    if not _userHasDashboard(dashboardLogin):
        raise HTTPException(status_code=404, detail="Dashboard is not configured")

    user = _requireAuthenticatedUser(request)
    currentLogin = _normalizeDashboardLogin(user.get("login"))
    targetLogin = _normalizeDashboardLogin(dashboardLogin)
    if currentLogin != targetLogin and not _hasRole(user, ADMIN_ROLE):
        raise HTTPException(status_code=403, detail="Dashboard access denied")
    return user


def _getSafeNextPath(nextPath: str | None) -> str:
    candidate = str(nextPath or "").strip()
    if not candidate.startswith("/") or candidate.startswith("//"):
        return "/"
    return candidate or "/"


@app.exception_handler(AccountAccessDenied)
async def accountAccessDenied(request: Request, error: AccountAccessDenied):
    return JSONResponse({"detail": str(error)}, status_code=403)


@app.middleware("http")
async def authMiddleware(request: Request, call_next):
    path = request.url.path
    if request.method not in {"GET", "HEAD", "OPTIONS"} and path.startswith(
            ("/api/admin/users", "/api/salaries", "/api/auth/", "/api/bitrix/bdds")):
        origin = request.headers.get("origin")
        if (origin and origin != str(request.base_url).rstrip("/")) or request.headers.get("sec-fetch-site") == "cross-site":
            return JSONResponse({"detail": "Недопустимый источник запроса"}, status_code=403)
    if not config.databaseUrl:
        return await call_next(request)

    if _publicPath(path):
        if path.startswith("/api/auth/"):
            _ensureAuthStorage()
        return await call_next(request)

    _ensureAuthStorage()

    user = _getCurrentUser(request)
    if not user:
        if path.startswith("/api/"):
            return JSONResponse({"detail": "Authentication required"}, status_code=401)
        return RedirectResponse(url=f"/login?next={quote(str(request.url.path))}", status_code=303)

    request.state.current_user = user

    if bool(user.get("must_change_password")) and path != "/change-password":
        if path.startswith("/api/"):
            return JSONResponse({"detail": "Password change required", "must_change_password": True}, status_code=403)
        return RedirectResponse(url="/change-password", status_code=303)

    if _bitrixProtectedPath(path) and not _hasAnyRole(user, BITRIX_ROLES):
        return _bitrixAccessDeniedResponse(path)

    return await call_next(request)


app.add_middleware(SessionMiddleware, secret_key=SESSION_SECRET, same_site="lax", https_only=config.appEnv == "production")


class ProjectSettingsUpdate(BaseModel):
    enabled_project_ids: list[int] = []
    partial_project_ids: list[int] = []


class PlanningProjectPayload(BaseModel):
    direction: str | None = None
    project_name: str
    redmine_identifier: str | None = None
    pm_name: str | None = None
    customer: str | None = None
    start_date: str | None = None
    next_deadline: str | None = None
    end_date: str | None = None
    development_hours: float | None = None
    year_1: int | None = None
    hours_1: float | None = None
    year_2: int | None = None
    hours_2: float | None = None
    year_3: int | None = None
    hours_3: float | None = None
    baseline_estimate_hours: float | None = None
    p1: float | None = None
    p2: float | None = None
    use_risk_plan: bool = False
    estimate_doc_url: str | None = None
    bitrix_url: str | None = None
    comment_text: str | None = None
    question_flag: bool = False
    is_closed: bool = False


class BitrixCapturePagePayload(BaseModel):
    session_id: str
    entity: str
    start: int = 0
    final_attempt: bool = True


class BitrixCaptureFinishPayload(BaseModel):
    session_id: str


class LoginPayload(BaseModel):
    login: str
    password: str


class ChangePasswordPayload(BaseModel):
    new_password: str


class PasswordResetRequestPayload(BaseModel):
    email: str


class PasswordResetCompletePayload(BaseModel):
    token: str
    new_password: str


class UserPayload(BaseModel):
    login: str
    password: str | None = None
    roles: list[str] = []
    must_change_password: bool = False
    receive_sync_status: bool = False


class DashboardSettingsPayload(BaseModel):
    settings: dict[str, object] = {}


class WeeklyFeatureReportSettingsPayload(BaseModel):
    hidden_project_keys: list[str] = []


def _buildRedmineApiSession() -> requests.Session:
    session = requests.Session()
    session.headers.update({"X-Redmine-API-Key": config.apiKey})
    return session


def _parseRedmineIsoDate(value: str | None) -> datetime | None:
    if not value:
        return None

    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _hashResetToken(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


def _getBaseUrl(request: Request | None = None) -> str:
    configuredBaseUrl = str(config.appBaseUrl or "").strip().rstrip("/")
    if configuredBaseUrl:
        return configuredBaseUrl

    if request is not None:
        return str(request.base_url).rstrip("/")

    return f"http://{config.appHost}:{config.appPort}".rstrip("/")


def _buildPasswordResetLink(request: Request, token: str) -> str:
    return f"{_getBaseUrl(request)}/reset-password?token={quote(token)}"


def _sendPasswordResetEmail(loginValue: str, resetUrl: str) -> None:
    smtpHost = str(config.smtpHost or "").strip()
    smtpFromEmail = str(config.smtpFromEmail or "").strip()
    if not smtpHost or not smtpFromEmail:
        raise RuntimeError("SMTP is not configured")

    message = EmailMessage()
    message["Subject"] = "Сброс пароля"
    message["From"] = (
        f"{config.smtpFromName} <{smtpFromEmail}>"
        if str(config.smtpFromName or "").strip()
        else smtpFromEmail
    )
    message["To"] = loginValue
    message.set_content(
        "\n".join(
            [
                "Здравствуйте!",
                "",
                "Для сброса пароля перейдите по ссылке:",
                resetUrl,
                "",
                "Если вы не запрашивали сброс пароля, просто проигнорируйте это письмо.",
                "Ссылка действует 30 минут.",
            ]
        )
    )

    smtpPort = int(config.smtpPort or 0) or (465 if config.smtpUseSsl else 587)
    if config.smtpUseSsl:
        with smtplib.SMTP_SSL(smtpHost, smtpPort, timeout=30) as smtp:
            if config.smtpUsername:
                smtp.login(config.smtpUsername, config.smtpPassword)
            smtp.send_message(message)
        return

    with smtplib.SMTP(smtpHost, smtpPort, timeout=30) as smtp:
        smtp.ehlo()
        if config.smtpUseTls:
            smtp.starttls()
            smtp.ehlo()
        if config.smtpUsername:
            smtp.login(config.smtpUsername, config.smtpPassword)
        smtp.send_message(message)


AUTH_PAGE_STYLES = """
    body {
      margin: 0;
      min-height: 100vh;
      display: flex;
      align-items: center;
      justify-content: center;
      padding: 24px;
      font-family: "Golos", "Segoe UI", sans-serif;
      background: linear-gradient(180deg, #f6f9fb 0%, #eef6f7 100%);
      color: #16324a;
    }
    .card {
      width: min(520px, 100%);
      background: #ffffff;
      border: 1px solid #d9e5eb;
      border-radius: 16px;
      box-shadow: 0 18px 40px rgba(22, 50, 74, 0.08);
      padding: 28px 28px 24px;
    }
    .brand {
      display: inline-flex;
      align-items: center;
      margin-bottom: 18px;
    }
    .brand img {
      width: 180px;
      height: auto;
      display: block;
    }
    h1 {
      margin: 0 0 10px;
      font-size: clamp(1.8rem, 4vw, 2.4rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }
    .lead {
      margin: 0 0 22px;
      color: #64798d;
      line-height: 1.55;
    }
    form {
      display: grid;
      gap: 16px;
    }
    label {
      display: grid;
      gap: 7px;
      font-size: 0.96rem;
      font-weight: 600;
    }
    input {
      width: 100%;
      border: 1px solid #d9e5eb;
      border-radius: 10px;
      padding: 12px 14px;
      font: inherit;
      color: #16324a;
      background: #ffffff;
    }
    button {
      border: 0;
      border-radius: 10px;
      padding: 13px 18px;
      background: #ff6c0e;
      color: #ffffff;
      font: inherit;
      font-weight: 700;
      cursor: pointer;
    }
    button:disabled {
      opacity: 0.7;
      cursor: wait;
    }
    .secondary-link {
      display: inline;
      color: #375d77;
      text-decoration: underline;
      text-underline-offset: 2px;
      font-weight: 600;
    }
    .secondary-link:hover {
      color: #ff6c0e;
    }
    .status {
      min-height: 22px;
      color: #64798d;
      font-size: 0.95rem;
    }
    .status.error {
      color: #d54343;
    }
""".strip()


def buildLoginPage(nextPath: str = "/") -> str:
    safeNextPath = escape(_getSafeNextPath(nextPath))
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Вход в систему</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
{LOCAL_GOLOS_FONT_CSS}
{AUTH_PAGE_STYLES}
  </style>
</head>
<body>
  <section class="card">
    <a class="brand" href="/" aria-label="СМС-ИТ">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Вход в систему</h1>
    <p class="lead">Введите логин и пароль, чтобы открыть систему анализа проектов Redmine.</p>
    <form id="loginForm">
      <input id="nextPathInput" type="hidden" value="{safeNextPath}">
      <label for="loginInput">
        Логин
        <input id="loginInput" type="text" autocomplete="username" required>
      </label>
      <label for="passwordInput">
        Пароль
        <input id="passwordInput" type="password" autocomplete="current-password" required>
      </label>
      <button id="loginButton" type="submit">Войти</button>
    </form>
    <a class="secondary-link" href="/forgot-password">Сбросить пароль</a>
    <div class="status" id="loginStatus"></div>
  </section>

  <script>
    const loginForm = document.getElementById("loginForm");
    const loginButton = document.getElementById("loginButton");
    const loginStatus = document.getElementById("loginStatus");
    const nextPathInput = document.getElementById("nextPathInput");

    function setStatus(message, kind = "") {{
      loginStatus.textContent = message;
      loginStatus.className = "status" + (kind ? " " + kind : "");
    }}

    loginForm.addEventListener("submit", async (event) => {{
      event.preventDefault();
      loginButton.disabled = true;
      setStatus("Проверяем логин и пароль...");

      try {{
        const response = await fetch(`/api/auth/login?next=${{encodeURIComponent(nextPathInput.value || "/")}}`, {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{
            login: document.getElementById("loginInput").value,
            password: document.getElementById("passwordInput").value,
          }}),
        }});
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось войти в систему.");
        }}

        const nextPath = payload.next_path || nextPathInput.value || "/";
        window.location.href = payload.must_change_password ? "/change-password" : nextPath;
      }} catch (error) {{
        setStatus(error.message, "error");
        loginButton.disabled = false;
      }}
    }});
  </script>
</body>
</html>"""


def buildForgotPasswordPage() -> str:
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сброс пароля</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
{LOCAL_GOLOS_FONT_CSS}
{AUTH_PAGE_STYLES}
  </style>
</head>
<body>
  <section class="card">
    <a class="brand" href="/" aria-label="СМС-ИТ">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Сброс пароля</h1>
    <p class="lead">Введите email-логин. Мы отправим письмо со ссылкой для задания нового пароля.</p>
    <form id="forgotPasswordForm">
      <label for="emailInput">
        Email
        <input id="emailInput" type="email" autocomplete="email" required>
      </label>
      <button id="forgotPasswordButton" type="submit">Отправить письмо</button>
    </form>
    <a class="secondary-link" href="/login">Вернуться ко входу</a>
    <div class="status" id="forgotPasswordStatus"></div>
  </section>

  <script>
    const forgotPasswordForm = document.getElementById("forgotPasswordForm");
    const forgotPasswordButton = document.getElementById("forgotPasswordButton");
    const forgotPasswordStatus = document.getElementById("forgotPasswordStatus");

    function setStatus(message, kind = "") {{
      forgotPasswordStatus.textContent = message;
      forgotPasswordStatus.className = "status" + (kind ? " " + kind : "");
    }}

    forgotPasswordForm.addEventListener("submit", async (event) => {{
      event.preventDefault();
      forgotPasswordButton.disabled = true;
      setStatus("Отправляем письмо...");
      try {{
        const response = await fetch("/api/auth/request-password-reset", {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{ email: document.getElementById("emailInput").value }}),
        }});
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось отправить письмо.");
        }}
        setStatus(payload.detail || "Если пользователь найден, письмо отправлено.");
      }} catch (error) {{
        setStatus(error.message, "error");
      }} finally {{
        forgotPasswordButton.disabled = false;
      }}
    }});
  </script>
</body>
</html>"""


def buildResetPasswordPage(token: str) -> str:
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Новый пароль</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
{LOCAL_GOLOS_FONT_CSS}
{AUTH_PAGE_STYLES}
  </style>
</head>
<body>
  <section class="card">
    <a class="brand" href="/" aria-label="СМС-ИТ">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Задание нового пароля</h1>
    <p class="lead">Введите новый пароль. После сохранения можно будет войти в систему под этим логином.</p>
    <form id="resetPasswordForm">
      <input id="tokenInput" type="hidden" value="{escape(token)}">
      <label for="newPasswordInput">
        Новый пароль
        <input id="newPasswordInput" type="password" autocomplete="new-password" required>
      </label>
      <button id="resetPasswordButton" type="submit">Сохранить пароль</button>
    </form>
    <a class="secondary-link" href="/login">Вернуться ко входу</a>
    <div class="status" id="resetPasswordStatus"></div>
  </section>

  <script>
    const resetPasswordForm = document.getElementById("resetPasswordForm");
    const resetPasswordButton = document.getElementById("resetPasswordButton");
    const resetPasswordStatus = document.getElementById("resetPasswordStatus");

    function setStatus(message, kind = "") {{
      resetPasswordStatus.textContent = message;
      resetPasswordStatus.className = "status" + (kind ? " " + kind : "");
    }}

    resetPasswordForm.addEventListener("submit", async (event) => {{
      event.preventDefault();
      resetPasswordButton.disabled = true;
      setStatus("Сохраняем новый пароль...");
      try {{
        const response = await fetch("/api/auth/reset-password", {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{
            token: document.getElementById("tokenInput").value,
            new_password: document.getElementById("newPasswordInput").value,
          }}),
        }});
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось сохранить новый пароль.");
        }}
        setStatus("Пароль обновлен. Перенаправляем на форму входа...");
        window.setTimeout(() => {{ window.location.href = "/login"; }}, 900);
      }} catch (error) {{
        setStatus(error.message, "error");
        resetPasswordButton.disabled = false;
      }}
    }});
  </script>
</body>
</html>"""


def buildChangePasswordPage() -> str:
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Смена пароля</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
{LOCAL_GOLOS_FONT_CSS}
{AUTH_PAGE_STYLES}
  </style>
</head>
<body>
  <section class="card">
    <a class="brand" href="/" aria-label="СМС-ИТ">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Смена пароля</h1>
    <p class="lead">Для этого пользователя требуется обязательная смена пароля перед продолжением работы.</p>
    <form id="changePasswordForm">
      <label for="changePasswordInput">
        Новый пароль
        <input id="changePasswordInput" type="password" autocomplete="new-password" required>
      </label>
      <button id="changePasswordButton" type="submit">Сменить пароль</button>
    </form>
    <div class="status" id="changePasswordStatus"></div>
  </section>

  <script>
    const changePasswordForm = document.getElementById("changePasswordForm");
    const changePasswordButton = document.getElementById("changePasswordButton");
    const changePasswordStatus = document.getElementById("changePasswordStatus");

    function setStatus(message, kind = "") {{
      changePasswordStatus.textContent = message;
      changePasswordStatus.className = "status" + (kind ? " " + kind : "");
    }}

    changePasswordForm.addEventListener("submit", async (event) => {{
      event.preventDefault();
      changePasswordButton.disabled = true;
      setStatus("Сохраняем пароль...");
      try {{
        const response = await fetch("/api/auth/change-password", {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{
            new_password: document.getElementById("changePasswordInput").value,
          }}),
        }});
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось сменить пароль.");
        }}
        setStatus("Пароль обновлен. Перенаправляем...");
        window.setTimeout(() => {{
          window.location.href = payload.next_path || "/";
        }}, 900);
      }} catch (error) {{
        setStatus(error.message, "error");
        changePasswordButton.disabled = false;
      }}
    }});
  </script>
</body>
</html>"""


def serializeAdminUser(user: dict[str, object]) -> dict[str, object]:
    loginValue = str(user.get("login") or "")
    hasDashboard = _userHasDashboard(loginValue)
    return {
        "id": user.get("id"),
        "login": loginValue,
        "roles": _parseRoles(user.get("roles")),
        "must_change_password": bool(user.get("must_change_password")),
        "receive_sync_status": bool(user.get("receive_sync_status")),
        "has_dashboard": hasDashboard,
        "dashboard_url": _buildDashboardUrl(loginValue) if hasDashboard else "",
    }


def buildAdminUsersPage(users: list[dict[str, object]], *, can_manage_cfo: bool = False) -> str:
    usersJson = json.dumps(
        [serializeAdminUser(user) for user in users],
        ensure_ascii=False,
    ).replace("<", "\\u003c")
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Администрирование пользователей</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
{LOCAL_GOLOS_FONT_CSS}
    body {{
      margin: 0;
      font-family: "Golos", "Segoe UI", sans-serif;
      background: #f6f9fb;
      color: #16324a;
    }}
    main {{
      max-width: 1320px;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }}
    h1 {{
      margin: 0 0 12px;
      font-size: clamp(1.85rem, 4.2vw, 2.75rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}
    .lead {{
      margin: 0 0 18px;
      color: #64798d;
      line-height: 1.55;
    }}
    .top-link {{
      display: inline-flex;
      margin-bottom: 18px;
      color: #375d77;
      text-decoration: underline;
      text-underline-offset: 2px;
      font-weight: 600;
    }}
    .layout {{
      display: grid;
      gap: 18px;
    }}
    .panel {{
      background: #ffffff;
      border: 1px solid #d9e5eb;
      border-radius: 8px;
      box-shadow: 0 12px 24px rgba(22, 50, 74, 0.06);
      padding: 18px 20px 20px;
    }}
    .table-wrap {{
      overflow: auto;
      border: 1px solid #d9e5eb;
      border-radius: 8px;
      background: #ffffff;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      min-width: 760px;
    }}
    th, td {{
      border-bottom: 1px solid #d9e5eb;
      padding: 10px 12px;
      text-align: left;
      vertical-align: top;
      line-height: 1.45;
    }}
    th {{
      background: #f8fbfd;
      font-weight: 700;
    }}
    .row-actions {{
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
    }}
    .row-actions button, .form-actions button {{
      border: 0;
      border-radius: 8px;
      padding: 9px 14px;
      font: inherit;
      font-weight: 700;
      cursor: pointer;
      color: #ffffff;
    }}
    .edit-button {{ background: #375d77; }}
    .delete-button {{ background: #d54343; }}
    .dashboard-button {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 32px;
      margin-left: 10px;
      padding: 0 10px;
      border-radius: 8px;
      background: #52cee6;
      color: #16324a;
      text-decoration: none;
      font-weight: 700;
      white-space: nowrap;
    }}
    .admin-log-button {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 36px;
      margin: 0 0 18px 12px;
      padding: 0 14px;
      border-radius: 8px;
      background: #eef2f5;
      color: #16324a;
      text-decoration: none;
      font-weight: 700;
      white-space: nowrap;
    }}
    .save-button {{ background: #ff6c0e; }}
    .reset-button {{ background: #375d77; }}
    .form-grid {{
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
      gap: 14px 16px;
    }}
    .field {{
      display: flex;
      flex-direction: column;
      gap: 6px;
    }}
    .field label {{
      font-weight: 700;
    }}
    .field input {{
      width: 100%;
      border: 1px solid #d9e5eb;
      border-radius: 6px;
      padding: 10px 12px;
      font: inherit;
      color: #16324a;
      background: #ffffff;
    }}
    .roles-grid {{
      display: flex;
      gap: 14px;
      flex-wrap: wrap;
      align-items: center;
      min-height: 42px;
    }}
    .checkbox-field {{
      display: inline-flex;
      align-items: center;
      gap: 8px;
      font-weight: 600;
    }}
    .form-actions {{
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      margin-top: 16px;
    }}
    .status {{
      min-height: 22px;
      margin-top: 12px;
      color: #64798d;
      font-size: 0.95rem;
    }}
    .status.error {{ color: #d54343; }}
    .panel + .panel {{ margin-top: 16px; }}
    .role-guide summary {{ cursor: pointer; color: #17436a; font-size: 19px; font-weight: 600; }}
    .role-guide .table-wrap {{ margin-top: 12px; }}
    .role-guide table {{ min-width: 610px; font-size: 14px; }}
    .role-guide td,.role-guide th {{ vertical-align: middle; padding: 6px 12px; }}
    .role-guide :is(td,th):not(:first-child) {{ text-align: center; width: 10%; }}
    .role-guide tr:last-child td {{ border-bottom: 0; }}
    .role-guide p,.protected-account {{ color: #486277; font-size: 14px; line-height: 1.5; }}
    .role-guide p {{ margin: 10px 0 0; }}
    .field input {{ box-sizing: border-box; }}
    .field input[type="checkbox"] {{ width: auto; accent-color: #375d77; }}
    .roles-grid {{ gap: 8px; }}
    .roles-grid label:has(input:disabled) {{ color: #687b89; }}
  </style>
</head>
<body>
  <main>
    <a class="top-link" href="/">Вернуться на главную</a>
    <a class="admin-log-button" href="/admin/project-settings-log">Лог</a>
    <h1>Администрирование пользователей</h1>
    <p class="lead">Здесь можно создавать пользователей, выдавать роли и включать обязательную смену пароля.</p>
    <details class="panel role-guide" open>
      <summary>Какие формы доступны каждой роли</summary>
      <div class="table-wrap">
        <table aria-label="Доступ к формам по ролям">
          <thead><tr><th>Формы</th><th>User</th><th>Finance</th><th>Admin</th><th>CFO</th></tr></thead>
          <tbody>
            <tr><td>Redmine · проекты, планирование, срезы, трудозатраты и отчёты</td><td>Да</td><td>Да</td><td>Да</td><td>Да</td></tr>
            <tr><td>Персональная панель Dashboard, если настроена</td><td>Своя</td><td>Своя</td><td>Все</td><td>Своя</td></tr>
            <tr><td>Bitrix · сделки, лиды, счета, сводный отчёт и сравнение срезов</td><td>—</td><td>Да</td><td>Да</td><td>Да</td></tr>
            <tr><td>Модель года и сверка CRM</td><td>—</td><td>Да</td><td>Да</td><td>Да</td></tr>
            <tr><td>Администрирование пользователей и журнал настроек проектов</td><td>—</td><td>—</td><td>Да</td><td>—</td></tr>
            <tr><td>Загрузка и просмотр зарплат сотрудников</td><td>—</td><td>—</td><td>—</td><td>Да</td></tr>
          </tbody>
        </table>
      </div>
      <p>Права нескольких ролей складываются. Только пользователь с обеими ролями <b>Admin и CFO</b> может назначать и снимать CFO, менять или удалять учётные записи с этой ролью.</p>
    </details>

    <section class="panel">
      <h2>Пользователи</h2>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Логин</th>
              <th>Права</th>
              <th>Сменить пароль</th>
              <th>Получать статус синхронизации</th>
              <th>Действия</th>
            </tr>
          </thead>
          <tbody id="usersTableBody"></tbody>
        </table>
      </div>
    </section>

    <section class="panel">
      <h2 id="userFormTitle">Новый пользователь</h2>
      <form id="userForm">
        <input id="userId" type="hidden">
        <div class="form-grid">
          <div class="field">
            <label for="userLogin">Логин</label>
            <input id="userLogin" type="email" required>
          </div>
          <div class="field">
            <label for="userPassword">Пароль</label>
            <input id="userPassword" type="password" autocomplete="new-password">
          </div>
          <div class="field">
            <label>Права</label>
            <div class="roles-grid">
              <label class="checkbox-field"><input type="checkbox" value="User" class="role-checkbox"> <span>User</span></label>
              <label class="checkbox-field"><input type="checkbox" value="Finance" class="role-checkbox"> <span>Finance</span></label>
              <label class="checkbox-field"><input type="checkbox" value="Admin" class="role-checkbox"> <span>Admin</span></label>
              <label class="checkbox-field"><input type="checkbox" value="CFO" class="role-checkbox"{'' if can_manage_cfo else ' disabled'}> <span>CFO</span></label>
            </div>
          </div>
          <div class="field">
            <label class="checkbox-field" for="userMustChangePassword">
              <input id="userMustChangePassword" type="checkbox">
              <span>Сменить пароль</span>
            </label>
          </div>
          <div class="field">
            <label class="checkbox-field" for="userReceiveSyncStatus">
              <input id="userReceiveSyncStatus" type="checkbox">
              <span>Получать статус синхронизации</span>
            </label>
          </div>
        </div>
        <div class="form-actions">
          <button class="save-button" type="submit">Сохранить</button>
          <button class="reset-button" id="resetUserFormButton" type="button">Очистить форму</button>
        </div>
      </form>
      <div class="status" id="userStatus"></div>
    </section>
  </main>

  <script>
    const initialUsers = {usersJson};
    const canManageCfo = {json.dumps(can_manage_cfo)};
    const protectedAccount = user => !canManageCfo && user.roles.includes("CFO");
    const loginText = login => String(login || "").replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");
    const usersTableBody = document.getElementById("usersTableBody");
    const userForm = document.getElementById("userForm");
    const userFormTitle = document.getElementById("userFormTitle");
    const userId = document.getElementById("userId");
    const userLogin = document.getElementById("userLogin");
    const userPassword = document.getElementById("userPassword");
    const userReceiveSyncStatus = document.getElementById("userReceiveSyncStatus");
    const userMustChangePassword = document.getElementById("userMustChangePassword");
    const userStatus = document.getElementById("userStatus");
    const resetUserFormButton = document.getElementById("resetUserFormButton");

    let currentUsers = Array.isArray(initialUsers) ? initialUsers : [];

    function setStatus(message, kind = "") {{
      userStatus.textContent = message;
      userStatus.className = "status" + (kind ? " " + kind : "");
    }}

    function selectedRoles() {{
      return Array.from(document.querySelectorAll(".role-checkbox:checked")).map((checkbox) => checkbox.value);
    }}

    function resetUserForm() {{
      userForm.reset();
      userId.value = "";
      userFormTitle.textContent = "Новый пользователь";
      setStatus("");
    }}

    function fillUserForm(user) {{
      userId.value = user.id ?? "";
      userLogin.value = user.login ?? "";
      userPassword.value = "";
      userMustChangePassword.checked = Boolean(user.must_change_password);
      userReceiveSyncStatus.checked = Boolean(user.receive_sync_status);
      const roles = Array.isArray(user.roles) ? user.roles : [];
      document.querySelectorAll(".role-checkbox").forEach((checkbox) => {{
        checkbox.checked = roles.includes(checkbox.value);
      }});
      userFormTitle.textContent = "Редактирование пользователя";
      setStatus("Пользователь загружен в форму.");
      userForm.scrollIntoView({{ behavior: "smooth", block: "start" }});
    }}

    function renderUsers(users) {{
      if (!users.length) {{
        usersTableBody.innerHTML = '<tr><td colspan="5">Пока нет пользователей.</td></tr>';
        return;
      }}

      usersTableBody.innerHTML = users.map((user) => `
        <tr>
          <td>${{loginText(user.login)}}${{user.has_dashboard ? `<a class="dashboard-button" href="${{user.dashboard_url}}" target="_blank" rel="noreferrer">Dashboard</a>` : ""}}</td>
          <td>${{Array.isArray(user.roles) ? user.roles.join(", ") : ""}}</td>
          <td>${{user.must_change_password ? "Да" : "Нет"}}</td>
          <td>${{user.receive_sync_status ? "Да" : "Нет"}}</td>
          <td>
            ${{protectedAccount(user) ? '<span class="protected-account">Защищено · CFO</span>' : `<div class="row-actions">
              <button type="button" class="edit-button" data-action="edit" data-id="${{user.id}}">Изм.</button>
              <button type="button" class="delete-button" data-action="delete" data-id="${{user.id}}">Удалить</button>
            </div>`}}
          </td>
        </tr>
      `).join("");
    }}

    async function loadUsers() {{
      const response = await fetch("/api/admin/users");
      const payload = await response.json();
      if (!response.ok) {{
        throw new Error(payload.detail || "Не удалось загрузить пользователей.");
      }}
      currentUsers = Array.isArray(payload.users) ? payload.users : [];
      renderUsers(currentUsers);
    }}

    userForm.addEventListener("submit", async (event) => {{
      event.preventDefault();
      const id = userId.value;
      const method = id ? "PUT" : "POST";
      const url = id ? `/api/admin/users/${{encodeURIComponent(id)}}` : "/api/admin/users";
      setStatus(id ? "Сохраняем изменения..." : "Создаем пользователя...");
      try {{
        const response = await fetch(url, {{
          method,
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{
            login: userLogin.value,
            password: userPassword.value || null,
            roles: selectedRoles(),
            must_change_password: userMustChangePassword.checked,
            receive_sync_status: userReceiveSyncStatus.checked,
          }}),
        }});
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось сохранить пользователя.");
        }}
        await loadUsers();
        resetUserForm();
        setStatus(id ? "Пользователь обновлен." : "Пользователь создан.");
      }} catch (error) {{
        setStatus(error.message, "error");
      }}
    }});

    resetUserFormButton.addEventListener("click", resetUserForm);

    usersTableBody.addEventListener("click", async (event) => {{
      const target = event.target;
      if (!(target instanceof HTMLElement)) {{
        return;
      }}
      const action = target.dataset.action;
      const id = target.dataset.id;
      if (!action || !id) {{
        return;
      }}
      const user = currentUsers.find((item) => String(item.id) === String(id));
      if (!user) {{
        setStatus("Пользователь не найден.", "error");
        return;
      }}
      if (action === "edit") {{
        fillUserForm(user);
        return;
      }}
      if (action === "delete") {{
        if (!window.confirm(`Удалить пользователя "${{user.login}}"?`)) {{
          return;
        }}
        try {{
          setStatus("Удаляем пользователя...");
          const response = await fetch(`/api/admin/users/${{encodeURIComponent(id)}}`, {{ method: "DELETE" }});
          const payload = await response.json();
          if (!response.ok) {{
            throw new Error(payload.detail || "Не удалось удалить пользователя.");
          }}
          await loadUsers();
          if (String(userId.value) === String(id)) {{
            resetUserForm();
          }}
          setStatus("Пользователь удален.");
        }} catch (error) {{
          setStatus(error.message, "error");
        }}
      }}
    }});

    renderUsers(currentUsers);
  </script>
</body>
</html>"""


def buildProjectSettingsLogPage() -> str:
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Лог изменений проектов Redmine</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
{LOCAL_GOLOS_FONT_CSS}
    body {{
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      color: #16324a;
      background: #f6fafc;
    }}
    main {{
      width: min(1500px, calc(100% - 40px));
      margin: 0 auto;
      padding: 28px 0 48px;
    }}
    h1 {{
      margin: 0 0 10px;
      font-size: clamp(1.8rem, 4vw, 2.8rem);
      font-weight: 400;
      letter-spacing: -0.04em;
    }}
    .top-link {{
      display: inline-flex;
      margin-bottom: 18px;
      color: #375d77;
      text-decoration: underline;
      text-underline-offset: 2px;
      font-weight: 600;
    }}
    .panel {{
      background: #ffffff;
      border: 1px solid #d9e5eb;
      border-radius: 10px;
      box-shadow: 0 12px 24px rgba(22, 50, 74, 0.06);
      padding: 16px 18px 18px;
    }}
    .toolbar {{
      display: flex;
      gap: 12px;
      flex-wrap: wrap;
      align-items: end;
      margin-bottom: 12px;
    }}
    label {{
      display: flex;
      flex-direction: column;
      gap: 6px;
      font-weight: 700;
    }}
    input {{
      border: 1px solid #d9e5eb;
      border-radius: 8px;
      padding: 8px 10px;
      font: inherit;
      color: #16324a;
      background: #ffffff;
    }}
    button {{
      min-height: 38px;
      border: 1px solid #d9e5eb;
      border-radius: 8px;
      padding: 8px 12px;
      font: inherit;
      font-weight: 700;
      color: #16324a;
      background: #eef2f5;
      cursor: pointer;
    }}
    .meta {{
      min-height: 22px;
      color: #64798d;
      margin: 0 0 10px;
    }}
    .table-wrap {{
      overflow: auto;
      border: 1px solid #d9e5eb;
      border-radius: 8px;
      background: #ffffff;
      max-height: 75vh;
    }}
    table {{
      width: 100%;
      min-width: 1180px;
      border-collapse: collapse;
    }}
    th, td {{
      padding: 9px 10px;
      border-bottom: 1px solid #d9e5eb;
      text-align: left;
      vertical-align: middle;
      white-space: nowrap;
    }}
    th {{
      position: sticky;
      top: 0;
      z-index: 2;
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.76rem;
    }}
    .filter-row th {{
      top: 37px;
      background: #f8fbfd;
      z-index: 1;
    }}
    .filter-row input {{
      width: 100%;
      min-width: 0;
      padding: 6px 7px;
      font-size: 0.86rem;
    }}
    .mono {{ font-variant-numeric: tabular-nums; }}
    .changed-cell {{
      color: #d54343;
      font-weight: 700;
      background: #fff3f0;
    }}
  </style>
</head>
<body>
  <main>
    <a class="top-link" href="/admin/users">Вернуться в администрирование</a>
    <h1>Лог изменений проектов Redmine</h1>
    <section class="panel">
      <div class="toolbar">
        <label>Записей на странице
          <input id="limitInput" type="number" min="1" max="1000" step="1" value="100">
        </label>
        <button type="button" id="reloadButton">Показать</button>
      </div>
      <p class="meta" id="meta">Загружаем лог...</p>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Время</th>
              <th>ID проекта</th>
              <th>Идентификатор</th>
              <th>Название</th>
              <th>Пользователь</th>
              <th>Вкл. было</th>
              <th>Вкл. стало</th>
              <th>Част. было</th>
              <th>Част. стало</th>
            </tr>
            <tr class="filter-row">
              <th><input data-filter-key="changed_at" type="text"></th>
              <th><input data-filter-key="project_redmine_id" type="text"></th>
              <th><input data-filter-key="project_identifier" type="text"></th>
              <th><input data-filter-key="project_name" type="text"></th>
              <th><input data-filter-key="changed_by" type="text"></th>
              <th><input data-filter-key="old_is_enabled" type="text"></th>
              <th><input data-filter-key="new_is_enabled" type="text"></th>
              <th><input data-filter-key="old_partial_load" type="text"></th>
              <th><input data-filter-key="new_partial_load" type="text"></th>
            </tr>
          </thead>
          <tbody id="logTableBody"></tbody>
        </table>
      </div>
    </section>
  </main>
  <script>
    const limitInput = document.getElementById("limitInput");
    const reloadButton = document.getElementById("reloadButton");
    const meta = document.getElementById("meta");
    const logTableBody = document.getElementById("logTableBody");
    const filterInputs = Array.from(document.querySelectorAll(".filter-row input"));
    let allRows = [];

    function escapeHtml(value) {{
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }}

    function formatDate(value) {{
      if (!value) return "—";
      const date = new Date(String(value));
      if (Number.isNaN(date.getTime())) {{
        return String(value).replace("T", " ").replace("+00:00", " UTC");
      }}
      return new Intl.DateTimeFormat("ru-RU", {{
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      }}).format(date);
    }}

    function boolText(value) {{
      if (value === null || value === undefined || value === "") return "—";
      return value ? "Да" : "Нет";
    }}

    function getValue(row, key) {{
      if (key === "changed_at") return formatDate(row.changed_at);
      if (key.includes("is_enabled") || key.includes("partial_load")) return boolText(row[key]);
      return String(row[key] ?? "—");
    }}

    function getFilters() {{
      const filters = {{}};
      filterInputs.forEach((input) => {{
        filters[input.dataset.filterKey || ""] = String(input.value || "").trim().toLowerCase();
      }});
      return filters;
    }}

    function renderRows() {{
      const filters = getFilters();
      const rows = allRows.filter((row) => {{
        return Object.entries(filters).every(([key, value]) => {{
          if (!key || !value) return true;
          return getValue(row, key).toLowerCase().includes(value);
        }});
      }});
      meta.textContent = `Загружено: ${{allRows.length}}. Показано после фильтра: ${{rows.length}}.`;
      if (!rows.length) {{
        logTableBody.innerHTML = '<tr><td colspan="9">Записи не найдены.</td></tr>';
        return;
      }}
      logTableBody.innerHTML = rows.map((row) => {{
        const enabledChanged = Boolean(row.old_is_enabled) !== Boolean(row.new_is_enabled);
        const partialChanged = Boolean(row.old_partial_load) !== Boolean(row.new_partial_load);
        return `
          <tr>
            <td class="mono">${{escapeHtml(formatDate(row.changed_at))}}</td>
            <td class="mono">${{escapeHtml(row.project_redmine_id ?? "—")}}</td>
            <td>${{escapeHtml(row.project_identifier || "—")}}</td>
            <td>${{escapeHtml(row.project_name || "—")}}</td>
            <td>${{escapeHtml(row.changed_by || "—")}}</td>
            <td class="${{enabledChanged ? "changed-cell" : ""}}">${{escapeHtml(boolText(row.old_is_enabled))}}</td>
            <td class="${{enabledChanged ? "changed-cell" : ""}}">${{escapeHtml(boolText(row.new_is_enabled))}}</td>
            <td class="${{partialChanged ? "changed-cell" : ""}}">${{escapeHtml(boolText(row.old_partial_load))}}</td>
            <td class="${{partialChanged ? "changed-cell" : ""}}">${{escapeHtml(boolText(row.new_partial_load))}}</td>
          </tr>
        `;
      }}).join("");
    }}

    async function loadRows() {{
      const limit = Math.max(1, Math.min(Number(limitInput.value || 100), 1000));
      limitInput.value = String(limit);
      meta.textContent = "Загружаем лог...";
      reloadButton.disabled = true;
      try {{
        const response = await fetch(`/api/admin/project-settings-log?limit=${{encodeURIComponent(limit)}}`);
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось загрузить лог.");
        }}
        allRows = Array.isArray(payload.rows) ? payload.rows : [];
        renderRows();
      }} catch (error) {{
        allRows = [];
        logTableBody.innerHTML = '<tr><td colspan="9">Не удалось загрузить лог.</td></tr>';
        meta.textContent = String(error.message || error);
      }} finally {{
        reloadButton.disabled = false;
      }}
    }}

    filterInputs.forEach((input) => input.addEventListener("input", renderRows));
    reloadButton.addEventListener("click", loadRows);
    limitInput.addEventListener("change", loadRows);
    loadRows();
  </script>
</body>
</html>"""


def _isIssueIncludedByPartialRules(issuePayload: dict[str, object], cutoffDateIso: str) -> tuple[bool, str]:
    status = issuePayload.get("status") or {}
    statusName = str(status.get("name") or "")
    isClosed = bool(status.get("is_closed"))
    closedOnRaw = issuePayload.get("closed_on")
    closedOn = _parseRedmineIsoDate(str(closedOnRaw) if closedOnRaw else None)
    cutoffDate = date.fromisoformat(cutoffDateIso)

    if not isClosed:
        return True, f"Задача открыта по статусу «{statusName}», поэтому попадает в частичный срез."

    if closedOn is None:
        return False, (
            f"Задача закрыта по статусу «{statusName}», но у нее нет даты closed_on, "
            "поэтому по текущим правилам в частичный срез не попадает."
        )

    if closedOn.date() >= cutoffDate:
        return True, (
            f"Задача закрыта {closedOn.date().isoformat()}, это не раньше порога {cutoffDateIso}, "
            "поэтому в частичный срез попадает."
        )

    return False, (
        f"Задача закрыта {closedOn.date().isoformat()}, это раньше порога {cutoffDateIso}, "
        "поэтому в частичный срез не попадает."
    )


def _fetchRedmineIssueById(session: requests.Session, issueRedmineId: int) -> dict[str, object] | None:
    response = session.get(
        f"{config.redmineUrl.rstrip('/')}/issues/{issueRedmineId}.json",
        params={"include": "children"},
        timeout=60,
    )
    response.raise_for_status()
    return (response.json() or {}).get("issue") or None


def _normalizeSearchText(value: object) -> str:
    return " ".join(str(value or "").strip().lower().split())


def _findMatchingCustomFields(
    issuePayload: dict[str, object],
    fieldNameQuery: str,
) -> list[dict[str, object]]:
    normalizedQuery = _normalizeSearchText(fieldNameQuery)
    matches: list[dict[str, object]] = []
    for field in issuePayload.get("custom_fields") or []:
        fieldName = str(field.get("name") or "")
        normalizedName = _normalizeSearchText(fieldName)
        if normalizedQuery and normalizedQuery in normalizedName:
            matches.append(
                {
                    "id": field.get("id"),
                    "name": fieldName,
                    "value": field.get("value"),
                }
            )

    return matches


def getLatestSnapshotIssuesWithExternalParents() -> dict[str, object]:
    ensureIssueSnapshotTables()

    candidates = listLatestSnapshotIssuesWithParents()
    if not candidates:
        return {"issues": [], "checked_count": 0, "error_count": 0}

    latestIssuesById: dict[int, dict[str, object]] = {}
    for issue in candidates:
        issueId = int(issue.get("issue_redmine_id") or 0)
        if issueId:
            latestIssuesById[issueId] = issue

    resultIssues: list[dict[str, object]] = []

    for issue in candidates:
        parentIssueId = int(issue.get("parent_issue_redmine_id") or 0)
        if not parentIssueId:
            continue

        parentIssue = latestIssuesById.get(parentIssueId)
        if not parentIssue:
            continue

        parentProjectId = int(parentIssue.get("project_redmine_id") or 0)
        childProjectId = int(issue.get("project_redmine_id") or 0)
        if not parentProjectId or parentProjectId == childProjectId:
            continue

        resultIssues.append(
            {
                **issue,
                "parent_project_redmine_id": parentProjectId,
                "parent_project_name": parentIssue.get("project_name"),
                "parent_project_identifier": parentIssue.get("project_identifier"),
                "parent_issue_subject": parentIssue.get("subject"),
                "parent_issue_tracker_name": parentIssue.get("tracker_name"),
                "parent_issue_status_name": parentIssue.get("status_name"),
            }
        )

    resultIssues.sort(
        key=lambda issue: (
            str(issue.get("project_name") or "").lower(),
            str(issue.get("captured_for_date") or ""),
            int(issue.get("issue_redmine_id") or 0),
        )
    )
    return {
        "issues": resultIssues,
        "checked_count": len(candidates),
        "error_count": 0,
    }


PAGE_HTML = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Redmine: проекты и срезы</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --panel-soft: #eef6f7;
      --sticky-top: 100px;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --danger: #ff6c0e;
      --shadow: 0 18px 40px rgba(22, 50, 74, 0.08);
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }

    * {
      box-sizing: border-box;
    }

    html {
      scroll-behavior: smooth;
    }

    body {
      margin: 0;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }

    .topbar {
      position: fixed;
      top: 0;
      left: 0;
      right: 0;
      z-index: 20;
      padding: 0 20px;
      background: #ffffff;
      border-bottom: 1px solid #eef2f6;
    }

    .topbar-spacer {
      height: 100px;
    }

    main {
      max-width: 1200px;
      margin: 0 auto;
      padding: 18px 20px 56px;
    }

    .hero {
      margin-bottom: 24px;
      padding: 0;
    }

    .brand-bar {
      max-width: 1200px;
      margin: 0 auto;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 24px;
      min-height: 100px;
    }

    .brand {
      display: inline-flex;
      align-items: center;
      gap: 0;
      text-decoration: none;
      color: inherit;
      flex: 0 0 auto;
    }

    .brand-logo-wrap {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 220px;
      height: 72px;
      padding: 0;
      border-radius: 0;
      background: transparent;
      border: 0;
      box-shadow: none;
    }

    .brand-logo {
      display: block;
      width: 100%;
      height: auto;
    }

    .hero-nav {
      display: flex;
      align-items: center;
      justify-content: flex-end;
      flex: 1 1 auto;
    }

    h1 {
      margin: 0 0 10px;
      font-size: clamp(2.15rem, 4.9vw, 3.6rem);
      line-height: 0.98;
      letter-spacing: -0.04em;
      font-weight: 400;
    }

    .quick-links {
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      margin: 0;
      justify-content: flex-end;
    }

    .quick-links a {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      padding: 10px 16px;
      border-radius: 6px;
      border: 1px solid transparent;
      color: #ffffff;
      text-decoration: none;
      font-weight: 600;
      box-shadow: var(--shadow-soft);
      transition: transform 120ms ease, border-color 120ms ease;
    }

    .quick-links a.dashboard-nav-button {
      background: var(--blue-302);
      color: #ffffff;
      border-color: transparent;
      box-shadow: 0 10px 18px rgba(55, 93, 119, 0.2);
    }

    .quick-links a.bitrix-nav-button {
      background: var(--yellow-109);
      color: var(--text);
      border-color: transparent;
      box-shadow: 0 10px 18px rgba(255, 198, 0, 0.24);
    }

    .quick-links a#adminPageButton {
      background: var(--cyan-310);
      color: var(--text);
      border-color: transparent;
      box-shadow: 0 10px 18px rgba(82, 206, 230, 0.24);
    }

    .quick-links a.year-model-nav-button {
      background: var(--orange-1585);
      color: #ffffff;
      border-color: transparent;
    }

    .quick-links a:hover {
      transform: translateY(-1px);
      filter: brightness(1.03);
    }

    .grid {
      display: grid;
      gap: 18px;
      grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
      margin-bottom: 22px;
    }

    .panel {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 20px;
      box-shadow: var(--shadow-soft);
    }

    .panel h2 {
      margin: 0 0 8px;
      font-size: 1.15rem;
    }

    .panel p {
      margin: 0 0 16px;
      color: var(--muted);
      line-height: 1.5;
    }

    .row {
      display: flex;
      gap: 12px;
      flex-wrap: wrap;
      align-items: center;
    }

    .stacked-actions {
      display: inline-flex;
      flex-direction: column;
      gap: 8px;
      align-items: stretch;
    }

    button {
      border: 0;
      border-radius: 6px;
      padding: 11px 18px;
      font: inherit;
      font-weight: 600;
      color: white;
      cursor: pointer;
      background: var(--blue-302);
      transition: transform 120ms ease, opacity 120ms ease;
      box-shadow: 0 14px 24px rgba(55, 93, 119, 0.22);
    }

    button:hover {
      transform: translateY(-1px);
    }

    #refreshProjectsButton,
    #planningProjectsPageButton,
    #projectsSummaryPageButton,
    #weeklyClosedFeaturesReportButton,
    #recaptureSnapshotsButton,
    #strangeIssuesPageButton,
    #deleteSnapshotsButton,
    #pruneSnapshotsButton {
      background: #eef2f6;
      color: var(--blue-302);
      box-shadow: 0 8px 16px rgba(22, 50, 74, 0.05);
    }

    #refreshProjectsButton:hover,
    #planningProjectsPageButton:hover,
    #projectsSummaryPageButton:hover,
    #weeklyClosedFeaturesReportButton:hover,
    #recaptureSnapshotsButton:hover,
    #strangeIssuesPageButton:hover,
    #deleteSnapshotsButton:hover,
    #pruneSnapshotsButton:hover {
      background: #e4eaef;
    }

    button:disabled {
      opacity: 0.55;
      cursor: not-allowed;
      transform: none;
    }

    button.danger {
      background: var(--orange-1585);
      box-shadow: 0 14px 24px rgba(255, 108, 14, 0.22);
    }

    #captureSnapshotsButton {
      background: var(--cyan-310);
      color: var(--blue-302);
      box-shadow: 0 14px 24px rgba(82, 206, 230, 0.24);
    }

    #projectsSummaryPageButton {
      background: var(--yellow-109);
      color: var(--blue-302);
      box-shadow: 0 14px 24px rgba(255, 198, 0, 0.24);
    }

    #weeklyClosedFeaturesReportButton {
      background: var(--yellow-109);
      color: var(--blue-302);
      box-shadow: 0 14px 24px rgba(255, 198, 0, 0.2);
    }

    #captureSnapshotsButton:hover {
      background: #44c8e0;
    }

    #projectsSummaryPageButton:hover {
      background: #f4bd00;
    }

    input[type="date"] {
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 10px 12px;
      font: inherit;
      color: var(--text);
      background: #fff;
    }

    .status {
      min-height: 24px;
      margin-top: 14px;
      font-size: 0.96rem;
      color: var(--muted);
    }

    .status.error {
      color: var(--danger);
    }

    .status.success {
      color: var(--blue-302);
    }

    .status-history-link {
      color: inherit;
      text-decoration: underline dotted rgba(55, 93, 119, 0.5);
      text-underline-offset: 3px;
      text-decoration-thickness: 1px;
      margin-left: 8px;
      cursor: pointer;
    }

    .status-history-link:hover {
      text-decoration-color: currentColor;
    }

    .status-history {
      margin-top: 10px;
      padding: 12px 14px;
      border: 1px solid rgba(55, 93, 119, 0.16);
      border-radius: 10px;
      background: rgba(247, 250, 252, 0.92);
      color: var(--text);
    }

    .status-history[hidden] {
      display: none;
    }

    .status-history-title {
      margin: 0 0 8px;
      font-size: 0.92rem;
      font-weight: 600;
      color: var(--blue-302);
    }

    .status-history-list {
      margin: 0;
      padding-left: 18px;
      display: grid;
      gap: 8px;
    }

    .status-history-list li {
      line-height: 1.45;
    }

    .status-history-empty {
      margin: 0;
      color: var(--muted);
    }

    .meta {
      font-size: 0.98rem;
      color: var(--muted);
    }

    .table-panel {
      margin-top: 20px;
    }

    .panel[id],
    article[id],
    section[id] {
      scroll-margin-top: 118px;
    }

    .table-toolbar {
      display: flex;
      gap: 12px;
      flex-wrap: wrap;
      align-items: center;
      margin: 14px 0 16px;
    }

    .table-toolbar label {
      font-weight: 600;
      color: var(--text);
    }

    .filter-input {
      width: 160px;
    }

    .filter-input-name {
      width: 240px;
    }

    .toolbar-spacer {
      flex: 1 1 auto;
    }

    .checkbox-cell {
      width: 7ch;
      min-width: 7ch;
      max-width: 7ch;
      white-space: nowrap;
    }

    .project-enabled-col {
      width: 11ch;
      min-width: 11ch;
      max-width: 11ch;
    }

    .project-name-cell {
      white-space: nowrap;
      position: relative;
      overflow: hidden;
    }

    .project-name-col {
      width: 25ch;
      min-width: 25ch;
      max-width: 25ch;
    }

    .project-sticky-3.project-name-cell {
      min-width: 25ch;
    }

    .projects-datetime-col {
      width: 28ch;
      min-width: 28ch;
      max-width: 28ch;
      white-space: nowrap;
    }

    .project-name-wrap {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      min-width: 0;
      max-width: 100%;
    }

    .project-planning-button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 18px;
      height: 18px;
      border: 1px solid #c9d7df;
      border-radius: 999px;
      background: #ffffff;
      color: #426179;
      text-decoration: none;
      font-size: 0.74rem;
      font-weight: 700;
      line-height: 1;
      box-shadow: none;
    }

    .project-planning-button:hover {
      border-color: #375d77;
      color: #375d77;
      background: #f5fafb;
    }

    .project-planning-button.has-planning {
      border-color: var(--yellow-109);
      background: var(--yellow-109);
      color: var(--blue-302);
      box-shadow: 0 0 0 1px rgba(255, 198, 0, 0.25);
    }

    .project-planning-button.has-planning:hover {
      border-color: #f4bd00;
      background: #f4bd00;
      color: var(--blue-302);
    }

    .project-tree {
      display: inline-flex;
      align-items: center;
      position: relative;
      padding-left: calc(var(--tree-level, 0) * 18px);
      min-width: 0;
      max-width: 100%;
    }

    .project-tree::before {
      content: "";
      position: absolute;
      left: calc((var(--tree-level, 0) - 1) * 18px + 6px);
      top: 50%;
      width: 10px;
      border-top: 1px solid #bfd0db;
      opacity: 0;
    }

    .project-tree.has-parent::before {
      opacity: 0.8;
    }

    table {
      width: 100%;
      border-collapse: separate;
      border-spacing: 0;
      background: var(--panel);
      border-radius: 8px;
    }

    .table-wrap {
      max-height: calc(100vh - 180px);
      overflow: auto;
      position: relative;
      border: 1px solid var(--line);
      border-radius: 8px;
    }

    th,
    td {
      text-align: left;
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
      vertical-align: top;
    }

    th {
      background: var(--panel-soft);
      font-size: 0.88rem;
      letter-spacing: 0.02em;
      text-transform: uppercase;
      color: #426179;
      position: sticky;
      top: 0;
      z-index: 4;
    }

    tr:last-child td {
      border-bottom: 0;
    }

    .project-row-disabled {
      color: #93a1af;
    }

    .project-row-disabled a {
      color: #93a1af;
      text-decoration-color: currentColor;
    }

    .project-row-disabled .project-enabled-checkbox,
    .project-row-disabled .project-partial-checkbox,
    .project-row-disabled #enableVisibleProjectsCheckbox {
      accent-color: #b4bec8;
    }

    .project-row-context-only {
      color: #bcc6cf;
      background: #fbfcfd;
    }

    .project-row-context-only a,
    .project-row-context-only .project-id-button,
    .project-row-context-only .project-capture-button {
      color: #bcc6cf;
      text-decoration-color: currentColor;
    }

    .project-row-context-only .project-planning-button {
      color: #a7b4bf;
      border-color: #d5dde5;
      background: #f8fafb;
    }

    .project-row-context-only .project-tree::before {
      border-top-color: #d8e0e7;
    }

    .mono {
      font-family: Consolas, "Courier New", monospace;
      font-size: 0.95rem;
    }

    .identifier-col {
      width: 13ch;
    }

    .project-link {
      color: var(--blue-302);
      text-decoration-line: underline;
      text-decoration-style: dashed;
      text-decoration-color: currentColor;
      text-decoration-thickness: 1px;
      text-underline-offset: 0.14em;
      white-space: nowrap;
      font-weight: 400;
      display: block;
      flex: 1 1 auto;
      min-width: 0;
      max-width: 100%;
      overflow: hidden;
      text-overflow: ellipsis;
    }

    .project-link:hover {
      color: var(--orange-1585);
      text-decoration-style: solid;
    }

    .project-id-button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-width: 56px;
      padding: 2px 0;
      color: var(--blue-302);
      background: transparent;
      border: 0;
      border-bottom: 1px dashed currentColor;
      border-radius: 0;
      box-shadow: none;
      font: inherit;
      font-weight: 700;
      cursor: pointer;
      text-decoration: none;
    }

    .project-id-button:hover {
      color: var(--orange-1585);
      border-bottom-style: solid;
      transform: none;
    }

    .project-id-button:disabled {
      color: var(--muted);
      border-bottom-color: transparent;
      background: transparent;
      cursor: default;
      opacity: 1;
    }

    .project-id-actions {
      display: inline-flex;
      align-items: center;
      gap: 6px;
      white-space: nowrap;
    }

    .project-capture-button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 22px;
      height: 22px;
      padding: 0;
      font-size: 0.8rem;
      line-height: 1;
      border-radius: 4px;
      background: var(--cyan-310);
      color: #16324a;
      box-shadow: none;
    }

    .project-capture-button:hover {
      transform: translateY(-1px);
    }

    .snapshot-filter-input {
      width: 240px;
    }

    @media (max-width: 700px) {
      .topbar {
        padding: 0 14px;
      }

      :root {
        --sticky-top: 136px;
      }

      .topbar-spacer {
        height: 136px;
      }

      main {
        padding: 18px 14px 40px;
      }

      .brand-bar {
        flex-direction: column;
        align-items: flex-start;
        justify-content: center;
        gap: 12px;
        min-height: 136px;
      }

      .hero-nav,
      .quick-links {
        justify-content: flex-start;
      }

      .brand-logo-wrap {
        width: 180px;
        height: 58px;
      }

      th,
      td {
        padding: 10px 9px;
        font-size: 0.93rem;
      }
    }
  </style>
</head>
<body id="top">
  <div class="topbar">
    <div class="brand-bar">
      <a class="brand" href="#top">
        <span class="brand-logo-wrap">
          <img
            class="brand-logo"
            src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg"
            alt="СМС-ИТ"
          >
        </span>
      </a>
      <nav class="hero-nav" aria-label="Быстрый переход по разделам">
        <div class="quick-links">
          __INDEX_QUICK_LINKS__
        </div>
      </nav>
    </div>
  </div>
  <div class="topbar-spacer" aria-hidden="true"></div>

  <main>
    <section class="hero">
      <h1>Анализ проектов Redmine</h1>
    </section>

    <section class="grid" id="data-load-section">
      <article class="panel" id="project-actions">
        <h2>Управление проектами</h2>
        <p>Получает список проектов из Redmine, добавляет новые записи и обновляет измененные.</p>
        <div class="row">
<button id="refreshProjectsButton" type="button">Синхронизация с Redmine</button>
          <span class="stacked-actions">
            <button id="projectsSummaryPageButton" type="button">Сводка по проектам</button>
            <button id="weeklyClosedFeaturesReportButton" type="button">Отчет за неделю</button>
          </span>
          <button id="planningProjectsPageButton" type="button">Планирование проектов</button>
        </div>
        <div class="status" id="projectsStatus"></div>
      </article>

      <article class="panel" id="snapshot-actions">
        <h2>Получение срезов задач</h2>
        <p>
          Запрашивает срезы только для тех проектов, по которым на сегодняшнюю дату
          еще нет записи в базе данных.
        </p>
        <p>
          <a class="project-link" href="/snapshot-rules" target="_blank" rel="noreferrer">Правила получения срезов</a>
        </p>
        <div class="row">
          <button id="captureSnapshotsButton" type="button">Получить срезы задач</button>
          <button id="recaptureSnapshotsButton" type="button">Обновить последние срезы</button>
          <button id="strangeIssuesPageButton" type="button">Вопросы по задачам</button>
        </div>
        <div class="status" id="captureStatus"></div>
        <div class="status-history" id="captureStatusHistory" hidden></div>
      </article>

      <article class="panel" id="delete-snapshot">
        <h2>Удаление среза по дате</h2>
        <p>Удаляет все срезы и все строки задач за выбранную календарную дату.</p>
        <div class="row">
          <input id="snapshotDateInput" type="date">
          <button id="deleteSnapshotsButton" class="danger" type="button">Очистить срез на дату</button>
          <button id="pruneSnapshotsButton" type="button">Проредить срезы</button>
        </div>
        <div class="status" id="deleteStatus"></div>
      </article>
    </section>

    <section class="panel table-panel" id="projects-table">
        <h2>Проекты Redmine</h2>
      <p class="meta" id="projectsCount">Загрузка списка проектов...</p>
      <div class="table-toolbar">
        <label for="projectsNameFilterInput">Фильтр по названию</label>
        <input
          id="projectsNameFilterInput"
          class="filter-input filter-input-name"
          type="text"
          placeholder="Введите часть названия"
        >
        <label for="projectsFactFilterInput">Мин. сумма факта за год по разработке и багфиксу</label>
        <input
          id="projectsFactFilterInput"
          class="filter-input"
          type="number"
          min="0"
          step="0.1"
          inputmode="decimal"
        >
        <label id="showDisabledProjectsLabel">
          <input id="showDisabledProjectsCheckbox" type="checkbox">
          <span>Показывать выключенные</span>
        </label>
        <span class="toolbar-spacer"></span>
        <button id="applyProjectsSettingsButton" type="button">Применить настройки сохранения</button>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th class="checkbox-cell project-enabled-col project-sticky-1">
                <label>
                  <input id="enableVisibleProjectsCheckbox" type="checkbox">
                  Вкл.
                </label>
              </th>
              <th class="checkbox-cell">Част.</th>
              <th class="project-sticky-2">ID</th>
              <th class="project-sticky-3 project-name-col">Название</th>
              <th class="identifier-col">Идентификатор</th>
              <th>Базовая оценка, ч</th>
              <th>Разработка: оценка, ч</th>
              <th>Разработка: факт за год, ч</th>
              <th>Процессы разработки: план, ч</th>
              <th>Процессы разработки: факт за год, ч</th>
              <th>Ошибка: оценка, ч</th>
              <th>Ошибка: факт за год, ч</th>
              <th>Статус проекта</th>
              <th>Дата последнего среза</th>
              <th class="projects-datetime-col">Обновлен в Redmine</th>
              <th class="projects-datetime-col">Синхронизирован</th>
            </tr>
          </thead>
          <tbody id="projectsTableBody"></tbody>
        </table>
      </div>
    </section>

    <section class="panel table-panel" id="snapshot-runs-table">
      <h2>Последние срезы задач</h2>
      <p class="meta" id="snapshotRunsCount">Загрузка списка срезов...</p>
      <div class="table-toolbar">
        <label for="snapshotRunsProjectFilterInput">Фильтр по проекту</label>
        <input
          id="snapshotRunsProjectFilterInput"
          class="filter-input snapshot-filter-input"
          type="text"
          placeholder="Введите часть названия проекта"
        >
        <label for="snapshotRunsPerProjectInput">Срезов на проект</label>
        <input
          id="snapshotRunsPerProjectInput"
          class="filter-input"
          type="number"
          min="1"
          max="50"
          step="1"
          value="3"
        >
      </div>
      <div class="filter-reset-wrap">
        <button type="button" class="filter-reset-button is-inactive" id="resetSnapshotFiltersButton">Сбросить фильтр</button>
      </div>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>ID</th>
              <th>Дата среза</th>
              <th>Част.</th>
              <th>Проект</th>
              <th>Идентификатор</th>
              <th>Задач</th>
              <th>Базовая оценка, ч</th>
              <th>План, ч</th>
              <th>Факт всего, ч</th>
              <th>Факт за год, ч</th>
              <th>Записан</th>
            </tr>
          </thead>
          <tbody id="snapshotRunsTableBody"></tbody>
        </table>
      </div>
    </section>
  </main>

  <script>
    const projectsStatus = document.getElementById("projectsStatus");
    const captureStatus = document.getElementById("captureStatus");
    const captureStatusHistory = document.getElementById("captureStatusHistory");
    const deleteStatus = document.getElementById("deleteStatus");
    const projectsCount = document.getElementById("projectsCount");
    const snapshotRunsCount = document.getElementById("snapshotRunsCount");
    const projectsTableBody = document.getElementById("projectsTableBody");
    const snapshotRunsTableBody = document.getElementById("snapshotRunsTableBody");
    const enableVisibleProjectsCheckbox = document.getElementById("enableVisibleProjectsCheckbox");
    const showDisabledProjectsCheckbox = document.getElementById("showDisabledProjectsCheckbox");
    const snapshotDateInput = document.getElementById("snapshotDateInput");
    const projectsNameFilterInput = document.getElementById("projectsNameFilterInput");
    const projectsFactFilterInput = document.getElementById("projectsFactFilterInput");
    const snapshotRunsProjectFilterInput = document.getElementById("snapshotRunsProjectFilterInput");
    const snapshotRunsPerProjectInput = document.getElementById("snapshotRunsPerProjectInput");
    const applyProjectsSettingsButton = document.getElementById("applyProjectsSettingsButton");
    const refreshProjectsButton = document.getElementById("refreshProjectsButton");
    const planningProjectsPageButton = document.getElementById("planningProjectsPageButton");
    const projectsSummaryPageButton = document.getElementById("projectsSummaryPageButton");
    const strangeIssuesPageButton = document.getElementById("strangeIssuesPageButton");
    const adminPageButton = document.getElementById("adminPageButton");
    const captureSnapshotsButton = document.getElementById("captureSnapshotsButton");
    const recaptureSnapshotsButton = document.getElementById("recaptureSnapshotsButton");
    const deleteSnapshotsButton = document.getElementById("deleteSnapshotsButton");
    const pruneSnapshotsButton = document.getElementById("pruneSnapshotsButton");
    let captureStatusPollTimer = null;
    let allProjects = [];
    let planningProjectIdentifiers = new Set();
    let allSnapshotRuns = [];
    let captureErrorsExpanded = false;
    const projectsNameFilterStorageKey = "redmine.projects.nameFilter";
    const projectsFactFilterStorageKey = "redmine.projects.factFilter.min";
    const showDisabledProjectsStorageKey = "redmine.projects.showDisabled";
    const snapshotRunsPerProjectStorageKey = "redmine.snapshotRuns.perProject";

    function setStatus(element, message, kind = "") {
      element.textContent = message;
      element.className = "status" + (kind ? " " + kind : "");
    }

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#39;");
    }

    function clearCaptureErrorHistory() {
      captureErrorsExpanded = false;
      captureStatusHistory.hidden = true;
      captureStatusHistory.innerHTML = "";
    }

    function renderCaptureErrorStatus(message) {
      captureStatus.className = "status error";
      captureStatus.innerHTML = `${escapeHtml(message)} <a href="#" class="status-history-link" id="captureStatusHistoryLink">Показать все ошибки</a>`;
      const historyLink = document.getElementById("captureStatusHistoryLink");
      if (historyLink) {
        historyLink.addEventListener("click", async (event) => {
          event.preventDefault();
          if (captureErrorsExpanded) {
            clearCaptureErrorHistory();
            captureStatus.className = "status error";
            captureStatus.innerHTML = `${escapeHtml(message)} <a href="#" class="status-history-link" id="captureStatusHistoryLink">Показать все ошибки</a>`;
            const resetLink = document.getElementById("captureStatusHistoryLink");
            if (resetLink) {
              resetLink.addEventListener("click", async (resetEvent) => {
                resetEvent.preventDefault();
                await loadCaptureErrorHistory(message);
              });
            }
            return;
          }
          await loadCaptureErrorHistory(message);
        });
      }
    }

    async function loadCaptureErrorHistory(currentMessage = "") {
      captureErrorsExpanded = true;
      captureStatusHistory.hidden = false;
      captureStatusHistory.innerHTML = '<p class="status-history-empty">Загружаем историю ошибок...</p>';

      try {
        const response = await fetch("/api/issues/snapshots/capture-errors");
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось загрузить историю ошибок.");
        }

        const errors = Array.isArray(payload.errors) ? payload.errors : [];
        if (!errors.length) {
          captureStatusHistory.innerHTML = '<p class="status-history-empty">Сохраненных ошибок пока нет.</p>';
          return;
        }

        const itemsHtml = errors.map((item) => {
          const createdAt = escapeHtml(formatDate(item.created_at));
          const projectPart = item.project_name
            ? ` • ${escapeHtml(item.project_name)}`
            : item.project_redmine_id
              ? ` • проект ${escapeHtml(item.project_redmine_id)}`
              : "";
          const modePart = item.mode ? ` • режим ${escapeHtml(item.mode)}` : "";
          const runnerPart = item.runner_kind ? ` • ${escapeHtml(item.runner_kind)}` : "";
          const datePart = item.captured_for_date ? ` • дата ${escapeHtml(item.captured_for_date)}` : "";
          return `<li><span class="mono">${createdAt}</span>${projectPart}${modePart}${runnerPart}${datePart}<br>${escapeHtml(item.message || "")}</li>`;
        }).join("");

        captureStatusHistory.innerHTML = `
          <p class="status-history-title">История ошибок загрузки срезов</p>
          <ol class="status-history-list">${itemsHtml}</ol>
        `;
        renderCaptureErrorStatus(currentMessage || errors[0]?.message || "Ошибка загрузки срезов.");
        const activeLink = document.getElementById("captureStatusHistoryLink");
        if (activeLink) {
          activeLink.textContent = "Скрыть ошибки";
        }
      } catch (error) {
        captureStatusHistory.innerHTML = `<p class="status-history-empty">${escapeHtml(error.message || "Не удалось загрузить историю ошибок.")}</p>`;
      }
    }

    function formatDate(value) {
      if (!value) {
        return "—";
      }

      const date = new Date(String(value));
      if (Number.isNaN(date.getTime())) {
        return String(value).replace("T", " ").replace("+00:00", " UTC");
      }
      return new Intl.DateTimeFormat("ru-RU", {
        year: "numeric",
        month: "2-digit",
        day: "2-digit",
        hour: "2-digit",
        minute: "2-digit",
        second: "2-digit",
      }).format(date);
    }

    function formatHours(value) {
      const number = Number(value ?? 0);
      if (!Number.isFinite(number)) {
        return "0,0";
      }

      return number.toFixed(1).replace(".", ",");
    }

    function getProjectsFactFilterValue() {
      const rawValue = String(projectsFactFilterInput.value || "").trim().replace(",", ".");
      const parsed = Number(rawValue);
      if (!rawValue || !Number.isFinite(parsed) || parsed < 0) {
        return 0;
      }

      return parsed;
    }

    function getProjectsNameFilterValue() {
      return String(projectsNameFilterInput.value || "").trim().toLocaleLowerCase("ru");
    }

    function getShowDisabledProjectsValue() {
      return Boolean(showDisabledProjectsCheckbox.checked);
    }

    function getSnapshotRunsPerProjectValue() {
      const rawValue = Number(snapshotRunsPerProjectInput?.value || 3);
      if (!Number.isFinite(rawValue)) {
        return 3;
      }
      return Math.min(50, Math.max(1, Math.floor(rawValue)));
    }

    function saveProjectsNameFilterValue() {
      window.localStorage.setItem(projectsNameFilterStorageKey, String(projectsNameFilterInput.value || ""));
    }

    function saveProjectsFactFilterValue() {
      window.localStorage.setItem(projectsFactFilterStorageKey, String(projectsFactFilterInput.value || ""));
    }

    function saveShowDisabledProjectsValue() {
      window.localStorage.setItem(showDisabledProjectsStorageKey, showDisabledProjectsCheckbox.checked ? "1" : "0");
    }

    function saveSnapshotRunsPerProjectValue() {
      window.localStorage.setItem(snapshotRunsPerProjectStorageKey, String(getSnapshotRunsPerProjectValue()));
    }

    function restoreProjectsFactFilterValue() {
      const savedValue = window.localStorage.getItem(projectsFactFilterStorageKey);
      if (savedValue !== null) {
        projectsFactFilterInput.value = savedValue;
      }
    }

    function restoreProjectsNameFilterValue() {
      const savedValue = window.localStorage.getItem(projectsNameFilterStorageKey);
      if (savedValue !== null) {
        projectsNameFilterInput.value = savedValue;
      }
    }

    function restoreShowDisabledProjectsValue() {
      const savedValue = window.localStorage.getItem(showDisabledProjectsStorageKey);
      if (savedValue !== null) {
        showDisabledProjectsCheckbox.checked = savedValue === "1";
      }
    }

    function restoreSnapshotRunsPerProjectValue() {
      const savedValue = window.localStorage.getItem(snapshotRunsPerProjectStorageKey);
      if (savedValue !== null && snapshotRunsPerProjectInput) {
        snapshotRunsPerProjectInput.value = savedValue;
      }
    }

    function localizeUi() {
      document.title = "Redmine: проекты и срезы";
      const texts = [
        [".brand-logo", "alt", "СМС-ИТ"],
        [".hero-nav", "aria-label", "Быстрый переход по разделам"],
        [".hero h1", "textContent", "Анализ проектов Redmine"],
        ["#project-actions h2", "textContent", "Управление проектами"],
        ["#project-actions p", "textContent", "Получает список проектов из Redmine, добавляет новые записи и обновляет измененные."],
        ["#refreshProjectsButton", "textContent", "Синхронизация с Redmine"],
        ["#projectsSummaryPageButton", "textContent", "Сводка по проектам"],
        ["#weeklyClosedFeaturesReportButton", "textContent", "Отчет за неделю"],
        ["#snapshot-actions h2", "textContent", "Получение срезов задач"],
        ["#snapshot-actions p", "textContent", "Запрашивает срезы только для тех проектов, по которым на сегодняшнюю дату еще нет записи в базе данных."],
        ["#captureSnapshotsButton", "textContent", "Получить срезы задач"],
        ["#recaptureSnapshotsButton", "textContent", "Обновить последние срезы"],
        ["#strangeIssuesPageButton", "textContent", "Вопросы по задачам"],
        ["#delete-snapshot h2", "textContent", "Удаление среза по дате"],
        ["#delete-snapshot p", "textContent", "Удаляет все срезы и все строки задач за выбранную календарную дату."],
        ["#deleteSnapshotsButton", "textContent", "Очистить срез на дату"],
        ["#pruneSnapshotsButton", "textContent", "Проредить срезы"],
        ["#projects-table h2", "textContent", "Проекты в базе данных"],
        ["label[for='projectsNameFilterInput']", "textContent", "Фильтр по названию"],
        ["#projectsNameFilterInput", "placeholder", "Введите часть названия"],
        ["label[for='projectsFactFilterInput']", "textContent", "Мин. сумма факта за год по разработке и багфиксу"],
        ["#showDisabledProjectsLabel span", "textContent", "Показывать выключенные"],
        ["#applyProjectsSettingsButton", "textContent", "Применить настройки сохранения"],
        ["#snapshot-runs-table h2", "textContent", "Последние срезы задач"],
        ["label[for='snapshotRunsProjectFilterInput']", "textContent", "Фильтр по проекту"],
        ["#snapshotRunsProjectFilterInput", "placeholder", "Введите часть названия проекта"],
        ["label[for='snapshotRunsPerProjectInput']", "textContent", "Срезов на проект"],
        ["#projectsCount", "textContent", "Загрузка списка проектов..."],
        ["#snapshotRunsCount", "textContent", "Загрузка списка срезов..."],
      ];

      for (const [selector, mode, value] of texts) {
        const element = document.querySelector(selector);
        if (!element) continue;
        if (mode === "textContent") {
          element.textContent = value;
        } else {
          element.setAttribute(mode, value);
        }
      }

      const projectsSectionHeading = document.querySelector("#projects-table h2");
      if (projectsSectionHeading) {
        projectsSectionHeading.textContent = "Проекты Redmine";
      }

      const projectsHeaders = [
        "Вкл.",
        "Част.",
        "ID",
        "Название",
        "Идентификатор",
        "Базовая оценка, ч",
        "Разработка: оценка, ч",
        "Разработка: факт за год, ч",
        "Процессы разработки: план, ч",
        "Процессы разработки: факт за год, ч",
        "Ошибка: оценка, ч",
        "Ошибка: факт за год, ч",
        "Статус проекта",
        "Дата последнего среза",
        "Обновлен в Redmine",
        "Синхронизирован",
      ];
      document.querySelectorAll("#projects-table thead th").forEach((element, index) => {
        if (index === 0) {
          const label = element.querySelector("label");
          if (label) label.lastChild.textContent = " Вкл.";
          return;
        }
        if (projectsHeaders[index]) {
          element.textContent = projectsHeaders[index];
        }
      });

      const snapshotHeaders = [
        "ID",
        "Дата среза",
        "Проект",
        "Идентификатор",
        "Задач",
        "Базовая оценка, ч",
        "План, ч",
        "Факт всего, ч",
        "Факт за год, ч",
        "Записан",
      ];
      document.querySelectorAll("#snapshot-runs-table thead th").forEach((element, index) => {
        if (snapshotHeaders[index]) {
          element.textContent = snapshotHeaders[index];
        }
      });
    }

    function buildProjectHierarchy(projects) {
      const byParent = new Map();
      const visited = new Set();

      for (const project of projects) {
        const parentId = project.parent_redmine_id ?? null;
        if (!byParent.has(parentId)) {
          byParent.set(parentId, []);
        }
        byParent.get(parentId).push(project);
      }

      for (const children of byParent.values()) {
        children.sort((left, right) => String(left.name || "").localeCompare(String(right.name || ""), "ru"));
      }

      const ordered = [];

      function visit(parentId, level) {
        const children = byParent.get(parentId) || [];
        for (const child of children) {
          if (visited.has(child.redmine_id)) {
            continue;
          }
          visited.add(child.redmine_id);
          ordered.push({ ...child, hierarchy_level: level });
          visit(child.redmine_id, level + 1);
        }
      }

      visit(null, 0);

      for (const project of projects) {
        if (visited.has(project.redmine_id)) {
          continue;
        }
        ordered.push({ ...project, hierarchy_level: 0 });
        visit(project.redmine_id, 1);
      }

      return ordered;
    }

    function getDirectlyMatchedProjects(projects) {
      const minFactSum = getProjectsFactFilterValue();
      const nameFilter = getProjectsNameFilterValue();
      const showDisabledProjects = getShowDisabledProjectsValue();
      const matchedProjects = [];

      for (const project of projects) {
        if (!showDisabledProjects && !project.is_enabled) {
          continue;
        }

        const developmentFact = Number(project.development_spent_hours_year ?? 0);
        const bugFact = Number(project.bug_spent_hours_year ?? 0);
        if (developmentFact + bugFact < minFactSum) {
          continue;
        }

        const projectName = String(project.name || "").toLocaleLowerCase("ru");
        const identifier = String(project.identifier || "").toLocaleLowerCase("ru");
        if (nameFilter && !projectName.includes(nameFilter) && !identifier.includes(nameFilter)) {
          continue;
        }

        matchedProjects.push(project);
      }

      return matchedProjects;
    }

    function applyProjectsFilter(projects) {
      const directlyMatchedProjects = getDirectlyMatchedProjects(projects);
      const directlyMatchedIds = new Set(directlyMatchedProjects.map((project) => project.redmine_id));
      const byId = new Map(projects.map((project) => [project.redmine_id, project]));
      const includedIds = new Set();

      for (const project of directlyMatchedProjects) {
        let currentProject = project;
        while (currentProject) {
          includedIds.add(currentProject.redmine_id);
          const parentId = currentProject.parent_redmine_id;
          currentProject = parentId ? byId.get(parentId) || null : null;
        }
      }

      return projects
        .filter((project) => includedIds.has(project.redmine_id))
        .map((project) => ({
          ...project,
          _shown_as_ancestor_only: !directlyMatchedIds.has(project.redmine_id),
        }));
    }

    function rerenderProjects() {
      renderProjects(allProjects);
    }

    function getSnapshotRunsProjectFilterValue() {
      return String(snapshotRunsProjectFilterInput.value || "").trim().toLocaleLowerCase("ru");
    }

    function rerenderSnapshotRuns() {
      renderSnapshotRuns(allSnapshotRuns);
    }

    function updateEnableVisibleProjectsCheckbox() {
      if (!enableVisibleProjectsCheckbox) {
        return;
      }

      const directlyMatchedProjects = getDirectlyMatchedProjects(buildProjectHierarchy(allProjects));

      if (!directlyMatchedProjects.length) {
        enableVisibleProjectsCheckbox.checked = false;
        enableVisibleProjectsCheckbox.indeterminate = false;
        enableVisibleProjectsCheckbox.disabled = true;
        return;
      }

      const enabledCount = directlyMatchedProjects.filter((project) => Boolean(project.is_enabled)).length;
      enableVisibleProjectsCheckbox.disabled = false;
      enableVisibleProjectsCheckbox.checked = enabledCount === directlyMatchedProjects.length;
      enableVisibleProjectsCheckbox.indeterminate = enabledCount > 0 && enabledCount < directlyMatchedProjects.length;
    }

    async function loadCaptureProgress() {
      try {
        const response = await fetch("/api/issues/snapshots/capture-status");
        const payload = await response.json();

        if (!payload.is_running) {
          stopCaptureProgressPolling();
          await loadProjects();
          await loadSnapshotRuns();

          if (payload.error_message) {
            renderCaptureErrorStatus(payload.error_message);
            captureSnapshotsButton.disabled = false;
            recaptureSnapshotsButton.disabled = false;
            return;
          }

          if (payload.created_runs || payload.captured_issues || payload.already_captured_projects) {
            clearCaptureErrorHistory();
            setStatus(
              captureStatus,
              `\u0413\u043e\u0442\u043e\u0432\u043e: \u0441\u043e\u0437\u0434\u0430\u043d\u043e \u0441\u0440\u0435\u0437\u043e\u0432 ${payload.created_runs ?? 0}, \u0437\u0430\u0434\u0430\u0447 ${payload.captured_issues ?? 0}, \u0443\u0436\u0435 \u0431\u044b\u043b\u043e \u0441\u0440\u0435\u0437\u043e\u0432 \u043d\u0430 \u0441\u0435\u0433\u043e\u0434\u043d\u044f ${payload.already_captured_projects ?? 0}.`,
              "success"
            );
          }

          captureSnapshotsButton.disabled = false;
          recaptureSnapshotsButton.disabled = false;
          return;
        }

        const projectName = payload.current_project_name || payload.last_completed_project_name || "\u0431\u0435\u0437 \u043d\u0430\u0437\u0432\u0430\u043d\u0438\u044f";
        const processedProjects = Number(payload.processed_projects ?? 0);
        const totalProjects = Number(payload.total_projects ?? 0);
        const issuesPagesLoaded = Number(payload.current_project_issues_pages_loaded ?? 0);
        const issuesPagesTotal = Number(payload.current_project_issues_pages_total ?? 0);
        const timePagesLoaded = Number(payload.current_project_time_pages_loaded ?? 0);
        const timePagesTotal = Number(payload.current_project_time_pages_total ?? 0);
        const pagesParts = [];

        if (issuesPagesTotal > 0) {
          pagesParts.push(`\u0437\u0430\u0434\u0430\u0447\u0438 ${issuesPagesLoaded}/${issuesPagesTotal} \u0441\u0442\u0440.`);
        }

        if (timePagesTotal > 0) {
          pagesParts.push(`\u0442\u0440\u0443\u0434\u043e\u0437\u0430\u0442\u0440\u0430\u0442\u044b ${timePagesLoaded}/${timePagesTotal} \u0441\u0442\u0440.`);
        }

        const pagesSuffix = pagesParts.length ? ` (${pagesParts.join(", ")})` : "";
        clearCaptureErrorHistory();
        setStatus(
          captureStatus,
          `\u041f\u043e\u043b\u0443\u0447\u0430\u0435\u043c \u0441\u0440\u0435\u0437\u044b \u0437\u0430\u0434\u0430\u0447 \u043f\u043e \u043f\u0440\u043e\u0435\u043a\u0442\u0443 ${projectName}... ${processedProjects}/${totalProjects}${pagesSuffix}`
        );
      } catch (error) {
        // Keep the last visible status if polling temporarily fails.
      }
    }

    function startCaptureProgressPolling() {
      stopCaptureProgressPolling();
      loadCaptureProgress();
      captureStatusPollTimer = window.setInterval(loadCaptureProgress, 1500);
    }

    function stopCaptureProgressPolling() {
      if (captureStatusPollTimer !== null) {
        window.clearInterval(captureStatusPollTimer);
        captureStatusPollTimer = null;
      }
    }

    function renderProjects(projects) {
      allProjects = Array.isArray(projects) ? [...projects] : [];
      const orderedProjects = buildProjectHierarchy(allProjects);
      const filteredProjects = applyProjectsFilter(orderedProjects);
      let renderedCount = 0;
      projectsTableBody.innerHTML = "";
      updateEnableVisibleProjectsCheckbox();
      projectsCount.textContent = `Проектов в базе: ${allProjects.length}. После фильтра: ${filteredProjects.length}`;

      if (!filteredProjects.length) {
        projectsTableBody.innerHTML = '<tr><td colspan="16">Проектов пока нет.</td></tr>';
        return;
      }

      for (const project of filteredProjects) {
        try {
          const redmineId = Number(project?.redmine_id ?? 0) || project?.redmine_id || "—";
          const identifier = String(project?.identifier ?? "");
          const projectIssuesUrl = identifier
            ? `https://redmine.sms-it.ru/projects/${encodeURIComponent(identifier)}/issues?utf8=%E2%9C%93&set_filter=1&type=IssueQuery&f%5B%5D=status_id&op%5Bstatus_id%5D=*&query%5Bsort_criteria%5D%5B0%5D%5B%5D=id&query%5Bsort_criteria%5D%5B0%5D%5B%5D=desc&t%5B%5D=cf_27&t%5B%5D=spent_hours&t%5B%5D=estimated_hours&c%5B%5D=tracker&c%5B%5D=parent&c%5B%5D=status&c%5B%5D=priority&c%5B%5D=subject&c%5B%5D=assigned_to&c%5B%5D=estimated_hours&saved_query_id=0&current_project_id=${encodeURIComponent(identifier)}`
            : "";
          const identifierHtml = identifier
            ? `<a class="project-link mono" href="${projectIssuesUrl}" target="_blank" rel="noreferrer">${identifier}</a>`
            : "—";
          const planningProjectUrl = `/planning-projects?redmine_identifier=${encodeURIComponent(identifier)}&project_name=${encodeURIComponent(project?.name ?? "")}&open_mode=auto`;
          const normalizedIdentifier = identifier.trim().toLocaleLowerCase("ru");
          const hasPlanningProject = Boolean(normalizedIdentifier) && planningProjectIdentifiers.has(normalizedIdentifier);
          const planningButtonClass = hasPlanningProject
            ? "project-planning-button has-planning"
            : "project-planning-button";
          const level = Math.max(Number(project?.hierarchy_level ?? 0) || 0, 0);
          const projectTreeClass = level > 0 ? "project-tree has-parent" : "project-tree";
          const row = document.createElement("tr");
          const rowClasses = [];
          if (!project?.is_enabled) {
            rowClasses.push("project-row-disabled");
          }
          if (project?._shown_as_ancestor_only) {
            rowClasses.push("project-row-context-only");
          }
          row.className = rowClasses.join(" ");
          row.innerHTML = `
            <td class="checkbox-cell project-enabled-col project-sticky-1"><input class="project-enabled-checkbox" type="checkbox" data-project-id="${redmineId}" ${project?.is_enabled ? "checked" : ""}></td>
            <td class="checkbox-cell"><input class="project-partial-checkbox" type="checkbox" data-project-id="${redmineId}" ${project?.partial_load ? "checked" : ""} ${project?.is_enabled ? "" : "disabled"}></td>
            <td class="mono project-sticky-2">
              <span class="project-id-actions">
                <a class="project-id-button mono" href="/projects/${encodeURIComponent(redmineId)}/latest-snapshot-issues" target="_blank" rel="noreferrer">${redmineId}</a>
                <button class="project-capture-button" type="button" data-project-id="${redmineId}" title="Получить срез по проекту" ${project?.is_enabled ? "" : "disabled"}>↓</button>
              </span>
            </td>
            <td class="project-name-cell project-name-col project-sticky-3"><span class="${projectTreeClass}" style="--tree-level:${level};"><span class="project-name-wrap"><a class="project-link" href="/projects/${encodeURIComponent(redmineId)}/burndown" target="_blank" rel="noreferrer">${project?.name ?? "\u2014"}</a><a class="project-planning-button" href="${planningProjectUrl}" target="_blank" rel="noreferrer" title="Открыть планирование проекта" aria-label="Открыть планирование проекта">i</a></span></span></td>
            <td>${identifierHtml}</td>
            <td>${formatHours(project?.baseline_estimate_hours)}</td>
            <td>${formatHours(project?.development_estimate_hours)}</td>
            <td>${formatHours(project?.development_spent_hours_year)}</td>
            <td>${formatHours(project?.development_process_estimate_hours)}</td>
            <td>${formatHours(project?.development_process_spent_hours_year)}</td>
            <td>${formatHours(project?.bug_estimate_hours)}</td>
            <td>${formatHours(project?.bug_spent_hours_year)}</td>
            <td>${project?.status ?? "—"}</td>
            <td class="mono">${project?.latest_snapshot_date ?? "—"}</td>
            <td class="projects-datetime-col">${formatDate(project?.updated_on)}</td>
            <td class="projects-datetime-col">${formatDate(project?.synced_at)}</td>
          `;
          row.innerHTML = row.innerHTML.replace('class="project-planning-button"', `class="${planningButtonClass}"`);
          projectsTableBody.appendChild(row);
          renderedCount += 1;
        } catch (error) {
          console.error("Не удалось отрисовать проект", project, error);
        }
      }

      if (!renderedCount) {
        projectsTableBody.innerHTML = '<tr><td colspan="16">Не удалось отрисовать проекты.</td></tr>';
        throw new Error("Не удалось отрисовать проекты.");
      }
    }

    function renderSnapshotRuns(snapshotRuns, totalCount = snapshotRuns.length) {
      allSnapshotRuns = Array.isArray(snapshotRuns) ? [...snapshotRuns] : [];
      const filterValue = getSnapshotRunsProjectFilterValue();
      const perProjectLimit = getSnapshotRunsPerProjectValue();
      if (snapshotRunsPerProjectInput) {
        snapshotRunsPerProjectInput.value = String(perProjectLimit);
      }
      const groupedRuns = new Map();
      for (const run of allSnapshotRuns) {
        const projectId = Number(run.project_redmine_id ?? 0);
        if (!groupedRuns.has(projectId)) {
          groupedRuns.set(projectId, []);
        }
        groupedRuns.get(projectId).push(run);
      }

      const visibleRuns = [];
      for (const runs of groupedRuns.values()) {
        runs.sort((left, right) => {
          const dateCompare = String(right.captured_for_date ?? "").localeCompare(String(left.captured_for_date ?? ""));
          if (dateCompare !== 0) {
            return dateCompare;
          }
          const capturedCompare = String(right.captured_at ?? "").localeCompare(String(left.captured_at ?? ""));
          if (capturedCompare !== 0) {
            return capturedCompare;
          }
          return Number(right.id ?? 0) - Number(left.id ?? 0);
        });
        visibleRuns.push(...runs.slice(0, perProjectLimit));
      }

      visibleRuns.sort((left, right) => {
        const projectCompare = String(left.project_name || "").localeCompare(String(right.project_name || ""), "ru");
        if (projectCompare !== 0) {
          return projectCompare;
        }
        const dateCompare = String(right.captured_for_date ?? "").localeCompare(String(left.captured_for_date ?? ""));
        if (dateCompare !== 0) {
          return dateCompare;
        }
        return Number(right.id ?? 0) - Number(left.id ?? 0);
      });

      const filteredRuns = visibleRuns.filter((run) => {
        if (!filterValue) {
          return true;
        }
        const projectName = String(run.project_name || "").toLocaleLowerCase("ru");
        const projectIdentifier = String(run.project_identifier || "").toLocaleLowerCase("ru");
        return projectName.includes(filterValue) || projectIdentifier.includes(filterValue);
      });

      snapshotRunsTableBody.innerHTML = "";
      snapshotRunsCount.textContent = `Всего срезов в базе: ${totalCount}. Показано: ${filteredRuns.length}`;

      if (!filteredRuns.length) {
        snapshotRunsTableBody.innerHTML = '<tr><td colspan="11">Срезов пока нет.</td></tr>';
        return;
      }

      for (const run of filteredRuns) {
        const row = document.createElement("tr");
        const projectRuns = groupedRuns.get(Number(run.project_redmine_id ?? 0)) || [];
        const latestRunForProject = projectRuns[0] || run;
        const compareUrl = `/projects/${encodeURIComponent(run.project_redmine_id ?? "")}/compare-snapshots?left_date=${encodeURIComponent(run.captured_for_date ?? "")}&right_date=${encodeURIComponent(latestRunForProject.captured_for_date ?? run.captured_for_date ?? "")}`;
        const identifierValue = run.project_identifier ?? "—";
        const identifierHtml = run.project_identifier
          ? `<a class="project-link mono" href="${compareUrl}" target="_blank" rel="noreferrer">${identifierValue}</a>`
          : `<span class="mono">${identifierValue}</span>`;
        row.innerHTML = `
          <td class="mono">${run.id ?? "—"}</td>
          <td class="mono">${run.captured_for_date ?? "—"}</td>
          <td class="checkbox-cell">${run.partial_load === null || run.partial_load === undefined ? "—" : `<input type="checkbox" disabled ${run.partial_load ? "checked" : ""}>`}</td>
          <td>${run.project_name ?? "—"}</td>
          <td>${identifierHtml}</td>
          <td>${run.total_issues ?? 0}</td>
          <td>${formatHours(run.total_baseline_estimate_hours)}</td>
          <td>${formatHours(run.total_estimated_hours)}</td>
          <td>${formatHours(run.total_spent_hours)}</td>
          <td>${formatHours(run.total_spent_hours_year)}</td>
          <td>${formatDate(run.captured_at)}</td>
        `;
        snapshotRunsTableBody.appendChild(row);
      }
    }

    async function captureSnapshotForProject(projectId) {
      captureSnapshotsButton.disabled = true;
      clearCaptureErrorHistory();
      setStatus(captureStatus, `Запускаем получение среза по проекту ${projectId}...`);

      try {
        const response = await fetch(`/api/issues/snapshots/capture-project/${encodeURIComponent(projectId)}`, { method: "POST" });
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка получения среза по проекту.");
        }

        if (payload.captured_for_date) {
          snapshotDateInput.value = payload.captured_for_date;
        }

        setStatus(captureStatus, payload.detail || "Фоновая загрузка среза по проекту запущена...");
        startCaptureProgressPolling();
      } catch (error) {
        stopCaptureProgressPolling();
        clearCaptureErrorHistory();
        setStatus(captureStatus, error.message, "error");
        captureSnapshotsButton.disabled = false;
      }
    }

    async function loadProjects() {
      try {
        const response = await fetch("/api/projects");
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось загрузить проекты из базы.");
        }

        planningProjectIdentifiers = new Set(
          Array.isArray(payload.planning_project_identifiers)
            ? payload.planning_project_identifiers
                .map((value) => String(value ?? "").trim().toLocaleLowerCase("ru"))
                .filter(Boolean)
            : []
        );
        renderProjects(payload.projects ?? []);
        setStatus(projectsStatus, "");
      } catch (error) {
        console.error("Ошибка загрузки проектов", error);
        try {
          renderProjects([]);
        } catch (renderError) {
          console.error("Ошибка очистки таблицы проектов", renderError);
        }
        setStatus(projectsStatus, error?.message || "Не удалось загрузить проекты из базы.", "error");
      }
    }

    async function loadSnapshotRuns() {
      try {
        const response = await fetch("/api/issues/snapshots/runs");
        const payload = await response.json();
        renderSnapshotRuns(payload.snapshot_runs ?? [], payload.total_count ?? 0);
      } catch (error) {
        renderSnapshotRuns([], 0);
        setStatus(captureStatus, "Не удалось загрузить список срезов.", "error");
      }
    }

    async function applyProjectsSettings() {
      applyProjectsSettingsButton.disabled = true;
      setStatus(projectsStatus, "Сохраняем настройки проектов...");

      try {
        const enabledProjectIds = allProjects
          .filter((project) => project.is_enabled)
          .map((project) => Number(project.redmine_id));
        const partialProjectIds = allProjects
          .filter((project) => project.is_enabled && project.partial_load)
          .map((project) => Number(project.redmine_id));

        const response = await fetch("/api/projects/settings", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            enabled_project_ids: enabledProjectIds,
            partial_project_ids: partialProjectIds,
          }),
        });
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка сохранения настроек проектов.");
        }

        renderProjects(payload.projects ?? []);
        setStatus(
          projectsStatus,
          `Готово: включено проектов ${payload.enabled_count ?? 0}, частичная загрузка у ${payload.partial_count ?? 0}.`,
          "success"
        );
      } catch (error) {
        setStatus(projectsStatus, error.message, "error");
      } finally {
        applyProjectsSettingsButton.disabled = false;
      }
    }

    async function refreshProjects() {
      refreshProjectsButton.disabled = true;
      setStatus(projectsStatus, "Обновляем список проектов...");

      try {
        const response = await fetch("/api/projects/refresh", { method: "POST" });
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка обновления проектов.");
        }

        renderProjects(payload.projects ?? []);
        setStatus(
          projectsStatus,
          `Готово: добавлено новых проектов ${payload.added_count ?? 0}, обновлено ${payload.updated_count ?? 0}.`,
          "success"
        );
      } catch (error) {
        setStatus(projectsStatus, error.message, "error");
      } finally {
        refreshProjectsButton.disabled = false;
      }
    }

    async function captureSnapshots() {
      captureSnapshotsButton.disabled = true;
      recaptureSnapshotsButton.disabled = true;
      clearCaptureErrorHistory();
      setStatus(captureStatus, "Запускаем получение срезов...");

      try {
        const response = await fetch("/api/issues/snapshots/capture", { method: "POST" });
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка получения срезов.");
        }

        if (payload.captured_for_date) {
          snapshotDateInput.value = payload.captured_for_date;
        }

        setStatus(captureStatus, payload.detail || "Фоновая загрузка срезов запущена...");
        startCaptureProgressPolling();
      } catch (error) {
        stopCaptureProgressPolling();
        clearCaptureErrorHistory();
        setStatus(captureStatus, error.message, "error");
        captureSnapshotsButton.disabled = false;
        recaptureSnapshotsButton.disabled = false;
      }
    }

    async function recaptureSnapshots() {
      captureSnapshotsButton.disabled = true;
      recaptureSnapshotsButton.disabled = true;
      clearCaptureErrorHistory();
      setStatus(captureStatus, "Запускаем обновление последних срезов...");

      try {
        const response = await fetch("/api/issues/snapshots/recapture", { method: "POST" });
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка обновления последних срезов.");
        }

        if (payload.captured_for_date) {
          snapshotDateInput.value = payload.captured_for_date;
        }

        setStatus(captureStatus, payload.detail || "Фоновое обновление последних срезов запущено...");
        startCaptureProgressPolling();
      } catch (error) {
        stopCaptureProgressPolling();
        clearCaptureErrorHistory();
        setStatus(captureStatus, error.message, "error");
        captureSnapshotsButton.disabled = false;
        recaptureSnapshotsButton.disabled = false;
      }
    }

    async function deleteSnapshotsForDate() {
      const capturedForDate = snapshotDateInput.value;
      if (!capturedForDate) {
        setStatus(deleteStatus, "Сначала выберите дату в календаре.", "error");
        return;
      }

      deleteSnapshotsButton.disabled = true;
      setStatus(deleteStatus, `Удаляем срезы за ${capturedForDate}...`);

      try {
        const response = await fetch(
          `/api/issues/snapshots/by-date?captured_for_date=${encodeURIComponent(capturedForDate)}`,
          { method: "DELETE" }
        );
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка удаления срезов.");
        }

        renderSnapshotRuns(payload.snapshot_runs ?? [], payload.total_count ?? 0);
        setStatus(
          deleteStatus,
          `Удалено срезов: ${payload.deleted_runs ?? 0}, строк задач: ${payload.deleted_items ?? 0}.`,
          "success"
        );
      } catch (error) {
        setStatus(deleteStatus, error.message, "error");
      } finally {
        deleteSnapshotsButton.disabled = false;
      }
    }

    async function pruneSnapshots() {
      pruneSnapshotsButton.disabled = true;
      setStatus(deleteStatus, "Прореживаем неизменные срезы...");

      try {
        const response = await fetch("/api/issues/snapshots/prune", { method: "POST" });
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Ошибка прореживания срезов.");
        }

        renderSnapshotRuns(payload.snapshot_runs ?? [], payload.total_count ?? 0);
        setStatus(
          deleteStatus,
          `Прореживание завершено: удалено срезов ${payload.deleted_runs ?? 0}, строк задач ${payload.deleted_items ?? 0}.`,
          "success"
        );
      } catch (error) {
        setStatus(deleteStatus, error.message, "error");
      } finally {
        pruneSnapshotsButton.disabled = false;
      }
    }

    refreshProjectsButton.addEventListener("click", refreshProjects);
    projectsSummaryPageButton.addEventListener("click", () => {
      window.location.href = "/projects-summary";
    });
    weeklyClosedFeaturesReportButton.addEventListener("click", () => {
      window.location.href = "/weekly-report";
    });
    planningProjectsPageButton.addEventListener("click", () => {
      window.location.href = "/planning-projects";
    });
    strangeIssuesPageButton.addEventListener("click", () => {
      window.location.href = "/strange-snapshot-issues";
    });
    applyProjectsSettingsButton.addEventListener("click", applyProjectsSettings);
    captureSnapshotsButton.addEventListener("click", captureSnapshots);
    recaptureSnapshotsButton.addEventListener("click", recaptureSnapshots);
    deleteSnapshotsButton.addEventListener("click", deleteSnapshotsForDate);
    pruneSnapshotsButton.addEventListener("click", pruneSnapshots);
    projectsNameFilterInput.addEventListener("input", () => {
      saveProjectsNameFilterValue();
      rerenderProjects();
    });
    projectsFactFilterInput.addEventListener("input", () => {
      saveProjectsFactFilterValue();
      rerenderProjects();
    });
    snapshotRunsProjectFilterInput.addEventListener("input", rerenderSnapshotRuns);
    snapshotRunsPerProjectInput.addEventListener("input", () => {
      saveSnapshotRunsPerProjectValue();
      rerenderSnapshotRuns();
    });
    snapshotRunsPerProjectInput.addEventListener("change", () => {
      saveSnapshotRunsPerProjectValue();
      rerenderSnapshotRuns();
    });
    showDisabledProjectsCheckbox.addEventListener("change", () => {
      saveShowDisabledProjectsValue();
      rerenderProjects();
    });
    projectsTableBody.addEventListener("click", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLElement) || !target.classList.contains("project-capture-button")) {
        return;
      }

      const projectId = Number(target.dataset.projectId || 0);
      if (!projectId) {
        return;
      }

      captureSnapshotForProject(projectId);
    });
    projectsTableBody.addEventListener("change", (event) => {
      const target = event.target;
      if (!(target instanceof HTMLInputElement)) {
        return;
      }

      if (target.classList.contains("project-enabled-checkbox")) {
        const projectId = Number(target.dataset.projectId || 0);
        const project = allProjects.find((item) => Number(item.redmine_id) === projectId);
        if (!project) {
          return;
        }

        project.is_enabled = target.checked;
        if (!project.is_enabled) {
          project.partial_load = false;
        }
        rerenderProjects();
        return;
      }

      if (target.classList.contains("project-partial-checkbox")) {
        const projectId = Number(target.dataset.projectId || 0);
        const project = allProjects.find((item) => Number(item.redmine_id) === projectId);
        if (!project) {
          return;
        }

        if (!project.is_enabled) {
          project.partial_load = false;
          rerenderProjects();
          return;
        }

        project.partial_load = target.checked;
        rerenderProjects();
      }
    });
    enableVisibleProjectsCheckbox.addEventListener("change", () => {
      const shouldEnable = enableVisibleProjectsCheckbox.checked;
      const filteredProjectIds = new Set(
        getDirectlyMatchedProjects(buildProjectHierarchy(allProjects)).map((project) => Number(project.redmine_id))
      );

      allProjects.forEach((project) => {
        if (filteredProjectIds.has(Number(project.redmine_id))) {
          project.is_enabled = shouldEnable;
          if (!shouldEnable) {
            project.partial_load = false;
          }
        }
      });

      rerenderProjects();
    });

    restoreProjectsNameFilterValue();
    restoreProjectsFactFilterValue();
    restoreShowDisabledProjectsValue();
    restoreSnapshotRunsPerProjectValue();
    loadProjects();
    loadSnapshotRuns();
  </script>
</body>
</html>
"""


def requireProjectSyncConfig() -> None:
    if not config.redmineUrl:
        raise HTTPException(status_code=400, detail="REDMINE_URL is not set")
    if not config.apiKey:
        raise HTTPException(status_code=400, detail="REDMINE_API_KEY is not set")


def requireBitrixConfig() -> None:
    if not config.bitrixPortalUrl:
        raise HTTPException(status_code=400, detail="BITRIX_PORTAL_URL is not set")
    credentialNormalized = str(config.bitrixCredential or "").strip()
    if credentialNormalized in {
        "",
        "replace_me",
        "put_incoming_webhook_or_oauth_token_here",
        "set_me_in_render_dashboard",
    }:
        raise HTTPException(
            status_code=400,
            detail=(
                "Btrx is not set. Put an incoming webhook or OAuth token into the Render variable Btrx. "
                "Bitrix24 application passwords do not work for REST deals."
            ),
        )


def buildBitrixCredentialDebugHtml() -> str:
    credential = str(config.bitrixCredential or "").strip()
    if not credential:
        return "Btrx: не задана"

    if credential in {
        "replace_me",
        "put_incoming_webhook_or_oauth_token_here",
        "set_me_in_render_dashboard",
    }:
        return f"Btrx: placeholder ({escape(credential)})"

    if credential.startswith("http://") or credential.startswith("https://"):
        authMode = "полный webhook URL"
    elif "/" in credential and " " not in credential:
        authMode = "id/webhook"
    else:
        authMode = "OAuth token или одиночное значение"

    if len(credential) <= 8:
        masked = "*" * len(credential)
    else:
        masked = f"{credential[:2]}{'*' * max(4, len(credential) - 6)}{credential[-4:]}"

    return (
        f"Btrx: {escape(masked)} "
        f"(формат: {escape(authMode)}, длина: {len(credential)})"
    )


def formatPageHours(value: object) -> str:
    try:
        return f"{float(value or 0):.1f}".replace(".", ",")
    except (TypeError, ValueError):
        return "0,0"


def formatPageDateTime(value: object) -> str:
    if not value:
        return "—"
    return str(value).replace("T", " ").replace("+00:00", " UTC")


def formatSnapshotPageDateTime(value: object) -> str:
    if not value:
        return "—"
    return str(value).replace("T", " ").replace("+00:00", " UTC")


SNAPSHOT_DEVELOPMENT_TIME_ENTRY_TRACKERS = (
    "Ошибка",
    "Процессы разработки",
    "Разработка",
)
SNAPSHOT_DEVELOPMENT_TIME_ENTRY_TRACKER_KEYS = {
    str(trackerName).strip().lower()
    for trackerName in SNAPSHOT_DEVELOPMENT_TIME_ENTRY_TRACKERS
}


def _isSnapshotDevelopmentTimeEntry(entry: dict[str, object]) -> bool:
    trackerName = str(entry.get("issue_tracker_name") or "").strip().lower()
    return trackerName in SNAPSHOT_DEVELOPMENT_TIME_ENTRY_TRACKER_KEYS


def buildSnapshotWeeklyDeveloperLoad(
    projectRedmineId: int,
    capturedForDate: str | None,
    weeks: int = 5,
) -> list[dict[str, object]]:
    normalizedDate = str(capturedForDate or "").strip()
    if not normalizedDate:
        return []

    try:
        snapshotDate = date.fromisoformat(normalizedDate)
    except ValueError:
        return []

    safeWeeks = max(1, int(weeks or 1))
    currentWeekStart = snapshotDate - timedelta(days=snapshotDate.weekday())
    weekStarts = [
        currentWeekStart - timedelta(days=7 * offset)
        for offset in range(safeWeeks - 1, -1, -1)
    ]
    hoursByWeekStart = {weekStart.isoformat(): 0.0 for weekStart in weekStarts}

    try:
        timeEntryPayload = getSnapshotTimeEntriesForProjectByDateRange(
            projectRedmineId,
            normalizedDate,
            weekStarts[0].isoformat(),
            snapshotDate.isoformat(),
        )
    except Exception:
        timeEntryPayload = {"time_entries": []}

    for entry in timeEntryPayload.get("time_entries") or []:
        try:
            spentOn = date.fromisoformat(str(entry.get("spent_on") or ""))
        except ValueError:
            continue
        weekStart = spentOn - timedelta(days=spentOn.weekday())
        weekKey = weekStart.isoformat()
        if weekKey not in hoursByWeekStart:
            continue
        if not _isSnapshotDevelopmentTimeEntry(entry):
            continue
        try:
            hoursByWeekStart[weekKey] += float(entry.get("hours") or 0)
        except (TypeError, ValueError):
            continue

    rows: list[dict[str, object]] = []
    for weekStart in weekStarts:
        weekEnd = min(weekStart + timedelta(days=6), snapshotDate)
        hours = hoursByWeekStart.get(weekStart.isoformat(), 0.0)
        rows.append(
            {
                "week_start": weekStart.isoformat(),
                "week_end": weekEnd.isoformat(),
                "label": f"{weekStart.strftime('%d.%m')}–{weekEnd.strftime('%d.%m')}",
                "hours": hours,
                "developers": hours / 40.0,
            }
        )
    return rows


def buildDashboardWeeklyDeveloperLoad(
    projectRedmineIds: list[int],
    capturedForDate: str | None,
    weeks: int = 5,
) -> list[dict[str, object]]:
    normalizedDate = str(capturedForDate or "").strip()
    if not normalizedDate:
        return []

    try:
        snapshotDate = date.fromisoformat(normalizedDate)
    except ValueError:
        return []

    safeWeeks = max(1, int(weeks or 1))
    currentWeekStart = snapshotDate - timedelta(days=snapshotDate.weekday())
    weekStarts = [
        currentWeekStart - timedelta(days=7 * offset)
        for offset in range(safeWeeks - 1, -1, -1)
    ]
    hoursByWeekStart = {weekStart.isoformat(): 0.0 for weekStart in weekStarts}
    projectIds = sorted({int(projectId) for projectId in projectRedmineIds if int(projectId or 0) > 0})

    for projectId in projectIds:
        try:
            timeEntryPayload = getSnapshotTimeEntriesForProjectByDateRange(
                projectId,
                normalizedDate,
                weekStarts[0].isoformat(),
                snapshotDate.isoformat(),
            )
        except Exception:
            timeEntryPayload = {"time_entries": []}

        for entry in timeEntryPayload.get("time_entries") or []:
            try:
                spentOn = date.fromisoformat(str(entry.get("spent_on") or ""))
            except ValueError:
                continue
            weekStart = spentOn - timedelta(days=spentOn.weekday())
            weekKey = weekStart.isoformat()
            if weekKey not in hoursByWeekStart:
                continue
            if not _isSnapshotDevelopmentTimeEntry(entry):
                continue
            try:
                hoursByWeekStart[weekKey] += float(entry.get("hours") or 0)
            except (TypeError, ValueError):
                continue

    rows: list[dict[str, object]] = []
    for weekStart in weekStarts:
        weekEnd = min(weekStart + timedelta(days=6), snapshotDate)
        hours = hoursByWeekStart.get(weekStart.isoformat(), 0.0)
        rows.append(
            {
                "week_start": weekStart.isoformat(),
                "week_end": weekEnd.isoformat(),
                "label": f"{weekStart.strftime('%d.%m')}-{weekEnd.strftime('%d.%m')}",
                "hours": hours,
                "developers": hours / 40.0,
                "captured_for_date": normalizedDate,
                "project_redmine_ids": projectIds,
            }
        )
    return rows


def normalizePlanningPercentValue(value: object, defaultPercent: float = 150.0) -> float:
    if value in (None, ""):
        return defaultPercent
    try:
        numericValue = float(value)
    except (TypeError, ValueError):
        return defaultPercent
    return numericValue * 100 if abs(numericValue) <= 10 else numericValue


def buildProjectRedmineIssuesUrl(projectIdentifier: object) -> str:
    projectIdentifierRaw = str(projectIdentifier or "").strip()
    if not projectIdentifierRaw:
        return ""

    return (
        "https://redmine.sms-it.ru/projects/"
        f"{quote(projectIdentifierRaw)}/issues?utf8=%E2%9C%93&set_filter=1&type=IssueQuery"
        "&f%5B%5D=status_id&op%5Bstatus_id%5D=*&query%5Bsort_criteria%5D%5B0%5D%5B%5D=id"
        "&query%5Bsort_criteria%5D%5B0%5D%5B%5D=desc&t%5B%5D=cf_27&t%5B%5D=spent_hours"
        "&t%5B%5D=estimated_hours&c%5B%5D=tracker&c%5B%5D=parent&c%5B%5D=status"
        "&c%5B%5D=priority&c%5B%5D=subject&c%5B%5D=assigned_to&c%5B%5D=estimated_hours"
        f"&saved_query_id=0&current_project_id={quote(projectIdentifierRaw)}"
    )


def buildProjectContextNavCss() -> str:
    return """
    .context-nav-shell {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 20px;
      margin: 0 0 18px;
    }
    .context-nav-brand {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      flex: 0 0 auto;
      text-decoration: none;
    }
    .context-nav-logo {
      display: block;
      width: 220px;
      max-width: 100%;
      height: auto;
    }
    .context-nav-panel {
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      align-items: center;
      justify-content: flex-end;
      flex: 1 1 auto;
      margin: 0;
    }
    .context-nav-button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 42px;
      padding: 10px 14px;
      border-radius: 6px;
      border: 1px solid transparent;
      text-decoration: none;
      font-weight: 700;
      transition: transform 120ms ease, filter 120ms ease, box-shadow 120ms ease;
      box-shadow: 0 8px 16px rgba(22, 50, 74, 0.08);
    }
    .context-nav-button:hover {
      transform: translateY(-1px);
      filter: brightness(1.03);
    }
    @media (max-width: 900px) {
      .context-nav-shell {
        flex-direction: column;
        align-items: flex-start;
      }
      .context-nav-panel {
        justify-content: flex-start;
        width: 100%;
      }
    }
    .context-nav-snapshots {
      background: #ffc600;
      color: #16324a;
    }
    .context-nav-compare {
      background: #52cee6;
      color: #16324a;
    }
    .context-nav-burndown {
      background: #ff6c0e;
      color: #ffffff;
    }
    .context-nav-redmine {
      background: #375d77;
      color: #ffffff;
    }
    """


def buildProjectContextNavPanel(
    projectRedmineId: int,
    projectIdentifier: object,
    *,
    currentPage: str,
    snapshotUrl: str | None = None,
    compareUrl: str | None = None,
    burndownUrl: str | None = None,
) -> str:
    resolvedSnapshotUrl = snapshotUrl or f"/projects/{projectRedmineId}/latest-snapshot-issues"
    resolvedCompareUrl = compareUrl or f"/projects/{projectRedmineId}/compare-snapshots"
    resolvedBurndownUrl = burndownUrl or f"/projects/{projectRedmineId}/burndown"
    redmineUrl = buildProjectRedmineIssuesUrl(projectIdentifier)

    buttons = [
        ("snapshots", resolvedSnapshotUrl, "Срезы проекта", "context-nav-snapshots", False),
        ("compare", resolvedCompareUrl, "Сравнение срезов", "context-nav-compare", False),
        ("burndown", resolvedBurndownUrl, "Диаграмма сгорания", "context-nav-burndown", False),
    ]
    if redmineUrl:
        buttons.append(("redmine", redmineUrl, "Открыть в Redmine", "context-nav-redmine", True))

    visibleButtons = [button for button in buttons if button[0] != currentPage]

    htmlParts: list[str] = [
        '<div class="context-nav-shell">',
        '<a class="context-nav-brand" href="/" aria-label="На главную">',
        '<img class="context-nav-logo" src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">',
        "</a>",
        '<nav class="context-nav-panel">',
    ]
    for _, href, label, cssClass, isExternal in visibleButtons:
        targetAttrs = ' target="_blank" rel="noreferrer"' if isExternal else ""
        htmlParts.append(
            f'<a class="context-nav-button {cssClass}" href="{escape(str(href))}"{targetAttrs}>{escape(label)}</a>'
        )
    htmlParts.append("</nav>")
    htmlParts.append("</div>")
    return "".join(htmlParts)


def buildSnapshotSummaryView(summary: dict[str, object] | None) -> dict[str, float]:
    source = dict(summary or {})
    baselineEstimateHours = float(source.get("baseline_estimate_hours") or 0)
    estimatedHours = float(source.get("estimated_hours") or 0)
    riskEstimateHours = float(source.get("risk_estimate_hours") or 0)
    spentHours = float(source.get("spent_hours") or 0)
    spentHoursYear = float(source.get("spent_hours_year") or 0)
    featureBaselineEstimateHours = float(source.get("feature_baseline_estimate_hours") or 0)
    featureEstimatedHours = float(source.get("feature_estimated_hours") or 0)
    featureSpentHours = float(source.get("feature_spent_hours") or 0)
    featureSpentHoursYear = float(source.get("feature_spent_hours_year") or 0)
    developmentEstimatedHours = float(source.get("development_estimated_hours") or 0)
    developmentRiskEstimateHours = float(source.get("development_risk_estimate_hours") or 0)
    developmentSpentHours = float(source.get("development_spent_hours") or 0)
    developmentSpentHoursYear = float(source.get("development_spent_hours_year") or 0)
    developmentProcessEstimatedHours = float(source.get("development_process_estimated_hours") or 0)
    developmentProcessSpentHours = float(source.get("development_process_spent_hours") or 0)
    developmentProcessSpentHoursYear = float(source.get("development_process_spent_hours_year") or 0)
    bugEstimatedHours = float(source.get("bug_estimated_hours") or 0)
    bugSpentHours = float(source.get("bug_spent_hours") or 0)
    bugSpentHoursYear = float(source.get("bug_spent_hours_year") or 0)

    developmentCombinedSpentHours = developmentSpentHours + developmentProcessSpentHours
    developmentCombinedSpentHoursYear = developmentSpentHoursYear + developmentProcessSpentHoursYear

    return {
        "baseline_estimate_hours": baselineEstimateHours,
        "estimated_hours": estimatedHours,
        "risk_estimate_hours": riskEstimateHours,
        "spent_hours": spentHours,
        "spent_hours_year": spentHoursYear,
        "feature_baseline_estimate_hours": featureBaselineEstimateHours,
        "feature_estimated_hours": featureEstimatedHours,
        "feature_spent_hours": featureSpentHours,
        "feature_spent_hours_year": featureSpentHoursYear,
        "development_estimated_hours": developmentEstimatedHours,
        "development_risk_estimate_hours": developmentRiskEstimateHours,
        "development_spent_hours": developmentSpentHours,
        "development_spent_hours_year": developmentSpentHoursYear,
        "development_process_estimated_hours": developmentProcessEstimatedHours,
        "development_process_spent_hours": developmentProcessSpentHours,
        "development_process_spent_hours_year": developmentProcessSpentHoursYear,
        "bug_estimated_hours": bugEstimatedHours,
        "bug_spent_hours": bugSpentHours,
        "bug_spent_hours_year": bugSpentHoursYear,
        "development_combined_spent_hours": developmentCombinedSpentHours,
        "development_combined_spent_hours_year": developmentCombinedSpentHoursYear,
        "development_total_estimated_hours": developmentEstimatedHours + developmentProcessEstimatedHours + bugEstimatedHours,
        "development_grand_spent_hours": developmentCombinedSpentHours + bugSpentHours,
        "development_grand_spent_hours_year": developmentCombinedSpentHoursYear + bugSpentHoursYear,
        "development_coverage_all_percent": (developmentCombinedSpentHours / baselineEstimateHours * 100) if baselineEstimateHours else 0,
        "bug_share_year_percent": (bugSpentHoursYear / developmentCombinedSpentHoursYear * 100) if developmentCombinedSpentHoursYear else 0,
        "bug_share_all_percent": (bugSpentHours / developmentCombinedSpentHours * 100) if developmentCombinedSpentHours else 0,
    }


def buildSnapshotDynamicMetrics(
    issues: list[dict[str, object]] | None,
    useRiskPlan: bool,
) -> dict[str, float]:
    developmentRemaining = 0.0
    bugRemaining = 0.0
    developmentVolume = 0.0
    bugVolume = 0.0
    totalForecast = 0.0
    seenGroupKeys: set[str] = set()

    for issue in issues or []:
        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        selectedRemaining = float(
            (issue.get("risk_remaining_hours") if useRiskPlan else issue.get("remaining_hours")) or 0
        )
        selectedVolume = float(
            (issue.get("risk_volume_hours") if useRiskPlan else issue.get("volume_hours")) or 0
        )
        if trackerName == "разработка":
            developmentRemaining += selectedRemaining
            developmentVolume += selectedVolume
        elif trackerName == "ошибка":
            bugRemaining += selectedRemaining
            bugVolume += selectedVolume

        featureGroupId = issue.get("feature_group_issue_redmine_id")
        if bool(issue.get("feature_group_is_virtual")):
            groupKey = "virtual"
        elif featureGroupId not in (None, ""):
            groupKey = f"feature:{featureGroupId}"
        else:
            groupKey = ""

        if groupKey and groupKey not in seenGroupKeys:
            seenGroupKeys.add(groupKey)
            forecastValue = issue.get("feature_risk_forecast_hours") if useRiskPlan else issue.get("feature_forecast_hours")
            if forecastValue not in (None, ""):
                totalForecast += float(forecastValue or 0)

    totalRemaining = developmentRemaining + bugRemaining
    totalVolume = developmentVolume + bugVolume
    return {
        "development_remaining_hours": developmentRemaining,
        "bug_remaining_hours": bugRemaining,
        "development_total_remaining_hours": totalRemaining,
        "development_volume_hours": developmentVolume,
        "bug_volume_hours": bugVolume,
        "development_total_volume_hours": totalVolume,
        "development_total_forecast_hours": totalForecast,
    }


def buildSnapshotDynamicSummary(
    issues: list[dict[str, object]] | None,
) -> dict[str, dict[str, float]]:
    return {
        "default": buildSnapshotDynamicMetrics(issues, False),
        "risk": buildSnapshotDynamicMetrics(issues, True),
    }


def resolveSnapshotUseRiskPlan(planningProjects: list[dict[str, object]] | None) -> bool:
    projects = list(planningProjects or [])
    return bool(projects) and all(bool(project.get("use_risk_plan")) for project in projects)


def buildSnapshotDevelopmentTotalMetrics(
    summary: dict[str, object] | None,
    dynamicMetrics: dict[str, object] | None,
) -> dict[str, float]:
    summaryView = buildSnapshotSummaryView(summary)
    sourceMetrics = dict(dynamicMetrics or {})
    forecastTotal = float(sourceMetrics.get("development_total_forecast_hours") or 0)
    remainingTotal = float(sourceMetrics.get("development_total_remaining_hours") or 0)
    factTotal = float(summaryView["development_grand_spent_hours"] or 0)
    factYear = float(summaryView["development_grand_spent_hours_year"] or 0)
    forecastYear = forecastTotal - factTotal + factYear
    return {
        "development_fact_year_hours": factYear,
        "development_forecast_year_hours": forecastYear,
        "development_forecast_minus_fact_year_hours": forecastYear - factYear,
        "development_remaining_hours": remainingTotal,
        "development_fact_total_hours": factTotal,
        "development_forecast_total_hours": forecastTotal,
    }


def buildSnapshotIssueFiltersPayload(
    issueId: str | None = None,
    subject: str | None = None,
    trackerNames: list[str] | None = None,
    statusNames: list[str] | None = None,
    doneRatioOp: str | None = None,
    doneRatioValue: str | None = None,
    baselineOp: str | None = None,
    baselineValue: str | None = None,
    estimatedOp: str | None = None,
    estimatedValue: str | None = None,
    riskOp: str | None = None,
    riskValue: str | None = None,
    volumeOp: str | None = None,
    volumeValue: str | None = None,
    riskVolumeOp: str | None = None,
    riskVolumeValue: str | None = None,
    remainingOp: str | None = None,
    remainingValue: str | None = None,
    riskRemainingOp: str | None = None,
    riskRemainingValue: str | None = None,
    spentOp: str | None = None,
    spentValue: str | None = None,
    spentYearOp: str | None = None,
    spentYearValue: str | None = None,
    closedOn: str | None = None,
    assignedTo: str | None = None,
    fixedVersion: str | None = None,
) -> dict[str, object]:
    return {
        "issue_id": issueId or "",
        "subject": subject or "",
        "tracker_names": trackerNames or [],
        "status_names": statusNames or [],
        "done_ratio_op": doneRatioOp or "",
        "done_ratio_value": doneRatioValue or "",
        "baseline_op": baselineOp or "",
        "baseline_value": baselineValue or "",
        "estimated_op": estimatedOp or "",
        "estimated_value": estimatedValue or "",
        "risk_op": riskOp or "",
        "risk_value": riskValue or "",
        "volume_op": volumeOp or "",
        "volume_value": volumeValue or "",
        "risk_volume_op": riskVolumeOp or "",
        "risk_volume_value": riskVolumeValue or "",
        "remaining_op": remainingOp or "",
        "remaining_value": remainingValue or "",
        "risk_remaining_op": riskRemainingOp or "",
        "risk_remaining_value": riskRemainingValue or "",
        "spent_op": spentOp or "",
        "spent_value": spentValue or "",
        "spent_year_op": spentYearOp or "",
        "spent_year_value": spentYearValue or "",
        "closed_on": closedOn or "",
        "assigned_to": assignedTo or "",
        "fixed_version": fixedVersion or "",
    }


SNAPSHOT_COMPARE_FIELD_CONFIG: list[dict[str, object]] = [
    {
        "key": "baseline",
        "label": "Базовая оценка",
        "issue_key": "baseline_estimate_hours",
        "tracker_names": None,
    },
    {
        "key": "development_estimate",
        "label": "Разработка: оценка",
        "issue_key": "estimated_hours",
        "tracker_names": {"разработка", "процессы разработки"},
    },
    {
        "key": "development_spent_year",
        "label": "Разработка: факт за год",
        "issue_key": "spent_hours_year",
        "tracker_names": {"разработка", "процессы разработки"},
    },
]

SNAPSHOT_COMPARE_FIELD_BY_KEY = {
    str(item["key"]): item for item in SNAPSHOT_COMPARE_FIELD_CONFIG
}


def normalizeSnapshotCompareFields(selectedFields: list[str] | None) -> list[str]:
    normalized: list[str] = []
    for fieldKey in selectedFields or []:
        key = str(fieldKey or "").strip()
        if key in SNAPSHOT_COMPARE_FIELD_BY_KEY and key not in normalized:
            normalized.append(key)
    return normalized or ["baseline"]


def resolveSnapshotCompareDates(
    availableDates: list[str],
    leftDate: str | None,
    rightDate: str | None,
) -> tuple[str | None, str | None]:
    if not availableDates:
        return None, None

    validLeft = leftDate if leftDate in availableDates else None
    validRight = rightDate if rightDate in availableDates else None

    if validLeft is None and validRight is None:
        validRight = availableDates[0]
        validLeft = availableDates[1] if len(availableDates) > 1 else availableDates[0]
        return validLeft, validRight

    if validRight is not None and validLeft is None:
        rightIndex = availableDates.index(validRight)
        validLeft = availableDates[rightIndex + 1] if rightIndex + 1 < len(availableDates) else (
            availableDates[0] if availableDates[0] != validRight else validRight
        )
        return validLeft, validRight

    if validLeft is not None and validRight is None:
        leftIndex = availableDates.index(validLeft)
        validRight = availableDates[leftIndex - 1] if leftIndex - 1 >= 0 else availableDates[0]
        if validRight == validLeft and len(availableDates) > 1:
            validRight = availableDates[1]
        return validLeft, validRight

    return validLeft, validRight


def getSnapshotCompareNumericValue(issue: dict[str, object] | None, compareFieldKey: str) -> float:
    if issue is None:
        return 0.0

    fieldConfig = SNAPSHOT_COMPARE_FIELD_BY_KEY[compareFieldKey]
    trackerNames = fieldConfig.get("tracker_names")
    if trackerNames:
        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        if trackerName not in trackerNames:
            return 0.0

    rawValue = issue.get(str(fieldConfig["issue_key"]))
    try:
        return float(rawValue or 0)
    except (TypeError, ValueError):
        return 0.0


def isSnapshotIssueEmptyForMissingCompare(
    issue: dict[str, object] | None,
    selectedFields: list[str],
) -> bool:
    if not issue:
        return True

    for fieldKey in selectedFields:
        metricValue = getSnapshotCompareNumericValue(issue, fieldKey)
        if abs(metricValue) > 1e-9:
            return False
    return True


def buildSnapshotComparisonRows(
    leftIssues: list[dict[str, object]],
    rightIssues: list[dict[str, object]],
    selectedFields: list[str],
    includeMissingIssues: bool = True,
) -> tuple[list[dict[str, object]], dict[str, int]]:
    leftIssuesById: dict[int, dict[str, object]] = {}
    rightIssuesById: dict[int, dict[str, object]] = {}

    for issue in leftIssues:
        try:
            issueId = int(issue.get("issue_redmine_id") or 0)
        except (TypeError, ValueError):
            continue
        if issueId:
            leftIssuesById[issueId] = issue

    for issue in rightIssues:
        try:
            issueId = int(issue.get("issue_redmine_id") or 0)
        except (TypeError, ValueError):
            continue
        if issueId:
            rightIssuesById[issueId] = issue

    fieldChangeCounts = {fieldKey: 0 for fieldKey in selectedFields}
    changedRows: list[dict[str, object]] = []

    for issueId in sorted(set(leftIssuesById.keys()) | set(rightIssuesById.keys())):
        leftIssue = leftIssuesById.get(issueId)
        rightIssue = rightIssuesById.get(issueId)
        baseIssue = rightIssue or leftIssue or {}
        changedValues: dict[str, dict[str, object]] = {}
        existenceChanged = (leftIssue is None) != (rightIssue is None)
        rowHasChanges = existenceChanged
        changeKind = (
            "new"
            if leftIssue is None and rightIssue is not None
            else "deleted" if leftIssue is not None and rightIssue is None else "changed"
        )

        for fieldKey in selectedFields:
            leftValue = getSnapshotCompareNumericValue(leftIssue, fieldKey)
            rightValue = getSnapshotCompareNumericValue(rightIssue, fieldKey)
            isChanged = abs(leftValue - rightValue) > 1e-9
            if isChanged:
                fieldChangeCounts[fieldKey] += 1
                rowHasChanges = True

            changedValues[fieldKey] = {
                "left_value": leftValue,
                "right_value": rightValue,
                "is_changed": isChanged,
            }

        if not rowHasChanges:
            continue

        if (
            changeKind in {"new", "deleted"}
            and not includeMissingIssues
            and isSnapshotIssueEmptyForMissingCompare(leftIssue, selectedFields)
            and isSnapshotIssueEmptyForMissingCompare(rightIssue, selectedFields)
        ):
            continue

        changedRows.append(
            {
                "issue_redmine_id": issueId,
                "subject": str(baseIssue.get("subject") or "—"),
                "tracker_name": str(baseIssue.get("tracker_name") or "—"),
                "left_status_name": str(leftIssue.get("status_name") or "—") if leftIssue else "—",
                "right_status_name": str(rightIssue.get("status_name") or "—") if rightIssue else "—",
                "change_kind": changeKind,
                "values": changedValues,
            }
        )

    return changedRows, fieldChangeCounts


def buildSnapshotComparisonPage(
    projectRedmineId: int,
    leftDate: str | None = None,
    rightDate: str | None = None,
    selectedFields: list[str] | None = None,
    includeMissingIssues: bool = False,
) -> str:
    availableDates = listSnapshotDatesForProject(projectRedmineId)
    normalizedFields = normalizeSnapshotCompareFields(selectedFields)
    resolvedLeftDate, resolvedRightDate = resolveSnapshotCompareDates(availableDates, leftDate, rightDate)
    storedProjects = listStoredProjects()
    storedProject = next(
        (item for item in storedProjects if int(item.get("redmine_id") or 0) == projectRedmineId),
        None,
    )
    projectIdentifierRaw = str((storedProject or {}).get("identifier") or "").strip()
    compareQueryParts = []
    if leftDate:
        compareQueryParts.append(f"left_date={quote(str(leftDate))}")
    if rightDate:
        compareQueryParts.append(f"right_date={quote(str(rightDate))}")
    for fieldKey in normalizedFields:
        compareQueryParts.append(f"field={quote(str(fieldKey))}")
    if includeMissingIssues:
        compareQueryParts.append("include_missing=1")
    currentCompareUrl = f"/projects/{projectRedmineId}/compare-snapshots"
    if compareQueryParts:
        currentCompareUrl += f"?{'&'.join(compareQueryParts)}"
    navPanelHtml = buildProjectContextNavPanel(
        projectRedmineId,
        projectIdentifierRaw,
        currentPage="compare",
        compareUrl=currentCompareUrl,
    )

    if not availableDates or resolvedLeftDate is None or resolvedRightDate is None:
        projectName = escape(str((storedProject or {}).get("name") or "—"))
        compareFieldsHtml = "".join(
            (
                f'<label class="compare-field-option"><input type="checkbox" name="field" value="{escape(str(field["key"]))}"'
                f'{" checked" if str(field["key"]) in normalizedFields else ""}>'
                f'<span>{escape(str(field["label"]))}</span></label>'
            )
            for field in SNAPSHOT_COMPARE_FIELD_CONFIG
        )
        includeMissingHtml = (
            '<label class="compare-field-option">'
            f'<input type="checkbox" name="include_missing" value="1"{" checked" if includeMissingIssues else ""}>'
            "<span>Показывать новые/отсутствующие задачи с нулевыми значениями</span></label>"
        )
        return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сравнение срезов</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    body {{ margin: 0; font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: #ffffff; color: #16324a; }}
    main {{ max-width: 1280px; margin: 0 auto; padding: 24px 20px 48px; }}
    {buildProjectContextNavCss()}
    h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4.2vw, 2.75rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
    .meta {{ color: #64798d; margin: 0 0 18px; line-height: 1.6; }}
    .meta-strong {{ color: #33bdd8; font-weight: 400; }}
    .controls-panel {{ border: 1px solid #d9e5eb; border-radius: 8px; padding: 18px 20px; background: #ffffff; }}
    .controls-grid {{ display: grid; grid-template-columns: 1fr; gap: 14px; }}
    .field {{ display: flex; flex-direction: column; gap: 6px; }}
    .field label {{ font-weight: 700; }}
    .date-swap-field {{ justify-content: flex-end; }}
    .date-swap-label {{ opacity: 0; pointer-events: none; user-select: none; }}
    select {{ border: 1px solid #d9e5eb; border-radius: 6px; padding: 10px 12px; font: inherit; }}
    .compare-field-group {{ display: flex; flex-wrap: wrap; gap: 4px 12px; }}
    .compare-field-option {{ display: inline-flex; align-items: center; gap: 6px; color: #16324a; white-space: nowrap; }}
    .compare-option-caption {{ color: #64798d; font-size: 0.9rem; font-weight: 700; }}
    .compare-date-row {{ display: grid; grid-template-columns: auto auto auto minmax(320px, 1fr); gap: 10px 18px; align-items: start; }}
    .compare-date-field {{ min-width: 0; }}
    .compare-date-select {{ min-width: 146px; width: auto; }}
    .compare-swap-stack, .compare-extra-stack, .compare-compare-stack {{ display: flex; flex-direction: column; gap: 6px; }}
    .compare-swap-stack {{ align-items: flex-start; }}
    .compare-extra-stack {{ margin-top: 2px; }}
    .compare-compare-stack {{ min-width: 320px; }}
    .date-swap-button {{
      display: inline-flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      gap: 0;
      min-width: 6px;
      min-height: 28px;
      padding: 2px 1px;
      background: #eef2f5;
      color: #375d77;
      border: 1px solid #d9e5eb;
    }}
    .date-swap-button span {{ line-height: 1; font-size: 0.68rem; }}
    @media (max-width: 1100px) {{
      .compare-date-row {{ grid-template-columns: 1fr; }}
      .compare-compare-stack {{ min-width: 0; }}
    }}
    button {{ border: 0; border-radius: 6px; padding: 10px 14px; font: inherit; font-weight: 700; cursor: pointer; background: #ff6c0e; color: #ffffff; }}
    .empty-state {{ margin-top: 18px; border: 1px dashed #d9e5eb; border-radius: 8px; padding: 24px; background: #f7fbfc; color: #64798d; }}
    .compare-loading-overlay {{
      position: fixed;
      inset: 0;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-direction: column;
      gap: 14px;
      background: rgba(255, 255, 255, 0.78);
      backdrop-filter: blur(1px);
      z-index: 9999;
      opacity: 0;
      pointer-events: none;
      transition: opacity 140ms ease;
    }}
    .compare-loading-overlay.is-visible {{ opacity: 1; pointer-events: auto; }}
    .compare-loading-spinner {{
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: 3px solid rgba(82, 206, 230, 0.24);
      border-top-color: #52cee6;
      animation: snapshot-compare-spin 0.8s linear infinite;
    }}
    .compare-loading-text {{ font-weight: 700; color: #375d77; }}
    @keyframes snapshot-compare-spin {{ to {{ transform: rotate(360deg); }} }}
  </style>
</head>
<body>
  <main>
    {navPanelHtml}
    <h1>Сравнение срезов проекта</h1>
    <p class="meta">Проект: <span class="meta-strong">{projectName}</span>. Идентификатор: <span class="meta-strong">{escape(projectIdentifierRaw or "—")}</span>. Для сравнения нужен хотя бы один сохраненный срез.</p>
    <section class="controls-panel">
      <form method="get" id="compareSnapshotsForm">
        <div class="controls-grid">
          <div class="field">
            <div class="compare-date-row">
              <div class="field compare-date-field">
                <label for="leftDate">Дата среза 1</label>
                <select id="leftDate" name="left_date" class="compare-date-select"><option value="">Нет срезов</option></select>
              </div>
              <div class="compare-swap-stack">
                <div class="field date-swap-field">
                  <label class="date-swap-label" for="swapCompareDatesButton">Поменять даты местами</label>
                  <button type="button" class="date-swap-button" id="swapCompareDatesButton" aria-label="Поменять даты местами"><span>←</span><span>→</span></button>
                </div>
              </div>
              <div class="field compare-date-field">
                <label for="rightDate">Дата среза 2</label>
                <select id="rightDate" name="right_date" class="compare-date-select"><option value="">Нет срезов</option></select>
              </div>
              <div class="compare-compare-stack">
                <span class="compare-option-caption">Поля для сравнения</span>
                <div class="compare-field-group">{compareFieldsHtml}</div>
                <div class="compare-extra-stack">
                  <span class="compare-option-caption">Дополнительные опции</span>
                  {includeMissingHtml}
                </div>
              </div>
            </div>
          </div>
        </div>
        <p><button type="submit">Сравнить</button></p>
      </form>
    </section>
    <div class="empty-state">Для этого проекта пока нет срезов, поэтому сравнивать еще нечего.</div>
  </main>
  <div class="compare-loading-overlay" id="compareLoadingOverlay" aria-hidden="true">
    <span class="compare-loading-spinner" aria-hidden="true"></span>
    <span class="compare-loading-text">Сравнение срезов проекта...</span>
  </div>
  <script>
    const compareSnapshotsForm = document.getElementById("compareSnapshotsForm");
    const compareLoadingOverlay = document.getElementById("compareLoadingOverlay");
    const swapCompareDatesButton = document.getElementById("swapCompareDatesButton");
    const leftDateSelect = document.getElementById("leftDate");
    const rightDateSelect = document.getElementById("rightDate");
    compareSnapshotsForm?.addEventListener("submit", () => {{
      if (compareLoadingOverlay) {{
        compareLoadingOverlay.classList.add("is-visible");
        compareLoadingOverlay.setAttribute("aria-hidden", "false");
      }}
    }});
    swapCompareDatesButton?.addEventListener("click", () => {{
      if (!leftDateSelect || !rightDateSelect) {{
        return;
      }}
      const currentLeft = leftDateSelect.value;
      leftDateSelect.value = rightDateSelect.value;
      rightDateSelect.value = currentLeft;
      compareSnapshotsForm?.requestSubmit();
    }});
  </script>
</body>
</html>"""

    leftPayload = getSnapshotIssuesForProjectByDate(projectRedmineId, resolvedLeftDate)
    rightPayload = getSnapshotIssuesForProjectByDate(projectRedmineId, resolvedRightDate)
    leftRun = leftPayload.get("snapshot_run") or {}
    rightRun = rightPayload.get("snapshot_run") or {}
    projectName = escape(
        str(
            rightRun.get("project_name")
            or leftRun.get("project_name")
            or (storedProject.get("name") if storedProject else "—")
        )
    )
    projectIdentifierRaw = str(
        rightRun.get("project_identifier")
        or leftRun.get("project_identifier")
        or (storedProject.get("identifier") if storedProject else "")
    ).strip()
    projectIdentifier = escape(projectIdentifierRaw or "—")
    comparisonRows, fieldChangeCounts = buildSnapshotComparisonRows(
        list(leftPayload.get("issues") or []),
        list(rightPayload.get("issues") or []),
        normalizedFields,
        includeMissingIssues=includeMissingIssues,
    )

    fieldOptionsHtml = "".join(
        (
            f'<label class="compare-field-option"><input type="checkbox" name="field" value="{escape(str(field["key"]))}"'
            f'{" checked" if str(field["key"]) in normalizedFields else ""}>'
            f'<span>{escape(str(field["label"]))}</span></label>'
        )
        for field in SNAPSHOT_COMPARE_FIELD_CONFIG
    )
    leftDateOptionsHtml = "".join(
        f'<option value="{escape(dateValue)}"{" selected" if dateValue == resolvedLeftDate else ""}>{escape(dateValue)}</option>'
        for dateValue in availableDates
    )
    rightDateOptionsHtml = "".join(
        f'<option value="{escape(dateValue)}"{" selected" if dateValue == resolvedRightDate else ""}>{escape(dateValue)}</option>'
        for dateValue in availableDates
    )
    includeMissingHtml = (
        '<label class="compare-field-option">'
        f'<input type="checkbox" name="include_missing" value="1"{" checked" if includeMissingIssues else ""}>'
        "<span>Показывать новые/отсутствующие задачи с нулевыми значениями</span></label>"
    )

    selectedFieldLabels = [
        escape(str(SNAPSHOT_COMPARE_FIELD_BY_KEY[fieldKey]["label"])) for fieldKey in normalizedFields
    ]
    compareSummaryHtml = " В· ".join(
        f"{escape(str(SNAPSHOT_COMPARE_FIELD_BY_KEY[fieldKey]['label']))}: {fieldChangeCounts[fieldKey]}"
        for fieldKey in normalizedFields
    )

    headerCells = []
    for fieldKey in normalizedFields:
        fieldLabel = escape(str(SNAPSHOT_COMPARE_FIELD_BY_KEY[fieldKey]["label"]))
        headerCells.append(
            f'<th>{fieldLabel}<br><span class="subhead">{escape(str(resolvedLeftDate))}</span></th>'
        )
        headerCells.append(
            f'<th>{fieldLabel}<br><span class="subhead">{escape(str(resolvedRightDate))}</span></th>'
        )

    bodyRows = []
    for row in comparisonRows:
        valueCells = []
        for fieldKey in normalizedFields:
            valueInfo = row["values"][fieldKey]
            changedClass = " changed-value" if valueInfo["is_changed"] else ""
            valueCells.append(
                f'<td class="mono compare-value{changedClass}">{formatPageHours(valueInfo["left_value"])}</td>'
            )
            valueCells.append(
                f'<td class="mono compare-value{changedClass}">{formatPageHours(valueInfo["right_value"])}</td>'
            )

        rowBadgeHtml = ""
        if row["change_kind"] == "new":
            rowBadgeHtml = '<span class="compare-badge compare-badge-new">Новая</span>'
        elif row["change_kind"] == "deleted":
            rowBadgeHtml = '<span class="compare-badge compare-badge-deleted">Отсутствует</span>'

        issueIdValue = int(row["issue_redmine_id"])
        issueLinkHtml = (
            f'<a class="compare-issue-link" href="https://redmine.sms-it.ru/issues/{issueIdValue}" target="_blank" rel="noreferrer">{issueIdValue}</a>'
        )

        bodyRows.append(
            "<tr>"
            f'<td class="mono"><span class="compare-id-cell">{issueLinkHtml}{rowBadgeHtml}</span></td>'
            f'<td class="subject-col">{escape(str(row["subject"]))}</td>'
            f'<td>{escape(str(row["tracker_name"]))}</td>'
            f'<td>{escape(str(row["left_status_name"]))}</td>'
            f'<td>{escape(str(row["right_status_name"]))}</td>'
            + "".join(valueCells)
            + "</tr>"
        )

    latestSnapshotUrl = f"/projects/{projectRedmineId}/latest-snapshot-issues?captured_for_date={quote(str(resolvedRightDate))}"
    compareUrlCurrent = f"/projects/{projectRedmineId}/compare-snapshots?left_date={quote(str(resolvedLeftDate))}&right_date={quote(str(resolvedRightDate))}"
    for fieldKey in normalizedFields:
        compareUrlCurrent += f"&field={quote(str(fieldKey))}"
    if includeMissingIssues:
        compareUrlCurrent += "&include_missing=1"
    navPanelHtml = buildProjectContextNavPanel(
        projectRedmineId,
        projectIdentifierRaw,
        currentPage="compare",
        snapshotUrl=latestSnapshotUrl,
        compareUrl=compareUrlCurrent,
    )

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сравнение срезов</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue: #375d77;
      --orange: #ff6c0e;
      --highlight: rgba(255, 198, 0, 0.20);
    }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: var(--bg); color: var(--text); }}
    main {{ max-width: 1480px; margin: 0 auto; padding: 24px 20px 48px; }}
    {buildProjectContextNavCss()}
    h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4.2vw, 2.75rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
    .meta {{ color: var(--muted); margin: 0 0 14px; line-height: 1.6; }}
    .meta-strong {{ color: #33bdd8; font-weight: 400; }}
    .controls-panel {{ border: 1px solid var(--line); border-radius: 8px; padding: 18px 20px; background: var(--panel); margin: 0 0 18px; }}
    .controls-grid {{ display: grid; grid-template-columns: 1fr; gap: 14px; align-items: start; }}
    .field {{ display: flex; flex-direction: column; gap: 6px; }}
    .field label {{ font-weight: 700; }}
    .date-swap-field {{ justify-content: flex-end; }}
    .date-swap-label {{ opacity: 0; pointer-events: none; user-select: none; }}
    select {{ border: 1px solid var(--line); border-radius: 6px; padding: 10px 12px; font: inherit; color: var(--text); background: #ffffff; }}
    .compare-field-group {{ display: flex; flex-wrap: wrap; gap: 4px 12px; padding-top: 0; }}
    .compare-field-option {{ display: inline-flex; align-items: center; gap: 6px; color: var(--text); white-space: nowrap; }}
    .compare-option-caption {{ color: var(--muted); font-size: 0.9rem; font-weight: 700; }}
    .compare-date-row {{ display: grid; grid-template-columns: auto auto auto minmax(320px, 1fr); gap: 10px 18px; align-items: start; }}
    .compare-date-field {{ min-width: 0; }}
    .compare-date-select {{ min-width: 146px; width: auto; }}
    .compare-swap-stack, .compare-extra-stack, .compare-compare-stack {{ display: flex; flex-direction: column; gap: 6px; }}
    .compare-swap-stack {{ align-items: flex-start; }}
    .compare-extra-stack {{ margin-top: 2px; }}
    .compare-compare-stack {{ min-width: 320px; }}
    .date-swap-button {{
      display: inline-flex;
      flex-direction: column;
      align-items: center;
      justify-content: center;
      gap: 0;
      min-width: 6px;
      min-height: 28px;
      padding: 2px 1px;
      background: #eef2f5;
      color: #375d77;
      border: 1px solid var(--line);
    }}
    .date-swap-button span {{ line-height: 1; font-size: 0.68rem; }}
    @media (max-width: 1100px) {{
      .compare-date-row {{ grid-template-columns: 1fr; }}
      .compare-compare-stack {{ min-width: 0; }}
    }}
    button {{ border: 0; border-radius: 6px; padding: 10px 14px; font: inherit; font-weight: 700; cursor: pointer; background: var(--orange); color: #ffffff; }}
    .compare-submit-button {{ background: #eceff3; color: var(--text); border: 1px solid var(--line); }}
    .summary-note {{ color: var(--muted); margin: 0 0 14px; }}
    .table-wrap {{ position: relative; overflow: auto; border: 1px solid var(--line); border-radius: 8px; max-height: calc(100vh - 250px); }}
    table {{ width: 100%; border-collapse: separate; border-spacing: 0; background: #ffffff; min-width: 1080px; }}
    th, td {{ text-align: left; padding: 12px 14px; border-bottom: 1px solid var(--line); vertical-align: top; }}
    th {{ position: sticky; top: 0; z-index: 2; background: #eef6f7; color: #426179; text-transform: uppercase; font-size: 0.88rem; }}
    tr:last-child td {{ border-bottom: 0; }}
    .mono {{ font-family: Consolas, "Courier New", monospace; font-size: 0.95rem; white-space: nowrap; }}
    .subject-col {{ min-width: 340px; max-width: 520px; white-space: normal; word-break: break-word; }}
    .subhead {{ display: inline-block; margin-top: 4px; color: var(--muted); text-transform: none; font-size: 0.82rem; font-weight: 500; }}
    .compare-value {{ text-align: right; }}
    .changed-value {{ background: var(--highlight); }}
    .compare-id-cell {{ display: inline-flex; align-items: center; gap: 8px; flex-wrap: wrap; }}
    .compare-issue-link {{ color: var(--blue); text-decoration: none; border-bottom: 1px dotted rgba(55, 93, 119, 0.45); }}
    .compare-issue-link:hover {{ border-bottom-color: rgba(55, 93, 119, 0.9); }}
    .compare-badge {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      padding: 2px 8px;
      border-radius: 999px;
      font-size: 0.78rem;
      font-weight: 700;
      text-transform: none;
      letter-spacing: 0;
      white-space: nowrap;
    }}
    .compare-badge-new {{ background: rgba(56, 161, 105, 0.16); color: #2f855a; }}
    .compare-badge-deleted {{ background: rgba(229, 62, 62, 0.16); color: #c53030; }}
    .empty-state {{ border: 1px dashed var(--line); border-radius: 8px; padding: 24px; background: #f7fbfc; color: var(--muted); line-height: 1.6; }}
    .compare-loading-overlay {{
      position: fixed;
      inset: 0;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-direction: column;
      gap: 14px;
      background: rgba(255, 255, 255, 0.78);
      backdrop-filter: blur(1px);
      z-index: 9999;
      opacity: 0;
      pointer-events: none;
      transition: opacity 140ms ease;
    }}
    .compare-loading-overlay.is-visible {{ opacity: 1; pointer-events: auto; }}
    .compare-loading-spinner {{
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: 3px solid rgba(82, 206, 230, 0.24);
      border-top-color: #52cee6;
      animation: snapshot-compare-spin 0.8s linear infinite;
    }}
    .compare-loading-text {{ font-weight: 700; color: #375d77; }}
    @keyframes snapshot-compare-spin {{ to {{ transform: rotate(360deg); }} }}
  </style>
</head>
<body>
  <main>
    {navPanelHtml}
    <h1>Сравнение срезов проекта</h1>
    <p class="meta">Проект: <span class="meta-strong">{projectName}</span>. Идентификатор: <span class="meta-strong">{projectIdentifier}</span>.</p>
    <section class="controls-panel">
      <form method="get" id="compareSnapshotsForm">
        <div class="controls-grid">
          <div class="field">
            <div class="compare-date-row">
              <div class="field compare-date-field">
                <label for="leftDate">Дата среза 1</label>
                <select id="leftDate" name="left_date" class="compare-date-select">{leftDateOptionsHtml}</select>
              </div>
              <div class="compare-swap-stack">
                <div class="field date-swap-field">
                  <label class="date-swap-label" for="swapCompareDatesButton">Поменять даты местами</label>
                  <button type="button" class="date-swap-button" id="swapCompareDatesButton" aria-label="Поменять даты местами"><span>←</span><span>→</span></button>
                </div>
              </div>
              <div class="field compare-date-field">
                <label for="rightDate">Дата среза 2</label>
                <select id="rightDate" name="right_date" class="compare-date-select">{rightDateOptionsHtml}</select>
              </div>
              <div class="compare-compare-stack">
                <span class="compare-option-caption">Поля для сравнения</span>
                <div class="compare-field-group">{fieldOptionsHtml}</div>
                <div class="compare-extra-stack">
                  <span class="compare-option-caption">Дополнительные опции</span>
                  {includeMissingHtml}
                </div>
              </div>
            </div>
          </div>
        </div>
        <p><button type="submit" class="compare-submit-button">Сравнить</button></p>
      </form>
    </section>
    <p class="summary-note">Поля сравнения: {", ".join(selectedFieldLabels)}. Изменившихся задач: {len(comparisonRows)}. {compareSummaryHtml}</p>
    {
        f'''
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>ID</th>
            <th>Тема</th>
            <th>Трекер</th>
            <th>Статус<br><span class="subhead">{escape(str(resolvedLeftDate))}</span></th>
            <th>Статус<br><span class="subhead">{escape(str(resolvedRightDate))}</span></th>
            {"".join(headerCells)}
          </tr>
        </thead>
        <tbody>
          {"".join(bodyRows)}
        </tbody>
      </table>
    </div>
        ''' if comparisonRows else '<div class="empty-state">По выбранным полям между этими двумя срезами изменений не найдено.</div>'
    }
  </main>
  <div class="compare-loading-overlay" id="compareLoadingOverlay" aria-hidden="true">
    <span class="compare-loading-spinner" aria-hidden="true"></span>
    <span class="compare-loading-text">Сравнение срезов проекта...</span>
  </div>
  <script>
    const compareSnapshotsForm = document.getElementById("compareSnapshotsForm");
    const compareLoadingOverlay = document.getElementById("compareLoadingOverlay");
    const swapCompareDatesButton = document.getElementById("swapCompareDatesButton");
    const leftDateSelect = document.getElementById("leftDate");
    const rightDateSelect = document.getElementById("rightDate");
    compareSnapshotsForm?.addEventListener("submit", () => {{
      if (compareLoadingOverlay) {{
        compareLoadingOverlay.classList.add("is-visible");
        compareLoadingOverlay.setAttribute("aria-hidden", "false");
      }}
    }});
    swapCompareDatesButton?.addEventListener("click", () => {{
      if (!leftDateSelect || !rightDateSelect) {{
        return;
      }}
      const currentLeft = leftDateSelect.value;
      leftDateSelect.value = rightDateSelect.value;
      rightDateSelect.value = currentLeft;
      compareSnapshotsForm?.requestSubmit();
    }});
  </script>
</body>
</html>"""


def normalizeBurndownText(value: object) -> str:
    return str(value or "").strip().lower()


def isBurndownClosedTaskStatus(statusName: object) -> bool:
    return normalizeBurndownText(statusName) in {"закрыта", "решена", "отказ"}


def isBurndownReadyFeatureStatus(statusName: object) -> bool:
    normalized = normalizeBurndownText(statusName)
    return normalized.startswith("готов") or normalized in {"закрыта", "решена", "отказ"}


def calculateBurndownFeatureForecastHours(
    baselineTotal: float,
    developmentVolume: float,
    bugVolume: float,
    p1Factor: float,
    p2Factor: float,
    isReady: bool,
) -> float:
    currentTotal = developmentVolume + bugVolume
    if isReady:
        return currentTotal

    forecastFloor = baselineTotal * p1Factor * p2Factor
    bugForecastFloor = baselineTotal * p1Factor * (p2Factor - 1)
    return max(developmentVolume + max(bugVolume, bugForecastFloor), forecastFloor)


def calculateBurndownBudgetBaselineTotal(issues: list[dict[str, object]]) -> float:
    budgetBaselineTotal = 0.0

    for issue in issues:
        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        if trackerName == "feature":
            continue
        budgetBaselineTotal += float(issue.get("baseline_estimate_hours") or 0)

    return budgetBaselineTotal


def buildBurndownSnapshotSummary(issues: list[dict[str, object]]) -> dict[str, float]:
    developmentSpentHours = 0.0
    developmentSpentHoursYear = 0.0
    developmentProcessSpentHours = 0.0
    developmentProcessSpentHoursYear = 0.0
    bugSpentHours = 0.0
    bugSpentHoursYear = 0.0

    for issue in issues:
        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        try:
            spentHours = float(issue.get("spent_hours") or 0)
            spentHoursYear = float(issue.get("spent_hours_year") or 0)
        except (TypeError, ValueError):
            continue

        if trackerName == "разработка":
            developmentSpentHours += spentHours
            developmentSpentHoursYear += spentHoursYear
        elif trackerName == "процессы разработки":
            developmentProcessSpentHours += spentHours
            developmentProcessSpentHoursYear += spentHoursYear
        elif trackerName == "ошибка":
            bugSpentHours += spentHours
            bugSpentHoursYear += spentHoursYear

    developmentCombinedSpentHours = developmentSpentHours + developmentProcessSpentHours
    developmentCombinedSpentHoursYear = developmentSpentHoursYear + developmentProcessSpentHoursYear
    return {
        "development_grand_spent_hours": developmentCombinedSpentHours + bugSpentHours,
        "development_grand_spent_hours_year": developmentCombinedSpentHoursYear + bugSpentHoursYear,
    }


def buildBurndownFeatureGroups(issues: list[dict[str, object]]) -> list[dict[str, object]]:
    issuesById: dict[int, dict[str, object]] = {}
    parentIssueIds: set[int] = set()
    for issue in issues:
        try:
            issueId = int(issue.get("issue_redmine_id") or 0)
        except (TypeError, ValueError):
            continue
        if issueId:
            issuesById[issueId] = issue
        try:
            parentIssueId = int(issue.get("parent_issue_redmine_id") or 0)
        except (TypeError, ValueError):
            parentIssueId = 0
        if parentIssueId:
            parentIssueIds.add(parentIssueId)

    resolvedFeatureIds: dict[int, int | None] = {}

    def resolveFeatureId(issueId: int, visited: set[int] | None = None) -> int | None:
        if issueId in resolvedFeatureIds:
            return resolvedFeatureIds[issueId]

        issue = issuesById.get(issueId)
        if issue is None:
            resolvedFeatureIds[issueId] = None
            return None

        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        if trackerName == "feature":
            resolvedFeatureIds[issueId] = issueId
            return issueId

        if visited is None:
            visited = set()
        if issueId in visited:
            resolvedFeatureIds[issueId] = None
            return None
        visited.add(issueId)

        try:
            parentIssueId = int(issue.get("parent_issue_redmine_id") or 0)
        except (TypeError, ValueError):
            parentIssueId = 0

        if not parentIssueId:
            resolvedFeatureIds[issueId] = None
            return None

        featureId = resolveFeatureId(parentIssueId, visited)
        resolvedFeatureIds[issueId] = featureId
        return featureId

    groupsByKey: dict[str, dict[str, object]] = {}

    for issue in issues:
        try:
            issueId = int(issue.get("issue_redmine_id") or 0)
        except (TypeError, ValueError):
            continue

        featureId = resolveFeatureId(issueId) if issueId else None
        groupKey = str(featureId) if featureId is not None else "virtual"
        group = groupsByKey.setdefault(
            groupKey,
            {
                "group_key": groupKey,
                "is_virtual": featureId is None,
                "is_ready": False,
                "baseline_total": 0.0,
                "development_volume": 0.0,
                "development_remaining": 0.0,
                "development_volume_risk": 0.0,
                "development_remaining_risk": 0.0,
                "bug_volume": 0.0,
                "bug_remaining": 0.0,
                "bug_volume_risk": 0.0,
                "bug_remaining_risk": 0.0,
            },
        )

        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        statusName = issue.get("status_name")
        planHours = float(issue.get("estimated_hours") or 0)
        riskPlanHoursRaw = issue.get("risk_estimate_hours")
        riskPlanHours = float(riskPlanHoursRaw) if riskPlanHoursRaw not in (None, "") else planHours
        factHours = float(issue.get("spent_hours") or 0)
        hasChildren = issueId in parentIssueIds

        if featureId is not None and featureId == issueId and trackerName == "feature":
            group["is_ready"] = isBurndownReadyFeatureStatus(statusName)
            continue

        baselineEstimateHours = float(issue.get("baseline_estimate_hours") or 0)
        group["baseline_total"] = float(group["baseline_total"]) + baselineEstimateHours

        if trackerName == "разработка":
            if isBurndownClosedTaskStatus(statusName):
                volume = factHours
                remaining = 0.0
                riskVolume = factHours
                riskRemaining = 0.0
            else:
                volume = max(baselineEstimateHours, planHours, factHours)
                remaining = max(0.0, max(baselineEstimateHours, planHours) - factHours)
                riskVolume = max(baselineEstimateHours, riskPlanHours, factHours)
                riskRemaining = max(0.0, max(baselineEstimateHours, riskPlanHours) - factHours)
            if hasChildren:
                volume = 0.0
                remaining = 0.0
                riskVolume = 0.0
                riskRemaining = 0.0
            group["development_volume"] = float(group["development_volume"]) + volume
            group["development_remaining"] = float(group["development_remaining"]) + remaining
            group["development_volume_risk"] = float(group["development_volume_risk"]) + riskVolume
            group["development_remaining_risk"] = float(group["development_remaining_risk"]) + riskRemaining
        elif trackerName == "процессы разработки":
            volume = max(planHours, factHours)
            riskVolume = max(riskPlanHours, factHours)
            if hasChildren:
                volume = 0.0
                riskVolume = 0.0
            group["development_volume"] = float(group["development_volume"]) + volume
            group["development_volume_risk"] = float(group["development_volume_risk"]) + riskVolume
        elif trackerName == "ошибка":
            if isBurndownClosedTaskStatus(statusName):
                volume = factHours
                remaining = 0.0
                riskVolume = factHours
                riskRemaining = 0.0
            else:
                volume = max(planHours, factHours)
                remaining = max(0.0, planHours - factHours)
                riskVolume = max(riskPlanHours, factHours)
                riskRemaining = max(0.0, riskPlanHours - factHours)
            if hasChildren:
                volume = 0.0
                remaining = 0.0
                riskVolume = 0.0
                riskRemaining = 0.0
            group["bug_volume"] = float(group["bug_volume"]) + volume
            group["bug_remaining"] = float(group["bug_remaining"]) + remaining
            group["bug_volume_risk"] = float(group["bug_volume_risk"]) + riskVolume
            group["bug_remaining_risk"] = float(group["bug_remaining_risk"]) + riskRemaining

    return list(groupsByKey.values())


def buildBurndownChartSeeds(snapshotRuns: list[dict[str, object]]) -> list[dict[str, object]]:
    chartSeeds: list[dict[str, object]] = []

    for snapshotRun in snapshotRuns:
        snapshotIssues = list(snapshotRun.get("issues") or [])
        chartSeeds.append(
            {
                "date": str(snapshotRun.get("captured_for_date") or ""),
                "budget_baseline_total": calculateBurndownBudgetBaselineTotal(snapshotIssues),
                "groups": buildBurndownFeatureGroups(snapshotIssues),
                "summary": buildBurndownSnapshotSummary(snapshotIssues),
            }
        )

    return chartSeeds


def applyFeatureForecastsToSnapshotIssues(
    issues: list[dict[str, object]],
    p1Percent: float,
    p2Percent: float,
) -> list[dict[str, object]]:
    p1Factor = p1Percent / 100
    p2Factor = p2Percent / 100
    groupsByFeatureId: dict[str, dict[str, object]] = {}

    for issue in issues:
        featureGroupId = issue.get("feature_group_issue_redmine_id")
        isVirtualGroup = bool(issue.get("feature_group_is_virtual"))
        if not featureGroupId and not isVirtualGroup:
            issue["feature_forecast_hours"] = None
            issue["feature_risk_forecast_hours"] = None
            continue

        groupKey = "virtual" if isVirtualGroup else str(featureGroupId)
        group = groupsByFeatureId.setdefault(
            groupKey,
            {
                "rows": [],
                "baseline_total": 0.0,
                "development_current_total": 0.0,
                "bug_current_total": 0.0,
                "risk_development_current_total": 0.0,
                "risk_bug_current_total": 0.0,
                "is_ready": False,
                "status_known": False,
            },
        )
        group["rows"].append(issue)

        if not isVirtualGroup and bool(issue.get("is_feature_group_root")):
            group["is_ready"] = isBurndownReadyFeatureStatus(issue.get("status_name") or issue.get("feature_group_status_name"))
            group["status_known"] = True
            continue

        group["baseline_total"] = float(group["baseline_total"]) + float(issue.get("baseline_estimate_hours") or 0)
        trackerName = normalizeBurndownText(issue.get("tracker_name"))
        if trackerName in {"разработка", "процессы разработки"}:
            group["development_current_total"] = float(group["development_current_total"]) + float(issue.get("volume_hours") or 0)
            group["risk_development_current_total"] = float(group["risk_development_current_total"]) + float(issue.get("risk_volume_hours") or 0)
        elif trackerName == "ошибка":
            group["bug_current_total"] = float(group["bug_current_total"]) + float(issue.get("volume_hours") or 0)
            group["risk_bug_current_total"] = float(group["risk_bug_current_total"]) + float(issue.get("risk_volume_hours") or 0)

        if not bool(group["status_known"]):
            group["is_ready"] = isBurndownReadyFeatureStatus(issue.get("feature_group_status_name"))

    for group in groupsByFeatureId.values():
        baselineTotal = float(group["baseline_total"])
        forecast = calculateBurndownFeatureForecastHours(
            baselineTotal,
            float(group["development_current_total"]),
            float(group["bug_current_total"]),
            p1Factor,
            p2Factor,
            bool(group["is_ready"]),
        )
        riskForecast = calculateBurndownFeatureForecastHours(
            baselineTotal,
            float(group["risk_development_current_total"]),
            float(group["risk_bug_current_total"]),
            p1Factor,
            p2Factor,
            bool(group["is_ready"]),
        )
        for issue in group["rows"]:
            issue["feature_forecast_hours"] = forecast
            issue["feature_risk_forecast_hours"] = riskForecast

    return issues


def enrichSnapshotPayloadWithFeatureForecasts(
    snapshotPayload: dict[str, object],
    fallbackProjectIdentifier: str = "",
) -> dict[str, object]:
    issues = snapshotPayload.get("issues")
    if not isinstance(issues, list) or not issues:
        return snapshotPayload

    snapshotRun = snapshotPayload.get("snapshot_run")
    snapshotRunMapping = snapshotRun if isinstance(snapshotRun, dict) else {}
    projectIdentifierRaw = str(snapshotRunMapping.get("project_identifier") or fallbackProjectIdentifier or "").strip()
    planningProjects = listPlanningProjectsByRedmineIdentifier(projectIdentifierRaw) if projectIdentifierRaw else []

    planningP1Values = [
        normalizePlanningPercentValue(project.get("p1"), 150.0)
        for project in planningProjects
        if project.get("p1") not in (None, "")
    ]
    planningP2Values = [
        normalizePlanningPercentValue(project.get("p2"), 150.0)
        for project in planningProjects
        if project.get("p2") not in (None, "")
    ]
    planningP1Unique = sorted({round(value, 6) for value in planningP1Values})
    planningP2Unique = sorted({round(value, 6) for value in planningP2Values})
    planningP1Percent = planningP1Unique[0] if len(planningP1Unique) == 1 else 150.0
    planningP2Percent = planningP2Unique[0] if len(planningP2Unique) == 1 else 150.0

    snapshotPayload["issues"] = applyFeatureForecastsToSnapshotIssues(
        [dict(issue) for issue in issues],
        planningP1Percent,
        planningP2Percent,
    )
    return snapshotPayload


def getSnapshotIssueSortBucketPy(issue: dict[str, object]) -> int:
    trackerName = normalizeBurndownText(issue.get("tracker_name"))
    if trackerName == "разработка":
        return 1
    if trackerName == "процессы разработки":
        return 2
    if trackerName == "ошибка":
        return 3
    return 4


def compareSnapshotIssuesForTreePy(left: dict[str, object], right: dict[str, object]) -> int:
    bucketDiff = getSnapshotIssueSortBucketPy(left) - getSnapshotIssueSortBucketPy(right)
    if bucketDiff != 0:
        return bucketDiff
    return int(left.get("issue_redmine_id") or 0) - int(right.get("issue_redmine_id") or 0)


def buildSnapshotTreeOrderPy(groupIssues: list[dict[str, object]]) -> list[dict[str, object]]:
    issues = list(groupIssues or [])
    issueById = {
        str(issue.get("issue_redmine_id") or ""): issue
        for issue in issues
        if issue.get("issue_redmine_id") not in (None, "")
    }
    childrenByParentId: dict[str, list[dict[str, object]]] = {}
    roots: list[dict[str, object]] = []

    for issue in issues:
        parentId = issue.get("parent_issue_redmine_id")
        parentKey = "" if parentId is None else str(parentId)
        if parentKey and parentKey in issueById:
            childrenByParentId.setdefault(parentKey, []).append(issue)
        else:
            roots.append(issue)

    sortKey = cmp_to_key(compareSnapshotIssuesForTreePy)
    roots.sort(key=sortKey)
    for children in childrenByParentId.values():
        children.sort(key=sortKey)

    ordered: list[dict[str, object]] = []
    visited: set[str] = set()

    def visit(issue: dict[str, object], depth: int) -> None:
        issueKey = str(issue.get("issue_redmine_id") or "")
        if not issueKey or issueKey in visited:
            return
        visited.add(issueKey)
        ordered.append({**issue, "__treeDepth": depth})
        for child in childrenByParentId.get(issueKey, []):
            visit(child, depth + 1)

    for root in roots:
        visit(root, 0)

    for issue in sorted(issues, key=sortKey):
        visit(issue, 0)

    return ordered


def buildPlanningProjectsPanelCss() -> str:
    return """
    .planning-projects-panel {
      margin: -2px 0 18px;
      padding: 14px 16px 16px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #ffffff;
      box-shadow: var(--shadow-soft);
    }

    .planning-projects-title {
      margin: 0 0 12px;
      font-size: 1rem;
      color: var(--text);
    }

    .planning-projects-title a {
      color: inherit;
      text-decoration: none;
      border-bottom: 1px dashed rgba(55, 93, 119, 0.55);
    }

    .planning-projects-title a:hover {
      border-bottom-style: solid;
    }

    .planning-projects-table-wrap {
      overflow-x: auto;
    }

    .planning-projects-table {
      width: 100%;
      border-collapse: collapse;
      font-size: 0.94rem;
    }

    .planning-projects-table th,
    .planning-projects-table td {
      padding: 9px 10px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: middle;
      white-space: nowrap;
    }

    .planning-projects-table th:first-child,
    .planning-projects-table td:first-child {
      white-space: normal;
      min-width: 260px;
    }

    .planning-projects-table th {
      color: #426179;
      background: #eef6f7;
      font-size: 0.8rem;
      text-transform: uppercase;
      line-height: 1.25;
    }

    .planning-projects-table tbody tr:last-child td {
      border-bottom: 0;
    }

    .planning-projects-total-row td {
      font-weight: 700;
      background: #f8fbfd;
      border-top: 2px solid var(--line);
    }

    .planning-projects-empty {
      color: var(--muted);
      line-height: 1.5;
    }
    """


def buildPlanningProjectsPanelHtml(
    projectIdentifierRaw: str,
    projectNameRaw: str,
    planningProjects: list[dict[str, object]],
    reportYear: int | None = None,
) -> str:
    def formatPlanningMetric(value: object) -> str:
        if value in (None, ""):
            return "—"
        try:
            numericValue = float(value)
        except (TypeError, ValueError):
            return str(value)
        return formatPageHours(numericValue)

    def formatPlanningPercent(value: object) -> str:
        if value in (None, ""):
            return "—"
        normalizedValue = normalizePlanningPercentValue(value, 150.0)
        return formatPageHours(normalizedValue)

    def resolvePlanningProjectReportYearHours(project: dict[str, object]) -> float | None:
        if reportYear is None:
            return None
        for suffix in ("1", "2", "3"):
            yearValue = project.get(f"year_{suffix}")
            hoursValue = project.get(f"hours_{suffix}")
            if yearValue in (None, ""):
                continue
            try:
                normalizedYear = int(yearValue)
            except (TypeError, ValueError):
                continue
            if normalizedYear == reportYear:
                try:
                    return float(hoursValue) if hoursValue not in (None, "") else None
                except (TypeError, ValueError):
                    return None
        return None

    totalPlanningBaseline = sum(float(project.get("baseline_estimate_hours") or 0) for project in planningProjects)
    totalPlanningDevelopmentHours = sum(float(project.get("development_hours") or 0) for project in planningProjects)
    planningReportYearValues = [resolvePlanningProjectReportYearHours(project) for project in planningProjects]
    planningReportYearHasValues = any(value not in (None, "") for value in planningReportYearValues)
    totalPlanningReportYearHours = (
        sum(float(value or 0) for value in planningReportYearValues)
        if planningReportYearHasValues
        else None
    )

    planningP1Values = [
        normalizePlanningPercentValue(project.get("p1"), 150.0)
        for project in planningProjects
        if project.get("p1") not in (None, "")
    ]
    planningP2Values = [
        normalizePlanningPercentValue(project.get("p2"), 150.0)
        for project in planningProjects
        if project.get("p2") not in (None, "")
    ]
    planningP1Unique = sorted({round(value, 6) for value in planningP1Values})
    planningP2Unique = sorted({round(value, 6) for value in planningP2Values})
    planningP1Percent = planningP1Unique[0] if len(planningP1Unique) == 1 else 150.0
    planningP2Percent = planningP2Unique[0] if len(planningP2Unique) == 1 else 150.0
    planningP1DefaultUsed = len(planningP1Unique) != 1
    planningP2DefaultUsed = len(planningP2Unique) != 1
    planningUseRiskPlan = resolveSnapshotUseRiskPlan(planningProjects)
    planningUseRiskPlanAny = any(bool(project.get("use_risk_plan")) for project in planningProjects)
    planningUseRiskPlanDefaultUsed = planningUseRiskPlanAny and not planningUseRiskPlan
    planningProjectsUrl = (
        f"/planning-projects?redmine_identifier={quote(projectIdentifierRaw)}&project_name={quote(projectNameRaw)}&open_mode=auto"
        if projectIdentifierRaw
        else "/planning-projects"
    )
    planningProjectRowsHtmlParts: list[str] = []
    for project in planningProjects:
        reportYearHours = resolvePlanningProjectReportYearHours(project)
        reportYearCellHtml = (
            f'<td>{escape(formatPlanningMetric(reportYearHours))}</td>'
            if reportYear is not None
            else ""
        )
        planningProjectRowsHtmlParts.append(
            "<tr>"
            f'<td>{escape(str(project.get("customer") or "—"))} - {escape(str(project.get("project_name") or "Без названия"))}</td>'
            f'<td>{escape(formatPlanningMetric(project.get("baseline_estimate_hours")))}</td>'
            f'<td>{escape(formatPlanningMetric(project.get("development_hours")))}</td>'
            f"{reportYearCellHtml}"
            f'<td>{escape(formatPlanningPercent(project.get("p1")))}</td>'
            f'<td>{escape(formatPlanningPercent(project.get("p2")))}</td>'
            f'<td>{"Да" if bool(project.get("use_risk_plan")) else "Нет"}</td>'
            "</tr>"
        )
    planningProjectRowsHtml = "".join(planningProjectRowsHtmlParts)
    planningP1SummaryText = f"{formatPageHours(planningP1Percent)}{' (по умолч.)' if planningP1DefaultUsed else ''}"
    planningP2SummaryText = f"{formatPageHours(planningP2Percent)}{' (по умолч.)' if planningP2DefaultUsed else ''}"
    planningUseRiskPlanSummaryText = (
        "Да"
        if planningUseRiskPlan
        else "Нет (по умолч.)"
        if planningUseRiskPlanDefaultUsed
        else "Нет"
    )
    planningProjectTotalsRowHtml = (
        "".join(
            [
                '<tr class="planning-projects-total-row">',
                "<td>Итого</td>",
                f"<td>{escape(formatPlanningMetric(totalPlanningBaseline))}</td>",
                f"<td>{escape(formatPlanningMetric(totalPlanningDevelopmentHours))}</td>",
                *([f"<td>{escape(formatPlanningMetric(totalPlanningReportYearHours))}</td>"] if reportYear is not None else []),
                f"<td>{escape(planningP1SummaryText)}</td>",
                f"<td>{escape(planningP2SummaryText)}</td>",
                f"<td>{escape(planningUseRiskPlanSummaryText)}</td>",
                "</tr>",
            ]
        )
        if planningProjects
        else ""
    )
    planningProjectsTableHeader = (
        "<tr>"
        "<th>Имя</th>"
        "<th>Базовая оценка</th>"
        "<th>Лимит разработки с багами</th>"
        + ("<th>Лимит разработки на год</th>" if reportYear is not None else "")
        + "<th>P1 = факт / база, %</th>"
        + "<th>P2 = факт с багами / факт, %</th>"
        + "<th>Использовать План с рисками</th>"
        + "</tr>"
    )
    return f"""
    <section class="planning-projects-panel">
      <h2 class="planning-projects-title">Параметры <a href="{escape(planningProjectsUrl)}">проектов</a></h2>
      {
        f'<div class="planning-projects-table-wrap"><table class="planning-projects-table"><thead>{planningProjectsTableHeader}</thead><tbody>'
        + planningProjectRowsHtml
        + planningProjectTotalsRowHtml
        + '</tbody></table></div>'
        if planningProjectRowsHtml
        else '<div class="planning-projects-empty">Для этого идентификатора в Планировании проектов пока нет записей.</div>'
      }
    </section>
    """


def buildBurndownDateLabels(dateFrom: date, dateTo: date) -> list[str]:
    currentDate = dateFrom
    lastDate = dateTo
    labels: list[str] = []

    while currentDate <= lastDate:
        labels.append(currentDate.isoformat())
        currentDate += timedelta(days=1)

    return labels


def addCalendarMonths(baseDate: date, monthsDelta: int) -> date:
    monthIndex = (baseDate.month - 1) + monthsDelta
    year = baseDate.year + monthIndex // 12
    month = monthIndex % 12 + 1
    if month == 12:
        monthLastDay = 31
    else:
        monthLastDay = (date(year, month + 1, 1) - timedelta(days=1)).day
    return date(year, month, min(baseDate.day, monthLastDay))


def normalizeDashboardDate(rawValue: str | None, fallbackDate: date) -> date:
    normalized = str(rawValue or "").strip()
    if not normalized:
        return fallbackDate
    try:
        return date.fromisoformat(normalized)
    except ValueError:
        return fallbackDate


def serializeDashboardProject(project: dict[str, object]) -> dict[str, object]:
    return {
        "redmine_id": int(project.get("redmine_id") or 0),
        "name": str(project.get("name") or "—"),
        "identifier": str(project.get("identifier") or ""),
        "is_enabled": bool(project.get("is_enabled")),
        "is_disabled": bool(project.get("is_disabled")),
    }


def resolveDashboardDefaultProjectIds(
    widget: dict[str, object],
    projects: list[dict[str, object]],
) -> list[int]:
    explicitIds = widget.get("project_redmine_ids")
    if isinstance(explicitIds, list):
        resolvedExplicitIds = []
        knownIds = {int(project.get("redmine_id") or 0) for project in projects}
        for value in explicitIds:
            try:
                projectId = int(value)
            except (TypeError, ValueError):
                continue
            if projectId in knownIds:
                resolvedExplicitIds.append(projectId)
        if resolvedExplicitIds:
            return resolvedExplicitIds

    candidates = [
        project
        for project in projects
        if int(project.get("redmine_id") or 0) and bool(project.get("is_enabled"))
    ] or [project for project in projects if int(project.get("redmine_id") or 0)]
    if not candidates:
        return []

    try:
        offset = int(widget.get("default_project_offset") or 0)
    except (TypeError, ValueError):
        offset = 0
    offset = max(0, offset)
    selectedProject = candidates[offset] if offset < len(candidates) else candidates[0]
    return [int(selectedProject.get("redmine_id") or 0)]


def buildDashboardProjectSelectionRows(projects: list[dict[str, object]]) -> list[dict[str, object]]:
    try:
        planningProjects = listPlanningProjects(includeClosed=True)
    except Exception:
        planningProjects = []

    planningByIdentifier: dict[str, list[dict[str, object]]] = {}
    for planningProject in planningProjects:
        identifier = str(planningProject.get("redmine_identifier") or "").strip().lower()
        if not identifier:
            continue
        planningByIdentifier.setdefault(identifier, []).append(planningProject)

    rows: list[dict[str, object]] = []
    for project in projects:
        try:
            redmineId = int(project.get("redmine_id") or 0)
        except (TypeError, ValueError):
            redmineId = 0
        if not redmineId:
            continue

        identifier = str(project.get("identifier") or "").strip()
        redmineName = str(project.get("name") or "—")
        planningRows = planningByIdentifier.get(identifier.lower(), []) if identifier else []
        if not planningRows:
            rows.append(
                {
                    "redmine_id": redmineId,
                    "redmine_identifier": identifier,
                    "direction": "",
                    "customer": "",
                    "project_name": redmineName,
                    "pm_name": "",
                    "is_closed": None,
                    "is_enabled": bool(project.get("is_enabled")),
                }
            )
            continue

        for planningProject in planningRows:
            rows.append(
                {
                    "redmine_id": redmineId,
                    "redmine_identifier": identifier,
                    "direction": planningProject.get("direction") or "",
                    "customer": planningProject.get("customer") or "",
                    "project_name": planningProject.get("project_name") or redmineName,
                    "pm_name": planningProject.get("pm_name") or "",
                    "is_closed": bool(planningProject.get("is_closed")),
                    "is_enabled": bool(project.get("is_enabled")),
                }
            )

    return rows


def buildDashboardProjectStatePayload(
    projectRedmineIds: list[int],
    startDateValue: str | None = None,
    endDateValue: str | None = None,
    p1Value: str | None = None,
    p2Value: str | None = None,
    useRiskPlan: bool | None = None,
) -> dict[str, object]:
    storedProjects = listStoredProjects()
    projectsById = {
        int(project.get("redmine_id") or 0): project
        for project in storedProjects
        if int(project.get("redmine_id") or 0)
    }
    selectedIds: list[int] = []
    for value in projectRedmineIds:
        try:
            projectId = int(value)
        except (TypeError, ValueError):
            continue
        if projectId in projectsById and projectId not in selectedIds:
            selectedIds.append(projectId)

    selectedProjects = [projectsById[projectId] for projectId in selectedIds]
    planningProjects: list[dict[str, object]] = []
    for project in selectedProjects:
        projectIdentifier = str(project.get("identifier") or "").strip()
        projectPlanningRows = listPlanningProjectsByRedmineIdentifier(projectIdentifier) if projectIdentifier else []
        for planningProject in projectPlanningRows:
            planningProjects.append(
                {
                    **planningProject,
                    "redmine_project_id": int(project.get("redmine_id") or 0),
                    "redmine_project_name": str(project.get("name") or "—"),
                    "redmine_identifier": projectIdentifier,
                }
            )

    planningStartDates: list[date] = []
    for project in planningProjects:
        rawStartDate = str(project.get("start_date") or "").strip()
        if not rawStartDate:
            continue
        try:
            planningStartDates.append(date.fromisoformat(rawStartDate))
        except ValueError:
            continue

    todayLocal = datetime.now().date()
    defaultStartDate = min(planningStartDates) if planningStartDates else addCalendarMonths(todayLocal, -1)
    defaultEndDate = addCalendarMonths(todayLocal, 1)
    if defaultStartDate > defaultEndDate:
        defaultStartDate = defaultEndDate

    chartStartDate = normalizeDashboardDate(startDateValue, defaultStartDate)
    chartEndDate = normalizeDashboardDate(endDateValue, defaultEndDate)
    if chartStartDate > chartEndDate:
        chartStartDate, chartEndDate = chartEndDate, chartStartDate
    if (chartEndDate - chartStartDate).days > DASHBOARD_WIDGET_MAX_INTERVAL_DAYS:
        chartStartDate = chartEndDate - timedelta(days=DASHBOARD_WIDGET_MAX_INTERVAL_DAYS)

    planningP1Values = [
        normalizePlanningPercentValue(project.get("p1"), 150.0)
        for project in planningProjects
        if project.get("p1") not in (None, "")
    ]
    planningP2Values = [
        normalizePlanningPercentValue(project.get("p2"), 150.0)
        for project in planningProjects
        if project.get("p2") not in (None, "")
    ]
    planningP1Unique = sorted({round(value, 6) for value in planningP1Values})
    planningP2Unique = sorted({round(value, 6) for value in planningP2Values})
    planningP1Mixed = len(planningP1Unique) > 1
    planningP2Mixed = len(planningP2Unique) > 1
    planningP1Percent = planningP1Unique[0] if len(planningP1Unique) == 1 else 150.0
    planningP2Percent = planningP2Unique[0] if len(planningP2Unique) == 1 else 150.0
    selectedP1Percent = normalizePlanningPercentValue(p1Value, planningP1Percent) if str(p1Value or "").strip() else planningP1Percent
    selectedP2Percent = normalizePlanningPercentValue(p2Value, planningP2Percent) if str(p2Value or "").strip() else planningP2Percent
    planningUseRiskPlan = resolveSnapshotUseRiskPlan(planningProjects)
    planningUseRiskPlanAny = any(bool(project.get("use_risk_plan")) for project in planningProjects)
    selectedUseRiskPlan = planningUseRiskPlan if useRiskPlan is None else bool(useRiskPlan)

    chartSeeds: list[dict[str, object]] = []
    for project in selectedProjects:
        projectId = int(project.get("redmine_id") or 0)
        if not projectId:
            continue
        burndownPayload = getSnapshotRunsWithIssuesForProjectDateRange(
            projectId,
            chartStartDate.isoformat(),
            chartEndDate.isoformat(),
        )
        for seed in buildBurndownChartSeeds(list(burndownPayload.get("snapshot_runs") or [])):
            chartSeeds.append(
                {
                    **seed,
                    "project_redmine_id": projectId,
                    "project_name": str(project.get("name") or "—"),
                    "project_identifier": str(project.get("identifier") or ""),
                }
            )

    snapshotDates = [str(seed.get("date") or "") for seed in chartSeeds if str(seed.get("date") or "")]
    latestSnapshotDate = max(snapshotDates) if snapshotDates else ""
    weeklyDeveloperLoad = buildDashboardWeeklyDeveloperLoad(selectedIds, latestSnapshotDate or chartEndDate.isoformat())

    planningProjectRows: list[dict[str, object]] = []
    for project in planningProjects:
        planningProjectRows.append(
            {
                "id": project.get("id"),
                "name": f"{project.get('customer') or '—'} - {project.get('project_name') or 'Без названия'}",
                "redmine_project_name": project.get("redmine_project_name") or "—",
                "redmine_identifier": project.get("redmine_identifier") or "",
                "baseline_estimate_hours": float(project.get("baseline_estimate_hours") or 0),
                "development_hours": float(project.get("development_hours") or 0),
                "p1_percent": normalizePlanningPercentValue(project.get("p1"), 150.0) if project.get("p1") not in (None, "") else None,
                "p2_percent": normalizePlanningPercentValue(project.get("p2"), 150.0) if project.get("p2") not in (None, "") else None,
                "use_risk_plan": bool(project.get("use_risk_plan")),
            }
        )

    totalPlanningBaseline = sum(float(project.get("baseline_estimate_hours") or 0) for project in planningProjects)
    totalPlanningDevelopmentHours = sum(float(project.get("development_hours") or 0) for project in planningProjects)
    return {
        "selected_project_ids": selectedIds,
        "projects": [serializeDashboardProject(project) for project in selectedProjects],
        "interval": {
            "start_date": chartStartDate.isoformat(),
            "end_date": chartEndDate.isoformat(),
            "default_start_date": defaultStartDate.isoformat(),
            "default_end_date": defaultEndDate.isoformat(),
        },
        "planning": {
            "p1_percent": selectedP1Percent,
            "p2_percent": selectedP2Percent,
            "p1_default_percent": planningP1Percent,
            "p2_default_percent": planningP2Percent,
            "p1_mixed": planningP1Mixed,
            "p2_mixed": planningP2Mixed,
            "p1_default_used": len(planningP1Unique) != 1,
            "p2_default_used": len(planningP2Unique) != 1,
            "use_risk_plan": selectedUseRiskPlan,
            "use_risk_plan_default": planningUseRiskPlan,
            "use_risk_plan_default_used": planningUseRiskPlanAny and not planningUseRiskPlan,
            "development_hours_total": totalPlanningDevelopmentHours,
        },
        "planning_projects": planningProjectRows,
        "planning_totals": {
            "baseline_estimate_hours": totalPlanningBaseline,
            "development_hours": totalPlanningDevelopmentHours,
            "p1_percent": planningP1Percent,
            "p2_percent": planningP2Percent,
            "p1_default_used": len(planningP1Unique) != 1,
            "p2_default_used": len(planningP2Unique) != 1,
            "use_risk_plan": planningUseRiskPlan,
            "use_risk_plan_default_used": planningUseRiskPlanAny and not planningUseRiskPlan,
        },
        "chart_date_labels": buildBurndownDateLabels(chartStartDate, chartEndDate),
        "snapshot_seeds": chartSeeds,
        "snapshot_count": len(chartSeeds),
        "latest_snapshot_date": latestSnapshotDate,
        "weekly_developer_load": weeklyDeveloperLoad,
    }


def buildDashboardPage(login: str) -> str:
    dashboardConfig = _getDashboardConfig(login)
    if not dashboardConfig:
        raise HTTPException(status_code=404, detail="Dashboard is not configured")

    storedProjects = listStoredProjects()
    projectOptions = [serializeDashboardProject(project) for project in storedProjects]
    projectSelectionRows = buildDashboardProjectSelectionRows(storedProjects)
    userRow = getUserByLogin(login) or {}
    dashboardSettings = _parseDashboardSettings(userRow.get("dashboard_settings"))
    dashboardWidgetSettings = dashboardSettings.get("widgets") if isinstance(dashboardSettings.get("widgets"), dict) else {}
    widgets = []
    for index, widget in enumerate(dashboardConfig.get("widgets") or []):
        if not isinstance(widget, dict):
            continue
        widgetId = str(widget.get("id") or f"widget-{index + 1}")
        widgetSettings = dashboardWidgetSettings.get(widgetId) if isinstance(dashboardWidgetSettings, dict) else {}
        widgetSettings = widgetSettings if isinstance(widgetSettings, dict) else {}
        savedProjectIds = widgetSettings.get("selected_project_ids")
        defaultProjectIds = (
            [int(value) for value in savedProjectIds if str(value).strip().isdigit()]
            if isinstance(savedProjectIds, list) and savedProjectIds
            else resolveDashboardDefaultProjectIds(widget, storedProjects)
        )
        widgets.append(
            {
                "id": widgetId,
                "type": str(widget.get("type") or "project_state"),
                "title": str(widgetSettings.get("title") or widget.get("title") or "Состояние проекта"),
                "default_project_ids": defaultProjectIds,
                "settings": widgetSettings,
            }
        )

    dashboardBootstrapJson = json.dumps(
        {
            "login": login,
            "title": str(dashboardConfig.get("title") or "Dashboard"),
            "projects": projectOptions,
            "project_rows": projectSelectionRows,
            "widgets": widgets,
            "settings": dashboardSettings,
        },
        ensure_ascii=False,
    )
    html = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Dashboard</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <script src="/static/vendor/chart.umd.min.js"></script>
  <style>
__LOCAL_GOLOS_FONT_CSS__
    :root {
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --panel-soft: #f5fafb;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue: #375d77;
      --yellow: #ffc600;
      --cyan: #52cee6;
      --orange: #ff6c0e;
      --shadow: 0 14px 32px rgba(22, 50, 74, 0.08);
      --dashboard-table-height: 300px;
      --dashboard-action-row-height: 46px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: linear-gradient(180deg, #ffffff 0%, #f6fafc 100%);
      color: var(--text);
    }
    main {
      width: 100%;
      max-width: none;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }
    .brand {
      display: inline-flex;
      width: 220px;
      min-height: 70px;
      align-items: center;
      margin-bottom: 12px;
    }
    .brand img { width: 100%; height: auto; display: block; }
    h1 {
      margin: 4px 0 8px;
      font-size: clamp(1.85rem, 4vw, 2.65rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }
    .lead {
      margin: 0 0 20px;
      color: var(--muted);
      line-height: 1.55;
    }
    .dashboard-grid {
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      gap: 18px;
      align-items: start;
    }
    .widget {
      grid-column: span 1;
      border: 1px solid var(--line);
      border-radius: 12px;
      background: var(--panel);
      box-shadow: var(--shadow);
      overflow: hidden;
    }
    .widget.is-panel-open {
      grid-column: 1 / -1;
      display: grid;
      grid-template-columns: repeat(2, minmax(0, 1fr));
      align-items: start;
    }
    .widget-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      padding: 16px 18px;
      border-bottom: 1px solid var(--line);
      background: #f8fbfd;
    }
    .widget.is-panel-open .widget-head,
    .widget.is-panel-open .widget-panel {
      grid-column: 1 / -1;
    }
    .widget.is-panel-open .widget-body {
      grid-column: span 1;
      border-right: 1px solid var(--line);
    }
    .widget-title {
      margin: 0;
      font-size: 1.25rem;
    }
    .widget-head-actions {
      display: flex;
      align-items: center;
      gap: 10px;
      flex-wrap: wrap;
      justify-content: flex-end;
    }
    .widget-name-label {
      grid-column: 1 / -1;
      margin-bottom: 2px;
    }
    .widget-title-input {
      max-width: 520px;
    }
    .header-load-widget-button,
    .toggle-panel-button,
    .show-widget-button,
    .display-widget-button,
    .small-action-button {
      min-height: 40px;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 8px 12px;
      font: inherit;
      font-weight: 700;
      color: var(--text);
      background: #eef2f5;
      cursor: pointer;
    }
    .header-load-widget-button { background: var(--blue); color: #ffffff; border-color: var(--blue); }
    .show-widget-button { background: var(--blue); color: #ffffff; border-color: var(--blue); }
    .display-widget-button { background: #eef2f5; color: var(--text); border-color: var(--line); }
    .show-widget-button,
    .display-widget-button { white-space: nowrap; }
    .small-action-button { min-height: 34px; padding: 6px 10px; font-size: 0.92rem; }
    .widget-panel {
      display: grid;
      grid-template-columns: minmax(520px, 1.1fr) minmax(420px, 0.9fr);
      gap: 16px;
      padding: 16px 18px;
      border-bottom: 1px solid var(--line);
      background: #ffffff;
    }
    .widget-panel.is-collapsed { display: none; }
    .project-select-block,
    .parameters-block {
      display: flex;
      flex-direction: column;
      gap: 10px;
      min-width: 0;
    }
    .field-grid {
      display: grid;
      grid-column: 1 / -1;
      grid-template-columns: 180px 180px 190px 240px max-content;
      gap: 12px;
      align-items: end;
      overflow-x: auto;
      padding-bottom: 2px;
    }
    .field-actions-row {
      grid-column: 1 / -1;
      display: flex;
      gap: 12px;
      align-items: center;
      flex-wrap: wrap;
    }
    label {
      display: flex;
      flex-direction: column;
      gap: 6px;
      font-weight: 700;
      white-space: nowrap;
    }
    input,
    select {
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 9px 10px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }
    .project-select-actions {
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
      align-items: center;
      justify-content: space-between;
    }
    .project-select-actions-group {
      display: flex;
      gap: 8px;
      flex-wrap: wrap;
    }
    .selection-counter {
      color: var(--muted);
      font-size: 0.92rem;
      line-height: 1.35;
    }
    .checkbox-label {
      flex-direction: row;
      align-items: center;
      min-height: 40px;
    }
    .checkbox-label span {
      white-space: nowrap;
    }
    .checkbox-label.is-default-warning { color: #d9534f; }
    .parameters-title {
      margin: 0;
      font-size: 1rem;
    }
    .parameters-table-wrap {
      overflow: auto;
      border: 1px solid var(--line);
      border-radius: 8px;
      height: calc(var(--dashboard-table-height) + var(--dashboard-action-row-height));
      min-height: calc(var(--dashboard-table-height) + var(--dashboard-action-row-height));
      background: #ffffff;
    }
    .project-selection-table-wrap {
      overflow: auto;
      border: 1px solid var(--line);
      border-radius: 8px;
      height: var(--dashboard-table-height);
      min-height: var(--dashboard-table-height);
      background: #ffffff;
    }
    .parameters-table,
    .project-selection-table {
      width: 100%;
      min-width: 760px;
      border-collapse: collapse;
      font-size: 0.9rem;
    }
    .project-selection-table {
      min-width: 980px;
    }
    .parameters-table th,
    .parameters-table td,
    .project-selection-table th,
    .project-selection-table td {
      padding: 8px 9px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: middle;
      white-space: nowrap;
    }
    .parameters-table th,
    .project-selection-table th {
      position: sticky;
      top: 0;
      z-index: 3;
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.76rem;
      line-height: 1.25;
    }
    .project-selection-table .filter-row th {
      top: 36px;
      background: #f8fbfd;
      z-index: 2;
    }
    .project-selection-table input[type="text"],
    .project-selection-table select {
      width: 100%;
      min-width: 0;
      padding: 6px 7px;
      border-radius: 7px;
      font-size: 0.86rem;
    }
    .project-select-col {
      width: 44px;
      text-align: center !important;
    }
    .project-selection-checkbox {
      width: 18px;
      height: 18px;
      accent-color: var(--blue);
    }
    .project-disabled-row {
      color: #9aa8b5;
    }
    .parameters-table tbody tr:last-child td { border-bottom: 0; }
    .parameters-total-row td {
      background: #f8fbfd;
      font-weight: 700;
      border-top: 2px solid var(--line);
    }
    .widget-body {
      padding: 16px 18px 18px;
    }
    .widget-indicators {
      display: grid;
      grid-template-columns: 1fr;
      gap: 12px;
      margin-bottom: 12px;
      align-items: start;
    }
    .widget-card {
      border: 1px solid var(--line);
      border-radius: 10px;
      background: #ffffff;
      overflow: hidden;
    }
    .widget-card-title {
      margin: 0;
      padding: 9px 14px;
      background: #f8fbfd;
      border-bottom: 1px solid var(--line);
      color: var(--text);
      font-size: 0.95rem;
      font-weight: 700;
      overflow: visible;
    }
    .dashboard-metrics-table,
    .weekly-load-table {
      width: 100%;
      min-width: 620px;
      border-collapse: collapse;
      font-size: 0.88rem;
    }
    .weekly-load-table {
      width: 100%;
      min-width: 348px;
    }
    .dashboard-metrics-table th,
    .dashboard-metrics-table td,
    .weekly-load-table th,
    .weekly-load-table td {
      padding: 8px 9px;
      border-bottom: 1px solid var(--line);
      text-align: right;
      vertical-align: middle;
      white-space: nowrap;
    }
    .weekly-load-table th,
    .weekly-load-table td {
      padding: 7px 7px;
    }
    .dashboard-metrics-table th:first-child,
    .weekly-load-table th:first-child {
      text-align: left;
      color: var(--text);
      font-weight: 700;
    }
    .weekly-load-table th:first-child {
      position: sticky;
      left: 0;
      z-index: 2;
      width: 56px;
      min-width: 56px;
      max-width: 56px;
      background: #eef6f7;
    }
    .weekly-load-table th:not(:first-child),
    .weekly-load-table td:not(:first-child) {
      min-width: 58px;
    }
    .weekly-load-link {
      color: inherit;
      text-decoration: underline;
      text-decoration-style: dotted;
      text-decoration-color: rgba(55, 93, 119, 0.45);
      text-underline-offset: 4px;
    }
    .weekly-load-link:hover {
      color: #375d77;
      text-decoration-color: #375d77;
    }
    .weekly-load-table .is-weekly-column-hidden {
      visibility: hidden;
    }
    .weekly-load-table th.is-weekly-column-hidden {
      color: transparent;
      visibility: visible;
    }
    .dashboard-metrics-table thead th,
    .weekly-load-table th {
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.72rem;
      line-height: 1.2;
    }
    .weekly-load-table th {
      text-transform: none;
    }
    .dashboard-metrics-table tbody tr:last-child td,
    .dashboard-metrics-table tbody tr:last-child th,
    .weekly-load-table tr:last-child td,
    .weekly-load-table tr:last-child th {
      border-bottom: 0;
    }
    .weekly-block {
      display: grid;
      grid-template-columns: minmax(0, 1fr) max-content;
      column-gap: 36px;
      row-gap: 4px;
      padding: 10px;
      align-items: start;
    }
    .weekly-table-wrap {
      overflow-x: auto;
      width: 100%;
    }
    .dashboard-deadline-panel {
      display: flex;
      flex-direction: column;
      gap: 3px;
      justify-self: end;
      min-width: 0;
      font-size: 0.72rem;
      line-height: 1.2;
    }
    .dashboard-deadline-controls {
      display: flex;
      gap: 6px;
      align-items: center;
      flex-wrap: nowrap;
    }
    .dashboard-developer-label {
      flex-direction: row;
      align-items: center;
      gap: 6px;
      white-space: nowrap;
    }
    .dashboard-developer-label input {
      width: 41px;
      padding: 6px 7px;
      font-size: 0.72rem;
    }
    .calculate-deadline-button {
      min-height: 30px;
      width: 132px;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 6px 6px;
      font: inherit;
      font-size: 0.72rem;
      font-weight: 700;
      color: var(--text);
      background: #eef2f5;
      cursor: pointer;
      white-space: nowrap;
    }
    .deadline-result {
      min-height: 0;
      color: var(--blue);
      font-size: 0.72rem;
      font-weight: 700;
      line-height: 1.15;
      white-space: nowrap;
    }
    .deadline-result.is-out-of-year {
      color: #d9534f;
    }
    .summary-legend {
      margin: 0;
      color: var(--muted);
      font-size: 0.72rem;
      line-height: 1.4;
    }
    .weekly-block .summary-legend {
      grid-column: 1 / -1;
      width: 100%;
      margin-top: 0;
    }
    .chart-status {
      min-height: 24px;
      color: var(--muted);
      line-height: 1.45;
      margin-bottom: 10px;
    }
    .chart-wrap {
      position: relative;
      min-height: 322px;
    }
    .empty-state {
      display: none;
      padding: 22px;
      border: 1px dashed var(--line);
      border-radius: 10px;
      background: var(--panel-soft);
      color: var(--muted);
      line-height: 1.55;
    }
    .loading-overlay {
      position: absolute;
      inset: 0;
      display: none;
      align-items: center;
      justify-content: center;
      gap: 12px;
      background: rgba(255, 255, 255, 0.72);
      z-index: 5;
    }
    .loading-overlay.is-visible { display: flex; }
    .spinner {
      width: 34px;
      height: 34px;
      border-radius: 50%;
      border: 4px solid rgba(55, 93, 119, 0.18);
      border-top-color: var(--cyan);
      animation: spin 0.8s linear infinite;
    }
    @keyframes spin { to { transform: rotate(360deg); } }
    @media (max-width: 1100px) {
      .dashboard-grid { grid-template-columns: 1fr; }
      .widget,
      .widget.is-panel-open { grid-column: 1 / -1; }
      .widget.is-panel-open { grid-template-columns: 1fr; }
      .widget.is-panel-open .widget-body { border-right: 0; }
      .widget-panel { grid-template-columns: 1fr; }
      .field-grid { grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); }
      .widget-indicators { grid-template-columns: 1fr; }
    }
    @media (max-width: 680px) {
      main { padding: 18px 12px 36px; }
      .field-grid { grid-template-columns: 1fr; }
      .weekly-block { grid-template-columns: 1fr; }
      .chart-wrap { min-height: 270px; }
    }
  </style>
</head>
<body>
  <main>
    <a class="brand" href="/" aria-label="На главную">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Dashboard</h1>
    <p class="lead">Пользователь: <strong id="dashboardLogin"></strong>. На странице можно разместить несколько виджетов и настраивать каждый независимо.</p>
    <div class="dashboard-grid" id="dashboardGrid"></div>
  </main>
  <script>
    const dashboardBootstrap = __DASHBOARD_BOOTSTRAP__;
    const dashboardLogin = document.getElementById("dashboardLogin");
    const dashboardGrid = document.getElementById("dashboardGrid");
    const widgetStates = new Map();
    let dashboardAutoLoadQueue = Promise.resolve();
    dashboardLogin.textContent = dashboardBootstrap.login || "";

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }

    function formatHours(value) {
      const numericValue = Number(value || 0);
      if (!Number.isFinite(numericValue)) {
        return "—";
      }
      return numericValue.toLocaleString("ru-RU", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
    }

    function formatOptionalHours(value) {
      return value === null || value === undefined || value === "" ? "—" : formatHours(value);
    }

    function formatInputNumber(value) {
      return Number(value || 0).toLocaleString("ru-RU", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
    }

    function formatDateLabel(value) {
      const parts = String(value || "").split("-");
      return parts.length === 3 ? `${parts[2]}.${parts[1]}.${parts[0]}` : String(value || "");
    }

    function parsePercentValue(rawValue, fallbackPercent) {
      const normalized = String(rawValue ?? "").trim().replace(",", ".");
      const parsed = Number.parseFloat(normalized);
      if (!Number.isFinite(parsed)) {
        return fallbackPercent;
      }
      return Math.abs(parsed) <= 10 ? parsed * 100 : parsed;
    }

    function parseDashboardNumber(rawValue) {
      const normalized = String(rawValue ?? "").trim().replace(/\s/g, "").replace(",", ".");
      const parsed = Number.parseFloat(normalized);
      return Number.isFinite(parsed) ? parsed : 0;
    }

    function formatDeveloperCount(value) {
      const numericValue = Number(value || 0);
      if (!Number.isFinite(numericValue)) {
        return "";
      }
      return numericValue.toLocaleString("ru-RU", { minimumFractionDigits: 1, maximumFractionDigits: 2 });
    }

    function parseLocalDate(value) {
      const match = String(value || "").match(/^(\d{4})-(\d{2})-(\d{2})$/);
      if (!match) {
        return null;
      }
      return new Date(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
    }

    function formatDisplayDate(dateValue) {
      if (!(dateValue instanceof Date) || Number.isNaN(dateValue.getTime())) {
        return "—";
      }
      const day = String(dateValue.getDate()).padStart(2, "0");
      const month = String(dateValue.getMonth() + 1).padStart(2, "0");
      return `${day}.${month}.${dateValue.getFullYear()}`;
    }

    function addWorkingDays(startDateValue, workingDays) {
      const startDate = parseLocalDate(startDateValue);
      if (!startDate) {
        return null;
      }
      let remainingDays = Math.max(0, Math.ceil(Number(workingDays) || 0));
      const resultDate = new Date(startDate.getFullYear(), startDate.getMonth(), startDate.getDate());
      while (remainingDays > 0) {
        resultDate.setDate(resultDate.getDate() + 1);
        const day = resultDate.getDay();
        if (day !== 0 && day !== 6) {
          remainingDays -= 1;
        }
      }
      return resultDate;
    }

    function calculateFeatureForecast(baselineTotal, developmentVolume, bugVolume, p1Factor, p2Factor, isReady) {
      const currentTotal = developmentVolume + bugVolume;
      if (isReady) {
        return currentTotal;
      }
      const forecastFloor = baselineTotal * p1Factor * p2Factor;
      const bugForecastFloor = baselineTotal * p1Factor * (p2Factor - 1);
      return Math.max(developmentVolume + Math.max(bugVolume, bugForecastFloor), forecastFloor);
    }

    function computeSnapshotMetrics(snapshot, p1Factor, p2Factor, useRiskPlan) {
      const groups = Array.isArray(snapshot?.groups) ? snapshot.groups : [];
      let forecast = 0;
      let currentDevelopment = 0;
      let currentBugs = 0;
      let remainingDevelopment = 0;
      let remainingBugs = 0;

      for (const group of groups) {
        const baselineTotal = Number(group?.baseline_total || 0);
        const developmentVolume = Number(useRiskPlan ? (group?.development_volume_risk || 0) : (group?.development_volume || 0));
        const bugVolume = Number(useRiskPlan ? (group?.bug_volume_risk || 0) : (group?.bug_volume || 0));
        const developmentRemaining = Number(useRiskPlan ? (group?.development_remaining_risk || 0) : (group?.development_remaining || 0));
        const bugRemaining = Number(useRiskPlan ? (group?.bug_remaining_risk || 0) : (group?.bug_remaining || 0));
        const groupForecast = calculateFeatureForecast(baselineTotal, developmentVolume, bugVolume, p1Factor, p2Factor, Boolean(group?.is_ready));
        forecast += groupForecast;
        currentDevelopment += developmentVolume;
        currentBugs += bugVolume;
        remainingDevelopment += developmentRemaining;
        remainingBugs += bugRemaining;
      }

      return {
        budget: Number(snapshot?.budget_baseline_total || 0) * p1Factor * p2Factor,
        forecast,
        currentDevelopment,
        currentBugs,
        currentTotal: currentDevelopment + currentBugs,
        remainingDevelopment,
        remainingBugs,
        remainingTotal: remainingDevelopment + remainingBugs,
      };
    }

    const projectSelectionColumnKeys = [
      "redmine_identifier",
      "direction",
      "customer",
      "project_name",
      "pm_name",
      "is_closed",
    ];

    const projectSelectionRows = Array.isArray(dashboardBootstrap.project_rows)
      ? dashboardBootstrap.project_rows
      : [];

    function formatBooleanText(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      return value ? "Да" : "Нет";
    }

    function getProjectRowValue(row, key) {
      if (key === "is_closed") {
        return formatBooleanText(row?.is_closed);
      }
      return String(row?.[key] ?? "").trim() || "—";
    }

    function normalizeFilterText(value) {
      return String(value ?? "").trim().toLowerCase();
    }

    function buildProjectSelectionFilterCells() {
      return `
        <th></th>
        <th><input class="project-filter-input" data-filter-key="redmine_identifier" type="text"></th>
        <th><input class="project-filter-input" data-filter-key="direction" type="text"></th>
        <th><input class="project-filter-input" data-filter-key="customer" type="text"></th>
        <th><input class="project-filter-input" data-filter-key="project_name" type="text"></th>
        <th><input class="project-filter-input" data-filter-key="pm_name" type="text"></th>
        <th><select class="project-filter-input" data-filter-key="is_closed"><option value=""></option><option value="Да">Да</option><option value="Нет">Нет</option><option value="—">—</option></select></th>
      `;
    }

    function buildProjectSelectionTable() {
      return `
        <div class="project-selection-table-wrap">
          <table class="project-selection-table">
            <thead>
              <tr>
                <th class="project-select-col">Выбор</th>
                <th>Идентификатор в Redmine</th>
                <th>Направление</th>
                <th>Заказчик</th>
                <th>Название проекта</th>
                <th>ПМ</th>
                <th>Проект закрыт</th>
              </tr>
              <tr class="filter-row">${buildProjectSelectionFilterCells()}</tr>
            </thead>
            <tbody class="project-selection-table-body"></tbody>
          </table>
        </div>
      `;
    }

    function buildWidgetHtml(widget) {
      const widgetTitle = String(widget?.settings?.title || widget?.title || "Состояние проекта");
      return `
        <section class="widget project-state-widget" data-widget-id="${escapeHtml(widget.id)}">
          <div class="widget-head">
            <h2 class="widget-title">${escapeHtml(widgetTitle)}</h2>
            <div class="widget-head-actions">
              <button type="button" class="header-load-widget-button">Показать</button>
              <button type="button" class="toggle-panel-button">Панель настройки</button>
            </div>
          </div>
          <div class="widget-panel is-collapsed">
            <label class="widget-name-label">Наименование виджета
              <input class="widget-title-input" type="text" value="${escapeHtml(widgetTitle)}">
            </label>
            <div class="project-select-block">
              <h3 class="parameters-title">Группа проектов</h3>
              ${buildProjectSelectionTable()}
              <div class="project-select-actions">
                <div class="project-select-actions-group">
                  <button type="button" class="small-action-button select-visible-projects-button">Выбрать видимые</button>
                  <button type="button" class="small-action-button clear-projects-button">Снять выбор</button>
                  <button type="button" class="small-action-button confirm-projects-button">Применить</button>
                  <button type="button" class="small-action-button apply-current-projects-button">Применить без смены настроек</button>
                </div>
                <span class="selection-counter">Выбрано: 0</span>
              </div>
            </div>
            <div class="parameters-block">
              <h3 class="parameters-title">Параметры проектов</h3>
              <div class="parameters-table-wrap">
                <div class="parameters-table-placeholder">Выберите проекты и нажмите «Применить».</div>
              </div>
            </div>
            <div class="field-grid">
              <label>Начало интервала
                <input class="start-date-input" type="date">
              </label>
              <label>Конец интервала
                <input class="end-date-input" type="date">
              </label>
              <label>P1 = факт / база, %
                <input class="p1-input" type="text" inputmode="decimal">
              </label>
              <label>P2 = факт с багами / факт, %
                <input class="p2-input" type="text" inputmode="decimal">
              </label>
              <label class="checkbox-label risk-plan-label">
                <input class="risk-plan-checkbox" type="checkbox">
                <span>Использовать План с рисками</span>
              </label>
              <div class="field-actions-row">
                <button type="button" class="show-widget-button">Применить и сохранить</button>
                <button type="button" class="display-widget-button">Отобразить без сохранения</button>
              </div>
            </div>
          </div>
          <div class="widget-body">
            <div class="chart-status"></div>
            <div class="widget-indicators">
              <div class="widget-card dashboard-metrics-card">
                <table class="dashboard-metrics-table">
                  <thead>
                    <tr>
                      <th></th>
                      <th>Факт (год)</th>
                      <th>Прогноз на год</th>
                      <th>Остаток</th>
                      <th>Факт (всего)</th>
                    </tr>
                  </thead>
                  <tbody class="dashboard-metrics-body">
                    <tr><th>Итого по разработке</th><td>—</td><td>—</td><td>—</td><td>—</td></tr>
                  </tbody>
                </table>
              </div>
              <div class="widget-card weekly-load-card">
                <h3 class="widget-card-title">Количество программистов</h3>
                <div class="weekly-block">
                  <div>
                    <div class="weekly-table-wrap">
                      <table class="weekly-load-table">
                        <tbody>
                          <tr class="weekly-load-weeks-row"><th>Неделя</th><td>—</td></tr>
                          <tr class="weekly-load-developers-row"><th>Кол-во</th><td>—</td></tr>
                        </tbody>
                      </table>
                    </div>
                  </div>
                  <div class="dashboard-deadline-panel">
                    <div class="dashboard-deadline-controls">
                      <label class="dashboard-developer-label">Кол-во
                        <input class="developer-count-input" type="text" inputmode="decimal">
                      </label>
                      <button type="button" class="calculate-deadline-button">Рассчитать срок</button>
                    </div>
                    <div class="deadline-result deadline-remaining-result">Дата завершения (остаток): —</div>
                    <div class="deadline-result deadline-forecast-result">Дата заверш. (прогноз - факт): —</div>
                  </div>
                  <p class="summary-legend">Количество программистов = сумма часов списаний по задачам проекта за неделю / 40.</p>
                </div>
              </div>
            </div>
            <div class="chart-wrap">
              <canvas class="project-state-chart"></canvas>
              <div class="loading-overlay"><span class="spinner"></span><strong>Загружаем виджет...</strong></div>
            </div>
            <div class="empty-state">Для выбранной группы проектов нет срезов в указанном интервале.</div>
          </div>
        </section>
      `;
    }

    function getWidgetElements(widgetNode) {
      return {
        panel: widgetNode.querySelector(".widget-panel"),
        headerLoadButton: widgetNode.querySelector(".header-load-widget-button"),
        togglePanelButton: widgetNode.querySelector(".toggle-panel-button"),
        widgetTitle: widgetNode.querySelector(".widget-title"),
        titleInput: widgetNode.querySelector(".widget-title-input"),
        projectTableBody: widgetNode.querySelector(".project-selection-table-body"),
        projectFilterInputs: Array.from(widgetNode.querySelectorAll(".project-filter-input")),
        selectVisibleProjectsButton: widgetNode.querySelector(".select-visible-projects-button"),
        confirmProjectsButton: widgetNode.querySelector(".confirm-projects-button"),
        applyCurrentProjectsButton: widgetNode.querySelector(".apply-current-projects-button"),
        clearProjectsButton: widgetNode.querySelector(".clear-projects-button"),
        selectionCounter: widgetNode.querySelector(".selection-counter"),
        startDateInput: widgetNode.querySelector(".start-date-input"),
        endDateInput: widgetNode.querySelector(".end-date-input"),
        p1Input: widgetNode.querySelector(".p1-input"),
        p2Input: widgetNode.querySelector(".p2-input"),
        riskPlanCheckbox: widgetNode.querySelector(".risk-plan-checkbox"),
        riskPlanLabel: widgetNode.querySelector(".risk-plan-label"),
        showButton: widgetNode.querySelector(".show-widget-button"),
        displayButton: widgetNode.querySelector(".display-widget-button"),
        parametersWrap: widgetNode.querySelector(".parameters-table-wrap"),
        status: widgetNode.querySelector(".chart-status"),
        mainMetricsBody: widgetNode.querySelector(".dashboard-metrics-body"),
        weeklyTableWrap: widgetNode.querySelector(".weekly-table-wrap"),
        weeklyLoadWeeksRow: widgetNode.querySelector(".weekly-load-weeks-row"),
        weeklyLoadDevelopersRow: widgetNode.querySelector(".weekly-load-developers-row"),
        developerCountInput: widgetNode.querySelector(".developer-count-input"),
        calculateDeadlineButton: widgetNode.querySelector(".calculate-deadline-button"),
        deadlineResult: widgetNode.querySelector(".deadline-remaining-result"),
        forecastDeadlineResult: widgetNode.querySelector(".deadline-forecast-result"),
        chartCanvas: widgetNode.querySelector(".project-state-chart"),
        loadingOverlay: widgetNode.querySelector(".loading-overlay"),
        emptyState: widgetNode.querySelector(".empty-state"),
      };
    }

    function getWidgetState(widgetNode) {
      const widgetId = widgetNode.dataset.widgetId || "";
      let state = widgetStates.get(widgetId);
      if (!state) {
        state = { selectedProjectIds: new Set(), chart: null };
        widgetStates.set(widgetId, state);
      }
      if (!(state.selectedProjectIds instanceof Set)) {
        state.selectedProjectIds = new Set(Array.from(state.selectedProjectIds || []).map((value) => Number(value)));
      }
      return state;
    }

    function getSelectedProjectIds(widgetNode) {
      return Array.from(getWidgetState(widgetNode).selectedProjectIds)
        .map((value) => Number(value || 0))
        .filter((value) => Number.isFinite(value) && value > 0);
    }

    function getProjectSelectionFilters(elements) {
      const filters = {};
      elements.projectFilterInputs.forEach((input) => {
        const key = input.dataset.filterKey || "";
        if (key) {
          filters[key] = normalizeFilterText(input.value);
        }
      });
      return filters;
    }

    function getFilteredProjectSelectionRows(elements) {
      const filters = getProjectSelectionFilters(elements);
      return projectSelectionRows.filter((row) => {
        return projectSelectionColumnKeys.every((key) => {
          const filterValue = filters[key] || "";
          if (!filterValue) {
            return true;
          }
          return normalizeFilterText(getProjectRowValue(row, key)).includes(filterValue);
        });
      });
    }

    function groupProjectSelectionRows(rows) {
      const grouped = [];
      const byKey = new Map();
      for (const row of rows) {
        const identifier = String(row?.redmine_identifier || "").trim();
        const projectId = Number(row?.redmine_id || 0);
        const key = identifier ? identifier.toLowerCase() : `__project_${projectId}`;
        let group = byKey.get(key);
        if (!group) {
          group = {
            key,
            redmine_id: projectId,
            redmine_identifier: identifier || "—",
            rows: [],
          };
          byKey.set(key, group);
          grouped.push(group);
        }
        group.rows.push(row);
      }
      return grouped;
    }

    function updateProjectSelectionCounter(widgetNode, elements, visibleRows) {
      const selectedCount = getSelectedProjectIds(widgetNode).length;
      const visibleCount = groupProjectSelectionRows(Array.isArray(visibleRows) ? visibleRows : getFilteredProjectSelectionRows(elements)).length;
      if (elements.selectionCounter) {
        elements.selectionCounter.textContent = `Выбрано: ${selectedCount}. Видимо: ${visibleCount}.`;
      }
    }

    function renderProjectSelectionRows(widgetNode) {
      const elements = getWidgetElements(widgetNode);
      const state = getWidgetState(widgetNode);
      const rows = getFilteredProjectSelectionRows(elements);
      if (!rows.length) {
        elements.projectTableBody.innerHTML = '<tr><td colspan="7">По фильтрам проекты не найдены.</td></tr>';
        updateProjectSelectionCounter(widgetNode, elements, rows);
        return;
      }
      elements.projectTableBody.innerHTML = groupProjectSelectionRows(rows).map((group) => {
        const checked = state.selectedProjectIds.has(Number(group.redmine_id || 0)) ? " checked" : "";
        return group.rows.map((row, rowIndex) => {
          const rowClass = row.is_enabled ? "" : ' class="project-disabled-row"';
          const mergedCells = rowIndex === 0
            ? `
              <td class="project-select-col" rowspan="${group.rows.length}"><input class="project-selection-checkbox" type="checkbox" data-project-id="${group.redmine_id}"${checked}></td>
              <td rowspan="${group.rows.length}">${escapeHtml(group.redmine_identifier)}</td>
            `
            : "";
          return `
            <tr${rowClass}>
              ${mergedCells}
              <td>${escapeHtml(getProjectRowValue(row, "direction"))}</td>
              <td>${escapeHtml(getProjectRowValue(row, "customer"))}</td>
              <td>${escapeHtml(getProjectRowValue(row, "project_name"))}</td>
              <td>${escapeHtml(getProjectRowValue(row, "pm_name"))}</td>
              <td>${escapeHtml(getProjectRowValue(row, "is_closed"))}</td>
            </tr>
          `;
        }).join("");
      }).join("");
      updateProjectSelectionCounter(widgetNode, elements, rows);
    }

    function renderParametersTable(elements, payload) {
      const rows = Array.isArray(payload.planning_projects) ? payload.planning_projects : [];
      if (!rows.length) {
        elements.parametersWrap.innerHTML = '<div class="parameters-table-placeholder">Для выбранной группы проектов нет записей в Планировании проектов.</div>';
        return;
      }
      const totals = payload.planning_totals || {};
      const totalRiskText = totals.use_risk_plan
        ? "Да"
        : (totals.use_risk_plan_default_used ? "Нет (по умолч.)" : "Нет");
      elements.parametersWrap.innerHTML = `
        <table class="parameters-table">
          <thead>
            <tr>
              <th>Имя</th>
              <th>Базовая оценка</th>
              <th>Лимит разработки с багами</th>
              <th>P1 = факт / база, %</th>
              <th>P2 = факт с багами / факт, %</th>
              <th>Использовать План с рисками</th>
            </tr>
          </thead>
          <tbody>
            ${rows.map((row) => `
              <tr>
                <td>${escapeHtml(row.name || "—")}</td>
                <td>${formatHours(row.baseline_estimate_hours)}</td>
                <td>${formatHours(row.development_hours)}</td>
                <td>${formatOptionalHours(row.p1_percent)}</td>
                <td>${formatOptionalHours(row.p2_percent)}</td>
                <td>${row.use_risk_plan ? "Да" : "Нет"}</td>
              </tr>
            `).join("")}
            <tr class="parameters-total-row">
              <td>Итого</td>
              <td>${formatHours(totals.baseline_estimate_hours)}</td>
              <td>${formatHours(totals.development_hours)}</td>
              <td>${formatHours(totals.p1_percent)}${totals.p1_default_used ? " (по умолч.)" : ""}</td>
              <td>${formatHours(totals.p2_percent)}${totals.p2_default_used ? " (по умолч.)" : ""}</td>
              <td>${totalRiskText}</td>
            </tr>
          </tbody>
        </table>
      `;
    }

    function setWidgetTitle(widgetNode, titleValue) {
      const elements = getWidgetElements(widgetNode);
      const normalizedTitle = String(titleValue || "").trim() || "Состояние проекта";
      if (elements.widgetTitle) {
        elements.widgetTitle.textContent = normalizedTitle;
      }
      return normalizedTitle;
    }

    function calculateMainMetrics(payload, p1Factor, p2Factor, useRiskPlan) {
      const seeds = Array.isArray(payload.snapshot_seeds) ? payload.snapshot_seeds : [];
      const latestSeedByProject = new Map();
      for (const seed of seeds) {
        const projectKey = String(seed?.project_redmine_id || "");
        const dateKey = String(seed?.date || "");
        if (!projectKey || !dateKey) {
          continue;
        }
        const previous = latestSeedByProject.get(projectKey);
        if (!previous || dateKey >= String(previous.date || "")) {
          latestSeedByProject.set(projectKey, seed);
        }
      }
      const result = {
        factYear: 0,
        forecastYear: 0,
        remaining: 0,
        factTotal: 0,
        forecast: 0,
        latestDate: "",
      };
      latestSeedByProject.forEach((seed) => {
        const metrics = computeSnapshotMetrics(seed, p1Factor, p2Factor, useRiskPlan);
        const summary = seed.summary || {};
        const factYear = Number(summary.development_grand_spent_hours_year || 0);
        const factTotal = Number(summary.development_grand_spent_hours || 0);
        result.factYear += factYear;
        result.factTotal += factTotal;
        result.forecast += Number(metrics.forecast || 0);
        result.remaining += Number(metrics.remainingTotal || 0);
        if (String(seed.date || "") > result.latestDate) {
          result.latestDate = String(seed.date || "");
        }
      });
      result.forecastYear = result.forecast - result.factTotal + result.factYear;
      return result;
    }

    function renderMainMetricsTable(elements, metrics) {
      const safeMetrics = metrics || { factYear: 0, forecastYear: 0, remaining: 0, factTotal: 0, latestDate: "" };
      if (!elements.mainMetricsBody) {
        return;
      }
      elements.mainMetricsBody.dataset.remainingHours = String(Number(safeMetrics.remaining || 0));
      elements.mainMetricsBody.dataset.factYearHours = String(Number(safeMetrics.factYear || 0));
      elements.mainMetricsBody.dataset.forecastYearHours = String(Number(safeMetrics.forecastYear || 0));
      elements.mainMetricsBody.dataset.baseDate = String(safeMetrics.latestDate || "");
      elements.mainMetricsBody.innerHTML = `
        <tr>
          <th>Итого по разработке</th>
          <td>${formatHours(safeMetrics.factYear)}</td>
          <td>${formatHours(safeMetrics.forecastYear)}</td>
          <td>${formatHours(safeMetrics.remaining)}</td>
          <td>${formatHours(safeMetrics.factTotal)}</td>
        </tr>
      `;
    }

    function buildDashboardWeeklyTimeEntriesUrl(row) {
      const params = new URLSearchParams();
      const projectIds = Array.isArray(row?.project_redmine_ids) ? row.project_redmine_ids : [];
      projectIds
        .map((value) => Number(value || 0))
        .filter((value) => Number.isFinite(value) && value > 0)
        .forEach((projectId) => params.append("project_redmine_id", String(projectId)));
      const capturedDate = String(row?.captured_for_date || "");
      if (capturedDate) {
        params.set("captured_for_date", capturedDate);
      }
      if (row?.week_start) {
        params.set("date_from", String(row.week_start));
      }
      if (row?.week_end) {
        params.set("date_to", String(row.week_end));
      }
      const query = params.toString();
      return `/time-entries${query ? `?${query}` : ""}`;
    }

    function renderWeeklyDeveloperLoad(elements, rows, copyLatestToInput = false) {
      const sourceRows = Array.isArray(rows) ? rows : [];
      if (elements.weeklyLoadWeeksRow) {
        elements.weeklyLoadWeeksRow.innerHTML = `<th scope="row">Неделя</th>${sourceRows.map((row, index) => `<th scope="col" data-weekly-column="${index}">${escapeHtml(row?.label || "—")}</th>`).join("") || "<td>—</td>"}`;
      }
      if (elements.weeklyLoadDevelopersRow) {
        elements.weeklyLoadDevelopersRow.innerHTML = `<th scope="row">Кол-во</th>${sourceRows.map((row, index) => `<td data-weekly-column="${index}"><a class="weekly-load-link" href="${escapeHtml(buildDashboardWeeklyTimeEntriesUrl(row))}" target="_blank" rel="noreferrer">${formatHours(row?.developers || 0)}</a></td>`).join("") || "<td>—</td>"}`;
      }
      if (copyLatestToInput && elements.developerCountInput) {
        const latestRow = sourceRows.length ? sourceRows[sourceRows.length - 1] : null;
        elements.developerCountInput.value = formatDeveloperCount(latestRow?.developers || 0);
      }
      if (elements.weeklyTableWrap) {
        requestAnimationFrame(() => {
          elements.weeklyTableWrap.scrollLeft = elements.weeklyTableWrap.scrollWidth;
          updateWeeklyColumnVisibility(elements);
        });
      }
    }

    function updateWeeklyColumnVisibility(elements) {
      if (!elements.weeklyTableWrap || !elements.weeklyLoadWeeksRow) {
        return;
      }
      const wrapRect = elements.weeklyTableWrap.getBoundingClientRect();
      const stickyHeader = elements.weeklyLoadWeeksRow.querySelector("th:first-child");
      const stickyWidth = stickyHeader ? stickyHeader.getBoundingClientRect().width : 0;
      const visibleLeft = wrapRect.left + stickyWidth - 0.5;
      const visibleRight = wrapRect.right + 0.5;
      elements.weeklyLoadWeeksRow.querySelectorAll("[data-weekly-column]").forEach((headerCell) => {
        const columnIndex = headerCell.dataset.weeklyColumn || "";
        const rect = headerCell.getBoundingClientRect();
        const isFullyVisible = rect.left >= visibleLeft && rect.right <= visibleRight;
        elements.weeklyTableWrap.querySelectorAll(`[data-weekly-column="${columnIndex}"]`).forEach((cell) => {
          cell.classList.toggle("is-weekly-column-hidden", !isFullyVisible);
        });
      });
    }

    function setWidgetDeadlineResult(resultElement, label, hoursValue, developerCount, baseDate) {
      if (!resultElement) {
        return;
      }
      const completionDate = addWorkingDays(baseDate, Math.max(0, Number(hoursValue || 0)) / 8 / developerCount);
      if (!completionDate) {
        resultElement.textContent = `${label}: не удалось определить дату среза`;
        resultElement.classList.remove("is-out-of-year");
        return;
      }
      resultElement.textContent = `${label}: ${formatDisplayDate(completionDate)}`;
      resultElement.classList.toggle("is-out-of-year", completionDate.getFullYear() !== new Date().getFullYear());
    }

    function calculateWidgetDeadline(elements) {
      if (!elements.deadlineResult && !elements.forecastDeadlineResult) {
        return;
      }
      const developerCount = parseDashboardNumber(elements.developerCountInput?.value || "");
      if (developerCount <= 0) {
        if (elements.deadlineResult) {
          elements.deadlineResult.textContent = "Дата завершения (остаток): укажите кол-во разработчиков больше 0";
          elements.deadlineResult.classList.remove("is-out-of-year");
        }
        if (elements.forecastDeadlineResult) {
          elements.forecastDeadlineResult.textContent = "Дата заверш. (прогноз - факт): укажите кол-во разработчиков больше 0";
          elements.forecastDeadlineResult.classList.remove("is-out-of-year");
        }
        return;
      }
      const remainingHours = Number(elements.mainMetricsBody?.dataset.remainingHours || 0);
      const forecastMinusFactHours = Number(elements.mainMetricsBody?.dataset.forecastYearHours || 0) - Number(elements.mainMetricsBody?.dataset.factYearHours || 0);
      const baseDate = String(elements.mainMetricsBody?.dataset.baseDate || "");
      setWidgetDeadlineResult(elements.deadlineResult, "Дата завершения (остаток)", remainingHours, developerCount, baseDate);
      setWidgetDeadlineResult(elements.forecastDeadlineResult, "Дата заверш. (прогноз - факт)", forecastMinusFactHours, developerCount, baseDate);
    }

    function buildAggregatedDatasets(payload, p1Factor, p2Factor, useRiskPlan) {
      const labels = Array.isArray(payload.chart_date_labels) ? payload.chart_date_labels : [];
      const seeds = Array.isArray(payload.snapshot_seeds) ? payload.snapshot_seeds : [];
      const latestSeedByProjectDate = new Map();
      for (const seed of seeds) {
        latestSeedByProjectDate.set(`${seed.project_redmine_id || ""}|${seed.date || ""}`, seed);
      }
      const metricsByDate = new Map();
      latestSeedByProjectDate.forEach((seed) => {
        const dateKey = String(seed.date || "");
        if (!dateKey) {
          return;
        }
        const metrics = computeSnapshotMetrics(seed, p1Factor, p2Factor, useRiskPlan);
        const target = metricsByDate.get(dateKey) || {
          budget: 0,
          forecast: 0,
          currentDevelopment: 0,
          currentBugs: 0,
          currentTotal: 0,
          remainingDevelopment: 0,
          remainingBugs: 0,
          remainingTotal: 0,
        };
        Object.keys(target).forEach((key) => {
          target[key] += Number(metrics[key] || 0);
        });
        metricsByDate.set(dateKey, target);
      });

      const data = {
        labels,
        budgetData: [],
        forecastData: [],
        currentTotalData: [],
        currentDevelopmentData: [],
        currentBugData: [],
        remainingTotalData: [],
        remainingDevelopmentData: [],
        remainingBugData: [],
        developmentHoursData: [],
      };
      const limitValue = Number(payload.planning?.development_hours_total || 0);
      for (const label of labels) {
        const metrics = metricsByDate.get(label);
        if (!metrics) {
          data.budgetData.push(null);
          data.forecastData.push(null);
          data.currentTotalData.push(null);
          data.currentDevelopmentData.push(null);
          data.currentBugData.push(null);
          data.remainingTotalData.push(null);
          data.remainingDevelopmentData.push(null);
          data.remainingBugData.push(null);
          data.developmentHoursData.push(null);
          continue;
        }
        data.budgetData.push(metrics.budget);
        data.forecastData.push(metrics.forecast);
        data.currentTotalData.push(metrics.currentTotal);
        data.currentDevelopmentData.push(metrics.currentDevelopment);
        data.currentBugData.push(metrics.currentBugs);
        data.remainingTotalData.push(metrics.remainingTotal);
        data.remainingDevelopmentData.push(metrics.remainingDevelopment);
        data.remainingBugData.push(metrics.remainingBugs);
        data.developmentHoursData.push(limitValue > 0 ? limitValue : null);
      }
      return data;
    }

    function renderChart(widgetNode, elements, payload) {
      const state = getWidgetState(widgetNode);
      if (typeof Chart === "undefined") {
        elements.status.textContent = "Не удалось загрузить библиотеку диаграмм.";
        return;
      }
      const seeds = Array.isArray(payload.snapshot_seeds) ? payload.snapshot_seeds : [];
      elements.emptyState.style.display = seeds.length ? "none" : "block";
      elements.chartCanvas.style.display = seeds.length ? "block" : "none";
      if (!seeds.length) {
        renderMainMetricsTable(elements, null);
        renderWeeklyDeveloperLoad(elements, payload.weekly_developer_load, true);
        calculateWidgetDeadline(elements);
        elements.status.textContent = "Для выбранной группы проектов нет срезов в указанном интервале.";
        if (state.chart) {
          state.chart.destroy();
          state.chart = null;
          widgetStates.set(widgetNode.dataset.widgetId, state);
        }
        return;
      }

      const p1Percent = parsePercentValue(elements.p1Input.value, payload.planning?.p1_percent || 150);
      const p2Percent = parsePercentValue(elements.p2Input.value, payload.planning?.p2_percent || 150);
      const useRiskPlan = Boolean(elements.riskPlanCheckbox.checked);
      const mainMetrics = calculateMainMetrics(payload, p1Percent / 100, p2Percent / 100, useRiskPlan);
      renderMainMetricsTable(elements, mainMetrics);
      renderWeeklyDeveloperLoad(elements, payload.weekly_developer_load, true);
      calculateWidgetDeadline(elements);
      const datasets = buildAggregatedDatasets(payload, p1Percent / 100, p2Percent / 100, useRiskPlan);
      const allValues = [
        ...datasets.budgetData,
        ...datasets.forecastData,
        ...datasets.currentTotalData,
        ...datasets.remainingTotalData,
        ...datasets.currentDevelopmentData,
        ...datasets.currentBugData,
        ...datasets.remainingDevelopmentData,
        ...datasets.remainingBugData,
        ...datasets.developmentHoursData,
      ].filter((value) => value !== null && value !== undefined);
      const maxValue = allValues.length ? Math.max(...allValues.map((value) => Number(value || 0))) : 0;
      const chartMax = maxValue > 0 ? maxValue * 1.08 : 10;
      const chartDatasets = [
        { type: "bar", label: "Объем разработки", data: datasets.currentDevelopmentData, stack: "current", backgroundColor: "rgba(82, 206, 230, 0.38)", borderColor: "rgba(82, 206, 230, 0.9)", borderWidth: 1, yAxisID: "yBars", order: 3 },
        { type: "bar", label: "Объем ошибок", data: datasets.currentBugData, stack: "current", backgroundColor: "rgba(255, 108, 14, 0.30)", borderColor: "rgba(255, 108, 14, 0.85)", borderWidth: 1, yAxisID: "yBars", order: 3 },
        { type: "bar", label: "Остаток разработки", data: datasets.remainingDevelopmentData, stack: "remaining", backgroundColor: "#52cee6", borderColor: "#52cee6", borderWidth: 1, yAxisID: "yBars", order: 3 },
        { type: "bar", label: "Остаток ошибок", data: datasets.remainingBugData, stack: "remaining", backgroundColor: "#ffc600", borderColor: "#ffc600", borderWidth: 1, yAxisID: "yBars", order: 3 },
        { type: "line", label: "Бюджет", data: datasets.budgetData, borderColor: "#ff6c0e", backgroundColor: "#ff6c0e", borderWidth: 3, pointRadius: 0, pointHoverRadius: 4, spanGaps: true, tension: 0.2, yAxisID: "yLines", order: 1 },
        { type: "line", label: "Объем.Прогноз", data: datasets.forecastData, borderColor: "#375d77", backgroundColor: "#375d77", borderWidth: 3, pointRadius: 0, pointHoverRadius: 4, spanGaps: true, tension: 0.2, yAxisID: "yLines", order: 1 },
        { type: "line", label: "Объем.Текущий", data: datasets.currentTotalData, borderColor: "#0f9bb8", backgroundColor: "#0f9bb8", borderWidth: 2, pointRadius: 0, pointHoverRadius: 4, spanGaps: true, tension: 0.15, yAxisID: "yLines", order: 1 },
        { type: "line", label: "Объем.Остаток", data: datasets.remainingTotalData, borderColor: "#7b8c9d", backgroundColor: "#7b8c9d", borderWidth: 2, pointRadius: 0, pointHoverRadius: 4, spanGaps: true, tension: 0.15, yAxisID: "yLines", order: 1 },
      ];
      if (Number(payload.planning?.development_hours_total || 0) > 0) {
        chartDatasets.push({ type: "line", label: "Лимит разработки с багами", data: datasets.developmentHoursData, borderColor: "#d9534f", backgroundColor: "#d9534f", borderWidth: 2, pointRadius: 0, pointHoverRadius: 4, spanGaps: true, tension: 0, yAxisID: "yLines", order: 1 });
      }
      const selectedProjectNames = (payload.projects || []).map((project) => project.name).filter(Boolean).join(", ");
      const planModeText = useRiskPlan ? "Используется План с рисками, если он задан." : "Используется обычный План.";
      elements.status.textContent = `Проекты: ${selectedProjectNames || "не выбраны"}. P1 = ${formatHours(p1Percent)}%, P2 = ${formatHours(p2Percent)}%. Срезов в расчете: ${seeds.length}. ${planModeText}`;
      const chartConfig = {
        data: { labels: datasets.labels, datasets: chartDatasets },
        options: {
          responsive: true,
          maintainAspectRatio: false,
          interaction: { mode: "index", intersect: false },
          plugins: {
            legend: { position: "bottom", labels: { usePointStyle: true, boxWidth: 9, padding: 8, font: { size: 10 } } },
            tooltip: {
              callbacks: {
                title(items) { return items.length ? formatDateLabel(items[0].label) : ""; },
                label(context) { return `${context.dataset.label}: ${formatHours(context.parsed.y)}`; },
              },
            },
          },
          scales: {
            x: {
              stacked: true,
              ticks: {
                autoSkip: false,
                maxRotation: 0,
                minRotation: 0,
                callback(value) {
                  const label = this.getLabelForValue(value);
                  return String(label || "").endsWith("-01") ? formatDateLabel(label).slice(0, 5) : "";
                },
              },
              grid: { display: false },
            },
            yBars: { stacked: true, beginAtZero: true, max: chartMax, ticks: { callback(value) { return formatHours(value); } } },
            yLines: { position: "left", beginAtZero: true, stacked: false, max: chartMax, display: false, grid: { display: false } },
          },
        },
      };
      if (state.chart) {
        state.chart.data = chartConfig.data;
        state.chart.options = chartConfig.options;
        state.chart.update();
      } else {
        state.chart = new Chart(elements.chartCanvas, chartConfig);
      }
      widgetStates.set(widgetNode.dataset.widgetId, state);
    }

    function applyWidgetSettingsToFields(widgetNode, widgetSettings) {
      const elements = getWidgetElements(widgetNode);
      const settings = widgetSettings && typeof widgetSettings === "object" ? widgetSettings : {};
      if (settings.title !== undefined && settings.title !== null && settings.title !== "") {
        const titleValue = setWidgetTitle(widgetNode, settings.title);
        if (elements.titleInput) {
          elements.titleInput.value = titleValue;
        }
      } else {
        setWidgetTitle(widgetNode, elements.titleInput?.value || "");
      }
      if (settings.start_date) {
        elements.startDateInput.value = String(settings.start_date);
      }
      if (settings.end_date) {
        elements.endDateInput.value = String(settings.end_date);
      }
      if (settings.p1 !== undefined && settings.p1 !== null && settings.p1 !== "") {
        elements.p1Input.value = String(settings.p1);
      }
      if (settings.p2 !== undefined && settings.p2 !== null && settings.p2 !== "") {
        elements.p2Input.value = String(settings.p2);
      }
      if (settings.use_risk_plan !== undefined) {
        elements.riskPlanCheckbox.checked = Boolean(settings.use_risk_plan);
      }
    }

    function collectWidgetSettings(widgetNode) {
      const elements = getWidgetElements(widgetNode);
      return {
        title: setWidgetTitle(widgetNode, elements.titleInput?.value || ""),
        selected_project_ids: getSelectedProjectIds(widgetNode),
        start_date: elements.startDateInput.value || "",
        end_date: elements.endDateInput.value || "",
        p1: elements.p1Input.value || "",
        p2: elements.p2Input.value || "",
        use_risk_plan: Boolean(elements.riskPlanCheckbox.checked),
      };
    }

    function buildDashboardSettingsPayload() {
      const widgets = {};
      document.querySelectorAll(".project-state-widget").forEach((widgetNode) => {
        widgets[widgetNode.dataset.widgetId || ""] = collectWidgetSettings(widgetNode);
      });
      return { widgets };
    }

    async function saveDashboardSettings() {
      const response = await fetch(`/api/dashboards/${encodeURIComponent(dashboardBootstrap.login)}/settings`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ settings: buildDashboardSettingsPayload() }),
      });
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.detail || "Не удалось сохранить настройки dashboard.");
      }
      return payload;
    }

    async function loadWidget(widgetNode, options = {}) {
      const elements = getWidgetElements(widgetNode);
      const state = getWidgetState(widgetNode);
      const resetFromPlanning = Boolean(options.resetFromPlanning);
      const shouldRenderChart = options.renderChart !== false;
      const shouldUpdateParameters = options.updateParameters !== false;
      const shouldSaveSettings = Boolean(options.saveSettings);
      const projectIds = getSelectedProjectIds(widgetNode);
      if (state.abortController) {
        state.abortController.abort();
      }
      const abortController = new AbortController();
      state.abortController = abortController;
      elements.loadingOverlay.classList.add("is-visible");
      elements.status.textContent = shouldRenderChart ? "Загружаем состояние проекта..." : "Загружаем параметры проектов...";
      elements.showButton.disabled = true;
      if (elements.headerLoadButton) {
        elements.headerLoadButton.disabled = true;
      }
      if (elements.displayButton) {
        elements.displayButton.disabled = true;
      }
      if (elements.confirmProjectsButton) {
        elements.confirmProjectsButton.disabled = true;
      }
      if (elements.applyCurrentProjectsButton) {
        elements.applyCurrentProjectsButton.disabled = true;
      }
      try {
        const params = new URLSearchParams();
        projectIds.forEach((projectId) => params.append("project_redmine_ids", String(projectId)));
        if (!resetFromPlanning) {
          if (elements.startDateInput.value) params.set("start_date", elements.startDateInput.value);
          if (elements.endDateInput.value) params.set("end_date", elements.endDateInput.value);
          if (elements.p1Input.value) params.set("p1", elements.p1Input.value);
          if (elements.p2Input.value) params.set("p2", elements.p2Input.value);
          params.set("use_risk_plan_present", "1");
          if (elements.riskPlanCheckbox.checked) params.set("use_risk_plan", "1");
        }
        const response = await fetch(`/api/dashboards/${encodeURIComponent(dashboardBootstrap.login)}/project-state?${params.toString()}`, {
          signal: abortController.signal,
        });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось загрузить виджет.");
        }
        if (resetFromPlanning) {
          elements.startDateInput.value = payload.interval?.start_date || "";
          elements.endDateInput.value = payload.interval?.end_date || "";
          elements.p1Input.value = formatInputNumber(payload.planning?.p1_percent || 150);
          elements.p2Input.value = formatInputNumber(payload.planning?.p2_percent || 150);
          elements.riskPlanCheckbox.checked = Boolean(payload.planning?.use_risk_plan);
          elements.riskPlanLabel.classList.toggle("is-default-warning", Boolean(payload.planning?.use_risk_plan_default_used));
        } else {
          elements.riskPlanLabel.classList.remove("is-default-warning");
        }
        if (shouldUpdateParameters) {
          renderParametersTable(elements, payload);
        }
        if (shouldRenderChart) {
          renderChart(widgetNode, elements, payload);
        } else {
          const p1Percent = parsePercentValue(elements.p1Input.value, payload.planning?.p1_percent || 150);
          const p2Percent = parsePercentValue(elements.p2Input.value, payload.planning?.p2_percent || 150);
          const useRiskPlan = Boolean(elements.riskPlanCheckbox.checked);
          renderMainMetricsTable(elements, calculateMainMetrics(payload, p1Percent / 100, p2Percent / 100, useRiskPlan));
          renderWeeklyDeveloperLoad(elements, payload.weekly_developer_load, true);
          calculateWidgetDeadline(elements);
          elements.status.textContent = "";
        }
        if (shouldSaveSettings) {
          await saveDashboardSettings();
        }
      } catch (error) {
        if (error?.name === "AbortError") {
          elements.status.textContent = "";
        } else {
          elements.status.textContent = String(error.message || error);
        }
      } finally {
        if (state.abortController === abortController) {
          state.abortController = null;
          elements.loadingOverlay.classList.remove("is-visible");
          elements.showButton.disabled = false;
          if (elements.headerLoadButton) {
            elements.headerLoadButton.disabled = false;
          }
          if (elements.displayButton) {
            elements.displayButton.disabled = false;
          }
          if (elements.confirmProjectsButton) {
            elements.confirmProjectsButton.disabled = false;
          }
          if (elements.applyCurrentProjectsButton) {
            elements.applyCurrentProjectsButton.disabled = false;
          }
        }
      }
    }

    function enqueueDashboardWidgetAutoLoad(widgetNode, options = {}) {
      dashboardAutoLoadQueue = dashboardAutoLoadQueue
        .catch(() => undefined)
        .then(() => loadWidget(widgetNode, options));
      return dashboardAutoLoadQueue;
    }

    function initializeWidget(widgetNode) {
      const elements = getWidgetElements(widgetNode);
      const widgetConfig = (dashboardBootstrap.widgets || []).find((widget) => widget.id === widgetNode.dataset.widgetId) || {};
      const state = getWidgetState(widgetNode);
      state.selectedProjectIds = new Set((widgetConfig.default_project_ids || []).map((value) => Number(value || 0)).filter((value) => value > 0));
      widgetStates.set(widgetNode.dataset.widgetId, state);
      const widgetSettings = widgetConfig.settings && typeof widgetConfig.settings === "object" ? widgetConfig.settings : {};
      applyWidgetSettingsToFields(widgetNode, widgetSettings);
      renderProjectSelectionRows(widgetNode);
      elements.titleInput?.addEventListener("input", () => {
        setWidgetTitle(widgetNode, elements.titleInput.value);
      });
      elements.calculateDeadlineButton?.addEventListener("click", () => {
        calculateWidgetDeadline(elements);
      });
      elements.developerCountInput?.addEventListener("change", () => {
        calculateWidgetDeadline(elements);
      });
      elements.weeklyTableWrap?.addEventListener("scroll", () => {
        requestAnimationFrame(() => updateWeeklyColumnVisibility(elements));
      }, { passive: true });
      window.addEventListener("resize", () => updateWeeklyColumnVisibility(elements));
      elements.togglePanelButton.addEventListener("click", () => {
        const collapsed = elements.panel.classList.toggle("is-collapsed");
        widgetNode.classList.toggle("is-panel-open", !collapsed);
        elements.togglePanelButton.textContent = collapsed ? "Панель настройки" : "Скрыть панель";
        if (!collapsed) {
          requestAnimationFrame(() => {
            elements.panel.scrollIntoView({ behavior: "smooth", block: "start" });
          });
        }
      });
      elements.selectVisibleProjectsButton.addEventListener("click", () => {
        groupProjectSelectionRows(getFilteredProjectSelectionRows(elements)).forEach((group) => {
          const projectId = Number(group.redmine_id || 0);
          if (projectId > 0) {
            state.selectedProjectIds.add(projectId);
          }
        });
        renderProjectSelectionRows(widgetNode);
      });
      elements.clearProjectsButton.addEventListener("click", () => {
        state.selectedProjectIds.clear();
        renderProjectSelectionRows(widgetNode);
      });
      elements.confirmProjectsButton.addEventListener("click", () => {
        loadWidget(widgetNode, {
          resetFromPlanning: true,
          renderChart: false,
          updateParameters: true,
          saveSettings: false,
        });
      });
      elements.applyCurrentProjectsButton?.addEventListener("click", () => {
        loadWidget(widgetNode, {
          resetFromPlanning: false,
          renderChart: true,
          updateParameters: true,
          saveSettings: false,
        });
      });
      elements.projectTableBody.addEventListener("change", (event) => {
        const target = event.target;
        if (!(target instanceof HTMLInputElement) || !target.classList.contains("project-selection-checkbox")) {
          return;
        }
        const projectId = Number(target.dataset.projectId || 0);
        if (!projectId) {
          return;
        }
        if (target.checked) {
          state.selectedProjectIds.add(projectId);
        } else {
          state.selectedProjectIds.delete(projectId);
        }
        renderProjectSelectionRows(widgetNode);
      });
      elements.projectFilterInputs.forEach((input) => {
        const eventName = input.tagName === "SELECT" ? "change" : "input";
        input.addEventListener(eventName, () => {
          renderProjectSelectionRows(widgetNode);
        });
      });
      elements.showButton.addEventListener("click", () => loadWidget(widgetNode, {
        resetFromPlanning: false,
        renderChart: true,
        updateParameters: false,
        saveSettings: true,
      }));
      elements.headerLoadButton?.addEventListener("click", () => loadWidget(widgetNode, {
        resetFromPlanning: false,
        renderChart: true,
        updateParameters: true,
        saveSettings: false,
      }));
      elements.displayButton?.addEventListener("click", () => loadWidget(widgetNode, {
        resetFromPlanning: false,
        renderChart: true,
        updateParameters: false,
        saveSettings: false,
      }));
      const hasSavedSettings = Boolean(
        widgetSettings.start_date
        || widgetSettings.end_date
        || widgetSettings.p1
        || widgetSettings.p2
        || widgetSettings.use_risk_plan !== undefined
      );
      elements.status.textContent = hasSavedSettings
        ? "Настройки виджета загружены. Для построения диаграммы нажмите «Показать»."
        : "Выберите проекты в панели настройки или нажмите «Показать» для настройки по умолчанию.";
    }

    dashboardGrid.innerHTML = (dashboardBootstrap.widgets || []).map(buildWidgetHtml).join("");
    document.querySelectorAll(".project-state-widget").forEach(initializeWidget);
  </script>
</body>
</html>"""
    return (
        html
        .replace("__LOCAL_GOLOS_FONT_CSS__", LOCAL_GOLOS_FONT_CSS)
        .replace("__DASHBOARD_BOOTSTRAP__", dashboardBootstrapJson)
    )


def buildBurndownPage(
    projectRedmineId: int,
    startDateValue: str | None = None,
    endDateValue: str | None = None,
    p1Value: str | None = None,
    p2Value: str | None = None,
    useRiskPlan: bool | None = None,
) -> str:
    ensurePlanningProjectsTable()
    storedProjects = listStoredProjects()
    storedProject = next(
        (item for item in storedProjects if int(item.get("redmine_id") or 0) == projectRedmineId),
        None,
    )
    projectNameRaw = str(storedProject.get("name") if storedProject else "—")
    projectIdentifierRaw = str(storedProject.get("identifier") if storedProject else "").strip()
    projectName = escape(projectNameRaw)
    projectIdentifier = escape(projectIdentifierRaw or "—")
    planningProjects = (
        listPlanningProjectsByRedmineIdentifier(projectIdentifierRaw) if projectIdentifierRaw else []
    )

    def addMonths(baseDate: date, monthsDelta: int) -> date:
        monthIndex = (baseDate.month - 1) + monthsDelta
        year = baseDate.year + monthIndex // 12
        month = monthIndex % 12 + 1
        if month == 12:
            monthLastDay = 31
        else:
            monthLastDay = (date(year, month + 1, 1) - timedelta(days=1)).day
        return date(year, month, min(baseDate.day, monthLastDay))

    planningStartDates = []
    for project in planningProjects:
        rawStartDate = str(project.get("start_date") or "").strip()
        if not rawStartDate:
            continue
        try:
            planningStartDates.append(date.fromisoformat(rawStartDate))
        except ValueError:
            continue

    todayLocal = datetime.now().date()
    defaultChartStartDate = min(planningStartDates) if planningStartDates else addMonths(todayLocal, -1)
    defaultChartEndDate = addMonths(todayLocal, 1)
    if defaultChartStartDate > defaultChartEndDate:
        defaultChartStartDate = defaultChartEndDate

    def normalizeBurndownPageDate(rawValue: str | None, fallbackDate: date) -> date:
        normalized = str(rawValue or "").strip()
        if not normalized:
            return fallbackDate
        try:
            return date.fromisoformat(normalized)
        except ValueError:
            return fallbackDate

    chartStartDate = normalizeBurndownPageDate(startDateValue, defaultChartStartDate)
    chartEndDate = normalizeBurndownPageDate(endDateValue, defaultChartEndDate)
    if chartStartDate > chartEndDate:
        chartStartDate, chartEndDate = chartEndDate, chartStartDate

    burndownPayload = getSnapshotRunsWithIssuesForProjectDateRange(
        projectRedmineId,
        chartStartDate.isoformat(),
        chartEndDate.isoformat(),
    )
    projectInfo = burndownPayload.get("project") or {}
    projectName = escape(str(projectInfo.get("project_name") or projectNameRaw or "—"))
    projectIdentifierRaw = str(projectInfo.get("project_identifier") or projectIdentifierRaw or "").strip()
    projectIdentifier = escape(projectIdentifierRaw or "—")

    def normalizePlanningPercent(value: object, defaultPercent: float) -> float:
        if value in (None, ""):
            return defaultPercent
        try:
            numericValue = float(value)
        except (TypeError, ValueError):
            return defaultPercent
        return numericValue * 100 if abs(numericValue) <= 10 else numericValue

    planningP1Values = [
        normalizePlanningPercent(project.get("p1"), 150.0)
        for project in planningProjects
        if project.get("p1") not in (None, "")
    ]
    planningP2Values = [
        normalizePlanningPercent(project.get("p2"), 150.0)
        for project in planningProjects
        if project.get("p2") not in (None, "")
    ]
    planningP1Unique = sorted({round(value, 6) for value in planningP1Values})
    planningP2Unique = sorted({round(value, 6) for value in planningP2Values})
    planningP1Mixed = len(planningP1Unique) > 1
    planningP2Mixed = len(planningP2Unique) > 1
    planningP1Percent = planningP1Unique[0] if len(planningP1Unique) == 1 else 150.0
    planningP2Percent = planningP2Unique[0] if len(planningP2Unique) == 1 else 150.0
    planningUseRiskPlan = resolveSnapshotUseRiskPlan(planningProjects)
    planningUseRiskPlanAny = any(bool(project.get("use_risk_plan")) for project in planningProjects)
    planningP1DefaultUsed = len(planningP1Unique) != 1
    planningP2DefaultUsed = len(planningP2Unique) != 1
    planningUseRiskPlanDefaultUsed = planningUseRiskPlanAny and not planningUseRiskPlan
    totalPlanningDevelopmentHours = sum(float(project.get("development_hours") or 0) for project in planningProjects)
    selectedP1Raw = str(p1Value or formatPageHours(planningP1Percent)).strip() or formatPageHours(planningP1Percent)
    selectedP2Raw = str(p2Value or formatPageHours(planningP2Percent)).strip() or formatPageHours(planningP2Percent)
    selectedUseRiskPlan = planningUseRiskPlan if useRiskPlan is None else bool(useRiskPlan)
    useRiskPlanDefaultLabelClass = " planning-checkbox-default" if planningUseRiskPlanDefaultUsed and useRiskPlan is None else ""
    planningP1Value = escape(selectedP1Raw)
    planningP2Value = escape(selectedP2Raw)
    planningP1InputClass = " planning-input-warning" if planningP1Mixed else ""
    planningP2InputClass = " planning-input-warning" if planningP2Mixed else ""
    planningProjectsTextHtml = buildPlanningProjectsPanelHtml(projectIdentifierRaw, projectNameRaw, planningProjects)
    snapshotIssuesUrl = f"/projects/{projectRedmineId}/latest-snapshot-issues"
    navPanelHtml = buildProjectContextNavPanel(
        projectRedmineId,
        projectIdentifierRaw,
        currentPage="burndown",
        snapshotUrl=snapshotIssuesUrl,
    )
    snapshotRuns = list(burndownPayload.get("snapshot_runs") or [])
    chartSeeds = buildBurndownChartSeeds(snapshotRuns)
    chartDatesJson = json.dumps(buildBurndownDateLabels(chartStartDate, chartEndDate), ensure_ascii=False)
    chartSeedsJson = json.dumps(chartSeeds, ensure_ascii=False)

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Диаграмма сгорания</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <script src="/static/vendor/chart.umd.min.js"></script>
  <style>
    :root {{
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --panel-soft: #f5fafb;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }}

    * {{ box-sizing: border-box; }}

    body {{
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }}

    main {{
      max-width: 1440px;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }}
    {buildProjectContextNavCss()}

    h1 {{
      margin: 18px 0 12px;
      font-size: clamp(1.85rem, 4.2vw, 2.75rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}

    .meta {{
      color: var(--muted);
      margin: 0 0 18px;
      font-size: 1rem;
      line-height: 1.6;
    }}

    .meta-strong {{
      color: #33bdd8;
      font-weight: 400;
    }}

    {buildPlanningProjectsPanelCss()}

    .controls-panel,
    .chart-panel {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      box-shadow: var(--shadow-soft);
    }}

    .controls-panel {{
      display: flex;
      flex-direction: column;
      gap: 14px;
      align-items: stretch;
      padding: 18px 20px;
      margin: 0 0 18px;
    }}

    .controls-row {{
      display: flex;
      gap: 16px;
      align-items: flex-end;
      flex-wrap: wrap;
    }}

    .field {{
      display: flex;
      flex-direction: column;
      gap: 6px;
      min-width: auto;
    }}

    .field-date input {{
      width: 170px;
    }}

    .field-percent input {{
      width: 88px;
    }}

    .field-value input {{
      width: 120px;
    }}

    .field label {{
      font-weight: 700;
    }}

    .field-note {{
      color: var(--muted);
      font-size: 0.92rem;
      line-height: 1.4;
    }}

    .controls-panel .field-note {{
      display: none;
    }}

    .field-checkbox {{
      min-width: auto;
      justify-content: flex-end;
    }}

    .field-actions {{
      min-width: auto;
      justify-content: flex-end;
    }}

    .field-checkbox-label {{
      display: inline-flex;
      align-items: center;
      gap: 10px;
      font-weight: 700;
      min-height: 44px;
    }}

    .field-checkbox-label.planning-checkbox-default {{
      color: #d9534f;
    }}

    .planning-input-warning {{
      border-color: #d9534f !important;
      color: #d9534f !important;
      font-weight: 700;
    }}

    .burndown-show-button {{
      border: 1px solid var(--line);
      background: #eef2f5;
      color: #16324a;
      box-shadow: none;
      min-height: 44px;
      padding: 10px 14px;
      border-radius: 6px;
      font-size: 1rem;
      line-height: 1.2;
      font-weight: 700;
    }}

    .burndown-show-button:hover {{
      background: #e4eaef;
    }}

    .burndown-loading-overlay {{
      position: fixed;
      inset: 0;
      display: flex;
      align-items: center;
      justify-content: center;
      gap: 14px;
      background: rgba(22, 50, 74, 0.22);
      backdrop-filter: blur(1px);
      z-index: 9999;
      opacity: 0;
      pointer-events: none;
      transition: opacity 140ms ease;
    }}

    .burndown-loading-overlay.is-visible {{
      opacity: 1;
      pointer-events: auto;
    }}

    .burndown-loading-spinner {{
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: 4px solid rgba(255, 255, 255, 0.5);
      border-top-color: #52cee6;
      animation: burndown-spin 0.8s linear infinite;
    }}

    .burndown-loading-text {{
      padding: 12px 16px;
      border-radius: 12px;
      background: rgba(255, 255, 255, 0.96);
      color: #16324a;
      font-weight: 700;
      box-shadow: 0 18px 42px rgba(22, 50, 74, 0.18);
    }}

    @keyframes burndown-spin {{
      to {{ transform: rotate(360deg); }}
    }}

    .field input {{
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 10px 12px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }}

    .chart-panel {{
      padding: 18px 20px 20px;
    }}

    .chart-head {{
      display: flex;
      justify-content: space-between;
      gap: 16px;
      align-items: flex-start;
      flex-wrap: wrap;
      margin: 0 0 14px;
    }}

    .chart-title {{
      margin: 0;
      font-size: 1.2rem;
    }}

    .chart-subtitle {{
      margin: 4px 0 0;
      color: var(--muted);
    }}

    .chart-status {{
      min-height: 22px;
      color: var(--muted);
      font-size: 0.95rem;
    }}

    .chart-wrap {{
      position: relative;
      min-height: 560px;
    }}

    .empty-state {{
      border: 1px dashed var(--line);
      border-radius: 8px;
      padding: 24px;
      background: var(--panel-soft);
      color: var(--muted);
      line-height: 1.6;
    }}

    .legend-panel {{
      margin-top: 18px;
      padding: 18px 20px 20px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #ffffff;
    }}

    .legend-title {{
      margin: 0 0 14px;
      font-size: 1.05rem;
    }}

    .legend-grid {{
      display: grid;
      grid-template-columns: minmax(280px, 360px) minmax(320px, 1fr);
      gap: 18px 24px;
      align-items: start;
    }}

    .legend-list,
    .formula-list {{
      margin: 0;
      padding: 0;
      list-style: none;
    }}

    .legend-list li,
    .formula-list li {{
      display: flex;
      gap: 10px;
      align-items: flex-start;
      margin: 0 0 12px;
      line-height: 1.5;
      color: var(--text);
    }}

    .legend-swatch {{
      width: 28px;
      min-width: 28px;
      height: 14px;
      margin-top: 4px;
      border-radius: 999px;
      border: 2px solid transparent;
      background: transparent;
    }}

    .legend-swatch.budget-line {{
      border-color: #ff6c0e;
    }}

    .legend-swatch.forecast-line {{
      border-color: #375d77;
    }}

    .legend-swatch.current-line {{
      border-color: #0f9bb8;
    }}

    .legend-swatch.remaining-line {{
      border-color: #7b8c9d;
    }}

    .legend-swatch.dev-bar {{
      background: rgba(82, 206, 230, 0.38);
      border-color: rgba(82, 206, 230, 0.9);
      border-radius: 4px;
    }}

    .legend-swatch.bug-bar {{
      background: rgba(255, 108, 14, 0.30);
      border-color: rgba(255, 108, 14, 0.85);
      border-radius: 4px;
    }}

    .legend-swatch.dev-rem-bar {{
      background: #52cee6;
      border-color: #52cee6;
      border-radius: 4px;
    }}

    .legend-swatch.bug-rem-bar {{
      background: #ffc600;
      border-color: #ffc600;
      border-radius: 4px;
    }}

    .legend-name {{
      font-weight: 700;
      margin: 0 0 2px;
    }}

    .legend-text,
    .formula-text {{
      color: var(--muted);
    }}

    .legend-note {{
      margin: 12px 0 0;
      color: var(--muted);
      line-height: 1.55;
    }}

    .legend-callout {{
      margin: 0 0 16px;
      padding: 12px 14px;
      border-radius: 8px;
      background: #eef8fb;
      border: 1px solid #c9e8ef;
      color: var(--text);
      line-height: 1.55;
    }}

    @media (max-width: 900px) {{
      .chart-wrap {{
        min-height: 420px;
      }}

      .legend-grid {{
        grid-template-columns: 1fr;
      }}
    }}
  </style>
</head>
<body>
  <main>
    {navPanelHtml}
    <h1>Диаграмма сгорания</h1>
    <p class="meta">Проект в Redmine: <span class="meta-strong">{projectName}</span>. Идентификатор: <span class="meta-strong">{projectIdentifier}</span>. Период диаграммы: {chartStartDate.strftime("%d.%m.%Y")} — {chartEndDate.strftime("%d.%m.%Y")}. Срезов в диапазоне: {len(chartSeeds)}.</p>
    {planningProjectsTextHtml}

    <form class="controls-panel" method="get" id="burndownForm">
      <div class="controls-row">
      <div class="field field-date">
        <label for="burndownStartDateInput">Начало интервала</label>
        <input id="burndownStartDateInput" type="date" name="start_date" value="{chartStartDate.isoformat()}">
      </div>
      <div class="field field-date">
        <label for="burndownEndDateInput">Конец интервала</label>
        <input id="burndownEndDateInput" type="date" name="end_date" value="{chartEndDate.isoformat()}">
      </div>
      </div>
      <div class="controls-row">
      <div class="field field-percent">
        <label for="p1Input">P1 = факт / база, %</label>
        <input id="p1Input" class="{planningP1InputClass.strip()}" type="text" inputmode="decimal" name="p1" value="{planningP1Value}">
        <div class="field-note">Используется в расчете бюджета и прогнозного объема.</div>
      </div>
      <div class="field field-percent">
        <label for="p2Input">P2 = факт с багами / факт, %</label>
        <input id="p2Input" class="{planningP2InputClass.strip()}" type="text" inputmode="decimal" name="p2" value="{planningP2Value}">
        <div class="field-note">Изменения применяются после нажатия кнопки «Показать».</div>
      </div>
      </div>
      <div class="controls-row">
      <div class="field field-checkbox">
        <label class="field-checkbox-label{useRiskPlanDefaultLabelClass}" for="useRiskPlanCheckbox">
          <input type="hidden" name="use_risk_plan_present" value="1">
          <input id="useRiskPlanCheckbox" type="checkbox" name="use_risk_plan" value="1"{" checked" if selectedUseRiskPlan else ""}>
          <span>Использовать План с рисками</span>
        </label>
      </div>
      <div class="field field-actions">
        <button type="submit" class="burndown-show-button">Показать</button>
      </div>
      </div>
    </form>

    <section class="chart-panel">
      <div class="chart-head">
        <div>
          <h2 class="chart-title">Бюджет, прогноз, текущий объем и остаток</h2>
          <p class="chart-subtitle">Линии показывают общие значения, а полупрозрачные столбики — состав по разработке и ошибкам.</p>
        </div>
        <div class="chart-status" id="burndownStatus"></div>
      </div>
      <div class="chart-wrap">
        <canvas id="burndownChart"></canvas>
      </div>
      <div id="burndownEmptyState" class="empty-state" style="display:none;">
        За апрель текущего года по проекту пока нет срезов, поэтому построить диаграмму еще не из чего.
      </div>
    </section>

    <section class="legend-panel">
      <h2 class="legend-title">Легенда и правила расчета</h2>
      <div class="legend-callout">При выборе "Использовать План с рисками" во всех формулах вместо "План" используется "План с рисками", если он задан. Если не задан, то используется "План".</div>
      <div class="legend-grid">
        <div>
          <ul class="legend-list">
            <li>
              <span class="legend-swatch budget-line"></span>
              <div>
                <div class="legend-name">Бюджет</div>
                <div class="legend-text">Оранжевая линия. Для каждого среза: сумма базовых оценок всех задач среза без Feature × P1/100 × P2/100.</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch forecast-line"></span>
              <div>
                <div class="legend-name">Объем.Прогноз</div>
                <div class="legend-text">Темно-синяя линия. Складывается по всем Feature и по виртуальной Feature для задач без Feature.</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch current-line"></span>
              <div>
                <div class="legend-name">Объем.Текущий</div>
                <div class="legend-text">Голубая линия. Равна сумме «Объема разработки» и «Объема ошибок», поэтому проходит по верхней точке текущего stacked-столбика.</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch remaining-line"></span>
              <div>
                <div class="legend-name">Объем.Остаток</div>
                <div class="legend-text">Серо-синяя линия. Равна сумме «Остатка разработки» и «Остатка ошибок».</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch dev-bar"></span>
              <div>
                <div class="legend-name">Объем разработки</div>
                <div class="legend-text">Полупрозрачный голубой столбик. Включает объем задач разработки и процессов разработки; по процессам разработки остаток всегда равен 0. В stack с ним выше идет «Объем ошибок».</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch bug-bar"></span>
              <div>
                <div class="legend-name">Объем ошибок</div>
                <div class="legend-text">Полупрозрачный оранжевый столбик поверх объема разработки.</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch dev-rem-bar"></span>
              <div>
                <div class="legend-name">Остаток разработки</div>
                <div class="legend-text">Непрозрачный голубой столбик. В stack с ним выше идет «Остаток ошибок».</div>
              </div>
            </li>
            <li>
              <span class="legend-swatch bug-rem-bar"></span>
              <div>
                <div class="legend-name">Остаток ошибок</div>
                <div class="legend-text">Непрозрачный желтый столбик поверх остатка разработки.</div>
              </div>
            </li>
          </ul>
        </div>
        <div>
          <ul class="formula-list">
            <li>
              <div>
                <div class="legend-name">Разработка</div>
                <div class="formula-text">Если статус задачи «Закрыта», «Решена» или «Отказ», то объем = факт, остаток = 0. Для остальных статусов: объем = max(база, план, факт), остаток = max(0, max(база, план) − факт).</div>
              </div>
            </li>
            <li>
              <div>
                <div class="legend-name">Процессы разработки</div>
                <div class="formula-text">Объем = max(план, факт), остаток всегда = 0.</div>
              </div>
            </li>
            <li>
              <div>
                <div class="legend-name">Ошибка</div>
                <div class="formula-text">Логика такая же, как у «Разработки»: закрытые/решенные/отказанные задачи дают объем = факт и остаток = 0, остальные — max(план, факт) и max(0, план − факт).</div>
              </div>
            </li>
            <li>
              <div>
                <div class="legend-name">Feature и виртуальная Feature</div>
                <div class="formula-text">Для каждой Feature отдельно собираются объем/остаток по разработке и по ошибкам. Если Feature в статусе «Готов*», «Закрыта», «Решена» или «Отказ», прогноз = разработка + ошибки. Иначе прогноз = max(объем по разработке + max(объем по ошибкам, сумма базовых оценок задач Feature × P1/100 × (P2/100 - 1)), сумма базовых оценок задач Feature × P1/100 × P2/100). Для задач без Feature считается отдельная виртуальная Feature по тем же правилам.</div>
              </div>
            </li>
          </ul>
          <p class="legend-note">Итоговые линии «Объем.Текущий», «Объем.Остаток» и «Объем.Прогноз» — это суммы по всем Feature и по виртуальной Feature в выбранном диапазоне срезов.</p>
        </div>
      </div>
    </section>
    <div class="burndown-loading-overlay" id="burndownLoadingOverlay" aria-hidden="true">
      <span class="burndown-loading-spinner" aria-hidden="true"></span>
      <span class="burndown-loading-text">Загружаем диаграмму...</span>
    </div>
  </main>

  <script>
    const burndownForm = document.getElementById("burndownForm");
    const burndownLoadingOverlay = document.getElementById("burndownLoadingOverlay");
    const burndownDateLabels = {chartDatesJson};
    const burndownSnapshots = {chartSeedsJson};
    const planningDevelopmentHoursTotal = {json.dumps(totalPlanningDevelopmentHours, ensure_ascii=False)};

    const p1Input = document.getElementById("p1Input");
    const p2Input = document.getElementById("p2Input");
    const useRiskPlanCheckbox = document.getElementById("useRiskPlanCheckbox");
    const statusNode = document.getElementById("burndownStatus");
    const chartCanvas = document.getElementById("burndownChart");
    const emptyState = document.getElementById("burndownEmptyState");

    function setBurndownLoading(isLoading) {{
      if (!(burndownLoadingOverlay instanceof HTMLElement)) {{
        return;
      }}
      burndownLoadingOverlay.classList.toggle("is-visible", Boolean(isLoading));
      burndownLoadingOverlay.setAttribute("aria-hidden", isLoading ? "false" : "true");
    }}

    function parsePercentValue(rawValue, fallbackPercent) {{
      const normalized = String(rawValue ?? "").trim().replace(",", ".");
      const parsed = Number.parseFloat(normalized);
      if (!Number.isFinite(parsed)) {{
        return fallbackPercent;
      }}
      return Math.abs(parsed) <= 10 ? parsed * 100 : parsed;
    }}

    function formatHours(value) {{
      return Number(value || 0).toLocaleString("ru-RU", {{
        minimumFractionDigits: 1,
        maximumFractionDigits: 1,
      }});
    }}

    function formatDateLabel(value) {{
      const parts = String(value || "").split("-");
      if (parts.length !== 3) {{
        return String(value || "");
      }}
      return `${{parts[2]}}.${{parts[1]}}.${{parts[0]}}`;
    }}

    function calculateFeatureForecast(baselineTotal, developmentVolume, bugVolume, p1Factor, p2Factor, isReady) {{
      const currentTotal = developmentVolume + bugVolume;
      if (isReady) {{
        return currentTotal;
      }}
      const forecastFloor = baselineTotal * p1Factor * p2Factor;
      const bugForecastFloor = baselineTotal * p1Factor * (p2Factor - 1);
      return Math.max(developmentVolume + Math.max(bugVolume, bugForecastFloor), forecastFloor);
    }}

    function computeSnapshotMetrics(snapshot, p1Factor, p2Factor, useRiskPlan) {{
      const groups = Array.isArray(snapshot?.groups) ? snapshot.groups : [];
      let forecast = 0;
      let currentDevelopment = 0;
      let currentBugs = 0;
      let remainingDevelopment = 0;
      let remainingBugs = 0;

      for (const group of groups) {{
        const baselineTotal = Number(group?.baseline_total || 0);
        const developmentVolume = Number(useRiskPlan ? (group?.development_volume_risk || 0) : (group?.development_volume || 0));
        const bugVolume = Number(useRiskPlan ? (group?.bug_volume_risk || 0) : (group?.bug_volume || 0));
        const developmentRemaining = Number(useRiskPlan ? (group?.development_remaining_risk || 0) : (group?.development_remaining || 0));
        const bugRemaining = Number(useRiskPlan ? (group?.bug_remaining_risk || 0) : (group?.bug_remaining || 0));
        const groupForecast = calculateFeatureForecast(baselineTotal, developmentVolume, bugVolume, p1Factor, p2Factor, Boolean(group?.is_ready));

        forecast += groupForecast;
        currentDevelopment += developmentVolume;
        currentBugs += bugVolume;
        remainingDevelopment += developmentRemaining;
        remainingBugs += bugRemaining;
      }}

      return {{
        budget: Number(snapshot?.budget_baseline_total || 0) * p1Factor * p2Factor,
        forecast,
        currentDevelopment,
        currentBugs,
        currentTotal: currentDevelopment + currentBugs,
        remainingDevelopment,
        remainingBugs,
        remainingTotal: remainingDevelopment + remainingBugs,
      }};
    }}

    let burndownChart = null;

    function buildBurndownDatasets(p1Factor, p2Factor, useRiskPlan) {{
      const metricsByDate = new Map();
      for (const snapshot of burndownSnapshots) {{
        metricsByDate.set(String(snapshot?.date || ""), computeSnapshotMetrics(snapshot, p1Factor, p2Factor, useRiskPlan));
      }}

      const budgetData = [];
      const forecastData = [];
      const currentTotalData = [];
      const currentDevelopmentData = [];
      const currentBugData = [];
      const remainingTotalData = [];
      const remainingDevelopmentData = [];
      const remainingBugData = [];
      const developmentHoursData = [];

      for (const currentDate of burndownDateLabels) {{
        const metrics = metricsByDate.get(currentDate);
        if (!metrics) {{
          budgetData.push(null);
          forecastData.push(null);
          currentTotalData.push(null);
          currentDevelopmentData.push(null);
          currentBugData.push(null);
          remainingTotalData.push(null);
          remainingDevelopmentData.push(null);
          remainingBugData.push(null);
          developmentHoursData.push(null);
          continue;
        }}

        budgetData.push(metrics.budget);
        forecastData.push(metrics.forecast);
        currentTotalData.push(metrics.currentTotal);
        currentDevelopmentData.push(metrics.currentDevelopment);
        currentBugData.push(metrics.currentBugs);
        remainingTotalData.push(metrics.remainingTotal);
        remainingDevelopmentData.push(metrics.remainingDevelopment);
        remainingBugData.push(metrics.remainingBugs);
        developmentHoursData.push(planningDevelopmentHoursTotal > 0 ? planningDevelopmentHoursTotal : null);
      }}

      return {{
        budgetData,
        forecastData,
        currentTotalData,
        currentDevelopmentData,
        currentBugData,
        remainingTotalData,
        remainingDevelopmentData,
        remainingBugData,
        developmentHoursData,
      }};
    }}

    function renderBurndownChart() {{
      const p1Percent = parsePercentValue(p1Input.value, {planningP1Percent});
      const p2Percent = parsePercentValue(p2Input.value, {planningP2Percent});
      const useRiskPlan = Boolean(useRiskPlanCheckbox?.checked);

      if (!burndownSnapshots.length) {{
        emptyState.style.display = "block";
        chartCanvas.style.display = "none";
        statusNode.textContent = "За апрель текущего года по проекту пока нет срезов для построения диаграммы.";
        return;
      }}

      emptyState.style.display = "none";
      chartCanvas.style.display = "block";

      if (typeof Chart === "undefined") {{
        statusNode.textContent = "Не удалось загрузить библиотеку диаграмм.";
        return;
      }}

      const p1Factor = p1Percent / 100;
      const p2Factor = p2Percent / 100;
      const datasets = buildBurndownDatasets(p1Factor, p2Factor, useRiskPlan);
      const planModeText = useRiskPlan
        ? "Используется План с рисками, если он задан. Иначе используется обычный План."
        : "Используется обычный План.";
      statusNode.textContent = `P1 = ${{formatHours(p1Percent)}}%, P2 = ${{formatHours(p2Percent)}}%. Срезов в расчете: ${{burndownSnapshots.length}}. ${{planModeText}}`;
      const allChartValues = [
        ...datasets.budgetData,
        ...datasets.forecastData,
        ...datasets.currentTotalData,
        ...datasets.remainingTotalData,
        ...datasets.currentDevelopmentData,
        ...datasets.currentBugData,
        ...datasets.remainingDevelopmentData,
        ...datasets.remainingBugData,
        ...datasets.developmentHoursData,
      ].filter((value) => value !== null && value !== undefined);
      const maxChartValue = allChartValues.length
        ? Math.max(...allChartValues.map((value) => Number(value || 0)))
        : 0;
      const chartMax = maxChartValue > 0 ? maxChartValue * 1.08 : 10;

      const chartDatasets = [
        {{
          type: "bar",
          label: "Объем разработки",
          data: datasets.currentDevelopmentData,
          stack: "current",
          backgroundColor: "rgba(82, 206, 230, 0.38)",
          borderColor: "rgba(82, 206, 230, 0.9)",
          borderWidth: 1,
          yAxisID: "yBars",
          order: 3,
        }},
        {{
          type: "bar",
          label: "Объем ошибок",
          data: datasets.currentBugData,
          stack: "current",
          backgroundColor: "rgba(255, 108, 14, 0.30)",
          borderColor: "rgba(255, 108, 14, 0.85)",
          borderWidth: 1,
          yAxisID: "yBars",
          order: 3,
        }},
        {{
          type: "bar",
          label: "Остаток разработки",
          data: datasets.remainingDevelopmentData,
          stack: "remaining",
          backgroundColor: "#52cee6",
          borderColor: "#52cee6",
          borderWidth: 1,
          yAxisID: "yBars",
          order: 3,
        }},
        {{
          type: "bar",
          label: "Остаток ошибок",
          data: datasets.remainingBugData,
          stack: "remaining",
          backgroundColor: "#ffc600",
          borderColor: "#ffc600",
          borderWidth: 1,
          yAxisID: "yBars",
          order: 3,
        }},
        {{
          type: "line",
          label: "Бюджет",
          data: datasets.budgetData,
          borderColor: "#ff6c0e",
          backgroundColor: "#ff6c0e",
          borderWidth: 3,
          pointRadius: 0,
          pointHoverRadius: 4,
          spanGaps: true,
          tension: 0.2,
          yAxisID: "yLines",
          order: 1,
        }},
        {{
          type: "line",
          label: "Объем.Прогноз",
          data: datasets.forecastData,
          borderColor: "#375d77",
          backgroundColor: "#375d77",
          borderWidth: 3,
          pointRadius: 0,
          pointHoverRadius: 4,
          spanGaps: true,
          tension: 0.2,
          yAxisID: "yLines",
          order: 1,
        }},
        {{
          type: "line",
          label: "Объем.Текущий",
          data: datasets.currentTotalData,
          borderColor: "#0f9bb8",
          backgroundColor: "#0f9bb8",
          borderWidth: 2,
          pointRadius: 0,
          pointHoverRadius: 4,
          spanGaps: true,
          tension: 0.15,
          yAxisID: "yLines",
          order: 1,
        }},
        {{
          type: "line",
          label: "Объем.Остаток",
          data: datasets.remainingTotalData,
          borderColor: "#7b8c9d",
          backgroundColor: "#7b8c9d",
          borderWidth: 2,
          pointRadius: 0,
          pointHoverRadius: 4,
          spanGaps: true,
          tension: 0.15,
          yAxisID: "yLines",
          order: 1,
        }},
      ];

      if (planningDevelopmentHoursTotal > 0) {{
        chartDatasets.push({{
          type: "line",
          label: "Лимит разработки с багами",
          data: datasets.developmentHoursData,
          borderColor: "#d9534f",
          backgroundColor: "#d9534f",
          borderWidth: 2,
          pointRadius: 0,
          pointHoverRadius: 4,
          spanGaps: true,
          tension: 0,
          yAxisID: "yLines",
          order: 1,
        }});
      }}

      const chartConfig = {{
        data: {{
          labels: burndownDateLabels,
          datasets: chartDatasets,
        }},
        options: {{
          responsive: true,
          maintainAspectRatio: false,
          interaction: {{
            mode: "index",
            intersect: false,
          }},
          plugins: {{
            legend: {{
              position: "bottom",
              labels: {{
                usePointStyle: true,
                boxWidth: 12,
              }},
            }},
            tooltip: {{
              callbacks: {{
                title(items) {{
                  return items.length ? formatDateLabel(items[0].label) : "";
                }},
                label(context) {{
                  return `${{context.dataset.label}}: ${{formatHours(context.parsed.y)}}`;
                }},
              }},
            }},
          }},
          scales: {{
            x: {{
              stacked: true,
              ticks: {{
                autoSkip: false,
                maxRotation: 0,
                minRotation: 0,
                callback(value) {{
                  const label = this.getLabelForValue(value);
                  return String(label || "").endsWith("-01") ? formatDateLabel(label).slice(0, 5) : "";
                }},
              }},
              grid: {{
                display: false,
              }},
            }},
            yBars: {{
              stacked: true,
              beginAtZero: true,
              max: chartMax,
              ticks: {{
                callback(value) {{
                  return formatHours(value);
                }},
              }},
            }},
            yLines: {{
              position: "left",
              beginAtZero: true,
              stacked: false,
              max: chartMax,
              display: false,
              grid: {{
                display: false,
              }},
            }},
          }},
        }},
      }};

      if (burndownChart) {{
        burndownChart.data = chartConfig.data;
        burndownChart.options = chartConfig.options;
        burndownChart.update();
        return;
      }}

      burndownChart = new Chart(chartCanvas, chartConfig);
    }}

    burndownForm?.addEventListener("submit", () => {{
      setBurndownLoading(true);
    }});

    renderBurndownChart();
  </script>
</body>
</html>"""


def buildSnapshotRulesPage() -> str:
    previousYearStart = f"{datetime.now(UTC).year - 1}-01-01"

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Правила получения срезов</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --panel-soft: #eef6f7;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }}

    * {{
      box-sizing: border-box;
    }}

    body {{
      margin: 0;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }}

    main {{
      max-width: 960px;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }}

    .topbar {{
      position: sticky;
      top: 0;
      z-index: 10;
      background: #ffffff;
      border-bottom: 1px solid #eef2f6;
      padding: 16px 20px;
    }}

    .topbar-inner {{
      max-width: 960px;
      margin: 0 auto;
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
    }}

    .brand-logo-wrap {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 220px;
      height: 72px;
    }}

    .brand-logo {{
      width: 100%;
      height: auto;
      display: block;
    }}

    .back-link {{
      color: var(--blue-302);
      font-weight: 700;
      text-decoration: none;
      border-bottom: 1px dashed currentColor;
      white-space: nowrap;
    }}

    h1 {{
      margin: 0 0 12px;
      font-size: clamp(1.85rem, 4.2vw, 2.75rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}

    .lead {{
      color: var(--muted);
      line-height: 1.6;
      margin: 0 0 22px;
    }}

    .panel {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 20px;
      box-shadow: var(--shadow-soft);
      margin-bottom: 18px;
    }}

    .panel h2 {{
      margin: 0 0 12px;
      font-size: 1.15rem;
    }}

    ul {{
      margin: 0;
      padding-left: 22px;
      line-height: 1.7;
    }}

    li + li {{
      margin-top: 8px;
    }}

    .note {{
      background: var(--panel-soft);
      border-left: 4px solid var(--cyan-310);
      padding: 14px 16px;
      color: var(--text);
    }}

    code {{
      font-family: Consolas, "Courier New", monospace;
      font-size: 0.95em;
    }}
  </style>
</head>
<body>
  <header class="topbar">
    <div class="topbar-inner">
      <a href="/" aria-label="На главную">
        <span class="brand-logo-wrap">
          <img
            class="brand-logo"
            src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg"
            alt="СМС-ИТ"
          >
        </span>
      </a>
      <a class="back-link" href="/" target="_self" rel="noreferrer">Вернуться на главную</a>
    </div>
  </header>

  <main>
    <h1>Правила получения срезов</h1>
    <p class="lead">
      На этой странице собраны текущие правила, по которым приложение получает задачи из Redmine
      и записывает проектные срезы в базу данных.
    </p>

    <section class="panel">
      <h2>Какие проекты участвуют</h2>
      <ul>
        <li>В загрузку попадают только проекты, у которых в таблице <code>Проекты в базе данных</code> включен флажок <code>Вкл.</code>.</li>
        <li>Для автоматического общего запуска берутся только проекты, у которых на текущую календарную дату еще нет среза.</li>
        <li>При ручном запуске по одному проекту переснимается только выбранный проект.</li>
        <li>Если <code>Вкл.</code> выключен, срезы по проекту не загружаются.</li>
        <li>Если включены <code>Вкл.</code> и <code>Част.</code>, используется частичная загрузка задач.</li>
        <li>Если включен только <code>Вкл.</code>, загружаются все задачи проекта.</li>
      </ul>
    </section>

    <section class="panel">
      <h2>Какие задачи попадают в срез</h2>
      <ul>
        <li>Берутся только задачи самого проекта, без подпроектов: в запросах используется <code>subproject_id=!* </code>.</li>
        <li>При полной загрузке берутся все задачи проекта.</li>
        <li>При частичной загрузке всегда попадают все открытые задачи проекта.</li>
        <li>При частичной загрузке из закрытых задач попадают только задачи, закрытые начиная с <code>{previousYearStart}</code>.</li>
        <li>Если одна и та же задача подходит сразу под несколько правил, в срез она записывается один раз.</li>
      </ul>
    </section>

    <section class="panel">
      <h2>Какие данные по задачам сохраняются</h2>
      <ul>
        <li>Сохраняются основные поля задачи: трекер, статус, приоритет, исполнитель, версия, даты и проценты выполнения.</li>
        <li><code>Базовая оценка</code> читается из кастомного поля Redmine с названием <code>Базовая оценка</code>.</li>
        <li><code>План</code> берется из стандартного поля <code>estimated_hours</code>.</li>
        <li><code>Факт за год</code> считается по трудозатратам текущего года, а не за всю историю задачи.</li>
      </ul>
    </section>

    <section class="panel">
      <h2>Как срез записывается в базу</h2>
      <ul>
        <li>Сначала приложение полностью получает задачи и трудозатраты из Redmine.</li>
        <li>Только после полного получения данных по проекту создается запись среза и строки задач в базе.</li>
        <li>За одни сутки у проекта хранится только один срез.</li>
        <li>Дата среза хранится отдельно от времени, поэтому повторно автоматом тот же проект за те же сутки не переснимается.</li>
      </ul>
    </section>

    <section class="panel note">
      Если правила получения будут меняться, эта страница должна обновляться вместе с кодом, чтобы описание всегда совпадало с фактической логикой.
    </section>
  </main>
</body>
</html>"""


def buildLatestSnapshotIssuesPageClean(projectRedmineId: int, capturedForDate: str | None = None) -> str:
    snapshotPayload = getFilteredSnapshotIssuesForProjectByDate(
        projectRedmineId,
        capturedForDate,
        page=1,
        pageSize=1000,
    )
    snapshotRun = snapshotPayload["snapshot_run"]
    issues = snapshotPayload["issues"]
    availableDates = [str(value) for value in snapshotPayload.get("available_dates") or []]
    requestedCapturedForDate = str(capturedForDate or "").strip()
    usedEarlierSnapshot = False
    fallbackCapturedForDate = ""

    if snapshotRun is None and requestedCapturedForDate and availableDates:
        try:
            requestedSnapshotDate = date.fromisoformat(requestedCapturedForDate)
        except ValueError:
            requestedSnapshotDate = None
        if requestedSnapshotDate is not None:
            earlierDates: list[str] = []
            for dateValue in availableDates:
                try:
                    candidateDate = date.fromisoformat(dateValue)
                except ValueError:
                    continue
                if candidateDate < requestedSnapshotDate:
                    earlierDates.append(dateValue)
            if earlierDates:
                earlierDates.sort(reverse=True)
                fallbackCapturedForDate = earlierDates[0]
                snapshotPayload = getFilteredSnapshotIssuesForProjectByDate(
                    projectRedmineId,
                    fallbackCapturedForDate,
                    page=1,
                    pageSize=1000,
                )
                snapshotRun = snapshotPayload["snapshot_run"]
                issues = snapshotPayload["issues"]
                availableDates = [str(value) for value in snapshotPayload.get("available_dates") or []]
                usedEarlierSnapshot = snapshotRun is not None

    storedProjects = listStoredProjects()
    storedProject = next(
        (item for item in storedProjects if int(item.get("redmine_id") or 0) == projectRedmineId),
        None,
    )
    storedProjectIdentifierRaw = str((storedProject or {}).get("identifier") or "").strip()

    if snapshotRun is None:
        optionsHtml = ['<option value="">Последний срез</option>']
        for dateValue in availableDates:
            selectedAttr = " selected" if dateValue == requestedCapturedForDate else ""
            optionsHtml.append(f'<option value="{escape(dateValue)}"{selectedAttr}>{escape(dateValue)}</option>')
        navPanelHtml = buildProjectContextNavPanel(
            projectRedmineId,
            storedProjectIdentifierRaw,
            currentPage="snapshots",
        )
        return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Задачи среза проекта</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    body {{ margin: 0; font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: #ffffff; color: #16324a; }}
    main {{ max-width: 1200px; margin: 0 auto; padding: 24px 20px 48px; }}
    {buildProjectContextNavCss()}
    h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.5rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
    .meta {{ color: #64798d; margin: 0 0 24px; }}
    .meta-strong {{ color: #52cee6; font-weight: 800; }}
    .toolbar {{ display: flex; gap: 12px; align-items: flex-end; flex-wrap: wrap; margin: 0 0 24px; }}
    .toolbar label {{ display: flex; flex-direction: column; gap: 6px; font-weight: 600; color: #16324a; }}
    .toolbar select {{ min-width: 220px; border: 1px solid #d9e5eb; border-radius: 6px; padding: 10px 12px; font: inherit; }}
    .toolbar button {{ border: 1px solid #d9e5eb; border-radius: 6px; padding: 10px 16px; font: inherit; font-weight: 600; cursor: pointer; background: #eef2f5; color: #16324a; }}
  </style>
</head>
<body>
    <main>
      {navPanelHtml}
      <h1>Задачи среза проекта</h1>
      <form method="get" class="toolbar">
        <label for="capturedForDate">Дата среза</label>
        <select id="capturedForDate" name="captured_for_date">
          <option value="">Последний срез</option>
          {optionsHtml}
        </select>
        <button type="submit">Показать</button>
      </form>
      <p class="meta">Для проекта с ID {projectRedmineId} срезы пока не найдены.</p>
    </main>
  </body>
</html>"""

    issueRowsHtml = ['<tr><td colspan="19">Загружаем задачи...</td></tr>']

    summaryView = buildSnapshotSummaryView(snapshotPayload.get("summary"))
    totalBaselineEstimateHours = summaryView["baseline_estimate_hours"]
    totalEstimatedHours = summaryView["estimated_hours"]
    totalRiskEstimateHours = summaryView["risk_estimate_hours"]
    totalSpentHours = summaryView["spent_hours"]
    totalSpentHoursYear = summaryView["spent_hours_year"]
    developmentEstimateHours = summaryView["development_estimated_hours"]
    developmentRiskEstimateHours = summaryView["development_risk_estimate_hours"]
    developmentSpentHours = summaryView["development_spent_hours"]
    developmentSpentHoursYear = summaryView["development_spent_hours_year"]
    developmentProcessEstimateHours = summaryView["development_process_estimated_hours"]
    developmentProcessSpentHours = summaryView["development_process_spent_hours"]
    developmentProcessSpentHoursYear = summaryView["development_process_spent_hours_year"]
    bugEstimateHours = summaryView["bug_estimated_hours"]
    bugSpentHours = summaryView["bug_spent_hours"]
    bugSpentHoursYear = summaryView["bug_spent_hours_year"]
    featureBaselineEstimateHours = summaryView["feature_baseline_estimate_hours"]
    featureEstimatedHours = summaryView["feature_estimated_hours"]
    featureSpentHours = summaryView["feature_spent_hours"]
    featureSpentHoursYear = summaryView["feature_spent_hours_year"]
    featureBaselineEstimateClass = "summary-feature-control-zero"
    featureEstimatedClass = "summary-feature-control-zero" if featureEstimatedHours == 0 else "summary-feature-control-alert"
    featureSpentYearClass = "summary-feature-control-zero" if featureSpentHoursYear == 0 else "summary-feature-control-alert"
    featureSpentClass = "summary-feature-control-zero" if featureSpentHours == 0 else "summary-feature-control-alert"

    projectName = escape(str(snapshotRun.get("project_name") or "—"))
    projectNameRaw = str(snapshotRun.get("project_name") or "—")
    capturedForDateRaw = str(snapshotRun.get("captured_for_date") or "")
    capturedForDate = escape(capturedForDateRaw or "—")
    selectedDate = capturedForDateRaw
    snapshotReportYear: int | None = None
    if capturedForDateRaw:
        try:
            snapshotReportYear = date.fromisoformat(capturedForDateRaw).year
        except ValueError:
            snapshotReportYear = None
    projectIdentifierRaw = str(
        snapshotRun.get("project_identifier")
        or (storedProject.get("identifier") if storedProject else "")
    ).strip()
    snapshotPayload = enrichSnapshotPayloadWithFeatureForecasts(snapshotPayload, projectIdentifierRaw)
    issues = snapshotPayload["issues"]
    projectIdentifier = escape(projectIdentifierRaw or "—")
    planningProjects = (
        listPlanningProjectsByRedmineIdentifier(projectIdentifierRaw) if projectIdentifierRaw else []
    )
    totalPlanningBaselineEstimateHours = sum(float(project.get("baseline_estimate_hours") or 0) for project in planningProjects)
    totalPlanningDevelopmentHours = sum(float(project.get("development_hours") or 0) for project in planningProjects)

    def normalizeSnapshotPlanningHours(value: object) -> float | None:
        if value in (None, ""):
            return None
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def resolveSnapshotPlanningReportYearHours(project: dict[str, object]) -> float | None:
        if snapshotReportYear is None:
            return None
        for suffix in ("1", "2", "3"):
            yearValue = project.get(f"year_{suffix}")
            hoursValue = project.get(f"hours_{suffix}")
            if yearValue in (None, ""):
                continue
            try:
                normalizedYear = int(yearValue)
            except (TypeError, ValueError):
                continue
            if normalizedYear == snapshotReportYear:
                try:
                    return float(hoursValue) if hoursValue not in (None, "") else None
                except (TypeError, ValueError):
                    return None
        return None

    def resolveSnapshotPlanningReportYearLimitHours(project: dict[str, object]) -> float | None:
        reportYearHours = resolveSnapshotPlanningReportYearHours(project)
        if reportYearHours is not None:
            return reportYearHours
        return normalizeSnapshotPlanningHours(project.get("development_hours"))

    planningReportYearValues = [resolveSnapshotPlanningReportYearLimitHours(project) for project in planningProjects]
    totalPlanningReportYearHours = (
        sum(float(value or 0) for value in planningReportYearValues)
        if any(value not in (None, "") for value in planningReportYearValues)
        else None
    )
    planningUseRiskPlan = resolveSnapshotUseRiskPlan(planningProjects)
    planningUseRiskPlanAny = any(bool(project.get("use_risk_plan")) for project in planningProjects)
    selectedUseRiskPlan = planningUseRiskPlan
    useRiskPlanDefaultLabelClass = " planning-checkbox-default" if planningUseRiskPlanAny and not planningUseRiskPlan else ""
    planningProjectsTextHtml = buildPlanningProjectsPanelHtml(
        projectIdentifierRaw,
        projectNameRaw,
        planningProjects,
        reportYear=snapshotReportYear,
    )
    snapshotDynamicSourcePayload = enrichSnapshotPayloadWithFeatureForecasts(
        listFilteredSnapshotIssuesForProjectByDate(projectRedmineId, capturedForDateRaw),
        projectIdentifierRaw,
    )
    snapshotDynamicSummary = buildSnapshotDynamicSummary(snapshotDynamicSourcePayload.get("issues"))
    snapshotWeeklyDeveloperLoad = buildSnapshotWeeklyDeveloperLoad(projectRedmineId, capturedForDateRaw)
    snapshotDynamicMetrics = snapshotDynamicSummary["risk" if selectedUseRiskPlan else "default"]
    snapshotDevelopmentTotals = buildSnapshotDevelopmentTotalMetrics(
        snapshotPayload.get("summary"),
        snapshotDynamicMetrics,
    )
    snapshotPageUrl = f"/projects/{projectRedmineId}/latest-snapshot-issues"
    if selectedDate:
        snapshotPageUrl += f"?captured_for_date={quote(selectedDate)}"
    comparePageUrl = f"/projects/{projectRedmineId}/compare-snapshots"
    if selectedDate:
        comparePageUrl += f"?right_date={quote(selectedDate)}"
    navPanelHtml = buildProjectContextNavPanel(
        projectRedmineId,
        projectIdentifierRaw,
        currentPage="snapshots",
        snapshotUrl=snapshotPageUrl,
        compareUrl=comparePageUrl,
    )
    initialIssuesJson = json.dumps(issues, ensure_ascii=False, default=str)
    initialSummaryJson = json.dumps(summaryView, ensure_ascii=False, default=str)
    initialSnapshotDynamicSummaryJson = json.dumps(snapshotDynamicSummary, ensure_ascii=False, default=str)
    initialSnapshotWeeklyDeveloperLoadJson = json.dumps(snapshotWeeklyDeveloperLoad, ensure_ascii=False, default=str)
    initialFilterOptionsJson = json.dumps(snapshotPayload.get("filter_options") or {}, ensure_ascii=False, default=str)
    initialFilteredIssues = int(snapshotPayload.get("total_filtered_issues") or 0)
    initialTotalIssues = int(snapshotPayload.get("total_all_issues") or 0)
    initialPage = int(snapshotPayload.get("page") or 1)
    initialTotalPages = int(snapshotPayload.get("total_pages") or 1)
    initialPageSize = int(snapshotPayload.get("page_size") or 1000)
    optionsHtml = ["<option value=\"\">Последний срез</option>"]
    for dateValue in availableDates:
        selectedAttr = " selected" if dateValue == selectedDate else ""
        optionsHtml.append(f'<option value="{escape(dateValue)}"{selectedAttr}>{escape(dateValue)}</option>')

    def buildSnapshotWeeklyTimeEntriesUrl(row: dict[str, object]) -> str:
        queryParts: list[str] = []
        queryParts.append(f"project_redmine_id={quote(str(projectRedmineId))}")
        weekStart = str(row.get("week_start") or "").strip()
        weekEnd = str(row.get("week_end") or "").strip()
        if capturedForDateRaw:
            queryParts.append(f"captured_for_date={quote(capturedForDateRaw)}")
        if weekStart:
            queryParts.append(f"date_from={quote(weekStart)}")
        if weekEnd:
            queryParts.append(f"date_to={quote(weekEnd)}")
        queryString = "&".join(queryParts)
        return "/time-entries" + (f"?{queryString}" if queryString else "")

    weeklyLoadWeekCellsHtml = "".join(
        f'<th scope="col">{escape(str(row.get("label") or "—"))}</th>'
        for row in snapshotWeeklyDeveloperLoad
    )
    weeklyLoadDeveloperCellsHtml = "".join(
        f'<td><a class="snapshot-weekly-link" href="{escape(buildSnapshotWeeklyTimeEntriesUrl(row))}" target="_blank" rel="noreferrer">{formatPageHours(row.get("developers"))}</a></td>'
        for row in snapshotWeeklyDeveloperLoad
    )
    latestWeeklyDeveloperCount = (
        float(snapshotWeeklyDeveloperLoad[-1].get("developers") or 0)
        if snapshotWeeklyDeveloperLoad
        else 0.0
    )
    latestWeeklyDeveloperCountValue = f"{latestWeeklyDeveloperCount:.2f}"

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Задачи среза проекта</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
    <style>
      :root {{
        color-scheme: light;
        --bg: #ffffff;
        --panel: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue: #375d77;
      --orange: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }}
      * {{ box-sizing: border-box; }}
      body {{ margin: 0; font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: var(--bg); color: var(--text); }}
      main {{ max-width: 1440px; margin: 0 auto; padding: 24px 20px 48px; }}
      {buildProjectContextNavCss()}
      .toolbar {{ display: flex; flex-direction: column; gap: 12px; align-items: stretch; margin: 0 0 16px; }}
      .toolbar-row {{ display: flex; gap: 12px; align-items: center; flex-wrap: wrap; }}
      .toolbar-row.primary {{ align-items: flex-start; }}
      .toolbar-row.secondary {{ justify-content: flex-start; }}
      .toolbar button {{
        background: #eef2f5;
        color: var(--text);
        border: 1px solid var(--line);
        box-shadow: none;
      }}
      .snapshot-time-entries-button {{
        background: #ffc600 !important;
        color: #16324a !important;
        border-color: #e0ad00 !important;
      }}
      .snapshot-time-entries-button:hover {{
        background: #f0bb00 !important;
      }}
      .toolbar button:hover {{
        background: #e4eaef;
      }}
      h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
      .meta-strong {{ color: #33bdd8; font-weight: 400; }}
      form {{ display: flex; gap: 10px; align-items: center; margin: 0; flex-wrap: wrap; }}
      label {{ font-weight: 600; }}
      select,
      input[type="number"] {{ border: 1px solid var(--line); border-radius: 6px; padding: 8px 10px; font: inherit; }}
      button {{ border: 0; border-radius: 6px; padding: 10px 14px; font: inherit; font-weight: 600; cursor: pointer; background: #ff6c0e; color: #ffffff; }}
      .secondary-button {{ background: #375d77; color: #ffffff; }}
      .meta {{ color: var(--muted); margin: 0 0 24px; font-size: 1rem; }}
      .meta-warning {{ color: #d54343; font-weight: 700; }}
      {buildPlanningProjectsPanelCss()}
      .field-checkbox-label {{
        display: inline-flex;
        align-items: center;
        gap: 10px;
        font-weight: 700;
        min-height: 44px;
      }}
      .field-checkbox-label.planning-checkbox-default {{
        color: #d9534f;
      }}
      .snapshot-planning-option {{
        margin: -4px 0 18px;
        display: flex;
        align-items: center;
        gap: 12px;
        flex-wrap: wrap;
      }}
      .toolbar-row.primary form {{ display: flex; flex-direction: column; align-items: flex-start; gap: 6px; }}
      .toolbar-row.primary > button {{ align-self: flex-end; }}
      .page-size-label {{
        display: flex;
        flex-direction: column;
        align-items: flex-start;
        gap: 6px;
        font-weight: 600;
        color: var(--text);
      }}
      .snapshot-date-label-text {{
        display: flex;
        align-items: center;
        gap: 8px;
        flex-wrap: wrap;
      }}
      .snapshot-date-warning {{ margin-top: 0; font-size: inherit; font-weight: inherit; }}
      .action-status {{ color: var(--muted); margin: 0 0 18px; min-height: 22px; }}
      .snapshot-capacity-panel {{
        display: grid;
        grid-template-columns: minmax(0, 1fr) minmax(437px, 562px);
        gap: 16px;
        align-items: stretch;
        margin: 0 0 20px;
      }}
      .snapshot-capacity-table {{
        width: 100%;
        border-collapse: collapse;
        border: 1px solid var(--line);
        background: #ffffff;
      }}
      .snapshot-capacity-table th,
      .snapshot-capacity-table td {{
        position: static;
        border: 1px solid var(--line);
        padding: 10px 12px;
        text-align: center;
        vertical-align: middle;
      }}
      .snapshot-capacity-table th:first-child {{
        width: 180px;
        text-align: left;
        color: #375d77;
        background: #f3f7fa;
      }}
      .snapshot-capacity-table th:not(:first-child) {{
        position: static;
        color: var(--text);
        background: #ffffff;
        text-transform: none;
        font-size: 0.95rem;
      }}
      .snapshot-weekly-link {{
        color: inherit;
        text-decoration: underline;
        text-decoration-style: dotted;
        text-decoration-color: rgba(55, 93, 119, 0.45);
        text-underline-offset: 4px;
      }}
      .snapshot-weekly-link:hover {{
        color: #375d77;
        text-decoration-color: #375d77;
      }}
      .snapshot-capacity-card {{
        border: 1px solid var(--line);
        border-radius: 8px;
        background: #f8fbfd;
        padding: 14px;
      }}
      .snapshot-deadline-card {{
        display: grid;
        gap: 10px;
        align-content: center;
      }}
      .snapshot-deadline-controls {{
        display: flex;
        gap: 8px;
        align-items: center;
        flex-wrap: nowrap;
      }}
      .snapshot-deadline-input-group {{
        display: flex;
        align-items: center;
        gap: 6px;
        white-space: nowrap;
      }}
      .snapshot-developer-count-input {{
        width: 75px;
      }}
      .snapshot-deadline-card .secondary-button {{
        width: 150px;
        padding-left: 8px;
        padding-right: 8px;
        white-space: nowrap;
      }}
      .snapshot-deadline-result {{
        min-height: 24px;
        color: #375d77;
        font-weight: 700;
      }}
      @media (max-width: 900px) {{
        .snapshot-capacity-panel {{ grid-template-columns: 1fr; }}
      }}
      .summary-block {{ margin: 0 0 20px; }}
      .summary-table {{ width: 100%; border-collapse: collapse; table-layout: fixed; border: 1px solid var(--line); }}
      .summary-table th,
      .summary-table td {{ border: 1px solid var(--line); padding: 12px 10px; vertical-align: middle; }}
      .summary-table th:first-child,
      .summary-table td:first-child {{ width: 12%; }}
      .summary-table thead th {{ position: static; background: #ffffff; color: var(--text); text-transform: none; font-size: 0.98rem; letter-spacing: 0; }}
      .summary-table .summary-group-head th {{ text-align: center; }}
      .summary-table tbody th {{ background: #ffffff; color: var(--text); text-transform: none; font-size: 1rem; font-weight: 500; }}
      .summary-table .summary-metric {{ text-align: right; font-size: 1.02rem; font-weight: 400; color: #173b5a; white-space: nowrap; }}
      .summary-table .summary-percent {{ font-weight: 700; }}
      .summary-table .summary-empty {{ background: #ffffff; }}
      .summary-table .summary-rowspan-head {{ text-align: center; vertical-align: middle; }}
      .summary-table .summary-feature-control-zero {{ color: #b8c3cf; }}
      .summary-table .summary-feature-control-alert {{ color: #d54343; font-weight: 700; }}
      .summary-table .summary-section-row th,
      .summary-table th.summary-section-row {{
        background: #f3f7fa;
        color: #375d77;
        font-size: 0.95rem;
        font-weight: 700;
        letter-spacing: 0.01em;
        padding-top: 8px;
        padding-bottom: 8px;
      }}
      .summary-legend {{
        margin: 10px 0 0;
        color: var(--muted);
        font-size: 0.92rem;
        line-height: 1.45;
      }}
      .filter-input-table,
      .filter-select-table,
      .filter-number-value,
      .filter-number-op {{ width: 100%; border: 1px solid var(--line); border-radius: 6px; padding: 5px 7px; font-size: 0.82rem; line-height: 1.2; background: #ffffff; color: var(--text); }}
      .filter-select-table {{ min-height: 72px; }}
      .filter-number-op,
      .filter-number-value {{ width: 45px; }}
      .filter-number-value {{
        appearance: textfield;
        -moz-appearance: textfield;
      }}
      .filter-number-value::-webkit-outer-spin-button,
      .filter-number-value::-webkit-inner-spin-button {{
        -webkit-appearance: none;
        margin: 0;
      }}
      .filter-number-wrap {{ display: flex; flex-direction: column; align-items: flex-start; gap: 4px; }}
      .filter-head th {{ top: var(--snapshot-filter-top, 36px); background: #f7fbfc; padding-top: 5px; padding-bottom: 5px; z-index: 3; text-transform: none; box-shadow: inset 0 1px 0 #d9e5eb; }}
      .filter-reset-wrap {{ display: flex; justify-content: space-between; align-items: center; gap: 10px; margin: 0 0 10px; flex-wrap: wrap; }}
      .table-actions {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }}
      .filter-reset-button {{ background: #375d77; color: #ffffff; transition: background 120ms ease, color 120ms ease, border-color 120ms ease; }}
      .filter-reset-button.is-inactive {{
        background: #eef2f5;
        color: #8a98a8;
        border: 1px solid #d9e5eb;
      }}
      .filter-reset-button.is-inactive:hover {{
        background: #eef2f5;
      }}
      .csv-export-button {{ background: #375d77; color: #ffffff; }}
      .filter-tip {{ color: var(--muted); font-size: 0.92rem; }}
      .page-size-input {{ width: 110px; }}
      .pagination-wrap {{ display: flex; justify-content: space-between; align-items: center; gap: 12px; margin: 0 0 12px; flex-wrap: wrap; }}
      .pagination-buttons {{ display: flex; gap: 8px; align-items: center; }}
      .pagination-info {{ color: var(--muted); font-size: 0.94rem; }}
      .table-wrap {{ position: relative; min-height: 420px; overflow: auto; border: 1px solid var(--line); border-radius: 8px; }}
      .snapshot-loading-overlay {{
        position: fixed;
        inset: 0;
        display: flex;
        align-items: center;
        justify-content: center;
        gap: 14px;
        background: rgba(22, 50, 74, 0.22);
        backdrop-filter: blur(1px);
        z-index: 9999;
        opacity: 0;
        pointer-events: none;
        transition: opacity 140ms ease;
      }}
      .snapshot-loading-overlay.is-visible {{
        opacity: 1;
        pointer-events: auto;
      }}
      .snapshot-loading-spinner {{
        width: 40px;
        height: 40px;
        border-radius: 50%;
        border: 4px solid rgba(255, 255, 255, 0.5);
        border-top-color: #52cee6;
        animation: snapshot-spin 0.8s linear infinite;
      }}
      .snapshot-loading-text {{
        padding: 12px 16px;
        border-radius: 12px;
        background: rgba(255, 255, 255, 0.96);
        color: #16324a;
        font-weight: 700;
        box-shadow: 0 18px 42px rgba(22, 50, 74, 0.18);
      }}
      @keyframes snapshot-spin {{
        to {{ transform: rotate(360deg); }}
      }}
      table {{ width: 100%; border-collapse: separate; border-spacing: 0; background: var(--panel); }}
      #snapshotIssuesTable {{ min-width: 2550px; table-layout: auto; }}
      th, td {{ text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--line); vertical-align: top; }}
      th {{ position: sticky; top: 0; z-index: 4; background: #eef6f7; color: #426179; text-transform: uppercase; font-size: 0.74rem; line-height: 1.15; }}
      #snapshotIssuesTable thead th {{ top: 0; }}
      tr:last-child td {{ border-bottom: 0; }}
      .mono {{ font-family: Consolas, "Courier New", monospace; font-size: 0.95rem; white-space: nowrap; }}
      .issue-link {{ color: var(--blue); text-decoration: none; border-bottom: 1px dashed currentColor; font-weight: 700; }}
      .issue-link:hover {{ color: var(--orange); border-bottom-style: solid; }}
      .subject-col {{ width: 546px; min-width: 546px; max-width: 546px; white-space: normal; word-break: break-word; }}
      .tracker-col {{ width: 170px; min-width: 170px; max-width: 170px; white-space: normal; word-break: break-word; }}
      .status-col {{ width: 170px; min-width: 170px; max-width: 170px; white-space: normal; word-break: break-word; }}
      .baseline-col {{ width: 94px; min-width: 94px; max-width: 94px; white-space: normal; word-break: break-word; }}
      .volume-col {{ width: 118px; min-width: 118px; max-width: 118px; white-space: normal; word-break: break-word; }}
      .risk-volume-col {{ width: 154px; min-width: 154px; max-width: 154px; white-space: normal; word-break: break-word; }}
      .remaining-col {{ width: 118px; min-width: 118px; max-width: 118px; white-space: normal; word-break: break-word; }}
      .risk-remaining-col {{ width: 154px; min-width: 154px; max-width: 154px; white-space: normal; word-break: break-word; }}
      .forecast-col {{ width: 118px; min-width: 118px; max-width: 118px; white-space: normal; word-break: break-word; }}
      .risk-forecast-col {{ width: 154px; min-width: 154px; max-width: 154px; white-space: normal; word-break: break-word; }}
      .spent-col {{ width: 94px; min-width: 94px; max-width: 94px; white-space: normal; word-break: break-word; }}
      .spent-year-col {{ width: 94px; min-width: 94px; max-width: 94px; white-space: normal; word-break: break-word; }}
      .closed-col {{ width: 190px; min-width: 190px; max-width: 190px; white-space: normal; word-break: break-word; }}
      .version-col {{ width: 360px; min-width: 360px; max-width: 360px; white-space: normal; word-break: break-word; }}
      .snapshot-group-row td {{
        background: #f3f7fa;
        color: #16324a;
        font-weight: 400;
        border-bottom: 1px solid var(--line);
      }}
      .snapshot-group-cell {{
        padding-top: 14px;
        padding-bottom: 14px;
      }}
      .snapshot-group-label {{
        display: inline-flex;
        align-items: center;
        gap: 8px;
        flex-wrap: wrap;
      }}
      .snapshot-group-kind {{
        display: inline-flex;
        align-items: center;
        justify-content: center;
        min-height: 22px;
        padding: 2px 8px;
        border-radius: 999px;
        background: #dfe9ef;
        color: #375d77;
        font-size: 0.78rem;
        font-weight: 700;
      }}
      .snapshot-group-subject {{
        font-weight: 700;
      }}
      .snapshot-group-id {{
        display: inline-flex;
        flex-direction: column;
        align-items: flex-start;
        gap: 4px;
      }}
      .snapshot-group-id-label {{
        font-size: 0.78rem;
        font-weight: 700;
        color: #64798d;
        text-transform: uppercase;
        letter-spacing: 0.04em;
      }}
      .snapshot-group-id-empty {{
        color: #8ca0b2;
      }}
      .snapshot-group-metric {{
        font-weight: 400;
      }}
      .snapshot-child-subject {{
        display: inline-block;
        padding-left: calc(22px + (var(--snapshot-depth, 0) * 18px));
        position: relative;
      }}
      .snapshot-child-subject::before {{
        content: "";
        position: absolute;
        left: calc(8px + (var(--snapshot-depth, 0) * 18px));
        top: 0.8em;
        width: 8px;
        border-top: 1px solid #aabcca;
      }}
  </style>
    </head>
  <body>
    <main>
      {navPanelHtml}
      <h1>Задачи среза проекта</h1>
      <div class="toolbar">
        <div class="toolbar-row primary">
          <form method="get">
            <label for="capturedForDate"><span class="snapshot-date-label-text">Дата среза{f'<span class="meta-warning snapshot-date-warning">(Более ранний, чем запрошен)</span>' if usedEarlierSnapshot and fallbackCapturedForDate else ''}</span></label>
            <select id="capturedForDate" name="captured_for_date">
              {''.join(optionsHtml)}
            </select>
          </form>
          <label class="page-size-label" for="snapshotPageSizeInput">Задач на странице
            <input class="page-size-input" id="snapshotPageSizeInput" type="number" min="10" max="10000" step="10" value="{initialPageSize}">
          </label>
          <button type="button" class="secondary-button" id="exportSnapshotCsvButton">Выгрузить CSV</button>
          <button type="button" class="secondary-button snapshot-time-entries-button" id="viewSnapshotTimeEntriesButton">Списание времени</button>
        </div>
        <div class="toolbar-row secondary">
          <button type="button" id="deleteSnapshotButton">Удалить выбранный срез</button>
          <button type="button" id="recaptureSnapshotButton">Загрузить/обновить последний срез</button>
        </div>
      </div>
      <div class="action-status" id="snapshotActionStatus"></div>
      <div class="status-history" id="snapshotActionStatusHistory" hidden></div>
      <p class="meta">Проект в Redmine: <span class="meta-strong">{projectName}</span>. Идентификатор: <span class="meta-strong">{projectIdentifier}</span>. Дата среза: {capturedForDate}. По фильтру: <span id="filteredIssuesCount">{initialFilteredIssues}</span> из {initialTotalIssues}. На странице: <span id="pageIssuesCount">{len(issues)}</span>.</p>
      {planningProjectsTextHtml}
      <div class="snapshot-planning-option">
        <label class="field-checkbox-label{useRiskPlanDefaultLabelClass}" id="snapshotUseRiskPlanLabel" for="snapshotUseRiskPlanCheckbox">
          <input id="snapshotUseRiskPlanCheckbox" type="checkbox"{" checked" if selectedUseRiskPlan else ""}>
          <span>Использовать План с рисками</span>
        </label>
        <button type="button" class="secondary-button" id="applySnapshotPageSizeButton">Показать</button>
      </div>
      <div class="snapshot-capacity-panel">
        <div class="snapshot-capacity-card">
          <table class="snapshot-capacity-table" aria-label="Недельная загрузка программистов">
            <tbody>
              <tr id="snapshotWeeklyLoadWeeksRow">
                <th scope="row">Неделя</th>
                {weeklyLoadWeekCellsHtml}
              </tr>
              <tr id="snapshotWeeklyLoadDevelopersRow">
                <th scope="row">Количество программистов</th>
                {weeklyLoadDeveloperCellsHtml}
              </tr>
            </tbody>
          </table>
          <p class="summary-legend">Количество программистов = сумма часов списаний по задачам проекта за неделю / 40.</p>
        </div>
        <div class="snapshot-capacity-card snapshot-deadline-card">
          <div class="snapshot-deadline-controls">
            <label class="snapshot-deadline-input-group" for="snapshotDeveloperCountInput">Количество разработчиков
              <input class="snapshot-developer-count-input" id="snapshotDeveloperCountInput" type="number" min="0" step="0.1" value="{latestWeeklyDeveloperCountValue}">
            </label>
            <button type="button" class="secondary-button" id="calculateSnapshotDeadlineButton">Рассчитать срок</button>
          </div>
          <div class="snapshot-deadline-result" id="snapshotDeadlineResult">Дата завершения (остаток по заведенным задачам): —</div>
          <div class="snapshot-deadline-result" id="snapshotForecastDeadlineResult">Дата завершения (прогноз - факт): —</div>
        </div>
      </div>
      <div class="summary-block">
        <table class="summary-table">
          <thead>
            <tr class="summary-group-head">
              <th style="width: 12%"></th>
              <th colspan="3">Планирование</th>
              <th colspan="5">Год</th>
              <th class="summary-rowspan-head" rowspan="2">Остаток по заве- денным задачам</th>
              <th colspan="5">Весь проект</th>
            </tr>
            <tr>
              <th style="width: 12%"></th>
              <th>Базовая оценка</th>
              <th>План</th>
              <th>План с рисками</th>
              <th colspan="2">Факт (год)</th>
              <th>% (год)</th>
              <th>Прогноз на год</th>
              <th>Прогноз - факт</th>
              <th colspan="2">Факт (всего)</th>
              <th>% (всего)</th>
              <th>Объем</th>
              <th>Прогноз</th>
            </tr>
          </thead>
          <tbody>
              <tr>
                <th class="summary-section-row">1. Все задачи без фич</th>
                <td class="summary-empty"></td>
                <td class="summary-metric" id="summaryEstimated">{formatPageHours(totalEstimatedHours)}</td>
                <td class="summary-empty"></td>
                <td class="summary-metric" id="summarySpentYear" colspan="2">{formatPageHours(totalSpentHoursYear)}</td>
                <td class="summary-empty"></td>
                <td class="summary-empty"></td>
                <td class="summary-empty"></td>
                <td class="summary-empty"></td>
                <td class="summary-metric" id="summarySpent" colspan="2">{formatPageHours(totalSpentHours)}</td>
                <td class="summary-empty"></td>
                <td class="summary-empty"></td>
                <td class="summary-empty"></td>
            </tr>
            <tr class="summary-section-row">
              <th colspan="15">2. Разработка</th>
            </tr>
            <tr>
              <th>Разработка, ч</th>
              <td class="summary-metric" id="summaryBaselineEstimate" rowspan="2">{formatPageHours(totalBaselineEstimateHours)}</td>
              <td class="summary-metric" id="summaryDevelopmentEstimated">{formatPageHours(developmentEstimateHours)}</td>
              <td class="summary-metric" id="summaryDevelopmentRiskEstimate">{formatPageHours(developmentRiskEstimateHours)}</td>
              <td class="summary-metric" id="summaryDevelopmentSpentYear">{formatPageHours(developmentSpentHoursYear)}</td>
              <td class="summary-metric" id="summaryDevelopmentCombinedSpentYear" rowspan="2">{formatPageHours(summaryView["development_combined_spent_hours_year"])}</td>
              <td class="summary-empty" rowspan="2"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentRemaining">{formatPageHours(snapshotDynamicMetrics["development_remaining_hours"])}</td>
              <td class="summary-metric" id="summaryDevelopmentSpent">{formatPageHours(developmentSpentHours)}</td>
              <td class="summary-metric" id="summaryDevelopmentCombinedSpent" rowspan="2">{formatPageHours(summaryView["development_combined_spent_hours"])}</td>
              <td class="summary-metric summary-percent" id="summaryDevelopmentCoverageAll" rowspan="2">{formatPageHours(summaryView["development_coverage_all_percent"])}%</td>
              <td class="summary-metric" id="summaryDevelopmentVolume">{formatPageHours(snapshotDynamicMetrics["development_volume_hours"])}</td>
              <td class="summary-empty"></td>
            </tr>
            <tr>
              <th>Процессы разработки, ч</th>
              <td class="summary-metric" id="summaryDevelopmentProcessEstimated">{formatPageHours(developmentProcessEstimateHours)}</td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentProcessSpentYear">{formatPageHours(developmentProcessSpentHoursYear)}</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentProcessSpent">{formatPageHours(developmentProcessSpentHours)}</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
            </tr>
            <tr>
              <th>Ошибка, ч</th>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryBugEstimated">{formatPageHours(bugEstimateHours)}</td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryBugSpentYear" colspan="2">{formatPageHours(bugSpentHoursYear)}</td>
              <td class="summary-metric summary-percent" id="summaryBugShareYear">{formatPageHours(summaryView["bug_share_year_percent"])}%</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryBugRemaining">{formatPageHours(snapshotDynamicMetrics["bug_remaining_hours"])}</td>
              <td class="summary-metric" id="summaryBugSpent" colspan="2">{formatPageHours(bugSpentHours)}</td>
              <td class="summary-metric summary-percent" id="summaryBugShareAll">{formatPageHours(summaryView["bug_share_all_percent"])}%</td>
              <td class="summary-metric" id="summaryBugVolume">{formatPageHours(snapshotDynamicMetrics["bug_volume_hours"])}</td>
              <td class="summary-empty"></td>
            </tr>
            <tr>
              <th>Итого по разработке</th>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentTotalEstimated">{formatPageHours(summaryView["development_total_estimated_hours"])}</td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentGrandSpentYear" colspan="2" data-hours="{float(summaryView["development_grand_spent_hours_year"] or 0)}">{formatPageHours(summaryView["development_grand_spent_hours_year"])}</td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentYearForecast" data-hours="{snapshotDevelopmentTotals["development_forecast_year_hours"]}">{formatPageHours(snapshotDevelopmentTotals["development_forecast_year_hours"])}</td>
              <td class="summary-metric" id="summaryDevelopmentYearForecastMinusFact" data-hours="{snapshotDevelopmentTotals["development_forecast_minus_fact_year_hours"]}">{formatPageHours(snapshotDevelopmentTotals["development_forecast_minus_fact_year_hours"])}</td>
              <td class="summary-metric" id="summaryDevelopmentTotalRemaining" data-hours="{snapshotDevelopmentTotals["development_remaining_hours"]}">{formatPageHours(snapshotDevelopmentTotals["development_remaining_hours"])}</td>
              <td class="summary-metric" id="summaryDevelopmentGrandSpent" colspan="2" data-hours="{float(summaryView["development_grand_spent_hours"] or 0)}">{formatPageHours(summaryView["development_grand_spent_hours"])}</td>
              <td class="summary-empty"></td>
              <td class="summary-metric" id="summaryDevelopmentTotalVolume">{formatPageHours(snapshotDynamicMetrics["development_total_volume_hours"])}</td>
              <td class="summary-metric" id="summaryDevelopmentTotalForecast" data-hours="{snapshotDevelopmentTotals["development_forecast_total_hours"]}">{formatPageHours(snapshotDevelopmentTotals["development_forecast_total_hours"])}</td>
            </tr>
            <tr>
              <th class="summary-section-row">3. Фичи</th>
              <td class="summary-metric {featureBaselineEstimateClass}" id="summaryFeatureBaselineEstimate">{formatPageHours(featureBaselineEstimateHours)}</td>
              <td class="summary-metric {featureEstimatedClass}" id="summaryFeatureEstimated">{formatPageHours(featureEstimatedHours)}</td>
              <td class="summary-empty"></td>
              <td class="summary-metric {featureSpentYearClass}" id="summaryFeatureSpentYear" colspan="2">{formatPageHours(featureSpentHoursYear)}</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-metric {featureSpentClass}" id="summaryFeatureSpent" colspan="2">{formatPageHours(featureSpentHours)}</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
            </tr>
            <tr>
              <th class="summary-section-row">4. Лимиты по разработке с багами</th>
              <td class="summary-metric">{formatPageHours(totalPlanningBaselineEstimateHours)}</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty" colspan="2"></td>
              <td class="summary-empty"></td>
              <td class="summary-metric">{formatPageHours(totalPlanningReportYearHours) if totalPlanningReportYearHours is not None else "—"}</td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty" colspan="2"></td>
              <td class="summary-empty"></td>
              <td class="summary-empty"></td>
              <td class="summary-metric">{formatPageHours(totalPlanningDevelopmentHours)}</td>
            </tr>
          </tbody>
        </table>
        <p class="summary-legend">Легенда: Прогноз на год = Прогноз - Факт (всего) + Факт (год).</p>
      </div>
      <div class="filter-reset-wrap">
        <span class="filter-tip">Фильтры применяются к таблице и суммам выше. Суммы считаются по всем задачам, удовлетворяющим фильтру, а не только по текущей странице.</span>
        <div class="table-actions">
          <button type="button" class="filter-reset-button is-inactive" id="resetSnapshotFiltersButton">Сбросить фильтр</button>
        </div>
      </div>
      <div class="pagination-wrap">
        <div class="pagination-buttons">
          <button type="button" class="secondary-button" id="snapshotPrevPageButton">← Назад</button>
          <button type="button" class="secondary-button" id="snapshotNextPageButton">Вперед →</button>
        </div>
        <div class="pagination-info" id="snapshotPaginationInfo">Страница {initialPage} из {initialTotalPages}</div>
      </div>
      <div class="table-wrap">
        <table id="snapshotIssuesTable">
        <thead>
          <tr>
            <th>ID</th>
            <th class="subject-col">Тема</th>
            <th class="tracker-col">Трекер</th>
            <th class="status-col">Статус</th>
            <th>Готово, %</th>
            <th class="baseline-col">Базовая оценка, ч</th>
            <th>План, ч</th>
            <th>План с рисками, ч</th>
            <th class="spent-col">Факт всего, ч</th>
            <th class="spent-year-col">Факт за год, ч</th>
            <th class="volume-col">Объем, ч</th>
            <th class="risk-volume-col">Объем (для Плана с рисками), ч</th>
            <th class="remaining-col">Остаток, ч</th>
            <th class="risk-remaining-col">Остаток (для Плана с рисками), ч</th>
            <th class="forecast-col">Прогноз, ч</th>
            <th class="risk-forecast-col">Прогноз (для Плана с рисками), ч</th>
            <th class="closed-col">Закрыта</th>
            <th>Исполнитель</th>
            <th class="version-col">Версия</th>
          </tr>
          <tr class="filter-head">
            <th><input class="filter-input-table" type="text" data-filter-key="issueId" data-filter-role="text"></th>
            <th><input class="filter-input-table" type="text" data-filter-key="subject" data-filter-role="text"></th>
<th class="tracker-col"><select class="filter-select-table" multiple size="3" data-filter-key="tracker" data-filter-role="multi"></select></th>
<th class="status-col"><select class="filter-select-table" multiple size="3" data-filter-key="status" data-filter-role="multi"></select></th>
            <th><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="doneRatio" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="1" data-filter-key="doneRatio" data-filter-role="value"></div></th>
            <th class="baseline-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="baseline" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="baseline" data-filter-role="value"></div></th>
            <th><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="estimated" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="estimated" data-filter-role="value"></div></th>
            <th><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="risk" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="risk" data-filter-role="value"></div></th>
            <th class="spent-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="spent" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="spent" data-filter-role="value"></div></th>
            <th class="spent-year-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="spentYear" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="spentYear" data-filter-role="value"></div></th>
            <th class="volume-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="volume" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="volume" data-filter-role="value"></div></th>
            <th class="risk-volume-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="riskVolume" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="riskVolume" data-filter-role="value"></div></th>
            <th class="remaining-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="remaining" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="remaining" data-filter-role="value"></div></th>
            <th class="risk-remaining-col"><div class="filter-number-wrap"><select class="filter-number-op" data-filter-key="riskRemaining" data-filter-role="op"><option value="">—</option><option value=">">></option><option value="<"><</option><option value="=">=</option></select><input class="filter-number-value" type="number" step="0.1" data-filter-key="riskRemaining" data-filter-role="value"></div></th>
            <th class="forecast-col"></th>
            <th class="risk-forecast-col"></th>
            <th class="closed-col"><input class="filter-input-table" type="text" data-filter-key="closedOn" data-filter-role="text"></th>
            <th><input class="filter-input-table" type="text" data-filter-key="assignedTo" data-filter-role="text"></th>
            <th class="version-col"><input class="filter-input-table" type="text" data-filter-key="fixedVersion" data-filter-role="text"></th>
          </tr>
        </thead>
        <tbody id="snapshotIssuesTableBody">
          {''.join(issueRowsHtml)}
        </tbody>
      </table>
      <div class="snapshot-loading-overlay" id="snapshotLoadingOverlay" aria-hidden="true">
        <span class="snapshot-loading-spinner" aria-hidden="true"></span>
        <span class="snapshot-loading-text">Обновляем таблицу...</span>
      </div>
    </div>
    <script>
      const snapshotActionStatus = document.getElementById("snapshotActionStatus");
      const snapshotActionStatusHistory = document.getElementById("snapshotActionStatusHistory");
      const capturedForDateSelect = document.getElementById("capturedForDate");
      const filteredIssuesCount = document.getElementById("filteredIssuesCount");
      const pageIssuesCount = document.getElementById("pageIssuesCount");
      const snapshotIssuesTableBody = document.getElementById("snapshotIssuesTableBody");
      const snapshotIssuesTable = document.getElementById("snapshotIssuesTable");
      const snapshotLoadingOverlay = document.getElementById("snapshotLoadingOverlay");
      const snapshotTableWrap = document.querySelector(".table-wrap");
      const snapshotPageSizeInput = document.getElementById("snapshotPageSizeInput");
      const applySnapshotPageSizeButton = document.getElementById("applySnapshotPageSizeButton");
      const exportSnapshotCsvButton = document.getElementById("exportSnapshotCsvButton");
      const viewSnapshotTimeEntriesButton = document.getElementById("viewSnapshotTimeEntriesButton");
      const snapshotWeeklyLoadWeeksRow = document.getElementById("snapshotWeeklyLoadWeeksRow");
      const snapshotWeeklyLoadDevelopersRow = document.getElementById("snapshotWeeklyLoadDevelopersRow");
      const snapshotDeveloperCountInput = document.getElementById("snapshotDeveloperCountInput");
      const calculateSnapshotDeadlineButton = document.getElementById("calculateSnapshotDeadlineButton");
      const snapshotDeadlineResult = document.getElementById("snapshotDeadlineResult");
      const snapshotForecastDeadlineResult = document.getElementById("snapshotForecastDeadlineResult");
      const snapshotPrevPageButton = document.getElementById("snapshotPrevPageButton");
      const snapshotNextPageButton = document.getElementById("snapshotNextPageButton");
      const snapshotPaginationInfo = document.getElementById("snapshotPaginationInfo");
      const textFilterInputs = Array.from(document.querySelectorAll("[data-filter-role='text']"));
      const multiSelectFilters = Array.from(document.querySelectorAll("[data-filter-role='multi']"));
      const numericFilterControls = Array.from(document.querySelectorAll("[data-filter-role='op'], [data-filter-role='value']"));
      const resetSnapshotFiltersButton = document.getElementById("resetSnapshotFiltersButton");
      const initialSnapshotIssues = {initialIssuesJson};
      const initialSnapshotSummary = {initialSummaryJson};
      const initialSnapshotDynamicSummary = {initialSnapshotDynamicSummaryJson};
      const initialSnapshotWeeklyDeveloperLoad = {initialSnapshotWeeklyDeveloperLoadJson};
      const initialFilterOptions = {initialFilterOptionsJson};
      const selectedSnapshotDate = {json.dumps(selectedDate, ensure_ascii=False)};
      const initialSnapshotCapturedForDate = {json.dumps(capturedForDateRaw, ensure_ascii=False)};
      const snapshotPageSizeStorageKey = "latestSnapshotPageSize";
      let currentSnapshotPage = {initialPage};
      let currentSnapshotTotalPages = {initialTotalPages};
      let currentSnapshotFilteredIssues = {initialFilteredIssues};
      let currentSnapshotTotalIssues = {initialTotalIssues};
      let currentSnapshotPageSize = {initialPageSize};
      let currentSnapshotCapturedForDate = initialSnapshotCapturedForDate;
      let currentSnapshotWeeklyDeveloperLoad = initialSnapshotWeeklyDeveloperLoad;
      let snapshotReloadTimer = null;
      let snapshotCaptureErrorsExpanded = false;

      function getSelectedSnapshotDate() {{
        return String(capturedForDateSelect?.value || selectedSnapshotDate || "").trim();
      }}
      const summaryBaselineEstimate = document.getElementById("summaryBaselineEstimate");
      const summaryRiskEstimate = document.getElementById("summaryRiskEstimate");
      const summaryFeatureBaselineEstimate = document.getElementById("summaryFeatureBaselineEstimate");
      const summaryFeatureEstimated = document.getElementById("summaryFeatureEstimated");
      const summaryFeatureSpent = document.getElementById("summaryFeatureSpent");
      const summaryFeatureSpentYear = document.getElementById("summaryFeatureSpentYear");
      const snapshotUseRiskPlanCheckbox = document.getElementById("snapshotUseRiskPlanCheckbox");
      const snapshotUseRiskPlanLabel = document.getElementById("snapshotUseRiskPlanLabel");
      const summaryEstimated = document.getElementById("summaryEstimated");
      const summarySpent = document.getElementById("summarySpent");
      const summarySpentYear = document.getElementById("summarySpentYear");
      const summaryDevelopmentEstimated = document.getElementById("summaryDevelopmentEstimated");
      const summaryDevelopmentRiskEstimate = document.getElementById("summaryDevelopmentRiskEstimate");
      const summaryDevelopmentSpent = document.getElementById("summaryDevelopmentSpent");
      const summaryDevelopmentCombinedSpentYear = document.getElementById("summaryDevelopmentCombinedSpentYear");
      const summaryDevelopmentCombinedSpent = document.getElementById("summaryDevelopmentCombinedSpent");
      const summaryDevelopmentCoverageAll = document.getElementById("summaryDevelopmentCoverageAll");
      const summaryDevelopmentTotalEstimated = document.getElementById("summaryDevelopmentTotalEstimated");
      const summaryDevelopmentGrandSpentYear = document.getElementById("summaryDevelopmentGrandSpentYear");
      const summaryDevelopmentGrandSpent = document.getElementById("summaryDevelopmentGrandSpent");
      const summaryBugShareYear = document.getElementById("summaryBugShareYear");
      const summaryBugShareAll = document.getElementById("summaryBugShareAll");
      const summaryDevelopmentSpentYear = document.getElementById("summaryDevelopmentSpentYear");
      const summaryDevelopmentProcessEstimated = document.getElementById("summaryDevelopmentProcessEstimated");
      const summaryDevelopmentProcessSpent = document.getElementById("summaryDevelopmentProcessSpent");
      const summaryDevelopmentProcessSpentYear = document.getElementById("summaryDevelopmentProcessSpentYear");
      const summaryBugEstimated = document.getElementById("summaryBugEstimated");
      const summaryBugSpent = document.getElementById("summaryBugSpent");
      const summaryBugSpentYear = document.getElementById("summaryBugSpentYear");
      const summaryDevelopmentRemaining = document.getElementById("summaryDevelopmentRemaining");
      const summaryBugRemaining = document.getElementById("summaryBugRemaining");
      const summaryDevelopmentTotalRemaining = document.getElementById("summaryDevelopmentTotalRemaining");
      const summaryDevelopmentVolume = document.getElementById("summaryDevelopmentVolume");
      const summaryBugVolume = document.getElementById("summaryBugVolume");
      const summaryDevelopmentTotalVolume = document.getElementById("summaryDevelopmentTotalVolume");
      const summaryDevelopmentTotalForecast = document.getElementById("summaryDevelopmentTotalForecast");
      const summaryDevelopmentYearForecast = document.getElementById("summaryDevelopmentYearForecast");
      const summaryDevelopmentYearForecastMinusFact = document.getElementById("summaryDevelopmentYearForecastMinusFact");
      let currentSnapshotIssues = initialSnapshotIssues;
      let currentSnapshotSummary = initialSnapshotSummary;
      let currentSnapshotDynamicSummary = initialSnapshotDynamicSummary;
      let currentSnapshotFilterSignature = "";

      function isSnapshotCaptureErrorMessage(message) {{
        return String(message || "").includes("Render job: failed");
      }}

      function clearSnapshotCaptureErrorHistory() {{
        snapshotCaptureErrorsExpanded = false;
        if (snapshotActionStatusHistory) {{
          snapshotActionStatusHistory.hidden = true;
          snapshotActionStatusHistory.innerHTML = "";
        }}
      }}

      function renderSnapshotCaptureErrorStatus(message) {{
        if (!snapshotActionStatus) {{
          return;
        }}
        snapshotActionStatus.innerHTML = `${{escapeHtml(message)}} <a href="#" class="status-history-link" id="snapshotActionStatusHistoryLink">Показать все ошибки</a>`;
        const historyLink = document.getElementById("snapshotActionStatusHistoryLink");
        if (historyLink) {{
          historyLink.addEventListener("click", async (event) => {{
            event.preventDefault();
            if (snapshotCaptureErrorsExpanded) {{
              clearSnapshotCaptureErrorHistory();
              renderSnapshotCaptureErrorStatus(message);
              return;
            }}
            await loadSnapshotCaptureErrorHistory(message);
          }});
        }}
      }}

      async function loadSnapshotCaptureErrorHistory(currentMessage = "") {{
        snapshotCaptureErrorsExpanded = true;
        if (!snapshotActionStatusHistory) {{
          return;
        }}
        snapshotActionStatusHistory.hidden = false;
        snapshotActionStatusHistory.innerHTML = '<p class="status-history-empty">Загружаем историю ошибок...</p>';

        try {{
          const response = await fetch("/api/issues/snapshots/capture-errors");
          const payload = await response.json();
          if (!response.ok) {{
            throw new Error(payload.detail || "Не удалось загрузить историю ошибок.");
          }}

          const errors = Array.isArray(payload.errors) ? payload.errors : [];
          if (!errors.length) {{
            snapshotActionStatusHistory.innerHTML = '<p class="status-history-empty">Сохраненных ошибок пока нет.</p>';
            return;
          }}

          const itemsHtml = errors.map((item) => {{
            const createdAt = escapeHtml(formatSnapshotStatusDate(item.created_at));
            const projectPart = item.project_name
              ? ` • ${{escapeHtml(item.project_name)}}`
              : item.project_redmine_id
                ? ` • проект ${{escapeHtml(item.project_redmine_id)}}`
                : "";
            const modePart = item.mode ? ` • режим ${{escapeHtml(item.mode)}}` : "";
            const runnerPart = item.runner_kind ? ` • ${{escapeHtml(item.runner_kind)}}` : "";
            const datePart = item.captured_for_date ? ` • дата ${{escapeHtml(item.captured_for_date)}}` : "";
            return `<li><span class="mono">${{createdAt}}</span>${{projectPart}}${{modePart}}${{runnerPart}}${{datePart}}<br>${{escapeHtml(item.message || "")}}</li>`;
          }}).join("");

          snapshotActionStatusHistory.innerHTML = `
            <p class="status-history-title">История ошибок загрузки срезов</p>
            <ol class="status-history-list">${{itemsHtml}}</ol>
          `;
          renderSnapshotCaptureErrorStatus(currentMessage || errors[0]?.message || "Ошибка загрузки срезов.");
          const activeLink = document.getElementById("snapshotActionStatusHistoryLink");
          if (activeLink) {{
            activeLink.textContent = "Скрыть ошибки";
          }}
        }} catch (error) {{
          snapshotActionStatusHistory.innerHTML = `<p class="status-history-empty">${{escapeHtml(error.message || "Не удалось загрузить историю ошибок.")}}</p>`;
        }}
      }}

      function setActionStatus(message) {{
        if (!snapshotActionStatus) {{
          return;
        }}
        if (isSnapshotCaptureErrorMessage(message)) {{
          renderSnapshotCaptureErrorStatus(message);
          return;
        }}
        clearSnapshotCaptureErrorHistory();
        snapshotActionStatus.textContent = message;
      }}

      function setSnapshotLoading(isLoading) {{
        if (snapshotLoadingOverlay) {{
          snapshotLoadingOverlay.classList.toggle("is-visible", Boolean(isLoading));
          snapshotLoadingOverlay.setAttribute("aria-hidden", isLoading ? "false" : "true");
        }}
      }}

      function acknowledgeSnapshotRiskPlanWarning() {{
        snapshotUseRiskPlanLabel?.classList.remove("planning-checkbox-default");
      }}

      function escapeHtml(value) {{
        return String(value ?? "").replace(/[&<>"']/g, (char) => {{
          return {{
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;",
          }}[char] || char;
        }});
      }}

      function formatFilterHours(value) {{
        const parsed = Number(value ?? 0);
        if (!Number.isFinite(parsed)) {{
          return "0,0";
        }}
        return parsed.toFixed(1).replace(".", ",");
      }}

      function formatFilterPercent(value) {{
        return `${{formatFilterHours(value)}}%`;
      }}

      function formatSnapshotDevelopersInput(value) {{
        const parsed = Number(value ?? 0);
        if (!Number.isFinite(parsed)) {{
          return "0.00";
        }}
        return parsed.toFixed(2);
      }}

      function parseSnapshotNumber(value) {{
        const normalized = String(value ?? "")
          .replace(/\\s/g, "")
          .replace(",", ".");
        const parsed = Number(normalized);
        return Number.isFinite(parsed) ? parsed : 0;
      }}

      function formatSnapshotDisplayDate(dateValue) {{
        if (!(dateValue instanceof Date) || Number.isNaN(dateValue.getTime())) {{
          return "—";
        }}
        const day = String(dateValue.getDate()).padStart(2, "0");
        const month = String(dateValue.getMonth() + 1).padStart(2, "0");
        return `${{day}}.${{month}}.${{dateValue.getFullYear()}}`;
      }}

      function parseSnapshotLocalDate(value) {{
        const match = String(value || "").match(/^(\\d{{4}})-(\\d{{2}})-(\\d{{2}})$/);
        if (!match) {{
          return null;
        }}
        return new Date(Number(match[1]), Number(match[2]) - 1, Number(match[3]));
      }}

      function addSnapshotWorkingDays(startDateValue, workingDays) {{
        const startDate = parseSnapshotLocalDate(startDateValue);
        if (!startDate) {{
          return null;
        }}
        let remainingDays = Math.max(0, Math.ceil(Number(workingDays) || 0));
        const resultDate = new Date(startDate.getFullYear(), startDate.getMonth(), startDate.getDate());
        while (remainingDays > 0) {{
          resultDate.setDate(resultDate.getDate() + 1);
          const day = resultDate.getDay();
          if (day !== 0 && day !== 6) {{
            remainingDays -= 1;
          }}
        }}
        return resultDate;
      }}

      function buildSnapshotWeeklyTimeEntriesUrl(row) {{
        const params = new URLSearchParams();
        params.append("project_redmine_id", String({projectRedmineId}));
        const capturedDate = String(currentSnapshotCapturedForDate || getSelectedSnapshotDate() || selectedSnapshotDate || "");
        if (capturedDate) {{
          params.set("captured_for_date", capturedDate);
        }}
        if (row?.week_start) {{
          params.set("date_from", String(row.week_start));
        }}
        if (row?.week_end) {{
          params.set("date_to", String(row.week_end));
        }}
        const query = params.toString();
        return `/time-entries${{query ? `?${{query}}` : ""}}`;
      }}

      function renderSnapshotWeeklyDeveloperLoad(rows, copyLatestToInput = false) {{
        const sourceRows = Array.isArray(rows) ? rows : [];
        if (snapshotWeeklyLoadWeeksRow) {{
          snapshotWeeklyLoadWeeksRow.innerHTML = `<th scope="row">Неделя</th>${{sourceRows.map((row) => `<th scope="col">${{escapeHtml(row?.label || "—")}}</th>`).join("")}}`;
        }}
        if (snapshotWeeklyLoadDevelopersRow) {{
          snapshotWeeklyLoadDevelopersRow.innerHTML = `<th scope="row">Количество программистов</th>${{sourceRows.map((row) => `<td><a class="snapshot-weekly-link" href="${{escapeHtml(buildSnapshotWeeklyTimeEntriesUrl(row))}}" target="_blank" rel="noreferrer">${{formatFilterHours(row?.developers || 0)}}</a></td>`).join("")}}`;
        }}
        if (copyLatestToInput && snapshotDeveloperCountInput) {{
          const latestRow = sourceRows.length ? sourceRows[sourceRows.length - 1] : null;
          snapshotDeveloperCountInput.value = formatSnapshotDevelopersInput(latestRow?.developers || 0);
        }}
      }}

      function getSnapshotSummaryCellHours(cell) {{
        return parseSnapshotNumber(cell?.dataset.hours || cell?.textContent || "0");
      }}

      function renderSnapshotDeadlineResult(resultElement, label, hoursValue, developerCount, baseDate) {{
        if (!resultElement) {{
          return;
        }}
        const completionDate = addSnapshotWorkingDays(baseDate, Math.max(0, Number(hoursValue || 0)) / 8 / developerCount);
        if (!completionDate) {{
          resultElement.textContent = `${{label}}: не удалось определить дату среза`;
          return;
        }}
        resultElement.textContent = `${{label}}: ${{formatSnapshotDisplayDate(completionDate)}}`;
      }}

      function calculateSnapshotDeadline() {{
        if (!snapshotDeadlineResult && !snapshotForecastDeadlineResult) {{
          return;
        }}
        const developerCount = parseSnapshotNumber(snapshotDeveloperCountInput?.value || "");
        if (developerCount <= 0) {{
          if (snapshotDeadlineResult) {{
            snapshotDeadlineResult.textContent = "Дата завершения (остаток по заведенным задачам): укажите количество разработчиков больше 0";
          }}
          if (snapshotForecastDeadlineResult) {{
            snapshotForecastDeadlineResult.textContent = "Дата завершения (прогноз - факт): укажите количество разработчиков больше 0";
          }}
          return;
        }}
        const baseDate = currentSnapshotCapturedForDate || getSelectedSnapshotDate() || selectedSnapshotDate;
        const remainingHours = getSnapshotSummaryCellHours(summaryDevelopmentTotalRemaining);
        const forecastMinusFactHours = getSnapshotSummaryCellHours(summaryDevelopmentYearForecastMinusFact)
          || (getSnapshotSummaryCellHours(summaryDevelopmentYearForecast) - getSnapshotSummaryCellHours(summaryDevelopmentGrandSpentYear));
        renderSnapshotDeadlineResult(snapshotDeadlineResult, "Дата завершения (остаток по заведенным задачам)", remainingHours, developerCount, baseDate);
        renderSnapshotDeadlineResult(snapshotForecastDeadlineResult, "Дата завершения (прогноз - факт)", forecastMinusFactHours, developerCount, baseDate);
      }}

      function formatSnapshotDateTime(value) {{
        if (!value) {{
          return "—";
        }}
        return String(value).replace("T", " ").replace("+00:00", " UTC");
      }}

      function formatSnapshotStatusDate(value) {{
        if (!value) {{
          return "—";
        }}
        return String(value).replace("T", " ").replace("+00:00", " UTC");
      }}

      function buildSummaryView(summary) {{
        const baselineEstimateHours = Number(summary?.baseline_estimate_hours || 0);
        const estimatedHours = Number(summary?.estimated_hours || 0);
        const riskEstimateHours = Number(summary?.risk_estimate_hours || 0);
        const spentHours = Number(summary?.spent_hours || 0);
        const spentHoursYear = Number(summary?.spent_hours_year || 0);
        const featureBaselineEstimateHours = Number(summary?.feature_baseline_estimate_hours || 0);
        const featureEstimatedHours = Number(summary?.feature_estimated_hours || 0);
        const featureSpentHours = Number(summary?.feature_spent_hours || 0);
        const featureSpentHoursYear = Number(summary?.feature_spent_hours_year || 0);
        const developmentEstimatedHours = Number(summary?.development_estimated_hours || 0);
        const developmentRiskEstimateHours = Number(summary?.development_risk_estimate_hours || 0);
        const developmentSpentHours = Number(summary?.development_spent_hours || 0);
        const developmentSpentHoursYear = Number(summary?.development_spent_hours_year || 0);
        const developmentProcessEstimatedHours = Number(summary?.development_process_estimated_hours || 0);
        const developmentProcessSpentHours = Number(summary?.development_process_spent_hours || 0);
        const developmentProcessSpentHoursYear = Number(summary?.development_process_spent_hours_year || 0);
        const bugEstimatedHours = Number(summary?.bug_estimated_hours || 0);
        const bugSpentHours = Number(summary?.bug_spent_hours || 0);
        const bugSpentHoursYear = Number(summary?.bug_spent_hours_year || 0);
        const developmentCombinedSpentHours = developmentSpentHours + developmentProcessSpentHours;
        const developmentCombinedSpentHoursYear = developmentSpentHoursYear + developmentProcessSpentHoursYear;
        return {{
          baselineEstimateHours,
          estimatedHours,
          riskEstimateHours,
          spentHours,
          spentHoursYear,
          featureBaselineEstimateHours,
          featureEstimatedHours,
          featureSpentHours,
          featureSpentHoursYear,
          developmentEstimatedHours,
          developmentRiskEstimateHours,
          developmentSpentHours,
          developmentSpentHoursYear,
          developmentProcessEstimatedHours,
          developmentProcessSpentHours,
          developmentProcessSpentHoursYear,
          bugEstimatedHours,
          bugSpentHours,
          bugSpentHoursYear,
          developmentCombinedSpentHours,
          developmentCombinedSpentHoursYear,
          developmentCoverageAllPercent: baselineEstimateHours > 0 ? (developmentCombinedSpentHours / baselineEstimateHours) * 100 : 0,
          developmentTotalEstimatedHours: developmentEstimatedHours + developmentProcessEstimatedHours + bugEstimatedHours,
          developmentGrandSpentHoursYear: developmentCombinedSpentHoursYear + bugSpentHoursYear,
          developmentGrandSpentHours: developmentCombinedSpentHours + bugSpentHours,
          bugShareYearPercent: developmentCombinedSpentHoursYear > 0 ? (bugSpentHoursYear / developmentCombinedSpentHoursYear) * 100 : 0,
          bugShareAllPercent: developmentCombinedSpentHours > 0 ? (bugSpentHours / developmentCombinedSpentHours) * 100 : 0,
        }};
      }}

      function updateSnapshotFilterHeaderOffset() {{
        const headRow = snapshotIssuesTable?.querySelector("thead tr:first-child");
        const tableElement = snapshotIssuesTable;
        if (!headRow || !tableElement) {{
          return;
        }}
        const height = Math.ceil(headRow.getBoundingClientRect().height || 44);
        tableElement.style.setProperty("--snapshot-filter-top", `${{height}}px`);
      }}

      function updateSnapshotTableViewportHeight() {{
        if (!snapshotTableWrap) {{
          return;
        }}
        const rect = snapshotTableWrap.getBoundingClientRect();
        const availableHeight = Math.max(420, Math.floor(window.innerHeight - Math.max(rect.top, 0) - 12));
        snapshotTableWrap.style.height = `${{availableHeight}}px`;
      }}

      function fillMultiSelect(select, values) {{
        if (!select) {{
          return;
        }}
        const selectedValues = new Set(Array.from(select.selectedOptions).map((option) => option.value));
        select.innerHTML = "";
        for (const value of values || []) {{
          const option = document.createElement("option");
          option.value = String(value);
          option.textContent = String(value);
          option.selected = selectedValues.has(String(value));
          select.appendChild(option);
        }}
      }}

      function populateSnapshotMultiSelects() {{
        fillMultiSelect(document.querySelector('[data-filter-key="tracker"][data-filter-role="multi"]'), initialFilterOptions.tracker_names || []);
        fillMultiSelect(document.querySelector('[data-filter-key="status"][data-filter-role="multi"]'), initialFilterOptions.status_names || []);
      }}

      function getSnapshotIssueSortBucket(issue) {{
        const tracker = String(issue?.tracker_name || "").trim().toLowerCase();
        if (tracker === "разработка") {{
          return 1;
        }}
        if (tracker === "процессы разработки") {{
          return 2;
        }}
        if (tracker === "ошибка") {{
          return 3;
        }}
        return 4;
      }}

      function compareSnapshotIssuesForTree(left, right) {{
        const bucketDiff = getSnapshotIssueSortBucket(left) - getSnapshotIssueSortBucket(right);
        if (bucketDiff !== 0) {{
          return bucketDiff;
        }}
        return Number(left?.issue_redmine_id || 0) - Number(right?.issue_redmine_id || 0);
      }}

      function buildSnapshotTreeOrder(groupIssues) {{
        const issues = Array.isArray(groupIssues) ? groupIssues.slice() : [];
        const issueById = new Map();
        const childrenByParentId = new Map();
        const roots = [];

        for (const issue of issues) {{
          issueById.set(String(issue?.issue_redmine_id ?? ""), issue);
        }}

        for (const issue of issues) {{
          const parentId = issue?.parent_issue_redmine_id;
          const parentKey = parentId == null ? "" : String(parentId);
          if (parentKey && issueById.has(parentKey)) {{
            if (!childrenByParentId.has(parentKey)) {{
              childrenByParentId.set(parentKey, []);
            }}
            childrenByParentId.get(parentKey).push(issue);
          }} else {{
            roots.push(issue);
          }}
        }}

        roots.sort(compareSnapshotIssuesForTree);
        for (const children of childrenByParentId.values()) {{
          children.sort(compareSnapshotIssuesForTree);
        }}

        const ordered = [];
        const visited = new Set();

        function visit(issue, depth) {{
          const issueKey = String(issue?.issue_redmine_id ?? "");
          if (!issueKey || visited.has(issueKey)) {{
            return;
          }}
          visited.add(issueKey);
          ordered.push({{ ...issue, __treeDepth: depth }});
          for (const child of childrenByParentId.get(issueKey) || []) {{
            visit(child, depth + 1);
          }}
        }}

        for (const root of roots) {{
          visit(root, 0);
        }}

        for (const issue of issues.sort(compareSnapshotIssuesForTree)) {{
          visit(issue, 0);
        }}

        return ordered;
      }}

      function buildSnapshotDynamicMetricsFromIssues(issues, useRiskPlan) {{
        const sourceIssues = Array.isArray(issues) ? issues : [];
        let developmentRemainingHours = 0;
        let bugRemainingHours = 0;
        let developmentVolumeHours = 0;
        let bugVolumeHours = 0;
        let developmentTotalForecastHours = 0;
        const seenGroupKeys = new Set();

        for (const issue of sourceIssues) {{
          const trackerName = String(issue?.tracker_name || "").trim().toLowerCase();
          const remainingValue = Number(useRiskPlan ? (issue?.risk_remaining_hours || 0) : (issue?.remaining_hours || 0));
          const volumeValue = Number(useRiskPlan ? (issue?.risk_volume_hours || 0) : (issue?.volume_hours || 0));
          if (trackerName === "разработка") {{
            developmentRemainingHours += remainingValue;
            developmentVolumeHours += volumeValue;
          }} else if (trackerName === "ошибка") {{
            bugRemainingHours += remainingValue;
            bugVolumeHours += volumeValue;
          }}

          const groupKey = issue?.feature_group_is_virtual
            ? "virtual"
            : issue?.feature_group_issue_redmine_id
            ? `feature:${{issue.feature_group_issue_redmine_id}}`
            : "";
          if (groupKey && !seenGroupKeys.has(groupKey)) {{
            seenGroupKeys.add(groupKey);
            developmentTotalForecastHours += Number(useRiskPlan ? (issue?.feature_risk_forecast_hours || 0) : (issue?.feature_forecast_hours || 0));
          }}
        }}

        return {{
          developmentRemainingHours,
          bugRemainingHours,
          developmentTotalRemainingHours: developmentRemainingHours + bugRemainingHours,
          developmentVolumeHours,
          bugVolumeHours,
          developmentTotalVolumeHours: developmentVolumeHours + bugVolumeHours,
          developmentTotalForecastHours,
        }};
      }}

      function renderSnapshotSummary(summary, dynamicSummary = currentSnapshotDynamicSummary) {{
        const view = buildSummaryView(summary);
        const useRiskPlan = Boolean(snapshotUseRiskPlanCheckbox?.checked);
        const selectedDynamicSummary = dynamicSummary && typeof dynamicSummary === "object" ? dynamicSummary : {{}};
        const dynamicMetrics = useRiskPlan
          ? (selectedDynamicSummary.risk || {{}})
          : (selectedDynamicSummary.default || {{}});
        const getDynamicMetric = (snakeName, camelName) => {{
          const value = dynamicMetrics?.[snakeName];
          if (value !== undefined && value !== null && value !== "") {{
            return Number(value);
          }}
          return Number(dynamicMetrics?.[camelName] || 0);
        }};
        const updateFeatureControlMetric = (node, value, highlightNonZero = true) => {{
          if (!node) {{
            return;
          }}
          node.textContent = formatFilterHours(value);
          node.classList.toggle("summary-feature-control-zero", Number(value || 0) === 0);
          node.classList.toggle("summary-feature-control-alert", highlightNonZero && Number(value || 0) !== 0);
        }};
        if (summaryBaselineEstimate) summaryBaselineEstimate.textContent = formatFilterHours(view.baselineEstimateHours);
        if (summaryRiskEstimate) summaryRiskEstimate.textContent = formatFilterHours(view.riskEstimateHours);
        updateFeatureControlMetric(summaryFeatureBaselineEstimate, view.featureBaselineEstimateHours, false);
        updateFeatureControlMetric(summaryFeatureEstimated, view.featureEstimatedHours);
        updateFeatureControlMetric(summaryFeatureSpent, view.featureSpentHours);
        updateFeatureControlMetric(summaryFeatureSpentYear, view.featureSpentHoursYear);
        if (summaryEstimated) summaryEstimated.textContent = formatFilterHours(view.estimatedHours);
        if (summarySpent) summarySpent.textContent = formatFilterHours(view.spentHours);
        if (summarySpentYear) summarySpentYear.textContent = formatFilterHours(view.spentHoursYear);
        if (summaryDevelopmentEstimated) summaryDevelopmentEstimated.textContent = formatFilterHours(view.developmentEstimatedHours);
        if (summaryDevelopmentRiskEstimate) summaryDevelopmentRiskEstimate.textContent = formatFilterHours(view.developmentRiskEstimateHours);
        if (summaryDevelopmentSpent) summaryDevelopmentSpent.textContent = formatFilterHours(view.developmentSpentHours);
        if (summaryDevelopmentSpentYear) summaryDevelopmentSpentYear.textContent = formatFilterHours(view.developmentSpentHoursYear);
        if (summaryDevelopmentProcessEstimated) summaryDevelopmentProcessEstimated.textContent = formatFilterHours(view.developmentProcessEstimatedHours);
        if (summaryDevelopmentProcessSpent) summaryDevelopmentProcessSpent.textContent = formatFilterHours(view.developmentProcessSpentHours);
        if (summaryDevelopmentProcessSpentYear) summaryDevelopmentProcessSpentYear.textContent = formatFilterHours(view.developmentProcessSpentHoursYear);
        if (summaryBugEstimated) summaryBugEstimated.textContent = formatFilterHours(view.bugEstimatedHours);
        if (summaryBugSpent) summaryBugSpent.textContent = formatFilterHours(view.bugSpentHours);
        if (summaryBugSpentYear) summaryBugSpentYear.textContent = formatFilterHours(view.bugSpentHoursYear);
        if (summaryDevelopmentCombinedSpentYear) summaryDevelopmentCombinedSpentYear.textContent = formatFilterHours(view.developmentCombinedSpentHoursYear);
        if (summaryDevelopmentCombinedSpent) summaryDevelopmentCombinedSpent.textContent = formatFilterHours(view.developmentCombinedSpentHours);
        if (summaryDevelopmentCoverageAll) summaryDevelopmentCoverageAll.textContent = formatFilterPercent(view.developmentCoverageAllPercent);
        if (summaryDevelopmentTotalEstimated) summaryDevelopmentTotalEstimated.textContent = formatFilterHours(view.developmentTotalEstimatedHours);
        if (summaryDevelopmentGrandSpentYear) {{
          summaryDevelopmentGrandSpentYear.textContent = formatFilterHours(view.developmentGrandSpentHoursYear);
          summaryDevelopmentGrandSpentYear.dataset.hours = String(view.developmentGrandSpentHoursYear || 0);
        }}
        if (summaryDevelopmentGrandSpent) {{
          summaryDevelopmentGrandSpent.textContent = formatFilterHours(view.developmentGrandSpentHours);
          summaryDevelopmentGrandSpent.dataset.hours = String(view.developmentGrandSpentHours || 0);
        }}
        if (summaryBugShareYear) summaryBugShareYear.textContent = formatFilterPercent(view.bugShareYearPercent);
        if (summaryBugShareAll) summaryBugShareAll.textContent = formatFilterPercent(view.bugShareAllPercent);
        const developmentTotalRemaining = getDynamicMetric("development_total_remaining_hours", "developmentTotalRemainingHours");
        if (summaryDevelopmentRemaining) summaryDevelopmentRemaining.textContent = formatFilterHours(getDynamicMetric("development_remaining_hours", "developmentRemainingHours"));
        if (summaryBugRemaining) summaryBugRemaining.textContent = formatFilterHours(getDynamicMetric("bug_remaining_hours", "bugRemainingHours"));
        if (summaryDevelopmentTotalRemaining) {{
          summaryDevelopmentTotalRemaining.textContent = formatFilterHours(developmentTotalRemaining);
          summaryDevelopmentTotalRemaining.dataset.hours = String(developmentTotalRemaining);
        }}
        if (summaryDevelopmentVolume) summaryDevelopmentVolume.textContent = formatFilterHours(getDynamicMetric("development_volume_hours", "developmentVolumeHours"));
        if (summaryBugVolume) summaryBugVolume.textContent = formatFilterHours(getDynamicMetric("bug_volume_hours", "bugVolumeHours"));
        if (summaryDevelopmentTotalVolume) summaryDevelopmentTotalVolume.textContent = formatFilterHours(getDynamicMetric("development_total_volume_hours", "developmentTotalVolumeHours"));
        const developmentTotalForecast = getDynamicMetric("development_total_forecast_hours", "developmentTotalForecastHours");
        if (summaryDevelopmentTotalForecast) {{
          summaryDevelopmentTotalForecast.textContent = formatFilterHours(developmentTotalForecast);
          summaryDevelopmentTotalForecast.dataset.hours = String(developmentTotalForecast);
        }}
        if (summaryDevelopmentYearForecast) {{
          const developmentYearForecast = developmentTotalForecast - Number(view.developmentGrandSpentHours || 0) + Number(view.developmentGrandSpentHoursYear || 0);
          summaryDevelopmentYearForecast.textContent = formatFilterHours(developmentYearForecast);
          summaryDevelopmentYearForecast.dataset.hours = String(developmentYearForecast);
          if (summaryDevelopmentYearForecastMinusFact) {{
            const developmentYearForecastMinusFact = developmentYearForecast - Number(view.developmentGrandSpentHoursYear || 0);
            summaryDevelopmentYearForecastMinusFact.textContent = formatFilterHours(developmentYearForecastMinusFact);
            summaryDevelopmentYearForecastMinusFact.dataset.hours = String(developmentYearForecastMinusFact);
          }}
        }}
      }}

      function renderSnapshotRows(issues) {{
        if (!snapshotIssuesTableBody) {{
          return;
        }}
        if (!Array.isArray(issues) || !issues.length) {{
          snapshotIssuesTableBody.innerHTML = '<tr><td colspan="19">По текущему фильтру задач нет.</td></tr>';
          return;
        }}
        const groupMap = new Map();
        const rows = [];
        for (const issue of issues) {{
          const groupId = issue?.feature_group_issue_redmine_id;
          const groupKey = groupId ? `feature-${{groupId}}` : "virtual-feature";
          if (!groupMap.has(groupKey)) {{
            groupMap.set(groupKey, {{
              groupIssue: issue,
              childIssues: [],
            }});
          }}
          if (!issue?.is_feature_group_root) {{
            groupMap.get(groupKey).childIssues.push(issue);
          }}
        }}

        for (const [groupKey, groupData] of groupMap.entries()) {{
          const issue = groupData.groupIssue;
          const groupId = issue?.feature_group_issue_redmine_id;
          const groupSubject = String(issue?.feature_group_subject || "без Feature");
          const isVirtualGroup = Boolean(issue?.feature_group_is_virtual);
          if (groupKey) {{
            const groupLink = !isVirtualGroup && groupId
              ? `<a class="issue-link" href="https://redmine.sms-it.ru/issues/${{encodeURIComponent(groupId)}}" target="_blank" rel="noreferrer">${{escapeHtml(groupId)}}</a>`
              : "";
            const groupTracker = isVirtualGroup ? "—" : escapeHtml(issue?.feature_group_tracker_name || "Feature");
            const groupStatus = isVirtualGroup ? "—" : escapeHtml(issue?.feature_group_status_name || "—");
            const groupDoneRatio = isVirtualGroup ? "—" : escapeHtml(issue?.feature_group_done_ratio ?? 0);
            const groupBaseline = isVirtualGroup ? "—" : formatFilterHours(issue?.feature_group_baseline_estimate_hours);
            const groupEstimated = isVirtualGroup ? "—" : formatFilterHours(issue?.feature_group_estimated_hours);
            const groupRisk = isVirtualGroup ? "—" : formatFilterHours(issue?.feature_group_risk_estimate_hours);
            const groupVolume = "—";
            const groupRiskVolume = "—";
            const groupRemaining = "—";
            const groupRiskRemaining = "—";
            const groupForecast = formatFilterHours(issue?.feature_forecast_hours);
            const groupRiskForecast = formatFilterHours(issue?.feature_risk_forecast_hours);
            const groupSpent = isVirtualGroup ? "—" : formatFilterHours(issue?.feature_group_spent_hours);
            const groupSpentYear = isVirtualGroup ? "—" : formatFilterHours(issue?.feature_group_spent_hours_year);
            const groupClosedOn = isVirtualGroup ? "—" : escapeHtml(formatSnapshotDateTime(issue?.feature_group_closed_on));
            const groupAssignedTo = isVirtualGroup ? "—" : escapeHtml(issue?.feature_group_assigned_to_name || "—");
            const groupVersion = isVirtualGroup ? "—" : escapeHtml(issue?.feature_group_fixed_version_name || "—");
            const groupIdCell = isVirtualGroup
              ? `<span class="snapshot-group-id"><span class="snapshot-group-id-empty">—</span></span>`
              : `<span class="snapshot-group-id">${{groupLink}}<span class="snapshot-group-id-label">Feature</span></span>`;
            rows.push(`
              <tr class="snapshot-group-row">
                <td class="snapshot-group-cell mono">${{groupIdCell}}</td>
                <td class="snapshot-group-cell subject-col"><span class="snapshot-group-subject">${{escapeHtml(groupSubject)}}</span></td>
                <td class="snapshot-group-cell tracker-col">${{groupTracker}}</td>
                <td class="snapshot-group-cell status-col">${{groupStatus}}</td>
                <td class="snapshot-group-cell snapshot-group-metric">${{groupDoneRatio}}</td>
                <td class="snapshot-group-cell snapshot-group-metric">${{groupBaseline}}</td>
                <td class="snapshot-group-cell snapshot-group-metric">${{groupEstimated}}</td>
                <td class="snapshot-group-cell snapshot-group-metric">${{groupRisk}}</td>
                <td class="snapshot-group-cell snapshot-group-metric">${{groupSpent}}</td>
                <td class="snapshot-group-cell snapshot-group-metric">${{groupSpentYear}}</td>
                <td class="snapshot-group-cell snapshot-group-metric volume-col">${{groupVolume}}</td>
                <td class="snapshot-group-cell snapshot-group-metric risk-volume-col">${{groupRiskVolume}}</td>
                <td class="snapshot-group-cell snapshot-group-metric remaining-col">${{groupRemaining}}</td>
                <td class="snapshot-group-cell snapshot-group-metric risk-remaining-col">${{groupRiskRemaining}}</td>
                <td class="snapshot-group-cell snapshot-group-metric forecast-col">${{groupForecast}}</td>
                <td class="snapshot-group-cell snapshot-group-metric risk-forecast-col">${{groupRiskForecast}}</td>
                <td class="snapshot-group-cell closed-col">${{groupClosedOn}}</td>
                <td class="snapshot-group-cell">${{groupAssignedTo}}</td>
                <td class="snapshot-group-cell version-col">${{groupVersion}}</td>
              </tr>
            `);
          }}
          const orderedIssues = buildSnapshotTreeOrder(groupData.childIssues);
          for (const orderedIssue of orderedIssues) {{
            const issueId = orderedIssue?.issue_redmine_id ?? "—";
            const issueLink = `https://redmine.sms-it.ru/issues/${{encodeURIComponent(issueId)}}`;
            const treeDepth = Number(orderedIssue?.__treeDepth || 0);
            rows.push(`
              <tr>
                <td class="mono"><a class="issue-link" href="${{issueLink}}" target="_blank" rel="noreferrer">${{escapeHtml(issueId)}}</a></td>
                <td class="subject-col"><span class="snapshot-child-subject" style="--snapshot-depth: ${{treeDepth}};">${{escapeHtml(orderedIssue?.subject || "—")}}</span></td>
                <td class="tracker-col">${{escapeHtml(orderedIssue?.tracker_name || "—")}}</td>
                <td class="status-col">${{escapeHtml(orderedIssue?.status_name || "—")}}</td>
                <td>${{escapeHtml(orderedIssue?.done_ratio ?? 0)}}</td>
                <td class="baseline-col">${{formatFilterHours(orderedIssue?.baseline_estimate_hours)}}</td>
                <td>${{formatFilterHours(orderedIssue?.estimated_hours)}}</td>
                <td>${{formatFilterHours(orderedIssue?.risk_estimate_hours)}}</td>
                <td class="spent-col">${{formatFilterHours(orderedIssue?.spent_hours)}}</td>
                <td class="spent-year-col">${{formatFilterHours(orderedIssue?.spent_hours_year)}}</td>
                <td class="volume-col">${{formatFilterHours(orderedIssue?.volume_hours)}}</td>
                <td class="risk-volume-col">${{formatFilterHours(orderedIssue?.risk_volume_hours)}}</td>
                <td class="remaining-col">${{formatFilterHours(orderedIssue?.remaining_hours)}}</td>
                <td class="risk-remaining-col">${{formatFilterHours(orderedIssue?.risk_remaining_hours)}}</td>
                <td class="forecast-col">—</td>
                <td class="risk-forecast-col">—</td>
                <td class="closed-col">${{escapeHtml(formatSnapshotDateTime(orderedIssue?.closed_on))}}</td>
                <td>${{escapeHtml(orderedIssue?.assigned_to_name || "—")}}</td>
                <td class="version-col">${{escapeHtml(orderedIssue?.fixed_version_name || "—")}}</td>
              </tr>
            `);
          }}
        }}
        snapshotIssuesTableBody.innerHTML = rows.join("");
        updateSnapshotFilterHeaderOffset();
        updateSnapshotTableViewportHeight();
      }}

      function normalizeNumericFilterValue(value) {{
        return String(value || "").trim().replace(",", ".");
      }}

      function normalizeSnapshotFilters(filters) {{
        const normalizedFilters = {{
          ...filters,
          done_ratio_op: "",
          done_ratio_value: "",
          baseline_op: "",
          baseline_value: "",
          estimated_op: "",
          estimated_value: "",
          risk_op: "",
          risk_value: "",
          volume_op: "",
          volume_value: "",
          risk_volume_op: "",
          risk_volume_value: "",
          remaining_op: "",
          remaining_value: "",
          risk_remaining_op: "",
          risk_remaining_value: "",
          spent_op: "",
          spent_value: "",
          spent_year_op: "",
          spent_year_value: "",
        }};

        const numericMappings = [
          ["done_ratio_op", "done_ratio_value"],
          ["baseline_op", "baseline_value"],
          ["estimated_op", "estimated_value"],
          ["risk_op", "risk_value"],
          ["volume_op", "volume_value"],
          ["risk_volume_op", "risk_volume_value"],
          ["remaining_op", "remaining_value"],
          ["risk_remaining_op", "risk_remaining_value"],
          ["spent_op", "spent_value"],
          ["spent_year_op", "spent_year_value"],
        ];

        for (const [opKey, valueKey] of numericMappings) {{
          if (filters[opKey] && filters[valueKey]) {{
            normalizedFilters[opKey] = filters[opKey];
            normalizedFilters[valueKey] = filters[valueKey];
          }}
        }}

        return normalizedFilters;
      }}

      function hasActiveSnapshotFilters() {{
        const filters = normalizeSnapshotFilters(collectSnapshotFilters());
        return Boolean(
          filters.issue_id ||
          filters.subject ||
          (Array.isArray(filters.tracker) && filters.tracker.length) ||
          (Array.isArray(filters.status) && filters.status.length) ||
          filters.done_ratio_op ||
          filters.done_ratio_value ||
          filters.baseline_op ||
          filters.baseline_value ||
          filters.estimated_op ||
          filters.estimated_value ||
          filters.risk_op ||
          filters.risk_value ||
          filters.volume_op ||
          filters.volume_value ||
          filters.risk_volume_op ||
          filters.risk_volume_value ||
          filters.remaining_op ||
          filters.remaining_value ||
          filters.risk_remaining_op ||
          filters.risk_remaining_value ||
          filters.spent_op ||
          filters.spent_value ||
          filters.spent_year_op ||
          filters.spent_year_value ||
          filters.closed_on ||
          filters.assigned_to ||
          filters.fixed_version
        );
      }}

      function updateResetSnapshotFiltersButtonState() {{
        if (!resetSnapshotFiltersButton) {{
          return;
        }}
        resetSnapshotFiltersButton.classList.toggle("is-inactive", !hasActiveSnapshotFilters());
      }}

      function readSnapshotPageSize() {{
        const rawValue = Number(snapshotPageSizeInput?.value || currentSnapshotPageSize || 1000);
        if (!Number.isFinite(rawValue)) {{
          return 1000;
        }}
        return Math.min(10000, Math.max(10, Math.floor(rawValue)));
      }}

      function updateSnapshotCounts(pageCount) {{
        if (filteredIssuesCount) filteredIssuesCount.textContent = String(currentSnapshotFilteredIssues);
        if (pageIssuesCount) pageIssuesCount.textContent = String(pageCount);
      }}

      function updateSnapshotPaginationInfo() {{
        if (snapshotPaginationInfo) {{
          snapshotPaginationInfo.textContent = `Страница ${{currentSnapshotPage}} из ${{currentSnapshotTotalPages}}`;
        }}
        if (snapshotPrevPageButton) snapshotPrevPageButton.disabled = currentSnapshotPage <= 1;
        if (snapshotNextPageButton) snapshotNextPageButton.disabled = currentSnapshotPage >= currentSnapshotTotalPages;
      }}

      function collectSnapshotFilters() {{
        return {{
          issue_id: String(document.querySelector('[data-filter-key="issueId"][data-filter-role="text"]')?.value || "").trim(),
          subject: String(document.querySelector('[data-filter-key="subject"][data-filter-role="text"]')?.value || "").trim(),
          tracker: Array.from(document.querySelector('[data-filter-key="tracker"][data-filter-role="multi"]')?.selectedOptions || []).map((option) => option.value),
          status: Array.from(document.querySelector('[data-filter-key="status"][data-filter-role="multi"]')?.selectedOptions || []).map((option) => option.value),
          done_ratio_op: String(document.querySelector('[data-filter-key="doneRatio"][data-filter-role="op"]')?.value || ""),
          done_ratio_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="doneRatio"][data-filter-role="value"]')?.value || ""),
          baseline_op: String(document.querySelector('[data-filter-key="baseline"][data-filter-role="op"]')?.value || ""),
          baseline_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="baseline"][data-filter-role="value"]')?.value || ""),
          estimated_op: String(document.querySelector('[data-filter-key="estimated"][data-filter-role="op"]')?.value || ""),
          estimated_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="estimated"][data-filter-role="value"]')?.value || ""),
          risk_op: String(document.querySelector('[data-filter-key="risk"][data-filter-role="op"]')?.value || ""),
          risk_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="risk"][data-filter-role="value"]')?.value || ""),
          volume_op: String(document.querySelector('[data-filter-key="volume"][data-filter-role="op"]')?.value || ""),
          volume_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="volume"][data-filter-role="value"]')?.value || ""),
          risk_volume_op: String(document.querySelector('[data-filter-key="riskVolume"][data-filter-role="op"]')?.value || ""),
          risk_volume_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="riskVolume"][data-filter-role="value"]')?.value || ""),
          remaining_op: String(document.querySelector('[data-filter-key="remaining"][data-filter-role="op"]')?.value || ""),
          remaining_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="remaining"][data-filter-role="value"]')?.value || ""),
          risk_remaining_op: String(document.querySelector('[data-filter-key="riskRemaining"][data-filter-role="op"]')?.value || ""),
          risk_remaining_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="riskRemaining"][data-filter-role="value"]')?.value || ""),
          spent_op: String(document.querySelector('[data-filter-key="spent"][data-filter-role="op"]')?.value || ""),
          spent_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="spent"][data-filter-role="value"]')?.value || ""),
          spent_year_op: String(document.querySelector('[data-filter-key="spentYear"][data-filter-role="op"]')?.value || ""),
          spent_year_value: normalizeNumericFilterValue(document.querySelector('[data-filter-key="spentYear"][data-filter-role="value"]')?.value || ""),
          closed_on: String(document.querySelector('[data-filter-key="closedOn"][data-filter-role="text"]')?.value || "").trim(),
          assigned_to: String(document.querySelector('[data-filter-key="assignedTo"][data-filter-role="text"]')?.value || "").trim(),
          fixed_version: String(document.querySelector('[data-filter-key="fixedVersion"][data-filter-role="text"]')?.value || "").trim(),
        }};
      }}

      function buildSnapshotQueryParams(page, includePagination = true) {{
        const filters = normalizeSnapshotFilters(collectSnapshotFilters());
        const params = new URLSearchParams();
        const selectedDateValue = getSelectedSnapshotDate();
        if (selectedDateValue) params.set("captured_for_date", selectedDateValue);
        if (includePagination) {{
          const pageSize = readSnapshotPageSize();
          params.set("page", String(page));
          params.set("page_size", String(pageSize));
        }}
        if (filters.issue_id) params.set("issue_id", filters.issue_id);
        if (filters.subject) params.set("subject", filters.subject);
        for (const value of filters.tracker) params.append("tracker", value);
        for (const value of filters.status) params.append("status", value);
        if (filters.done_ratio_op) params.set("done_ratio_op", filters.done_ratio_op);
        if (filters.done_ratio_value) params.set("done_ratio_value", filters.done_ratio_value);
        if (filters.baseline_op) params.set("baseline_op", filters.baseline_op);
        if (filters.baseline_value) params.set("baseline_value", filters.baseline_value);
        if (filters.estimated_op) params.set("estimated_op", filters.estimated_op);
        if (filters.estimated_value) params.set("estimated_value", filters.estimated_value);
        if (filters.risk_op) params.set("risk_op", filters.risk_op);
        if (filters.risk_value) params.set("risk_value", filters.risk_value);
        if (filters.volume_op) params.set("volume_op", filters.volume_op);
        if (filters.volume_value) params.set("volume_value", filters.volume_value);
        if (filters.risk_volume_op) params.set("risk_volume_op", filters.risk_volume_op);
        if (filters.risk_volume_value) params.set("risk_volume_value", filters.risk_volume_value);
        if (filters.remaining_op) params.set("remaining_op", filters.remaining_op);
        if (filters.remaining_value) params.set("remaining_value", filters.remaining_value);
        if (filters.risk_remaining_op) params.set("risk_remaining_op", filters.risk_remaining_op);
        if (filters.risk_remaining_value) params.set("risk_remaining_value", filters.risk_remaining_value);
        if (filters.spent_op) params.set("spent_op", filters.spent_op);
        if (filters.spent_value) params.set("spent_value", filters.spent_value);
        if (filters.spent_year_op) params.set("spent_year_op", filters.spent_year_op);
        if (filters.spent_year_value) params.set("spent_year_value", filters.spent_year_value);
        if (filters.closed_on) params.set("closed_on", filters.closed_on);
        if (filters.assigned_to) params.set("assigned_to", filters.assigned_to);
        if (filters.fixed_version) params.set("fixed_version", filters.fixed_version);
        return params;
      }}

      function buildSnapshotFilterSignature() {{
        return buildSnapshotQueryParams(1, false).toString();
      }}

      async function loadSnapshotIssues(page = 1) {{
        setSnapshotLoading(true);
        try {{
          const pageSize = readSnapshotPageSize();
          currentSnapshotPageSize = pageSize;
          if (snapshotPageSizeInput) snapshotPageSizeInput.value = String(pageSize);
          window.localStorage.setItem(snapshotPageSizeStorageKey, String(pageSize));
          if (snapshotPaginationInfo) snapshotPaginationInfo.textContent = "Обновляем таблицу...";
          const params = buildSnapshotQueryParams(page, true);
          const response = await fetch(`/api/projects/{projectRedmineId}/latest-snapshot-issues?${{params.toString()}}`);
          const payload = await response.json();
          if (!response.ok) {{
            window.alert(payload.detail || "Не удалось загрузить задачи среза.");
            updateSnapshotPaginationInfo();
            return;
          }}

          currentSnapshotPage = Number(payload.page || 1);
          currentSnapshotTotalPages = Number(payload.total_pages || 1);
          currentSnapshotFilteredIssues = Number(payload.total_filtered_issues || 0);
          currentSnapshotTotalIssues = Number(payload.total_all_issues || 0);
          currentSnapshotIssues = Array.isArray(payload.issues) ? payload.issues : [];
          currentSnapshotSummary = payload.summary || {{}};
          currentSnapshotDynamicSummary = payload.dynamic_summary || initialSnapshotDynamicSummary;
          currentSnapshotCapturedForDate = String(payload.snapshot_run?.captured_for_date || getSelectedSnapshotDate() || currentSnapshotCapturedForDate || "");
          currentSnapshotWeeklyDeveloperLoad = Array.isArray(payload.weekly_developer_load) ? payload.weekly_developer_load : [];
          renderSnapshotRows(currentSnapshotIssues);
          renderSnapshotSummary(currentSnapshotSummary, currentSnapshotDynamicSummary);
          renderSnapshotWeeklyDeveloperLoad(currentSnapshotWeeklyDeveloperLoad, true);
          calculateSnapshotDeadline();
          updateSnapshotCounts(currentSnapshotIssues.length);
          updateSnapshotPaginationInfo();
          updateSnapshotFilterHeaderOffset();
          currentSnapshotFilterSignature = buildSnapshotFilterSignature();
          updateResetSnapshotFiltersButtonState();
        }} catch (error) {{
          window.alert("Не удалось загрузить задачи среза.");
          updateSnapshotPaginationInfo();
        }} finally {{
          setSnapshotLoading(false);
        }}
      }}

      function resetSnapshotTableFilters() {{
        textFilterInputs.forEach((input) => {{
          input.value = "";
        }});
        multiSelectFilters.forEach((select) => {{
          Array.from(select.options).forEach((option) => {{
            option.selected = false;
          }});
        }});
        numericFilterControls.forEach((input) => {{
          input.value = "";
        }});
        updateResetSnapshotFiltersButtonState();
        loadSnapshotIssues(1);
      }}

      function scheduleSnapshotReload() {{
        const nextFilterSignature = buildSnapshotFilterSignature();
        if (nextFilterSignature === currentSnapshotFilterSignature) {{
          return;
        }}
        if (snapshotReloadTimer) {{
          window.clearTimeout(snapshotReloadTimer);
        }}
        snapshotReloadTimer = window.setTimeout(() => loadSnapshotIssues(1), 250);
      }}

      async function pollRecaptureStatus(targetDate) {{
        try {{
          const response = await fetch("/api/issues/snapshots/capture-status");
          const payload = await response.json();

          if (payload.error_message) {{
            setActionStatus(payload.error_message);
            return;
          }}

          if (!payload.is_running) {{
            window.location.href = `/projects/{projectRedmineId}/latest-snapshot-issues?captured_for_date=${{encodeURIComponent(targetDate)}}`;
            return;
          }}

          const projectName = payload.current_project_name || payload.last_completed_project_name || "без названия";
          const issuesPagesLoaded = Number(payload.current_project_issues_pages_loaded ?? 0);
          const issuesPagesTotal = Number(payload.current_project_issues_pages_total ?? 0);
          const timePagesLoaded = Number(payload.current_project_time_pages_loaded ?? 0);
          const timePagesTotal = Number(payload.current_project_time_pages_total ?? 0);
          const progressParts = [];

          if (issuesPagesTotal > 0) {{
            progressParts.push(`задачи ${{
              issuesPagesLoaded
            }}/${{issuesPagesTotal}} стр.`);
          }}

          if (timePagesTotal > 0) {{
            progressParts.push(`трудозатраты ${{
              timePagesLoaded
            }}/${{timePagesTotal}} стр.`);
          }} else if (issuesPagesTotal > 0 && issuesPagesLoaded >= issuesPagesTotal) {{
            progressParts.push("готовим трудозатраты");
          }}

          const progressSuffix = progressParts.length ? ` (${{
            progressParts.join(", ")
          }})` : "";
          setActionStatus(`Получаем срез по проекту ${{projectName}}${{progressSuffix}}`);
          window.setTimeout(() => pollRecaptureStatus(targetDate), 1500);
        }} catch (error) {{
          setActionStatus("Не удалось получить статус повторного среза.");
        }}
      }}

      document.getElementById("recaptureSnapshotButton")?.addEventListener("click", async () => {{
        setActionStatus("Запускаем повторное получение среза...");
        const response = await fetch("/api/issues/snapshots/recapture-project/{projectRedmineId}", {{
          method: "POST"
        }});
        const payload = await response.json();

        if (!response.ok) {{
          window.alert(payload.detail || "Не удалось запустить повторное получение среза.");
          setActionStatus("");
          return;
        }}

        const targetDate = payload.captured_for_date || "{selectedDate}";
        setActionStatus(payload.detail || "Повторное получение среза запущено.");
        pollRecaptureStatus(targetDate);
      }});

      document.getElementById("deleteSnapshotButton")?.addEventListener("click", async () => {{
        if (!window.confirm("Удалить выбранный срез?")) {{
          return;
        }}

        const selectedDateForDelete = getSelectedSnapshotDate() || "{capturedForDate}";
        const response = await fetch(`/api/issues/snapshots/project/{projectRedmineId}/by-date?captured_for_date=${{encodeURIComponent(selectedDateForDelete)}}`, {{
          method: "DELETE"
        }});
        const payload = await response.json();
        if (!response.ok) {{
          window.alert(payload.detail || "Не удалось удалить срез.");
          return;
        }}

        const nextDate = payload.available_dates?.[0];
        if (nextDate) {{
          window.location.href = `/projects/{projectRedmineId}/latest-snapshot-issues?captured_for_date=${{encodeURIComponent(nextDate)}}`;
          return;
        }}

        window.location.href = `/projects/{projectRedmineId}/latest-snapshot-issues`;
      }});

      applySnapshotPageSizeButton?.addEventListener("click", () => {{
        acknowledgeSnapshotRiskPlanWarning();
        loadSnapshotIssues(1);
      }});

      exportSnapshotCsvButton?.addEventListener("click", () => {{
        const params = buildSnapshotQueryParams(currentSnapshotPage, false);
        window.location.href = `/projects/{projectRedmineId}/latest-snapshot-issues/export.csv?${{params.toString()}}`;
      }});

      viewSnapshotTimeEntriesButton?.addEventListener("click", () => {{
        const selectedTimeEntriesDate = String(capturedForDateSelect?.value || "{capturedForDate}" || "");
        const params = new URLSearchParams();
        if (selectedTimeEntriesDate) {{
          params.set("captured_for_date", selectedTimeEntriesDate);
        }}
        params.append("project_redmine_id", String({projectRedmineId}));
        window.location.href = `/time-entries?${{params.toString()}}`;
      }});

      snapshotPrevPageButton?.addEventListener("click", () => {{
        if (currentSnapshotPage > 1) {{
          loadSnapshotIssues(currentSnapshotPage - 1);
        }}
      }});

      snapshotNextPageButton?.addEventListener("click", () => {{
        if (currentSnapshotPage < currentSnapshotTotalPages) {{
          loadSnapshotIssues(currentSnapshotPage + 1);
        }}
      }});

      textFilterInputs.forEach((input) => {{
        input.addEventListener("input", () => {{
          updateResetSnapshotFiltersButtonState();
          scheduleSnapshotReload();
        }});
      }});
      multiSelectFilters.forEach((select) => {{
        select.addEventListener("change", () => {{
          updateResetSnapshotFiltersButtonState();
          loadSnapshotIssues(1);
        }});
      }});
      numericFilterControls.forEach((control) => {{
        control.addEventListener("input", () => {{
          updateResetSnapshotFiltersButtonState();
          scheduleSnapshotReload();
        }});
        control.addEventListener("change", () => {{
          updateResetSnapshotFiltersButtonState();
          scheduleSnapshotReload();
        }});
      }});

      resetSnapshotFiltersButton?.addEventListener("click", resetSnapshotTableFilters);
      calculateSnapshotDeadlineButton?.addEventListener("click", calculateSnapshotDeadline);
      snapshotUseRiskPlanCheckbox?.addEventListener("change", () => {{
        renderSnapshotSummary(currentSnapshotSummary, currentSnapshotDynamicSummary);
        calculateSnapshotDeadline();
      }});
      populateSnapshotMultiSelects();
      renderSnapshotRows(initialSnapshotIssues);
      renderSnapshotSummary(initialSnapshotSummary, initialSnapshotDynamicSummary);
      renderSnapshotWeeklyDeveloperLoad(initialSnapshotWeeklyDeveloperLoad, true);
      calculateSnapshotDeadline();
      updateSnapshotCounts(initialSnapshotIssues.length);
      updateSnapshotFilterHeaderOffset();
      updateSnapshotTableViewportHeight();
      updateSnapshotPaginationInfo();
      currentSnapshotFilterSignature = buildSnapshotFilterSignature();
      updateResetSnapshotFiltersButtonState();
      window.addEventListener("resize", updateSnapshotFilterHeaderOffset);
      window.addEventListener("resize", updateSnapshotTableViewportHeight);
      window.addEventListener("scroll", updateSnapshotTableViewportHeight, {{ passive: true }});

      const storedSnapshotPageSize = Number(window.localStorage.getItem(snapshotPageSizeStorageKey) || 0);
      if (Number.isFinite(storedSnapshotPageSize) && storedSnapshotPageSize >= 10 && storedSnapshotPageSize <= 10000) {{
        snapshotPageSizeInput.value = String(Math.floor(storedSnapshotPageSize));
      }}
    </script>
  </main>
</body>
</html>"""


SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG = [
    {"key": "id", "label": "ID", "type": "number", "sum": False, "mono": True},
    {"key": "user_name", "label": "Пользователь", "type": "text", "sum": False, "mono": False},
    {"key": "activity_name", "label": "Активность", "type": "text", "sum": False, "mono": False},
    {"key": "hours", "label": "Часы", "type": "hours", "sum": True, "mono": False},
    {"key": "project_name", "label": "Проект", "type": "text", "sum": False, "mono": False},
    {"key": "issue_subject", "label": "Тема задачи", "type": "text", "sum": False, "mono": False},
    {"key": "comments", "label": "Комментарий", "type": "text", "sum": False, "mono": False},
    {"key": "issue_tracker_name", "label": "Трекер задачи", "type": "text", "sum": False, "mono": False},
    {"key": "issue_status_name", "label": "Статус задачи", "type": "text", "sum": False, "mono": False},
    {"key": "spent_on", "label": "Дата списания", "type": "date", "sum": False, "mono": False},
    {"key": "created_on", "label": "Создано", "type": "datetime", "sum": False, "mono": False},
    {"key": "updated_on", "label": "Обновлено", "type": "datetime", "sum": False, "mono": False},
    {"key": "snapshot_run_id", "label": "ID среза", "type": "number", "sum": False, "mono": True},
    {"key": "project_redmine_id", "label": "ID проекта Redmine", "type": "number", "sum": False, "mono": True},
    {"key": "time_entry_redmine_id", "label": "ID списания", "type": "number", "sum": False, "mono": True},
    {"key": "issue_redmine_id", "label": "ID задачи", "type": "number", "sum": False, "mono": True},
    {"key": "user_id", "label": "ID пользователя", "type": "number", "sum": False, "mono": True},
    {"key": "activity_id", "label": "ID активности", "type": "number", "sum": False, "mono": True},
]

SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS = {
    "issue_tracker_name",
    "issue_status_name",
    "activity_name",
}
SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS = 31

SNAPSHOT_TIME_ENTRY_FIXED_WIDTHS = {
    "id": "8ch",
    "user_name": "16ch",
    "activity_name": "15ch",
    "hours": "10ch",
    "snapshot_run_id": "10ch",
    "project_redmine_id": "10ch",
    "project_name": "22ch",
    "time_entry_redmine_id": "10ch",
    "issue_redmine_id": "10ch",
    "issue_subject": "64ch",
    "comments": "32ch",
    "issue_tracker_name": "23ch",
    "issue_status_name": "23ch",
    "user_id": "10ch",
    "activity_id": "10ch",
    "spent_on": "18ch",
    "created_on": "23ch",
    "updated_on": "23ch",
}


def _normalizeSnapshotTimeEntriesDateValue(value: str | None, fallback: str) -> str:
    rawValue = str(value or "").strip()
    if not rawValue:
        return fallback
    try:
        return date.fromisoformat(rawValue).isoformat()
    except ValueError:
        return fallback


def _formatSnapshotTimeEntryCellValue(columnKey: str, value: object) -> str:
    if value in (None, ""):
        return "—"
    if columnKey == "hours":
        return formatPageHours(value)
    if columnKey in {"created_on", "updated_on"}:
        return formatSnapshotPageDateTime(value)
    return str(value)


def _applySnapshotTimeEntriesFilters(
    timeEntries: list[dict[str, object]],
    filters: dict[str, object] | None = None,
) -> list[dict[str, object]]:
    normalizedTextFilters: dict[str, str] = {}
    normalizedMultiFilters: dict[str, list[str]] = {}

    for key, rawValue in (filters or {}).items():
        if key in SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS:
            values = rawValue if isinstance(rawValue, (list, tuple, set)) else [rawValue]
            normalizedValues: list[str] = []
            for value in values:
                normalizedValue = str(value or "").strip().lower()
                if normalizedValue and normalizedValue not in normalizedValues:
                    normalizedValues.append(normalizedValue)
            if normalizedValues:
                normalizedMultiFilters[key] = normalizedValues
            continue

        normalizedValue = str(rawValue or "").strip().lower()
        if normalizedValue:
            normalizedTextFilters[key] = normalizedValue

    if not normalizedTextFilters and not normalizedMultiFilters:
        return list(timeEntries)

    filteredEntries: list[dict[str, object]] = []
    for entry in timeEntries:
        matches = True
        for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
            renderedValue = _formatSnapshotTimeEntryCellValue(column["key"], entry.get(column["key"])).lower()

            multiFilterValues = normalizedMultiFilters.get(column["key"])
            if multiFilterValues is not None:
                if renderedValue not in multiFilterValues:
                    matches = False
                    break
                continue

            filterValue = normalizedTextFilters.get(column["key"])
            if filterValue and filterValue not in renderedValue:
                matches = False
                break
        if matches:
            filteredEntries.append(entry)

    return filteredEntries


def _buildSnapshotTimeEntryFiltersFromQueryParams(queryParams: object) -> dict[str, object]:
    filters: dict[str, object] = {}
    for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
        columnKey = str(column["key"])
        if columnKey in SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS:
            getList = getattr(queryParams, "getlist", None)
            values = getList(columnKey) if callable(getList) else []
            singleValue = getattr(queryParams, "get", lambda _key, _default=None: _default)(columnKey)
            filters[columnKey] = values or singleValue
        else:
            filters[columnKey] = getattr(queryParams, "get", lambda _key, _default=None: _default)(columnKey)
    return filters


def _buildSnapshotTimeEntriesExcelResponse(
    timeEntries: list[dict[str, object]],
    fileName: str,
    title: str = "Списание времени",
) -> Response:
    totalHours = sum(float(entry.get("hours") or 0) for entry in timeEntries)
    output = io.StringIO(newline="")
    output.write("""<!doctype html>
<html>
<head>
  <meta charset="windows-1251">
  <style>
    table { border-collapse: collapse; }
    th, td { border: 1px solid #999; padding: 4px 6px; vertical-align: top; }
    th { background: #eef6f7; font-weight: 700; }
    tfoot td { font-weight: 700; background: #f8fbfd; }
  </style>
</head>
<body>
""")
    output.write(f"<h1>{escape(title)}</h1>\n")
    output.write("<table>\n<thead><tr>")
    for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
        output.write(f"<th>{escape(str(column['label']))}</th>")
    output.write("</tr></thead>\n<tbody>\n")
    for entry in timeEntries:
        output.write("<tr>")
        for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
            columnKey = str(column["key"])
            output.write(f"<td>{escape(_formatSnapshotTimeEntryCellValue(columnKey, entry.get(columnKey)))}</td>")
        output.write("</tr>\n")
    output.write("</tbody>\n<tfoot><tr>")
    for index, column in enumerate(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG):
        columnKey = str(column["key"])
        if index == 0:
            output.write(f"<td>Итого: {len(timeEntries)}</td>")
        elif columnKey == "hours":
            output.write(f"<td>{escape(formatPageHours(totalHours))}</td>")
        else:
            output.write("<td></td>")
    output.write("</tr></tfoot>\n</table>\n</body>\n</html>")
    content = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=content,
        media_type="application/vnd.ms-excel; charset=windows-1251",
        headers={"Content-Disposition": f'attachment; filename="{fileName}"'},
    )


def _buildDefaultSnapshotTimeEntryFilters() -> dict[str, list[str]]:
    return {
        "issue_tracker_name": list(SNAPSHOT_DEVELOPMENT_TIME_ENTRY_TRACKERS),
    }


def buildSnapshotTimeEntriesPage(
    projectRedmineId: int,
    capturedForDate: str | None,
    dateFrom: str | None,
    dateTo: str | None,
) -> str:
    today = date.today()
    defaultCapturedForDate = today.isoformat()
    defaultDateFrom = date(today.year, 1, 1).isoformat()
    defaultDateTo = today.isoformat()
    defaultPageSize = 1000

    selectedCapturedForDate = _normalizeSnapshotTimeEntriesDateValue(capturedForDate, defaultCapturedForDate)
    selectedDateFrom = _normalizeSnapshotTimeEntriesDateValue(dateFrom, defaultDateFrom)
    selectedDateTo = _normalizeSnapshotTimeEntriesDateValue(dateTo, defaultDateTo)
    if selectedDateFrom > selectedDateTo:
        selectedDateFrom, selectedDateTo = selectedDateTo, selectedDateFrom

    snapshotPayload = getSnapshotTimeEntriesForProjectByDateRange(
        projectRedmineId,
        selectedCapturedForDate,
        selectedDateFrom,
        selectedDateTo,
    )
    snapshotRun = snapshotPayload["snapshot_run"]
    timeEntries = list(snapshotPayload.get("time_entries") or [])
    storedProjects = listStoredProjects()
    storedProject = next(
        (item for item in storedProjects if int(item.get("redmine_id") or 0) == projectRedmineId),
        None,
    )
    storedProjectIdentifierRaw = str((storedProject or {}).get("identifier") or "").strip()

    if snapshotRun is None:
        navPanelHtml = buildProjectContextNavPanel(
            projectRedmineId,
            storedProjectIdentifierRaw,
            currentPage="time_entries",
        )
        return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Списание времени</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    body {{ margin: 0; font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: #ffffff; color: #16324a; }}
    main {{ max-width: 1400px; margin: 0 auto; padding: 24px 20px 48px; position: relative; }}
    {buildProjectContextNavCss()}
    h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
    .meta {{ color: #64798d; margin: 0 0 24px; }}
    .toolbar {{ display: flex; gap: 12px; align-items: flex-end; flex-wrap: wrap; margin: 0 0 18px; }}
    .toolbar label {{ display: flex; flex-direction: column; gap: 6px; font-weight: 600; color: #16324a; }}
    .toolbar input {{ border: 1px solid #d9e5eb; border-radius: 6px; padding: 8px 10px; font: inherit; }}
    .toolbar button {{ border: 1px solid #d9e5eb; border-radius: 6px; padding: 10px 14px; font: inherit; font-weight: 600; cursor: pointer; background: #eef2f5; color: #16324a; }}
    .empty-state {{ padding: 18px 20px; border: 1px solid #d9e5eb; border-radius: 8px; background: #f8fbfd; color: #64798d; }}
    .time-entries-loading-overlay {{
      position: fixed;
      inset: 0;
      display: none;
      align-items: center;
      justify-content: center;
      gap: 14px;
      background: rgba(22, 50, 74, 0.22);
      backdrop-filter: blur(1px);
      z-index: 1000;
    }}
    .time-entries-loading-overlay.is-visible {{ display: flex; }}
    .time-entries-loading-spinner {{
      width: 34px;
      height: 34px;
      border-radius: 999px;
      border: 4px solid rgba(255,255,255,0.5);
      border-top-color: #375d77;
      animation: time-entries-spin 0.9s linear infinite;
    }}
    .time-entries-loading-text {{
      padding: 12px 16px;
      border-radius: 12px;
      background: rgba(255,255,255,0.96);
      color: #16324a;
      font-weight: 700;
      box-shadow: 0 18px 42px rgba(22, 50, 74, 0.18);
    }}
    @keyframes time-entries-spin {{
      from {{ transform: rotate(0deg); }}
      to {{ transform: rotate(360deg); }}
    }}
  </style>
</head>
<body>
  <main>
    {navPanelHtml}
    <h1>Списание времени</h1>
    <p class="meta">Для проекта с ID {projectRedmineId} срезы пока не найдены.</p>
    <form class="toolbar" method="get" id="timeEntriesForm">
      <label>Дата среза
        <input type="date" name="captured_for_date" value="{escape(selectedCapturedForDate)}">
      </label>
      <label>Дата от
        <input type="date" name="date_from" value="{escape(selectedDateFrom)}">
      </label>
      <label>Дата до
        <input type="date" name="date_to" value="{escape(selectedDateTo)}">
      </label>
      <button type="submit">Показать</button>
    </form>
    <div class="empty-state">Для даты среза {escape(selectedCapturedForDate)} списания времени не найдены. Если срез за эту дату еще не получен, сначала загрузите его.</div>
    <div class="time-entries-loading-overlay" id="timeEntriesLoadingOverlay" aria-hidden="true">
      <span class="time-entries-loading-spinner" aria-hidden="true"></span>
      <span class="time-entries-loading-text">Загружаем списания...</span>
    </div>
  </main>
  <script>
    const timeEntriesForm = document.getElementById("timeEntriesForm");
    const timeEntriesLoadingOverlay = document.getElementById("timeEntriesLoadingOverlay");
    function setTimeEntriesLoading(isLoading) {{
      if (!(timeEntriesLoadingOverlay instanceof HTMLElement)) {{
        return;
      }}
      timeEntriesLoadingOverlay.classList.toggle("is-visible", Boolean(isLoading));
      timeEntriesLoadingOverlay.setAttribute("aria-hidden", isLoading ? "false" : "true");
    }}
    timeEntriesForm?.addEventListener("submit", () => {{
      setTimeEntriesLoading(true);
    }});
  </script>
</body>
</html>"""

    selectedSnapshotDateRaw = str(snapshotRun.get("captured_for_date") or "")
    projectName = escape(str(snapshotRun.get("project_name") or "—"))
    projectIdentifierRaw = str(snapshotRun.get("project_identifier") or storedProjectIdentifierRaw).strip()
    projectIdentifier = escape(projectIdentifierRaw or "—")
    snapshotPageUrl = f"/projects/{projectRedmineId}/latest-snapshot-issues"
    comparePageUrl = f"/projects/{projectRedmineId}/compare-snapshots"
    if selectedSnapshotDateRaw:
        snapshotPageUrl += f"?captured_for_date={quote(selectedSnapshotDateRaw)}"
        comparePageUrl += f"?right_date={quote(selectedSnapshotDateRaw)}"
    navPanelHtml = buildProjectContextNavPanel(
        projectRedmineId,
        projectIdentifierRaw,
        currentPage="time_entries",
        snapshotUrl=snapshotPageUrl,
        compareUrl=comparePageUrl,
    )

    defaultTimeEntryFilters = _buildDefaultSnapshotTimeEntryFilters()
    filteredEntries = _applySnapshotTimeEntriesFilters(timeEntries, defaultTimeEntryFilters)
    totalHours = sum(float(entry.get("hours") or 0) for entry in filteredEntries)
    timeEntriesJson = json.dumps(timeEntries, ensure_ascii=False, default=str)
    columnConfigJson = json.dumps(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG, ensure_ascii=False)
    redmineIssueUrlBase = f"{(config.redmineUrl or 'https://redmine.sms-it.ru').rstrip('/')}/issues/"
    redmineIssueUrlBaseJson = json.dumps(redmineIssueUrlBase, ensure_ascii=False)
    exportUrlBase = f"/projects/{projectRedmineId}/time-entries/export.csv"
    exportExcelUrlBase = f"/projects/{projectRedmineId}/time-entries/export.xls"
    filterOptionsByKey: dict[str, list[str]] = {}
    for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
        columnKey = str(column["key"])
        if columnKey not in SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS:
            continue
        optionValues = sorted(
            {
                _formatSnapshotTimeEntryCellValue(columnKey, entry.get(columnKey))
                for entry in timeEntries
            },
            key=lambda value: str(value).lower(),
        )
        filterOptionsByKey[columnKey] = optionValues
    filterOptionsByKeyJson = json.dumps(filterOptionsByKey, ensure_ascii=False)
    columnWidthCss = "\n".join(
        f'.col-{columnKey} {{ width: {columnWidth}; min-width: {columnWidth}; max-width: {columnWidth}; }}'
        for columnKey, columnWidth in SNAPSHOT_TIME_ENTRY_FIXED_WIDTHS.items()
    )

    headerCells = "".join(
        f'<th class="col-{escape(str(column["key"]))}" data-column-key="{escape(str(column["key"]))}">{escape(str(column["label"]))}</th>'
        for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG
    )
    filterCellsList: list[str] = []
    for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
        columnKey = str(column["key"])
        if columnKey in SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS:
            defaultSelectedValues = {
                str(value or "").strip().lower()
                for value in defaultTimeEntryFilters.get(columnKey, [])
            }
            optionsHtml = "".join(
                f'<option value="{escape(optionValue)}"{" selected" if optionValue.strip().lower() in defaultSelectedValues else ""}>{escape(optionValue)}</option>'
                for optionValue in filterOptionsByKey.get(columnKey, [])
            )
            filterCellsList.append(
                f'<th class="col-{escape(columnKey)}"><select class="filter-input-table filter-select-table" data-filter-key="{escape(columnKey)}" multiple size="3">{optionsHtml}</select></th>'
            )
        else:
            filterCellsList.append(
                f'<th class="col-{escape(columnKey)}"><input class="filter-input-table" type="text" data-filter-key="{escape(columnKey)}"></th>'
            )
    filterCells = "".join(filterCellsList)
    footerCellsList: list[str] = []
    for index, column in enumerate(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG):
        columnKey = str(column["key"])
        if index == 0:
            footerCellsList.append(
                f'<th class="summary-label">Итого: <span id="timeEntriesFilteredCount">{len(filteredEntries)}</span></th>'
            )
            continue
        if columnKey == "hours":
            footerCellsList.append(
                f'<th class="summary-value" data-summary-key="{escape(columnKey)}"></th>'
            )
        else:
            footerCellsList.append("<th></th>")
    footerCells = "".join(footerCellsList)

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Списание времени</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{
      --bg: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --panel: #ffffff;
      --header: #eef6f7;
      --header-2: #f7fbfc;
      --brand: #33bdd8;
      --time-filter-top: 44px;
    }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: var(--bg); color: var(--text); }}
    main {{ max-width: 1720px; margin: 0 auto; padding: 24px 20px 48px; }}
    {buildProjectContextNavCss()}
    h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
    .meta {{ color: var(--muted); margin: 0 0 18px; font-size: 1rem; }}
    .meta-strong {{ color: var(--brand); font-weight: 400; }}
    .toolbar {{ display: flex; gap: 12px; align-items: flex-end; flex-wrap: wrap; margin: 0 0 18px; }}
    .toolbar label {{ display: flex; flex-direction: column; gap: 6px; font-weight: 600; color: var(--text); }}
    .toolbar input {{ border: 1px solid var(--line); border-radius: 6px; padding: 8px 10px; font: inherit; }}
    .toolbar button {{ border: 1px solid var(--line); border-radius: 6px; padding: 10px 14px; font: inherit; font-weight: 600; cursor: pointer; background: #eef2f5; color: #16324a; }}
    .secondary {{ background: #eef2f5; color: #16324a; border: 1px solid var(--line); }}
    .table-actions {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; margin-left: auto; }}
    .pagination-wrap {{ display: flex; justify-content: space-between; align-items: center; gap: 12px; margin: 0 0 12px; flex-wrap: wrap; }}
    .pagination-buttons {{ display: flex; gap: 8px; align-items: center; }}
    .pagination-info, .summary-note {{ color: var(--muted); font-size: 0.94rem; }}
    .page-size-label {{ display: flex; flex-direction: column; gap: 6px; color: var(--text); font-weight: 600; }}
    .page-size-hint {{ color: var(--muted); font-weight: 600; }}
    .page-size-input {{ width: 110px; }}
    .table-wrap {{ position: relative; min-height: 420px; overflow: auto; border: 1px solid var(--line); border-radius: 8px; background: var(--panel); }}
    .time-entries-loading-overlay {{
      position: fixed;
      inset: 0;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-direction: column;
      gap: 14px;
      background: rgba(255, 255, 255, 0.78);
      backdrop-filter: blur(1px);
      z-index: 9999;
      opacity: 0;
      pointer-events: none;
      transition: opacity 140ms ease;
    }}
    .time-entries-loading-overlay.is-visible {{ opacity: 1; pointer-events: auto; }}
    .time-entries-loading-spinner {{
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: 3px solid rgba(82, 206, 230, 0.24);
      border-top-color: #52cee6;
      animation: time-entries-spin 0.8s linear infinite;
    }}
    .time-entries-loading-text {{ font-weight: 700; color: #375d77; }}
    @keyframes time-entries-spin {{ to {{ transform: rotate(360deg); }} }}
    table {{ width: 100%; border-collapse: separate; border-spacing: 0; min-width: 2200px; table-layout: fixed; background: var(--panel); }}
    th, td {{ text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--line); vertical-align: top; }}
    thead .header-row th {{
      position: sticky;
      top: 0;
      z-index: 4;
      background: var(--header);
      color: #426179;
      text-transform: uppercase;
      font-size: 0.74rem;
      line-height: 1.15;
    }}
    thead .filter-row th {{
      position: sticky;
      top: var(--time-filter-top);
      z-index: 3;
      background: var(--header-2);
      padding-top: 6px;
      padding-bottom: 6px;
      box-shadow: inset 0 1px 0 var(--line);
    }}
    tfoot .footer-row th {{
      position: sticky;
      bottom: 0;
      z-index: 4;
      background: #ffffff;
      color: #173b5a;
      text-transform: none;
      font-size: 0.92rem;
      box-shadow: inset 0 1px 0 var(--line);
    }}
    tr:last-child td {{ border-bottom: 0; }}
    .mono {{ font-family: Consolas, "Courier New", monospace; white-space: nowrap; }}
    .time-entry-redmine-link {{
      color: inherit;
      text-decoration: underline;
      text-decoration-style: dotted;
      text-decoration-color: rgba(55, 93, 119, 0.45);
      text-underline-offset: 4px;
    }}
    .time-entry-redmine-link:hover {{
      color: #375d77;
      text-decoration-color: #375d77;
    }}
    .filter-input-table {{ width: 100%; border: 1px solid var(--line); border-radius: 6px; padding: 5px 7px; font-size: 0.82rem; line-height: 1.2; background: #ffffff; color: var(--text); }}
    .filter-select-table {{ min-height: 78px; padding-top: 4px; padding-bottom: 4px; }}
    {columnWidthCss}
    .summary-label {{ font-weight: 700; white-space: nowrap; }}
    .summary-value {{ font-weight: 700; white-space: nowrap; }}
    .empty-state {{ padding: 18px 20px; border: 1px solid var(--line); border-radius: 8px; background: #f8fbfd; color: var(--muted); }}
  </style>
</head>
<body>
  <main>
    {navPanelHtml}
    <h1>Списание времени</h1>
    <p class="meta">Проект: <span class="meta-strong">{projectName}</span>. Идентификатор: <span class="meta-strong">{projectIdentifier}</span>. Дата среза: {escape(selectedSnapshotDateRaw or "—")}.</p>
    <form class="toolbar" id="timeEntriesForm" method="get">
      <label>Дата среза
        <input type="date" name="captured_for_date" value="{escape(selectedSnapshotDateRaw or selectedCapturedForDate)}">
      </label>
      <label>Дата от
        <input type="date" name="date_from" value="{escape(selectedDateFrom)}">
      </label>
      <label>Дата до
        <input type="date" name="date_to" value="{escape(selectedDateTo)}">
      </label>
      <label class="page-size-label" for="timeEntriesPageSizeInput">Записей на странице</label>
      <input class="page-size-input" id="timeEntriesPageSizeInput" type="number" min="10" max="10000" step="10" value="{defaultPageSize}">
      <div class="table-actions">
        <button type="submit">Показать</button>
        <button type="button" class="secondary" id="exportTimeEntriesCsvButton">Выгрузить CSV</button>
        <button type="button" class="secondary" id="exportTimeEntriesExcelButton">Выгрузить Excel</button>
        <button type="button" class="secondary" id="resetTimeEntryFiltersButton">Сбросить фильтр</button>
      </div>
    </form>
    <div class="pagination-wrap">
      <div class="pagination-buttons">
        <button type="button" class="secondary" id="timeEntriesPrevPageButton">← Назад</button>
        <button type="button" class="secondary" id="timeEntriesNextPageButton">Вперед →</button>
      </div>
      <div class="pagination-info" id="timeEntriesPaginationInfo">Страница 1 из 1</div>
    </div>
    <p class="summary-note">По текущему диапазону найдено записей: <span id="timeEntriesVisibleCount">{len(filteredEntries)}</span>. Сумма часов: <span id="timeEntriesHoursSummary">{formatPageHours(totalHours)}</span>.</p>
    <div class="table-wrap">
      <table id="snapshotTimeEntriesTable">
        <thead>
          <tr class="header-row">
            {headerCells}
          </tr>
          <tr class="filter-row">
            {filterCells}
          </tr>
        </thead>
        <tbody id="snapshotTimeEntriesTableBody">
          <tr><td colspan="{len(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG)}">Загружаем списания...</td></tr>
        </tbody>
        <tfoot>
          <tr class="footer-row">
            {footerCells}
          </tr>
        </tfoot>
      </table>
    </div>
    <div class="time-entries-loading-overlay" id="timeEntriesLoadingOverlay" aria-hidden="true">
      <span class="time-entries-loading-spinner" aria-hidden="true"></span>
      <span class="time-entries-loading-text">Загружаем списания...</span>
    </div>
    <script>
      const timeEntriesForm = document.getElementById("timeEntriesForm");
      const timeEntryColumns = {columnConfigJson};
      const timeEntryFilterOptionsByKey = {filterOptionsByKeyJson};
      const allTimeEntries = {timeEntriesJson};
      const redmineIssueUrlBase = {redmineIssueUrlBaseJson};
      const timeEntriesTable = document.getElementById("snapshotTimeEntriesTable");
      const timeEntriesTableWrap = document.querySelector(".table-wrap");
      const timeEntriesTableBody = document.getElementById("snapshotTimeEntriesTableBody");
      const timeEntriesVisibleCount = document.getElementById("timeEntriesVisibleCount");
      const timeEntriesHoursSummary = document.getElementById("timeEntriesHoursSummary");
      const timeEntriesPageSizeInput = document.getElementById("timeEntriesPageSizeInput");
      const timeEntriesPageSizeLabel = document.querySelector('label[for="timeEntriesPageSizeInput"]');
      const timeEntriesLoadingOverlay = document.getElementById("timeEntriesLoadingOverlay");
      const timeEntriesPrevPageButton = document.getElementById("timeEntriesPrevPageButton");
      const timeEntriesNextPageButton = document.getElementById("timeEntriesNextPageButton");
      const timeEntriesPaginationInfo = document.getElementById("timeEntriesPaginationInfo");
      const exportTimeEntriesCsvButton = document.getElementById("exportTimeEntriesCsvButton");
      const exportTimeEntriesExcelButton = document.getElementById("exportTimeEntriesExcelButton");
      const resetTimeEntryFiltersButton = document.getElementById("resetTimeEntryFiltersButton");
      const timeEntriesSummaryLabelCell = document.querySelector("tfoot .summary-label");
      const timeEntriesFilterInputs = Array.from(document.querySelectorAll("[data-filter-key]"));
      const timeEntriesPageSizeStorageKey = "snapshotTimeEntriesPageSize";
      let currentTimeEntriesPage = 1;
      let currentTimeEntriesTotalPages = 1;

      if (timeEntriesSummaryLabelCell) {{
        timeEntriesSummaryLabelCell.textContent = "Итого";
      }}

      if (timeEntriesPageSizeLabel && timeEntriesPageSizeInput) {{
        timeEntriesPageSizeLabel.textContent = "";
        const pageSizeHint = document.createElement("span");
        pageSizeHint.className = "page-size-hint";
        pageSizeHint.textContent = "Записей на странице";
        timeEntriesPageSizeLabel.appendChild(pageSizeHint);
        timeEntriesPageSizeLabel.appendChild(timeEntriesPageSizeInput);
      }}

      function setTimeEntriesLoading(isLoading) {{
        if (!timeEntriesLoadingOverlay) {{
          return;
        }}
        timeEntriesLoadingOverlay.classList.toggle("is-visible", Boolean(isLoading));
        timeEntriesLoadingOverlay.setAttribute("aria-hidden", isLoading ? "false" : "true");
      }}

      function escapeHtml(value) {{
        return String(value ?? "").replace(/[&<>"']/g, (char) => {{
          return {{
            "&": "&amp;",
            "<": "&lt;",
            ">": "&gt;",
            '"': "&quot;",
            "'": "&#39;",
          }}[char] || char;
        }});
      }}

      function formatHours(value) {{
        const parsed = Number(value ?? 0);
        if (!Number.isFinite(parsed)) {{
          return "0,0";
        }}
        return parsed.toFixed(1).replace(".", ",");
      }}

      function formatDateTime(value) {{
        if (!value) {{
          return "—";
        }}
        return String(value).replace("T", " ").replace("+00:00", " UTC");
      }}

      function renderTimeEntryCell(entry, column) {{
        const value = entry?.[column.key];
        if (value === null || value === undefined || value === "") {{
          return "—";
        }}
        if (column.key === "hours") {{
          return formatHours(value);
        }}
        if (column.key === "created_on" || column.key === "updated_on") {{
          return formatDateTime(value);
        }}
        return String(value);
      }}

      function renderTimeEntryCellHtml(entry, column) {{
        const renderedValue = renderTimeEntryCell(entry, column);
        if (column.key !== "issue_redmine_id" || renderedValue === "—") {{
          return escapeHtml(renderedValue);
        }}
        const issueId = String(entry?.issue_redmine_id ?? "").trim();
        if (!/^\\d+$/.test(issueId)) {{
          return escapeHtml(renderedValue);
        }}
        const issueUrl = `${{redmineIssueUrlBase}}${{encodeURIComponent(issueId)}}`;
        return `<a class="time-entry-redmine-link" href="${{escapeHtml(issueUrl)}}" target="_blank" rel="noreferrer">${{escapeHtml(renderedValue)}}</a>`;
      }}

      function getTimeEntryColumn(key) {{
        return timeEntryColumns.find((column) => column.key === key) || null;
      }}

      function getCurrentTimeEntryFilters() {{
        const filters = {{}};
        for (const input of timeEntriesFilterInputs) {{
          const filterKey = String(input.dataset.filterKey || "");
          if (input instanceof HTMLSelectElement && input.multiple) {{
            const selectedValues = Array.from(input.selectedOptions)
              .map((option) => String(option.value || "").trim().toLowerCase())
              .filter(Boolean);
            if (selectedValues.length) {{
              filters[filterKey] = selectedValues;
            }}
            continue;
          }}
          const filterValue = String(input.value || "").trim().toLowerCase();
          if (filterValue) {{
            filters[filterKey] = filterValue;
          }}
        }}
        return filters;
      }}

      function getFilteredTimeEntries() {{
        const filters = getCurrentTimeEntryFilters();
        const activeKeys = Object.keys(filters).filter((key) => {{
          const value = filters[key];
          return Array.isArray(value) ? value.length > 0 : Boolean(value);
        }});
        if (!activeKeys.length) {{
          return allTimeEntries.slice();
        }}
        return allTimeEntries.filter((entry) => {{
          return activeKeys.every((key) => {{
            const column = getTimeEntryColumn(key);
            if (!column) {{
              return true;
            }}
            const renderedValue = renderTimeEntryCell(entry, column).toLowerCase();
            const filterValue = filters[key];
            if (Array.isArray(filterValue)) {{
              return filterValue.includes(renderedValue);
            }}
            return renderedValue.includes(filterValue);
          }});
        }});
      }}

      function updateTimeEntriesStickyOffsets() {{
        const headerRow = timeEntriesTable?.querySelector("thead .header-row");
        const filterRow = timeEntriesTable?.querySelector("thead .filter-row");
        if (!headerRow || !filterRow || !timeEntriesTable) {{
          return;
        }}
        const headerHeight = Math.ceil(headerRow.getBoundingClientRect().height || 44);
        timeEntriesTable.style.setProperty("--time-filter-top", `${{headerHeight}}px`);
      }}

      function updateTimeEntriesTableViewportHeight() {{
        if (!timeEntriesTableWrap) {{
          return;
        }}
        const rect = timeEntriesTableWrap.getBoundingClientRect();
        const availableHeight = Math.max(420, Math.floor(window.innerHeight - Math.max(rect.top, 0) - 12));
        timeEntriesTableWrap.style.height = `${{availableHeight}}px`;
      }}

      function updateTimeEntrySummary(filteredEntries) {{
        timeEntriesVisibleCount.textContent = String(filteredEntries.length);
        const totalHours = filteredEntries.reduce((sum, entry) => sum + Number(entry?.hours || 0), 0);
        timeEntriesHoursSummary.textContent = formatHours(totalHours);
        const countCell = document.getElementById("timeEntriesFilteredCount");
        if (countCell) {{
          countCell.textContent = String(filteredEntries.length);
        }}
        const hoursSummaryCell = document.querySelector('tfoot [data-summary-key="hours"]');
        if (hoursSummaryCell) {{
          hoursSummaryCell.textContent = formatHours(totalHours);
        }}
      }}

      function updateTimeEntriesPagination(filteredEntries) {{
        const requestedPageSize = Number(timeEntriesPageSizeInput?.value || {defaultPageSize});
        const safePageSize = Number.isFinite(requestedPageSize) ? Math.min(10000, Math.max(10, Math.floor(requestedPageSize))) : {defaultPageSize};
        timeEntriesPageSizeInput.value = String(safePageSize);
        window.localStorage.setItem(timeEntriesPageSizeStorageKey, String(safePageSize));

        currentTimeEntriesTotalPages = Math.max(1, Math.ceil(filteredEntries.length / safePageSize));
        currentTimeEntriesPage = Math.min(currentTimeEntriesPage, currentTimeEntriesTotalPages);
        const startIndex = (currentTimeEntriesPage - 1) * safePageSize;
        const pageEntries = filteredEntries.slice(startIndex, startIndex + safePageSize);

        timeEntriesPaginationInfo.textContent = `Страница ${{currentTimeEntriesPage}} из ${{currentTimeEntriesTotalPages}}`;
        timeEntriesPrevPageButton.disabled = currentTimeEntriesPage <= 1;
        timeEntriesNextPageButton.disabled = currentTimeEntriesPage >= currentTimeEntriesTotalPages;
        return pageEntries;
      }}

      function renderTimeEntriesRows(entries) {{
        if (!entries.length) {{
          timeEntriesTableBody.innerHTML = `<tr><td colspan="${{timeEntryColumns.length}}">За выбранный период списания времени не найдены.</td></tr>`;
          return;
        }}

        timeEntriesTableBody.innerHTML = entries.map((entry) => {{
          const cells = timeEntryColumns.map((column) => {{
            const valueClasses = [`col-${{column.key}}`];
            if (column.mono) {{
              valueClasses.push("mono");
            }}
            return `<td class="${{valueClasses.join(" ")}}">${{renderTimeEntryCellHtml(entry, column)}}</td>`;
          }}).join("");
          return `<tr>${{cells}}</tr>`;
        }}).join("");
      }}

      function rerenderTimeEntries(resetPage = false) {{
        const filteredEntries = getFilteredTimeEntries();
        if (resetPage) {{
          currentTimeEntriesPage = 1;
        }}
        updateTimeEntrySummary(filteredEntries);
        const pageEntries = updateTimeEntriesPagination(filteredEntries);
        renderTimeEntriesRows(pageEntries);
        updateTimeEntriesStickyOffsets();
        updateTimeEntriesTableViewportHeight();
      }}

      function buildTimeEntriesExportParams() {{
        const params = new URLSearchParams();
        const capturedForDateInput = document.querySelector('[name="captured_for_date"]');
        const dateFromInput = document.querySelector('[name="date_from"]');
        const dateToInput = document.querySelector('[name="date_to"]');
        if (capturedForDateInput?.value) {{
          params.set("captured_for_date", capturedForDateInput.value);
        }}
        if (dateFromInput?.value) {{
          params.set("date_from", dateFromInput.value);
        }}
        if (dateToInput?.value) {{
          params.set("date_to", dateToInput.value);
        }}
        const filters = getCurrentTimeEntryFilters();
        for (const [key, value] of Object.entries(filters)) {{
          if (Array.isArray(value)) {{
            value.forEach((item) => params.append(key, item));
          }} else if (value) {{
            params.set(key, value);
          }}
        }}
        return params;
      }}

      timeEntriesFilterInputs.forEach((input) => {{
        const eventName = input instanceof HTMLSelectElement ? "change" : "input";
        input.addEventListener(eventName, () => rerenderTimeEntries(true));
      }});

      timeEntriesPrevPageButton?.addEventListener("click", () => {{
        if (currentTimeEntriesPage > 1) {{
          currentTimeEntriesPage -= 1;
          rerenderTimeEntries(false);
        }}
      }});

      timeEntriesNextPageButton?.addEventListener("click", () => {{
        if (currentTimeEntriesPage < currentTimeEntriesTotalPages) {{
          currentTimeEntriesPage += 1;
          rerenderTimeEntries(false);
        }}
      }});

      timeEntriesPageSizeInput?.addEventListener("change", () => rerenderTimeEntries(true));
      resetTimeEntryFiltersButton?.addEventListener("click", () => {{
        timeEntriesFilterInputs.forEach((input) => {{
          if (input instanceof HTMLSelectElement && input.multiple) {{
            Array.from(input.options).forEach((option) => {{
              option.selected = false;
            }});
            return;
          }}
          input.value = "";
        }});
        rerenderTimeEntries(true);
      }});

      exportTimeEntriesCsvButton?.addEventListener("click", () => {{
        const params = buildTimeEntriesExportParams();
        window.location.href = `{exportUrlBase}?${{params.toString()}}`;
      }});

      exportTimeEntriesExcelButton?.addEventListener("click", () => {{
        const params = buildTimeEntriesExportParams();
        window.location.href = `{exportExcelUrlBase}?${{params.toString()}}`;
      }});

      timeEntriesForm?.addEventListener("submit", () => {{
        setTimeEntriesLoading(true);
      }});

      const storedTimeEntriesPageSize = Number(window.localStorage.getItem(timeEntriesPageSizeStorageKey) || 0);
      if (Number.isFinite(storedTimeEntriesPageSize) && storedTimeEntriesPageSize >= 10 && storedTimeEntriesPageSize <= 10000) {{
        timeEntriesPageSizeInput.value = String(Math.floor(storedTimeEntriesPageSize));
      }}

      rerenderTimeEntries(true);
      window.addEventListener("resize", updateTimeEntriesStickyOffsets);
      window.addEventListener("resize", updateTimeEntriesTableViewportHeight);
      window.addEventListener("scroll", updateTimeEntriesTableViewportHeight, {{ passive: true }});
    </script>
  </main>
</body>
</html>"""


def buildGroupedSnapshotTimeEntriesPage(
    projectRedmineIds: list[int],
    capturedForDate: str | None,
    dateFrom: str | None,
    dateTo: str | None,
) -> str:
    today = date.today()
    shouldLoadTimeEntries = bool(str(dateFrom or "").strip() or str(dateTo or "").strip())
    selectedCapturedForDate = _normalizeSnapshotTimeEntriesDateValue(capturedForDate, today.isoformat())
    selectedDateFrom = _normalizeSnapshotTimeEntriesDateValue(dateFrom, date(today.year, 1, 1).isoformat())
    selectedDateTo = _normalizeSnapshotTimeEntriesDateValue(dateTo, today.isoformat())
    if selectedDateFrom > selectedDateTo:
        selectedDateFrom, selectedDateTo = selectedDateTo, selectedDateFrom
    selectedRangeDays = (date.fromisoformat(selectedDateTo) - date.fromisoformat(selectedDateFrom)).days + 1
    isTimeEntriesRangeTooLarge = selectedRangeDays > SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS

    projectIds = sorted({int(projectId) for projectId in projectRedmineIds if int(projectId or 0) > 0})
    storedProjectsById = {
        int(project.get("redmine_id") or 0): project
        for project in listStoredProjects()
        if int(project.get("redmine_id") or 0) > 0
    }
    timeEntries: list[dict[str, object]] = []
    if shouldLoadTimeEntries and not isTimeEntriesRangeTooLarge:
        for projectId in projectIds:
            try:
                snapshotPayload = getSnapshotTimeEntriesForProjectByDateRange(
                    projectId,
                    selectedCapturedForDate,
                    selectedDateFrom,
                    selectedDateTo,
                )
            except Exception:
                continue
            for entry in snapshotPayload.get("time_entries") or []:
                item = dict(entry)
                item.setdefault("project_redmine_id", projectId)
                if not item.get("project_name"):
                    item["project_name"] = (storedProjectsById.get(projectId) or {}).get("name") or f"Проект {projectId}"
                timeEntries.append(item)

    defaultTimeEntryFilters = _buildDefaultSnapshotTimeEntryFilters()
    filteredEntries = _applySnapshotTimeEntriesFilters(timeEntries, defaultTimeEntryFilters)
    totalHours = sum(float(entry.get("hours") or 0) for entry in filteredEntries)
    redmineIssueUrlBase = f"{(config.redmineUrl or 'https://redmine.sms-it.ru').rstrip('/')}/issues/"
    redmineIssueUrlBaseJson = json.dumps(redmineIssueUrlBase, ensure_ascii=False)
    timeEntriesJson = json.dumps(timeEntries, ensure_ascii=False, default=str)
    columnConfigJson = json.dumps(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG, ensure_ascii=False)
    filterOptionsByKey: dict[str, list[str]] = {}
    for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
        columnKey = str(column["key"])
        if columnKey not in SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS:
            continue
        optionValues = sorted(
            {
                _formatSnapshotTimeEntryCellValue(columnKey, entry.get(columnKey))
                for entry in timeEntries
            },
            key=lambda value: str(value).lower(),
        )
        filterOptionsByKey[columnKey] = optionValues
    columnWidthCss = "\n".join(
        f'.col-{columnKey} {{ width: {columnWidth}; min-width: {columnWidth}; max-width: {columnWidth}; }}'
        for columnKey, columnWidth in SNAPSHOT_TIME_ENTRY_FIXED_WIDTHS.items()
    )
    selectedProjectInputs = "".join(
        f'<input type="hidden" name="project_redmine_id" value="{projectId}">'
        for projectId in projectIds
    )
    selectedProjectIdsJson = json.dumps(projectIds, ensure_ascii=False)
    projectNames = [
        str((storedProjectsById.get(projectId) or {}).get("name") or f"Проект {projectId}")
        for projectId in projectIds
    ]
    projectsLabel = ", ".join(projectNames) if projectNames else "проекты не выбраны"
    headerCells = "".join(
        f'<th class="col-{escape(str(column["key"]))}" data-column-key="{escape(str(column["key"]))}">{escape(str(column["label"]))}</th>'
        for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG
    )
    filterCellsList: list[str] = []
    for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
        columnKey = str(column["key"])
        if columnKey in SNAPSHOT_TIME_ENTRY_MULTISELECT_KEYS:
            defaultSelectedValues = {
                str(value or "").strip().lower()
                for value in defaultTimeEntryFilters.get(columnKey, [])
            }
            optionsHtml = "".join(
                f'<option value="{escape(optionValue)}"{" selected" if optionValue.strip().lower() in defaultSelectedValues else ""}>{escape(optionValue)}</option>'
                for optionValue in filterOptionsByKey.get(columnKey, [])
            )
            filterCellsList.append(
                f'<th class="col-{escape(columnKey)}"><select class="filter-input-table filter-select-table" data-filter-key="{escape(columnKey)}" multiple size="3">{optionsHtml}</select></th>'
            )
        else:
            filterCellsList.append(
                f'<th class="col-{escape(columnKey)}"><input class="filter-input-table" type="text" data-filter-key="{escape(columnKey)}"></th>'
            )
    filterCells = "".join(filterCellsList)
    footerCellsList: list[str] = []
    for index, column in enumerate(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG):
        columnKey = str(column["key"])
        if index == 0:
            footerCellsList.append(
                f'<th class="summary-label">Итого: <span id="timeEntriesFilteredCount">{len(filteredEntries)}</span></th>'
            )
            continue
        if columnKey == "hours":
            footerCellsList.append(
                f'<th class="summary-value" data-summary-key="{escape(columnKey)}">{escape(formatPageHours(totalHours))}</th>'
            )
        else:
            footerCellsList.append("<th></th>")
    footerCells = "".join(footerCellsList)
    rowCells: list[str] = []
    for entry in filteredEntries:
        cells: list[str] = []
        for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG:
            columnKey = str(column["key"])
            renderedValue = _formatSnapshotTimeEntryCellValue(columnKey, entry.get(columnKey))
            cellClasses = [f"col-{columnKey}"]
            if bool(column.get("mono")):
                cellClasses.append("mono")
            cellClass = " ".join(cellClasses)
            if columnKey == "issue_redmine_id" and renderedValue != "—" and str(entry.get("issue_redmine_id") or "").strip().isdigit():
                issueId = str(entry.get("issue_redmine_id") or "").strip()
                issueUrl = f"{redmineIssueUrlBase}{quote(issueId)}"
                cells.append(
                    f'<td class="{cellClass}"><a class="time-entry-redmine-link" href="{escape(issueUrl)}" target="_blank" rel="noreferrer">{escape(renderedValue)}</a></td>'
                )
            else:
                cells.append(f'<td class="{cellClass}">{escape(renderedValue)}</td>')
        rowCells.append(f"<tr>{''.join(cells)}</tr>")
    if rowCells:
        bodyRows = "".join(rowCells)
    elif shouldLoadTimeEntries and isTimeEntriesRangeTooLarge:
        bodyRows = f'<tr><td colspan="{len(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG)}">Период слишком большой для быстрой загрузки. Выберите период не больше {SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS} дней.</td></tr>'
    elif shouldLoadTimeEntries:
        bodyRows = f'<tr><td colspan="{len(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG)}">За выбранный период списания времени не найдены.</td></tr>'
    else:
        bodyRows = f'<tr><td colspan="{len(SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG)}">Укажите период и нажмите «Показать».</td></tr>'

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Списание времени</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{ --line: #d9e5eb; --text: #16324a; --muted: #64798d; --header: #eef6f7; }}
    * {{ box-sizing: border-box; }}
    body {{ margin: 0; font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif; background: #ffffff; color: var(--text); }}
    main {{ max-width: 1720px; margin: 0 auto; padding: 24px 20px 48px; }}
    h1 {{ margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }}
    .meta {{ color: var(--muted); margin: 0 0 18px; }}
    .toolbar {{ display: flex; gap: 12px; align-items: flex-end; flex-wrap: wrap; margin: 0 0 18px; }}
    .toolbar label {{ display: flex; flex-direction: column; gap: 6px; font-weight: 600; }}
    .toolbar input {{ border: 1px solid var(--line); border-radius: 6px; padding: 8px 10px; font: inherit; }}
    .toolbar button {{ border: 1px solid var(--line); border-radius: 6px; padding: 10px 14px; font: inherit; font-weight: 600; cursor: pointer; background: #eef2f5; color: var(--text); }}
    .summary-note {{ color: var(--muted); font-size: 0.94rem; }}
    .table-actions {{ display: flex; align-items: center; gap: 10px; flex-wrap: wrap; }}
    .secondary {{ background: #eef2f5; color: var(--text); border: 1px solid var(--line); }}
    .table-wrap {{ overflow: auto; max-height: calc(100vh - 250px); border: 1px solid var(--line); border-radius: 8px; }}
    table {{ width: 100%; min-width: 2200px; border-collapse: separate; border-spacing: 0; table-layout: fixed; }}
    th, td {{ text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--line); vertical-align: top; }}
    thead .header-row th {{ position: sticky; top: 0; z-index: 3; background: var(--header); color: #426179; text-transform: uppercase; font-size: 0.74rem; }}
    thead .filter-row th {{ position: sticky; top: 39px; z-index: 2; background: #f8fbfd; padding-top: 6px; padding-bottom: 6px; }}
    tfoot .footer-row th {{ position: sticky; bottom: 0; z-index: 3; background: #ffffff; color: #173b5a; font-size: 0.92rem; box-shadow: inset 0 1px 0 var(--line); }}
    .mono {{ font-family: Consolas, "Courier New", monospace; white-space: nowrap; }}
    .time-entry-redmine-link {{ color: inherit; text-decoration: underline; text-decoration-style: dotted; text-decoration-color: rgba(55, 93, 119, 0.45); text-underline-offset: 4px; }}
    .time-entry-redmine-link:hover {{ color: #375d77; text-decoration-color: #375d77; }}
    .filter-input-table {{ width: 100%; border: 1px solid var(--line); border-radius: 6px; padding: 5px 7px; font-size: 0.82rem; line-height: 1.2; background: #ffffff; color: var(--text); }}
    .filter-select-table {{ min-height: 78px; padding-top: 4px; padding-bottom: 4px; }}
    .summary-label, .summary-value {{ font-weight: 700; white-space: nowrap; }}
    {columnWidthCss}
  </style>
</head>
<body>
  <main>
    <h1>Списание времени</h1>
    <p class="meta">Проекты: {escape(projectsLabel)}. Дата среза: {escape(selectedCapturedForDate)}. Период: {escape(selectedDateFrom)} - {escape(selectedDateTo)}.</p>
    <form class="toolbar" method="get">
      {selectedProjectInputs}
      <label>Дата среза
        <input type="date" name="captured_for_date" value="{escape(selectedCapturedForDate)}">
      </label>
      <label>Дата от
        <input type="date" name="date_from" value="{escape(selectedDateFrom)}">
      </label>
      <label>Дата до
        <input type="date" name="date_to" value="{escape(selectedDateTo)}">
      </label>
      <button type="submit">Показать</button>
      <div class="table-actions">
        <button type="button" class="secondary" id="exportTimeEntriesExcelButton">Выгрузить Excel</button>
        <button type="button" class="secondary" id="resetTimeEntryFiltersButton">Сбросить фильтр</button>
      </div>
    </form>
    <p class="summary-note">Фильтр: трекеры задач Ошибка, Процессы разработки, Разработка. Найдено записей: <span id="timeEntriesVisibleCount">{len(filteredEntries)}</span>. Сумма часов: <span id="timeEntriesHoursSummary">{formatPageHours(totalHours)}</span>.</p>
    <div class="table-wrap">
      <table id="snapshotTimeEntriesTable">
        <thead>
          <tr class="header-row">{headerCells}</tr>
          <tr class="filter-row">{filterCells}</tr>
        </thead>
        <tbody id="snapshotTimeEntriesTableBody">{bodyRows}</tbody>
        <tfoot>
          <tr class="footer-row">{footerCells}</tr>
        </tfoot>
      </table>
    </div>
    <script>
      const timeEntryColumns = {columnConfigJson};
      const allTimeEntries = {timeEntriesJson};
      const selectedProjectIds = {selectedProjectIdsJson};
      const redmineIssueUrlBase = {redmineIssueUrlBaseJson};
      const timeEntriesTableBody = document.getElementById("snapshotTimeEntriesTableBody");
      const timeEntriesVisibleCount = document.getElementById("timeEntriesVisibleCount");
      const timeEntriesHoursSummary = document.getElementById("timeEntriesHoursSummary");
      const exportTimeEntriesExcelButton = document.getElementById("exportTimeEntriesExcelButton");
      const resetTimeEntryFiltersButton = document.getElementById("resetTimeEntryFiltersButton");
      const timeEntriesFilterInputs = Array.from(document.querySelectorAll("[data-filter-key]"));

      function escapeHtml(value) {{
        return String(value ?? "").replace(/[&<>"']/g, (char) => ({{
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        }}[char] || char));
      }}

      function formatHours(value) {{
        const parsed = Number(value ?? 0);
        return Number.isFinite(parsed) ? parsed.toFixed(1).replace(".", ",") : "0,0";
      }}

      function formatDateTime(value) {{
        if (!value) {{
          return "—";
        }}
        return String(value).replace("T", " ").replace("+00:00", " UTC");
      }}

      function renderTimeEntryCell(entry, column) {{
        const value = entry?.[column.key];
        if (value === null || value === undefined || value === "") {{
          return "—";
        }}
        if (column.key === "hours") {{
          return formatHours(value);
        }}
        if (column.key === "created_on" || column.key === "updated_on") {{
          return formatDateTime(value);
        }}
        return String(value);
      }}

      function renderTimeEntryCellHtml(entry, column) {{
        const renderedValue = renderTimeEntryCell(entry, column);
        if (column.key !== "issue_redmine_id" || renderedValue === "—") {{
          return escapeHtml(renderedValue);
        }}
        const issueId = String(entry?.issue_redmine_id ?? "").trim();
        if (!/^\\d+$/.test(issueId)) {{
          return escapeHtml(renderedValue);
        }}
        const issueUrl = `${{redmineIssueUrlBase}}${{encodeURIComponent(issueId)}}`;
        return `<a class="time-entry-redmine-link" href="${{escapeHtml(issueUrl)}}" target="_blank" rel="noreferrer">${{escapeHtml(renderedValue)}}</a>`;
      }}

      function getTimeEntryColumn(key) {{
        return timeEntryColumns.find((column) => column.key === key) || null;
      }}

      function getCurrentTimeEntryFilters() {{
        const filters = {{}};
        for (const input of timeEntriesFilterInputs) {{
          const filterKey = String(input.dataset.filterKey || "");
          if (input instanceof HTMLSelectElement && input.multiple) {{
            const selectedValues = Array.from(input.selectedOptions)
              .map((option) => String(option.value || "").trim().toLowerCase())
              .filter(Boolean);
            if (selectedValues.length) {{
              filters[filterKey] = selectedValues;
            }}
            continue;
          }}
          const filterValue = String(input.value || "").trim().toLowerCase();
          if (filterValue) {{
            filters[filterKey] = filterValue;
          }}
        }}
        return filters;
      }}

      function getFilteredTimeEntries() {{
        const filters = getCurrentTimeEntryFilters();
        const activeKeys = Object.keys(filters).filter((key) => {{
          const value = filters[key];
          return Array.isArray(value) ? value.length > 0 : Boolean(value);
        }});
        if (!activeKeys.length) {{
          return allTimeEntries.slice();
        }}
        return allTimeEntries.filter((entry) => activeKeys.every((key) => {{
          const column = getTimeEntryColumn(key);
          if (!column) {{
            return true;
          }}
          const renderedValue = renderTimeEntryCell(entry, column).toLowerCase();
          const filterValue = filters[key];
          if (Array.isArray(filterValue)) {{
            return filterValue.includes(renderedValue);
          }}
          return renderedValue.includes(filterValue);
        }}));
      }}

      function updateTimeEntrySummary(filteredEntries) {{
        const totalHours = filteredEntries.reduce((sum, entry) => sum + Number(entry?.hours || 0), 0);
        timeEntriesVisibleCount.textContent = String(filteredEntries.length);
        timeEntriesHoursSummary.textContent = formatHours(totalHours);
        const countCell = document.getElementById("timeEntriesFilteredCount");
        if (countCell) {{
          countCell.textContent = String(filteredEntries.length);
        }}
        const hoursSummaryCell = document.querySelector('tfoot [data-summary-key="hours"]');
        if (hoursSummaryCell) {{
          hoursSummaryCell.textContent = formatHours(totalHours);
        }}
      }}

      function renderTimeEntriesRows(entries) {{
        if (!entries.length) {{
          timeEntriesTableBody.innerHTML = `<tr><td colspan="${{timeEntryColumns.length}}">За выбранный период списания времени не найдены.</td></tr>`;
          return;
        }}
        timeEntriesTableBody.innerHTML = entries.map((entry) => {{
          const cells = timeEntryColumns.map((column) => {{
            const valueClasses = [`col-${{column.key}}`];
            if (column.mono) {{
              valueClasses.push("mono");
            }}
            return `<td class="${{valueClasses.join(" ")}}">${{renderTimeEntryCellHtml(entry, column)}}</td>`;
          }}).join("");
          return `<tr>${{cells}}</tr>`;
        }}).join("");
      }}

      function rerenderTimeEntries() {{
        const filteredEntries = getFilteredTimeEntries();
        updateTimeEntrySummary(filteredEntries);
        renderTimeEntriesRows(filteredEntries);
      }}

      function buildTimeEntriesExportParams() {{
        const params = new URLSearchParams();
        selectedProjectIds.forEach((projectId) => params.append("project_redmine_id", String(projectId)));
        const capturedForDateInput = document.querySelector('[name="captured_for_date"]');
        const dateFromInput = document.querySelector('[name="date_from"]');
        const dateToInput = document.querySelector('[name="date_to"]');
        if (capturedForDateInput?.value) {{
          params.set("captured_for_date", capturedForDateInput.value);
        }}
        if (dateFromInput?.value) {{
          params.set("date_from", dateFromInput.value);
        }}
        if (dateToInput?.value) {{
          params.set("date_to", dateToInput.value);
        }}
        const filters = getCurrentTimeEntryFilters();
        for (const [key, value] of Object.entries(filters)) {{
          if (Array.isArray(value)) {{
            value.forEach((item) => params.append(key, item));
          }} else if (value) {{
            params.set(key, value);
          }}
        }}
        return params;
      }}

      timeEntriesFilterInputs.forEach((input) => {{
        const eventName = input instanceof HTMLSelectElement ? "change" : "input";
        input.addEventListener(eventName, () => rerenderTimeEntries());
      }});

      resetTimeEntryFiltersButton?.addEventListener("click", () => {{
        timeEntriesFilterInputs.forEach((input) => {{
          if (input instanceof HTMLSelectElement && input.multiple) {{
            Array.from(input.options).forEach((option) => {{
              option.selected = false;
            }});
            return;
          }}
          input.value = "";
        }});
        rerenderTimeEntries();
      }});

      exportTimeEntriesExcelButton?.addEventListener("click", () => {{
        const params = buildTimeEntriesExportParams();
        window.location.href = `/time-entries/export.xls?${{params.toString()}}`;
      }});

      rerenderTimeEntries();
    </script>
  </main>
</body>
</html>"""


BITRIX_PAGE_HTML = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Анализ сделок Bitrix</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {
      color-scheme: light;
      --ink: #16324a;
      --muted: #64798d;
      --paper: #ffffff;
      --card: rgba(255, 255, 255, 0.92);
      --line: rgba(16, 41, 61, 0.12);
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --shadow: 0 22px 50px rgba(16, 41, 61, 0.14);
    }

    * {
      box-sizing: border-box;
    }

    body {
      margin: 0;
      min-height: 100vh;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      color: var(--ink);
      background:
        radial-gradient(circle at top left, rgba(82, 206, 230, 0.35), transparent 34%),
        radial-gradient(circle at top right, rgba(255, 198, 0, 0.35), transparent 26%),
        linear-gradient(180deg, #ffffff 0%, var(--paper) 100%);
    }

    a {
      color: inherit;
    }

    .shell {
      max-width: 1180px;
      margin: 0 auto;
      padding: 32px 20px 56px;
    }

    .hero {
      position: relative;
      overflow: hidden;
      width: calc(100vw - 40px);
      margin-left: calc(50% - 50vw + 20px);
      padding: 42px 24px 38px;
      border-radius: 24px;
      border: 1px solid rgba(255, 255, 255, 0.7);
      background:
        linear-gradient(135deg, rgba(55, 93, 119, 0.96), rgba(16, 41, 61, 0.94)),
        linear-gradient(135deg, rgba(255, 198, 0, 0.18), rgba(82, 206, 230, 0.2));
      color: #ffffff;
      box-shadow: var(--shadow);
    }

    .hero::after {
      content: "";
      position: absolute;
      inset: auto -90px -120px auto;
      width: 280px;
      height: 280px;
      border-radius: 50%;
      background: rgba(82, 206, 230, 0.16);
      filter: blur(2px);
    }

    .topline {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      flex-wrap: wrap;
      margin-bottom: 32px;
    }

    .brand {
      display: inline-flex;
      align-items: center;
      gap: 16px;
      text-decoration: none;
    }

    .brand img {
      width: 172px;
      height: auto;
      display: block;
    }

    .brand-copy {
      display: grid;
      gap: 2px;
    }

    .brand-copy strong {
      font-size: 1rem;
      letter-spacing: 0.02em;
    }

    .brand-copy span {
      color: rgba(255, 255, 255, 0.72);
      font-size: 0.95rem;
    }

    .back-link {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 44px;
      padding: 0 18px;
      border-radius: 999px;
      border: 1px solid rgba(255, 255, 255, 0.22);
      background: rgba(255, 255, 255, 0.1);
      text-decoration: none;
      font-weight: 600;
      backdrop-filter: blur(8px);
    }

    .eyebrow {
      display: inline-flex;
      align-items: center;
      gap: 10px;
      margin: 0 0 14px;
      color: rgba(255, 255, 255, 0.74);
      font-size: 0.96rem;
      text-transform: uppercase;
      letter-spacing: 0.14em;
    }

    .eyebrow::before {
      content: "";
      width: 42px;
      height: 3px;
      border-radius: 999px;
      background: var(--yellow-109);
    }

    h1 {
      max-width: 14ch;
      margin: 0;
      font-size: clamp(1.85rem, 4vw, 2.65rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }

    .lead {
      max-width: 720px;
      margin: 18px 0 0;
      font-size: 1rem;
      line-height: 1.6;
      color: rgba(255, 255, 255, 0.82);
    }

    .hero-actions {
      display: flex;
      gap: 12px;
      flex-wrap: wrap;
      margin-top: 28px;
    }

    .button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 48px;
      padding: 0 20px;
      border: 0;
      border-radius: 14px;
      font: inherit;
      text-decoration: none;
      font-weight: 700;
      cursor: pointer;
      transition: transform 120ms ease, filter 120ms ease;
    }

    .button:hover {
      transform: translateY(-1px);
      filter: brightness(1.03);
    }

    .button-primary {
      background: var(--yellow-109);
      color: var(--ink);
    }

    .button-secondary {
      background: rgba(255, 255, 255, 0.12);
      color: #ffffff;
      border: 1px solid rgba(255, 255, 255, 0.2);
    }

    .button-muted {
      background: #e6ebef;
      color: var(--ink);
      border: 1px solid rgba(16, 41, 61, 0.08);
    }

    .grid {
      display: grid;
      gap: 18px;
      grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
      margin-top: 22px;
      min-width: 0;
    }

    .card {
      padding: 24px;
      border-radius: 24px;
      border: 1px solid var(--line);
      background: var(--card);
      box-shadow: 0 14px 32px rgba(16, 41, 61, 0.08);
      backdrop-filter: blur(16px);
      min-width: 0;
    }

    .card h2 {
      margin: 0 0 12px;
      font-size: 1.15rem;
    }

    .card p,
    .card li {
      color: var(--muted);
      line-height: 1.6;
    }

    .card ul {
      margin: 0;
      padding-left: 18px;
    }

    .status-note {
      margin-top: 14px;
      color: var(--muted);
      line-height: 1.55;
      white-space: pre-wrap;
    }

    .status-note.is-error {
      color: #b63d00;
    }

    .status-note.is-capture-deal {
      color: #c49000;
      font-weight: 700;
    }

    .status-note.is-capture-lead {
      color: #00a6b2;
      font-weight: 700;
    }

    .status-note.is-capture-invoice {
      color: #10293d;
      font-weight: 700;
    }

    .deal-list {
      display: grid;
      gap: 12px;
      margin-top: 18px;
    }

    .deal-item {
      padding: 14px 16px;
      border-radius: 16px;
      border: 1px solid var(--line);
      background: rgba(255, 255, 255, 0.88);
    }

    .deal-title {
      display: flex;
      align-items: baseline;
      gap: 10px;
      flex-wrap: wrap;
      margin-bottom: 8px;
      font-weight: 700;
    }

    .deal-meta {
      color: var(--muted);
      line-height: 1.6;
      font-size: 0.96rem;
    }

    .deal-empty {
      color: var(--muted);
      line-height: 1.55;
    }

    .metrics {
      display: none;
      gap: 14px;
      grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
      margin-top: 22px;
    }

    .metric {
      padding: 18px 20px;
      border-radius: 22px;
      background: rgba(255, 255, 255, 0.16);
      border: 1px solid rgba(255, 255, 255, 0.14);
      backdrop-filter: blur(10px);
    }

    .metric strong {
      display: block;
      margin-bottom: 6px;
      font-size: 2rem;
      letter-spacing: -0.04em;
    }

    .metric span {
      color: rgba(255, 255, 255, 0.78);
      line-height: 1.45;
    }

    .accent-card {
      background:
        linear-gradient(180deg, rgba(82, 206, 230, 0.16), rgba(255, 255, 255, 0.96)),
        #ffffff;
    }

    .wide-card {
      grid-column: 1 / -1;
      margin-left: calc(50% - 50vw + 20px);
      width: calc(100vw - 40px);
      max-width: calc(100vw - 40px);
      min-width: 0;
    }

    .grid > .card:not(.wide-card) {
      display: none;
    }

    .snapshot-toolbar {
      display: flex;
      align-items: end;
      gap: 12px;
      flex-wrap: wrap;
      margin-top: 16px;
    }

    .snapshot-toolbar + .snapshot-toolbar {
      margin-top: 10px;
    }

    .snapshot-toolbar label {
      display: grid;
      gap: 6px;
      color: var(--muted);
      font-size: 0.9rem;
      font-weight: 600;
    }

    .snapshot-toolbar input,
    .snapshot-toolbar select {
      min-height: 42px;
      border: 1px solid var(--line);
      border-radius: 12px;
      padding: 0 12px;
      font: inherit;
      background: #ffffff;
      color: var(--ink);
    }

    .snapshot-table-wrap {
      max-width: 100%;
      overflow-x: auto;
      overflow-y: visible;
      position: relative;
      margin-top: 16px;
      border: 1px solid var(--line);
      border-radius: 16px;
      background: #ffffff;
    }

    .snapshot-table {
      width: max(100%, 210ch);
      min-width: 210ch;
      border-collapse: collapse;
      font-size: 0.92rem;
      table-layout: fixed;
    }

    .snapshot-table col.deal-col-id {
      width: 8ch;
    }

    .snapshot-table col.deal-col-title {
      width: 50ch;
    }

    .snapshot-table col.deal-col-amount {
      width: 12ch;
    }

    .snapshot-table col.deal-col-fixed {
      width: 20ch;
    }

    .snapshot-table th,
    .snapshot-table td {
      padding: 10px 12px;
      border-bottom: 1px solid rgba(16, 41, 61, 0.08);
      text-align: left;
      vertical-align: top;
      overflow-wrap: anywhere;
    }

    .snapshot-table thead {
      position: sticky;
      top: 0;
      z-index: 20;
    }

    .snapshot-table th {
      background: #f3f7fa;
      box-shadow: 0 1px 0 rgba(16, 41, 61, 0.12);
      color: var(--ink);
      font-weight: 700;
    }

    .snapshot-table .amount-cell,
    .snapshot-table .amount-header {
      text-align: right;
    }

    .viewport-sticky-table-header {
      position: fixed;
      top: 0;
      z-index: 1000;
      display: none;
      overflow: hidden;
      pointer-events: none;
      border: 1px solid var(--line);
      border-bottom: 0;
      border-radius: 0 0 16px 16px;
      background: #ffffff;
      box-shadow: 0 14px 26px rgba(16, 41, 61, 0.12);
    }

    .viewport-sticky-table-header table {
      margin: 0;
      border-collapse: collapse;
      table-layout: fixed;
      font-size: 0.92rem;
    }

    .snapshot-table input,
    .snapshot-table select {
      width: 100%;
      min-width: 0;
      box-sizing: border-box;
      border: 1px solid var(--line);
      border-radius: 10px;
      padding: 7px 8px;
      font: inherit;
      background: #ffffff;
    }

    .mono {
      font-variant-numeric: tabular-nums;
      font-family: "Cascadia Mono", Consolas, monospace;
    }

    @media (max-width: 760px) {
      .shell {
        padding: 18px 14px 40px;
      }

      .wide-card {
        margin-left: calc(50% - 50vw + 14px);
        width: calc(100vw - 28px);
        max-width: calc(100vw - 28px);
      }

      .hero {
        width: calc(100vw - 28px);
        margin-left: calc(50% - 50vw + 14px);
        padding: 22px 18px;
        border-radius: 22px;
      }

      .brand img {
        width: 148px;
      }
    }
  </style>
</head>
<body>
  <div class="shell">
    <section class="hero">
      <div class="topline">
        <a class="brand" href="/">
          <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
          <span class="brand-copy">
            <strong>Redmine + Bitrix</strong>
            <span>Маршрут /Bitrix уже доступен на сайте</span>
          </span>
        </a>
      </div>

      <p class="eyebrow">Bitrix / Test Route</p>
      <h1>Анализ сделок Bitrix</h1>
      <p class="lead">
        Анализ изменений по сделкам Bitrix за интервалы времени. Формирование отчетности
      </p>

      <div class="hero-actions">
        <a class="button button-primary" href="/Bitrix/deal-snapshots/compare">Сравнение срезов сделок</a>
        <a class="button button-secondary" href="/Bitrix/leads">Лиды</a>
        <a class="button button-secondary" href="/Bitrix/invoices">Счета</a>
        <a class="button button-secondary" href="/Bitrix/bdds">БДДС</a>
        <a class="button button-secondary" href="/health">Проверить health endpoint</a>
      </div>

    </section>

    <section class="grid">
      <article class="card wide-card">
        <h2>Срезы сделок</h2>
        <p>Скачивает все сделки из Bitrix24, сохраняет срез в базу и показывает сохраненные строки по выбранной дате.</p>
        <div class="hero-actions">
          <button class="button button-primary" id="captureBitrixDealSnapshotButton" type="button">Получить срез по сделкам, лидам, счетам</button>
          <button class="button" id="captureBitrixDealsOnlySnapshotButton" type="button">Получить срез по сделкам</button>
        </div>
        <div class="status-note" id="bitrixDealSnapshotStatus">Срезы сделок еще не загружены.</div>
        <div class="snapshot-toolbar snapshot-toolbar-primary">
          <label>Дата среза
            <select id="bitrixDealSnapshotDateSelect"></select>
          </label>
          <button class="button" id="deleteBitrixDealSnapshotButton" type="button">Удалить выбранный срез</button>
        </div>
        <div class="snapshot-toolbar snapshot-toolbar-secondary">
          <label>Размер страницы
            <input id="bitrixDealSnapshotPageSizeInput" type="number" min="1" max="5000" value="1000">
          </label>
          <button class="button" id="reloadBitrixDealSnapshotButton" type="button">Показать сделки</button>
          <button class="button" id="resetBitrixDealFiltersButton" type="button">Сбросить фильтры</button>
          <button class="button" id="exportBitrixDealSnapshotButton" type="button">Выгрузить в Excel</button>
          <button class="button" id="loadBitrixResponsiblesButton" type="button">Показать ответственных</button>
        </div>
        <div class="status-note" id="bitrixResponsiblesStatus"></div>
        <div class="deal-list" id="bitrixResponsiblesList"></div>
        <div class="snapshot-table-wrap">
          <table class="snapshot-table">
            <colgroup>
              <col class="deal-col-id">
              <col class="deal-col-title">
              <col class="deal-col-fixed">
              <col class="deal-col-fixed">
              <col class="deal-col-fixed">
              <col class="deal-col-amount">
              <col class="deal-col-fixed">
              <col class="deal-col-fixed">
              <col class="deal-col-fixed">
              <col class="deal-col-fixed">
            </colgroup>
            <thead>
              <tr>
                <th>ID<br><input data-bitrix-filter="deal_id"></th>
                <th>Название<br><input data-bitrix-filter="title"></th>
                <th>Стадия<br><select data-bitrix-filter="stage_name"><option value=""></option></select></th>
                <th>Продукты<br><input data-bitrix-filter="products"></th>
                <th>Ответственный<br><select data-bitrix-filter="assigned_by_name"><option value=""></option></select></th>
                <th class="amount-header">Сумма<br><input data-bitrix-filter="opportunity"></th>
                <th>Компания<br><input data-bitrix-filter="company_name"></th>
                <th>Воронка<br><select data-bitrix-filter="category_name"><option value=""></option></select></th>
                <th>Создана<br><input data-bitrix-filter="created_time"></th>
                <th>Обновлена<br><input data-bitrix-filter="updated_time"></th>
              </tr>
            </thead>
            <tbody id="bitrixDealSnapshotTableBody"></tbody>
          </table>
        </div>
        <div class="hero-actions">
          <button class="button" id="bitrixDealSnapshotPrevPageButton" type="button">Назад</button>
          <button class="button" id="bitrixDealSnapshotNextPageButton" type="button">Вперед</button>
        </div>
      </article>

    </section>
  </div>
  <script>
    const loadBitrixDealsButton = document.getElementById("loadBitrixDealsButton");
    const checkBitrixProfileButton = document.getElementById("checkBitrixProfileButton");
    const bitrixDealsStatus = document.getElementById("bitrixDealsStatus");
    const bitrixDealsList = document.getElementById("bitrixDealsList");

    function setBitrixStatus(message, isError = false) {
      bitrixDealsStatus.textContent = message;
      bitrixDealsStatus.classList.toggle("is-error", Boolean(isError));
    }

    function formatDealValue(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      return String(value);
    }

    function setupViewportStickyTableHeader(wrapperSelector, tableSelector) {
      const wrapper = document.querySelector(wrapperSelector);
      const table = wrapper?.querySelector(tableSelector);
      const thead = table?.querySelector("thead");
      if (!(wrapper instanceof HTMLElement) || !(table instanceof HTMLTableElement) || !(thead instanceof HTMLTableSectionElement)) {
        return;
      }
      const stickyWrap = document.createElement("div");
      stickyWrap.className = "viewport-sticky-table-header";
      const stickyTable = table.cloneNode(false);
      const colgroup = table.querySelector("colgroup");
      if (colgroup) {
        stickyTable.appendChild(colgroup.cloneNode(true));
      }
      stickyTable.appendChild(thead.cloneNode(true));
      stickyWrap.appendChild(stickyTable);
      document.body.appendChild(stickyWrap);

      function syncStickyHeader() {
        const wrapperRect = wrapper.getBoundingClientRect();
        const tableRect = table.getBoundingClientRect();
        const headerHeight = Math.ceil(thead.getBoundingClientRect().height || 1);
        const viewportWidth = window.innerWidth || document.documentElement.clientWidth;
        const shouldShow = wrapperRect.top < 0 && wrapperRect.bottom > headerHeight && tableRect.bottom > headerHeight;
        stickyWrap.style.display = shouldShow ? "block" : "none";
        if (!shouldShow) {
          return;
        }
        const left = Math.max(wrapperRect.left, 0);
        const right = Math.min(wrapperRect.right, viewportWidth);
        const width = Math.max(0, right - left);
        stickyWrap.style.left = `${left}px`;
        stickyWrap.style.width = `${width}px`;
        stickyWrap.style.height = `${headerHeight}px`;
        stickyTable.style.width = `${table.offsetWidth}px`;
        stickyTable.style.minWidth = `${table.offsetWidth}px`;
        stickyTable.style.transform = `translateX(${-wrapper.scrollLeft}px)`;
      }

      wrapper.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("resize", syncStickyHeader);
      syncStickyHeader();
    }

    function renderBitrixDeals(items) {
      bitrixDealsList.innerHTML = "";

      if (!items.length) {
        bitrixDealsList.innerHTML = '<div class="deal-empty">Сделки не найдены по текущему запросу.</div>';
        return;
      }

      const fragment = document.createDocumentFragment();
      items.forEach((item) => {
        const dealNode = document.createElement("article");
        dealNode.className = "deal-item";
        dealNode.innerHTML = `
          <div class="deal-title">
            <span>#${formatDealValue(item.id)}</span>
            <span>${formatDealValue(item.title)}</span>
          </div>
          <div class="deal-meta">
            Стадия: ${formatDealValue(item.stageId)}<br>
            Ответственный: ${formatDealValue(item.assignedById)}<br>
            Сумма: ${formatDealValue(item.opportunity)} ${formatDealValue(item.currencyId)}<br>
            Обновлена: ${formatDealValue(item.updatedTime)}
          </div>
        `;
        fragment.appendChild(dealNode);
      });

      bitrixDealsList.appendChild(fragment);
    }

    async function loadBitrixDeals() {
      loadBitrixDealsButton.disabled = true;
      checkBitrixProfileButton.disabled = true;
      bitrixDealsList.innerHTML = "";
      setBitrixStatus("Загружаю сделки из Bitrix24...");

      try {
        const response = await fetch("/api/bitrix/deals?limit=20");
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось получить сделки из Bitrix24.");
        }

        const items = payload.items || [];
        renderBitrixDeals(items);
        setBitrixStatus(
          `Получено сделок: ${items.length} из ${payload.total || items.length}. Режим авторизации: ${payload.auth_mode}.`
        );
      } catch (error) {
        setBitrixStatus(String(error.message || error), true);
      } finally {
        loadBitrixDealsButton.disabled = false;
        checkBitrixProfileButton.disabled = false;
      }
    }

    async function checkBitrixProfile() {
      checkBitrixProfileButton.disabled = true;
      loadBitrixDealsButton.disabled = true;
      bitrixDealsList.innerHTML = "";
      setBitrixStatus("Проверяю Bitrix profile.json...");

      try {
        const response = await fetch("/api/bitrix/profile");
        const payload = await response.json();

        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось получить profile.json из Bitrix24.");
        }

        const profile = payload.profile || {};
        const profileName = [profile.NAME, profile.LAST_NAME].filter(Boolean).join(" ") || profile.LOGIN || profile.ID || "профиль получен";
        setBitrixStatus(`profile.json получен: ${profileName}. Режим авторизации: ${payload.auth_mode}.`);
        bitrixDealsList.innerHTML = `<div class="deal-empty">profile.json ответил успешно. Если сделки дают 401, проверьте CRM-права webhook.</div>`;
      } catch (error) {
        setBitrixStatus(String(error.message || error), true);
      } finally {
        checkBitrixProfileButton.disabled = false;
        loadBitrixDealsButton.disabled = false;
      }
    }

    loadBitrixDealsButton?.addEventListener("click", loadBitrixDeals);
    checkBitrixProfileButton?.addEventListener("click", checkBitrixProfile);

    const captureBitrixDealSnapshotButton = document.getElementById("captureBitrixDealSnapshotButton");
    const captureBitrixDealsOnlySnapshotButton = document.getElementById("captureBitrixDealsOnlySnapshotButton");
    const reloadBitrixDealSnapshotButton = document.getElementById("reloadBitrixDealSnapshotButton");
    const resetBitrixDealFiltersButton = document.getElementById("resetBitrixDealFiltersButton");
    const deleteBitrixDealSnapshotButton = document.getElementById("deleteBitrixDealSnapshotButton");
    const exportBitrixDealSnapshotButton = document.getElementById("exportBitrixDealSnapshotButton");
    const loadBitrixResponsiblesButton = document.getElementById("loadBitrixResponsiblesButton");
    const bitrixResponsiblesStatus = document.getElementById("bitrixResponsiblesStatus");
    const bitrixResponsiblesList = document.getElementById("bitrixResponsiblesList");
    const bitrixDealSnapshotDateSelect = document.getElementById("bitrixDealSnapshotDateSelect");
    const bitrixDealSnapshotPageSizeInput = document.getElementById("bitrixDealSnapshotPageSizeInput");
    const bitrixDealSnapshotStatus = document.getElementById("bitrixDealSnapshotStatus");
    const bitrixDealSnapshotTableBody = document.getElementById("bitrixDealSnapshotTableBody");
    const bitrixDealSnapshotPrevPageButton = document.getElementById("bitrixDealSnapshotPrevPageButton");
    const bitrixDealSnapshotNextPageButton = document.getElementById("bitrixDealSnapshotNextPageButton");
    const bitrixDealFilterInputs = Array.from(document.querySelectorAll("[data-bitrix-filter]"));
    const bitrixDealDropdownFilterInputs = Array.from(document.querySelectorAll("select[data-bitrix-filter]"));
    let bitrixDealSnapshotPage = 1;
    let bitrixDealSnapshotTotal = 0;
    let bitrixDealSnapshotDatesLoaded = false;

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }

    function formatSnapshotValue(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      return escapeHtml(value);
    }

    function formatIntegerAmount(value) {
      const numericValue = Number(value);
      if (!Number.isFinite(numericValue)) {
        return formatSnapshotValue(value);
      }
      return escapeHtml(Math.round(numericValue).toLocaleString("ru-RU"));
    }

    function setSnapshotStatus(message, isError = false, captureEntity = "") {
      bitrixDealSnapshotStatus.textContent = message;
      bitrixDealSnapshotStatus.classList.remove("is-capture-deal", "is-capture-lead", "is-capture-invoice");
      bitrixDealSnapshotStatus.classList.toggle("is-error", Boolean(isError));
      if (!isError && captureEntity) {
        bitrixDealSnapshotStatus.classList.add(`is-capture-${captureEntity}`);
      }
    }

    function setBitrixCaptureButtonsDisabled(isDisabled) {
      captureBitrixDealSnapshotButton.disabled = Boolean(isDisabled);
      captureBitrixDealsOnlySnapshotButton.disabled = Boolean(isDisabled);
    }

    function setResponsiblesStatus(message, isError = false) {
      bitrixResponsiblesStatus.textContent = message;
      bitrixResponsiblesStatus.classList.toggle("is-error", Boolean(isError));
    }

    async function fetchWithTimeout(url, options = {}, timeoutMs = 45000) {
      const controller = new AbortController();
      const timeoutId = window.setTimeout(() => controller.abort(), timeoutMs);
      try {
        return await fetch(url, { ...options, signal: controller.signal });
      } finally {
        window.clearTimeout(timeoutId);
      }
    }

    function syncBitrixDealDateSelects(dates, selectedDate = "") {
      const dateItems = Array.isArray(dates) ? dates : [];
      const optionHtml = ['<option value="">Последний срез</option>']
        .concat(dateItems.map((dateValue) => `<option value="${escapeHtml(dateValue)}">${escapeHtml(dateValue)}</option>`))
        .join("");
      [bitrixDealSnapshotDateSelect].forEach((select) => {
        if (!select) {
          return;
        }
        const previousValue = select.value;
        select.innerHTML = optionHtml;
        const nextValue = selectedDate || previousValue || dateItems[0] || "";
        select.value = nextValue && dateItems.includes(nextValue) ? nextValue : "";
      });
    }

    async function loadBitrixDealSnapshotRuns(selectedDate = "") {
      const response = await fetch("/api/bitrix/deal-snapshots?limit=500");
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.detail || "Не удалось загрузить список срезов сделок.");
      }
      const dates = (payload.snapshot_runs || [])
        .map((run) => String(run.captured_for_date || "").trim())
        .filter(Boolean);
      syncBitrixDealDateSelects(dates, selectedDate);
      bitrixDealSnapshotDatesLoaded = true;
      return dates;
    }

    function syncBitrixDealFilterOptions(optionsByField = {}) {
      bitrixDealDropdownFilterInputs.forEach((select) => {
        const key = select.dataset.bitrixFilter;
        const previousValue = select.value;
        const values = Array.isArray(optionsByField[key]) ? optionsByField[key] : [];
        select.innerHTML = ['<option value=""></option>']
          .concat(values.map((value) => `<option value="${escapeHtml(value)}">${escapeHtml(value)}</option>`))
          .join("");
        select.value = values.includes(previousValue) ? previousValue : "";
      });
    }

    async function loadBitrixDealFilterOptions() {
      const params = new URLSearchParams();
      if (bitrixDealSnapshotDateSelect.value) {
        params.set("captured_for_date", bitrixDealSnapshotDateSelect.value);
      }
      const response = await fetch(`/api/bitrix/deal-snapshots/filter-options?${params.toString()}`);
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.detail || "Не удалось загрузить списки фильтров сделок.");
      }
      syncBitrixDealFilterOptions(payload.options || {});
    }

    function renderBitrixDealSnapshotRows(deals) {
      if (!Array.isArray(deals) || !deals.length) {
        bitrixDealSnapshotTableBody.innerHTML = '<tr><td colspan="10">Сделки не найдены.</td></tr>';
        return;
      }
      bitrixDealSnapshotTableBody.innerHTML = deals.map((deal) => `
        <tr>
          <td class="mono"><a href="https://sms-it.bitrix24.ru/crm/deal/details/${encodeURIComponent(deal.deal_id ?? "")}/" target="_blank" rel="noreferrer">${formatSnapshotValue(deal.deal_id)}</a></td>
          <td>${formatSnapshotValue(deal.title)}</td>
          <td>${formatSnapshotValue(deal.stage_name || deal.stage_id)}</td>
          <td>${formatSnapshotValue(deal.products)}</td>
          <td>${formatSnapshotValue(deal.assigned_by_name || deal.assigned_by_id)}</td>
          <td class="mono amount-cell">${formatIntegerAmount(deal.opportunity)}</td>
          <td>${formatSnapshotValue(deal.company_name || deal.company_id)}</td>
          <td>${formatSnapshotValue(deal.category_name || deal.category_id)}</td>
          <td class="mono">${formatSnapshotValue(deal.created_time)}</td>
          <td class="mono">${formatSnapshotValue(deal.updated_time)}</td>
        </tr>
      `).join("");
    }

    function buildBitrixDealSnapshotParams() {
      const params = new URLSearchParams();
      params.set("page", String(bitrixDealSnapshotPage));
      params.set("page_size", String(bitrixDealSnapshotPageSizeInput.value || "1000"));
      if (bitrixDealSnapshotDateSelect.value) {
        params.set("captured_for_date", bitrixDealSnapshotDateSelect.value);
      }
      bitrixDealFilterInputs.forEach((input) => {
        const key = input.dataset.bitrixFilter;
        const value = String(input.value || "").trim();
        if (key && value) {
          params.set(key, value);
        }
      });
      return params;
    }

    async function loadBitrixDealSnapshotItems() {
      setSnapshotStatus("Загружаю сохраненный срез сделок...");
      if (!bitrixDealSnapshotDatesLoaded || !bitrixDealSnapshotDateSelect.value) {
        await loadBitrixDealSnapshotRuns(bitrixDealSnapshotDateSelect.value);
      }
      await loadBitrixDealFilterOptions();
      const response = await fetch(`/api/bitrix/deal-snapshots/items?${buildBitrixDealSnapshotParams().toString()}`);
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.detail || "Не удалось загрузить срез сделок.");
      }

      bitrixDealSnapshotTotal = Number(payload.total_count || 0);
      syncBitrixDealDateSelects(payload.available_dates || [], String(payload.snapshot_run?.captured_for_date || ""));
      renderBitrixDealSnapshotRows(payload.deals || []);
      const pageSize = Number(payload.page_size || bitrixDealSnapshotPageSizeInput.value || 1000);
      const fromRow = bitrixDealSnapshotTotal ? ((bitrixDealSnapshotPage - 1) * pageSize + 1) : 0;
      const toRow = Math.min(bitrixDealSnapshotTotal, bitrixDealSnapshotPage * pageSize);
      setSnapshotStatus(`Срез: ${payload.snapshot_run?.captured_for_date || "нет"}. Показано ${fromRow}-${toRow} из ${bitrixDealSnapshotTotal}.`);
      bitrixDealSnapshotPrevPageButton.disabled = bitrixDealSnapshotPage <= 1;
      bitrixDealSnapshotNextPageButton.disabled = toRow >= bitrixDealSnapshotTotal;
    }

    async function safeLoadBitrixDealSnapshotItems() {
      try {
        await loadBitrixDealSnapshotItems();
      } catch (error) {
        setSnapshotStatus(String(error.message || error), true);
      }
    }

    async function captureBitrixDealSnapshot(entityKeys = [], initialMessage = "Готовлю новый срез: сделки, лиды, счета/оплаты...") {
      setBitrixCaptureButtonsDisabled(true);
      deleteBitrixDealSnapshotButton.disabled = true;
      setSnapshotStatus(initialMessage);
      let captureSessionId = null;
      try {
        const startParams = new URLSearchParams();
        if (Array.isArray(entityKeys) && entityKeys.length) {
          startParams.set("entities", entityKeys.join(","));
        }
        const startQuery = startParams.toString();
        const startResponse = await fetch(`/api/bitrix/snapshots/capture/start${startQuery ? `?${startQuery}` : ""}`, { method: "POST" });
        const startPayload = await startResponse.json();
        captureSessionId = startPayload.session_id || null;
        if (!startResponse.ok) {
          throw new Error(startPayload.detail || "Не удалось начать получение среза.");
        }

        const entityResults = [];
        for (const entity of startPayload.entities || []) {
          let nextStart = 0;
          let done = false;
          while (!done) {
            let pagePayload = null;
            for (let attempt = 1; attempt <= 3; attempt += 1) {
              const packageStartedAt = new Date();
              setSnapshotStatus(`Начат пакет: ${entity.label}, позиция ${nextStart}, до 500 строк, попытка ${attempt}/3, время ${packageStartedAt.toLocaleTimeString("ru-RU")}.`, false, entity.key);
              try {
                const pageResponse = await fetchWithTimeout("/api/bitrix/snapshots/capture/page", {
                  method: "POST",
                  headers: { "Content-Type": "application/json" },
                  body: JSON.stringify({
                    session_id: startPayload.session_id,
                    entity: entity.key,
                    start: nextStart,
                    final_attempt: attempt >= 3,
                  }),
                }, 180000);
                pagePayload = await pageResponse.json();
                if (!pageResponse.ok) {
                  throw new Error(pagePayload.detail || `Не удалось скачать ${entity.label}.`);
                }
                setSnapshotStatus(`Завершен пакет: ${entity.label}, позиция ${nextStart}, получено ${pagePayload.page_count || 0}, длительность ${pagePayload.duration_seconds || "?"} сек, внутренних страниц Bitrix ${(pagePayload.trace || []).length}.`);
                break;
              } catch (error) {
                if (attempt >= 3) {
                  throw error;
                }
                const retryMessage = error?.name === "AbortError" ? "таймаут Bitrix" : String(error.message || error);
                setSnapshotStatus(`Скачиваю ${entity.label}: ${retryMessage}. Повторяю пакет с позиции ${nextStart}...`, true);
                await new Promise((resolve) => window.setTimeout(resolve, 1500));
              }
            }
            const total = Number(pagePayload.total || 0);
            const fetched = Number(pagePayload.fetched || 0);
            const remaining = Number(pagePayload.remaining || 0);
            const progressText = total ? `${fetched} из ${total}, осталось ${remaining}` : `${fetched} строк`;
            setSnapshotStatus(`Скачиваю ${entity.label}: ${progressText}.`);
            done = Boolean(pagePayload.done);
            nextStart = pagePayload.next;
            if (done) {
              entityResults.push({ label: entity.label, payload: pagePayload });
              setSnapshotStatus(`Сохранен срез: ${entity.label}, строк ${fetched}.`);
            }
          }
        }

        bitrixDealSnapshotPage = 1;
        bitrixDealSnapshotDateSelect.value = startPayload.captured_for_date || "";
        const summaryText = entityResults
          .map((result) => `${result.label}: ${result.payload.fetched || 0}`)
          .join(", ");
        setSnapshotStatus(`Срез сохранен. ${summaryText}.`);
        await loadBitrixDealSnapshotItems();
      } catch (error) {
        if (captureSessionId) {
          await fetch("/api/bitrix/snapshots/capture/abort", {
            method: "POST", headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ session_id: captureSessionId }),
          }).catch(() => {});
        }
        const message = error?.name === "AbortError"
          ? "Пакет Bitrix не ответил за 3 минуты. Последняя позиция на экране показывает сущность и место зависания."
          : String(error.message || error);
        setSnapshotStatus(message, true);
      } finally {
        setBitrixCaptureButtonsDisabled(false);
        deleteBitrixDealSnapshotButton.disabled = false;
      }
    }

    async function deleteSelectedBitrixDealSnapshot() {
      const selectedDate = bitrixDealSnapshotDateSelect.value;
      if (!selectedDate) {
        setSnapshotStatus("Выберите конкретную дату среза для удаления.", true);
        return;
      }
      if (!window.confirm(`Удалить срез сделок, лидов и оплат за ${selectedDate}?`)) {
        return;
      }

      deleteBitrixDealSnapshotButton.disabled = true;
      setBitrixCaptureButtonsDisabled(true);
      setSnapshotStatus(`Удаляю срез сделок, лидов и оплат за ${selectedDate}...`);
      try {
        const response = await fetch(`/api/bitrix/deal-snapshots/by-date?captured_for_date=${encodeURIComponent(selectedDate)}`, { method: "DELETE" });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось удалить срез сделок, лидов и оплат.");
        }
        bitrixDealSnapshotPage = 1;
        bitrixDealSnapshotDateSelect.value = "";
        const deletedDeals = Number(payload.deleted_items || 0);
        const deletedLeads = Number(payload.deleted_lead_snapshot?.deleted_items || 0);
        const deletedInvoices = Number(payload.deleted_invoice_snapshot?.deleted_items || 0);
        setSnapshotStatus(`Удалено: сделки ${deletedDeals}, лиды ${deletedLeads}, оплаты ${deletedInvoices}.`);
        await loadBitrixDealSnapshotItems();
      } catch (error) {
        setSnapshotStatus(String(error.message || error), true);
      } finally {
        deleteBitrixDealSnapshotButton.disabled = false;
        setBitrixCaptureButtonsDisabled(false);
      }
    }

    function exportBitrixDealSnapshot() {
      const params = buildBitrixDealSnapshotParams();
      params.delete("page");
      params.delete("page_size");
      window.location.href = `/api/bitrix/deal-snapshots/export?${params.toString()}`;
    }

    async function loadBitrixResponsibles() {
      loadBitrixResponsiblesButton.disabled = true;
      bitrixResponsiblesList.innerHTML = "";
      setResponsiblesStatus("Загружаю список пользователей из Bitrix...");
      try {
        const response = await fetch("/api/bitrix/responsibles?limit=1000");
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось загрузить ответственных.");
        }

        const items = payload.users || [];
        if (!items.length) {
          setResponsiblesStatus("Bitrix не вернул пользователей.");
          return;
        }
        bitrixResponsiblesList.innerHTML = items.map((item) => `
          <div class="deal-item">
            <div class="deal-title">
              <span class="mono">#${formatSnapshotValue(item.id)}</span>
              <span>${formatSnapshotValue(item.name || "ФИО не найдено")}</span>
            </div>
            <div class="deal-meta">
              Активен: ${formatSnapshotValue(item.active)}<br>
              Email: ${formatSnapshotValue(item.email)}<br>
              Должность: ${formatSnapshotValue(item.work_position)}
            </div>
          </div>
        `).join("");
        setResponsiblesStatus(`Bitrix вернул пользователей: ${items.length}. Режим авторизации: ${payload.auth_mode || "?"}.`);
      } catch (error) {
        setResponsiblesStatus(String(error.message || error), true);
      } finally {
        loadBitrixResponsiblesButton.disabled = false;
      }
    }

    captureBitrixDealSnapshotButton?.addEventListener("click", () => captureBitrixDealSnapshot());
    captureBitrixDealsOnlySnapshotButton?.addEventListener("click", () => captureBitrixDealSnapshot(["deal"], "Готовлю новый срез: сделки..."));
    deleteBitrixDealSnapshotButton?.addEventListener("click", deleteSelectedBitrixDealSnapshot);
    exportBitrixDealSnapshotButton?.addEventListener("click", exportBitrixDealSnapshot);
    loadBitrixResponsiblesButton?.addEventListener("click", loadBitrixResponsibles);
    reloadBitrixDealSnapshotButton?.addEventListener("click", () => {
      bitrixDealSnapshotPage = 1;
      safeLoadBitrixDealSnapshotItems();
    });
    resetBitrixDealFiltersButton?.addEventListener("click", () => {
      bitrixDealFilterInputs.forEach((input) => { input.value = ""; });
      bitrixDealSnapshotPage = 1;
      safeLoadBitrixDealSnapshotItems();
    });
    bitrixDealFilterInputs.forEach((input) => {
      input.addEventListener("change", () => {
        bitrixDealSnapshotPage = 1;
        safeLoadBitrixDealSnapshotItems();
      });
    });
    bitrixDealSnapshotDateSelect?.addEventListener("change", () => {
      bitrixDealSnapshotPage = 1;
      safeLoadBitrixDealSnapshotItems();
    });
    bitrixDealSnapshotPageSizeInput?.addEventListener("change", () => {
      bitrixDealSnapshotPage = 1;
      safeLoadBitrixDealSnapshotItems();
    });
    bitrixDealSnapshotPrevPageButton?.addEventListener("click", () => {
      bitrixDealSnapshotPage = Math.max(1, bitrixDealSnapshotPage - 1);
      safeLoadBitrixDealSnapshotItems();
    });
    bitrixDealSnapshotNextPageButton?.addEventListener("click", () => {
      bitrixDealSnapshotPage += 1;
      safeLoadBitrixDealSnapshotItems();
    });
    setupViewportStickyTableHeader(".snapshot-table-wrap", ".snapshot-table");
    safeLoadBitrixDealSnapshotItems();
  </script>
</body>
</html>"""


BITRIX_TOP_NAV_HTML = """
      <nav class="bitrix-top-nav" aria-label="Bitrix навигация">
        <a class="button bitrix-nav-button bitrix-nav-deals" href="/Bitrix">Сделки</a>
        <a class="button bitrix-nav-button bitrix-nav-leads" href="/Bitrix/leads">Лиды</a>
        <a class="button bitrix-nav-button bitrix-nav-invoices" href="/Bitrix/invoices">Счета</a>
      </nav>
"""


BITRIX_TOP_NAV_CSS = """
    .bitrix-top-nav {
      display: flex;
      align-items: center;
      justify-content: flex-end;
      gap: 12px;
      flex-wrap: wrap;
      margin-left: auto;
      align-self: flex-start;
    }
    .button.bitrix-nav-button {
      min-width: 112px;
      border: 0;
      box-shadow: 0 10px 22px rgba(16, 41, 61, 0.12);
    }
    .button.bitrix-nav-deals { background: #16324a; color: #ffffff; }
    .button.bitrix-nav-leads { background: #ffc600; color: #16324a; }
    .button.bitrix-nav-invoices { background: #52cee6; color: #16324a; }
"""


def renderBitrixTopNavPage(html: str) -> str:
    return (
        html
        .replace("__BITRIX_TOP_NAV_CSS__", BITRIX_TOP_NAV_CSS)
        .replace("__BITRIX_TOP_NAV__", BITRIX_TOP_NAV_HTML)
    )


BITRIX_DEAL_COMPARE_PAGE_HTML = """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сравнение срезов сделок</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
    :root {
      color-scheme: light;
      --ink: #16324a;
      --muted: #64798d;
      --paper: #ffffff;
      --line: #d9e5eb;
      --blue: #375d77;
      --yellow: #ffc600;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      color: var(--ink);
      background: var(--paper);
    }
    main { width: 100%; max-width: none; margin: 0 auto; padding: 28px 18px 48px; }
    .brand {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 220px;
      height: 72px;
      margin-bottom: 14px;
      text-decoration: none;
    }
    .brand img {
      width: 100%;
      height: auto;
      display: block;
    }
    header {
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 16px;
      flex-wrap: wrap;
      margin-bottom: 20px;
    }
    h1 { margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }
    p { color: var(--muted); line-height: 1.6; margin: 0 0 24px; }
    a, button {
      color: inherit;
      font: inherit;
    }
    .button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 44px;
      padding: 0 16px;
      border: 0;
      border-radius: 12px;
      background: var(--blue);
      color: #ffffff;
      text-decoration: none;
      font-weight: 700;
      cursor: pointer;
    }
    .button-primary { background: var(--yellow); color: var(--ink); }
    .panel {
      border: 1px solid var(--line);
      border-radius: 18px;
      background: rgba(255, 255, 255, 0.94);
      padding: 20px;
      box-shadow: 0 14px 32px rgba(16, 41, 61, 0.08);
    }
    .toolbar {
      display: flex;
      align-items: end;
      gap: 12px;
      flex-wrap: wrap;
      margin: 16px 0;
    }
    label { display: grid; gap: 6px; color: var(--muted); font-weight: 600; }
    input,
    select {
      min-height: 42px;
      min-width: 180px;
      border: 1px solid var(--line);
      border-radius: 12px;
      padding: 0 12px;
      font: inherit;
      background: #ffffff;
      color: var(--ink);
    }
    .status { color: var(--muted); margin: 12px 0; }
    .status.is-error { color: #b63d00; }
    .table-wrap { width: 100%; max-width: 100%; overflow-x: auto; overflow-y: visible; border: 1px solid var(--line); border-radius: 14px; background: #ffffff; }
    table { width: 178ch; min-width: 178ch; max-width: 178ch; border-collapse: collapse; font-size: 0.92rem; table-layout: fixed; }
    .compare-col-id { width: 8ch; }
    .compare-col-type { width: 12ch; }
    .compare-col-title { width: 50ch; }
    .compare-col-stage { width: 20ch; }
    .compare-col-responsible { width: 24ch; }
    .compare-col-amount { width: 14ch; }
    .compare-col-company { width: 30ch; }
    .compare-col-category { width: 20ch; }
    th, td { padding: 10px 12px; border-bottom: 1px solid rgba(16, 41, 61, 0.08); text-align: left; vertical-align: top; overflow-wrap: anywhere; }
    th:first-child, td:first-child { padding-left: 6px; padding-right: 6px; }
    thead { position: sticky; top: 0; z-index: 20; }
    th { background: #f3f7fa; box-shadow: 0 1px 0 rgba(16, 41, 61, 0.12); }
    .filter-row th { padding-top: 8px; background: #f8fbfd; }
    .compare-filter { width: 100%; min-width: 0; min-height: 36px; padding: 0 8px; border-radius: 10px; font-size: 0.88rem; }
    .compare-filter[data-compare-filter="deal_id"] { padding-left: 4px; padding-right: 4px; }
    .compare-field-selector { display: flex; flex-wrap: wrap; gap: 8px 14px; width: 100%; padding: 12px 14px; border: 1px solid var(--line); border-radius: 14px; background: #f8fbfd; }
    .compare-field-selector > span { width: 100%; color: var(--muted); font-weight: 700; }
    .compare-field-option { display: inline-flex; align-items: center; gap: 6px; color: var(--ink); font-weight: 600; }
    .compare-field-option input { min-width: 0; min-height: 0; width: auto; }
    .is-hidden { display: none; }
    .sort-button { display: inline-flex; align-items: center; gap: 6px; border: 0; padding: 0; background: transparent; color: inherit; font-weight: 800; cursor: pointer; text-align: left; }
    .sort-button.is-active { color: var(--blue); }
    .pager { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin-top: 16px; }
    .pager-info { color: var(--muted); }
    .changed-cell { background: #fff3b8; box-shadow: inset 0 0 0 1px rgba(205, 153, 0, 0.2); }
    .compare-old-value { color: #aeb8c2; font-weight: 400; text-decoration: line-through; text-decoration-thickness: 2px; }
    .amount-cell,
    .amount-header { text-align: right; }
    .mono { font-family: "Cascadia Mono", Consolas, monospace; font-variant-numeric: tabular-nums; }
    .viewport-sticky-table-header { position: fixed; top: 0; z-index: 1000; display: none; overflow: hidden; pointer-events: none; border: 1px solid var(--line); border-bottom: 0; border-radius: 0 0 14px 14px; background: #ffffff; box-shadow: 0 14px 26px rgba(16, 41, 61, 0.12); }
    .viewport-sticky-table-header table { margin: 0; border-collapse: collapse; table-layout: fixed; font-size: 0.92rem; }
__BITRIX_TOP_NAV_CSS__
  </style>
</head>
<body>
  <main>
    <a class="brand" href="/" aria-label="На главную">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <header>
      <div>
        <h1>Сравнение срезов сделок</h1>
        <p>По умолчанию сравниваются последний и предпоследний срезы Bitrix.</p>
      </div>
__BITRIX_TOP_NAV__
    </header>
    <section class="panel">
      <div class="toolbar">
        <label>Левый срез
          <select id="leftDateSelect"></select>
        </label>
        <label>Правый срез
          <select id="rightDateSelect"></select>
        </label>
        <label>Размер страницы
          <input id="comparePageSizeInput" type="number" min="1" max="5000" value="1000">
        </label>
        <button class="button button-primary" id="compareButton" type="button">Сравнить</button>
        <div class="compare-field-selector" aria-label="Поля для сравнения">
          <span>Поля для сравнения и отображения</span>
          <label class="compare-field-option"><input type="checkbox" data-compare-column-toggle="title" checked>Название</label>
          <label class="compare-field-option"><input type="checkbox" data-compare-column-toggle="stage" checked>Стадия</label>
          <label class="compare-field-option"><input type="checkbox" data-compare-column-toggle="responsible" checked>Ответственный</label>
          <label class="compare-field-option"><input type="checkbox" data-compare-column-toggle="opportunity" checked>Сумма</label>
          <label class="compare-field-option"><input type="checkbox" data-compare-column-toggle="company" checked>Компания</label>
          <label class="compare-field-option"><input type="checkbox" data-compare-column-toggle="category" checked>Воронка</label>
        </div>
      </div>
      <div class="status" id="compareStatus">Загружаю сравнение...</div>
      <div class="table-wrap">
        <table>
          <colgroup>
            <col class="compare-col-id">
            <col class="compare-col-type">
            <col class="compare-col-title" data-compare-column="title">
            <col class="compare-col-stage" data-compare-column="stage">
            <col class="compare-col-responsible" data-compare-column="responsible">
            <col class="compare-col-amount" data-compare-column="opportunity">
            <col class="compare-col-company" data-compare-column="company">
            <col class="compare-col-category" data-compare-column="category">
          </colgroup>
          <thead>
            <tr>
              <th><button class="sort-button" data-compare-sort="deal_id" data-label="ID" type="button">ID</button></th>
              <th><button class="sort-button" data-compare-sort="change_type" data-label="Тип" type="button">Тип</button></th>
              <th data-compare-column="title"><button class="sort-button" data-compare-sort="title" data-label="Название" type="button">Название</button></th>
              <th data-compare-column="stage"><button class="sort-button" data-compare-sort="stage" data-label="Стадия" type="button">Стадия</button></th>
              <th data-compare-column="responsible"><button class="sort-button" data-compare-sort="responsible" data-label="Ответственный" type="button">Ответственный</button></th>
              <th class="amount-header" data-compare-column="opportunity"><button class="sort-button" data-compare-sort="opportunity" data-label="Сумма" type="button">Сумма</button></th>
              <th data-compare-column="company"><button class="sort-button" data-compare-sort="company" data-label="Компания" type="button">Компания</button></th>
              <th data-compare-column="category"><button class="sort-button" data-compare-sort="category" data-label="Воронка" type="button">Воронка</button></th>
            </tr>
            <tr class="filter-row">
              <th><input class="compare-filter" data-compare-filter="deal_id"></th>
              <th><select class="compare-filter" data-compare-filter="change_type"><option value=""></option></select></th>
              <th data-compare-column="title"><input class="compare-filter" data-compare-filter="title"></th>
              <th data-compare-column="stage"><select class="compare-filter" data-compare-filter="stage"><option value=""></option></select></th>
              <th data-compare-column="responsible"><input class="compare-filter" data-compare-filter="responsible"></th>
              <th data-compare-column="opportunity"><input class="compare-filter" data-compare-filter="opportunity"></th>
              <th data-compare-column="company"><input class="compare-filter" data-compare-filter="company"></th>
              <th data-compare-column="category"><select class="compare-filter" data-compare-filter="category"><option value=""></option></select></th>
            </tr>
          </thead>
          <tbody id="compareTableBody"></tbody>
        </table>
      </div>
      <div class="pager">
        <button class="button" id="comparePrevPageButton" type="button">Назад</button>
        <button class="button" id="compareNextPageButton" type="button">Вперед</button>
        <span class="pager-info" id="comparePageInfo"></span>
      </div>
    </section>
  </main>
  <script>
    const leftDateSelect = document.getElementById("leftDateSelect");
    const rightDateSelect = document.getElementById("rightDateSelect");
    const compareButton = document.getElementById("compareButton");
    const compareStatus = document.getElementById("compareStatus");
    const compareTableBody = document.getElementById("compareTableBody");
    const comparePageSizeInput = document.getElementById("comparePageSizeInput");
    const comparePrevPageButton = document.getElementById("comparePrevPageButton");
    const compareNextPageButton = document.getElementById("compareNextPageButton");
    const comparePageInfo = document.getElementById("comparePageInfo");
    const compareFilterInputs = Array.from(document.querySelectorAll("[data-compare-filter]"));
    const compareDropdownFilterInputs = Array.from(document.querySelectorAll("select[data-compare-filter]"));
    const compareColumnToggles = Array.from(document.querySelectorAll("[data-compare-column-toggle]"));
    const compareSortButtons = Array.from(document.querySelectorAll("[data-compare-sort]"));
    let compareChanges = [];
    let comparePage = 1;
    let compareSort = { field: "title", direction: "asc" };
    let compareLeftDate = "";
    let compareRightDate = "";

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }

    function formatValue(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      return escapeHtml(value);
    }

    function setStatus(message, isError = false) {
      compareStatus.textContent = message;
      compareStatus.classList.toggle("is-error", Boolean(isError));
    }

    function setupViewportStickyTableHeader(wrapperSelector, tableSelector) {
      const wrapper = document.querySelector(wrapperSelector);
      const table = wrapper?.querySelector(tableSelector);
      const thead = table?.querySelector("thead");
      if (!(wrapper instanceof HTMLElement) || !(table instanceof HTMLTableElement) || !(thead instanceof HTMLTableSectionElement)) {
        return;
      }
      const stickyWrap = document.createElement("div");
      stickyWrap.className = "viewport-sticky-table-header";
      const stickyTable = table.cloneNode(false);
      const colgroup = table.querySelector("colgroup");
      if (colgroup) {
        stickyTable.appendChild(colgroup.cloneNode(true));
      }
      stickyTable.appendChild(thead.cloneNode(true));
      stickyWrap.appendChild(stickyTable);
      document.body.appendChild(stickyWrap);

      function syncStickyHeader() {
        const wrapperRect = wrapper.getBoundingClientRect();
        const tableRect = table.getBoundingClientRect();
        const headerHeight = Math.ceil(thead.getBoundingClientRect().height || 1);
        const viewportWidth = window.innerWidth || document.documentElement.clientWidth;
        const shouldShow = wrapperRect.top < 0 && wrapperRect.bottom > headerHeight && tableRect.bottom > headerHeight;
        stickyWrap.style.display = shouldShow ? "block" : "none";
        if (!shouldShow) {
          return;
        }
        const left = Math.max(wrapperRect.left, 0);
        const right = Math.min(wrapperRect.right, viewportWidth);
        const width = Math.max(0, right - left);
        stickyWrap.style.left = `${left}px`;
        stickyWrap.style.width = `${width}px`;
        stickyWrap.style.height = `${headerHeight}px`;
        stickyTable.style.width = `${table.offsetWidth}px`;
        stickyTable.style.minWidth = `${table.offsetWidth}px`;
        stickyTable.style.transform = `translateX(${-wrapper.scrollLeft}px)`;
      }

      wrapper.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("resize", syncStickyHeader);
      syncStickyHeader();
    }

    function syncDateOptions(dates) {
      const options = (Array.isArray(dates) ? dates : [])
        .map((dateValue) => `<option value="${escapeHtml(dateValue)}">${escapeHtml(dateValue)}</option>`)
        .join("");
      const previousLeft = leftDateSelect.value;
      const previousRight = rightDateSelect.value;
      leftDateSelect.innerHTML = options;
      rightDateSelect.innerHTML = options;
      const dateItems = Array.isArray(dates) ? dates : [];
      leftDateSelect.value = previousLeft || dateItems[1] || dateItems[0] || "";
      rightDateSelect.value = previousRight || dateItems[0] || "";
    }

    function normalizeComparableValue(value) {
      if (value === null || value === undefined || value === "") {
        return "";
      }
      return String(value);
    }

    function isMissingCompareValue(value) {
      return value === null || value === undefined || value === "";
    }

    function pickVisibleValue(leftValue, rightValue) {
      return rightValue === null || rightValue === undefined || rightValue === "" ? leftValue : rightValue;
    }

    function formatIntegerAmount(value) {
      const numericValue = Number(value);
      if (!Number.isFinite(numericValue)) {
        return formatValue(value);
      }
      return escapeHtml(Math.round(numericValue).toLocaleString("ru-RU"));
    }

    function normalizeAmountValue(value) {
      if (value === null || value === undefined || value === "") {
        return "";
      }
      const numericValue = Number(value);
      if (!Number.isFinite(numericValue)) {
        return normalizeComparableValue(value);
      }
      return String(Math.round(numericValue));
    }

    function formatPlainValue(value) {
      if (value === null || value === undefined || value === "") {
        return "";
      }
      return String(value);
    }

    function formatPlainAmount(value) {
      const numericValue = Number(value);
      if (!Number.isFinite(numericValue)) {
        return formatPlainValue(value);
      }
      return String(Math.round(numericValue));
    }

    function getComparePair(change, field) {
      switch (field) {
        case "deal_id":
          return { left: change.deal_id, right: change.deal_id };
        case "change_type":
          return { left: change.change_type, right: change.change_type };
        case "title":
          return { left: change.left_title, right: change.right_title };
        case "stage":
          return { left: change.left_stage_name || change.left_stage_id, right: change.right_stage_name || change.right_stage_id };
        case "responsible":
          return { left: change.left_assigned_by_name || change.left_assigned_by_id, right: change.right_assigned_by_name || change.right_assigned_by_id };
        case "opportunity":
          return { left: change.left_opportunity, right: change.right_opportunity, isAmount: true };
        case "company":
          return { left: change.left_company_name || change.left_company_id, right: change.right_company_name || change.right_company_id };
        case "category":
          return { left: change.left_category_name || change.left_category_id, right: change.right_category_name || change.right_category_id };
        default:
          return { left: "", right: "" };
      }
    }

    function buildChangedCompareContent(leftValue, rightValue, formatter, changeType) {
      const normalizedChangeType = String(changeType || "").toLowerCase();
      if (normalizedChangeType === "added" && isMissingCompareValue(leftValue)) {
        return formatter(rightValue);
      }
      if (normalizedChangeType === "removed" && isMissingCompareValue(rightValue)) {
        return formatter(leftValue);
      }
      return `<span class="compare-old-value">${formatter(leftValue)}</span> &rarr; ${formatter(rightValue)}`;
    }

    function buildCompareCell(leftValue, rightValue, formatter = formatValue, className = "", changeType = "") {
      const isChanged = normalizeComparableValue(leftValue) !== normalizeComparableValue(rightValue);
      const content = isChanged
        ? buildChangedCompareContent(leftValue, rightValue, formatter, changeType)
        : formatter(pickVisibleValue(leftValue, rightValue));
      const classes = [className, isChanged ? "changed-cell" : ""].filter(Boolean).join(" ");
      return `<td${classes ? ` class="${classes}"` : ""}>${content}</td>`;
    }

    function buildAmountCell(leftValue, rightValue, changeType = "") {
      const isChanged = normalizeAmountValue(leftValue) !== normalizeAmountValue(rightValue);
      const content = isChanged
        ? buildChangedCompareContent(leftValue, rightValue, formatIntegerAmount, changeType)
        : formatIntegerAmount(pickVisibleValue(leftValue, rightValue));
      const classes = ["mono", "amount-cell", isChanged ? "changed-cell" : ""].filter(Boolean).join(" ");
      return `<td class="${classes}">${content}</td>`;
    }

    function buildCompareFieldCell(change, field, className = "") {
      const pair = getComparePair(change, field);
      if (pair.isAmount) {
        return buildAmountCell(pair.left, pair.right, change.change_type).replace("<td", `<td data-compare-column="${field}"`);
      }
      return buildCompareCell(pair.left, pair.right, formatValue, className, change.change_type).replace("<td", `<td data-compare-column="${field}"`);
    }

    function getCompareFilterText(change, field) {
      const pair = getComparePair(change, field);
      const formatter = pair.isAmount ? formatPlainAmount : formatPlainValue;
      return `${formatter(pair.left)} ${formatter(pair.right)}`.toLowerCase();
    }

    function getCompareFilterOptionValues(change, field) {
      const pair = getComparePair(change, field);
      const formatter = pair.isAmount ? formatPlainAmount : formatPlainValue;
      return [formatter(pair.left), formatter(pair.right)]
        .map((value) => String(value || "").trim())
        .filter(Boolean);
    }

    function syncCompareFilterOptions() {
      compareDropdownFilterInputs.forEach((select) => {
        const field = select.dataset.compareFilter;
        const previousValue = select.value;
        const values = new Set();
        compareChanges.forEach((change) => {
          getCompareFilterOptionValues(change, field).forEach((value) => values.add(value));
        });
        const sortedValues = Array.from(values).sort((left, right) => left.localeCompare(right, "ru"));
        select.innerHTML = ['<option value=""></option>']
          .concat(sortedValues.map((value) => `<option value="${escapeHtml(value)}">${escapeHtml(value)}</option>`))
          .join("");
        select.value = sortedValues.includes(previousValue) ? previousValue : "";
      });
    }

    function getSelectedCompareFields() {
      return compareColumnToggles
        .filter((input) => input.checked)
        .map((input) => String(input.dataset.compareColumnToggle || ""))
        .filter(Boolean);
    }

    function getSelectedCompareFieldSet() {
      return new Set(getSelectedCompareFields());
    }

    function isCompareFieldChanged(change, field) {
      const pair = getComparePair(change, field);
      if (pair.isAmount) {
        return normalizeAmountValue(pair.left) !== normalizeAmountValue(pair.right);
      }
      return normalizeComparableValue(pair.left) !== normalizeComparableValue(pair.right);
    }

    function isCompareRowRelevant(change, selectedFields) {
      if (!selectedFields.length) {
        return false;
      }
      const changeType = String(change.change_type || "").toLowerCase();
      if (changeType === "added" || changeType === "removed") {
        return true;
      }
      return selectedFields.some((field) => isCompareFieldChanged(change, field));
    }

    function syncCompareColumns() {
      const selectedFieldSet = getSelectedCompareFieldSet();
      document.querySelectorAll("[data-compare-column]").forEach((element) => {
        const field = String(element.dataset.compareColumn || "");
        element.classList.toggle("is-hidden", !selectedFieldSet.has(field));
      });
      compareFilterInputs.forEach((input) => {
        const field = String(input.dataset.compareFilter || "");
        if (field && !["deal_id", "change_type"].includes(field) && !selectedFieldSet.has(field)) {
          input.value = "";
        }
      });
      if (compareSort.field && !["deal_id", "change_type"].includes(compareSort.field) && !selectedFieldSet.has(compareSort.field)) {
        compareSort = { field: "deal_id", direction: "desc" };
      }
    }

    function getCompareSortValue(change, field) {
      const pair = getComparePair(change, field);
      if (field === "deal_id" || pair.isAmount) {
        const numericValue = Number(pickVisibleValue(pair.left, pair.right));
        return Number.isFinite(numericValue) ? numericValue : 0;
      }
      return formatPlainValue(pickVisibleValue(pair.left, pair.right)).toLowerCase();
    }

    function updateCompareSortButtons() {
      compareSortButtons.forEach((button) => {
        const isActive = button.dataset.compareSort === compareSort.field;
        button.classList.toggle("is-active", isActive);
        const label = button.dataset.label || button.textContent || "";
        const arrow = isActive ? (compareSort.direction === "asc" ? " ↑" : " ↓") : "";
        button.textContent = `${label}${arrow}`;
      });
    }

    function getFilteredCompareChanges() {
      const selectedFields = getSelectedCompareFields();
      let rows = compareChanges.filter((change) => isCompareRowRelevant(change, selectedFields));
      const selectedFieldSet = new Set(selectedFields);
      compareFilterInputs.forEach((input) => {
        const field = input.dataset.compareFilter;
        const value = String(input.value || "").trim().toLowerCase();
        if (!field || !value) {
          return;
        }
        if (!["deal_id", "change_type"].includes(field) && !selectedFieldSet.has(field)) {
          return;
        }
        rows = rows.filter((change) => getCompareFilterText(change, field).includes(value));
      });
      rows.sort((leftChange, rightChange) => {
        const leftValue = getCompareSortValue(leftChange, compareSort.field);
        const rightValue = getCompareSortValue(rightChange, compareSort.field);
        let result = 0;
        if (typeof leftValue === "number" && typeof rightValue === "number") {
          result = leftValue - rightValue;
        } else {
          result = String(leftValue).trim().localeCompare(String(rightValue).trim(), "ru");
        }
        if (!result) return leftChange.deal_id - rightChange.deal_id;
        return compareSort.direction === "asc" ? result : -result;
      });
      return rows;
    }

    function renderRows(changes) {
      if (!Array.isArray(changes) || !changes.length) {
        compareTableBody.innerHTML = `<tr><td colspan="${2 + getSelectedCompareFields().length}">Изменений между срезами не найдено.</td></tr>`;
        return;
      }
      compareTableBody.innerHTML = changes.map((change) => `
        <tr>
          <td class="mono"><a href="https://sms-it.bitrix24.ru/crm/deal/details/${encodeURIComponent(change.deal_id ?? "")}/" target="_blank" rel="noreferrer">${formatValue(change.deal_id)}</a></td>
          <td class="mono">${formatValue(change.change_type)}</td>
          ${buildCompareFieldCell(change, "title")}
          ${buildCompareFieldCell(change, "stage")}
          ${buildCompareFieldCell(change, "responsible")}
          ${buildCompareFieldCell(change, "opportunity")}
          ${buildCompareFieldCell(change, "company")}
          ${buildCompareFieldCell(change, "category")}
        </tr>
      `).join("");
      syncCompareColumns();
    }

    function applyCompareView() {
      syncCompareColumns();
      const filteredRows = getFilteredCompareChanges();
      const pageSize = Math.max(1, Math.min(Number(comparePageSizeInput.value || 1000), 5000));
      const totalPages = Math.max(1, Math.ceil(filteredRows.length / pageSize));
      comparePage = Math.min(Math.max(1, comparePage), totalPages);
      const fromIndex = (comparePage - 1) * pageSize;
      const pageRows = filteredRows.slice(fromIndex, fromIndex + pageSize);
      renderRows(pageRows);
      const fromRow = filteredRows.length ? fromIndex + 1 : 0;
      const toRow = Math.min(filteredRows.length, fromIndex + pageSize);
      comparePrevPageButton.disabled = comparePage <= 1;
      compareNextPageButton.disabled = comparePage >= totalPages;
      comparePageInfo.textContent = `Страница ${comparePage} из ${totalPages}. Показано ${fromRow}-${toRow} из ${filteredRows.length}.`;
      setStatus(`Сравнение: ${compareLeftDate || "нет"} → ${compareRightDate || "нет"}. Изменений: ${compareChanges.length}. После фильтров: ${filteredRows.length}.`);
      updateCompareSortButtons();
    }

    async function loadCompare() {
      compareButton.disabled = true;
      setStatus("Сравниваю срезы сделок...");
      try {
        const params = new URLSearchParams();
        if (leftDateSelect.value) {
          params.set("left_date", leftDateSelect.value);
        }
        if (rightDateSelect.value) {
          params.set("right_date", rightDateSelect.value);
        }
        const response = await fetch(`/api/bitrix/deal-snapshots/compare?${params.toString()}`);
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось сравнить срезы.");
        }
        syncDateOptions(payload.available_dates || []);
        compareChanges = payload.changes || [];
        syncCompareFilterOptions();
        compareLeftDate = payload.left_run?.captured_for_date || "";
        compareRightDate = payload.right_run?.captured_for_date || "";
        comparePage = 1;
        applyCompareView();
      } catch (error) {
        setStatus(String(error.message || error), true);
      } finally {
        compareButton.disabled = false;
      }
    }

    compareButton.addEventListener("click", loadCompare);
    leftDateSelect.addEventListener("change", loadCompare);
    rightDateSelect.addEventListener("change", loadCompare);
    comparePageSizeInput.addEventListener("change", () => {
      comparePage = 1;
      applyCompareView();
    });
    compareFilterInputs.forEach((input) => {
      const eventName = input.tagName === "SELECT" ? "change" : "input";
      input.addEventListener(eventName, () => {
        comparePage = 1;
        applyCompareView();
      });
    });
    compareColumnToggles.forEach((input) => {
      input.addEventListener("change", () => {
        comparePage = 1;
        applyCompareView();
      });
    });
    compareSortButtons.forEach((button) => {
      button.addEventListener("click", () => {
        const field = button.dataset.compareSort;
        if (!field) {
          return;
        }
        if (compareSort.field === field) {
          compareSort.direction = compareSort.direction === "asc" ? "desc" : "asc";
        } else {
          compareSort = { field, direction: field === "deal_id" ? "desc" : "asc" };
        }
        comparePage = 1;
        applyCompareView();
      });
    });
    comparePrevPageButton.addEventListener("click", () => {
      comparePage = Math.max(1, comparePage - 1);
      applyCompareView();
    });
    compareNextPageButton.addEventListener("click", () => {
      comparePage += 1;
      applyCompareView();
    });
    setupViewportStickyTableHeader(".table-wrap", "table");
    loadCompare();
  </script>
</body>
</html>"""


def buildBitrixDealSnapshotComparePage() -> str:
    return renderBitrixTopNavPage(BITRIX_DEAL_COMPARE_PAGE_HTML)


def buildBitrixLeadSnapshotComparePage() -> str:
    return (
        buildBitrixDealSnapshotComparePage()
        .replace('let compareSort = { field: "title", direction: "asc" };', 'let compareSort = { field: "deal_id", direction: "desc" };')
        .replace("Сравнение срезов сделок", "Сравнение срезов лидов")
        .replace("/api/bitrix/deal-snapshots/compare", "/api/bitrix/lead-snapshots/compare")
        .replace("срезы сделок", "срезы лидов")
        .replace("/crm/deal/details/", "/crm/lead/details/")
    )


def _normalizePlanningProjectText(value: str | None) -> str | None:
    normalized = str(value or "").strip()
    return normalized or None


def _normalizePlanningProjectDate(value: str | None) -> str | None:
    normalized = str(value or "").strip()
    if not normalized:
        return None
    try:
        datetime.strptime(normalized, "%Y-%m-%d")
    except ValueError as error:
        raise HTTPException(status_code=400, detail="Дата должна быть в формате YYYY-MM-DD") from error
    return normalized


def normalizePlanningProjectPayload(payload: PlanningProjectPayload) -> dict[str, object]:
    projectName = str(payload.project_name or "").strip()
    if not projectName:
        raise HTTPException(status_code=400, detail="Название проекта обязательно")

    return {
        "direction": _normalizePlanningProjectText(payload.direction),
        "project_name": projectName,
        "redmine_identifier": _normalizePlanningProjectText(payload.redmine_identifier),
        "pm_name": _normalizePlanningProjectText(payload.pm_name),
        "customer": _normalizePlanningProjectText(payload.customer),
        "start_date": _normalizePlanningProjectDate(payload.start_date),
        "next_deadline": _normalizePlanningProjectDate(payload.next_deadline),
        "end_date": _normalizePlanningProjectDate(payload.end_date),
        "development_hours": payload.development_hours,
        "year_1": payload.year_1,
        "hours_1": payload.hours_1,
        "year_2": payload.year_2,
        "hours_2": payload.hours_2,
        "year_3": payload.year_3,
        "hours_3": payload.hours_3,
        "baseline_estimate_hours": payload.baseline_estimate_hours,
        "p1": payload.p1,
        "p2": payload.p2,
        "use_risk_plan": bool(payload.use_risk_plan),
        "estimate_doc_url": _normalizePlanningProjectText(payload.estimate_doc_url),
        "bitrix_url": _normalizePlanningProjectText(payload.bitrix_url),
        "comment_text": _normalizePlanningProjectText(payload.comment_text),
        "question_flag": bool(payload.question_flag),
        "is_closed": bool(payload.is_closed),
    }


def buildProjectsSummaryPage() -> str:
    todayIso = date.today().isoformat()
    directions = listPlanningDirections()
    if "КОТ" not in directions:
        directions = ["КОТ", *directions]
    directionOptionsHtml = "".join(
        f'<option value="{escape(direction)}"{" selected" if direction == "КОТ" else ""}>{escape(direction)}</option>'
        for direction in directions
    )
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сводка по проектам</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
    :root {{
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }}
    main {{
      max-width: 1480px;
      margin: 0 auto;
      padding: 24px 20px 56px;
    }}
    .page-head {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 20px;
      margin: 0 0 18px;
    }}
    .brand {{
      display: inline-flex;
      align-items: center;
      text-decoration: none;
    }}
    .brand img {{
      width: 220px;
      max-width: 100%;
      height: auto;
      display: block;
    }}
    .head-actions {{
      display: none;
    }}
    h1 {{
      margin: 0 0 10px;
      font-size: clamp(2.15rem, 4.9vw, 3.6rem);
      line-height: 0.98;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}
    .lead {{
      margin: 0 0 20px;
      color: var(--muted);
      line-height: 1.6;
    }}
    .panel {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 20px;
      box-shadow: var(--shadow-soft);
      margin: 0 0 18px;
    }}
    .controls {{
      display: grid;
      grid-template-columns: repeat(4, minmax(180px, 1fr));
      gap: 14px 16px;
      align-items: end;
    }}
    .field {{
      display: flex;
      flex-direction: column;
      gap: 6px;
    }}
    .field label {{
      font-weight: 700;
    }}
    .field input,
    .field select {{
      width: 100%;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 10px 12px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }}
    .checkbox-field {{
      display: inline-flex;
      align-items: center;
      gap: 8px;
      min-height: 42px;
      font-weight: 600;
      color: var(--text);
    }}
    .checkbox-field input {{
      width: 16px;
      height: 16px;
      margin: 0;
    }}
    button {{
      border: 0;
      border-radius: 6px;
      padding: 11px 18px;
      font: inherit;
      font-weight: 700;
      color: #ffffff;
      cursor: pointer;
      background: var(--orange-1585);
      box-shadow: var(--shadow-soft);
    }}
    .meta {{
      min-height: 22px;
      margin: 0 0 12px;
      color: var(--muted);
    }}
    .table-wrap {{
      overflow: auto;
      position: relative;
      height: calc(100vh - 260px);
      max-height: calc(100vh - 260px);
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #ffffff;
    }}
    table {{
      width: 100%;
      min-width: 1180px;
      border-collapse: collapse;
      background: #ffffff;
    }}
    th, td {{
      padding: 11px 12px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: middle;
    }}
    th {{
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.78rem;
      line-height: 1.2;
    }}
    tr:last-child td {{ border-bottom: 0; }}
    .mono {{ font-family: Consolas, "Courier New", monospace; }}
    .empty-state {{
      padding: 28px 20px;
      color: var(--muted);
      text-align: center;
    }}
    @media (max-width: 980px) {{
      .controls {{
        grid-template-columns: repeat(2, minmax(180px, 1fr));
      }}
    }}
    @media (max-width: 700px) {{
      .page-head {{
        flex-direction: column;
        align-items: flex-start;
      }}
      .head-actions {{
        justify-content: flex-start;
      }}
      .controls {{
        grid-template-columns: 1fr;
      }}
    }}
  </style>
</head>
<body>
  <main>
    <div class="page-head">
      <a class="brand" href="/" aria-label="На главную">
        <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
      </a>
    </div>

    <h1>Сводка по проектам</h1>
    <p class="lead">Сводим плановые данные из планирования проектов и фактические часы разработки по последним срезам на выбранную дату.</p>

    <section class="panel">
      <div class="controls">
        <div class="field">
          <label for="projectsSummaryDateInput">Дата отчета</label>
          <input id="projectsSummaryDateInput" type="date" value="{todayIso}">
        </div>
        <div class="field">
          <label for="projectsSummaryDirectionSelect">Направление</label>
          <select id="projectsSummaryDirectionSelect">
            <option value="">Все направления</option>
            {directionOptionsHtml}
          </select>
        </div>
        <label class="checkbox-field" for="projectsSummaryClosedCheckbox">
          <input id="projectsSummaryClosedCheckbox" type="checkbox">
          <span>Закрытые проекты</span>
        </label>
        <button type="button" id="projectsSummaryRefreshButton">Показать сводку</button>
      </div>
    </section>

    <section class="panel">
      <p class="meta" id="projectsSummaryMeta">Загрузка...</p>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Направление</th>
              <th>Заказчик</th>
              <th>Название проекта</th>
              <th>Идентификатор в Redmine</th>
              <th>ПМ</th>
              <th>Часы разработки с багами</th>
              <th>Часы разработки на год отчета</th>
              <th>Разработка: факт за год, ч</th>
            </tr>
          </thead>
          <tbody id="projectsSummaryTableBody">
            <tr><td colspan="8" class="empty-state">Загружаем сводку...</td></tr>
          </tbody>
        </table>
      </div>
    </section>
  </main>

  <script>
    const projectsSummaryDateInput = document.getElementById("projectsSummaryDateInput");
    const projectsSummaryDirectionSelect = document.getElementById("projectsSummaryDirectionSelect");
    const projectsSummaryClosedCheckbox = document.getElementById("projectsSummaryClosedCheckbox");
    const projectsSummaryRefreshButton = document.getElementById("projectsSummaryRefreshButton");
    const projectsSummaryMeta = document.getElementById("projectsSummaryMeta");
    const projectsSummaryTableBody = document.getElementById("projectsSummaryTableBody");

    function formatSummaryHours(value) {{
      if (value === null || value === undefined || value === "") {{
        return projectsSummaryStrings.dash;
      }}
      const number = Number(value);
      if (!Number.isFinite(number)) {{
        return projectsSummaryStrings.dash;
      }}
      return number.toLocaleString("ru-RU", {{ minimumFractionDigits: 1, maximumFractionDigits: 1 }});
    }}

    function formatSummaryText(value) {{
      const text = String(value ?? "").trim();
      return text || projectsSummaryStrings.dash;
    }}

    function buildProjectsSummaryMetaText(groupsCount, rowsCount) {{
      return `\u0414\u0430\u0442\u0430 \u043e\u0442\u0447\u0435\u0442\u0430: ${{currentProjectsSummaryReportDate}}. \u0413\u043e\u0434 \u043e\u0442\u0447\u0435\u0442\u0430: ${{currentProjectsSummaryReportYear || projectsSummaryStrings.dash}}. \u0413\u0440\u0443\u043f\u043f: ${{groupsCount}}. \u0421\u0442\u0440\u043e\u043a: ${{rowsCount}}.`;
    }}

    function renderProjectsSummaryRows(rows) {{
      if (!rows.length) {{
        projectsSummaryTableBody.innerHTML = '<tr><td colspan="8" class="empty-state">По выбранным условиям записей не найдено.</td></tr>';
        return;
      }}

      projectsSummaryTableBody.innerHTML = rows.map((row) => `
        <tr>
          <td>${{formatSummaryText(row.direction)}}</td>
          <td>${{formatSummaryText(row.customer)}}</td>
          <td>${{formatSummaryText(row.project_name)}}</td>
          <td class="mono">${{formatSummaryText(row.redmine_identifier)}}</td>
          <td>${{formatSummaryText(row.pm_name)}}</td>
          <td>${{formatSummaryHours(row.development_hours)}}</td>
          <td>${{formatSummaryHours(row.report_year_hours)}}</td>
          <td>${{formatSummaryHours(row.development_spent_hours_year)}}</td>
        </tr>
      `).join("");
    }}

    async function loadProjectsSummary() {{
      projectsSummaryMeta.textContent = "Загружаем сводку...";
      projectsSummaryTableBody.innerHTML = '<tr><td colspan="8" class="empty-state">Загружаем сводку...</td></tr>';
      const params = new URLSearchParams();
      params.set("report_date", String(projectsSummaryDateInput.value || "{todayIso}"));
      params.set("direction", String(projectsSummaryDirectionSelect.value || ""));
      params.set("is_closed", projectsSummaryClosedCheckbox.checked ? "true" : "false");

      try {{
        const response = await fetch(`/api/projects-summary-v2?${{params.toString()}}`);
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось загрузить сводку по проектам.");
        }}

        const rows = Array.isArray(payload.projects) ? payload.projects : [];
        projectsSummaryMeta.textContent = `Дата отчета: ${{payload.report_date}}. Год отчета: ${{payload.report_year}}. Записей: ${{rows.length}}.`;
        renderProjectsSummaryRows(rows);
      }} catch (error) {{
        projectsSummaryMeta.textContent = "Ошибка";
        projectsSummaryTableBody.innerHTML = '<tr><td colspan="8" class="empty-state">Не удалось загрузить сводку.</td></tr>';
      }}
    }}

    projectsSummaryRefreshButton?.addEventListener("click", loadProjectsSummary);
    projectsSummaryDateInput?.addEventListener("change", loadProjectsSummary);
    projectsSummaryDirectionSelect?.addEventListener("change", loadProjectsSummary);
    projectsSummaryClosedCheckbox?.addEventListener("change", loadProjectsSummary);

    projectsSummaryHeaderCells.forEach((cell, index) => {{
      const key = projectsSummaryColumnKeys[index] || "";
      if (!key) {{
        return;
      }}
      cell.dataset.sortKey = key;
      cell.addEventListener("click", () => {{
        if (projectsSummarySortKey === key) {{
          projectsSummarySortDirection = projectsSummarySortDirection === "asc" ? "desc" : "asc";
        }} else {{
          projectsSummarySortKey = key;
          projectsSummarySortDirection = "asc";
        }}
        refreshProjectsSummaryView();
      }});
    }});

    projectsSummaryFilterInputs.forEach((input) => {{
      const key = String(input.dataset.filterKey || "");
      const eventName = input.tagName === "SELECT" ? "change" : "input";
      input.addEventListener(eventName, () => {{
        projectsSummaryFilters[key] = String(input.value || "");
        refreshProjectsSummaryView();
      }});
    }});

    updateProjectsSummarySortIndicators();

    projectsSummaryHeaderCells.forEach((cell, index) => {{
      const key = projectsSummaryColumnKeys[index] || "";
      if (!key) {{
        return;
      }}
      cell.dataset.sortKey = key;
      cell.addEventListener("click", () => {{
        if (projectsSummarySortKey === key) {{
          projectsSummarySortDirection = projectsSummarySortDirection === "asc" ? "desc" : "asc";
        }} else {{
          projectsSummarySortKey = key;
          projectsSummarySortDirection = "asc";
        }}
        refreshProjectsSummaryView();
      }});
    }});

    projectsSummaryFilterInputs.forEach((input) => {{
      const key = String(input.dataset.filterKey || "");
      const eventName = input.tagName === "SELECT" ? "change" : "input";
      input.addEventListener(eventName, () => {{
        projectsSummaryFilters[key] = String(input.value || "");
        refreshProjectsSummaryView();
      }});
    }});

    updateProjectsSummarySortIndicators();

    projectsSummaryHeaderCells.forEach((cell, index) => {{
      const key = projectsSummaryColumnKeys[index] || "";
      if (!key) {{
        return;
      }}
      cell.dataset.sortKey = key;
      cell.addEventListener("click", () => {{
        if (projectsSummarySortKey === key) {{
          projectsSummarySortDirection = projectsSummarySortDirection === "asc" ? "desc" : "asc";
        }} else {{
          projectsSummarySortKey = key;
          projectsSummarySortDirection = "asc";
        }}
        refreshProjectsSummaryView();
      }});
    }});

    projectsSummaryFilterInputs.forEach((input) => {{
      const key = String(input.dataset.filterKey || "");
      input.addEventListener("change", () => {{
        projectsSummaryFilters[key] = String(input.value || "");
        refreshProjectsSummaryView();
      }});
    }});

    updateProjectsSummarySortIndicators();

    projectsSummaryHeaderCells.forEach((cell, index) => {{
      const key = projectsSummaryColumnKeys[index] || "";
      if (!key) {{
        return;
      }}
      cell.dataset.sortKey = key;
      cell.addEventListener("click", () => {{
        if (projectsSummarySortKey === key) {{
          projectsSummarySortDirection = projectsSummarySortDirection === "asc" ? "desc" : "asc";
        }} else {{
          projectsSummarySortKey = key;
          projectsSummarySortDirection = "asc";
        }}
        refreshProjectsSummaryView();
      }});
    }});

    projectsSummaryFilterInputs.forEach((input) => {{
      const key = String(input.dataset.filterKey || "");
      input.addEventListener("change", () => {{
        projectsSummaryFilters[key] = String(input.value || "");
        refreshProjectsSummaryView();
      }});
    }});

    updateProjectsSummarySortIndicators();

    loadProjectsSummary();
  </script>
</body>
</html>"""


def buildStrangeSnapshotIssuesPage() -> str:
    diagnostics = getLatestSnapshotIssuesWithExternalParents()
    issues = diagnostics.get("issues") or []
    checkedCount = int(diagnostics.get("checked_count") or 0)
    errorCount = int(diagnostics.get("error_count") or 0)

    rowsHtml = ""
    if issues:
        for issue in issues:
            projectName = escape(str(issue.get("project_name") or "—"))
            projectIdentifier = str(issue.get("project_identifier") or "")
            projectIdentifierHtml = (
                f'<a class="project-link" href="{escape(buildProjectRedmineIssuesUrl(projectIdentifier))}" target="_blank" rel="noreferrer">{escape(projectIdentifier)}</a>'
                if projectIdentifier
                else "—"
            )
            issueId = int(issue.get("issue_redmine_id") or 0)
            issueUrl = f"{config.redmineUrl.rstrip('/')}/issues/{issueId}"
            parentIssueId = int(issue.get("parent_issue_redmine_id") or 0)
            parentIssueUrl = f"{config.redmineUrl.rstrip('/')}/issues/{parentIssueId}"
            parentProjectIdentifier = str(issue.get("parent_project_identifier") or "")
            parentProjectIdentifierHtml = (
                f'<a class="project-link" href="{escape(buildProjectRedmineIssuesUrl(parentProjectIdentifier))}" target="_blank" rel="noreferrer">{escape(parentProjectIdentifier)}</a>'
                if parentProjectIdentifier
                else "—"
            )
            rowsHtml += f"""
            <tr>
              <td>{escape(str(issue.get("captured_for_date") or "—"))}</td>
              <td>{projectName}</td>
              <td>{projectIdentifierHtml}</td>
              <td class="mono"><a class="issue-link" href="{escape(issueUrl)}" target="_blank" rel="noreferrer">{issueId}</a></td>
              <td>{escape(str(issue.get("subject") or "—"))}</td>
              <td>{escape(str(issue.get("tracker_name") or "—"))}</td>
              <td>{escape(str(issue.get("status_name") or "—"))}</td>
              <td class="mono"><a class="issue-link" href="{escape(parentIssueUrl)}" target="_blank" rel="noreferrer">{parentIssueId}</a></td>
              <td>{escape(str(issue.get("parent_issue_subject") or "—"))}</td>
              <td>{escape(str(issue.get("parent_project_name") or "—"))}</td>
              <td>{parentProjectIdentifierHtml}</td>
            </tr>
            """
    else:
        rowsHtml = """
            <tr>
              <td colspan="11" class="empty-cell">По последним срезам такие задачи не найдены.</td>
            </tr>
        """

    warningHtml = ""
    if errorCount:
        warningHtml = f'<p class="warning">Не удалось проверить {errorCount} родительских задач в Redmine, поэтому список может быть неполным.</p>'

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Странные задачи</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <link rel="preconnect" href="https://fonts.googleapis.com">
  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
  <link href="https://fonts.googleapis.com/css2?family=Golos+Text:wght@400;500;600;700;800&display=swap" rel="stylesheet">
  <style>
    :root {{
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue: #375d77;
      --yellow: #ffc600;
      --cyan: #52cee6;
      --orange: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }}
    main {{
      max-width: 1600px;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }}
    .topbar {{
      display: flex;
      justify-content: space-between;
      align-items: center;
      gap: 24px;
      margin-bottom: 18px;
    }}
    .brand img {{
      width: 220px;
      height: auto;
      display: block;
    }}
    .actions {{
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      justify-content: flex-end;
    }}
    .button {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 42px;
      padding: 10px 16px;
      border-radius: 6px;
      text-decoration: none;
      font-weight: 700;
      box-shadow: var(--shadow-soft);
    }}
    .button-home {{ background: var(--blue); color: #fff; }}
    .button-projects {{ background: var(--yellow); color: #16324a; }}
    h1 {{
      margin: 0 0 12px;
      font-size: clamp(1.85rem, 4vw, 2.65rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}
    .meta {{
      margin: 0 0 18px;
      color: var(--muted);
      line-height: 1.6;
    }}
    .warning {{
      margin: 0 0 18px;
      color: #b44d00;
      font-weight: 600;
    }}
    .table-wrap {{
      border: 1px solid var(--line);
      border-radius: 8px;
      overflow: auto;
      box-shadow: var(--shadow-soft);
    }}
    table {{
      width: 100%;
      border-collapse: separate;
      border-spacing: 0;
      background: var(--panel);
    }}
    th, td {{
      text-align: left;
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
      vertical-align: top;
    }}
    th {{
      position: sticky;
      top: 0;
      z-index: 2;
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.78rem;
      line-height: 1.15;
    }}
    tr:last-child td {{ border-bottom: 0; }}
    .mono {{
      font-family: Consolas, "Courier New", monospace;
      white-space: nowrap;
    }}
    .issue-link, .project-link {{
      color: var(--blue);
      text-decoration: none;
      border-bottom: 1px dashed currentColor;
      font-weight: 700;
    }}
    .issue-link:hover, .project-link:hover {{
      color: var(--orange);
      border-bottom-style: solid;
    }}
    .empty-cell {{
      color: var(--muted);
      text-align: center;
      padding: 24px 16px;
    }}
  </style>
</head>
<body>
  <main>
    <div class="topbar">
      <a class="brand" href="/"><img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ"></a>
      <div class="actions">
        <a class="button button-home" href="/">На главную</a>
        <a class="button button-projects" href="/#projects-table">Проекты</a>
      </div>
    </div>
    <h1>Странные задачи по последним срезам</h1>
    <p class="meta">Показываются задачи из последних срезов проектов, у которых в Redmine родительская задача относится к другому проекту. Проверено кандидатов: {checkedCount}. Найдено странных задач: {len(issues)}.</p>
    {warningHtml}
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Дата среза</th>
            <th>Проект</th>
            <th>Идентификатор</th>
            <th>ID задачи</th>
            <th>Тема задачи</th>
            <th>Трекер</th>
            <th>Статус</th>
            <th>ID родителя</th>
            <th>Тема родителя</th>
            <th>Проект родителя</th>
            <th>Идентификатор родителя</th>
          </tr>
        </thead>
        <tbody>
          {rowsHtml}
        </tbody>
      </table>
    </div>
  </main>
</body>
</html>"""


def buildPlanningProjectsPage() -> str:
    currentYear = datetime.now(UTC).year
    defaultYear1 = currentYear - 1
    defaultYear2 = currentYear
    defaultYear3 = currentYear + 1
    return """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Планирование проектов</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
    :root {
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }

    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }
    main {
      max-width: 1440px;
      margin: 0 auto;
      padding: 24px 20px 56px;
    }
    .page-head {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 20px;
      margin: 0 0 18px;
    }
    .brand {
      display: inline-flex;
      align-items: center;
      text-decoration: none;
    }
    .brand img {
      width: 220px;
      max-width: 100%;
      height: auto;
      display: block;
    }
    .head-actions {
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      justify-content: flex-end;
    }
    .head-actions a {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 42px;
      padding: 10px 14px;
      border-radius: 6px;
      text-decoration: none;
      font-weight: 700;
      box-shadow: var(--shadow-soft);
    }
    .head-actions a.home-link {
      background: var(--yellow-109);
      color: #16324a;
    }
    .head-actions a.redmine-link {
      background: var(--blue-302);
      color: #ffffff;
    }
    h1 {
      margin: 0 0 10px;
      font-size: clamp(2.15rem, 4.9vw, 3.6rem);
      line-height: 0.98;
      letter-spacing: -0.04em;
      font-weight: 400;
    }
    .lead {
      margin: 0 0 20px;
      color: var(--muted);
      line-height: 1.6;
    }
    .panel {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 20px;
      box-shadow: var(--shadow-soft);
      margin: 0 0 18px;
    }
    .panel h2 {
      margin: 0 0 12px;
      font-size: 1.1rem;
    }
    .form-grid {
      display: grid;
      gap: 16px 18px;
    }
    .form-row {
      display: grid;
      grid-template-columns: repeat(5, minmax(130px, 1fr));
      gap: 14px 16px;
      align-items: end;
    }
    .form-panels {
      display: grid;
      grid-template-columns: minmax(0, 1fr) minmax(280px, 34%);
      gap: 18px;
      align-items: start;
    }
    .planning-left-stack {
      display: grid;
      gap: 14px;
    }
    .planning-metrics-strip {
      display: grid;
      grid-template-columns:
        minmax(104px, 0.68fr)
        minmax(117px, 0.77fr)
        minmax(180px, 1fr)
        auto;
      gap: 12px 14px;
      align-items: end;
    }
    #planningFormTitle.is-create {
      color: var(--blue-302);
    }
    #planningFormTitle.is-edit {
      color: var(--cyan-310);
    }
    .subpanel {
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #f8fbfd;
      padding: 16px;
    }
    .subpanel-title {
      margin: 0 0 12px;
      font-size: 0.96rem;
      font-weight: 700;
      color: #426179;
    }
    .yearly-hours-title {
      color: var(--text);
      font-size: 0.95rem;
    }
    .subpanel-note {
      margin: 0 0 12px;
      color: var(--muted);
      font-size: 0.92rem;
      line-height: 1.45;
    }
    .yearly-development-field {
      margin: 0 0 14px;
    }
    .years-grid {
      display: grid;
      grid-template-columns: minmax(90px, 110px) minmax(0, 1fr);
      gap: 12px 14px;
      align-items: end;
    }
    .links-grid {
      display: grid;
      gap: 14px;
    }
    .field {
      display: flex;
      flex-direction: column;
      gap: 6px;
    }
    .field label {
      font-weight: 700;
      font-size: 0.95rem;
    }
    .field input,
    .field textarea {
      width: 100%;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 10px 12px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }
    .field textarea {
      resize: vertical;
      min-height: 88px;
    }
    input[type="number"]::-webkit-outer-spin-button,
    input[type="number"]::-webkit-inner-spin-button {
      -webkit-appearance: none;
      margin: 0;
    }
    input[type="number"] {
      -moz-appearance: textfield;
    }
    .actions {
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      margin-top: 18px;
    }
    button {
      border: 0;
      border-radius: 6px;
      padding: 10px 16px;
      font: inherit;
      font-weight: 700;
      cursor: pointer;
      box-shadow: var(--shadow-soft);
    }
    #savePlanningProjectButton {
      background: var(--blue-302);
      color: #ffffff;
    }
    #savePlanningProjectButton.is-create {
      background: var(--blue-302);
      color: #ffffff;
    }
    #savePlanningProjectButton.is-edit {
      background: var(--cyan-310);
      color: #16324a;
    }
    #resetPlanningProjectFormButton {
      background: #eef2f5;
      color: var(--text);
      border: 1px solid var(--line);
      box-shadow: none;
    }
    .status {
      min-height: 22px;
      margin-top: 14px;
      color: var(--muted);
    }
    .table-meta {
      display: flex;
      justify-content: space-between;
      gap: 12px;
      align-items: center;
      flex-wrap: wrap;
      margin: 0 0 12px;
      color: var(--muted);
    }
    .checkbox-field {
      display: inline-flex;
      align-items: center;
      gap: 8px;
      min-height: 42px;
      font-weight: 600;
      color: var(--text);
    }
    .planning-metrics-strip .checkbox-field {
      align-self: end;
      min-height: 44px;
      padding-bottom: 10px;
      white-space: nowrap;
    }
    .links-grid .checkbox-field {
      min-height: 0;
      padding: 0;
      white-space: nowrap;
    }
    .table-action-button {
      background: #eef2f5;
      color: var(--text);
      border: 1px solid var(--line);
      box-shadow: none;
    }
    .checkbox-field input {
      width: 16px;
      height: 16px;
      margin: 0;
    }
    .table-wrap {
      overflow: auto;
      border: 1px solid var(--line);
      border-radius: 8px;
      max-height: min(68vh, 980px);
      background: #ffffff;
    }
    table {
      width: 100%;
      min-width: 2600px;
      border-collapse: collapse;
      background: #ffffff;
    }
    th, td {
      padding: 11px 12px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: top;
    }
    .planning-projects-table th {
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.78rem;
      line-height: 1.2;
    }
    .planning-projects-table thead tr:first-child th {
      position: sticky;
      top: 0;
      z-index: 3;
      cursor: pointer;
    }
    .planning-projects-table thead tr:first-child th.no-sort {
      cursor: default;
    }
    .planning-projects-table thead tr.filter-row th {
      position: sticky;
      top: 42px;
      z-index: 2;
      padding: 8px 10px;
      background: #f8fbfd;
      text-transform: none;
      font-size: 0.78rem;
      font-weight: 600;
    }
    .planning-filter-input,
    .planning-filter-select {
      width: 100%;
      min-width: 0;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 6px 8px;
      font: inherit;
      font-size: 0.82rem;
      color: var(--text);
      background: #ffffff;
      box-sizing: border-box;
    }
    .planning-filter-input::placeholder {
      color: #96a7b7;
    }
    .sort-indicator {
      display: inline-block;
      margin-left: 6px;
      color: #7f93a6;
      font-size: 0.72rem;
      vertical-align: middle;
    }
    tr:last-child td { border-bottom: 0; }
    .mono { font-family: Consolas, "Courier New", monospace; }
    th.direction-col, td.direction-col { width: 12ch; min-width: 12ch; max-width: 12ch; white-space: nowrap; }
    th.closed-col, td.closed-col { width: 8ch; min-width: 8ch; max-width: 8ch; white-space: nowrap; text-align: center; }
    th.customer-col, td.customer-col { width: 180px; }
    th.project-name-col, td.project-name-col { width: 15ch; min-width: 15ch; max-width: 15ch; }
    th.identifier-col, td.identifier-col { width: 276px; min-width: 276px; max-width: 276px; }
    th.pm-col, td.pm-col { width: 150px; }
    th.start-date-col, td.start-date-col { width: 10ch; min-width: 10ch; max-width: 10ch; white-space: nowrap; }
    th.next-deadline-col, td.next-deadline-col { width: 15ch; min-width: 15ch; max-width: 15ch; white-space: nowrap; }
    th.end-date-col, td.end-date-col { width: 16ch; min-width: 16ch; max-width: 16ch; white-space: nowrap; }
    th.development-col, td.development-col { width: 190px; min-width: 190px; }
    th.year-col, td.year-col { width: 10ch; min-width: 10ch; max-width: 10ch; white-space: nowrap; }
    th.year-hours-col, td.year-hours-col { width: 18ch; min-width: 18ch; max-width: 18ch; white-space: nowrap; }
    th.baseline-col, td.baseline-col { width: 140px; }
    th.p-col, td.p-col { width: 10ch; min-width: 10ch; max-width: 10ch; }
    th.p2-col, td.p2-col { width: 18ch; min-width: 18ch; max-width: 18ch; }
    th.use-risk-plan-col, td.use-risk-plan-col { width: 14ch; min-width: 14ch; max-width: 14ch; white-space: nowrap; text-align: center; }
    th.doc-col, td.doc-col,
    th.bitrix-col, td.bitrix-col,
    th.comment-col, td.comment-col { width: 30ch; min-width: 30ch; max-width: 30ch; white-space: nowrap; }
    th.actions-col, td.actions-col { width: 160px; white-space: nowrap; }
    .link-cell a {
      color: var(--blue-302);
      text-decoration: none;
      border-bottom: 1px dashed currentColor;
      display: inline-block;
      max-width: 100%;
      overflow: hidden;
      text-overflow: ellipsis;
      white-space: nowrap;
    }
    .link-cell a:hover {
      color: var(--orange-1585);
      border-bottom-style: solid;
    }
    .row-actions {
      display: flex;
      gap: 6px;
      flex-wrap: nowrap;
    }
    .row-actions button {
      width: 32px;
      height: 32px;
      padding: 0;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      font-size: 0.92rem;
      border-radius: 8px;
    }
    .row-actions button svg {
      width: 16px;
      height: 16px;
      display: block;
    }
    .row-actions .edit-button {
      background: var(--cyan-310);
      color: #16324a;
    }
    .row-actions .copy-button {
      background: #eef2f5;
      color: var(--blue-302);
      border: 1px solid var(--line);
      box-shadow: none;
    }
    .row-actions .delete-button {
      background: #eef2f5;
      color: #d54343;
      border: 1px solid #f0c8c8;
      box-shadow: none;
    }
    .planning-projects-table tbody tr.question-flag-row td:not(.actions-col) {
      color: #c13b3b;
      font-weight: 700;
    }
    .planning-projects-table tbody tr.question-flag-row .link-cell a {
      color: inherit;
      border-bottom-color: currentColor;
    }
    .empty-state {
      padding: 28px 20px;
      color: var(--muted);
      text-align: center;
    }
    @media (max-width: 1100px) {
      .form-row { grid-template-columns: repeat(2, minmax(180px, 1fr)); }
      .planning-metrics-strip { grid-template-columns: repeat(2, minmax(150px, 1fr)); }
      .form-panels { grid-template-columns: 1fr; }
    }
    @media (max-width: 700px) {
      .page-head {
        flex-direction: column;
        align-items: flex-start;
      }
      .head-actions {
        justify-content: flex-start;
      }
      .form-row { grid-template-columns: 1fr; }
      .planning-metrics-strip { grid-template-columns: 1fr; }
      .years-grid { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <main>
    <div class="page-head">
      <a class="brand" href="/" aria-label="На главную">
        <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
      </a>
    </div>

    <h1>Планирование проектов</h1>
    <p class="lead">Инициализация проектов, критерии успешности, связь с контрактами</p>

    <section class="panel">
      <div class="table-meta">
        <h2 style="margin:0;">Таблица планирования</h2>
        <div style="display:flex; gap:12px; align-items:center; flex-wrap:wrap; justify-content:flex-end;">
          <span id="planningProjectsCount">Загрузка...</span>
          <button type="button" id="resetPlanningProjectsFiltersButton" class="table-action-button">Сбросить фильтры</button>
          <button type="button" id="resetPlanningProjectsSortingButton" class="table-action-button">Сбросить сортировку</button>
          <button type="button" id="exportPlanningProjectsButton">Выгрузить в Excel</button>
        </div>
      </div>
      <div class="table-wrap">
        <table class="planning-projects-table">
          <thead>
            <tr>
              <th class="actions-col no-sort">Действия</th>
              <th class="direction-col" data-sort-key="direction">Направление<span class="sort-indicator"></span></th>
              <th class="closed-col" data-sort-key="is_closed">&#1047;&#1072;&#1082;&#1088;&#1099;&#1090;<span class="sort-indicator"></span></th>
              <th class="customer-col" data-sort-key="customer">Заказчик<span class="sort-indicator"></span></th>
              <th class="project-name-col" data-sort-key="project_name">Название проекта<span class="sort-indicator"></span></th>
              <th class="identifier-col" data-sort-key="redmine_identifier">Идентификатор в Redmine<span class="sort-indicator"></span></th>
              <th class="pm-col" data-sort-key="pm_name">ПМ<span class="sort-indicator"></span></th>
              <th class="start-date-col" data-sort-key="start_date">Дата старта<span class="sort-indicator"></span></th>
              <th class="next-deadline-col" data-sort-key="next_deadline">Следующий дедлайн<span class="sort-indicator"></span></th>
              <th class="end-date-col" data-sort-key="end_date">Дата окончания<span class="sort-indicator"></span></th>
              <th class="development-col" data-sort-key="development_hours">Часы разработки с багами<span class="sort-indicator"></span></th>
              <th class="year-col" data-sort-key="year_1">Год 1<span class="sort-indicator"></span></th>
              <th class="year-hours-col" data-sort-key="hours_1">Часы по году 1<span class="sort-indicator"></span></th>
              <th class="year-col" data-sort-key="year_2">Год 2<span class="sort-indicator"></span></th>
              <th class="year-hours-col" data-sort-key="hours_2">Часы по году 2<span class="sort-indicator"></span></th>
              <th class="year-col" data-sort-key="year_3">Год 3<span class="sort-indicator"></span></th>
              <th class="year-hours-col" data-sort-key="hours_3">Часы по году 3<span class="sort-indicator"></span></th>
              <th class="baseline-col" data-sort-key="baseline_estimate_hours">Базовая оценка<span class="sort-indicator"></span></th>
              <th class="p-col" data-sort-key="p1">P1 (факт / база), %<span class="sort-indicator"></span></th>
              <th class="p2-col" data-sort-key="p2">P2 (факт с багами / факт), %<span class="sort-indicator"></span></th>
              <th class="use-risk-plan-col" data-sort-key="use_risk_plan">Использовать План с рисками<span class="sort-indicator"></span></th>
              <th class="doc-col" data-sort-key="estimate_doc_url">Док с оценкой<span class="sort-indicator"></span></th>
              <th class="bitrix-col" data-sort-key="bitrix_url">Bitrix<span class="sort-indicator"></span></th>
              <th class="comment-col" data-sort-key="comment_text">Комментарий<span class="sort-indicator"></span></th>
            </tr>
            <tr class="filter-row">
              <th class="actions-col no-sort"></th>
              <th class="direction-col"><input class="planning-filter-input" data-filter-key="direction" type="text" placeholder="Фильтр"></th>
              <th class="closed-col">
                <select class="planning-filter-select" data-filter-key="is_closed">
                  <option value="">Все</option>
                  <option value="true">Да</option>
                  <option value="false">Нет</option>
                </select>
              </th>
              <th class="customer-col"><input class="planning-filter-input" data-filter-key="customer" type="text" placeholder="Фильтр"></th>
              <th class="project-name-col"><input class="planning-filter-input" data-filter-key="project_name" type="text" placeholder="Фильтр"></th>
              <th class="identifier-col"><input class="planning-filter-input" data-filter-key="redmine_identifier" type="text" placeholder="Фильтр"></th>
              <th class="pm-col"><input class="planning-filter-input" data-filter-key="pm_name" type="text" placeholder="Фильтр"></th>
              <th class="start-date-col"><input class="planning-filter-input" data-filter-key="start_date" type="text" placeholder="Фильтр"></th>
              <th class="next-deadline-col"><input class="planning-filter-input" data-filter-key="next_deadline" type="text" placeholder="Фильтр"></th>
              <th class="end-date-col"><input class="planning-filter-input" data-filter-key="end_date" type="text" placeholder="Фильтр"></th>
              <th class="development-col"><input class="planning-filter-input" data-filter-key="development_hours" type="text" placeholder="Фильтр"></th>
              <th class="year-col"><input class="planning-filter-input" data-filter-key="year_1" type="text" placeholder="Фильтр"></th>
              <th class="year-hours-col"><input class="planning-filter-input" data-filter-key="hours_1" type="text" placeholder="Фильтр"></th>
              <th class="year-col"><input class="planning-filter-input" data-filter-key="year_2" type="text" placeholder="Фильтр"></th>
              <th class="year-hours-col"><input class="planning-filter-input" data-filter-key="hours_2" type="text" placeholder="Фильтр"></th>
              <th class="year-col"><input class="planning-filter-input" data-filter-key="year_3" type="text" placeholder="Фильтр"></th>
              <th class="year-hours-col"><input class="planning-filter-input" data-filter-key="hours_3" type="text" placeholder="Фильтр"></th>
              <th class="baseline-col"><input class="planning-filter-input" data-filter-key="baseline_estimate_hours" type="text" placeholder="Фильтр"></th>
              <th class="p-col"><input class="planning-filter-input" data-filter-key="p1" type="text" placeholder="Фильтр"></th>
              <th class="p2-col"><input class="planning-filter-input" data-filter-key="p2" type="text" placeholder="Фильтр"></th>
              <th class="use-risk-plan-col">
                <select class="planning-filter-select" data-filter-key="use_risk_plan">
                  <option value="">Все</option>
                  <option value="true">Да</option>
                  <option value="false">Нет</option>
                </select>
              </th>
              <th class="doc-col"><input class="planning-filter-input" data-filter-key="estimate_doc_url" type="text" placeholder="Фильтр"></th>
              <th class="bitrix-col"><input class="planning-filter-input" data-filter-key="bitrix_url" type="text" placeholder="Фильтр"></th>
              <th class="comment-col"><input class="planning-filter-input" data-filter-key="comment_text" type="text" placeholder="Фильтр"></th>
            </tr>
          </thead>
          <tbody id="planningProjectsTableBody">
            <tr><td colspan="24" class="empty-state">Загружаем записи...</td></tr>
          </tbody>
        </table>
      </div>
    </section>

    <section class="panel">
      <h2 id="planningFormTitle" class="is-create">Новая запись</h2>
      <form id="planningProjectForm">
        <input type="hidden" id="planningProjectId">
        <div class="form-grid">
          <div class="form-row">
            <div class="field">
              <label for="planningProjectDirection">Направление</label>
              <input id="planningProjectDirection" type="text">
            </div>
            <div class="field">
              <label for="planningProjectCustomer">Заказчик</label>
              <input id="planningProjectCustomer" type="text">
            </div>
            <div class="field">
              <label for="planningProjectName">Название проекта</label>
              <input id="planningProjectName" type="text" required>
            </div>
            <label class="checkbox-field" for="planningProjectClosed">
              <input id="planningProjectClosed" type="checkbox">
              <span>&#1047;&#1072;&#1082;&#1088;&#1099;&#1090;</span>
            </label>
          </div>
          <div class="form-row">
            <div class="field">
              <label for="planningProjectIdentifier">Идентификатор в Redmine</label>
              <input id="planningProjectIdentifier" type="text">
            </div>
            <div class="field">
              <label for="planningProjectPm">ПМ</label>
              <input id="planningProjectPm" type="text">
            </div>
            <div class="field">
              <label for="planningProjectStartDate">Дата старта</label>
              <input id="planningProjectStartDate" type="date">
            </div>
            <div class="field">
              <label for="planningProjectNextDeadline">Следующий дедлайн</label>
              <input id="planningProjectNextDeadline" type="date">
            </div>
            <div class="field">
              <label for="planningProjectEndDate">Дата окончания</label>
              <input id="planningProjectEndDate" type="date">
            </div>
          </div>
          <div class="form-panels">
            <div class="planning-left-stack">
              <div class="planning-metrics-strip">
                <div class="field">
                  <label for="planningProjectBaselineEstimate">Базовая оценка</label>
                  <input id="planningProjectBaselineEstimate" type="number" step="0.1" inputmode="decimal">
                </div>
                <div class="field">
                  <label for="planningProjectP1">P1 (факт / база), %</label>
                  <input id="planningProjectP1" type="number" step="0.1" inputmode="decimal">
                </div>
                <div class="field">
                  <label for="planningProjectP2">P2 (факт с багами / факт), %</label>
                  <input id="planningProjectP2" type="number" step="0.1" inputmode="decimal">
                </div>
                <label class="checkbox-field" for="planningProjectUseRiskPlan">
                  <input id="planningProjectUseRiskPlan" type="checkbox">
                  <span>Использовать План с рисками</span>
                </label>
              </div>
              <section class="subpanel">
                <h3 class="subpanel-title">Ссылки и комментарии</h3>
                <div class="links-grid">
                  <div class="field">
                    <label for="planningProjectEstimateDoc">Док с оценкой</label>
                    <input id="planningProjectEstimateDoc" type="url" placeholder="https://">
                  </div>
                <div class="field">
                  <label for="planningProjectBitrix">Bitrix</label>
                  <input id="planningProjectBitrix" type="url" placeholder="https://">
                </div>
                <label class="checkbox-field" for="planningProjectQuestionFlag">
                  <input id="planningProjectQuestionFlag" type="checkbox">
                  <span>Есть вопросы</span>
                </label>
                <div class="field">
                  <label for="planningProjectComment">Комментарий</label>
                  <textarea id="planningProjectComment"></textarea>
                </div>
                </div>
              </section>
            </div>
            <section class="subpanel">
              <div class="field yearly-development-field">
                <label for="planningProjectDevelopmentHours">Часы разработки с багами</label>
                <input id="planningProjectDevelopmentHours" type="number" step="0.1" inputmode="decimal">
              </div>
              <h3 class="subpanel-title yearly-hours-title">Часы по разработке с багами на год</h3>
              <p class="subpanel-note">Если часы по годам не заполнены, то подразумевается, что все затраты ложатся в год = max (год старта, окончания договора, текущий год).</p>
              <div class="years-grid">
                <div class="field">
                  <label for="planningProjectYear1">Год 1</label>
                  <input id="planningProjectYear1" type="number" step="1" inputmode="numeric" value="__DEFAULT_YEAR_1__">
                </div>
                <div class="field">
                  <label for="planningProjectHours1">Часы по году 1</label>
                  <input id="planningProjectHours1" type="number" step="0.1" inputmode="decimal">
                </div>
                <div class="field">
                  <label for="planningProjectYear2">Год 2</label>
                  <input id="planningProjectYear2" type="number" step="1" inputmode="numeric" value="__DEFAULT_YEAR_2__">
                </div>
                <div class="field">
                  <label for="planningProjectHours2">Часы по году 2</label>
                  <input id="planningProjectHours2" type="number" step="0.1" inputmode="decimal">
                </div>
                <div class="field">
                  <label for="planningProjectYear3">Год 3</label>
                  <input id="planningProjectYear3" type="number" step="1" inputmode="numeric" value="__DEFAULT_YEAR_3__">
                </div>
                <div class="field">
                  <label for="planningProjectHours3">Часы по году 3</label>
                  <input id="planningProjectHours3" type="number" step="0.1" inputmode="decimal">
                </div>
              </div>
            </section>
          </div>
        </div>
        <div class="actions">
          <button type="submit" id="savePlanningProjectButton" class="is-create">Создать</button>
          <button type="button" id="resetPlanningProjectFormButton">Очистить форму</button>
        </div>
      </form>
      <div class="status" id="planningProjectsStatus"></div>
    </section>
  </main>

  <script>
    const planningProjectsTableBody = document.getElementById("planningProjectsTableBody");
    const planningProjectsCount = document.getElementById("planningProjectsCount");
    const planningProjectsStatus = document.getElementById("planningProjectsStatus");
    const exportPlanningProjectsButton = document.getElementById("exportPlanningProjectsButton");
    const resetPlanningProjectsFiltersButton = document.getElementById("resetPlanningProjectsFiltersButton");
    const resetPlanningProjectsSortingButton = document.getElementById("resetPlanningProjectsSortingButton");
    const planningProjectForm = document.getElementById("planningProjectForm");
    const planningFormTitle = document.getElementById("planningFormTitle");
    const planningProjectId = document.getElementById("planningProjectId");
    const planningProjectDirection = document.getElementById("planningProjectDirection");
    const planningProjectClosed = document.getElementById("planningProjectClosed");
    const planningProjectName = document.getElementById("planningProjectName");
    const planningProjectIdentifier = document.getElementById("planningProjectIdentifier");
    const planningProjectPm = document.getElementById("planningProjectPm");
    const planningProjectCustomer = document.getElementById("planningProjectCustomer");
    const planningProjectStartDate = document.getElementById("planningProjectStartDate");
    const planningProjectNextDeadline = document.getElementById("planningProjectNextDeadline");
    const planningProjectEndDate = document.getElementById("planningProjectEndDate");
    const planningProjectDevelopmentHours = document.getElementById("planningProjectDevelopmentHours");
    const planningProjectQuestionFlag = document.getElementById("planningProjectQuestionFlag");
    const planningProjectBaselineEstimate = document.getElementById("planningProjectBaselineEstimate");
    const planningProjectP1 = document.getElementById("planningProjectP1");
    const planningProjectP2 = document.getElementById("planningProjectP2");
    const planningProjectUseRiskPlan = document.getElementById("planningProjectUseRiskPlan");
    const planningProjectYear1 = document.getElementById("planningProjectYear1");
    const planningProjectHours1 = document.getElementById("planningProjectHours1");
    const planningProjectYear2 = document.getElementById("planningProjectYear2");
    const planningProjectHours2 = document.getElementById("planningProjectHours2");
    const planningProjectYear3 = document.getElementById("planningProjectYear3");
    const planningProjectHours3 = document.getElementById("planningProjectHours3");
    const planningProjectEstimateDoc = document.getElementById("planningProjectEstimateDoc");
    const planningProjectBitrix = document.getElementById("planningProjectBitrix");
    const planningProjectComment = document.getElementById("planningProjectComment");
    const resetPlanningProjectFormButton = document.getElementById("resetPlanningProjectFormButton");
    const savePlanningProjectButton = document.getElementById("savePlanningProjectButton");
    const planningProjectFormSection = planningProjectForm ? planningProjectForm.closest(".panel") : null;
    const planningProjectsTable = document.querySelector(".planning-projects-table");
    const planningColumnFilterInputs = Array.from(document.querySelectorAll(".planning-filter-input, .planning-filter-select"));
    let currentPlanningProjects = [];
    let filteredPlanningProjects = [];
    let planningProjectsColumnFilterTimer = null;
    let planningProjectsSortState = { key: "", direction: "asc" };
    let planningProjectsColumnFilters = {};

    function escapeHtml(value) {
      return String(value ?? "").replace(/[&<>"']/g, (char) => {
        if (char === "&") return "&amp;";
        if (char === "<") return "&lt;";
        if (char === ">") return "&gt;";
        if (char === '"') return "&quot;";
        return "&#39;";
      });
    }

    function formatOptionalDate(value) {
      return value ? String(value) : "—";
    }

    function formatOptionalNumber(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      const parsed = Number(value);
      if (!Number.isFinite(parsed)) {
        return "—";
      }
      return parsed.toLocaleString("ru-RU", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
    }

    function formatOptionalInteger(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      const parsed = Number(value);
      if (!Number.isFinite(parsed)) {
        return "—";
      }
      return Math.round(parsed).toLocaleString("ru-RU", { maximumFractionDigits: 0 });
    }

    function formatPlanningYearCell(yearValue, hoursValue) {
      if (hoursValue === null || hoursValue === undefined || hoursValue === "") {
        return "—";
      }
      return formatOptionalInteger(yearValue);
    }

    function normalizePlanningFilterValue(value) {
      return String(value ?? "").trim().toLowerCase();
    }

    function getPlanningProjectFieldValue(project, key) {
      if (key === "is_closed") {
        return project?.is_closed ? "true" : "false";
      }
      if (key === "use_risk_plan") {
        return project?.use_risk_plan ? "true" : "false";
      }
      if (["year_1", "year_2", "year_3"].includes(key)) {
        const hoursKey = `hours_${key.slice(-1)}`;
        return project?.[hoursKey] === null || project?.[hoursKey] === undefined || project?.[hoursKey] === ""
          ? ""
          : String(project?.[key] ?? "");
      }
      const value = project?.[key];
      return value === null || value === undefined ? "" : String(value);
    }

    function applyPlanningProjectsColumnFilters(projects) {
      return projects.filter((project) => {
        return Object.entries(planningProjectsColumnFilters).every(([key, rawValue]) => {
          const filterValue = normalizePlanningFilterValue(rawValue);
          if (!filterValue) {
            return true;
          }
          if (key === "is_closed") {
            return getPlanningProjectFieldValue(project, key) === filterValue;
          }
          return normalizePlanningFilterValue(getPlanningProjectFieldValue(project, key)).includes(filterValue);
        });
      });
    }

    function comparePlanningProjectValues(leftValue, rightValue) {
      const leftNumber = Number(leftValue);
      const rightNumber = Number(rightValue);
      const bothNumbers = leftValue !== "" && rightValue !== "" && Number.isFinite(leftNumber) && Number.isFinite(rightNumber);
      if (bothNumbers) {
        return leftNumber - rightNumber;
      }
      return String(leftValue).localeCompare(String(rightValue), "ru", { numeric: true, sensitivity: "base" });
    }

    function sortPlanningProjects(projects) {
      if (!planningProjectsSortState.key) {
        return [...projects];
      }
      const directionFactor = planningProjectsSortState.direction === "desc" ? -1 : 1;
      return [...projects].sort((leftProject, rightProject) => {
        const leftValue = getPlanningProjectFieldValue(leftProject, planningProjectsSortState.key);
        const rightValue = getPlanningProjectFieldValue(rightProject, planningProjectsSortState.key);
        const comparison = comparePlanningProjectValues(leftValue, rightValue);
        if (comparison !== 0) {
          return comparison * directionFactor;
        }
        return comparePlanningProjectValues(
          getPlanningProjectFieldValue(leftProject, "project_name"),
          getPlanningProjectFieldValue(rightProject, "project_name"),
        );
      });
    }

    function updatePlanningProjectsSortIndicators() {
      if (!planningProjectsTable) {
        return;
      }
      planningProjectsTable.querySelectorAll("thead tr:first-child th[data-sort-key]").forEach((headerCell) => {
        const indicator = headerCell.querySelector(".sort-indicator");
        if (!(indicator instanceof HTMLElement)) {
          return;
        }
        const sortKey = String(headerCell.dataset.sortKey || "");
        if (!sortKey || planningProjectsSortState.key !== sortKey) {
          indicator.textContent = "";
          return;
        }
        indicator.textContent = planningProjectsSortState.direction === "desc" ? "▼" : "▲";
      });
    }

    function refreshPlanningProjectsTable() {
      filteredPlanningProjects = sortPlanningProjects(applyPlanningProjectsColumnFilters(currentPlanningProjects));
      renderPlanningProjects(filteredPlanningProjects);
      updatePlanningProjectsSortIndicators();
    }

    function resetPlanningProjectsColumnFilters() {
      planningColumnFilterInputs.forEach((input) => {
        input.value = "";
      });
      planningProjectsColumnFilters = {};
      refreshPlanningProjectsTable();
    }

    function resetPlanningProjectsSorting() {
      planningProjectsSortState = { key: "", direction: "asc" };
      refreshPlanningProjectsTable();
    }

    function truncateDisplay(value, maxLength = 30) {
      const text = String(value ?? "").trim();
      if (!text) {
        return "—";
      }
      return text.length > maxLength ? `${escapeHtml(text.slice(0, maxLength))} ...` : escapeHtml(text);
    }

    function buildOptionalLink(url) {
      if (!url) {
        return "—";
      }
      const safeUrl = escapeHtml(url);
      return `<a href="${safeUrl}" target="_blank" rel="noreferrer" title="${safeUrl}">${truncateDisplay(url)}</a>`;
    }

    function setPlanningProjectsStatus(message) {
      if (planningProjectsStatus) {
        planningProjectsStatus.textContent = message || "";
      }
    }

    function getPlanningProjectsQueryState() {
      const params = new URLSearchParams(window.location.search);
      const planningProjectId = String(params.get("planning_project_id") || "").trim();
      const redmineIdentifier = String(params.get("redmine_identifier") || "").trim();
      const projectName = String(params.get("project_name") || "").trim();
      return {
        planningProjectId,
        redmineIdentifier,
        projectName,
      };
    }

    function clearPlanningProjectsQueryState() {
      const url = new URL(window.location.href);
      let changed = false;
      ["planning_project_id", "redmine_identifier", "project_name", "open_mode"].forEach((key) => {
        if (url.searchParams.has(key)) {
          url.searchParams.delete(key);
          changed = true;
        }
      });
      if (!changed) {
        return;
      }
      const nextUrl = `${url.pathname}${url.searchParams.toString() ? `?${url.searchParams.toString()}` : ""}${url.hash || ""}`;
      window.history.replaceState({}, "", nextUrl);
    }

    function getPlanningColumnFilterInput(key) {
      return planningColumnFilterInputs.find((input) => String(input.dataset.filterKey || "") === key) || null;
    }

    function setPlanningColumnFilter(key, value) {
      planningProjectsColumnFilters[key] = String(value ?? "");
      const filterInput = getPlanningColumnFilterInput(key);
      if (filterInput) {
        filterInput.value = String(value ?? "");
      }
    }

    function setPlanningProjectFormMode(mode, title = "") {
      const isEdit = mode === "edit";
      planningFormTitle.textContent = title || (isEdit ? "Редактирование записи" : "Новая запись");
      planningFormTitle.classList.toggle("is-edit", isEdit);
      planningFormTitle.classList.toggle("is-create", !isEdit);
      savePlanningProjectButton.textContent = isEdit ? "Сохранить" : "Создать";
      savePlanningProjectButton.classList.toggle("is-edit", isEdit);
      savePlanningProjectButton.classList.toggle("is-create", !isEdit);
    }

    function resetPlanningProjectForm() {
      planningProjectId.value = "";
      planningProjectForm.reset();
      planningProjectQuestionFlag.checked = false;
      planningProjectUseRiskPlan.checked = false;
      setPlanningProjectFormMode("create");
      setPlanningProjectsStatus("");
    }

    function scrollPlanningProjectFormIntoView() {
      if (planningProjectFormSection instanceof HTMLElement) {
        planningProjectFormSection.scrollIntoView({ behavior: "smooth", block: "start" });
      }
    }

    function fillPlanningProjectForm(project, options = {}) {
      const preserveId = options.preserveId !== false;
      planningProjectId.value = preserveId ? (project.id ?? "") : "";
      planningProjectDirection.value = project.direction ?? "";
      planningProjectClosed.checked = Boolean(project.is_closed);
      planningProjectName.value = project.project_name ?? "";
      planningProjectIdentifier.value = project.redmine_identifier ?? "";
      planningProjectPm.value = project.pm_name ?? "";
      planningProjectCustomer.value = project.customer ?? "";
      planningProjectStartDate.value = project.start_date ?? "";
      planningProjectNextDeadline.value = project.next_deadline ?? "";
      planningProjectEndDate.value = project.end_date ?? "";
      planningProjectDevelopmentHours.value = project.development_hours ?? "";
      planningProjectQuestionFlag.checked = Boolean(project.question_flag);
      planningProjectYear1.value = project.year_1 ?? "";
      planningProjectHours1.value = project.hours_1 ?? "";
      planningProjectYear2.value = project.year_2 ?? "";
      planningProjectHours2.value = project.hours_2 ?? "";
      planningProjectYear3.value = project.year_3 ?? "";
      planningProjectHours3.value = project.hours_3 ?? "";
      planningProjectBaselineEstimate.value = project.baseline_estimate_hours ?? "";
      planningProjectP1.value = project.p1 ?? "";
      planningProjectP2.value = project.p2 ?? "";
      planningProjectUseRiskPlan.checked = Boolean(project.use_risk_plan);
      planningProjectEstimateDoc.value = project.estimate_doc_url ?? "";
      planningProjectBitrix.value = project.bitrix_url ?? "";
      planningProjectComment.value = project.comment_text ?? "";
      setPlanningProjectFormMode(preserveId ? "edit" : "create");
      setPlanningProjectsStatus(preserveId ? "Запись загружена в форму для редактирования." : "Поля заполнены из существующей записи. Можно сохранить как новую.");
      scrollPlanningProjectFormIntoView();
    }

    function applyPlanningProjectPrefill(projects) {
      const queryState = getPlanningProjectsQueryState();
      if (queryState.planningProjectId) {
        const matchedById = projects.find((project) => String(project?.id ?? "") === queryState.planningProjectId);
        if (matchedById) {
          fillPlanningProjectForm(matchedById);
          setPlanningProjectsStatus(`Открыто редактирование записи проекта "${matchedById.project_name}".`);
          clearPlanningProjectsQueryState();
          return;
        }
      }

      if (!queryState.redmineIdentifier) {
        return;
      }

      const matchedProjects = projects.filter((project) => String(project?.redmine_identifier ?? "").trim() === queryState.redmineIdentifier);
      if (matchedProjects.length === 1) {
        fillPlanningProjectForm(matchedProjects[0]);
        setPlanningProjectsStatus(`Открыто редактирование записи для проекта с идентификатором ${queryState.redmineIdentifier}.`);
        setPlanningColumnFilter("redmine_identifier", "");
        refreshPlanningProjectsTable();
        clearPlanningProjectsQueryState();
        return;
      }

      if (matchedProjects.length > 1) {
        setPlanningColumnFilter("redmine_identifier", queryState.redmineIdentifier);
        refreshPlanningProjectsTable();
        setPlanningProjectsStatus(`Найдено несколько записей по идентификатору ${queryState.redmineIdentifier}. Оставили фильтр на таблице.`);
        clearPlanningProjectsQueryState();
        return;
      }

      resetPlanningProjectForm();
      planningProjectIdentifier.value = queryState.redmineIdentifier;
      if (queryState.projectName) {
        planningProjectName.value = queryState.projectName;
      }
      setPlanningProjectFormMode("create");
      setPlanningProjectsStatus(`Запись не найдена. Подготовлена новая форма для проекта с идентификатором ${queryState.redmineIdentifier}.`);
      scrollPlanningProjectFormIntoView();
      clearPlanningProjectsQueryState();
    }

    function renderPlanningProjects(projects) {
      const totalProjects = Number(window.__planningProjectsTotal || currentPlanningProjects.length || 0);
      planningProjectsCount.textContent = `Показано: ${projects.length} из ${currentPlanningProjects.length || 0} (в выборке ${totalProjects}, лимит 100)`;
      if (!projects.length) {
        planningProjectsTableBody.innerHTML = '<tr><td colspan="24" class="empty-state">Пока нет ни одной записи.</td></tr>';
        return;
      }

      planningProjectsTableBody.innerHTML = projects.map((project) => `
        <tr class="${project.question_flag ? "question-flag-row" : ""}">
          <td class="actions-col">
            <div class="row-actions">
              <button type="button" class="edit-button" data-action="edit" data-id="${project.id}" title="Изменить" aria-label="Изменить">
                <svg viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 20h9"/><path d="M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4 12.5-12.5z"/></svg>
              </button>
              <button type="button" class="copy-button" data-action="copy" data-id="${project.id}" title="Копировать" aria-label="Копировать">
                <svg viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="9" width="13" height="13" rx="2"/><path d="M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1"/></svg>
              </button>
              <button type="button" class="delete-button" data-action="delete" data-id="${project.id}" title="Удалить" aria-label="Удалить">
                <svg viewBox="0 0 24 24" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 6h18"/><path d="M8 6V4h8v2"/><path d="M19 6l-1 14H6L5 6"/><path d="M10 11v6"/><path d="M14 11v6"/></svg>
              </button>
            </div>
          </td>
          <td class="direction-col">${escapeHtml(project.direction ?? "—")}</td>
          <td class="closed-col">${project.is_closed ? "Да" : ""}</td>
          <td class="customer-col">${escapeHtml(project.customer ?? "—")}</td>
          <td class="project-name-col">${escapeHtml(project.project_name ?? "—")}</td>
          <td class="identifier-col mono">${escapeHtml(project.redmine_identifier ?? "—")}</td>
          <td class="pm-col">${escapeHtml(project.pm_name ?? "—")}</td>
          <td class="start-date-col">${formatOptionalDate(project.start_date)}</td>
          <td class="next-deadline-col">${formatOptionalDate(project.next_deadline)}</td>
          <td class="end-date-col">${formatOptionalDate(project.end_date)}</td>
          <td class="development-col">${formatOptionalNumber(project.development_hours)}</td>
          <td class="year-col">${formatPlanningYearCell(project.year_1, project.hours_1)}</td>
          <td class="year-hours-col">${formatOptionalNumber(project.hours_1)}</td>
          <td class="year-col">${formatPlanningYearCell(project.year_2, project.hours_2)}</td>
          <td class="year-hours-col">${formatOptionalNumber(project.hours_2)}</td>
          <td class="year-col">${formatPlanningYearCell(project.year_3, project.hours_3)}</td>
          <td class="year-hours-col">${formatOptionalNumber(project.hours_3)}</td>
          <td class="baseline-col">${formatOptionalNumber(project.baseline_estimate_hours)}</td>
          <td class="p-col">${formatOptionalNumber(project.p1)}</td>
          <td class="p2-col">${formatOptionalNumber(project.p2)}</td>
          <td class="use-risk-plan-col">${project.use_risk_plan ? "Да" : "Нет"}</td>
          <td class="doc-col link-cell">${buildOptionalLink(project.estimate_doc_url)}</td>
          <td class="bitrix-col link-cell">${buildOptionalLink(project.bitrix_url)}</td>
          <td class="comment-col" title="${escapeHtml(project.comment_text ?? "")}">${truncateDisplay(project.comment_text)}</td>
        </tr>
      `).join("");
    }

    async function loadPlanningProjects() {
      planningProjectsTableBody.innerHTML = '<tr><td colspan="24" class="empty-state">Загружаем записи...</td></tr>';
      const params = new URLSearchParams();
      params.set("include_closed", "true");
      params.set("limit", "100");
      const response = await fetch(`/api/planning-projects?${params.toString()}`);
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.detail || "Не удалось загрузить планирование проектов.");
      }
      const projects = payload.projects || [];
      currentPlanningProjects = projects;
      window.__planningProjectsTotal = Number(payload.total || projects.length || 0);
      refreshPlanningProjectsTable();
      applyPlanningProjectPrefill(projects);
      return projects;
    }
    function collectPlanningProjectPayload() {
      return {
        direction: planningProjectDirection.value.trim(),
        project_name: planningProjectName.value.trim(),
        redmine_identifier: planningProjectIdentifier.value.trim(),
        pm_name: planningProjectPm.value.trim(),
        customer: planningProjectCustomer.value.trim(),
        start_date: planningProjectStartDate.value || null,
        next_deadline: planningProjectNextDeadline.value || null,
        end_date: planningProjectEndDate.value || null,
        development_hours: planningProjectDevelopmentHours.value === "" ? null : Number(planningProjectDevelopmentHours.value),
        year_1: planningProjectYear1.value === "" ? null : Number(planningProjectYear1.value),
        hours_1: planningProjectHours1.value === "" ? null : Number(planningProjectHours1.value),
        year_2: planningProjectYear2.value === "" ? null : Number(planningProjectYear2.value),
        hours_2: planningProjectHours2.value === "" ? null : Number(planningProjectHours2.value),
        year_3: planningProjectYear3.value === "" ? null : Number(planningProjectYear3.value),
        hours_3: planningProjectHours3.value === "" ? null : Number(planningProjectHours3.value),
        baseline_estimate_hours: planningProjectBaselineEstimate.value === "" ? null : Number(planningProjectBaselineEstimate.value),
        p1: planningProjectP1.value === "" ? null : Number(planningProjectP1.value),
        p2: planningProjectP2.value === "" ? null : Number(planningProjectP2.value),
        use_risk_plan: Boolean(planningProjectUseRiskPlan.checked),
        estimate_doc_url: planningProjectEstimateDoc.value.trim(),
        bitrix_url: planningProjectBitrix.value.trim(),
        comment_text: planningProjectComment.value.trim(),
        question_flag: Boolean(planningProjectQuestionFlag.checked),
        is_closed: Boolean(planningProjectClosed.checked),
      };
    }

    planningProjectForm.addEventListener("submit", async (event) => {
      event.preventDefault();
      const projectId = planningProjectId.value.trim();
      const method = projectId ? "PUT" : "POST";
      const url = projectId ? `/api/planning-projects/${encodeURIComponent(projectId)}` : "/api/planning-projects";
      setPlanningProjectsStatus(projectId ? "Сохраняем изменения..." : "Создаем запись...");

      try {
        const response = await fetch(url, {
          method,
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(collectPlanningProjectPayload()),
        });
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось сохранить запись.");
        }
        const savedProject = payload.project || null;
        await loadPlanningProjects();
        if (savedProject) {
          fillPlanningProjectForm(savedProject);
        }
        setPlanningProjectsStatus(projectId ? "Изменения сохранены." : "Запись создана.");
      } catch (error) {
        setPlanningProjectsStatus(error instanceof Error ? error.message : "Ошибка сохранения.");
      }
    });

    resetPlanningProjectFormButton.addEventListener("click", () => {
      resetPlanningProjectForm();
    });

    planningProjectsTableBody.addEventListener("click", async (event) => {
      const triggerButton = event.target instanceof Element ? event.target.closest("button[data-action][data-id]") : null;
      if (!(triggerButton instanceof HTMLButtonElement)) {
        return;
      }
      const action = triggerButton.dataset.action;
      const projectId = triggerButton.dataset.id;
      if (!action || !projectId) {
        return;
      }

      try {
        const currentProject = currentPlanningProjects.find((item) => String(item.id) === String(projectId));
        if (!currentProject) {
          throw new Error("Запись не найдена.");
        }

        if (action === "edit") {
          fillPlanningProjectForm(currentProject);
          return;
        }

        if (action === "copy") {
          fillPlanningProjectForm(currentProject, { preserveId: false });
          return;
        }

        if (action === "delete") {
          if (!window.confirm(`Удалить запись по проекту "${currentProject.project_name}"?`)) {
            return;
          }
          setPlanningProjectsStatus("Удаляем запись...");
          const deleteResponse = await fetch(`/api/planning-projects/${encodeURIComponent(projectId)}`, { method: "DELETE" });
          const deletePayload = await deleteResponse.json();
          if (!deleteResponse.ok) {
            throw new Error(deletePayload.detail || "Не удалось удалить запись.");
          }
          await loadPlanningProjects();
          if (planningProjectId.value === String(projectId)) {
            resetPlanningProjectForm();
          }
          setPlanningProjectsStatus("Запись удалена.");
        }
      } catch (error) {
        setPlanningProjectsStatus(error instanceof Error ? error.message : "Ошибка обработки записи.");
      }
    });

    planningColumnFilterInputs.forEach((input) => {
      const key = String(input.dataset.filterKey || "");
      if (key) {
        planningProjectsColumnFilters[key] = String(input.value || "");
      }
      input.addEventListener("input", () => {
        const currentKey = String(input.dataset.filterKey || "");
        if (!currentKey) {
          return;
        }
        planningProjectsColumnFilters[currentKey] = String(input.value || "");
        if (planningProjectsColumnFilterTimer) {
          window.clearTimeout(planningProjectsColumnFilterTimer);
        }
        planningProjectsColumnFilterTimer = window.setTimeout(() => {
          refreshPlanningProjectsTable();
        }, 150);
      });
      input.addEventListener("change", () => {
        const currentKey = String(input.dataset.filterKey || "");
        if (!currentKey) {
          return;
        }
        planningProjectsColumnFilters[currentKey] = String(input.value || "");
        refreshPlanningProjectsTable();
      });
    });

    planningProjectsTable?.querySelector("thead tr:first-child")?.addEventListener("click", (event) => {
      const headerCell = event.target instanceof HTMLElement ? event.target.closest("th[data-sort-key]") : null;
      if (!(headerCell instanceof HTMLElement)) {
        return;
      }
      const sortKey = String(headerCell.dataset.sortKey || "");
      if (!sortKey) {
        return;
      }
      if (planningProjectsSortState.key === sortKey) {
        planningProjectsSortState.direction = planningProjectsSortState.direction === "asc" ? "desc" : "asc";
      } else {
        planningProjectsSortState = { key: sortKey, direction: "asc" };
      }
      refreshPlanningProjectsTable();
    });

    loadPlanningProjects().catch((error) => {
      planningProjectsCount.textContent = "Ошибка";
      planningProjectsTableBody.innerHTML = '<tr><td colspan="24" class="empty-state">Не удалось загрузить записи.</td></tr>';
      setPlanningProjectsStatus(error instanceof Error ? error.message : "Не удалось загрузить планирование проектов.");
    });

    exportPlanningProjectsButton?.addEventListener("click", () => {
      const params = new URLSearchParams();
      params.set("include_closed", "true");
      const query = params.toString();
      window.location.href = `/api/planning-projects/export.csv${query ? `?${query}` : ""}`;
    });

    resetPlanningProjectsFiltersButton?.addEventListener("click", () => {
      resetPlanningProjectsColumnFilters();
      setPlanningProjectsStatus("");
    });

    resetPlanningProjectsSortingButton?.addEventListener("click", () => {
      resetPlanningProjectsSorting();
      setPlanningProjectsStatus("");
    });
  </script>
</body>
</html>""".replace("__DEFAULT_YEAR_1__", str(defaultYear1)).replace("__DEFAULT_YEAR_2__", str(defaultYear2)).replace("__DEFAULT_YEAR_3__", str(defaultYear3))


def buildIndexPage(user: dict[str, object] | None = None) -> str:
    return PAGE_HTML.replace("__INDEX_QUICK_LINKS__", _buildIndexQuickLinks(user))


@app.get("/", response_class=HTMLResponse)
def getIndexPage(request: Request) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()
    currentUser = getattr(request.state, "current_user", None) or _getCurrentUser(request)
    return _renderHtmlPage(buildIndexPage(currentUser))


def readRoot() -> HTMLResponse:
    return _renderHtmlPage(buildIndexPage(None))


@app.get("/Bitrix", response_class=HTMLResponse)
def readBitrixPage() -> HTMLResponse:
    return _renderHtmlPage(
        BITRIX_PAGE_HTML.replace("__BITRIX_CREDENTIAL_DEBUG__", buildBitrixCredentialDebugHtml())
    )


def buildBitrixCrmSnapshotPage(entityType: str, pageTitle: str, apiBasePath: str, bitrixPath: str) -> str:
    isInvoicePage = entityType == "invoice"
    captureButtonLabel = "Получить срез по счетам" if isInvoicePage else "Получить срез по лидам"
    entityLabel = "счета" if isInvoicePage else "лиды"
    extraToolbarButtons = (
        '<a class="button" href="/Bitrix/invoices/summary">Сводный отчет по счетам</a>'
        '<button class="button" id="exportButton" type="button">Экспорт в Excel</button>'
        if isInvoicePage
        else '<a class="button" href="/Bitrix/leads/compare">Сравнить срезы лидов</a>'
    )
    baseColumnGroups = """
            <col class="crm-col-id">
            <col class="crm-col-deal">
            <col class="crm-col-title">
            <col class="crm-col-amount">
            <col class="crm-col-vat-flag">
            <col class="crm-col-amount-without-vat">
            <col class="crm-col-status">
            <col class="crm-col-responsible">
            <col class="crm-col-company">
""" if isInvoicePage else """
            <col class="crm-col-id">
            <col class="crm-col-title">
            <col class="crm-col-status">
            <col class="crm-col-responsible">
            <col class="crm-col-amount">
            <col class="crm-col-company">
"""
    baseHeaderCells = """
              <th>ID<br><input data-filter="item_id"></th>
              <th>Сделка<br><input data-filter="deal_id"></th>
              <th>Название<br><input data-filter="title"></th>
              <th class="amount-header">Сумма<br><input data-filter="opportunity"></th>
              <th>Сумма с НДС?<br><input data-filter="amount_includes_vat"></th>
              <th class="amount-header">Сумма без НДС<br><input data-filter="amount_without_vat"></th>
              <th>Статус<br><select data-filter="status_name"><option value=""></option></select></th>
              <th>Ответственный<br><select data-filter="assigned_by_name"><option value=""></option></select></th>
              <th>Компания<br><input data-filter="company_name"></th>
""" if isInvoicePage else """
              <th>ID<br><input data-filter="item_id"></th>
              <th>Название<br><input data-filter="title"></th>
              <th>Статус<br><select data-filter="status_name"><option value=""></option></select></th>
              <th>Ответственный<br><select data-filter="assigned_by_name"><option value=""></option></select></th>
              <th class="amount-header">Сумма<br><input data-filter="opportunity"></th>
              <th>Компания<br><input data-filter="company_name"></th>
"""
    baseRowCells = """
          <td class="mono"><a href="https://sms-it.bitrix24.ru/crm/${bitrixPath}/details/${encodeURIComponent(item.item_id ?? "")}/" target="_blank" rel="noreferrer">${formatValue(item.item_id)}</a></td>
          <td class="mono">${formatDealLink(item.deal_id, item.deal_title)}</td>
          <td>${formatValue(item.title)}</td>
          <td class="mono amount-cell">${formatIntegerAmount(item.opportunity)}</td>
          <td>${formatValue(item.amount_includes_vat)}</td>
          <td class="mono amount-cell">${formatIntegerAmount(item.amount_without_vat)}</td>
          <td>${formatValue(item.status_name || item.status_id)}</td>
          <td>${formatValue(item.assigned_by_name || item.assigned_by_id)}</td>
          <td>${formatValue(item.company_name || item.company_id)}</td>
""" if isInvoicePage else """
          <td class="mono"><a href="https://sms-it.bitrix24.ru/crm/${bitrixPath}/details/${encodeURIComponent(item.item_id ?? "")}/" target="_blank" rel="noreferrer">${formatValue(item.item_id)}</a></td>
          <td>${formatValue(item.title)}</td>
          <td>${formatValue(item.status_name || item.status_id)}</td>
          <td>${formatValue(item.assigned_by_name || item.assigned_by_id)}</td>
          <td class="mono amount-cell">${formatIntegerAmount(item.opportunity)}</td>
          <td>${formatValue(item.company_name || item.company_id)}</td>
"""
    extraColumnGroups = """
            <col class="crm-col-pipeline">
            <col class="crm-col-stage-group">
            <col class="crm-col-begin-date">
            <col class="crm-col-date">
            <col class="crm-col-product">
            <col class="crm-col-product">
            <col class="crm-col-product">
            <col class="crm-col-product">
""" if isInvoicePage else ""
    extraHeaderCells = """
              <th>Воронка/стадия/счет<br><select data-filter="pipeline_stage_invoice"><option value=""></option></select></th>
              <th>Стадия<br><select data-filter="invoice_stage"><option value=""></option></select></th>
              <th>Дата выставления<br><input data-filter="begin_date"></th>
              <th>Срок оплаты<br><input data-filter="close_date"></th>
              <th>КОТ ПРОДУКТЫ<br><select data-filter="kot_products"><option value=""></option></select></th>
              <th>Продукты<br><select data-filter="products"><option value=""></option></select></th>
              <th>Продукты (энергетика)<br><select data-filter="energy_products"><option value=""></option></select></th>
              <th>Продукт (для отчета)<br><select data-filter="product"><option value=""></option></select></th>
""" if isInvoicePage else ""
    extraRowCells = """
          <td>${formatValue(item.pipeline_stage_invoice)}</td>
          <td>${formatValue(item.invoice_stage)}</td>
          <td class="mono">${formatValue(item.begin_date)}</td>
          <td class="mono">${formatValue(item.close_date)}</td>
          <td>${formatValue(item.kot_products)}</td>
          <td>${formatValue(item.products)}</td>
          <td>${formatValue(item.energy_products)}</td>
          <td>${formatValue(item.product)}</td>
""" if isInvoicePage else ""
    emptyColspan = "19" if isInvoicePage else "8"
    tableClass = "crm-table crm-table-invoice" if isInvoicePage else "crm-table crm-table-standard"
    return """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>__PAGE_TITLE__</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
    :root {
      color-scheme: light;
      --ink: #16324a;
      --muted: #64798d;
      --paper: #ffffff;
      --line: #d9e5eb;
      --yellow: #ffc600;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      color: var(--ink);
      background: var(--paper);
    }
    main { max-width: 1280px; margin: 0 auto; padding: 28px 18px 52px; }
    .brand {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 220px;
      height: 72px;
      margin-bottom: 14px;
      text-decoration: none;
    }
    .brand img {
      width: 100%;
      height: auto;
      display: block;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      flex-wrap: wrap;
      padding: 24px;
      border: 1px solid var(--line);
      border-radius: 22px;
      background: #ffffff;
      box-shadow: 0 14px 34px rgba(16, 41, 61, 0.08);
    }
    h1 { margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }
    p { color: var(--muted); line-height: 1.6; margin: 0 0 24px; }
    .button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 44px;
      padding: 0 16px;
      border: 1px solid var(--line);
      border-radius: 12px;
      background: #e6ebef;
      color: var(--ink);
      font: inherit;
      font-weight: 700;
      text-decoration: none;
      cursor: pointer;
    }
    .panel { margin-top: 18px; padding: 20px; border: 1px solid var(--line); border-radius: 18px; background: #ffffff; }
    .toolbar { display: flex; align-items: end; gap: 12px; flex-wrap: wrap; }
    label { display: grid; gap: 6px; color: var(--muted); font-weight: 600; }
    input, select {
      min-height: 42px;
      border: 1px solid var(--line);
      border-radius: 10px;
      padding: 0 10px;
      font: inherit;
      background: #ffffff;
      color: var(--ink);
    }
    .status { margin: 14px 0; color: var(--muted); }
    .status.is-error { color: #b63d00; }
    .table-wrap { width: 100%; max-width: 100%; overflow-x: auto; overflow-y: visible; position: relative; border: 1px solid var(--line); border-radius: 14px; background: #ffffff; }
    table { width: var(--crm-table-width, 170ch); min-width: var(--crm-table-width, 170ch); max-width: var(--crm-table-width, 170ch); border-collapse: collapse; font-size: 0.92rem; table-layout: fixed; }
    .crm-table-standard { --crm-table-width: 170ch; }
    .crm-table-invoice { --crm-table-width: 448ch; }
    .crm-col-id { width: 8ch; }
    .crm-col-title { width: 50ch; }
    .crm-col-status { width: 20ch; }
    .crm-col-responsible { width: 20ch; }
    .crm-col-amount { width: 12ch; }
    .crm-col-vat-flag { width: 14ch; }
    .crm-col-amount-without-vat { width: 16ch; }
    .crm-col-company { width: 24ch; }
    .crm-col-deal { width: 50ch; }
    .crm-col-pipeline { width: 48ch; }
    .crm-col-stage-group { width: 20ch; }
    .crm-col-begin-date { width: 20ch; }
    .crm-col-date { width: 14ch; }
    .crm-col-product { width: 24ch; }
    .crm-col-datetime { width: 18ch; }
    th, td { padding: 10px 12px; border-bottom: 1px solid rgba(16, 41, 61, 0.08); text-align: left; vertical-align: top; overflow-wrap: anywhere; }
    th:first-child, td:first-child { padding-left: 6px; padding-right: 6px; }
    thead { position: sticky; top: 0; z-index: 20; }
    th { background: #f3f7fa; box-shadow: 0 1px 0 rgba(16, 41, 61, 0.12); }
    th input, th select { width: 100%; min-width: 0; margin-top: 6px; padding: 7px 8px; }
    th input[data-filter="item_id"] { padding-left: 4px; padding-right: 4px; }
    .mono { font-family: "Cascadia Mono", Consolas, monospace; font-variant-numeric: tabular-nums; }
    .amount-cell, .amount-header { text-align: right; }
    .pager { display: flex; gap: 12px; flex-wrap: wrap; margin-top: 16px; }
    .viewport-sticky-table-header { position: fixed; top: 0; z-index: 1000; display: none; overflow: hidden; pointer-events: none; border: 1px solid var(--line); border-bottom: 0; border-radius: 0 0 14px 14px; background: #ffffff; box-shadow: 0 14px 26px rgba(16, 41, 61, 0.12); }
    .viewport-sticky-table-header table { margin: 0; border-collapse: collapse; table-layout: fixed; font-size: 0.92rem; }
__BITRIX_TOP_NAV_CSS__
  </style>
</head>
<body>
  <main>
    <a class="brand" href="/" aria-label="На главную">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <header>
      <div>
        <h1>__PAGE_TITLE__</h1>
        <p>Сохраненные срезы Bitrix: дата среза, фильтры по заголовкам и постраничный вывод.</p>
      </div>
__BITRIX_TOP_NAV__
    </header>
    <section class="panel">
      <div class="toolbar">
        <label>Дата среза
          <select id="snapshotDateSelect"></select>
        </label>
        <label>Размер страницы
          <input id="pageSizeInput" type="number" min="1" max="5000" value="1000">
        </label>
        <button class="button" id="reloadButton" type="button">Показать</button>
        <button class="button" id="captureSnapshotButton" type="button">__CAPTURE_BUTTON_LABEL__</button>
        <button class="button" id="resetFiltersButton" type="button">Сбросить фильтры</button>
        __EXTRA_TOOLBAR_BUTTONS__
      </div>
      <div class="status" id="statusBox">Загружаю срез...</div>
      <div class="table-wrap">
        <table class="__TABLE_CLASS__">
          <colgroup>
__BASE_COLUMN_GROUPS__
__EXTRA_COLUMN_GROUPS__            <col class="crm-col-datetime">
            <col class="crm-col-datetime">
          </colgroup>
          <thead>
            <tr>
__BASE_HEADER_CELLS__
__EXTRA_HEADER_CELLS__
              <th>Создан<br><input data-filter="created_time"></th>
              <th>Обновлен<br><input data-filter="updated_time"></th>
            </tr>
          </thead>
          <tbody id="tableBody"></tbody>
        </table>
      </div>
      <div class="pager">
        <button class="button" id="prevPageButton" type="button">Назад</button>
        <button class="button" id="nextPageButton" type="button">Вперед</button>
      </div>
    </section>
  </main>
  <script>
    const apiBasePath = "__API_BASE_PATH__";
    const exportPath = "__API_BASE_PATH__/export";
    const bitrixPath = "__BITRIX_PATH__";
    const entityKey = "__ENTITY_KEY__";
    const entityLabel = "__ENTITY_LABEL__";
    const dateSelect = document.getElementById("snapshotDateSelect");
    const captureButton = document.getElementById("captureSnapshotButton");
    const exportButton = document.getElementById("exportButton");
    const pageSizeInput = document.getElementById("pageSizeInput");
    const statusBox = document.getElementById("statusBox");
    const tableBody = document.getElementById("tableBody");
    const prevPageButton = document.getElementById("prevPageButton");
    const nextPageButton = document.getElementById("nextPageButton");
    const filterInputs = Array.from(document.querySelectorAll("[data-filter]"));
    const dropdownFilterInputs = Array.from(document.querySelectorAll("select[data-filter]"));
    let currentPage = 1;
    let totalCount = 0;

    function setupViewportStickyTableHeader(wrapperSelector, tableSelector) {
      const wrapper = document.querySelector(wrapperSelector);
      const table = wrapper?.querySelector(tableSelector);
      const thead = table?.querySelector("thead");
      if (!(wrapper instanceof HTMLElement) || !(table instanceof HTMLTableElement) || !(thead instanceof HTMLTableSectionElement)) {
        return;
      }
      const stickyWrap = document.createElement("div");
      stickyWrap.className = "viewport-sticky-table-header";
      const stickyTable = table.cloneNode(false);
      const colgroup = table.querySelector("colgroup");
      if (colgroup) {
        stickyTable.appendChild(colgroup.cloneNode(true));
      }
      stickyTable.appendChild(thead.cloneNode(true));
      stickyWrap.appendChild(stickyTable);
      document.body.appendChild(stickyWrap);

      function syncStickyHeader() {
        const wrapperRect = wrapper.getBoundingClientRect();
        const tableRect = table.getBoundingClientRect();
        const headerHeight = Math.ceil(thead.getBoundingClientRect().height || 1);
        const viewportWidth = window.innerWidth || document.documentElement.clientWidth;
        const shouldShow = wrapperRect.top < 0 && wrapperRect.bottom > headerHeight && tableRect.bottom > headerHeight;
        stickyWrap.style.display = shouldShow ? "block" : "none";
        if (!shouldShow) {
          return;
        }
        const left = Math.max(wrapperRect.left, 0);
        const right = Math.min(wrapperRect.right, viewportWidth);
        const width = Math.max(0, right - left);
        stickyWrap.style.left = `${left}px`;
        stickyWrap.style.width = `${width}px`;
        stickyWrap.style.height = `${headerHeight}px`;
        stickyTable.style.width = `${table.offsetWidth}px`;
        stickyTable.style.minWidth = `${table.offsetWidth}px`;
        stickyTable.style.transform = `translateX(${-wrapper.scrollLeft}px)`;
      }

      wrapper.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("resize", syncStickyHeader);
      syncStickyHeader();
    }

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }
    function formatValue(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      return escapeHtml(value);
    }
    function formatIntegerAmount(value) {
      const numericValue = Number(value);
      if (!Number.isFinite(numericValue)) {
        return formatValue(value);
      }
      return escapeHtml(Math.round(numericValue).toLocaleString("ru-RU"));
    }
    function formatDealLink(dealId, dealTitle = "") {
      if (dealId === null || dealId === undefined || dealId === "") {
        return "—";
      }
      return `<a href="https://sms-it.bitrix24.ru/crm/deal/details/${encodeURIComponent(dealId)}/" target="_blank" rel="noreferrer">${formatValue(dealTitle || dealId)}</a>`;
    }
    function setStatus(message, isError = false) {
      statusBox.textContent = message;
      statusBox.classList.toggle("is-error", Boolean(isError));
    }
    function syncDates(dates, selectedDate = "") {
      const items = Array.isArray(dates) ? dates : [];
      dateSelect.innerHTML = ['<option value="">Последний срез</option>']
        .concat(items.map((dateValue) => `<option value="${escapeHtml(dateValue)}">${escapeHtml(dateValue)}</option>`))
        .join("");
      dateSelect.value = selectedDate || "";
    }
    function syncFilterOptions(optionsByField = {}) {
      dropdownFilterInputs.forEach((select) => {
        const key = select.dataset.filter;
        const previousValue = select.value;
        const values = Array.isArray(optionsByField[key]) ? optionsByField[key] : [];
        select.innerHTML = ['<option value=""></option>']
          .concat(values.map((value) => `<option value="${escapeHtml(value)}">${escapeHtml(value)}</option>`))
          .join("");
        select.value = values.includes(previousValue) ? previousValue : "";
      });
    }
    async function fetchWithTimeout(url, options = {}, timeoutMs = 180000) {
      const controller = new AbortController();
      const timeoutId = window.setTimeout(() => controller.abort(), timeoutMs);
      try {
        return await fetch(url, { ...options, signal: controller.signal });
      } finally {
        window.clearTimeout(timeoutId);
      }
    }
    function buildParams() {
      const params = new URLSearchParams();
      params.set("page", String(currentPage));
      params.set("page_size", String(pageSizeInput.value || "1000"));
      if (dateSelect.value) {
        params.set("captured_for_date", dateSelect.value);
      }
      filterInputs.forEach((input) => {
        const value = String(input.value || "").trim();
        if (value) {
          params.set(input.dataset.filter, value);
        }
      });
      return params;
    }
    function buildExportParams() {
      const params = buildParams();
      params.delete("page");
      params.delete("page_size");
      return params;
    }
    function renderRows(items) {
      if (!Array.isArray(items) || !items.length) {
        tableBody.innerHTML = '<tr><td colspan="__EMPTY_COLSPAN__">Строки не найдены.</td></tr>';
        return;
      }
      tableBody.innerHTML = items.map((item) => `
        <tr>
__BASE_ROW_CELLS__
__EXTRA_ROW_CELLS__
          <td class="mono">${formatValue(item.created_time)}</td>
          <td class="mono">${formatValue(item.updated_time)}</td>
        </tr>
      `).join("");
    }
    async function loadItems() {
      setStatus("Загружаю срез...");
      const response = await fetch(`${apiBasePath}/items?${buildParams().toString()}`);
      const payload = await response.json();
      if (!response.ok) {
        throw new Error(payload.detail || "Не удалось загрузить срез.");
      }
      totalCount = Number(payload.total_count || 0);
      syncDates(payload.available_dates || [], String(payload.snapshot_run?.captured_for_date || ""));
      syncFilterOptions(payload.filter_options || {});
      renderRows(payload.items || []);
      const pageSize = Number(payload.page_size || pageSizeInput.value || 1000);
      const fromRow = totalCount ? ((currentPage - 1) * pageSize + 1) : 0;
      const toRow = Math.min(totalCount, currentPage * pageSize);
      setStatus(`Срез: ${payload.snapshot_run?.captured_for_date || "нет"}. Показано ${fromRow}-${toRow} из ${totalCount}.`);
      prevPageButton.disabled = currentPage <= 1;
      nextPageButton.disabled = toRow >= totalCount;
    }
    async function safeLoadItems() {
      try {
        await loadItems();
      } catch (error) {
        setStatus(String(error.message || error), true);
      }
    }
    async function captureCurrentEntitySnapshot() {
      captureButton.disabled = true;
      setStatus(`Готовлю новый срез: ${entityLabel}...`);
      let captureSessionId = null;
      try {
        const startResponse = await fetch(`/api/bitrix/snapshots/capture/start?entities=${encodeURIComponent(entityKey)}`, { method: "POST" });
        const startPayload = await startResponse.json();
        captureSessionId = startPayload.session_id || null;
        if (!startResponse.ok) {
          throw new Error(startPayload.detail || "Не удалось начать получение среза.");
        }
        const entity = (startPayload.entities || [])[0] || { key: entityKey, label: entityLabel };
        let nextStart = 0;
        let done = false;
        let pagePayload = null;
        while (!done) {
          for (let attempt = 1; attempt <= 3; attempt += 1) {
            setStatus(`Начат пакет: ${entity.label}, позиция ${nextStart}, до 500 строк, попытка ${attempt}/3.`);
            try {
              const pageResponse = await fetchWithTimeout("/api/bitrix/snapshots/capture/page", {
                method: "POST",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                  session_id: startPayload.session_id,
                  entity: entity.key,
                  start: nextStart,
                  final_attempt: attempt >= 3,
                }),
              });
              pagePayload = await pageResponse.json();
              if (!pageResponse.ok) {
                throw new Error(pagePayload.detail || `Не удалось скачать ${entity.label}.`);
              }
              setStatus(`Завершен пакет: ${entity.label}, позиция ${nextStart}, получено ${pagePayload.page_count || 0}.`);
              break;
            } catch (error) {
              if (attempt >= 3) {
                throw error;
              }
              const retryMessage = error?.name === "AbortError" ? "таймаут Bitrix" : String(error.message || error);
              setStatus(`Скачиваю ${entity.label}: ${retryMessage}. Повторяю пакет с позиции ${nextStart}...`, true);
              await new Promise((resolve) => window.setTimeout(resolve, 1500));
            }
          }
          const total = Number(pagePayload.total || 0);
          const fetched = Number(pagePayload.fetched || 0);
          const remaining = Number(pagePayload.remaining || 0);
          const progressText = total ? `${fetched} из ${total}, осталось ${remaining}` : `${fetched} строк`;
          setStatus(`Скачиваю ${entity.label}: ${progressText}.`);
          done = Boolean(pagePayload.done);
          nextStart = pagePayload.next;
        }
        currentPage = 1;
        dateSelect.value = startPayload.captured_for_date || "";
        setStatus(`Срез сохранен: ${entity.label}, строк ${pagePayload?.fetched || 0}.`);
        await loadItems();
      } catch (error) {
        if (captureSessionId) {
          await fetch("/api/bitrix/snapshots/capture/abort", {
            method: "POST", headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ session_id: captureSessionId }),
          }).catch(() => {});
        }
        const message = error?.name === "AbortError"
          ? "Пакет Bitrix не ответил за 3 минуты. Последняя позиция на экране показывает сущность и место зависания."
          : String(error.message || error);
        setStatus(message, true);
      } finally {
        captureButton.disabled = false;
      }
    }
    captureButton?.addEventListener("click", captureCurrentEntitySnapshot);
    exportButton?.addEventListener("click", () => {
      window.location.href = `${exportPath}?${buildExportParams().toString()}`;
    });
    document.getElementById("reloadButton")?.addEventListener("click", () => {
      currentPage = 1;
      safeLoadItems();
    });
    document.getElementById("resetFiltersButton")?.addEventListener("click", () => {
      filterInputs.forEach((input) => { input.value = ""; });
      currentPage = 1;
      safeLoadItems();
    });
    filterInputs.forEach((input) => input.addEventListener("change", () => {
      currentPage = 1;
      safeLoadItems();
    }));
    dateSelect.addEventListener("change", () => {
      currentPage = 1;
      safeLoadItems();
    });
    pageSizeInput.addEventListener("change", () => {
      currentPage = 1;
      safeLoadItems();
    });
    prevPageButton.addEventListener("click", () => {
      currentPage = Math.max(1, currentPage - 1);
      safeLoadItems();
    });
    nextPageButton.addEventListener("click", () => {
      currentPage += 1;
      safeLoadItems();
    });
    setupViewportStickyTableHeader(".table-wrap", "table");
    safeLoadItems();
  </script>
</body>
</html>""".replace("__PAGE_TITLE__", pageTitle).replace("__API_BASE_PATH__", apiBasePath).replace("__BITRIX_PATH__", bitrixPath).replace("__ENTITY_KEY__", entityType).replace("__ENTITY_LABEL__", entityLabel).replace("__CAPTURE_BUTTON_LABEL__", captureButtonLabel).replace("__TABLE_CLASS__", tableClass).replace("__EXTRA_TOOLBAR_BUTTONS__", extraToolbarButtons).replace("__BASE_COLUMN_GROUPS__", baseColumnGroups).replace("__BASE_HEADER_CELLS__", baseHeaderCells).replace("__BASE_ROW_CELLS__", baseRowCells).replace("__EXTRA_COLUMN_GROUPS__", extraColumnGroups).replace("__EXTRA_HEADER_CELLS__", extraHeaderCells).replace("__EXTRA_ROW_CELLS__", extraRowCells).replace("__EMPTY_COLSPAN__", emptyColspan).replace("__BITRIX_TOP_NAV_CSS__", BITRIX_TOP_NAV_CSS).replace("__BITRIX_TOP_NAV__", BITRIX_TOP_NAV_HTML)


def buildBitrixInvoiceSummaryPage() -> str:
    return """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сводный отчет по счетам</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
    :root {
      color-scheme: light;
      --ink: #16324a;
      --muted: #64798d;
      --paper: #ffffff;
      --line: #d9e5eb;
      --accent: #ffc600;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      font-family: "Golos Text", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      color: var(--ink);
      background: var(--paper);
    }
    main { max-width: 1440px; min-height: 100vh; margin: 0 auto; padding: 28px 18px 18px; display: flex; flex-direction: column; }
    .brand {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      width: 220px;
      height: 72px;
      margin-bottom: 14px;
      text-decoration: none;
    }
    .brand img {
      width: 100%;
      height: auto;
      display: block;
    }
    header {
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 16px;
      flex-wrap: wrap;
      padding: 24px;
      border: 1px solid var(--line);
      border-radius: 22px;
      background: rgba(255, 255, 255, 0.92);
      box-shadow: 0 14px 34px rgba(16, 41, 61, 0.08);
    }
    h1 { margin: 18px 0 12px; font-size: clamp(1.85rem, 4vw, 2.65rem); line-height: 1.02; letter-spacing: -0.04em; font-weight: 400; }
    p { color: var(--muted); line-height: 1.6; margin: 0 0 24px; }
    .button {
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 44px;
      padding: 0 16px;
      border: 1px solid var(--line);
      border-radius: 12px;
      background: #e6ebef;
      color: var(--ink);
      font: inherit;
      font-weight: 700;
      text-decoration: none;
      cursor: pointer;
    }
    .button-primary { background: var(--accent); border-color: rgba(16, 41, 61, 0.18); }
    .panel { margin-top: 18px; padding: 20px; border: 1px solid var(--line); border-radius: 18px; background: #ffffff; flex: 1 1 auto; min-height: 0; display: flex; flex-direction: column; }
    .toolbar { display: flex; align-items: end; gap: 12px; flex-wrap: wrap; }
    .filter-stack { display: flex; align-items: flex-start; gap: 18px; flex-wrap: wrap; }
    .filter-card {
      display: grid;
      gap: 12px;
      padding: 0;
      border: 0;
      background: transparent;
    }
    .filter-row { display: flex; align-items: end; gap: 12px; flex-wrap: wrap; }
    .filter-settings { width: min(500px, 100%); }
    .filter-row label { flex: 1 1 140px; min-width: 0; }
    .filter-row .filter-date-field { flex-basis: 174px; }
    .filter-row input, .filter-row select { width: 100%; min-width: 0; }
    .filter-stage-actions { display: grid; grid-template-columns: minmax(0, 1fr) auto; align-items: end; gap: 12px; width: min(540px, 100%); }
    .filter-pipeline { grid-template-columns: minmax(0, 1fr); }
    .filter-actions { align-self: flex-end; display: flex; flex-direction: column; align-items: stretch; gap: 12px; }
    @media (max-width: 420px) {
      .filter-stage-actions { grid-template-columns: minmax(0, 1fr); }
    }
    label { display: grid; gap: 6px; color: var(--muted); font-weight: 600; }
    input, select {
      min-height: 42px;
      border: 1px solid var(--line);
      border-radius: 10px;
      padding: 0 10px;
      font: inherit;
      background: #ffffff;
      color: var(--ink);
    }
    .filter-pipeline select { width: 100%; min-width: 0; min-height: 90px; padding: 8px 10px; }
    .status { margin: 14px 0; color: var(--muted); }
    .status.is-error { color: #b63d00; }
    .table-wrap { width: 100%; max-width: 100%; overflow-x: auto; overflow-y: visible; position: relative; border: 1px solid var(--line); border-radius: 14px; background: #ffffff; }
    table { width: max(100%, 231ch); min-width: 231ch; border-collapse: collapse; table-layout: fixed; font-size: 0.92rem; }
    col.hierarchy-col { width: 36ch; }
    col.month-col, col.total-col { width: 15ch; }
    th, td { padding: 10px 12px; border-bottom: 1px solid rgba(16, 41, 61, 0.08); text-align: left; vertical-align: top; overflow-wrap: anywhere; }
    thead { position: sticky; top: 0; z-index: 20; }
    th { background: #f3f7fa; box-shadow: 0 1px 0 rgba(16, 41, 61, 0.12); }
    th:first-child, td:first-child {
      position: sticky;
      left: 0;
      z-index: 7;
      background: #ffffff;
      box-shadow: 1px 0 0 rgba(16, 41, 61, 0.12);
    }
    th:first-child { z-index: 12; background: #f3f7fa; }
    .amount-cell, .amount-header { text-align: right; font-variant-numeric: tabular-nums; }
    .mono { font-family: "Cascadia Mono", Consolas, monospace; }
    .summary-cell-moved-from { background: #fff8c9; }
    .summary-cell-moved-to { background: #ffd92e; }
    .summary-cell-added { background: #52cee6; }
    .summary-cell-changed { background: #d9fbff; }
    .summary-cell-removed { background: #ffd6d6; }
    .previous-amount {
      display: block;
      color: #aeb8c2;
      font-weight: 400;
      text-decoration: line-through;
      text-decoration-thickness: 2px;
    }
    .highlight-legend {
      display: flex;
      gap: 10px;
      flex-wrap: wrap;
      margin: 10px 0 14px;
      color: var(--muted);
      font-size: 0.92rem;
    }
    .legend-item {
      display: inline-flex;
      align-items: center;
      gap: 7px;
    }
    .legend-swatch {
      width: 18px;
      height: 18px;
      border: 1px solid rgba(16, 41, 61, 0.14);
      border-radius: 5px;
    }
    .legend-swatch.moved-from { background: #fff8c9; }
    .legend-swatch.moved-to { background: #ffd92e; }
    .legend-swatch.added { background: #52cee6; }
    .legend-swatch.changed { background: #d9fbff; }
    .legend-swatch.removed { background: #ffd6d6; }
    .product-row td { font-weight: 800; }
    .deal-row td:first-child { padding-left: 42px; }
    .toggle-button {
      width: 26px;
      height: 26px;
      margin-right: 8px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #ffffff;
      color: var(--ink);
      font: inherit;
      font-weight: 900;
      cursor: pointer;
    }
    tfoot { position: sticky; bottom: 0; z-index: 20; }
    tfoot td { background: #ffffff; font-weight: 800; border-top: 2px solid rgba(16, 41, 61, 0.14); }
    tfoot td:first-child { background: #ffffff; z-index: 9; }
    .viewport-sticky-table-header { position: fixed; top: 0; z-index: 1000; display: none; overflow: hidden; pointer-events: none; border: 1px solid var(--line); border-bottom: 0; border-radius: 0 0 14px 14px; background: #ffffff; box-shadow: 0 14px 26px rgba(16, 41, 61, 0.12); }
    .viewport-sticky-table-header table { margin: 0; border-collapse: collapse; table-layout: fixed; font-size: 0.92rem; }
    .viewport-sticky-table-footer { position: fixed; bottom: 0; z-index: 1000; display: none; overflow: hidden; pointer-events: none; border: 1px solid var(--line); border-top: 2px solid rgba(16, 41, 61, 0.14); border-radius: 14px 14px 0 0; background: #ffffff; box-shadow: 0 -14px 26px rgba(16, 41, 61, 0.12); }
    .viewport-sticky-table-footer table { margin: 0; border-collapse: collapse; table-layout: fixed; font-size: 0.92rem; }
    .viewport-sticky-table-footer tfoot { position: static; }
    .nav { display: flex; gap: 12px; flex-wrap: wrap; margin-top: 16px; }
__BITRIX_TOP_NAV_CSS__
  </style>
</head>
<body>
  <main>
    <a class="brand" href="/" aria-label="На главную">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <header>
      <div>
        <h1>Сводный отчет по счетам</h1>
        <p>Суммирование счетов по продукту, сделке и месяцам выбранного года на основе последнего сохраненного среза счетов.</p>
      </div>
__BITRIX_TOP_NAV__
    </header>
    <section class="panel">
      <div class="filter-stack">
        <div class="filter-card filter-settings">
          <div class="filter-row">
            <label>Год
              <input id="summaryYearInput" type="number" min="2000" max="2100" step="1">
            </label>
            <label class="filter-date-field">Даты счетов
              <select id="summaryDateFieldSelect">
                <option value="begin_date">Дата выставления</option>
                <option value="close_date">Срок оплаты</option>
              </select>
            </label>
            <label>Что отображаем
              <select id="summaryAmountModeSelect">
                <option value="with_vat">Сумма с НДС</option>
                <option value="without_vat">Сумма без НДС</option>
              </select>
            </label>
          </div>
          <div class="filter-row">
            <label>Срез для отчета
              <select id="summaryReportSnapshotSelect"></select>
            </label>
            <label>Срез для сравнения
              <select id="summaryCompareSnapshotSelect"></select>
            </label>
          </div>
        </div>
        <div class="filter-stage-actions">
          <label class="filter-pipeline">Воронка/стадия/счет
            <select id="summaryPipelineStageSelect" multiple size="5"></select>
          </label>
          <div class="filter-actions">
            <button class="button button-primary" id="summaryReloadButton" type="button">Показать</button>
            <button class="button" id="summaryExportButton" type="button">Выгрузить в Excel</button>
          </div>
        </div>
      </div>
      <div class="status" id="summaryStatus">Загружаю сводный отчет...</div>
      <div class="highlight-legend" aria-label="Легенда подсветки">
        <span class="legend-item"><span class="legend-swatch moved-from"></span>Сумма была в этом месяце</span>
        <span class="legend-item"><span class="legend-swatch moved-to"></span>Сумма переместилась сюда</span>
        <span class="legend-item"><span class="legend-swatch added"></span>Сумма добавилась</span>
        <span class="legend-item"><span class="legend-swatch changed"></span>Сумма изменилась</span>
        <span class="legend-item"><span class="legend-swatch removed"></span>Сумма исчезла</span>
      </div>
      <div class="table-wrap">
        <table>
          <colgroup>
            <col class="hierarchy-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="month-col">
            <col class="total-col">
          </colgroup>
          <thead>
            <tr>
              <th>Продукт (для отчета) / Сделка</th>
              <th class="amount-header">Янв</th>
              <th class="amount-header">Фев</th>
              <th class="amount-header">Мар</th>
              <th class="amount-header">Апр</th>
              <th class="amount-header">Май</th>
              <th class="amount-header">Июн</th>
              <th class="amount-header">Июл</th>
              <th class="amount-header">Авг</th>
              <th class="amount-header">Сен</th>
              <th class="amount-header">Окт</th>
              <th class="amount-header">Ноя</th>
              <th class="amount-header">Дек</th>
              <th class="amount-header">Сумма за год</th>
            </tr>
          </thead>
          <tbody id="summaryTableBody"></tbody>
          <tfoot id="summaryTableFoot"></tfoot>
        </table>
      </div>
    </section>
  </main>
  <script>
    const yearInput = document.getElementById("summaryYearInput");
    const dateFieldSelect = document.getElementById("summaryDateFieldSelect");
    const amountModeSelect = document.getElementById("summaryAmountModeSelect");
    const amountModeStorageKey = "bitrixInvoiceSummary.amountMode";
    try {
      const savedAmountMode = window.localStorage.getItem(amountModeStorageKey);
      if (["with_vat", "without_vat"].includes(savedAmountMode)) {
        amountModeSelect.value = savedAmountMode;
      }
    } catch (_) { /* The report remains available when browser storage is blocked. */ }
    const reportSnapshotSelect = document.getElementById("summaryReportSnapshotSelect");
    const compareSnapshotSelect = document.getElementById("summaryCompareSnapshotSelect");
    const pipelineStageSelect = document.getElementById("summaryPipelineStageSelect");
    const reloadButton = document.getElementById("summaryReloadButton");
    const exportButton = document.getElementById("summaryExportButton");
    const statusBox = document.getElementById("summaryStatus");
    const tableBody = document.getElementById("summaryTableBody");
    const tableFoot = document.getElementById("summaryTableFoot");
    const monthNumbers = Array.from({ length: 12 }, (_, index) => String(index + 1));
    const collapsedProducts = new Set();
    let currentSummaryPayload = null;
    let currentComparePayload = null;

    yearInput.value = String(new Date().getFullYear());

    function setupViewportStickyTableFooter(wrapperSelector, tableSelector) {
      const wrapper = document.querySelector(wrapperSelector);
      const table = wrapper?.querySelector(tableSelector);
      const tfoot = table?.querySelector("tfoot");
      if (!(wrapper instanceof HTMLElement) || !(table instanceof HTMLTableElement) || !(tfoot instanceof HTMLTableSectionElement)) {
        return;
      }
      const stickyWrap = document.createElement("div");
      stickyWrap.className = "viewport-sticky-table-footer";
      const stickyTable = table.cloneNode(false);
      const colgroup = table.querySelector("colgroup");
      if (colgroup) {
        stickyTable.appendChild(colgroup.cloneNode(true));
      }
      stickyWrap.appendChild(stickyTable);
      document.body.appendChild(stickyWrap);

      function syncStickyFooterContent() {
        const previousFoot = stickyTable.querySelector("tfoot");
        previousFoot?.remove();
        stickyTable.appendChild(tfoot.cloneNode(true));
      }

      function syncStickyFooter() {
        const wrapperRect = wrapper.getBoundingClientRect();
        const tableRect = table.getBoundingClientRect();
        const footerHeight = Math.ceil(tfoot.getBoundingClientRect().height || 1);
        const viewportWidth = window.innerWidth || document.documentElement.clientWidth;
        const viewportHeight = window.innerHeight || document.documentElement.clientHeight;
        const shouldShow = Boolean(tfoot.rows.length)
          && wrapperRect.top < viewportHeight - footerHeight
          && wrapperRect.bottom > viewportHeight
          && tableRect.bottom > viewportHeight;
        stickyWrap.style.display = shouldShow ? "block" : "none";
        if (!shouldShow) {
          return;
        }
        const left = Math.max(wrapperRect.left, 0);
        const right = Math.min(wrapperRect.right, viewportWidth);
        const width = Math.max(0, right - left);
        stickyWrap.style.left = `${left}px`;
        stickyWrap.style.width = `${width}px`;
        stickyWrap.style.height = `${footerHeight}px`;
        stickyTable.style.width = `${table.offsetWidth}px`;
        stickyTable.style.minWidth = `${table.offsetWidth}px`;
        stickyTable.style.transform = `translateX(${-wrapper.scrollLeft}px)`;
      }

      const footerObserver = new MutationObserver(() => {
        syncStickyFooterContent();
        syncStickyFooter();
      });
      footerObserver.observe(tfoot, { childList: true, subtree: true });
      wrapper.addEventListener("scroll", syncStickyFooter, { passive: true });
      window.addEventListener("scroll", syncStickyFooter, { passive: true });
      window.addEventListener("resize", syncStickyFooter);
      syncStickyFooterContent();
      syncStickyFooter();
    }

    function setupViewportStickyTableHeader(wrapperSelector, tableSelector) {
      const wrapper = document.querySelector(wrapperSelector);
      const table = wrapper?.querySelector(tableSelector);
      const thead = table?.querySelector("thead");
      if (!(wrapper instanceof HTMLElement) || !(table instanceof HTMLTableElement) || !(thead instanceof HTMLTableSectionElement)) {
        return;
      }
      const stickyWrap = document.createElement("div");
      stickyWrap.className = "viewport-sticky-table-header";
      const stickyTable = table.cloneNode(false);
      const colgroup = table.querySelector("colgroup");
      if (colgroup) {
        stickyTable.appendChild(colgroup.cloneNode(true));
      }
      stickyTable.appendChild(thead.cloneNode(true));
      stickyWrap.appendChild(stickyTable);
      document.body.appendChild(stickyWrap);

      function syncStickyHeader() {
        const wrapperRect = wrapper.getBoundingClientRect();
        const tableRect = table.getBoundingClientRect();
        const headerHeight = Math.ceil(thead.getBoundingClientRect().height || 1);
        const viewportWidth = window.innerWidth || document.documentElement.clientWidth;
        const shouldShow = wrapperRect.top < 0 && wrapperRect.bottom > headerHeight && tableRect.bottom > headerHeight;
        stickyWrap.style.display = shouldShow ? "block" : "none";
        if (!shouldShow) {
          return;
        }
        const left = Math.max(wrapperRect.left, 0);
        const right = Math.min(wrapperRect.right, viewportWidth);
        const width = Math.max(0, right - left);
        stickyWrap.style.left = `${left}px`;
        stickyWrap.style.width = `${width}px`;
        stickyWrap.style.height = `${headerHeight}px`;
        stickyTable.style.width = `${table.offsetWidth}px`;
        stickyTable.style.minWidth = `${table.offsetWidth}px`;
        stickyTable.style.transform = `translateX(${-wrapper.scrollLeft}px)`;
      }

      wrapper.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("scroll", syncStickyHeader, { passive: true });
      window.addEventListener("resize", syncStickyHeader);
      syncStickyHeader();
    }

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }
    function formatValue(value) {
      if (value === null || value === undefined || value === "") {
        return "—";
      }
      return escapeHtml(value);
    }
    function formatAmount(value) {
      const numericValue = Number(value || 0);
      if (!Number.isFinite(numericValue) || numericValue === 0) {
        return "";
      }
      return escapeHtml(Math.round(numericValue).toLocaleString("ru-RU"));
    }
    function setStatus(message, isError = false) {
      statusBox.textContent = message;
      statusBox.classList.toggle("is-error", Boolean(isError));
    }
    function getSelectedPipelineStages() {
      return Array.from(pipelineStageSelect.selectedOptions).map((option) => option.value);
    }
    function clearSummaryTable() {
      currentSummaryPayload = null;
      currentComparePayload = null;
      tableBody.innerHTML = "";
      tableFoot.innerHTML = "";
      setStatus("Выберите параметры и нажмите «Показать».");
    }
    function syncSnapshotDates(dates, reportSelected = "", compareSelected = "") {
      const safeDates = Array.isArray(dates) ? dates.map((dateValue) => String(dateValue || "")).filter(Boolean) : [];
      const previousReportDate = reportSnapshotSelect.value;
      const previousCompareDate = compareSnapshotSelect.value;
      const optionsHtml = safeDates
        .map((dateValue) => `<option value="${escapeHtml(dateValue)}">${escapeHtml(dateValue)}</option>`)
        .join("");
      reportSnapshotSelect.innerHTML = optionsHtml;
      compareSnapshotSelect.innerHTML = optionsHtml;
      reportSnapshotSelect.value = safeDates.includes(previousReportDate)
        ? previousReportDate
        : (safeDates.includes(reportSelected) ? reportSelected : (safeDates[0] || ""));
      compareSnapshotSelect.value = safeDates.includes(previousCompareDate)
        ? previousCompareDate
        : (safeDates.includes(compareSelected) ? compareSelected : (safeDates[1] || safeDates[0] || ""));
    }
    function syncPipelineStageOptions(values) {
      const previousValues = new Set(getSelectedPipelineStages());
      const safeValues = Array.isArray(values) ? values : [];
      const hasMatchingPreviousValue = safeValues.some((value) => previousValues.has(String(value)));
      const shouldSelectAll = pipelineStageSelect.options.length === 0 || previousValues.size === 0 || !hasMatchingPreviousValue;
      pipelineStageSelect.innerHTML = safeValues
        .map((value) => `<option value="${escapeHtml(value)}">${escapeHtml(value)}</option>`)
        .join("");
      Array.from(pipelineStageSelect.options).forEach((option) => {
        option.selected = shouldSelectAll || previousValues.has(option.value);
      });
    }
    function buildParams() {
      return buildParamsForSnapshot(reportSnapshotSelect.value);
    }
    function buildParamsForSnapshot(snapshotDate = "") {
      const params = new URLSearchParams();
      params.set("year", String(yearInput.value || new Date().getFullYear()));
      params.set("date_field", dateFieldSelect.value || "begin_date");
      params.set("amount_mode", amountModeSelect.value || "with_vat");
      if (snapshotDate) {
        params.set("captured_for_date", snapshotDate);
      }
      getSelectedPipelineStages().forEach((value) => {
        params.append("pipeline_stage_invoice", value);
      });
      return params;
    }
    async function loadSummaryOptions() {
      currentSummaryPayload = null;
      currentComparePayload = null;
      tableBody.innerHTML = "";
      tableFoot.innerHTML = "";
      setStatus("Загружаю параметры отчета...");
      const params = new URLSearchParams();
      params.set("page", "1");
      params.set("page_size", "1");
      if (reportSnapshotSelect.value) {
        params.set("captured_for_date", reportSnapshotSelect.value);
      }
      try {
        const response = await fetch(`/api/bitrix/invoice-snapshots/items?${params.toString()}`);
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось загрузить параметры отчета.");
        }
        const selectedReportDate = String(payload.snapshot_run?.captured_for_date || "");
        const availableDates = payload.available_dates || [];
        syncSnapshotDates(availableDates, selectedReportDate);
        syncPipelineStageOptions(payload.filter_options?.pipeline_stage_invoice || []);
        clearSummaryTable();
      } catch (error) {
        setStatus(String(error.message || error), true);
      }
    }
    function formatDealLink(row) {
      const dealId = row.deal_id;
      const title = row.deal_title || dealId;
      if (!dealId) {
        return formatValue(title);
      }
      return `<a href="https://sms-it.bitrix24.ru/crm/deal/details/${encodeURIComponent(dealId)}/" target="_blank" rel="noreferrer">${formatValue(title)}</a>`;
    }
    function createEmptyMonths() {
      return Object.fromEntries(monthNumbers.map((month) => [month, 0]));
    }
    function normalizeAmount(value) {
      const numericValue = Number(value || 0);
      return Number.isFinite(numericValue) ? numericValue : 0;
    }
    function roundedAmountNumber(value) {
      return Math.round(normalizeAmount(value));
    }
    function getDealKey(row) {
      const dealId = row?.deal_id;
      if (dealId !== null && dealId !== undefined && dealId !== "") {
        return `id:${dealId}`;
      }
      return `title:${row?.deal_title || "—"}`;
    }
    function getSummaryRowKey(row) {
      return `${row?.product || "—"}||${getDealKey(row)}`;
    }
    function buildRowsByKey(rows) {
      const map = new Map();
      (Array.isArray(rows) ? rows : []).forEach((row) => {
        map.set(getSummaryRowKey(row), row);
      });
      return map;
    }
    function addRowAmounts(target, row) {
      monthNumbers.forEach((month) => {
        target.months[month] = Number(target.months[month] || 0) + Number(row.months?.[month] || 0);
      });
      target.year_total = Number(target.year_total || 0) + Number(row.year_total || 0);
    }
    function addCompareRowAmounts(target, row) {
      monthNumbers.forEach((month) => {
        target.compareMonths[month] = Number(target.compareMonths[month] || 0) + Number(row.months?.[month] || 0);
      });
      target.compareYearTotal = Number(target.compareYearTotal || 0) + Number(row.year_total || 0);
    }
    function mergeSummaryRows(reportRows, compareRows) {
      const compareRowsByKey = buildRowsByKey(compareRows);
      const reportRowsByKey = buildRowsByKey(reportRows);
      const mergedRows = (Array.isArray(reportRows) ? reportRows : []).map((row) => ({
        ...row,
        compareRow: compareRowsByKey.get(getSummaryRowKey(row)) || null,
      }));
      (Array.isArray(compareRows) ? compareRows : []).forEach((row) => {
        if (reportRowsByKey.has(getSummaryRowKey(row))) {
          return;
        }
        mergedRows.push({
          ...row,
          months: createEmptyMonths(),
          year_total: 0,
          compareRow: row,
          isRemovedDeal: true,
        });
      });
      return mergedRows;
    }
    function groupRowsByProduct(rows, compareRows = []) {
      const groups = new Map();
      mergeSummaryRows(rows, compareRows).forEach((row) => {
        const product = String(row.product || "—");
        if (!groups.has(product)) {
          groups.set(product, { product, months: createEmptyMonths(), compareMonths: createEmptyMonths(), year_total: 0, compareYearTotal: 0, deals: [] });
        }
        const group = groups.get(product);
        group.deals.push(row);
        addRowAmounts(group, row);
        if (row.compareRow) {
          addCompareRowAmounts(group, row.compareRow);
        }
      });
      return Array.from(groups.values());
    }
    function getCellClass(currentValue, previousValue, currentTotal, previousTotal) {
      if (!isComparisonActive()) {
        return "";
      }
      const currentAmount = roundedAmountNumber(currentValue);
      const previousAmount = previousValue === null || previousValue === undefined ? 0 : roundedAmountNumber(previousValue);
      if (currentAmount === previousAmount) {
        return "";
      }
      const currentTotalAmount = roundedAmountNumber(currentTotal);
      const previousTotalAmount = previousTotal === null || previousTotal === undefined ? 0 : roundedAmountNumber(previousTotal);
      const isMoved = currentTotalAmount > 0 && previousTotalAmount > 0 && currentTotalAmount === previousTotalAmount;
      if (isMoved && previousAmount > currentAmount) {
        return "summary-cell-moved-from";
      }
      if (isMoved && currentAmount > previousAmount) {
        return "summary-cell-moved-to";
      }
      if (currentAmount > 0 && previousAmount > 0) {
        return "summary-cell-changed";
      }
      if (currentAmount > previousAmount) {
        return "summary-cell-added";
      }
      if (previousAmount > currentAmount) {
        return "summary-cell-removed";
      }
      return "";
    }
    function renderComparedAmountCell(currentValue, previousValue, currentTotal, previousTotal, forcedCellClass = "") {
      const comparisonActive = isComparisonActive();
      const cellClass = forcedCellClass || getCellClass(currentValue, previousValue, currentTotal, previousTotal);
      const currentAmount = roundedAmountNumber(currentValue);
      const previousAmount = roundedAmountNumber(previousValue);
      let content = formatAmount(currentValue);
      const hasChangedExistingAmount = comparisonActive && currentAmount > 0 && previousAmount > 0 && currentAmount !== previousAmount;
      if (cellClass === "summary-cell-moved-from") {
        const previousContent = `<span class="previous-amount">${formatAmount(previousValue)}</span>`;
        content = currentAmount > 0 ? `${formatAmount(currentValue)}${previousContent}` : previousContent;
      }
      if (cellClass === "summary-cell-changed" || (hasChangedExistingAmount && cellClass === "summary-cell-moved-to")) {
        const previousContent = `<span class="previous-amount">${formatAmount(previousValue)}</span>`;
        content = `${formatAmount(currentValue)}${previousContent}`;
      }
      if (comparisonActive && cellClass === "summary-cell-removed") {
        const previousContent = `<span class="previous-amount">${formatAmount(previousValue)}</span>`;
        content = currentAmount > 0 ? `${formatAmount(currentValue)}${previousContent}` : previousContent;
      }
      return `<td class="amount-cell mono ${cellClass}">${content}</td>`;
    }
    function renderAmountCells(months, compareMonths = null, yearTotal = 0, compareYearTotal = 0, cellClasses = null) {
      return monthNumbers
        .map((month) => renderComparedAmountCell(months?.[month], compareMonths?.[month], yearTotal, compareYearTotal, cellClasses?.[month] || ""))
        .join("");
    }
    function renderSummary(payload, comparePayload = null) {
      const rows = Array.isArray(payload.rows) ? payload.rows : [];
      const compareRows = isComparisonActive() && Array.isArray(comparePayload?.rows) ? comparePayload.rows : [];
      if (!rows.length && !compareRows.length) {
        tableBody.innerHTML = '<tr><td colspan="14">Строки не найдены.</td></tr>';
      } else {
        tableBody.innerHTML = groupRowsByProduct(rows, compareRows).map((group) => {
          const productKey = group.product;
          const isCollapsed = collapsedProducts.has(productKey);
          const productCells = renderAmountCells(group.months, group.compareMonths, group.year_total, group.compareYearTotal);
          const dealRows = isCollapsed ? "" : group.deals.map((row) => `
            <tr class="deal-row" data-product-key="${escapeHtml(productKey)}">
              <td>${formatDealLink(row)}</td>
              ${renderAmountCells(row.months, row.compareRow?.months, row.year_total, row.compareRow?.year_total)}
              ${renderComparedAmountCell(row.year_total, row.compareRow?.year_total, row.year_total, row.compareRow?.year_total)}
            </tr>
          `).join("");
          return `
            <tr class="product-row" data-product-key="${escapeHtml(productKey)}">
              <td>
                <button class="toggle-button" type="button" data-toggle-product="${escapeHtml(productKey)}" aria-label="${isCollapsed ? "Раскрыть" : "Скрыть"} сделки">${isCollapsed ? "+" : "−"}</button>
                ${formatValue(group.product)}
              </td>
              ${productCells}
              ${renderComparedAmountCell(group.year_total, group.compareYearTotal, group.year_total, group.compareYearTotal)}
            </tr>
            ${dealRows}
          `;
        }).join("");
      }
      const totals = payload.totals || { months: {}, year_total: 0 };
      const totalMonthCells = renderAmountCells(totals.months, totals.months, totals.year_total, totals.year_total);
      tableFoot.innerHTML = `
        <tr>
          <td>Итого</td>
          ${totalMonthCells}
          ${renderComparedAmountCell(totals.year_total, totals.year_total, totals.year_total, totals.year_total)}
        </tr>
      `;
    }
    async function loadSummary() {
      reloadButton.disabled = true;
      exportButton.disabled = true;
      setStatus("Загружаю сводный отчет...");
      try {
        const reportParams = buildParamsForSnapshot(reportSnapshotSelect.value);
        const response = await fetch(`/api/bitrix/invoice-snapshots/summary?${reportParams.toString()}`);
        const payload = await response.json();
        if (!response.ok) {
          throw new Error(payload.detail || "Не удалось загрузить сводный отчет.");
        }
        let comparePayload = null;
        if (compareSnapshotSelect.value) {
          if (compareSnapshotSelect.value === reportSnapshotSelect.value) {
            comparePayload = payload;
          } else {
            const compareParams = buildParamsForSnapshot(compareSnapshotSelect.value);
            const compareResponse = await fetch(`/api/bitrix/invoice-snapshots/summary?${compareParams.toString()}`);
            comparePayload = await compareResponse.json();
            if (!compareResponse.ok) {
              throw new Error(comparePayload.detail || "Не удалось загрузить срез для сравнения.");
            }
          }
        }
        syncSnapshotDates(payload.available_dates || [], String(payload.snapshot_run?.captured_for_date || ""));
        syncPipelineStageOptions(payload.pipeline_stage_options || []);
        currentSummaryPayload = payload;
        currentComparePayload = comparePayload;
        renderSummary(payload, comparePayload);
        const snapshotDate = payload.snapshot_run?.captured_for_date || "нет";
        const compareDate = comparePayload?.snapshot_run?.captured_for_date || compareSnapshotSelect.value || "нет";
        setStatus(`Срез счетов: ${snapshotDate}. Сравнение: ${compareDate}. Год: ${payload.year}. Строк: ${(payload.rows || []).length}.`);
      } catch (error) {
        setStatus(String(error.message || error), true);
      } finally {
        reloadButton.disabled = false;
        exportButton.disabled = false;
      }
    }
    function isComparisonActive() {
      return Boolean(currentComparePayload);
    }
    reloadButton.addEventListener("click", loadSummary);
    exportButton.addEventListener("click", () => {
      window.location.href = `/api/bitrix/invoice-snapshots/summary/export.csv?${buildParams().toString()}`;
    });
    tableBody.addEventListener("click", (event) => {
      const target = event.target;
      if (!(target instanceof Element)) {
        return;
      }
      const button = target.closest("[data-toggle-product]");
      if (!button) {
        return;
      }
      const productKey = String(button.getAttribute("data-toggle-product") || "");
      if (collapsedProducts.has(productKey)) {
        collapsedProducts.delete(productKey);
      } else {
        collapsedProducts.add(productKey);
      }
      if (currentSummaryPayload) {
        renderSummary(currentSummaryPayload, currentComparePayload);
      }
    });
    yearInput.addEventListener("change", clearSummaryTable);
    dateFieldSelect.addEventListener("change", clearSummaryTable);
    amountModeSelect.addEventListener("change", () => {
      try { window.localStorage.setItem(amountModeStorageKey, amountModeSelect.value); } catch (_) {}
      clearSummaryTable();
    });
    reportSnapshotSelect.addEventListener("change", loadSummaryOptions);
    compareSnapshotSelect.addEventListener("change", clearSummaryTable);
    pipelineStageSelect.addEventListener("change", clearSummaryTable);
    setupViewportStickyTableHeader(".table-wrap", "table");
    setupViewportStickyTableFooter(".table-wrap", "table");
    loadSummaryOptions();
  </script>
</body>
</html>""".replace("__BITRIX_TOP_NAV_CSS__", BITRIX_TOP_NAV_CSS).replace("__BITRIX_TOP_NAV__", BITRIX_TOP_NAV_HTML)


@app.get("/Bitrix/leads", response_class=HTMLResponse)
def readBitrixLeadsPage() -> HTMLResponse:
    return _renderHtmlPage(buildBitrixCrmSnapshotPage("lead", "Лиды Bitrix", "/api/bitrix/lead-snapshots", "lead"))


@app.get("/Bitrix/leads/compare", response_class=HTMLResponse)
def readBitrixLeadSnapshotComparePage() -> HTMLResponse:
    return _renderHtmlPage(buildBitrixLeadSnapshotComparePage())


@app.get("/Bitrix/invoices", response_class=HTMLResponse)
def readBitrixInvoicesPage() -> HTMLResponse:
    return _renderHtmlPage(buildBitrixCrmSnapshotPage("invoice", "Счета Bitrix", "/api/bitrix/invoice-snapshots", "type/31"))


@app.get("/Bitrix/invoices/summary", response_class=HTMLResponse)
def readBitrixInvoiceSummaryPage() -> HTMLResponse:
    return _renderHtmlPage(buildBitrixInvoiceSummaryPage())


@app.get("/Bitrix/deal-snapshots/compare", response_class=HTMLResponse)
def readBitrixDealSnapshotComparePage() -> HTMLResponse:
    return _renderHtmlPage(buildBitrixDealSnapshotComparePage())


@app.get("/login", response_class=HTMLResponse)
def getLoginPage(next: str | None = Query("/", alias="next")) -> HTMLResponse:
    _ensureAuthStorage()
    return _renderHtmlPage(buildLoginPage(next or "/"))


@app.get("/forgot-password", response_class=HTMLResponse)
def getForgotPasswordPage() -> HTMLResponse:
    _ensureAuthStorage()
    return _renderHtmlPage(buildForgotPasswordPage())


@app.get("/reset-password", response_class=HTMLResponse)
def getResetPasswordPage(token: str = Query(...)) -> HTMLResponse:
    _ensureAuthStorage()
    return _renderHtmlPage(buildResetPasswordPage(token))


@app.get("/change-password", response_class=HTMLResponse)
def getChangePasswordPage(request: Request) -> HTMLResponse:
    _ensureAuthStorage()
    user = _getCurrentUser(request)
    if not user:
      return RedirectResponse(url="/login?next=/change-password", status_code=303)
    return _renderHtmlPage(buildChangePasswordPage())


@app.get("/logout")
def logout(request: Request) -> RedirectResponse:
    request.session.clear()
    return RedirectResponse(url="/login", status_code=303)


@app.post("/api/auth/login")
def loginApi(
    request: Request,
    payload: LoginPayload,
    next: str | None = Query("/", alias="next"),
) -> dict[str, object]:
    _ensureAuthStorage()
    user = getUserByLogin(str(payload.login or "").strip())
    if not user or not _verifyPassword(str(payload.password or ""), str(user.get("password_hash") or "")):
        raise HTTPException(status_code=401, detail="Неверный логин или пароль.")

    _startSession(request, user)
    return {
        "ok": True,
        "must_change_password": bool(user.get("must_change_password")),
        "next_path": _getSafeNextPath(next),
    }


@app.post("/api/auth/change-password")
def changePasswordApi(request: Request, payload: ChangePasswordPayload) -> dict[str, object]:
    _ensureAuthStorage()
    user = _getCurrentUser(request)
    if not user:
        raise HTTPException(status_code=401, detail="Требуется вход в систему.")

    newPassword = str(payload.new_password or "")
    if len(newPassword) < 3:
        raise HTTPException(status_code=400, detail="Новый пароль должен содержать не меньше 3 символов.")

    passwordHash = _hashPassword(newPassword)
    updatedUser = updateUserPassword(int(user["id"]), passwordHash, False, expected=user)
    if not updatedUser:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")

    _startSession(request, {**updatedUser, "password_hash": passwordHash})
    return {"ok": True, "next_path": "/"}


@app.post("/api/auth/request-password-reset")
def requestPasswordResetApi(request: Request, payload: PasswordResetRequestPayload) -> dict[str, object]:
    _ensureAuthStorage()
    loginValue = str(payload.email or "").strip()
    if not loginValue:
        raise HTTPException(status_code=400, detail="Укажите email.")

    smtpHost = str(config.smtpHost or "").strip()
    smtpFromEmail = str(config.smtpFromEmail or "").strip()
    if not smtpHost or not smtpFromEmail:
        raise HTTPException(status_code=503, detail="Отправка писем для сброса пароля пока не настроена.")

    user = getUserByLogin(loginValue)
    if user:
        rawToken = secrets.token_urlsafe(32)
        expiresAt = datetime.now(UTC) + timedelta(minutes=30)
        storeUserPasswordResetToken(int(user["id"]), _hashResetToken(rawToken), expiresAt)
        _sendPasswordResetEmail(loginValue, _buildPasswordResetLink(request, rawToken))

    return {"ok": True, "detail": "Если пользователь найден, письмо отправлено."}


@app.post("/api/auth/reset-password")
def resetPasswordApi(payload: PasswordResetCompletePayload) -> dict[str, object]:
    _ensureAuthStorage()
    newPassword = str(payload.new_password or "")
    if len(newPassword) < 3:
        raise HTTPException(status_code=400, detail="Новый пароль должен содержать не меньше 3 символов.")

    user = getUserByPasswordResetToken(_hashResetToken(str(payload.token or "")), datetime.now(UTC))
    if not user:
        raise HTTPException(status_code=400, detail="Ссылка для сброса пароля недействительна или устарела.")

    updatedUser = updateUserPassword(int(user["id"]), _hashPassword(newPassword), False, expected=user,
                                     reset_token_hash=_hashResetToken(str(payload.token or "")))
    if not updatedUser:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")

    return {"ok": True}


@app.get("/admin/users", response_class=HTMLResponse)
def getAdminUsersPage(request: Request) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    actor = _requireAdminUser(request)
    _ensureAuthStorage()
    response = _renderHtmlPage(buildAdminUsersPage(listUsers(), can_manage_cfo=_hasRole(actor, CFO_ROLE)))
    response.headers["Cache-Control"] = "private, no-store"
    response.headers["Content-Security-Policy"] = "frame-ancestors 'none'"
    return response


@app.get("/admin/project-settings-log", response_class=HTMLResponse)
def getProjectSettingsLogPage(request: Request) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    _requireAdminUser(request)
    ensureProjectsTable()
    return _renderHtmlPage(buildProjectSettingsLogPage())


@app.get("/api/admin/users")
def getAdminUsersApi(request: Request) -> dict[str, object]:
    _requireAdminUser(request)
    _ensureAuthStorage()
    return {
        "users": [serializeAdminUser(user) for user in listUsers()]
    }


@app.get("/api/admin/project-settings-log")
def getProjectSettingsLogApi(
    request: Request,
    limit: int = Query(100, ge=1, le=1000),
) -> dict[str, object]:
    _requireAdminUser(request)
    ensureProjectsTable()
    return {"rows": listProjectSettingsChangeLog(limit), "limit": limit}


@app.post("/api/admin/users")
def createAdminUserApi(request: Request, payload: UserPayload) -> dict[str, object]:
    actor = _requireAdminUser(request)
    _ensureAuthStorage()

    loginValue = str(payload.login or "").strip()
    if not loginValue:
        raise HTTPException(status_code=400, detail="Укажите логин.")
    if getUserByLogin(loginValue):
        raise HTTPException(status_code=400, detail="Пользователь с таким логином уже существует.")
    if not payload.password:
        raise HTTPException(status_code=400, detail="Укажите пароль.")

    created = createUser(
        {
            "login": loginValue,
            "password_hash": _hashPassword(payload.password),
            "roles": _serializeRoles(payload.roles),
            "must_change_password": bool(payload.must_change_password),
            **({"receive_sync_status": payload.receive_sync_status} if "receive_sync_status" in payload.model_fields_set else {}),
        }, actor=actor,
    )
    created["roles"] = _parseRoles(created.get("roles"))
    return {"user": created}


@app.put("/api/admin/users/{user_id}")
def updateAdminUserApi(request: Request, user_id: int, payload: UserPayload) -> dict[str, object]:
    actor = _requireAdminUser(request)
    _ensureAuthStorage()

    loginValue = str(payload.login or "").strip()
    if not loginValue:
        raise HTTPException(status_code=400, detail="Укажите логин.")

    existingByLogin = getUserByLogin(loginValue)
    if existingByLogin and int(existingByLogin["id"]) != user_id:
        raise HTTPException(status_code=400, detail="Пользователь с таким логином уже существует.")

    updated = updateUser(
        user_id,
        {
            "login": loginValue,
            "roles": _serializeRoles(payload.roles),
            "must_change_password": bool(payload.must_change_password),
            **({"receive_sync_status": payload.receive_sync_status} if "receive_sync_status" in payload.model_fields_set else {}),
            "password_hash": _hashPassword(payload.password) if payload.password else None,
        }, actor=actor,
    )
    if not updated:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")
    updated["roles"] = _parseRoles(updated.get("roles"))
    return {"user": updated}


@app.delete("/api/admin/users/{user_id}")
def deleteAdminUserApi(request: Request, user_id: int) -> dict[str, object]:
    currentUser = _requireAdminUser(request)
    _ensureAuthStorage()

    if int(currentUser["id"]) == user_id:
        raise HTTPException(status_code=400, detail="Нельзя удалить текущего пользователя.")

    deleted = deleteUser(user_id, actor=currentUser)
    if not deleted:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")
    return {"deleted": True}


@app.get("/dashboards/{dashboard_login}", response_class=HTMLResponse)
def getDashboardPage(request: Request, dashboard_login: str) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    _requireDashboardAccess(request, dashboard_login)
    ensureUsersTable()
    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()
    return _renderHtmlPage(buildDashboardPage(dashboard_login))


@app.get("/api/dashboards/{dashboard_login}/project-state")
def getDashboardProjectStateApi(
    request: Request,
    dashboard_login: str,
    project_redmine_ids: list[int] = Query([]),
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    p1: str | None = Query(None),
    p2: str | None = Query(None),
    use_risk_plan: int | None = Query(None),
    use_risk_plan_present: int | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    _requireDashboardAccess(request, dashboard_login)
    selectedProjectIds = {
        int(projectId)
        for projectId in project_redmine_ids
        if int(projectId or 0) > 0
    }
    if len(selectedProjectIds) > DASHBOARD_WIDGET_MAX_PROJECTS:
        raise HTTPException(
            status_code=400,
            detail=(
                "В виджете выбрано слишком много проектов. "
                f"Оставьте не более {DASHBOARD_WIDGET_MAX_PROJECTS} проектов и нажмите «Отобразить без сохранения»."
            ),
        )
    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()
    return buildDashboardProjectStatePayload(
        project_redmine_ids,
        start_date,
        end_date,
        p1,
        p2,
        None if use_risk_plan_present is None and use_risk_plan is None else bool(use_risk_plan),
    )


@app.post("/api/dashboards/{dashboard_login}/settings")
def saveDashboardSettingsApi(
    request: Request,
    dashboard_login: str,
    payload: DashboardSettingsPayload,
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    _requireDashboardAccess(request, dashboard_login)
    ensureUsersTable()
    settings = payload.settings if isinstance(payload.settings, dict) else {}
    updated = updateUserDashboardSettings(dashboard_login, settings)
    if not updated:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")
    return {"settings": _parseDashboardSettings(updated.get("dashboard_settings"))}


@app.get("/planning-projects", response_class=HTMLResponse)
def getPlanningProjectsPage() -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensurePlanningProjectsTable()
    return _renderHtmlPage(buildPlanningProjectsPage())


def _resolveLatestSnapshotDateOnOrBefore(projectRedmineId: int, reportDate: date) -> str | None:
    for dateValue in listSnapshotDatesForProject(projectRedmineId):
        try:
            snapshotDate = date.fromisoformat(str(dateValue))
        except ValueError:
            continue
        if snapshotDate <= reportDate:
            return str(dateValue)
    return None


def _loadProjectsSummarySnapshotDevelopmentMetrics(
    projectRedmineId: int,
    reportDate: date,
    projectIdentifier: str,
) -> dict[str, float | str | bool] | None:
    snapshotDate = _resolveLatestSnapshotDateOnOrBefore(projectRedmineId, reportDate)
    if not snapshotDate:
        return None

    summaryPayload = getFilteredSnapshotIssuesForProjectByDate(
        projectRedmineId,
        snapshotDate,
        page=1,
        pageSize=1,
    )
    if not summaryPayload.get("snapshot_run"):
        return None

    projectIdentifierRaw = str(projectIdentifier or "").strip()
    if not projectIdentifierRaw:
        snapshotRun = summaryPayload.get("snapshot_run")
        if isinstance(snapshotRun, dict):
            projectIdentifierRaw = str(snapshotRun.get("project_identifier") or "").strip()

    dynamicPayload = enrichSnapshotPayloadWithFeatureForecasts(
        listFilteredSnapshotIssuesForProjectByDate(projectRedmineId, snapshotDate),
        projectIdentifierRaw,
    )
    dynamicSummary = buildSnapshotDynamicSummary(dynamicPayload.get("issues"))
    planningProjects = listPlanningProjectsByRedmineIdentifier(projectIdentifierRaw) if projectIdentifierRaw else []
    useRiskPlan = resolveSnapshotUseRiskPlan(planningProjects)
    dynamicMetrics = dynamicSummary["risk" if useRiskPlan else "default"]
    return {
        **buildSnapshotDevelopmentTotalMetrics(summaryPayload.get("summary"), dynamicMetrics),
        "snapshot_date": snapshotDate,
        "use_risk_plan": useRiskPlan,
    }


def _optionalFloat(value: object) -> float | None:
    if value in (None, ""):
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _calculateProjectsSummaryForecastRemaining(
    forecastYearHours: object,
    factYearHours: object,
) -> float | None:
    forecastValue = _optionalFloat(forecastYearHours)
    if forecastValue is None:
        return None
    factValue = _optionalFloat(factYearHours) or 0.0
    return forecastValue - factValue


def _calculateProjectsSummaryImbalance(
    forecastYearHours: object,
    reportYearLimitHours: object,
) -> float | None:
    forecastYearValue = _optionalFloat(forecastYearHours)
    reportYearLimitValue = _optionalFloat(reportYearLimitHours)
    if forecastYearValue is None or reportYearLimitValue is None:
        return None
    return forecastYearValue - reportYearLimitValue


def _buildProjectsSummaryGroups(
    rows: list[dict[str, object]],
    reportDate: date | None = None,
) -> list[dict[str, object]]:
    groupedRows: list[dict[str, object]] = []
    groupedByKey: dict[str, dict[str, object]] = {}

    for index, row in enumerate(rows):
        identifier = str(row.get("redmine_identifier") or "").strip()
        groupKey = identifier.lower() if identifier else f"__row_{index}_{row.get('id') or ''}"
        group = groupedByKey.get(groupKey)
        if group is None:
            group = {
                "redmine_identifier": identifier,
                "items": [],
                "_fact_values": [],
            }
            groupedByKey[groupKey] = group
            groupedRows.append(group)

        factYearValue = row.get("development_spent_hours_year")
        if factYearValue not in (None, ""):
            try:
                group["_fact_values"].append(float(factYearValue))
            except (TypeError, ValueError):
                pass

        group["items"].append(
            {
                "id": row.get("id"),
                "project_redmine_id": row.get("project_redmine_id"),
                "direction": row.get("direction"),
                "customer": row.get("customer"),
                "project_name": row.get("project_name"),
                "pm_name": row.get("pm_name"),
                "is_closed": None if bool(row.get("is_missing_planning_project")) else bool(row.get("is_closed")),
                "report_year_hours": row.get("report_year_hours"),
                "development_hours": row.get("development_hours"),
                "question_flag": bool(row.get("question_flag")),
                "link_project_name": row.get("link_project_name") or row.get("project_name"),
                "is_missing_planning_project": bool(row.get("is_missing_planning_project")),
            }
        )

    for group in groupedRows:
        factValues = list(group.pop("_fact_values", []))
        items = list(group.get("items") or [])
        group["project_redmine_id"] = next(
            (item.get("project_redmine_id") for item in items if item.get("project_redmine_id") not in (None, "")),
            None,
        )
        group["row_span"] = len(items)
        group["is_closed"] = bool(items) and all(item.get("is_closed") is True for item in items)
        group["development_spent_hours_year_average"] = (
            sum(factValues) / len(factValues) if factValues else None
        )
        developmentLimitValues: list[float] = []
        reportYearLimitValues: list[float] = []
        for item in items:
            reportYearHours = item.get("report_year_hours")
            developmentHours = item.get("development_hours")
            selectedDevelopmentLimitHours = developmentHours if developmentHours not in (None, "") else reportYearHours
            if selectedDevelopmentLimitHours not in (None, ""):
                developmentLimitValues.append(float(selectedDevelopmentLimitHours or 0))
            selectedYearLimitHours = reportYearHours if reportYearHours not in (None, "") else developmentHours
            if selectedYearLimitHours not in (None, ""):
                reportYearLimitValues.append(float(selectedYearLimitHours or 0))
        group["development_limit_hours"] = (
            sum(developmentLimitValues)
            if developmentLimitValues
            else None
        )
        group["report_year_limit_hours"] = (
            sum(reportYearLimitValues)
            if reportYearLimitValues
            else None
        )
        group["development_forecast_year_hours"] = None
        group["development_forecast_remaining_hours"] = None
        group["development_remaining_hours"] = None
        group["development_imbalance_hours"] = None
        group["snapshot_metrics_date"] = None
        group["snapshot_metrics_use_risk_plan"] = False
        if reportDate is not None:
            try:
                projectRedmineId = int(group.get("project_redmine_id") or 0)
            except (TypeError, ValueError):
                projectRedmineId = 0
            if projectRedmineId:
                snapshotMetrics = _loadProjectsSummarySnapshotDevelopmentMetrics(
                    projectRedmineId,
                    reportDate,
                    str(group.get("redmine_identifier") or ""),
                )
                if snapshotMetrics:
                    group["development_forecast_year_hours"] = snapshotMetrics.get("development_forecast_year_hours")
                    group["development_forecast_remaining_hours"] = snapshotMetrics.get("development_forecast_minus_fact_year_hours")
                    group["development_remaining_hours"] = snapshotMetrics.get("development_remaining_hours")
                    group["snapshot_metrics_date"] = snapshotMetrics.get("snapshot_date")
                    group["snapshot_metrics_use_risk_plan"] = bool(snapshotMetrics.get("use_risk_plan"))
        if group["development_forecast_remaining_hours"] is None:
            group["development_forecast_remaining_hours"] = _calculateProjectsSummaryForecastRemaining(
                group.get("development_forecast_year_hours"),
                group.get("development_spent_hours_year_average"),
            )
        group["development_imbalance_hours"] = _calculateProjectsSummaryImbalance(
            group.get("development_forecast_year_hours"),
            group.get("report_year_limit_hours"),
        )

    return groupedRows


def _listProjectsSummaryRows(
    reportDate: date,
    direction: str | None = None,
    isClosed: bool | None = None,
    enabledOnly: bool = True,
    versionedOnReportDate: bool = False,
) -> list[dict[str, object]]:
    storedProjects = listStoredProjects()
    storedProjectsByIdentifier = {
        str(project.get("identifier") or "").strip().lower(): project
        for project in storedProjects
        if str(project.get("identifier") or "").strip()
    }
    enabledIdentifiers = {
        str(project.get("identifier") or "").strip().lower()
        for project in storedProjects
        if project.get("is_enabled") and str(project.get("identifier") or "").strip()
    }

    summaryFetcher = listProjectPlanningSummaryVersioned if versionedOnReportDate else listProjectPlanningSummary
    if isClosed is None:
        planningRows = [
            *summaryFetcher(reportDate=reportDate.isoformat(), direction=direction, isClosed=False),
            *summaryFetcher(reportDate=reportDate.isoformat(), direction=direction, isClosed=True),
        ]
    else:
        planningRows = summaryFetcher(
            reportDate=reportDate.isoformat(),
            direction=direction,
            isClosed=isClosed,
        )

    planningIdentifiers = {
        str(row.get("redmine_identifier") or "").strip().lower()
        for row in planningRows
        if str(row.get("redmine_identifier") or "").strip()
    }
    summaryRows = []
    for row in planningRows:
        identifier = str(row.get("redmine_identifier") or "").strip().lower()
        if enabledOnly and identifier not in enabledIdentifiers:
            continue
        storedProject = storedProjectsByIdentifier.get(identifier)
        summaryRows.append(
            {
                **row,
                "project_redmine_id": (
                    row.get("project_redmine_id")
                    if row.get("project_redmine_id") not in (None, "")
                    else (storedProject.get("redmine_id") if storedProject else None)
                ),
            }
        )

    for project in storedProjects:
        identifier = str(project.get("identifier") or "").strip()
        if not identifier:
            continue
        if enabledOnly and not project.get("is_enabled"):
            continue
        if identifier.lower() in planningIdentifiers:
            continue

        summaryRows.append(
            {
                "id": None,
                "direction": None,
                "customer": None,
                "project_name": project.get("name"),
                "redmine_identifier": identifier,
                "project_redmine_id": project.get("redmine_id"),
                "pm_name": None,
                "development_hours": None,
                "report_year_hours": None,
                "development_spent_hours_year": (
                    float(project.get("development_spent_hours_year") or 0)
                    + float(project.get("development_process_spent_hours_year") or 0)
                    + float(project.get("bug_spent_hours_year") or 0)
                ),
                "question_flag": False,
                "is_closed": None,
                "link_project_name": project.get("name"),
                "is_missing_planning_project": True,
            }
        )

    return summaryRows


def buildProjectsSummaryPage() -> str:
    todayIso = date.today().isoformat()
    directions = listPlanningDirections()
    if "КОТ" not in directions:
        directions = ["КОТ", *directions]
    directionOptionsHtml = "".join(
        f'<option value="{escape(direction)}"{" selected" if direction == "КОТ" else ""}>{escape(direction)}</option>'
        for direction in directions
    )
    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Сводка по проектам</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
    :root {{
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue-302: #375d77;
      --yellow-109: #ffc600;
      --cyan-310: #52cee6;
      --orange-1585: #ff6c0e;
      --shadow-soft: 0 12px 24px rgba(22, 50, 74, 0.06);
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: var(--bg);
      color: var(--text);
    }}
    main {{
      max-width: 1500px;
      margin: 0 auto;
      padding: 24px 20px 56px;
    }}
    .page-head {{
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 20px;
      margin: 0 0 18px;
    }}
    .brand {{
      display: inline-flex;
      align-items: center;
      text-decoration: none;
    }}
    .brand img {{
      width: 220px;
      max-width: 100%;
      height: auto;
      display: block;
    }}
    .head-actions {{
      display: none;
    }}
    .head-actions a {{
      display: inline-flex;
      align-items: center;
      justify-content: center;
      min-height: 42px;
      padding: 10px 14px;
      border-radius: 6px;
      text-decoration: none;
      font-weight: 700;
      box-shadow: var(--shadow-soft);
    }}
    .head-actions a.home-link {{
      background: var(--yellow-109);
      color: #16324a;
    }}
    .head-actions a.planning-link {{
      background: var(--blue-302);
      color: #ffffff;
    }}
    h1 {{
      margin: 0 0 10px;
      font-size: clamp(2.15rem, 4.9vw, 3.6rem);
      line-height: 0.98;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}
    .lead {{
      margin: 0 0 20px;
      color: var(--muted);
      line-height: 1.6;
    }}
    .panel {{
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 20px;
      box-shadow: var(--shadow-soft);
      margin: 0 0 18px;
    }}
    .controls {{
      display: grid;
      grid-template-columns: minmax(180px, 220px) minmax(320px, 1fr) auto;
      gap: 14px 16px;
      align-items: end;
    }}
    .field {{
      display: flex;
      flex-direction: column;
      gap: 6px;
    }}
    .field label {{
      font-weight: 700;
    }}
    .field input,
    .field select {{
      width: 100%;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 10px 12px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }}
    .checkbox-field {{
      display: inline-flex;
      align-items: center;
      gap: 8px;
      min-height: 42px;
      font-weight: 600;
      color: var(--text);
    }}
    .checkbox-field input {{
      width: 16px;
      height: 16px;
      margin: 0;
    }}
    .checkbox-hint {{
      margin: -2px 0 0;
      color: var(--muted);
      font-size: 0.92rem;
      line-height: 1.45;
    }}
    .control-actions {{
      display: inline-flex;
      gap: 10px;
      flex-wrap: nowrap;
      justify-content: flex-start;
      align-items: center;
    }}
    .control-actions button {{
      white-space: nowrap;
    }}
    button {{
      border: 0;
      border-radius: 6px;
      padding: 11px 18px;
      font: inherit;
      font-weight: 700;
      cursor: pointer;
      box-shadow: var(--shadow-soft);
    }}
    #projectsSummaryRefreshButton {{
      background: #eceff3;
      color: var(--text);
    }}
    #exportProjectsSummaryButton {{
      background: #eceff3;
      color: var(--text);
    }}
    .meta {{
      min-height: 22px;
      margin: 0 0 12px;
      color: var(--muted);
    }}
    .table-wrap {{
      width: 100%;
      max-width: 100%;
      overflow-x: auto;
      overflow-y: auto;
      max-height: calc(100vh - 24px);
      position: relative;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: #ffffff;
    }}
    .projects-summary-table-panel {{
      width: calc(100vw - 40px);
      max-width: none;
      margin-left: calc(50% - 50vw + 20px);
      margin-right: calc(50% - 50vw + 20px);
    }}
    .summary-legend {{
      margin: 12px 0 0;
      color: var(--muted);
      font-size: 0.92rem;
      line-height: 1.45;
    }}
    .projects-summary-loading-overlay {{
      position: fixed;
      inset: 0;
      display: flex;
      align-items: center;
      justify-content: center;
      flex-direction: column;
      gap: 14px;
      background: rgba(255, 255, 255, 0.78);
      backdrop-filter: blur(1px);
      z-index: 9999;
      opacity: 0;
      pointer-events: none;
      transition: opacity 140ms ease;
    }}
    .projects-summary-loading-overlay.is-visible {{ opacity: 1; pointer-events: auto; }}
    .projects-summary-loading-spinner {{
      width: 40px;
      height: 40px;
      border-radius: 50%;
      border: 3px solid rgba(82, 206, 230, 0.24);
      border-top-color: #52cee6;
      animation: projects-summary-spin 0.8s linear infinite;
    }}
    .projects-summary-loading-text {{ font-weight: 700; color: #375d77; }}
    @keyframes projects-summary-spin {{ to {{ transform: rotate(360deg); }} }}
    table {{
      width: max(100%, 250ch);
      min-width: 250ch;
      border-collapse: collapse;
      table-layout: fixed;
      background: #ffffff;
    }}
    th, td {{
      padding: 11px 12px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: top;
    }}
    th {{
      background: #eef6f7;
      color: #426179;
      text-transform: uppercase;
      font-size: 0.78rem;
      line-height: 1.2;
    }}
    thead {{
      position: static;
    }}
    thead tr:first-child th {{
      position: sticky;
      top: 0;
      z-index: 6;
    }}
    .summary-filter-row th {{
      background: #f8fbfc;
      padding-top: 8px;
      padding-bottom: 8px;
      position: sticky;
      top: var(--projects-summary-header-height, 44px);
      z-index: 5;
    }}
    .summary-filter-input {{
      width: 100%;
      border: 1px solid var(--line);
      border-radius: 6px;
      padding: 7px 9px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }}
    .summary-filter-select {{
      min-width: 140px;
    }}
    th[data-sort-key] {{
      cursor: pointer;
      user-select: none;
    }}
    th[data-sort-key] .sort-indicator {{
      margin-left: 4px;
      color: #90a4b4;
      font-size: 0.72rem;
    }}
    td.group-cell {{
      background: #f7fbfc;
      font-weight: 600;
      vertical-align: middle;
    }}
    td.summary-limit-cell-single {{
      vertical-align: top;
    }}
    td.summary-limit-cell-merged {{
      vertical-align: middle;
    }}
    .summary-project-flagged {{
      color: #c13b3b;
      font-weight: 700;
    }}
    .summary-project-flagged a {{
      color: inherit !important;
      border-bottom-color: currentColor !important;
    }}
    .summary-project-closed {{
      color: #8a97a5;
    }}
    .summary-project-closed a {{
      color: inherit !important;
      border-bottom-color: currentColor !important;
    }}
    tfoot td {{
      position: sticky;
      bottom: 0;
      z-index: 2;
      background: #f1f7f8;
      font-weight: 700;
      border-top: 2px solid #d7e6ea;
    }}
    .totals-label-cell {{
      color: var(--text);
    }}
    .totals-spacer-cell {{
      background: #f1f7f8;
    }}
    tr:last-child td {{ border-bottom: 0; }}
    .mono {{ font-family: Consolas, "Courier New", monospace; }}
    .empty-state {{
      padding: 28px 20px;
      color: var(--muted);
      text-align: center;
    }}
    @media (max-width: 980px) {{
      .controls {{
        grid-template-columns: repeat(2, minmax(180px, 1fr));
      }}
      .control-actions {{
        grid-column: 1 / -1;
      }}
    }}
    @media (max-width: 700px) {{
      .page-head {{
        flex-direction: column;
        align-items: flex-start;
      }}
      .head-actions {{
        justify-content: flex-start;
      }}
      .controls {{
        grid-template-columns: 1fr;
      }}
    }}
  </style>
</head>
<body>
  <main>
    <div class="page-head">
      <a class="brand" href="/" aria-label="На главную">
        <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
      </a>
      <div class="head-actions">
        <a class="home-link" href="/">Главная</a>
        <a class="planning-link" href="/planning-projects">Планирование проектов</a>
      </div>
    </div>

    <h1>Сводка по проектам</h1>
    <p class="lead">Сводим данные планирования проектов и фактические часы разработки по последним срезам на выбранную дату.</p>

    <section class="panel">
      <div class="controls">
        <div class="field">
          <label for="projectsSummaryDateInput">Дата отчета</label>
          <input id="projectsSummaryDateInput" type="date" value="{todayIso}">
        </div>
        <div class="field">
          <label class="checkbox-field" for="projectsSummaryEnabledOnlyCheckbox">
            <input id="projectsSummaryEnabledOnlyCheckbox" type="checkbox" checked>
            <span>Только по включенным проектам Redmine</span>
          </label>
          <p class="checkbox-hint">Проекты включаются в таблице "Проекты Redmine".</p>
        </div>
        <div class="field">
          <label class="checkbox-field" for="projectsSummaryVersionedCheckbox">
            <input id="projectsSummaryVersionedCheckbox" type="checkbox">
            <span>Лимиты по проектам на дату отчета</span>
          </label>
        </div>
        <div class="control-actions">
          <button type="button" id="projectsSummaryRefreshButton">Показать</button>
          <button type="button" id="exportProjectsSummaryButton">Выгрузить в Excel</button>
          <button type="button" id="resetProjectsSummaryFiltersButton">Сбросить фильтр</button>
        </div>
      </div>
    </section>

    <section class="panel projects-summary-table-panel">
      <p class="meta" id="projectsSummaryMeta">Загрузка...</p>
      <div class="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Идентификатор в Redmine</th>
              <th>Разработка: факт за год, ч</th>
              <th>Прогноз по разработке на год</th>
              <th>Прогноз остатка (=прогноз - факт)</th>
              <th>Остаток по заведенным задачам</th>
              <th>Небаланс</th>
              <th>Направление</th>
              <th>Заказчик</th>
              <th>Название проекта</th>
              <th>ПМ</th>
              <th>Проект закрыт</th>
              <th>Лимит разработки с багами</th>
              <th>Лимит разработки на год отчета</th>
              <th>Часы разработки с багами</th>
              <th>Часы разработки на год отчета</th>
            </tr>
            <tr class="summary-filter-row">
              <th><input class="summary-filter-input" data-filter-key="redmine_identifier" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_spent_hours_year_average" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_forecast_year_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_forecast_remaining_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_remaining_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_imbalance_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="direction" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="customer" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="project_name" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="pm_name" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="is_closed" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_limit_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="report_year_limit_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="development_hours" type="text"></th>
              <th><input class="summary-filter-input" data-filter-key="report_year_hours" type="text"></th>
            </tr>
          </thead>
          <tbody id="projectsSummaryTableBody">
            <tr><td colspan="15" class="empty-state">Загружаем сводку...</td></tr>
          </tbody>
          <tfoot id="projectsSummaryTableFoot"></tfoot>
        </table>
      </div>
      <p class="summary-legend">Легенда: «Лимит разработки на год отчета» считается по проектам в группе: берутся «Часы разработки на год отчета», если они заданы, иначе «Часы разработки с багами». Если часы по годам не заполнены, то подразумевается, что все затраты ложатся в год = max (год старта, окончания договора, текущий год).</p>
    </section>
    <div class="projects-summary-loading-overlay" id="projectsSummaryLoadingOverlay" aria-hidden="true">
      <span class="projects-summary-loading-spinner" aria-hidden="true"></span>
      <span class="projects-summary-loading-text">Загружаем сводку...</span>
    </div>
  </main>

  <script>
    const projectsSummaryDateInput = document.getElementById("projectsSummaryDateInput");
    const projectsSummaryEnabledOnlyCheckbox = document.getElementById("projectsSummaryEnabledOnlyCheckbox");
    const projectsSummaryVersionedCheckbox = document.getElementById("projectsSummaryVersionedCheckbox");
    const projectsSummaryRefreshButton = document.getElementById("projectsSummaryRefreshButton");
    const exportProjectsSummaryButton = document.getElementById("exportProjectsSummaryButton");
    const resetProjectsSummaryFiltersButton = document.getElementById("resetProjectsSummaryFiltersButton");
    const projectsSummaryMeta = document.getElementById("projectsSummaryMeta");
    const projectsSummaryTableBody = document.getElementById("projectsSummaryTableBody");
    const projectsSummaryTableFoot = document.getElementById("projectsSummaryTableFoot");
    const projectsSummaryTableWrap = document.querySelector(".table-wrap");
    const projectsSummaryLoadingOverlay = document.getElementById("projectsSummaryLoadingOverlay");
    const projectsSummaryStrings = {{
      all: "\\u0412\\u0441\\u0435",
      empty: "\\u041f\\u0443\\u0441\\u0442\\u043e",
      dash: "\\u2014",
      loading: "\\u0417\\u0430\\u0433\\u0440\\u0443\\u0436\\u0430\\u0435\\u043c \\u0441\\u0432\\u043e\\u0434\\u043a\\u0443...",
      error: "\\u041e\\u0448\\u0438\\u0431\\u043a\\u0430",
      loadFailed: "\\u041d\\u0435 \\u0443\\u0434\\u0430\\u043b\\u043e\\u0441\\u044c \\u0437\\u0430\\u0433\\u0440\\u0443\\u0437\\u0438\\u0442\\u044c \\u0441\\u0432\\u043e\\u0434\\u043a\\u0443.",
      noRows: "\\u041f\\u043e \\u0432\\u044b\\u0431\\u0440\\u0430\\u043d\\u043d\\u044b\\u043c \\u0443\\u0441\\u043b\\u043e\\u0432\\u0438\\u044f\\u043c \\u0437\\u0430\\u043f\\u0438\\u0441\\u0435\\u0439 \\u043d\\u0435 \\u043d\\u0430\\u0439\\u0434\\u0435\\u043d\\u043e.",
      factFiltered: "\\u0441\\u043e\\u0434\\u0435\\u0440\\u0436\\u0438\\u0442 \\u0437\\u0430\\u0442\\u0440\\u0430\\u0442\\u044b \\u043f\\u0440\\u043e\\u0435\\u043a\\u0442\\u043e\\u0432, \\u043d\\u0435 \\u043f\\u043e\\u043f\\u0430\\u0432\\u0448\\u0438\\u0445 \\u043f\\u043e\\u0434 \\u043a\\u0440\\u0438\\u0442\\u0435\\u0440\\u0438\\u0438 \\u0444\\u0438\\u043b\\u044c\\u0442\\u0440\\u0430",
    }};
    const projectsSummaryFactYearLabel = "\\u0420\\u0430\\u0437\\u0440\\u0430\\u0431\\u043e\\u0442\\u043a\\u0430 c \\u0431\\u0430\\u0433\\u0430\\u043c\\u0438 \\u0438 \\u043f\\u0440\\u043e\\u0446\\u0435\\u0441\\u0441\\u0430\\u043c\\u0438 \\u0437\\u0430 \\u0433\\u043e\\u0434, \\u0447";
    const projectsSummaryColumnKeys = [
      "redmine_identifier",
      "development_spent_hours_year_average",
      "development_forecast_year_hours",
      "development_forecast_remaining_hours",
      "development_remaining_hours",
      "development_imbalance_hours",
      "direction",
      "customer",
      "project_name",
      "pm_name",
      "is_closed",
      "development_limit_hours",
      "report_year_limit_hours",
      "development_hours",
      "report_year_hours",
    ];
    const projectsSummarySortableKeys = new Set(projectsSummaryColumnKeys);
    const projectsSummaryItemKeys = new Set([
      "direction",
      "customer",
      "project_name",
      "pm_name",
      "is_closed",
      "development_hours",
      "report_year_hours",
    ]);
    const projectsSummaryNumericKeys = new Set([
      "development_spent_hours_year_average",
      "development_forecast_year_hours",
      "development_forecast_remaining_hours",
      "development_remaining_hours",
      "development_imbalance_hours",
      "development_limit_hours",
      "report_year_limit_hours",
      "report_year_hours",
      "development_hours",
    ]);
    const projectsSummaryHeaderCells = Array.from(document.querySelectorAll("table thead tr:first-child th"));
    if (projectsSummaryHeaderCells[1]) {{
      projectsSummaryHeaderCells[1].textContent = projectsSummaryFactYearLabel;
    }}
    const projectsSummaryDirectionFilterCell = document.querySelector('.summary-filter-row [data-filter-key="direction"]')?.parentElement;
    if (projectsSummaryDirectionFilterCell) {{
      projectsSummaryDirectionFilterCell.innerHTML = `<select class="summary-filter-input summary-filter-select" data-filter-key="direction"><option value="">${{projectsSummaryStrings.all}}</option></select>`;
    }}
    const projectsSummaryClosedFilterCell = document.querySelector('.summary-filter-row [data-filter-key="is_closed"]')?.parentElement;
    if (projectsSummaryClosedFilterCell) {{
      projectsSummaryClosedFilterCell.innerHTML = `<select class="summary-filter-input summary-filter-select" data-filter-key="is_closed"><option value="">${{projectsSummaryStrings.all}}</option><option value="true">Да</option><option value="false">Нет</option></select>`;
    }}
    let projectsSummaryFilterInputs = Array.from(document.querySelectorAll(".summary-filter-input"));
    let allProjectsSummaryGroups = [];
    let projectsSummaryFilters = {{}};
    let projectsSummarySortKey = "";
    let projectsSummarySortDirection = "asc";
    let currentProjectsSummaryReportDate = String(projectsSummaryDateInput?.value || "{todayIso}");
    let currentProjectsSummaryReportYear = String(currentProjectsSummaryReportDate).slice(0, 4);

    function setProjectsSummaryLoading(isLoading) {{
      if (!(projectsSummaryLoadingOverlay instanceof HTMLElement)) {{
        return;
      }}
      projectsSummaryLoadingOverlay.classList.toggle("is-visible", Boolean(isLoading));
      projectsSummaryLoadingOverlay.setAttribute("aria-hidden", isLoading ? "false" : "true");
    }}

    function formatSummaryHours(value) {{
      if (value === null || value === undefined || value === "") {{
        return projectsSummaryStrings.dash;
      }}
      const number = Number(value);
      if (!Number.isFinite(number)) {{
        return projectsSummaryStrings.dash;
      }}
      return number.toLocaleString("ru-RU", {{ minimumFractionDigits: 1, maximumFractionDigits: 1 }});
    }}

    function formatSummaryText(value) {{
      const text = String(value ?? "").trim();
      return text || projectsSummaryStrings.dash;
    }}

    function formatSummaryBoolean(value) {{
      if (value === null || value === undefined || value === "") {{
        return projectsSummaryStrings.dash;
      }}
      return value ? "Да" : "Нет";
    }}

    function formatSummaryTotal(value) {{
      return hasSummaryValue(value) ? formatSummaryHours(value) : projectsSummaryStrings.dash;
    }}

    function buildProjectsSummaryMetaText(groupsCount, rowsCount) {{
      return `\u0414\u0430\u0442\u0430 \u043e\u0442\u0447\u0435\u0442\u0430: ${{currentProjectsSummaryReportDate}}. \u0413\u043e\u0434 \u043e\u0442\u0447\u0435\u0442\u0430: ${{currentProjectsSummaryReportYear || projectsSummaryStrings.dash}}. \u0413\u0440\u0443\u043f\u043f: ${{groupsCount}}. \u0421\u0442\u0440\u043e\u043a: ${{rowsCount}}.`;
    }}

    function syncProjectsSummaryStickyOffsets() {{
      if (!(projectsSummaryTableWrap instanceof HTMLElement)) {{
        return;
      }}
      const firstHeaderCell = projectsSummaryHeaderCells[0];
      if (!(firstHeaderCell instanceof HTMLElement)) {{
        return;
      }}
      const headerHeight = Math.ceil(firstHeaderCell.getBoundingClientRect().height || 44);
      projectsSummaryTableWrap.style.setProperty("--projects-summary-header-height", `${{headerHeight}}px`);
    }}

    function buildPlanningProjectLink(projectId, redmineIdentifier = "", projectName = "") {{
      const id = String(projectId ?? "").trim();
      if (id) {{
        return `/planning-projects?planning_project_id=${{encodeURIComponent(id)}}&open_mode=edit`;
      }}
      const identifier = String(redmineIdentifier ?? "").trim();
      const normalizedProjectName = String(projectName ?? "").trim();
      return identifier
        ? `/planning-projects?redmine_identifier=${{encodeURIComponent(identifier)}}&project_name=${{encodeURIComponent(normalizedProjectName)}}&open_mode=auto`
        : "";
    }}

    function buildSnapshotIssuesLink(projectRedmineId) {{
      const redmineId = String(projectRedmineId ?? "").trim();
      if (!redmineId) {{
        return "";
      }}
      const params = new URLSearchParams();
      if (currentProjectsSummaryReportDate) {{
        params.set("captured_for_date", currentProjectsSummaryReportDate);
      }}
      const query = params.toString();
      return `/projects/${{encodeURIComponent(redmineId)}}/latest-snapshot-issues${{query ? `?${{query}}` : ""}}`;
    }}

    function hasSummaryValue(value) {{
      return !(value === null || value === undefined || String(value).trim() === "");
    }}

    function getSummaryReportYearLimitItemHours(item) {{
      if (hasSummaryValue(item?.report_year_hours)) {{
        return Number(item.report_year_hours || 0);
      }}
      if (hasSummaryValue(item?.development_hours)) {{
        return Number(item.development_hours || 0);
      }}
      return null;
    }}

    function getSummaryDevelopmentLimitItemHours(item) {{
      if (hasSummaryValue(item?.development_hours)) {{
        return Number(item.development_hours || 0);
      }}
      if (hasSummaryValue(item?.report_year_hours)) {{
        return Number(item.report_year_hours || 0);
      }}
      return null;
    }}

    function getSummaryForecastRemainingHours(group) {{
      if (hasSummaryValue(group?.development_forecast_remaining_hours)) {{
        return Number(group.development_forecast_remaining_hours || 0);
      }}
      if (!hasSummaryValue(group?.development_forecast_year_hours)) {{
        return null;
      }}
      return Number(group.development_forecast_year_hours || 0) - Number(group?.development_spent_hours_year_average || 0);
    }}

    function getSummaryImbalanceHours(group) {{
      if (!hasSummaryValue(group?.development_forecast_year_hours) || !hasSummaryValue(group?.report_year_limit_hours)) {{
        return null;
      }}
      return Number(group.development_forecast_year_hours || 0) - Number(group.report_year_limit_hours || 0);
    }}

    function wrapSummaryLink(content, projectId, redmineIdentifier = "", projectName = "") {{
      const href = buildPlanningProjectLink(projectId, redmineIdentifier, projectName);
      if (!href) {{
        return content;
      }}
      return `<a href="${{href}}" target="_blank" rel="noreferrer" style="color:inherit; text-decoration:none; border-bottom:1px dashed #b7c1cb;">${{content}}</a>`;
    }}

    function getProjectsSummaryItemClass(item) {{
      const classes = [];
      if (item?.question_flag) {{
        classes.push("summary-project-flagged");
      }}
      if (item?.is_closed) {{
        classes.push("summary-project-closed");
      }}
      return classes.join(" ");
    }}

    function wrapCustomSummaryLink(content, href) {{
      if (!href) {{
        return content;
      }}
      return `<a href="${{href}}" target="_blank" rel="noreferrer" style="color:inherit; text-decoration:none; border-bottom:1px dashed #b7c1cb;">${{content}}</a>`;
    }}

    function normalizeSummaryFilterValue(value) {{
      return String(value ?? "").trim().toLowerCase();
    }}

    function updateProjectsSummarySortIndicators() {{
      projectsSummaryHeaderCells.forEach((cell, index) => {{
        const key = projectsSummaryColumnKeys[index] || "";
        if (!key) {{
          return;
        }}
        cell.dataset.sortKey = key;
        const label = String(cell.dataset.label || cell.textContent || "").replace(/[↑↓]$/, "").trim();
        cell.dataset.label = label;
        const indicator = key === projectsSummarySortKey
          ? (projectsSummarySortDirection === "desc" ? " ↓" : " ↑")
          : "";
        cell.textContent = `${{label}}${{indicator}}`;
      }});
    }}

    function compareProjectsSummaryValues(leftValue, rightValue, key) {{
      if (projectsSummaryNumericKeys.has(key)) {{
        const leftNumber = Number(leftValue);
        const rightNumber = Number(rightValue);
        const leftMissing = !Number.isFinite(leftNumber);
        const rightMissing = !Number.isFinite(rightNumber);
        if (leftMissing && rightMissing) {{
          return 0;
        }}
        if (leftMissing) {{
          return 1;
        }}
        if (rightMissing) {{
          return -1;
        }}
        return leftNumber - rightNumber;
      }}

      const leftText = String(leftValue ?? "").trim().toLocaleLowerCase("ru");
      const rightText = String(rightValue ?? "").trim().toLocaleLowerCase("ru");
      if (!leftText && !rightText) {{
        return 0;
      }}
      if (!leftText) {{
        return 1;
      }}
      if (!rightText) {{
        return -1;
      }}
      return leftText.localeCompare(rightText, "ru");
    }}

    function populateProjectsSummaryDirectionFilter(groups) {{
      const directionSelect = document.querySelector('.summary-filter-input[data-filter-key="direction"]');
      if (!(directionSelect instanceof HTMLSelectElement)) {{
        return;
      }}
      const currentValue = String(projectsSummaryFilters.direction ?? directionSelect.value ?? "");
      const directions = new Set();
      for (const group of groups) {{
        for (const item of Array.isArray(group.items) ? group.items : []) {{
          const direction = String(item.direction ?? "").trim();
          if (direction) {{
            directions.add(direction);
          }}
        }}
      }}
      directionSelect.innerHTML = "";
      const allOption = document.createElement("option");
      allOption.value = "";
      allOption.textContent = projectsSummaryStrings.all;
      directionSelect.appendChild(allOption);
      const emptyOption = document.createElement("option");
      emptyOption.value = "__empty__";
      emptyOption.textContent = projectsSummaryStrings.empty;
      directionSelect.appendChild(emptyOption);
      for (const direction of Array.from(directions).sort((left, right) => left.localeCompare(right, "ru"))) {{
        const option = document.createElement("option");
        option.value = direction;
        option.textContent = direction;
        directionSelect.appendChild(option);
      }}
      directionSelect.value = currentValue === "__empty__" || directions.has(currentValue) ? currentValue : "";
      projectsSummaryFilters.direction = String(directionSelect.value || "");
      projectsSummaryFilterInputs = Array.from(document.querySelectorAll(".summary-filter-input"));
    }}

    function applyProjectsSummaryFilters(groups) {{
      const normalizedFilters = Object.fromEntries(
        Object.entries(projectsSummaryFilters).map(([key, value]) => [key, normalizeSummaryFilterValue(value)])
      );
      const hasFilters = Object.values(normalizedFilters).some(Boolean);
      if (!hasFilters) {{
        return groups;
      }}

      return groups
        .map((group) => {{
          const groupIdentifier = String(group.redmine_identifier ?? "");
          const factValue = String(group.development_spent_hours_year_average ?? "");
          const forecastYearValue = String(group.development_forecast_year_hours ?? "");
          const forecastRemainingValue = String(getSummaryForecastRemainingHours(group) ?? "");
          const remainingValue = String(group.development_remaining_hours ?? "");
          const imbalanceValue = String(getSummaryImbalanceHours(group) ?? "");
          const limitValue = String(group.development_limit_hours ?? "");
          const reportYearLimitValue = String(group.report_year_limit_hours ?? "");
          if (normalizedFilters.redmine_identifier && !normalizeSummaryFilterValue(groupIdentifier).includes(normalizedFilters.redmine_identifier)) {{
            return null;
          }}
          if (normalizedFilters.development_spent_hours_year_average && !normalizeSummaryFilterValue(factValue).includes(normalizedFilters.development_spent_hours_year_average)) {{
            return null;
          }}
          if (normalizedFilters.development_forecast_year_hours && !normalizeSummaryFilterValue(forecastYearValue).includes(normalizedFilters.development_forecast_year_hours)) {{
            return null;
          }}
          if (normalizedFilters.development_forecast_remaining_hours && !normalizeSummaryFilterValue(forecastRemainingValue).includes(normalizedFilters.development_forecast_remaining_hours)) {{
            return null;
          }}
          if (normalizedFilters.development_remaining_hours && !normalizeSummaryFilterValue(remainingValue).includes(normalizedFilters.development_remaining_hours)) {{
            return null;
          }}
          if (normalizedFilters.development_imbalance_hours && !normalizeSummaryFilterValue(imbalanceValue).includes(normalizedFilters.development_imbalance_hours)) {{
            return null;
          }}
          if (normalizedFilters.development_limit_hours && !normalizeSummaryFilterValue(limitValue).includes(normalizedFilters.development_limit_hours)) {{
            return null;
          }}
          if (normalizedFilters.report_year_limit_hours && !normalizeSummaryFilterValue(reportYearLimitValue).includes(normalizedFilters.report_year_limit_hours)) {{
            return null;
          }}

          const visibleItems = (Array.isArray(group.items) ? group.items : []).filter((item) => {{
            const fieldMap = {{
              direction: item.direction,
              customer: item.customer,
              project_name: item.project_name,
              pm_name: item.pm_name,
              is_closed: item.is_closed,
              report_year_hours: item.report_year_hours,
              development_hours: item.development_hours,
            }};
            return Object.entries(fieldMap).every(([key, rawValue]) => {{
              const filterValue = normalizedFilters[key];
              if (!filterValue) {{
                return true;
              }}
              if (key === "direction" && filterValue === "__empty__") {{
                return !String(rawValue ?? "").trim();
              }}
              if (key === "is_closed") {{
                if (rawValue === null || rawValue === undefined || rawValue === "") {{
                  return false;
                }}
                return String(Boolean(rawValue)) === filterValue;
              }}
              return normalizeSummaryFilterValue(rawValue).includes(filterValue);
            }});
          }});

          if (!visibleItems.length) {{
            return null;
          }}

          const hasDevelopmentLimitValues = visibleItems.some((item) => getSummaryDevelopmentLimitItemHours(item) !== null);
          const hasReportYearLimitValues = visibleItems.some((item) => getSummaryReportYearLimitItemHours(item) !== null);
          const developmentLimitHours = hasDevelopmentLimitValues
            ? visibleItems.reduce((sum, item) => sum + Number(getSummaryDevelopmentLimitItemHours(item) || 0), 0)
            : null;
          const reportYearLimitHours = hasReportYearLimitValues
            ? visibleItems.reduce((sum, item) => sum + Number(getSummaryReportYearLimitItemHours(item) || 0), 0)
            : null;
          const forecastRemainingHours = getSummaryForecastRemainingHours(group);

          return {{
            ...group,
            items: visibleItems,
            source_row_span: Number(group.row_span || (Array.isArray(group.items) ? group.items.length : 0)),
            row_span: visibleItems.length,
            development_limit_hours: developmentLimitHours,
            report_year_limit_hours: reportYearLimitHours,
            development_forecast_remaining_hours: forecastRemainingHours,
            development_imbalance_hours: getSummaryImbalanceHours({{
              ...group,
              development_forecast_remaining_hours: forecastRemainingHours,
              report_year_limit_hours: reportYearLimitHours,
            }}),
          }};
        }})
        .filter(Boolean);
    }}

    function sortProjectsSummaryGroups(groups) {{
      const sortedGroups = groups.map((group) => {{
        const clonedItems = Array.isArray(group.items) ? [...group.items] : [];
        return {{
          ...group,
          items: clonedItems,
        }};
      }});

      if (!projectsSummarySortKey || !projectsSummarySortableKeys.has(projectsSummarySortKey)) {{
        return sortedGroups;
      }}

      const sortMultiplier = projectsSummarySortDirection === "desc" ? -1 : 1;

      if (projectsSummaryItemKeys.has(projectsSummarySortKey)) {{
        sortedGroups.forEach((group) => {{
          group.items.sort((left, right) => (
            compareProjectsSummaryValues(left?.[projectsSummarySortKey], right?.[projectsSummarySortKey], projectsSummarySortKey) * sortMultiplier
          ));
          group.row_span = group.items.length;
          const hasLimitValues = group.items.some((item) => getSummaryDevelopmentLimitItemHours(item) !== null);
          const hasReportYearValues = group.items.some((item) => getSummaryReportYearLimitItemHours(item) !== null);
          group.development_limit_hours = hasLimitValues
            ? group.items.reduce((sum, item) => sum + Number(getSummaryDevelopmentLimitItemHours(item) || 0), 0)
            : null;
          group.report_year_limit_hours = hasReportYearValues
            ? group.items.reduce((sum, item) => sum + Number(getSummaryReportYearLimitItemHours(item) || 0), 0)
            : null;
          group.development_forecast_remaining_hours = getSummaryForecastRemainingHours(group);
          group.development_imbalance_hours = getSummaryImbalanceHours(group);
        }});
      }}

      sortedGroups.sort((left, right) => {{
        const leftValue = projectsSummaryItemKeys.has(projectsSummarySortKey)
          ? left?.items?.[0]?.[projectsSummarySortKey]
          : left?.[projectsSummarySortKey];
        const rightValue = projectsSummaryItemKeys.has(projectsSummarySortKey)
          ? right?.items?.[0]?.[projectsSummarySortKey]
          : right?.[projectsSummarySortKey];
        const primary = compareProjectsSummaryValues(leftValue, rightValue, projectsSummarySortKey);
        if (primary !== 0) {{
          return primary * sortMultiplier;
        }}
        return compareProjectsSummaryValues(left?.redmine_identifier, right?.redmine_identifier, "redmine_identifier");
      }});

      return sortedGroups;
    }}

    function refreshProjectsSummaryView() {{
      const filteredGroups = applyProjectsSummaryFilters(allProjectsSummaryGroups);
      const visibleGroups = sortProjectsSummaryGroups(filteredGroups);
      const rowsCount = visibleGroups.reduce((sum, group) => sum + Number(group.row_span || 0), 0);
      projectsSummaryMeta.textContent = `Р”Р°С‚Р° РѕС‚С‡РµС‚Р°: ${{currentProjectsSummaryReportDate}}. Р“РѕРґ РѕС‚С‡РµС‚Р°: ${{currentProjectsSummaryReportYear || "вЂ”"}}. Р“СЂСѓРїРї: ${{visibleGroups.length}}. РЎС‚СЂРѕРє: ${{rowsCount}}.`;
      projectsSummaryMeta.textContent = buildProjectsSummaryMetaText(visibleGroups.length, rowsCount);
      updateProjectsSummarySortIndicators();
      renderProjectsSummaryRows(visibleGroups);
      renderProjectsSummaryTotals(visibleGroups);
      syncProjectsSummaryStickyOffsets();
    }}

    function renderProjectsSummaryRows(groups) {{
      if (!groups.length) {{
        projectsSummaryTableBody.innerHTML = `<tr><td colspan="15" class="empty-state">${{projectsSummaryStrings.noRows}}</td></tr>`;
        if (projectsSummaryTableFoot) {{
          projectsSummaryTableFoot.innerHTML = "";
        }}
        return;
      }}

      projectsSummaryTableBody.innerHTML = groups.map((group) => {{
        const items = Array.isArray(group.items) ? group.items : [];
        const rowSpan = Number(group.row_span || items.length || 1);
        const sourceRowSpan = Number(group.source_row_span || rowSpan || 1);
        const factIsFiltered = sourceRowSpan > rowSpan;
        const groupIdentifier = String(group.redmine_identifier ?? "");
        const groupProjectRedmineId = String(group.project_redmine_id ?? "");
        const groupLinkProjectId = items.length === 1 ? items[0].id : "";
        const groupProjectName = String(items[0]?.link_project_name ?? items[0]?.project_name ?? "");
        const snapshotIssuesHref = buildSnapshotIssuesLink(groupProjectRedmineId);
        const groupClosedClass = group.is_closed ? " summary-project-closed" : "";
        const identifierCell = `<td class="mono group-cell${{groupClosedClass}}" rowspan="${{rowSpan}}">${{formatSummaryText(group.redmine_identifier)}}</td>`;
        const factContent = wrapCustomSummaryLink(
          formatSummaryHours(group.development_spent_hours_year_average),
          hasSummaryValue(group.development_spent_hours_year_average) ? snapshotIssuesHref : "",
        );
        const factLabel = factIsFiltered
          ? `<span style="color:#8a97a5;">${{factContent}} (${{projectsSummaryStrings.factFiltered}})</span>`
          : factContent;
        const factCell = `<td class="group-cell${{groupClosedClass}}" rowspan="${{rowSpan}}">${{factLabel}}</td>`;
        const forecastYearCell = `<td class="group-cell${{groupClosedClass}}" rowspan="${{rowSpan}}">${{formatSummaryHours(group.development_forecast_year_hours)}}</td>`;
        const forecastRemainingCell = `<td class="group-cell${{groupClosedClass}}" rowspan="${{rowSpan}}">${{formatSummaryHours(getSummaryForecastRemainingHours(group))}}</td>`;
        const remainingCell = `<td class="group-cell${{groupClosedClass}}" rowspan="${{rowSpan}}">${{formatSummaryHours(group.development_remaining_hours)}}</td>`;
        const imbalanceCell = `<td class="group-cell${{groupClosedClass}}" rowspan="${{rowSpan}}">${{formatSummaryHours(getSummaryImbalanceHours(group))}}</td>`;
        const limitCellVerticalClass = rowSpan > 1 ? "summary-limit-cell-merged" : "summary-limit-cell-single";
        const limitCell = `<td class="group-cell ${{limitCellVerticalClass}}${{groupClosedClass}}" rowspan="${{rowSpan}}">${{hasSummaryValue(group.development_limit_hours) ? wrapSummaryLink(formatSummaryHours(group.development_limit_hours), groupLinkProjectId, groupIdentifier, groupProjectName) : formatSummaryHours(group.development_limit_hours)}}</td>`;
        const reportYearLimitCell = `<td class="group-cell ${{limitCellVerticalClass}}${{groupClosedClass}}" rowspan="${{rowSpan}}">${{hasSummaryValue(group.report_year_limit_hours) ? wrapSummaryLink(formatSummaryHours(group.report_year_limit_hours), groupLinkProjectId, groupIdentifier, groupProjectName) : formatSummaryHours(group.report_year_limit_hours)}}</td>`;
        return items.map((item, index) => `
          <tr>
            ${{index === 0 ? identifierCell : ""}}
            ${{index === 0 ? factCell : ""}}
            ${{index === 0 ? forecastYearCell : ""}}
            ${{index === 0 ? forecastRemainingCell : ""}}
            ${{index === 0 ? remainingCell : ""}}
            ${{index === 0 ? imbalanceCell : ""}}
            <td class="${{getProjectsSummaryItemClass(item)}}">${{formatSummaryText(item.direction)}}</td>
            <td class="${{getProjectsSummaryItemClass(item)}}">${{formatSummaryText(item.customer)}}</td>
            <td class="${{getProjectsSummaryItemClass(item)}}">${{wrapSummaryLink(formatSummaryText(item.project_name), item.id, groupIdentifier, item.link_project_name)}}</td>
            <td class="${{getProjectsSummaryItemClass(item)}}">${{formatSummaryText(item.pm_name)}}</td>
            <td class="${{getProjectsSummaryItemClass(item)}}">${{formatSummaryBoolean(item.is_closed)}}</td>
            ${{index === 0 ? limitCell : ""}}
            ${{index === 0 ? reportYearLimitCell : ""}}
            <td class="${{getProjectsSummaryItemClass(item)}}">${{hasSummaryValue(item.development_hours) ? wrapSummaryLink(formatSummaryHours(item.development_hours), item.id, groupIdentifier, item.link_project_name) : formatSummaryHours(item.development_hours)}}</td>
            <td class="${{getProjectsSummaryItemClass(item)}}">${{hasSummaryValue(item.report_year_hours) ? wrapSummaryLink(formatSummaryHours(item.report_year_hours), item.id, groupIdentifier, item.link_project_name) : formatSummaryHours(item.report_year_hours)}}</td>
          </tr>
        `).join("");
      }}).join("");
    }}

    function renderProjectsSummaryTotals(groups) {{
      if (!(projectsSummaryTableFoot instanceof HTMLElement)) {{
        return;
      }}
      if (!groups.length) {{
        projectsSummaryTableFoot.innerHTML = "";
        return;
      }}

      let factTotal = 0;
      let factHasValues = false;
      let forecastYearTotal = 0;
      let forecastYearHasValues = false;
      let forecastRemainingTotal = 0;
      let forecastRemainingHasValues = false;
      let remainingTotal = 0;
      let remainingHasValues = false;
      let imbalanceTotal = 0;
      let imbalanceHasValues = false;
      let limitTotal = 0;
      let limitHasValues = false;
      let reportYearLimitTotal = 0;
      let reportYearLimitHasValues = false;
      let reportYearTotal = 0;
      let reportYearHasValues = false;
      let developmentTotal = 0;
      let developmentHasValues = false;

      for (const group of groups) {{
        const factValue = Number(group?.development_spent_hours_year_average);
        if (Number.isFinite(factValue)) {{
          factTotal += factValue;
          factHasValues = true;
        }}

        const forecastYearValue = Number(group?.development_forecast_year_hours);
        if (Number.isFinite(forecastYearValue)) {{
          forecastYearTotal += forecastYearValue;
          forecastYearHasValues = true;
        }}

        const forecastRemainingValue = Number(getSummaryForecastRemainingHours(group));
        if (Number.isFinite(forecastRemainingValue)) {{
          forecastRemainingTotal += forecastRemainingValue;
          forecastRemainingHasValues = true;
        }}

        const remainingValue = Number(group?.development_remaining_hours);
        if (Number.isFinite(remainingValue)) {{
          remainingTotal += remainingValue;
          remainingHasValues = true;
        }}

        const imbalanceValue = Number(getSummaryImbalanceHours(group));
        if (Number.isFinite(imbalanceValue)) {{
          imbalanceTotal += imbalanceValue;
          imbalanceHasValues = true;
        }}

        const limitValue = Number(group?.development_limit_hours);
        if (Number.isFinite(limitValue)) {{
          limitTotal += limitValue;
          limitHasValues = true;
        }}

        const reportYearLimitValue = Number(group?.report_year_limit_hours);
        if (Number.isFinite(reportYearLimitValue)) {{
          reportYearLimitTotal += reportYearLimitValue;
          reportYearLimitHasValues = true;
        }}

        for (const item of Array.isArray(group?.items) ? group.items : []) {{
          const reportYearValue = Number(item?.report_year_hours);
          if (Number.isFinite(reportYearValue)) {{
            reportYearTotal += reportYearValue;
            reportYearHasValues = true;
          }}

          const developmentValue = Number(item?.development_hours);
          if (Number.isFinite(developmentValue)) {{
            developmentTotal += developmentValue;
            developmentHasValues = true;
          }}
        }}
      }}

      projectsSummaryTableFoot.innerHTML = `
        <tr>
          <td class="totals-label-cell mono">Итого</td>
          <td>${{formatSummaryTotal(factHasValues ? factTotal : null)}}</td>
          <td>${{formatSummaryTotal(forecastYearHasValues ? forecastYearTotal : null)}}</td>
          <td>${{formatSummaryTotal(forecastRemainingHasValues ? forecastRemainingTotal : null)}}</td>
          <td>${{formatSummaryTotal(remainingHasValues ? remainingTotal : null)}}</td>
          <td>${{formatSummaryTotal(imbalanceHasValues ? imbalanceTotal : null)}}</td>
          <td class="totals-spacer-cell" colspan="5"></td>
          <td>${{formatSummaryTotal(limitHasValues ? limitTotal : null)}}</td>
          <td>${{formatSummaryTotal(reportYearLimitHasValues ? reportYearLimitTotal : null)}}</td>
          <td>${{formatSummaryTotal(developmentHasValues ? developmentTotal : null)}}</td>
          <td>${{formatSummaryTotal(reportYearHasValues ? reportYearTotal : null)}}</td>
        </tr>
      `;
    }}

    function buildProjectsSummaryParams() {{
      const params = new URLSearchParams();
      params.set("report_date", String(projectsSummaryDateInput.value || "{todayIso}"));
      params.set("enabled_only", projectsSummaryEnabledOnlyCheckbox?.checked ? "true" : "false");
      params.set("versioned_on_report_date", projectsSummaryVersionedCheckbox?.checked ? "true" : "false");
      return params;
    }}

    async function loadProjectsSummary(showOverlay = false) {{
      if (showOverlay) {{
        setProjectsSummaryLoading(true);
      }}
      projectsSummaryMeta.textContent = projectsSummaryStrings.loading;
      projectsSummaryTableBody.innerHTML = `<tr><td colspan="15" class="empty-state">${{projectsSummaryStrings.loading}}</td></tr>`;
      if (projectsSummaryTableFoot) {{
        projectsSummaryTableFoot.innerHTML = "";
      }}
      const params = buildProjectsSummaryParams();

      try {{
        const response = await fetch(`/api/projects-summary-v2?${{params.toString()}}`);
        const payload = await response.json();
        if (!response.ok) {{
          throw new Error(payload.detail || "Не удалось загрузить сводку по проектам.");
        }}

        currentProjectsSummaryReportDate = String(payload.report_date || projectsSummaryDateInput.value || "{todayIso}");
        currentProjectsSummaryReportYear = String(payload.report_year || currentProjectsSummaryReportDate.slice(0, 4) || "");
        allProjectsSummaryGroups = Array.isArray(payload.groups) ? payload.groups : [];
        populateProjectsSummaryDirectionFilter(allProjectsSummaryGroups);
        refreshProjectsSummaryView();
      }} catch (error) {{
        projectsSummaryMeta.textContent = projectsSummaryStrings.error;
        projectsSummaryTableBody.innerHTML = `<tr><td colspan="15" class="empty-state">${{projectsSummaryStrings.loadFailed}}</td></tr>`;
        if (projectsSummaryTableFoot) {{
          projectsSummaryTableFoot.innerHTML = "";
        }}
      }} finally {{
        if (showOverlay) {{
          setProjectsSummaryLoading(false);
        }}
      }}
    }}

    projectsSummaryRefreshButton?.addEventListener("click", () => loadProjectsSummary(true));
    exportProjectsSummaryButton?.addEventListener("click", () => {{
      const params = buildProjectsSummaryParams();
      window.location.href = `/api/projects-summary/export.csv?${{params.toString()}}`;
    }});
    resetProjectsSummaryFiltersButton?.addEventListener("click", () => {{
      projectsSummaryFilters = {{}};
      projectsSummarySortKey = "";
      projectsSummarySortDirection = "asc";
      projectsSummaryEnabledOnlyCheckbox.checked = true;
      projectsSummaryVersionedCheckbox.checked = false;
      projectsSummaryFilterInputs.forEach((input) => {{
        input.value = "";
      }});
      loadProjectsSummary(true);
    }});
    projectsSummaryFilterInputs.forEach((input) => {{
      const key = String(input.dataset.filterKey || "");
      projectsSummaryFilters[key] = String(input.value || "");
      input.addEventListener("input", () => {{
        projectsSummaryFilters[key] = String(input.value || "");
        refreshProjectsSummaryView();
      }});
    }});

    projectsSummaryHeaderCells.forEach((cell, index) => {{
      const key = projectsSummaryColumnKeys[index] || "";
      if (!key) {{
        return;
      }}
      cell.dataset.sortKey = key;
      cell.addEventListener("click", () => {{
        if (projectsSummarySortKey === key) {{
          projectsSummarySortDirection = projectsSummarySortDirection === "asc" ? "desc" : "asc";
        }} else {{
          projectsSummarySortKey = key;
          projectsSummarySortDirection = "asc";
        }}
        refreshProjectsSummaryView();
      }});
    }});

    document.addEventListener("change", (event) => {{
      const target = event.target;
      if (!(target instanceof Element) || !target.classList.contains("summary-filter-input")) {{
        return;
      }}
      const key = String(target.getAttribute("data-filter-key") || "");
      projectsSummaryFilters[key] = String(target.value || "");
      refreshProjectsSummaryView();
    }});

    document.addEventListener("input", (event) => {{
      const target = event.target;
      if (!(target instanceof Element) || !target.classList.contains("summary-filter-input")) {{
        return;
      }}
      const key = String(target.getAttribute("data-filter-key") || "");
      projectsSummaryFilters[key] = String(target.value || "");
      refreshProjectsSummaryView();
    }});

    updateProjectsSummarySortIndicators();
    window.addEventListener("resize", syncProjectsSummaryStickyOffsets);

    loadProjectsSummary();
  </script>
</body>
</html>"""


WEEKLY_FEATURE_METRIC_OPTIONS = [
    ("fact_dev_bug_to_base", "факт по разработке и ошибкам / база"),
    ("bug_fact_to_dev_fact", "факт по ошибкам / факт по разработке"),
    ("dev_fact_to_base", "факт по разработке / база"),
    ("dev_fact_to_plan", "факт по разработке / план"),
    ("plan_to_base", "план / база"),
]
WEEKLY_FEATURE_METRIC_LABELS = dict(WEEKLY_FEATURE_METRIC_OPTIONS)


def normalizeWeeklyFeatureMetricKey(metricKey: str | None) -> str:
    resolvedKey = str(metricKey or "").strip()
    if resolvedKey in WEEKLY_FEATURE_METRIC_LABELS:
        return resolvedKey
    return WEEKLY_FEATURE_METRIC_OPTIONS[0][0]


def normalizeWeeklyFeatureChartYMax(rawValue: str | float | int | None) -> float | None:
    valueText = str(rawValue or "").strip().replace(",", ".")
    if not valueText:
        return None
    try:
        value = float(valueText)
    except ValueError:
        return None
    if value <= 0:
        return None
    return value


def _weeklyFeatureMetricParts(row: dict[str, object], metricKey: str) -> tuple[float, float]:
    baselineHours = float(row.get("baseline_hours") or 0)
    developmentPlanHours = float(row.get("development_plan_hours") or 0)
    developmentFactHours = float(row.get("development_fact_hours") or 0)
    bugFactHours = float(row.get("bug_fact_hours") or 0)

    if metricKey == "bug_fact_to_dev_fact":
        return bugFactHours, developmentFactHours
    if metricKey == "dev_fact_to_base":
        return developmentFactHours, baselineHours
    if metricKey == "dev_fact_to_plan":
        return developmentFactHours, developmentPlanHours
    if metricKey == "plan_to_base":
        return developmentPlanHours, baselineHours
    return developmentFactHours + bugFactHours, baselineHours


def _formatWeeklyFeatureChartDate(value: str) -> str:
    try:
        return date.fromisoformat(value).strftime("%d.%m")
    except ValueError:
        return value


def _formatWeeklyFeatureChartValue(value: float) -> str:
    return f"{value:.1f}".replace(".", ",")


def buildWeeklyFeatureMetricChartHtml(
    trendPayload: dict[str, object],
    metricKey: str,
    hiddenProjectKeys: set[str] | None = None,
    trendError: str = "",
    yMax: float | None = None,
) -> str:
    if trendError:
        return (
            '<section class="chart-panel">'
            "<h2>График выбранного параметра</h2>"
            f'<p class="empty-cell">Не удалось построить график: {escape(trendError)}</p>'
            "</section>"
        )

    trendDates = [str(value) for value in trendPayload.get("trend_dates") or []]
    rows = [row for row in trendPayload.get("rows") or [] if isinstance(row, dict)]
    if not trendDates or not rows:
        return (
            '<section class="chart-panel">'
            "<h2>График выбранного параметра</h2>"
            '<p class="empty-cell">Нет данных для графика с начала года.</p>'
            "</section>"
        )

    projectSeries: dict[str, dict[str, object]] = {}
    for row in rows:
        projectKey = str(row.get("project_redmine_id") or row.get("project_identifier") or row.get("project_name") or "")
        if not projectKey:
            continue
        series = projectSeries.setdefault(
            projectKey,
            {
                "name": str(row.get("project_name") or projectKey),
                "values": {},
                "no_data_dates": set(),
            },
        )
        dateValue = str(row.get("captured_for_date") or "")
        numerator, denominator = _weeklyFeatureMetricParts(row, metricKey)
        if denominator <= 0:
            noDataDates = series.get("no_data_dates")
            if isinstance(noDataDates, set) and dateValue:
                noDataDates.add(dateValue)
            continue
        value = numerator / denominator * 100
        valuesByDate = series["values"]
        if isinstance(valuesByDate, dict) and dateValue:
            valuesByDate[dateValue] = value

    allValues = [
        float(value)
        for series in projectSeries.values()
        for value in (series.get("values") or {}).values()
        if value is not None
    ]
    hasNoDataPoints = any(series.get("no_data_dates") for series in projectSeries.values())
    if not allValues and not hasNoDataPoints:
        return (
            '<section class="chart-panel">'
            "<h2>График выбранного параметра</h2>"
            '<p class="empty-cell">Нет точек с ненулевым знаменателем для выбранного параметра.</p>'
            "</section>"
        )

    svgWidth = 1180
    svgHeight = 430
    marginLeft = 64
    marginRight = 24
    marginTop = 26
    marginBottom = 68
    plotWidth = svgWidth - marginLeft - marginRight
    plotHeight = svgHeight - marginTop - marginBottom
    rawMax = max(allValues) if allValues else 0.0
    if yMax is not None and yMax > 0:
        chartMax = float(yMax)
    else:
        chartMax = max(10.0, (((rawMax * 1.12) // 10) + 1) * 10)
        if rawMax <= 100:
            chartMax = max(100.0, chartMax)

    def xForIndex(index: int) -> float:
        if len(trendDates) <= 1:
            return marginLeft + plotWidth / 2
        return marginLeft + plotWidth * index / (len(trendDates) - 1)

    def yForValue(value: float) -> float:
        boundedValue = min(max(value, 0.0), chartMax)
        return marginTop + plotHeight - (boundedValue / chartMax * plotHeight)

    palette = [
        "#375D77",
        "#FF6C0E",
        "#52CEE6",
        "#FFC600",
        "#2F8F6B",
        "#B45F06",
        "#7A6BB7",
        "#D9534F",
        "#4A90A4",
        "#8C6D31",
    ]

    hiddenProjectKeys = hiddenProjectKeys or set()
    svgParts: list[str] = [
        f'<svg class="weekly-feature-chart" viewBox="0 0 {svgWidth} {svgHeight}" role="img" aria-label="График выбранного параметра">',
        f'<rect x="0" y="0" width="{svgWidth}" height="{svgHeight}" rx="12" fill="#ffffff"/>',
        f'<line x1="{marginLeft}" y1="{marginTop + plotHeight}" x2="{marginLeft + plotWidth}" y2="{marginTop + plotHeight}" stroke="#d9e5eb"/>',
        f'<line x1="{marginLeft}" y1="{marginTop}" x2="{marginLeft}" y2="{marginTop + plotHeight}" stroke="#d9e5eb"/>',
    ]

    for tickIndex in range(5):
        value = chartMax * tickIndex / 4
        y = yForValue(value)
        svgParts.append(f'<line x1="{marginLeft}" y1="{y:.2f}" x2="{marginLeft + plotWidth}" y2="{y:.2f}" stroke="#eef3f5"/>')
        svgParts.append(
            f'<text x="{marginLeft - 10}" y="{y + 4:.2f}" text-anchor="end" class="chart-axis-label">'
            f'{escape(_formatWeeklyFeatureChartValue(value))}%</text>'
        )

    labelStep = max(1, len(trendDates) // 10)
    for index, dateValue in enumerate(trendDates):
        if index % labelStep != 0 and index != len(trendDates) - 1:
            continue
        x = xForIndex(index)
        svgParts.append(f'<line x1="{x:.2f}" y1="{marginTop + plotHeight}" x2="{x:.2f}" y2="{marginTop + plotHeight + 5}" stroke="#d9e5eb"/>')
        svgParts.append(
            f'<text x="{x:.2f}" y="{marginTop + plotHeight + 24}" text-anchor="middle" class="chart-axis-label">'
            f'{escape(_formatWeeklyFeatureChartDate(dateValue))}</text>'
        )

    legendParts: list[str] = []
    for projectIndex, (projectKey, series) in enumerate(
        sorted(projectSeries.items(), key=lambda item: str(item[1].get("name") or "").lower())
    ):
        valuesByDate = series.get("values") if isinstance(series.get("values"), dict) else {}
        noDataDates = series.get("no_data_dates") if isinstance(series.get("no_data_dates"), set) else set()
        points: list[tuple[float, float, float, str]] = []
        noDataPoints: list[tuple[float, float, str]] = []
        for dateIndex, dateValue in enumerate(trendDates):
            value = valuesByDate.get(dateValue) if isinstance(valuesByDate, dict) else None
            if value is not None:
                points.append((xForIndex(dateIndex), yForValue(float(value)), float(value), dateValue))
            elif dateValue in noDataDates:
                noDataPoints.append((xForIndex(dateIndex), yForValue(0), dateValue))
        if not points and not noDataPoints:
            continue
        color = palette[projectIndex % len(palette)]
        isHidden = str(projectKey) in hiddenProjectKeys
        hiddenClass = " is-hidden" if isHidden else ""
        escapedProjectKey = escape(str(projectKey))
        escapedProjectName = escape(str(series.get("name") or projectKey))
        if points:
            pathData = " ".join(
                f"{'M' if pointIndex == 0 else 'L'} {x:.2f} {y:.2f}"
                for pointIndex, (x, y, _value, _dateValue) in enumerate(points)
            )
            svgParts.append(
                f'<path class="chart-series{hiddenClass}" data-project-key="{escapedProjectKey}" '
                f'd="{pathData}" fill="none" stroke="{color}" stroke-width="2.2" stroke-linejoin="round" stroke-linecap="round"/>'
            )
        for x, y, value, pointDate in points:
            formattedValue = _formatWeeklyFeatureChartValue(value)
            svgParts.append(
                f'<circle class="chart-point{hiddenClass}" data-project-key="{escapedProjectKey}" '
                f'data-project-name="{escapedProjectName}" data-value="{escape(formattedValue)}" '
                f'data-date="{escape(_formatWeeklyFeatureChartDate(pointDate))}" '
                f'cx="{x:.2f}" cy="{y:.2f}" r="3.2" fill="{color}">'
                f'<title>{escapedProjectName}: {escape(formattedValue)}%</title>'
                "</circle>"
            )
        for x, y, pointDate in noDataPoints:
            svgParts.append(
                f'<circle class="chart-point chart-point-no-data{hiddenClass}" data-project-key="{escapedProjectKey}" '
                f'data-project-name="{escapedProjectName}" data-value="нет данных" '
                f'data-date="{escape(_formatWeeklyFeatureChartDate(pointDate))}" '
                f'cx="{x:.2f}" cy="{y:.2f}" r="4.2" fill="#ffffff" stroke="{color}" stroke-width="2" stroke-dasharray="2 2">'
                f'<title>{escapedProjectName}: нет данных, знаменатель равен 0</title>'
                "</circle>"
            )
        legendParts.append(
            f'<label class="chart-legend-item{" is-muted" if isHidden else ""}">'
            f'<input class="chart-project-toggle" type="checkbox" data-project-key="{escapedProjectKey}"{" checked" if not isHidden else ""}>'
            f'<span class="chart-legend-swatch" style="background:{color}"></span>'
            f'{escapedProjectName}'
            "</label>"
        )

    svgParts.append("</svg>")
    metricLabel = WEEKLY_FEATURE_METRIC_LABELS.get(metricKey, WEEKLY_FEATURE_METRIC_LABELS[WEEKLY_FEATURE_METRIC_OPTIONS[0][0]])
    return (
        '<section class="chart-panel">'
        "<h2>График выбранного параметра</h2>"
        f'<p class="chart-note">Параметр: {escape(metricLabel)}. Значения показаны в процентах. '
        "Для каждой точки числитель и знаменатель суммируются только по Feature проекта, которые за неделю к этой дате стали Готов*, Закрыта, Решена или Отказ.</p>"
        '<div class="chart-scroll">'
        + "".join(svgParts)
        + "</div>"
        f'<div class="chart-legend">{"".join(legendParts)}</div>'
        "</section>"
    )


def buildWeeklyFeatureMetricChartPlaceholderHtml() -> str:
    return (
        '<section class="chart-panel">'
        "<h2>График выбранного параметра</h2>"
        '<p class="empty-cell">'
        "График не обновлялся. Для построения или перерисовки нажмите «Показать» в параметрах графика."
        "</p>"
        "</section>"
    )


def buildWeeklyReportPage(capturedForDate: str | None = None) -> str:
    payload = listWeeklyClosedTasksReport(capturedForDate)
    availableDates = [str(value) for value in payload.get("available_dates") or []]
    selectedDate = str(payload.get("selected_date") or "")
    rows = list(payload.get("rows") or [])
    redmineIssueUrlBase = f"{(config.redmineUrl or 'https://redmine.sms-it.ru').rstrip('/')}/issues/"
    dateOptions = "".join(
        f'<option value="{escape(dateValue)}"{" selected" if dateValue == selectedDate else ""}>{escape(dateValue)}</option>'
        for dateValue in availableDates
    )
    serializedRows: list[dict[str, object]] = []
    for row in rows:
        issueId = str(row.get("issue_redmine_id") or "").strip()
        serializedRows.append(
            {
                "project_name": str(row.get("project_name") or "—"),
                "project_identifier": str(row.get("project_identifier") or ""),
                "previous_captured_for_date": str(row.get("previous_captured_for_date") or "—"),
                "issue_redmine_id": issueId,
                "issue_url": f"{redmineIssueUrlBase}{quote(issueId)}" if issueId.isdigit() else "",
                "subject": str(row.get("subject") or "—"),
                "tracker_name": str(row.get("tracker_name") or "—"),
                "previous_status_name": str(row.get("previous_status_name") or "—"),
                "status_name": str(row.get("status_name") or "—"),
                "baseline_estimate_hours": row.get("baseline_estimate_hours"),
                "estimated_hours": row.get("estimated_hours"),
                "risk_estimate_hours": row.get("risk_estimate_hours"),
                "spent_hours": row.get("spent_hours"),
                "first_spent_on": str(row.get("first_spent_on") or "—"),
            }
        )

    rowsJson = json.dumps(serializedRows, ensure_ascii=False, default=str).replace("</", "<\\/")
    return """<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Отчет за неделю</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
__LOCAL_GOLOS_FONT_CSS__
    :root {
      color-scheme: light;
      --bg: #ffffff;
      --panel: #ffffff;
      --panel-soft: #f5fafb;
      --line: #d9e5eb;
      --text: #16324a;
      --muted: #64798d;
      --blue: #375d77;
      --yellow: #ffc600;
      --cyan: #52cee6;
      --orange: #ff6c0e;
      --header: #eef6f7;
      --shadow: 0 14px 32px rgba(22, 50, 74, 0.08);
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: linear-gradient(180deg, #ffffff 0%, #f6fafc 100%);
      color: var(--text);
    }
    main {
      width: 100%;
      max-width: none;
      margin: 0 auto;
      padding: 24px 20px 48px;
    }
    .brand {
      display: inline-flex;
      width: 220px;
      min-height: 70px;
      align-items: center;
      margin-bottom: 12px;
    }
    .brand img { width: 100%; height: auto; display: block; }
    h1 {
      margin: 4px 0 8px;
      font-size: clamp(1.85rem, 4vw, 2.65rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }
    .lead {
      margin: 0 0 20px;
      color: var(--muted);
      line-height: 1.55;
    }
    .panel {
      border: 1px solid var(--line);
      border-radius: 12px;
      background: var(--panel);
      box-shadow: var(--shadow);
      padding: 16px;
      margin-bottom: 18px;
    }
    .toolbar {
      display: flex;
      flex-wrap: wrap;
      align-items: flex-end;
      gap: 12px;
    }
    label {
      display: flex;
      flex-direction: column;
      gap: 6px;
      font-weight: 700;
      color: var(--text);
    }
    input, select {
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 9px 10px;
      min-height: 40px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }
    .page-size-input { width: 120px; }
    button, .button-link {
      min-height: 40px;
      display: inline-flex;
      align-items: center;
      justify-content: center;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 9px 14px;
      font: inherit;
      font-weight: 700;
      color: var(--text);
      background: #eef2f5;
      text-decoration: none;
      cursor: pointer;
      white-space: nowrap;
    }
    .feature-report-button {
      background: var(--yellow);
      border-color: rgba(255, 198, 0, 0.55);
    }
    .meta {
      margin: 0 0 12px;
      color: var(--muted);
    }
    .table-wrap {
      width: 100%;
      max-height: calc(100vh - 295px);
      overflow: auto;
      border: 1px solid var(--line);
      border-radius: 10px;
      background: #ffffff;
    }
    table {
      width: 100%;
      min-width: 1680px;
      table-layout: fixed;
      border-collapse: separate;
      border-spacing: 0;
      background: #ffffff;
    }
    th, td {
      padding: 9px 10px;
      border-bottom: 1px solid var(--line);
      vertical-align: top;
      text-align: left;
      overflow-wrap: anywhere;
    }
    thead tr:first-child th {
      position: sticky;
      top: 0;
      z-index: 3;
      background: var(--header);
      color: #426179;
      text-transform: uppercase;
      font-size: 0.76rem;
      line-height: 1.18;
    }
    thead tr:nth-child(2) th {
      position: sticky;
      top: 44px;
      z-index: 2;
      background: #f6fafb;
      padding: 6px 8px;
    }
    .filter-input {
      width: 100%;
      min-height: 32px;
      padding: 5px 7px;
      border-radius: 6px;
      font-size: 0.84rem;
    }
    .project-col { width: 22ch; }
    .issue-col { width: 12ch; }
    .subject-col { width: 40ch; }
    .tracker-col { width: 18ch; }
    .status-col { width: 16ch; }
    .date-col { width: 15ch; }
    .hours-col { width: 14ch; }
    .number-cell { text-align: right; white-space: nowrap; }
    .mono { font-family: Consolas, "Courier New", monospace; white-space: nowrap; }
    .redmine-link {
      color: inherit;
      text-decoration: underline;
      text-decoration-style: dotted;
      text-decoration-color: rgba(55, 93, 119, 0.45);
      text-underline-offset: 4px;
    }
    .redmine-link:hover {
      color: var(--blue);
      text-decoration-color: var(--blue);
    }
    .empty-cell {
      padding: 24px;
      text-align: center;
      color: var(--muted);
    }
    .pager {
      display: flex;
      flex-wrap: wrap;
      align-items: center;
      gap: 10px;
      margin-top: 12px;
      color: var(--muted);
    }
  </style>
</head>
<body>
  <main>
    <a class="brand" href="/" aria-label="На главную">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Отчет за неделю</h1>
    <p class="lead">Задачи, которые за последнюю неделю к выбранному срезу сменили статус на «Закрыта» или «Решена». Сравнение выполняется с датой минус 7 дней или ближайшим более ранним срезом.</p>

    <section class="panel">
      <form class="toolbar" method="get">
        <label>Дата среза
          <select name="captured_for_date">__DATE_OPTIONS__</select>
        </label>
        <label>Записей на странице
          <input class="page-size-input" id="pageSizeInput" type="number" min="1" step="1" value="1000">
        </label>
        <button type="submit">Показать</button>
        <button id="exportExcelButton" type="button">Выгрузить в Excel</button>
        <a class="button-link feature-report-button" href="/weekly-closed-features">Отчет по фичам</a>
      </form>
    </section>

    <section class="panel">
      <p class="meta" id="weeklyReportMeta">Дата среза: __SELECTED_DATE__. Найдено задач: __ROW_COUNT__.</p>
      <div class="table-wrap">
        <table id="weeklyReportTable">
          <thead>
            <tr>
              <th class="project-col" data-sort-key="project_name">Проект Redmine</th>
              <th class="issue-col" data-sort-key="issue_redmine_id">ID задачи</th>
              <th class="subject-col" data-sort-key="subject">Тема задачи</th>
              <th class="tracker-col" data-sort-key="tracker_name">Трекер</th>
              <th class="date-col" data-sort-key="previous_captured_for_date">Опорный срез</th>
              <th class="status-col" data-sort-key="previous_status_name">Статус был</th>
              <th class="status-col" data-sort-key="status_name">Статус стал</th>
              <th class="hours-col" data-sort-key="baseline_estimate_hours">Базовая оценка</th>
              <th class="hours-col" data-sort-key="estimated_hours">План, ч</th>
              <th class="hours-col" data-sort-key="risk_estimate_hours">План с рисками, ч</th>
              <th class="hours-col" data-sort-key="spent_hours">Факт, ч</th>
              <th class="date-col" data-sort-key="first_spent_on">Дата первого списания</th>
            </tr>
            <tr>
              <th><input class="filter-input" data-filter-key="project_name" type="text"></th>
              <th><input class="filter-input" data-filter-key="issue_redmine_id" type="text"></th>
              <th><input class="filter-input" data-filter-key="subject" type="text"></th>
              <th><input class="filter-input" data-filter-key="tracker_name" type="text"></th>
              <th><input class="filter-input" data-filter-key="previous_captured_for_date" type="text"></th>
              <th><input class="filter-input" data-filter-key="previous_status_name" type="text"></th>
              <th><input class="filter-input" data-filter-key="status_name" type="text"></th>
              <th><input class="filter-input" data-filter-key="baseline_estimate_hours" type="text"></th>
              <th><input class="filter-input" data-filter-key="estimated_hours" type="text"></th>
              <th><input class="filter-input" data-filter-key="risk_estimate_hours" type="text"></th>
              <th><input class="filter-input" data-filter-key="spent_hours" type="text"></th>
              <th><input class="filter-input" data-filter-key="first_spent_on" type="text"></th>
            </tr>
          </thead>
          <tbody id="weeklyReportTableBody"></tbody>
        </table>
      </div>
      <div class="pager">
        <button id="prevPageButton" type="button">Назад</button>
        <span id="pageInfo">—</span>
        <button id="nextPageButton" type="button">Вперед</button>
      </div>
    </section>
  </main>
  <script>
    const weeklyReportRows = __ROWS_JSON__;
    const selectedDate = "__SELECTED_DATE_JS__";
    const tableBody = document.getElementById("weeklyReportTableBody");
    const pageSizeInput = document.getElementById("pageSizeInput");
    const pageInfo = document.getElementById("pageInfo");
    const prevPageButton = document.getElementById("prevPageButton");
    const nextPageButton = document.getElementById("nextPageButton");
    const exportExcelButton = document.getElementById("exportExcelButton");
    const filters = {};
    let currentPage = 1;
    let sortState = { key: "project_name", direction: "asc" };
    let currentFilteredRows = [];

    function escapeHtml(value) {
      return String(value ?? "")
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#039;");
    }

    function normalize(value) {
      return String(value ?? "").trim().toLowerCase();
    }

    function formatHours(value) {
      const number = Number(value || 0);
      if (!Number.isFinite(number)) return "0,0";
      return number.toLocaleString("ru-RU", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
    }

    function cellValue(row, key) {
      if (["baseline_estimate_hours", "estimated_hours", "risk_estimate_hours", "spent_hours"].includes(key)) {
        return formatHours(row[key]);
      }
      return row[key] ?? "";
    }

    function rowMatchesFilters(row) {
      return Object.entries(filters).every(([key, value]) => {
        if (!value) return true;
        return normalize(cellValue(row, key)).includes(value);
      });
    }

    function compareRows(left, right) {
      const key = sortState.key;
      const direction = sortState.direction === "desc" ? -1 : 1;
      const leftValue = left[key];
      const rightValue = right[key];
      const leftNumber = Number(leftValue);
      const rightNumber = Number(rightValue);
      if (Number.isFinite(leftNumber) && Number.isFinite(rightNumber)) {
        return (leftNumber - rightNumber) * direction;
      }
      return String(leftValue ?? "").localeCompare(String(rightValue ?? ""), "ru") * direction;
    }

    function renderRows() {
      const pageSize = Math.max(1, Number(pageSizeInput?.value || 1000));
      currentFilteredRows = weeklyReportRows.filter(rowMatchesFilters).sort(compareRows);
      const pageCount = Math.max(1, Math.ceil(currentFilteredRows.length / pageSize));
      currentPage = Math.min(Math.max(1, currentPage), pageCount);
      const start = (currentPage - 1) * pageSize;
      const pageRows = currentFilteredRows.slice(start, start + pageSize);

      if (!pageRows.length) {
        tableBody.innerHTML = '<tr><td colspan="12" class="empty-cell">Задачи не найдены.</td></tr>';
      } else {
        tableBody.innerHTML = pageRows.map((row) => {
          const issueId = escapeHtml(row.issue_redmine_id || "—");
          const issueCell = row.issue_url
            ? `<a class="redmine-link mono" href="${escapeHtml(row.issue_url)}" target="_blank" rel="noreferrer">${issueId}</a>`
            : `<span class="mono">${issueId}</span>`;
          return `<tr>
            <td>${escapeHtml(row.project_name)}</td>
            <td>${issueCell}</td>
            <td>${escapeHtml(row.subject)}</td>
            <td>${escapeHtml(row.tracker_name)}</td>
            <td>${escapeHtml(row.previous_captured_for_date)}</td>
            <td>${escapeHtml(row.previous_status_name)}</td>
            <td>${escapeHtml(row.status_name)}</td>
            <td class="number-cell">${formatHours(row.baseline_estimate_hours)}</td>
            <td class="number-cell">${formatHours(row.estimated_hours)}</td>
            <td class="number-cell">${formatHours(row.risk_estimate_hours)}</td>
            <td class="number-cell">${formatHours(row.spent_hours)}</td>
            <td>${escapeHtml(row.first_spent_on)}</td>
          </tr>`;
        }).join("");
      }
      pageInfo.textContent = `Страница ${currentPage} из ${pageCount}. По фильтру: ${currentFilteredRows.length} из ${weeklyReportRows.length}.`;
      prevPageButton.disabled = currentPage <= 1;
      nextPageButton.disabled = currentPage >= pageCount;
    }

    document.querySelectorAll(".filter-input").forEach((input) => {
      const key = String(input.dataset.filterKey || "");
      input.addEventListener("input", () => {
        filters[key] = normalize(input.value);
        currentPage = 1;
        renderRows();
      });
    });

    document.querySelectorAll("th[data-sort-key]").forEach((header) => {
      header.addEventListener("click", () => {
        const key = String(header.dataset.sortKey || "");
        if (sortState.key === key) {
          sortState.direction = sortState.direction === "asc" ? "desc" : "asc";
        } else {
          sortState = { key, direction: "asc" };
        }
        renderRows();
      });
    });

    pageSizeInput?.addEventListener("change", () => {
      currentPage = 1;
      renderRows();
    });
    prevPageButton?.addEventListener("click", () => {
      currentPage -= 1;
      renderRows();
    });
    nextPageButton?.addEventListener("click", () => {
      currentPage += 1;
      renderRows();
    });

    function exportVisibleRowsToExcel() {
      const headers = [
        "Проект Redmine",
        "ID задачи",
        "Тема задачи",
        "Трекер",
        "Опорный срез",
        "Статус был",
        "Статус стал",
        "Базовая оценка",
        "План, ч",
        "План с рисками, ч",
        "Факт, ч",
        "Дата первого списания",
      ];
      const bodyRows = currentFilteredRows.map((row) => [
        row.project_name,
        row.issue_redmine_id,
        row.subject,
        row.tracker_name,
        row.previous_captured_for_date,
        row.previous_status_name,
        row.status_name,
        formatHours(row.baseline_estimate_hours),
        formatHours(row.estimated_hours),
        formatHours(row.risk_estimate_hours),
        formatHours(row.spent_hours),
        row.first_spent_on,
      ]);
      const tableHtml = `<html><head><meta charset="utf-8"></head><body><table border="1"><thead><tr>${headers.map((header) => `<th>${escapeHtml(header)}</th>`).join("")}</tr></thead><tbody>${bodyRows.map((cells) => `<tr>${cells.map((cell) => `<td>${escapeHtml(cell ?? "")}</td>`).join("")}</tr>`).join("")}</tbody></table></body></html>`;
      const blob = new Blob([tableHtml], { type: "application/vnd.ms-excel;charset=utf-8" });
      const link = document.createElement("a");
      link.href = URL.createObjectURL(blob);
      link.download = `weekly_report_${selectedDate || "latest"}.xls`;
      document.body.appendChild(link);
      link.click();
      URL.revokeObjectURL(link.href);
      link.remove();
    }

    exportExcelButton?.addEventListener("click", exportVisibleRowsToExcel);
    renderRows();
  </script>
</body>
</html>""".replace("__LOCAL_GOLOS_FONT_CSS__", LOCAL_GOLOS_FONT_CSS).replace(
        "__DATE_OPTIONS__", dateOptions
    ).replace(
        "__SELECTED_DATE__", escape(selectedDate or "—")
    ).replace(
        "__SELECTED_DATE_JS__", escape(selectedDate)
    ).replace(
        "__ROW_COUNT__", str(len(rows))
    ).replace(
        "__ROWS_JSON__", rowsJson
    )


def buildWeeklyClosedFeaturesReportPage(
    capturedForDate: str | None = None,
    metricKey: str | None = None,
    hiddenProjectKeys: list[str] | set[str] | None = None,
    yMax: str | float | int | None = None,
    refreshChart: bool = False,
) -> str:
    payload = listWeeklyClosedFeatureReport(capturedForDate)
    availableDates = [str(value) for value in payload.get("available_dates") or []]
    selectedDate = str(payload.get("selected_date") or "")
    rows = list(payload.get("rows") or [])
    selectedMetricKey = normalizeWeeklyFeatureMetricKey(metricKey)
    selectedYMax = normalizeWeeklyFeatureChartYMax(yMax)
    selectedYMaxText = "" if selectedYMax is None else _formatWeeklyFeatureChartValue(selectedYMax)
    if refreshChart:
        trendQuerySucceeded = False
        try:
            trendPayload = listWeeklyFeatureMetricTrend(selectedDate)
            trendError = ""
            trendQuerySucceeded = True
        except Exception as error:  # pragma: no cover - protects the page from a slow report query in production.
            trendPayload = {"selected_date": selectedDate, "available_dates": availableDates, "trend_dates": [], "rows": []}
        trendError = "запрос к базе данных выполнялся слишком долго; попробуйте обновить страницу позже."
    if refreshChart and trendQuerySucceeded:
        trendError = ""
    hiddenProjectKeySet = {str(value) for value in (hiddenProjectKeys or []) if str(value).strip()}
    if refreshChart:
        chartHtml = buildWeeklyFeatureMetricChartHtml(
            trendPayload,
            selectedMetricKey,
            hiddenProjectKeySet,
            trendError,
            selectedYMax,
        )
    else:
        chartHtml = buildWeeklyFeatureMetricChartPlaceholderHtml()
    redmineIssueUrlBase = f"{(config.redmineUrl or 'https://redmine.sms-it.ru').rstrip('/')}/issues/"
    dateOptions = "".join(
        f'<option value="{escape(dateValue)}"{" selected" if dateValue == selectedDate else ""}>{escape(dateValue)}</option>'
        for dateValue in availableDates
    )
    metricOptions = "".join(
        f'<option value="{escape(key)}"{" selected" if key == selectedMetricKey else ""}>{escape(label)}</option>'
        for key, label in WEEKLY_FEATURE_METRIC_OPTIONS
    )
    hiddenProjectKeysJson = json.dumps(sorted(hiddenProjectKeySet), ensure_ascii=False)

    rowHtmlParts: list[str] = []
    for row in rows:
        featureId = str(row.get("feature_redmine_id") or "").strip()
        issueUrl = f"{redmineIssueUrlBase}{quote(featureId)}" if featureId.isdigit() else ""
        featureLink = (
            f'<a class="feature-link mono" href="{escape(issueUrl)}" target="_blank" rel="noreferrer">{escape(featureId)}</a>'
            if issueUrl
            else f'<span class="mono">{escape(featureId or "—")}</span>'
        )
        rowHtmlParts.append(
            "<tr>"
            f"<td>{escape(str(row.get('project_name') or '—'))}</td>"
            f"<td>{featureLink}</td>"
            f"<td>{escape(str(row.get('feature_subject') or '—'))}</td>"
            f"<td>{escape(str(row.get('previous_captured_for_date') or '—'))}</td>"
            f"<td>{escape(str(row.get('previous_status_name') or '—'))}</td>"
            f"<td>{escape(str(row.get('status_name') or '—'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('baseline_estimate_hours'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('development_plan_hours'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('development_risk_plan_hours'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('development_fact_hours'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('bug_plan_hours'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('bug_risk_plan_hours'))}</td>"
            f"<td class=\"number-cell\">{formatPageHours(row.get('bug_fact_hours'))}</td>"
            "</tr>"
        )

    tableBody = "".join(rowHtmlParts) or (
        '<tr><td colspan="13" class="empty-cell">За выбранную неделю Feature, ставшие Готов*, Закрыта, Решена или Отказ, не найдены.</td></tr>'
    )

    return f"""<!doctype html>
<html lang="ru">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Отчет по закрытым фичам за неделю</title>
  <link rel="icon" href="https://sms-it.ru/favicon.ico" sizes="any">
  <style>
__LOCAL_GOLOS_FONT_CSS__
    :root {{
      --text: #16324a;
      --muted: #64798d;
      --line: #d9e5eb;
      --header: #eef6f7;
      --blue: #375d77;
    }}
    * {{ box-sizing: border-box; }}
    body {{
      margin: 0;
      font-family: "Golos", "Segoe UI Variable", "Segoe UI", Tahoma, sans-serif;
      background: #ffffff;
      color: var(--text);
    }}
    main {{
      max-width: none;
      width: 100%;
      padding: 24px 20px 48px;
    }}
    .brand {{
      display: inline-flex;
      width: 220px;
      min-height: 70px;
      align-items: center;
      margin-bottom: 12px;
    }}
    .brand img {{ width: 100%; height: auto; display: block; }}
    h1 {{
      margin: 4px 0 8px;
      font-size: clamp(1.85rem, 4vw, 2.65rem);
      line-height: 1.02;
      letter-spacing: -0.04em;
      font-weight: 400;
    }}
    .lead {{ margin: 0 0 20px; color: var(--muted); line-height: 1.55; }}
    .toolbar {{
      display: flex;
      gap: 12px;
      align-items: flex-end;
      flex-wrap: wrap;
      margin-bottom: 18px;
      padding: 16px;
      border: 1px solid var(--line);
      border-radius: 10px;
      background: #ffffff;
    }}
    label {{ display: flex; flex-direction: column; gap: 6px; font-weight: 700; }}
    select, input {{
      min-width: 170px;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 9px 10px;
      font: inherit;
      color: var(--text);
      background: #ffffff;
    }}
    .axis-limit-input {{ min-width: 130px; width: 130px; }}
    button {{
      min-height: 40px;
      border: 1px solid var(--line);
      border-radius: 8px;
      padding: 9px 14px;
      font: inherit;
      font-weight: 700;
      color: var(--text);
      background: #eef2f5;
      cursor: pointer;
    }}
    .chart-panel {{
      margin: 0 0 18px;
      padding: 16px;
      border: 1px solid var(--line);
      border-radius: 10px;
      background: #ffffff;
    }}
    .chart-panel h2 {{
      margin: 0 0 8px;
      font-size: 1.15rem;
      color: var(--text);
    }}
    .chart-note {{
      margin: 0 0 12px;
      color: var(--muted);
      line-height: 1.45;
    }}
    .chart-scroll {{
      width: 100%;
      overflow-x: auto;
    }}
    .weekly-feature-chart {{
      display: block;
      width: 100%;
      min-width: 920px;
      height: auto;
    }}
    .chart-axis-label {{
      fill: var(--muted);
      font: 12px "Golos", "Segoe UI", sans-serif;
    }}
    .chart-legend {{
      display: flex;
      flex-wrap: wrap;
      gap: 8px 14px;
      max-height: 96px;
      overflow: auto;
      margin-top: 10px;
      color: var(--muted);
      font-size: 0.86rem;
    }}
    .chart-legend-item {{
      display: inline-flex;
      align-items: center;
      gap: 6px;
      white-space: nowrap;
      cursor: pointer;
    }}
    .chart-legend-item.is-muted {{
      opacity: 0.42;
    }}
    .chart-legend-item input {{
      width: 14px;
      height: 14px;
      margin: 0;
    }}
    .chart-legend-swatch {{
      width: 22px;
      height: 3px;
      border-radius: 999px;
      display: inline-block;
    }}
    .chart-series.is-hidden,
    .chart-point.is-hidden {{
      display: none;
    }}
    .chart-point {{
      cursor: crosshair;
    }}
    .chart-tooltip {{
      position: fixed;
      z-index: 30;
      display: none;
      max-width: min(360px, calc(100vw - 32px));
      padding: 8px 10px;
      border: 1px solid var(--line);
      border-radius: 8px;
      background: rgba(255, 255, 255, 0.96);
      box-shadow: 0 10px 24px rgba(22, 50, 74, 0.14);
      color: var(--text);
      font-size: 0.84rem;
      pointer-events: none;
    }}
    .chart-tooltip strong {{
      display: block;
      margin-bottom: 2px;
    }}
    .report-meta {{ margin: 0 0 12px; color: var(--muted); }}
    .table-wrap {{
      overflow: auto;
      max-height: calc(100vh - 260px);
      border: 1px solid var(--line);
      border-radius: 10px;
      background: #ffffff;
    }}
    table {{
      width: 100%;
      min-width: 1800px;
      border-collapse: separate;
      border-spacing: 0;
      table-layout: fixed;
    }}
    th, td {{
      padding: 10px 12px;
      border-bottom: 1px solid var(--line);
      text-align: left;
      vertical-align: top;
    }}
    thead th {{
      position: sticky;
      top: 0;
      z-index: 2;
      background: var(--header);
      color: #426179;
      text-transform: uppercase;
      font-size: 0.76rem;
      line-height: 1.2;
    }}
    .mono {{ font-family: Consolas, "Courier New", monospace; white-space: nowrap; }}
    .number-cell {{ text-align: right; white-space: nowrap; }}
    .feature-link {{
      color: inherit;
      text-decoration: underline;
      text-decoration-style: dotted;
      text-decoration-color: rgba(55, 93, 119, 0.45);
      text-underline-offset: 4px;
    }}
    .feature-link:hover {{ color: var(--blue); text-decoration-color: var(--blue); }}
    .empty-cell {{ color: var(--muted); text-align: center; padding: 22px; }}
    .loading-overlay {{
      position: fixed;
      inset: 0;
      z-index: 1000;
      display: none;
      align-items: center;
      justify-content: center;
      background: rgba(255, 255, 255, 0.72);
      backdrop-filter: blur(2px);
    }}
    .loading-overlay.is-visible {{ display: flex; }}
    .loading-card {{
      display: flex;
      align-items: center;
      gap: 14px;
      padding: 18px 22px;
      border: 1px solid var(--line);
      border-radius: 14px;
      background: #ffffff;
      box-shadow: 0 18px 44px rgba(22, 50, 74, 0.18);
      color: var(--text);
      font-weight: 700;
    }}
    .loading-spinner {{
      width: 34px;
      height: 34px;
      border: 4px solid #d9e5eb;
      border-top-color: var(--blue);
      border-radius: 999px;
      animation: loading-spin 0.85s linear infinite;
    }}
    @keyframes loading-spin {{
      to {{ transform: rotate(360deg); }}
    }}
  </style>
</head>
<body>
  <div class="loading-overlay" id="weeklyFeatureLoadingOverlay" aria-live="polite" aria-busy="true">
    <div class="loading-card">
      <span class="loading-spinner" aria-hidden="true"></span>
      <span>Строим график...</span>
    </div>
  </div>
  <main>
    <a class="brand" href="/" aria-label="На главную">
      <img src="https://sms-it.ru/wp-content/themes/smsit_template/images/logo.svg" alt="СМС-ИТ">
    </a>
    <h1>Отчет по закрытым фичам за неделю</h1>
    <p class="lead">Показываются Feature, у которых статус в выбранном срезе стал «Готов*», «Закрыта», «Решена» или «Отказ», а в опорном срезе за неделю до него еще не был одним из этих статусов.</p>
    <form class="toolbar" method="get" id="weeklyFeatureChartForm">
      <label>Параметр
        <select name="metric">{metricOptions}</select>
      </label>
      <label>Верхняя граница Y, %
        <input class="axis-limit-input" name="y_max" type="number" min="0" step="0.1" value="{escape(selectedYMaxText)}">
      </label>
      <input type="hidden" name="captured_for_date" value="{escape(selectedDate)}">
      <input type="hidden" name="refresh_chart" value="1">
      <button type="submit">Показать</button>
    </form>
    {chartHtml}
    <form class="toolbar" method="get">
      <input type="hidden" name="metric" value="{escape(selectedMetricKey)}">
      <input type="hidden" name="y_max" value="{escape(selectedYMaxText)}">
      <label>Дата среза
        <select name="captured_for_date">{dateOptions}</select>
      </label>
      <button type="submit">Показать</button>
    </form>
    <p class="report-meta">Дата среза: {escape(selectedDate or "—")}. Найдено Feature: {len(rows)}.</p>
    <div class="table-wrap">
      <table>
        <thead>
          <tr>
            <th>Проект Redmine</th>
            <th>Feature</th>
            <th>Тема Feature</th>
            <th>Опорный срез</th>
            <th>Статус был</th>
            <th>Статус стал</th>
            <th>Базовая оценка</th>
            <th>План по разработке</th>
            <th>План с рисками по разработке</th>
            <th>Факт по разработке</th>
            <th>План по ошибкам</th>
            <th>План с рисками по ошибкам</th>
            <th>Факт по ошибкам</th>
          </tr>
        </thead>
        <tbody>{tableBody}</tbody>
      </table>
    </div>
    <div class="chart-tooltip" id="weeklyFeatureChartTooltip" role="tooltip"></div>
  </main>
  <script>
    const weeklyFeatureHiddenProjectKeys = new Set({hiddenProjectKeysJson});
    const weeklyFeatureTooltip = document.getElementById("weeklyFeatureChartTooltip");
    const weeklyFeatureChartForm = document.getElementById("weeklyFeatureChartForm");
    const weeklyFeatureLoadingOverlay = document.getElementById("weeklyFeatureLoadingOverlay");

    weeklyFeatureChartForm?.addEventListener("submit", () => {{
      weeklyFeatureLoadingOverlay?.classList.add("is-visible");
    }});

    function applyWeeklyFeatureProjectVisibility() {{
      document.querySelectorAll(".chart-series, .chart-point").forEach((node) => {{
        const projectKey = String(node.getAttribute("data-project-key") || "");
        node.classList.toggle("is-hidden", weeklyFeatureHiddenProjectKeys.has(projectKey));
      }});
      document.querySelectorAll(".chart-project-toggle").forEach((checkbox) => {{
        const projectKey = String(checkbox.getAttribute("data-project-key") || "");
        const isVisible = !weeklyFeatureHiddenProjectKeys.has(projectKey);
        checkbox.checked = isVisible;
        checkbox.closest(".chart-legend-item")?.classList.toggle("is-muted", !isVisible);
      }});
    }}

    async function saveWeeklyFeatureProjectVisibility() {{
      try {{
        await fetch("/api/weekly-closed-features/settings", {{
          method: "POST",
          headers: {{ "Content-Type": "application/json" }},
          body: JSON.stringify({{ hidden_project_keys: Array.from(weeklyFeatureHiddenProjectKeys) }}),
        }});
      }} catch (error) {{
        console.warn("Не удалось сохранить настройки легенды отчета.", error);
      }}
    }}

    document.addEventListener("change", (event) => {{
      const target = event.target;
      if (!(target instanceof HTMLInputElement) || !target.classList.contains("chart-project-toggle")) {{
        return;
      }}
      const projectKey = String(target.getAttribute("data-project-key") || "");
      if (!projectKey) {{
        return;
      }}
      if (target.checked) {{
        weeklyFeatureHiddenProjectKeys.delete(projectKey);
      }} else {{
        weeklyFeatureHiddenProjectKeys.add(projectKey);
      }}
      applyWeeklyFeatureProjectVisibility();
      saveWeeklyFeatureProjectVisibility();
    }});

    function showWeeklyFeatureTooltip(point, event) {{
      if (!weeklyFeatureTooltip || point.classList.contains("is-hidden")) {{
        return;
      }}
      const projectName = String(point.getAttribute("data-project-name") || "");
      const value = String(point.getAttribute("data-value") || "");
      const dateValue = String(point.getAttribute("data-date") || "");
      weeklyFeatureTooltip.innerHTML = `<strong>${{projectName}}</strong><span>${{dateValue}}: ${{value}}%</span>`;
      weeklyFeatureTooltip.style.display = "block";
      const offset = 14;
      const tooltipRect = weeklyFeatureTooltip.getBoundingClientRect();
      const left = Math.min(window.innerWidth - tooltipRect.width - 12, event.clientX + offset);
      const top = Math.min(window.innerHeight - tooltipRect.height - 12, event.clientY + offset);
      weeklyFeatureTooltip.style.left = `${{Math.max(12, left)}}px`;
      weeklyFeatureTooltip.style.top = `${{Math.max(12, top)}}px`;
    }}

    document.addEventListener("pointermove", (event) => {{
      const target = event.target;
      if (target instanceof SVGCircleElement && target.classList.contains("chart-point")) {{
        showWeeklyFeatureTooltip(target, event);
      }}
    }});
    document.addEventListener("pointerleave", (event) => {{
      const target = event.target;
      if (target instanceof SVGCircleElement && target.classList.contains("chart-point") && weeklyFeatureTooltip) {{
        weeklyFeatureTooltip.style.display = "none";
      }}
    }}, true);
    applyWeeklyFeatureProjectVisibility();
  </script>
</body>
</html>""".replace("__LOCAL_GOLOS_FONT_CSS__", LOCAL_GOLOS_FONT_CSS)


def _getWeeklyFeatureReportHiddenProjectKeys(user: dict[str, object] | None) -> list[str]:
    settings = _parseDashboardSettings(user.get("dashboard_settings") if user else {})
    reportSettings = settings.get("weekly_closed_features_report")
    if not isinstance(reportSettings, dict):
        return []
    rawKeys = reportSettings.get("hidden_project_keys")
    if not isinstance(rawKeys, list):
        return []
    return [str(value) for value in rawKeys if str(value).strip()]


def _saveWeeklyFeatureReportHiddenProjectKeys(login: str, hiddenProjectKeys: list[str]) -> dict[str, object]:
    userRow = getUserByLogin(login)
    if not userRow:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")
    settings = _parseDashboardSettings(userRow.get("dashboard_settings"))
    reportSettings = settings.get("weekly_closed_features_report")
    if not isinstance(reportSettings, dict):
        reportSettings = {}
    normalizedKeys: list[str] = []
    for value in hiddenProjectKeys:
        key = str(value or "").strip()
        if key and key not in normalizedKeys:
            normalizedKeys.append(key)
    reportSettings["hidden_project_keys"] = normalizedKeys[:1000]
    settings["weekly_closed_features_report"] = reportSettings
    updated = updateUserDashboardSettings(login, settings)
    if not updated:
        raise HTTPException(status_code=404, detail="Пользователь не найден.")
    return _parseDashboardSettings(updated.get("dashboard_settings"))


@app.get("/projects-summary", response_class=HTMLResponse)
def getProjectsSummaryPage() -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()
    return _renderHtmlPage(buildProjectsSummaryPage())


@app.get("/weekly-report", response_class=HTMLResponse)
def getWeeklyReportPage(
    captured_for_date: str | None = Query(None, description="Дата среза YYYY-MM-DD"),
) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    return _renderHtmlPage(buildWeeklyReportPage(captured_for_date))


@app.get("/weekly-closed-features", response_class=HTMLResponse)
def getWeeklyClosedFeaturesReportPage(
    request: Request,
    captured_for_date: str | None = Query(None, description="Дата среза YYYY-MM-DD"),
    metric: str | None = Query(None, description="Параметр графика"),
    y_max: str | None = Query(None, description="Верхняя граница оси Y в процентах"),
) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    user = getattr(request.state, "current_user", None) or _getCurrentUser(request)
    hiddenProjectKeys = _getWeeklyFeatureReportHiddenProjectKeys(user)
    refreshChart = str(request.query_params.get("refresh_chart") or "").strip() == "1"
    return _renderHtmlPage(buildWeeklyClosedFeaturesReportPage(captured_for_date, metric, hiddenProjectKeys, y_max, refreshChart))


@app.post("/api/weekly-closed-features/settings")
def saveWeeklyClosedFeaturesSettings(
    request: Request,
    payload: WeeklyFeatureReportSettingsPayload,
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureUsersTable()
    user = _requireAuthenticatedUser(request)
    login = str(user.get("login") or "").strip()
    settings = _saveWeeklyFeatureReportHiddenProjectKeys(login, payload.hidden_project_keys)
    reportSettings = settings.get("weekly_closed_features_report")
    return {"settings": reportSettings if isinstance(reportSettings, dict) else {}}


@app.get("/strange-snapshot-issues", response_class=HTMLResponse)
def getStrangeSnapshotIssuesPage() -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    return _renderHtmlPage(buildStrangeSnapshotIssuesPage())


@app.get("/api/bitrix/deals")
def getBitrixDeals(
    limit: int = Query(20, ge=1, le=500),
    search: str | None = Query(None),
    stage_id: str | None = Query(None),
    assigned_by_id: int | None = Query(None),
    category_id: int | None = Query(None),
) -> dict[str, object]:
    requireBitrixConfig()

    try:
        return fetchBitrixDeals(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            limit=limit,
            search=search,
            stageId=stage_id,
            assignedById=assigned_by_id,
            categoryId=category_id,
        )
    except requests.HTTPError as error:
        detail = "Bitrix24 request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error
@app.get("/api/bitrix/profile")
def getBitrixProfile() -> dict[str, object]:
    requireBitrixConfig()

    try:
        return fetchBitrixProfile(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
        )
    except requests.HTTPError as error:
        detail = "Bitrix24 profile request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error


def collectBitrixIntegerField(items: list[dict[str, object]], fieldName: str) -> list[int]:
    values: list[int] = []
    for item in items:
        try:
            value = int(item.get(fieldName) or 0)
        except (TypeError, ValueError):
            continue
        if value > 0:
            values.append(value)
    return values


def refreshBitrixUsersDictionary(limit: int = 5000) -> dict[str, object]:
    usersPayload = fetchBitrixUsers(
        portalUrl=config.bitrixPortalUrl,
        credential=config.bitrixCredential,
        limit=limit,
    )
    users = [user for user in usersPayload.get("users", []) if isinstance(user, dict)]
    storeResult = upsertBitrixUsers(users)
    return {
        "auth_mode": usersPayload.get("auth_mode"),
        "bitrix_total": usersPayload.get("total"),
        **storeResult,
    }


def refreshBitrixCompaniesDictionary(limit: int = 20000) -> dict[str, object]:
    companiesPayload = fetchBitrixCompanies(
        portalUrl=config.bitrixPortalUrl,
        credential=config.bitrixCredential,
        limit=limit,
    )
    companies = [company for company in companiesPayload.get("companies", []) if isinstance(company, dict)]
    storeResult = upsertBitrixCompanies(companies)
    return {
        "auth_mode": companiesPayload.get("auth_mode"),
        "bitrix_total": companiesPayload.get("total"),
        **storeResult,
    }


BITRIX_CAPTURE_ENTITY_CONFIG = [
    {"key": "deal", "label": "сделки"},
    {"key": "lead", "label": "лиды"},
    {"key": "invoice", "label": "счета"},
]
BITRIX_CAPTURE_ENTITY_KEYS = {str(entity["key"]) for entity in BITRIX_CAPTURE_ENTITY_CONFIG}


def parseBitrixCaptureEntities(value: str | None = None) -> list[dict[str, str]]:
    requestedKeys = [
        item.strip()
        for item in str(value or "").split(",")
        if item.strip()
    ]
    if not requestedKeys:
        return [dict(entity) for entity in BITRIX_CAPTURE_ENTITY_CONFIG]

    unknownKeys = [key for key in requestedKeys if key not in BITRIX_CAPTURE_ENTITY_KEYS]
    if unknownKeys:
        raise HTTPException(status_code=400, detail=f"Unknown Bitrix capture entity: {', '.join(unknownKeys)}")

    uniqueKeys: list[str] = []
    for key in requestedKeys:
        if key not in uniqueKeys:
            uniqueKeys.append(key)
    return [dict(entity) for entity in BITRIX_CAPTURE_ENTITY_CONFIG if str(entity["key"]) in uniqueKeys]


def finalizeBitrixCaptureEntity(session: dict[str, object], entity: str) -> dict[str, object]:
    capturedForDate = str(session["captured_for_date"])
    itemsByEntity = session.setdefault("items", {})
    if not isinstance(itemsByEntity, dict):
        raise RuntimeError("Bitrix capture session is corrupted")
    items = [item for item in itemsByEntity.get(entity, []) if isinstance(item, dict)]

    if entity == "deal":
        categoryIds = collectBitrixIntegerField(items, "categoryId")
        assignedByIds = collectBitrixIntegerField(items, "assignedById")
        companyIds = collectBitrixIntegerField(items, "companyId")
        assignedByNames = getBitrixUserNamesByIds(assignedByIds)
        companyNames = getBitrixCompanyNamesByIds(companyIds)
        dictionaries = fetchBitrixDealDictionaries(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            categoryIds=categoryIds,
            assignedByIds=[],
            companyIds=[],
        )
        dictionaries["assigned_by_names"] = assignedByNames
        dictionaries["company_names"] = companyNames
        return createBitrixDealSnapshot(items, capturedForDate, dictionaries, session.get("deal_product_fields"))

    assignedByIds = collectBitrixIntegerField(items, "assignedById")
    companyIds = collectBitrixIntegerField(items, "companyId")
    categoryIds = collectBitrixIntegerField(items, "categoryId")
    assignedByNames = getBitrixUserNamesByIds(assignedByIds)
    companyNames = getBitrixCompanyNamesByIds(companyIds)
    dictionaries = fetchBitrixCrmItemDictionaries(
        portalUrl=config.bitrixPortalUrl,
        credential=config.bitrixCredential,
        assignedByIds=[],
        companyIds=[],
        statusEntityIds=["STATUS"] if entity == "lead" else ["SMART_INVOICE_STAGE"],
        entityTypeId=BITRIX_INVOICE_ENTITY_TYPE_ID if entity == "invoice" else None,
        categoryIds=categoryIds if entity == "invoice" else [],
    )
    dictionaries["assigned_by_names"] = assignedByNames
    dictionaries["company_names"] = companyNames
    return createBitrixCrmSnapshot(entity, items, capturedForDate, dictionaries)


@app.post("/api/bitrix/snapshots/capture/start")
def startBitrixSnapshotCapture(entities: str | None = Query(None)) -> dict[str, object]:
    report = SyncReport("Bitrix24", "Срез сделок, лидов и счетов")
    try:
        result = _startBitrixSnapshotCapture(entities)
    except Exception as error:
        report.finish(error=error)
        raise
    _bitrixCaptureSessions[result["session_id"]]["report"] = report
    return result


def _startBitrixSnapshotCapture(entities: str | None) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")
    requireBitrixConfig()

    capturedForDate = getSnapshotBusinessDateIso()
    selectedEntities = parseBitrixCaptureEntities(entities)
    selectedEntityKeys = {str(entity["key"]) for entity in selectedEntities}
    try:
        usersDictionary = refreshBitrixUsersDictionary()
        companiesDictionary = refreshBitrixCompaniesDictionary()
    except requests.HTTPError as error:
        detail = "Bitrix24 dictionaries request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error

    # Keep existing snapshots readable until each complete replacement commits.
    sessionId = uuid.uuid4().hex
    _bitrixCaptureSessions[sessionId] = {
        "captured_for_date": capturedForDate,
        "items": {entityKey: [] for entityKey in selectedEntityKeys},
        "snapshots": {},
    }
    return {
        "session_id": sessionId,
        "captured_for_date": capturedForDate,
        "entities": selectedEntities,
        "users_dictionary": usersDictionary,
        "companies_dictionary": companiesDictionary,
    }


@app.post("/api/bitrix/snapshots/capture/page")
def captureBitrixSnapshotPage(payload: BitrixCapturePagePayload) -> dict[str, object]:
    session = _bitrixCaptureSessions.get(payload.session_id)
    report = session.get("report") if session else None
    try:
        result = _captureBitrixSnapshotPage(payload)
    except Exception as error:
        if session is not None:
            session["last_error"] = safe_error(error)
        if report and payload.final_attempt:
            report.finish(result=_bitrixCaptureSummary(session), error=error)
        raise
    if report and set(session["snapshots"]) == set(session["items"]):
        report.finish(result=_bitrixCaptureSummary(session))
    return result


def _bitrixCaptureSummary(session: dict) -> dict:
    return {"captured_for_date": session["captured_for_date"],
            "snapshots": session.get("snapshots", {}),
            "requested_entities": list(session["items"])}


@app.post("/api/bitrix/snapshots/capture/abort")
def abortBitrixSnapshotCapture(payload: BitrixCaptureFinishPayload) -> dict[str, object]:
    session = _bitrixCaptureSessions.get(payload.session_id)
    if session and session.get("report"):
        session["report"].finish(result=_bitrixCaptureSummary(session), error=RuntimeError(
            session.get("last_error") or "Загрузка прервана: браузер не получил ответ сервера после повторных попыток."))
    return {"finished": True}


def _captureBitrixSnapshotPage(payload: BitrixCapturePagePayload) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")
    requireBitrixConfig()

    session = _bitrixCaptureSessions.get(payload.session_id)
    if session is None:
        raise HTTPException(status_code=404, detail="Bitrix capture session was not found")

    entity = str(payload.entity or "").strip()
    if entity not in {"deal", "lead", "invoice"}:
        raise HTTPException(status_code=400, detail="Unknown Bitrix capture entity")

    startedAt = perf_counter()
    try:
        if entity == "deal":
            pagePayload = fetchBitrixDealsPage(config.bitrixPortalUrl, config.bitrixCredential, start=payload.start)
            session["deal_product_fields"] = pagePayload.get("deal_product_fields")
        elif entity == "lead":
            pagePayload = fetchBitrixLeadsPage(config.bitrixPortalUrl, config.bitrixCredential, start=payload.start)
        else:
            pagePayload = fetchBitrixInvoicesPage(config.bitrixPortalUrl, config.bitrixCredential, start=payload.start)
    except requests.HTTPError as error:
        detail = f"Bitrix24 {entity} snapshot request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error

    itemsByEntity = session.setdefault("items", {})
    if not isinstance(itemsByEntity, dict):
        raise HTTPException(status_code=500, detail="Bitrix capture session is corrupted")
    if entity not in itemsByEntity:
        raise HTTPException(status_code=400, detail="Bitrix capture entity was not requested for this session")
    entityItems = itemsByEntity.setdefault(entity, [])
    if not isinstance(entityItems, list):
        raise HTTPException(status_code=500, detail="Bitrix capture session is corrupted")

    pageItems = [item for item in pagePayload.get("items", []) if isinstance(item, dict)]
    existingItemIds = {
        str(item.get("id") or item.get("ID") or "")
        for item in entityItems
        if isinstance(item, dict)
    }
    newPageItems: list[dict[str, object]] = []
    for item in pageItems:
        itemId = str(item.get("id") or item.get("ID") or "")
        if itemId and itemId in existingItemIds:
            continue
        if itemId:
            existingItemIds.add(itemId)
        newPageItems.append(item)
    entityItems.extend(newPageItems)
    total = int(pagePayload.get("total") or len(entityItems))
    nextStart = pagePayload.get("next")
    done = nextStart is None or not pageItems
    snapshot = None
    if done:
        if len(entityItems) < total:
            raise HTTPException(status_code=502, detail=f"CRM вернула неполный срез: {len(entityItems)} из {total}. Прежний срез сохранен.")
        try:
            snapshot = finalizeBitrixCaptureEntity(session, entity)
        except RuntimeError as error:
            raise HTTPException(status_code=502, detail=str(error)) from error
        snapshots = session.setdefault("snapshots", {})
        if isinstance(snapshots, dict):
            snapshots[entity] = snapshot

    remaining = max(0, total - len(entityItems))
    durationSeconds = round(perf_counter() - startedAt, 3)
    return {
        "session_id": payload.session_id,
        "entity": entity,
        "captured_for_date": session["captured_for_date"],
        "fetched": len(entityItems),
        "page_count": len(newPageItems),
        "total": total,
        "remaining": remaining,
        "next": nextStart,
        "done": done,
        "snapshot": snapshot,
        "duration_seconds": durationSeconds,
        "trace": pagePayload.get("trace") or [],
    }


@app.post("/api/bitrix/deal-snapshots/capture")
@notify_sync("Bitrix24", "Срез сделок, лидов и счетов")
def captureBitrixDealSnapshot() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")
    requireBitrixConfig()

    capturedForDate = getSnapshotBusinessDateIso()
    try:
        usersDictionary = refreshBitrixUsersDictionary()
        companiesDictionary = refreshBitrixCompaniesDictionary()
        payload = fetchAllBitrixDeals(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            includeProducts=True,
        )
        dealItems = payload.get("items") or []
        categoryIds = [
            int(item.get("categoryId") or 0)
            for item in dealItems
            if isinstance(item, dict)
        ]
        assignedByIds = [
            int(item.get("assignedById") or 0)
            for item in dealItems
            if isinstance(item, dict)
        ]
        companyIds = [
            int(item.get("companyId") or 0)
            for item in dealItems
            if isinstance(item, dict)
        ]
        assignedByNames = getBitrixUserNamesByIds(assignedByIds)
        companyNames = getBitrixCompanyNamesByIds(companyIds)
        dictionaries = fetchBitrixDealDictionaries(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            categoryIds=categoryIds,
            assignedByIds=[],
            companyIds=[],
        )
        dictionaries["assigned_by_names"] = assignedByNames
        dictionaries["company_names"] = companyNames
        leadPayload = fetchAllBitrixLeads(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
        )
        invoicePayload = fetchAllBitrixInvoices(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
        )
        leadItems = leadPayload.get("items") or []
        invoiceItems = invoicePayload.get("items") or []
        crmAssignedByIds = [
            int(item.get("assignedById") or 0)
            for item in [*leadItems, *invoiceItems]
            if isinstance(item, dict)
        ]
        crmCompanyIds = [
            int(item.get("companyId") or item.get("COMPANY_ID") or 0)
            for item in [*leadItems, *invoiceItems]
            if isinstance(item, dict)
        ]
        invoiceCategoryIds = [
            int(item.get("categoryId") or item.get("CATEGORY_ID") or 0)
            for item in invoiceItems
            if isinstance(item, dict)
        ]
        crmAssignedByNames = getBitrixUserNamesByIds(crmAssignedByIds)
        crmCompanyNames = getBitrixCompanyNamesByIds(crmCompanyIds)
        leadDictionaries = fetchBitrixCrmItemDictionaries(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            assignedByIds=[],
            companyIds=[],
            statusEntityIds=["STATUS"],
        )
        leadDictionaries["assigned_by_names"] = crmAssignedByNames
        leadDictionaries["company_names"] = crmCompanyNames
        invoiceDictionaries = fetchBitrixCrmItemDictionaries(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            assignedByIds=[],
            companyIds=[],
            statusEntityIds=["SMART_INVOICE_STAGE"],
            entityTypeId=BITRIX_INVOICE_ENTITY_TYPE_ID,
            categoryIds=invoiceCategoryIds,
        )
        invoiceDictionaries["assigned_by_names"] = crmAssignedByNames
        invoiceDictionaries["company_names"] = crmCompanyNames
        snapshot = createBitrixDealSnapshot(dealItems, capturedForDate, dictionaries, payload.get("deal_product_fields"))
        leadSnapshot = createBitrixCrmSnapshot("lead", leadItems, capturedForDate, leadDictionaries)
        invoiceSnapshot = createBitrixCrmSnapshot("invoice", invoiceItems, capturedForDate, invoiceDictionaries)
    except requests.HTTPError as error:
        detail = "Bitrix24 deals snapshot request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error

    return {
        **snapshot,
        "lead_snapshot": leadSnapshot,
        "invoice_snapshot": invoiceSnapshot,
        "auth_mode": payload.get("auth_mode"),
        "bitrix_total": payload.get("total"),
        "lead_total": leadPayload.get("total"),
        "invoice_total": invoicePayload.get("total"),
        "users_dictionary": usersDictionary,
        "companies_dictionary": companiesDictionary,
        "detail": f"Срез сохранен: сделки {snapshot['total_deals']}, лиды {leadSnapshot['total_items']}, счета {invoiceSnapshot['total_items']}.",
    }


@app.get("/api/bitrix/deal-snapshots")
def getBitrixDealSnapshotRuns(limit: int = Query(50, ge=1, le=500)) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    return {"snapshot_runs": listBitrixDealSnapshotRuns(limit)}


@app.get("/api/bitrix/responsibles")
def getBitrixResponsibles(limit: int = Query(1000, ge=1, le=5000)) -> dict[str, object]:
    requireBitrixConfig()

    try:
        usersPayload = fetchBitrixUsers(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            limit=limit,
        )
        users = [user for user in usersPayload.get("users", []) if isinstance(user, dict)]
        usersPayload["users_dictionary"] = upsertBitrixUsers(users)
        return usersPayload
    except requests.HTTPError as error:
        detail = "Bitrix24 users request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
            responseText = error.response.text.strip()
            if responseText:
                detail = f"{detail} Response: {responseText[:500]}"
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error


def enrichBitrixDealSnapshotResponsibleNames(payload: dict[str, object]) -> dict[str, object]:
    deals = payload.get("deals")
    if not isinstance(deals, list):
        return payload

    missingAssignedByIds: list[int] = []
    missingCompanyIds: list[int] = []
    for deal in deals:
        if not isinstance(deal, dict):
            continue
        if not deal.get("assigned_by_name"):
            try:
                assignedById = int(deal.get("assigned_by_id") or 0)
            except (TypeError, ValueError):
                assignedById = 0
            if assignedById > 0:
                missingAssignedByIds.append(assignedById)
        if not deal.get("company_name"):
            try:
                companyId = int(deal.get("company_id") or 0)
            except (TypeError, ValueError):
                companyId = 0
            if companyId > 0:
                missingCompanyIds.append(companyId)

    userNames: dict[object, str] = {}
    if missingAssignedByIds:
        try:
            userNames = getBitrixUserNamesByIds(missingAssignedByIds)
        except Exception:
            userNames = {}
    companyNames: dict[object, str] = {}
    if missingCompanyIds:
        try:
            companyNames = getBitrixCompanyNamesByIds(missingCompanyIds)
        except Exception:
            companyNames = {}

    for deal in deals:
        if not isinstance(deal, dict):
            continue
        if not deal.get("assigned_by_name"):
            try:
                assignedById = int(deal.get("assigned_by_id") or 0)
            except (TypeError, ValueError):
                assignedById = 0
            if assignedById in userNames:
                deal["assigned_by_name"] = userNames[assignedById]
        if not deal.get("company_name"):
            try:
                companyId = int(deal.get("company_id") or 0)
            except (TypeError, ValueError):
                companyId = 0
            if companyId in companyNames:
                deal["company_name"] = companyNames[companyId]

    return payload


def buildBitrixDealSnapshotFilters(
    *,
    deal_id: str | None = None,
    title: str | None = None,
    products: str | None = None,
    stage_id: str | None = None,
    stage_name: str | None = None,
    assigned_by_id: str | None = None,
    assigned_by_name: str | None = None,
    opportunity: str | None = None,
    currency_id: str | None = None,
    company_id: str | None = None,
    company_name: str | None = None,
    category_id: str | None = None,
    category_name: str | None = None,
    created_time: str | None = None,
    updated_time: str | None = None,
) -> dict[str, object]:
    return {
        "deal_id": deal_id,
        "title": title,
        "products": products,
        "stage_id": stage_id,
        "stage_name": stage_name,
        "assigned_by_id": assigned_by_id,
        "assigned_by_name": assigned_by_name,
        "opportunity": opportunity,
        "currency_id": currency_id,
        "company_id": company_id,
        "company_name": company_name,
        "category_id": category_id,
        "category_name": category_name,
        "created_time": created_time,
        "updated_time": updated_time,
    }


@app.delete("/api/bitrix/deal-snapshots/by-date")
def deleteBitrixDealSnapshotByDate(captured_for_date: str = Query(...)) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    try:
        date.fromisoformat(captured_for_date)
    except ValueError as error:
        raise HTTPException(status_code=400, detail="captured_for_date must be YYYY-MM-DD") from error

    deleted = deleteBitrixDealSnapshotForDate(captured_for_date)
    deletedLead = deleteBitrixCrmSnapshotForDate("lead", captured_for_date)
    deletedInvoice = deleteBitrixCrmSnapshotForDate("invoice", captured_for_date)
    return {
        **deleted,
        "deleted_lead_snapshot": deletedLead,
        "deleted_invoice_snapshot": deletedInvoice,
        "snapshot_runs": listBitrixDealSnapshotRuns(50),
    }


@app.get("/api/bitrix/deal-snapshots/items")
def getBitrixDealSnapshotItemsApi(
    captured_for_date: str | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(1000, ge=1, le=5000),
    deal_id: str | None = Query(None),
    title: str | None = Query(None),
    products: str | None = Query(None),
    stage_id: str | None = Query(None),
    stage_name: str | None = Query(None),
    assigned_by_id: str | None = Query(None),
    assigned_by_name: str | None = Query(None),
    opportunity: str | None = Query(None),
    currency_id: str | None = Query(None),
    company_id: str | None = Query(None),
    company_name: str | None = Query(None),
    category_id: str | None = Query(None),
    category_name: str | None = Query(None),
    created_time: str | None = Query(None),
    updated_time: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    return enrichBitrixDealSnapshotResponsibleNames(getBitrixDealSnapshotItems(
        captured_for_date,
        page=page,
        pageSize=page_size,
        filters=buildBitrixDealSnapshotFilters(
            deal_id=deal_id,
            title=title,
            products=products,
            stage_id=stage_id,
            stage_name=stage_name,
            assigned_by_id=assigned_by_id,
            assigned_by_name=assigned_by_name,
            opportunity=opportunity,
            currency_id=currency_id,
            company_id=company_id,
            company_name=company_name,
            category_id=category_id,
            category_name=category_name,
            created_time=created_time,
            updated_time=updated_time,
        ),
    ))


@app.get("/api/bitrix/deal-snapshots/filter-options")
def getBitrixDealSnapshotFilterOptionsApi(
    captured_for_date: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    return getBitrixDealSnapshotFilterOptions(captured_for_date)


@app.get("/api/bitrix/deal-snapshots/export")
def exportBitrixDealSnapshotItemsApi(
    captured_for_date: str | None = Query(None),
    deal_id: str | None = Query(None),
    title: str | None = Query(None),
    products: str | None = Query(None),
    stage_id: str | None = Query(None),
    stage_name: str | None = Query(None),
    assigned_by_id: str | None = Query(None),
    assigned_by_name: str | None = Query(None),
    opportunity: str | None = Query(None),
    currency_id: str | None = Query(None),
    company_id: str | None = Query(None),
    company_name: str | None = Query(None),
    category_id: str | None = Query(None),
    category_name: str | None = Query(None),
    created_time: str | None = Query(None),
    updated_time: str | None = Query(None),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    filters = buildBitrixDealSnapshotFilters(
        deal_id=deal_id,
        title=title,
        products=products,
        stage_id=stage_id,
        stage_name=stage_name,
        assigned_by_id=assigned_by_id,
        assigned_by_name=assigned_by_name,
        opportunity=opportunity,
        currency_id=currency_id,
        company_id=company_id,
        company_name=company_name,
        category_id=category_id,
        category_name=category_name,
        created_time=created_time,
        updated_time=updated_time,
    )
    rows: list[dict[str, object]] = []
    page = 1
    snapshotDate = captured_for_date
    while True:
        payload = enrichBitrixDealSnapshotResponsibleNames(getBitrixDealSnapshotItems(
            snapshotDate,
            page=page,
            pageSize=5000,
            filters=filters,
        ))
        rows.extend([row for row in payload.get("deals", []) if isinstance(row, dict)])
        snapshotRun = payload.get("snapshot_run") or {}
        if isinstance(snapshotRun, dict):
            snapshotDate = str(snapshotRun.get("captured_for_date") or snapshotDate or "")
        if len(rows) >= int(payload.get("total_count") or 0) or not payload.get("deals"):
            break
        page += 1

    output = io.StringIO()
    writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
    writer.writerow(["ID", "Название", "Стадия", "Продукты", "Ответственный", "Сумма", "Компания", "Воронка", "Создана", "Обновлена"])
    for row in rows:
        amount = row.get("opportunity")
        roundedAmount = ""
        if amount not in (None, ""):
            try:
                roundedAmount = str(round(float(amount)))
            except (TypeError, ValueError):
                roundedAmount = str(amount)
        writer.writerow([
            row.get("deal_id") or "",
            row.get("title") or "",
            row.get("stage_name") or row.get("stage_id") or "",
            row.get("products") or "",
            row.get("assigned_by_name") or row.get("assigned_by_id") or "",
            roundedAmount,
            row.get("company_name") or row.get("company_id") or "",
            row.get("category_name") or row.get("category_id") or "",
            row.get("created_time") or "",
            row.get("updated_time") or "",
        ])

    filenameDate = snapshotDate or date.today().isoformat()
    content = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=content,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": f'attachment; filename="bitrix-deals-{filenameDate}.csv"'},
    )


def enrichBitrixCrmSnapshotItemNames(payload: dict[str, object]) -> dict[str, object]:
    items = payload.get("items")
    if not isinstance(items, list):
        return payload

    missingAssignedByIds: list[int] = []
    missingCompanyIds: list[int] = []
    for item in items:
        if not isinstance(item, dict):
            continue
        if not item.get("assigned_by_name"):
            try:
                assignedById = int(item.get("assigned_by_id") or 0)
            except (TypeError, ValueError):
                assignedById = 0
            if assignedById > 0:
                missingAssignedByIds.append(assignedById)
        if not item.get("company_name"):
            try:
                companyId = int(item.get("company_id") or 0)
            except (TypeError, ValueError):
                companyId = 0
            if companyId > 0:
                missingCompanyIds.append(companyId)

    userNames: dict[object, str] = {}
    if missingAssignedByIds:
        try:
            userNames = getBitrixUserNamesByIds(missingAssignedByIds)
        except Exception:
            userNames = {}
    companyNames: dict[object, str] = {}
    if missingCompanyIds:
        try:
            companyNames = getBitrixCompanyNamesByIds(missingCompanyIds)
        except Exception:
            companyNames = {}

    for item in items:
        if not isinstance(item, dict):
            continue
        if not item.get("assigned_by_name"):
            try:
                assignedById = int(item.get("assigned_by_id") or 0)
            except (TypeError, ValueError):
                assignedById = 0
            if assignedById in userNames:
                item["assigned_by_name"] = userNames[assignedById]
        if not item.get("company_name"):
            try:
                companyId = int(item.get("company_id") or 0)
            except (TypeError, ValueError):
                companyId = 0
            if companyId in companyNames:
                item["company_name"] = companyNames[companyId]
        if not item.get("status_name"):
            item["status_name"] = humanizeBitrixCrmStatusId(item.get("status_id"))

    return payload


def buildBitrixCrmSnapshotFilters(
    *,
    item_id: str | None = None,
    title: str | None = None,
    status_id: str | None = None,
    status_name: str | None = None,
    assigned_by_id: str | None = None,
    assigned_by_name: str | None = None,
    opportunity: str | None = None,
    amount_includes_vat: str | None = None,
    amount_without_vat: str | None = None,
    deal_id: str | None = None,
    company_id: str | None = None,
    company_name: str | None = None,
    category_id: str | None = None,
    category_name: str | None = None,
    pipeline_stage_invoice: str | None = None,
    stage_group: str | None = None,
    invoice_stage: str | None = None,
    begin_date: str | None = None,
    close_date: str | None = None,
    kot_products: str | None = None,
    products: str | None = None,
    energy_products: str | None = None,
    product: str | None = None,
    created_time: str | None = None,
    updated_time: str | None = None,
) -> dict[str, object]:
    return {
        "item_id": item_id,
        "title": title,
        "status_id": status_id,
        "status_name": status_name,
        "assigned_by_id": assigned_by_id,
        "assigned_by_name": assigned_by_name,
        "opportunity": opportunity,
        "amount_includes_vat": amount_includes_vat,
        "amount_without_vat": amount_without_vat,
        "deal_id": deal_id,
        "company_id": company_id,
        "company_name": company_name,
        "category_id": category_id,
        "category_name": category_name,
        "pipeline_stage_invoice": pipeline_stage_invoice,
        "stage_group": stage_group,
        "invoice_stage": invoice_stage,
        "begin_date": begin_date,
        "close_date": close_date,
        "kot_products": kot_products,
        "products": products,
        "energy_products": energy_products,
        "product": product,
        "created_time": created_time,
        "updated_time": updated_time,
    }


def getBitrixCrmSnapshotItemsApiPayload(
    entityType: str,
    captured_for_date: str | None,
    page: int,
    page_size: int,
    filters: dict[str, object],
) -> dict[str, object]:
    return enrichBitrixCrmSnapshotItemNames(getBitrixCrmSnapshotItems(
        entityType,
        captured_for_date,
        page=page,
        pageSize=page_size,
        filters=filters,
    ))


@app.get("/api/bitrix/lead-snapshots/items")
def getBitrixLeadSnapshotItemsApi(
    captured_for_date: str | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(1000, ge=1, le=5000),
    item_id: str | None = Query(None),
    title: str | None = Query(None),
    status_id: str | None = Query(None),
    status_name: str | None = Query(None),
    assigned_by_id: str | None = Query(None),
    assigned_by_name: str | None = Query(None),
    opportunity: str | None = Query(None),
    deal_id: str | None = Query(None),
    company_id: str | None = Query(None),
    company_name: str | None = Query(None),
    category_id: str | None = Query(None),
    category_name: str | None = Query(None),
    pipeline_stage_invoice: str | None = Query(None),
    stage_group: str | None = Query(None),
    invoice_stage: str | None = Query(None),
    begin_date: str | None = Query(None),
    close_date: str | None = Query(None),
    kot_products: str | None = Query(None),
    products: str | None = Query(None),
    energy_products: str | None = Query(None),
    product: str | None = Query(None),
    created_time: str | None = Query(None),
    updated_time: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")
    return getBitrixCrmSnapshotItemsApiPayload(
        "lead",
        captured_for_date,
        page,
        page_size,
        buildBitrixCrmSnapshotFilters(
            item_id=item_id,
            title=title,
            status_id=status_id,
            status_name=status_name,
            assigned_by_id=assigned_by_id,
            assigned_by_name=assigned_by_name,
            opportunity=opportunity,
            deal_id=deal_id,
            company_id=company_id,
            company_name=company_name,
            category_id=category_id,
            category_name=category_name,
            pipeline_stage_invoice=pipeline_stage_invoice,
            stage_group=stage_group,
            invoice_stage=invoice_stage,
            begin_date=begin_date,
            close_date=close_date,
            kot_products=kot_products,
            products=products,
            energy_products=energy_products,
            product=product,
            created_time=created_time,
            updated_time=updated_time,
        ),
    )


@app.get("/api/bitrix/invoice-snapshots/items")
def getBitrixInvoiceSnapshotItemsApi(
    captured_for_date: str | None = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(1000, ge=1, le=5000),
    item_id: str | None = Query(None),
    title: str | None = Query(None),
    status_id: str | None = Query(None),
    status_name: str | None = Query(None),
    assigned_by_id: str | None = Query(None),
    assigned_by_name: str | None = Query(None),
    opportunity: str | None = Query(None),
    amount_includes_vat: str | None = Query(None),
    amount_without_vat: str | None = Query(None),
    deal_id: str | None = Query(None),
    company_id: str | None = Query(None),
    company_name: str | None = Query(None),
    category_id: str | None = Query(None),
    category_name: str | None = Query(None),
    pipeline_stage_invoice: str | None = Query(None),
    stage_group: str | None = Query(None),
    invoice_stage: str | None = Query(None),
    begin_date: str | None = Query(None),
    close_date: str | None = Query(None),
    kot_products: str | None = Query(None),
    products: str | None = Query(None),
    energy_products: str | None = Query(None),
    product: str | None = Query(None),
    created_time: str | None = Query(None),
    updated_time: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")
    return getBitrixCrmSnapshotItemsApiPayload(
        "invoice",
        captured_for_date,
        page,
        page_size,
        buildBitrixCrmSnapshotFilters(
            item_id=item_id,
            title=title,
            status_id=status_id,
            status_name=status_name,
            assigned_by_id=assigned_by_id,
            assigned_by_name=assigned_by_name,
            opportunity=opportunity,
            amount_includes_vat=amount_includes_vat,
            amount_without_vat=amount_without_vat,
            deal_id=deal_id,
            company_id=company_id,
            company_name=company_name,
            category_id=category_id,
            category_name=category_name,
            pipeline_stage_invoice=pipeline_stage_invoice,
            stage_group=stage_group,
            invoice_stage=invoice_stage,
            begin_date=begin_date,
            close_date=close_date,
            kot_products=kot_products,
            products=products,
            energy_products=energy_products,
            product=product,
            created_time=created_time,
            updated_time=updated_time,
        ),
    )


@app.get("/api/bitrix/invoice-snapshots/export")
def exportBitrixInvoiceSnapshotItemsApi(
    captured_for_date: str | None = Query(None),
    item_id: str | None = Query(None),
    title: str | None = Query(None),
    status_id: str | None = Query(None),
    status_name: str | None = Query(None),
    assigned_by_id: str | None = Query(None),
    assigned_by_name: str | None = Query(None),
    opportunity: str | None = Query(None),
    amount_includes_vat: str | None = Query(None),
    amount_without_vat: str | None = Query(None),
    deal_id: str | None = Query(None),
    company_id: str | None = Query(None),
    company_name: str | None = Query(None),
    category_id: str | None = Query(None),
    category_name: str | None = Query(None),
    pipeline_stage_invoice: str | None = Query(None),
    stage_group: str | None = Query(None),
    invoice_stage: str | None = Query(None),
    begin_date: str | None = Query(None),
    close_date: str | None = Query(None),
    kot_products: str | None = Query(None),
    products: str | None = Query(None),
    energy_products: str | None = Query(None),
    product: str | None = Query(None),
    created_time: str | None = Query(None),
    updated_time: str | None = Query(None),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    filters = buildBitrixCrmSnapshotFilters(
        item_id=item_id,
        title=title,
        status_id=status_id,
        status_name=status_name,
        assigned_by_id=assigned_by_id,
        assigned_by_name=assigned_by_name,
        opportunity=opportunity,
        amount_includes_vat=amount_includes_vat,
        amount_without_vat=amount_without_vat,
        deal_id=deal_id,
        company_id=company_id,
        company_name=company_name,
        category_id=category_id,
        category_name=category_name,
        pipeline_stage_invoice=pipeline_stage_invoice,
        stage_group=stage_group,
        invoice_stage=invoice_stage,
        begin_date=begin_date,
        close_date=close_date,
        kot_products=kot_products,
        products=products,
        energy_products=energy_products,
        product=product,
        created_time=created_time,
        updated_time=updated_time,
    )
    rows: list[dict[str, object]] = []
    page = 1
    snapshotDate = captured_for_date
    while True:
        payload = getBitrixCrmSnapshotItemsApiPayload(
            "invoice",
            snapshotDate,
            page,
            5000,
            filters,
        )
        rows.extend([row for row in payload.get("items", []) if isinstance(row, dict)])
        snapshotRun = payload.get("snapshot_run") or {}
        if isinstance(snapshotRun, dict):
            snapshotDate = str(snapshotRun.get("captured_for_date") or snapshotDate or "")
        if len(rows) >= int(payload.get("total_count") or 0) or not payload.get("items"):
            break
        page += 1

    def roundedAmount(value: object) -> str:
        if value in (None, ""):
            return ""
        try:
            return str(round(float(value)))
        except (TypeError, ValueError):
            return str(value)

    output = io.StringIO()
    writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
    writer.writerow([
        "ID",
        "Сделка",
        "Название",
        "Сумма",
        "Сумма с НДС?",
        "Сумма без НДС",
        "Статус",
        "Ответственный",
        "Компания",
        "Воронка/стадия/счет",
        "Стадия",
        "Дата выставления",
        "Срок оплаты",
        "КОТ ПРОДУКТЫ",
        "Продукты",
        "Продукты (энергетика)",
        "Продукт (для отчета)",
        "Создан",
        "Обновлен",
    ])
    for row in rows:
        writer.writerow([
            row.get("item_id") or "",
            row.get("deal_title") or row.get("deal_id") or "",
            row.get("title") or "",
            roundedAmount(row.get("opportunity")),
            row.get("amount_includes_vat") or "",
            roundedAmount(row.get("amount_without_vat")),
            row.get("status_name") or row.get("status_id") or "",
            row.get("assigned_by_name") or row.get("assigned_by_id") or "",
            row.get("company_name") or row.get("company_id") or "",
            row.get("pipeline_stage_invoice") or "",
            row.get("invoice_stage") or "",
            row.get("begin_date") or "",
            row.get("close_date") or "",
            row.get("kot_products") or "",
            row.get("products") or "",
            row.get("energy_products") or "",
            row.get("product") or "",
            row.get("created_time") or "",
            row.get("updated_time") or "",
        ])

    filenameDate = snapshotDate or date.today().isoformat()
    content = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=content,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": f'attachment; filename="bitrix-invoices-{filenameDate}.csv"'},
    )


@app.get("/api/bitrix/invoice-snapshots/summary")
def getBitrixInvoiceSummaryApi(
    year: int | None = Query(None, ge=2000, le=2100),
    date_field: str = Query("begin_date"),
    amount_mode: str = Query("with_vat"),
    captured_for_date: str | None = Query(None),
    pipeline_stage_invoice: list[str] | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    safeYear = int(year or datetime.now(UTC).year)
    try:
        return getBitrixInvoiceSummary(
            safeYear,
            dateField=date_field,
            capturedForDate=captured_for_date,
            pipelineStages=pipeline_stage_invoice or [],
            amountMode=amount_mode,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error


@app.get("/api/bitrix/invoice-snapshots/summary/export.csv")
def exportBitrixInvoiceSummaryApi(
    year: int | None = Query(None, ge=2000, le=2100),
    date_field: str = Query("begin_date"),
    amount_mode: str = Query("with_vat"),
    captured_for_date: str | None = Query(None),
    pipeline_stage_invoice: list[str] | None = Query(None),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    safeYear = int(year or datetime.now(UTC).year)
    try:
        payload = getBitrixInvoiceSummary(
            safeYear,
            dateField=date_field,
            capturedForDate=captured_for_date,
            pipelineStages=pipeline_stage_invoice or [],
            amountMode=amount_mode,
        )
    except ValueError as error:
        raise HTTPException(status_code=400, detail=str(error)) from error

    monthKeys = [str(month) for month in range(1, 13)]
    monthHeaders = ["Янв", "Фев", "Мар", "Апр", "Май", "Июн", "Июл", "Авг", "Сен", "Окт", "Ноя", "Дек"]

    def roundedAmount(value: object) -> str:
        try:
            numericValue = float(value or 0)
        except (TypeError, ValueError):
            return str(value or "")
        if numericValue == 0:
            return ""
        return str(round(numericValue))

    groupedRows: dict[str, dict[str, object]] = {}
    for row in payload.get("rows") or []:
        if not isinstance(row, dict):
            continue
        product = str(row.get("product") or "—")
        group = groupedRows.setdefault(
            product,
            {
                "product": product,
                "months": {month: 0.0 for month in monthKeys},
                "year_total": 0.0,
                "deals": [],
            },
        )
        months = row.get("months") if isinstance(row.get("months"), dict) else {}
        groupMonths = group["months"] if isinstance(group.get("months"), dict) else {}
        for month in monthKeys:
            groupMonths[month] = float(groupMonths.get(month) or 0) + float(months.get(month) or 0)
        group["year_total"] = float(group.get("year_total") or 0) + float(row.get("year_total") or 0)
        deals = group["deals"]
        if isinstance(deals, list):
            deals.append(row)

    output = io.StringIO()
    writer = csv.writer(output, delimiter=";", lineterminator="\r\n")
    amountHeader = "Сумма без НДС за год" if payload.get("amount_mode") == "without_vat" else "Сумма с НДС за год"
    writer.writerow(["Продукт (для отчета) / Сделка", *monthHeaders, amountHeader])
    for group in groupedRows.values():
        groupMonths = group.get("months") if isinstance(group.get("months"), dict) else {}
        writer.writerow([
            group.get("product") or "—",
            *[roundedAmount(groupMonths.get(month)) for month in monthKeys],
            roundedAmount(group.get("year_total")),
        ])
        for row in group.get("deals") or []:
            if not isinstance(row, dict):
                continue
            rowMonths = row.get("months") if isinstance(row.get("months"), dict) else {}
            writer.writerow([
                f"  {row.get('deal_title') or row.get('deal_id') or '—'}",
                *[roundedAmount(rowMonths.get(month)) for month in monthKeys],
                roundedAmount(row.get("year_total")),
            ])

    totals = payload.get("totals") if isinstance(payload.get("totals"), dict) else {}
    totalMonths = totals.get("months") if isinstance(totals.get("months"), dict) else {}
    writer.writerow([
        "Итого",
        *[roundedAmount(totalMonths.get(month)) for month in monthKeys],
        roundedAmount(totals.get("year_total")),
    ])

    content = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=content,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": f'attachment; filename="bitrix-invoice-summary-{safeYear}.csv"'},
    )


@app.get("/api/bitrix/deal-snapshots/compare")
def compareBitrixDealSnapshotsApi(
    left_date: str | None = Query(None),
    right_date: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    return compareBitrixDealSnapshots(left_date, right_date)


@app.get("/api/bitrix/lead-snapshots/compare")
def compareBitrixLeadSnapshotsApi(
    left_date: str | None = Query(None),
    right_date: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    return compareBitrixCrmSnapshots("lead", left_date, right_date)


@app.get("/snapshot-rules", response_class=HTMLResponse)
def getSnapshotRulesPage() -> HTMLResponse:
    return HTMLResponse(buildSnapshotRulesPage())


@app.get("/api/time")
def getTime() -> dict[str, str]:
    nowUtc = datetime.now(UTC)
    return {
        "current_time": nowUtc.astimezone().isoformat(),
        "current_time_utc": nowUtc.isoformat(),
    }


@app.get("/api/projects")
def getProjects() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensurePlanningProjectsTable()
    return {
        "projects": listStoredProjects(),
        "planning_project_identifiers": listPlanningProjectIdentifiers(),
    }


@app.get("/api/planning-projects")
def getPlanningProjects(
    q: str | None = Query(None),
    include_closed: bool = Query(False),
    limit: int = Query(100, ge=1, le=500),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensurePlanningProjectsTable()
    return {
        "projects": listPlanningProjects(searchText=q, includeClosed=include_closed, limit=limit),
        "total": countPlanningProjects(searchText=q, includeClosed=include_closed),
        "limit": limit,
    }


@app.get("/api/projects-summary")
def getProjectsSummaryApi(
    report_date: str | None = Query(None),
    direction: str | None = Query("КОТ"),
    is_closed: bool = Query(False),
    enabled_only: bool = Query(True),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()

    try:
        reportDate = date.fromisoformat(str(report_date or date.today().isoformat()))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Некорректная дата отчета.") from exc

    projects = _listProjectsSummaryRows(
        reportDate=reportDate,
        direction=direction,
        isClosed=is_closed,
        enabledOnly=enabled_only,
    )
    return {
        "projects": projects,
        "report_date": reportDate.isoformat(),
        "report_year": reportDate.year,
        "direction": str(direction or "").strip(),
        "is_closed": bool(is_closed),
        "enabled_only": bool(enabled_only),
    }


@app.get("/api/projects-summary-v2")
def getProjectsSummaryApiV2(
    report_date: str | None = Query(None),
    direction: str | None = Query(None),
    is_closed: bool | None = Query(None),
    enabled_only: bool = Query(True),
    versioned_on_report_date: bool = Query(False),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()

    try:
        reportDate = date.fromisoformat(str(report_date or date.today().isoformat()))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Некорректная дата отчета.") from exc

    projects = _listProjectsSummaryRows(
        reportDate=reportDate,
        direction=direction,
        isClosed=is_closed,
        enabledOnly=enabled_only,
        versionedOnReportDate=versioned_on_report_date,
    )
    groups = _buildProjectsSummaryGroups(projects, reportDate)
    return {
        "projects": projects,
        "groups": groups,
        "report_date": reportDate.isoformat(),
        "report_year": reportDate.year,
        "direction": str(direction or "").strip(),
        "is_closed": None if is_closed is None else bool(is_closed),
        "enabled_only": bool(enabled_only),
        "versioned_on_report_date": bool(versioned_on_report_date),
    }


@app.get("/api/projects-summary/export.csv")
def exportProjectsSummaryCsv(
    report_date: str | None = Query(None),
    direction: str | None = Query(None),
    is_closed: bool | None = Query(None),
    enabled_only: bool = Query(True),
    versioned_on_report_date: bool = Query(False),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    ensurePlanningProjectsTable()

    try:
        reportDate = date.fromisoformat(str(report_date or date.today().isoformat()))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail="Некорректная дата отчета.") from exc

    projects = _listProjectsSummaryRows(
        reportDate=reportDate,
        direction=direction,
        isClosed=is_closed,
        enabledOnly=enabled_only,
        versionedOnReportDate=versioned_on_report_date,
    )
    groups = _buildProjectsSummaryGroups(projects, reportDate)

    output = io.StringIO(newline="")
    output.write("sep=;\n")
    writer = csv.writer(output, delimiter=";")
    writer.writerow(
        [
            "Идентификатор в Redmine",
            "Разработка: факт за год, ч",
            "Прогноз по разработке на год",
            "Прогноз остатка (=прогноз - факт)",
            "Остаток по заведенным задачам",
            "Небаланс",
            "Направление",
            "Заказчик",
            "Название проекта",
            "ПМ",
            "Проект закрыт",
            "Лимит разработки с багами",
            "Лимит разработки на год отчета",
            "Часы разработки с багами",
            "Часы разработки на год отчета",
        ]
    )
    for group in groups:
        items = list(group.get("items") or [])
        identifier = str(group.get("redmine_identifier") or "")
        factAverage = group.get("development_spent_hours_year_average")
        forecastYear = group.get("development_forecast_year_hours")
        forecastRemaining = group.get("development_forecast_remaining_hours")
        remaining = group.get("development_remaining_hours")
        imbalance = group.get("development_imbalance_hours")
        developmentLimit = group.get("development_limit_hours")
        reportYearLimit = group.get("report_year_limit_hours")
        for itemIndex, item in enumerate(items):
            writer.writerow(
                [
                    identifier if itemIndex == 0 else "",
                    formatPageHours(factAverage) if itemIndex == 0 and factAverage not in (None, "") else "",
                    formatPageHours(forecastYear) if itemIndex == 0 and forecastYear not in (None, "") else "",
                    formatPageHours(forecastRemaining) if itemIndex == 0 and forecastRemaining not in (None, "") else "",
                    formatPageHours(remaining) if itemIndex == 0 and remaining not in (None, "") else "",
                    formatPageHours(imbalance) if itemIndex == 0 and imbalance not in (None, "") else "",
                    str(item.get("direction") or ""),
                    str(item.get("customer") or ""),
                    str(item.get("project_name") or ""),
                    str(item.get("pm_name") or ""),
                    "Да" if item.get("is_closed") is True else "Нет" if item.get("is_closed") is False else "",
                    formatPageHours(developmentLimit) if itemIndex == 0 and developmentLimit not in (None, "") else "",
                    formatPageHours(reportYearLimit) if itemIndex == 0 and reportYearLimit not in (None, "") else "",
                    formatPageHours(item.get("development_hours")) if item.get("development_hours") not in (None, "") else "",
                    formatPageHours(item.get("report_year_hours")) if item.get("report_year_hours") not in (None, "") else "",
                ]
            )

    csvBytes = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=csvBytes,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": 'attachment; filename="projects_summary.csv"'},
    )


@app.get("/api/planning-projects/export.csv")
def exportPlanningProjectsCsv(
    q: str | None = Query(None),
    include_closed: bool = Query(False),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensurePlanningProjectsTable()
    projects = listPlanningProjects(searchText=q, includeClosed=include_closed, limit=None)

    output = io.StringIO(newline="")
    output.write("sep=;\n")
    writer = csv.writer(output, delimiter=";")
    writer.writerow(
        [
            "Направление",
            "Закрыт",
            "Заказчик",
            "Название проекта",
            "Идентификатор в Redmine",
            "ПМ",
            "Дата старта",
            "Следующий дедлайн",
            "Дата окончания",
            "Часы разработки с багами",
            "Год 1",
            "Часы по году 1",
            "Год 2",
            "Часы по году 2",
            "Год 3",
            "Часы по году 3",
            "Базовая оценка",
            "P1 (факт / база), %",
            "P2 (факт с багами / факт), %",
            "Использовать План с рисками",
            "Док с оценкой",
            "Bitrix",
            "Комментарий",
        ]
    )
    for project in projects:
        writer.writerow(
            [
                str(project.get("direction") or ""),
                "Да" if project.get("is_closed") else "",
                str(project.get("customer") or ""),
                str(project.get("project_name") or ""),
                str(project.get("redmine_identifier") or ""),
                str(project.get("pm_name") or ""),
                str(project.get("start_date") or ""),
                str(project.get("next_deadline") or ""),
                str(project.get("end_date") or ""),
                formatPageHours(project.get("development_hours")) if project.get("development_hours") not in (None, "") else "",
                str(project.get("year_1") or ""),
                formatPageHours(project.get("hours_1")) if project.get("hours_1") not in (None, "") else "",
                str(project.get("year_2") or ""),
                formatPageHours(project.get("hours_2")) if project.get("hours_2") not in (None, "") else "",
                str(project.get("year_3") or ""),
                formatPageHours(project.get("hours_3")) if project.get("hours_3") not in (None, "") else "",
                formatPageHours(project.get("baseline_estimate_hours")) if project.get("baseline_estimate_hours") not in (None, "") else "",
                formatPageHours(project.get("p1")) if project.get("p1") not in (None, "") else "",
                formatPageHours(project.get("p2")) if project.get("p2") not in (None, "") else "",
                "Да" if bool(project.get("use_risk_plan")) else "Нет",
                str(project.get("estimate_doc_url") or ""),
                str(project.get("bitrix_url") or ""),
                str(project.get("comment_text") or ""),
            ]
        )

    csvBytes = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=csvBytes,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": 'attachment; filename="planning_projects.csv"'},
    )


@app.post("/api/planning-projects")
def createPlanningProjectApi(payload: PlanningProjectPayload) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensurePlanningProjectsTable()
    createdProject = createPlanningProject(normalizePlanningProjectPayload(payload))
    return {"project": createdProject, "projects": listPlanningProjects()}


@app.put("/api/planning-projects/{planning_project_id}")
def updatePlanningProjectApi(planning_project_id: int, payload: PlanningProjectPayload) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensurePlanningProjectsTable()
    updatedProject = updatePlanningProject(planning_project_id, normalizePlanningProjectPayload(payload))
    if updatedProject is None:
        raise HTTPException(status_code=404, detail="Запись не найдена")
    return {"project": updatedProject, "projects": listPlanningProjects()}


@app.delete("/api/planning-projects/{planning_project_id}")
def deletePlanningProjectApi(planning_project_id: int) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensurePlanningProjectsTable()
    deleted = deletePlanningProject(planning_project_id)
    if not deleted:
        raise HTTPException(status_code=404, detail="Запись не найдена")
    return {"deleted": True, "projects": listPlanningProjects()}


@app.get("/projects/{project_redmine_id}/latest-snapshot-issues", response_class=HTMLResponse)
def getProjectLatestSnapshotIssuesPage(
    project_redmine_id: int,
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    return _renderHtmlPage(buildLatestSnapshotIssuesPageClean(project_redmine_id, captured_for_date))


@app.get("/api/projects/{project_redmine_id}/latest-snapshot-issues")
def getProjectLatestSnapshotIssuesData(
    project_redmine_id: int,
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    page: int = Query(1, ge=1),
    page_size: int = Query(1000, ge=10, le=10000),
    issue_id: str | None = Query(None),
    subject: str | None = Query(None),
    tracker: list[str] = Query([]),
    status: list[str] = Query([]),
    done_ratio_op: str | None = Query(None),
    done_ratio_value: str | None = Query(None),
    baseline_op: str | None = Query(None),
    baseline_value: str | None = Query(None),
    estimated_op: str | None = Query(None),
    estimated_value: str | None = Query(None),
    risk_op: str | None = Query(None),
    risk_value: str | None = Query(None),
    volume_op: str | None = Query(None),
    volume_value: str | None = Query(None),
    risk_volume_op: str | None = Query(None),
    risk_volume_value: str | None = Query(None),
    remaining_op: str | None = Query(None),
    remaining_value: str | None = Query(None),
    risk_remaining_op: str | None = Query(None),
    risk_remaining_value: str | None = Query(None),
    spent_op: str | None = Query(None),
    spent_value: str | None = Query(None),
    spent_year_op: str | None = Query(None),
    spent_year_value: str | None = Query(None),
    closed_on: str | None = Query(None),
    assigned_to: str | None = Query(None),
    fixed_version: str | None = Query(None),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    filters = buildSnapshotIssueFiltersPayload(
        issueId=issue_id,
        subject=subject,
        trackerNames=tracker,
        statusNames=status,
        doneRatioOp=done_ratio_op,
        doneRatioValue=done_ratio_value,
        baselineOp=baseline_op,
        baselineValue=baseline_value,
        estimatedOp=estimated_op,
        estimatedValue=estimated_value,
        riskOp=risk_op,
        riskValue=risk_value,
        volumeOp=volume_op,
        volumeValue=volume_value,
        riskVolumeOp=risk_volume_op,
        riskVolumeValue=risk_volume_value,
        remainingOp=remaining_op,
        remainingValue=remaining_value,
        riskRemainingOp=risk_remaining_op,
        riskRemainingValue=risk_remaining_value,
        spentOp=spent_op,
        spentValue=spent_value,
        spentYearOp=spent_year_op,
        spentYearValue=spent_year_value,
        closedOn=closed_on,
        assignedTo=assigned_to,
        fixedVersion=fixed_version,
    )
    payload = getFilteredSnapshotIssuesForProjectByDate(
        project_redmine_id,
        captured_for_date,
        filters=filters,
        page=page,
        pageSize=page_size,
    )
    payload = enrichSnapshotPayloadWithFeatureForecasts(payload)
    snapshotRun = payload.get("snapshot_run") or {}
    projectIdentifierRaw = str(
        (snapshotRun.get("project_identifier") if isinstance(snapshotRun, dict) else "")
        or ""
    ).strip()
    dynamicSourcePayload = enrichSnapshotPayloadWithFeatureForecasts(
        listFilteredSnapshotIssuesForProjectByDate(
            project_redmine_id,
            captured_for_date,
            filters=filters,
        ),
        projectIdentifierRaw,
    )
    payload["dynamic_summary"] = buildSnapshotDynamicSummary(dynamicSourcePayload.get("issues"))
    snapshotRunForWeeklyLoad = payload.get("snapshot_run") or {}
    capturedForWeeklyLoad = (
        str(snapshotRunForWeeklyLoad.get("captured_for_date") or "").strip()
        if isinstance(snapshotRunForWeeklyLoad, dict)
        else ""
    )
    payload["weekly_developer_load"] = buildSnapshotWeeklyDeveloperLoad(
        project_redmine_id,
        capturedForWeeklyLoad,
    )
    return payload


@app.get("/projects/{project_redmine_id}/latest-snapshot-issues/export.csv")
def exportProjectLatestSnapshotIssuesCsv(
    project_redmine_id: int,
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    issue_id: str | None = Query(None),
    subject: str | None = Query(None),
    tracker: list[str] = Query([]),
    status: list[str] = Query([]),
    done_ratio_op: str | None = Query(None),
    done_ratio_value: str | None = Query(None),
    baseline_op: str | None = Query(None),
    baseline_value: str | None = Query(None),
    estimated_op: str | None = Query(None),
    estimated_value: str | None = Query(None),
    risk_op: str | None = Query(None),
    risk_value: str | None = Query(None),
    volume_op: str | None = Query(None),
    volume_value: str | None = Query(None),
    risk_volume_op: str | None = Query(None),
    risk_volume_value: str | None = Query(None),
    remaining_op: str | None = Query(None),
    remaining_value: str | None = Query(None),
    risk_remaining_op: str | None = Query(None),
    risk_remaining_value: str | None = Query(None),
    spent_op: str | None = Query(None),
    spent_value: str | None = Query(None),
    spent_year_op: str | None = Query(None),
    spent_year_value: str | None = Query(None),
    closed_on: str | None = Query(None),
    assigned_to: str | None = Query(None),
    fixed_version: str | None = Query(None),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    filters = buildSnapshotIssueFiltersPayload(
        issueId=issue_id,
        subject=subject,
        trackerNames=tracker,
        statusNames=status,
        doneRatioOp=done_ratio_op,
        doneRatioValue=done_ratio_value,
        baselineOp=baseline_op,
        baselineValue=baseline_value,
        estimatedOp=estimated_op,
        estimatedValue=estimated_value,
        riskOp=risk_op,
        riskValue=risk_value,
        volumeOp=volume_op,
        volumeValue=volume_value,
        riskVolumeOp=risk_volume_op,
        riskVolumeValue=risk_volume_value,
        remainingOp=remaining_op,
        remainingValue=remaining_value,
        riskRemainingOp=risk_remaining_op,
        riskRemainingValue=risk_remaining_value,
        spentOp=spent_op,
        spentValue=spent_value,
        spentYearOp=spent_year_op,
        spentYearValue=spent_year_value,
        closedOn=closed_on,
        assignedTo=assigned_to,
        fixedVersion=fixed_version,
    )
    exportPayload = listFilteredSnapshotIssuesForProjectByDate(
        project_redmine_id,
        captured_for_date,
        filters=filters,
    )
    exportPayload = enrichSnapshotPayloadWithFeatureForecasts(exportPayload)
    snapshotRun = exportPayload.get("snapshot_run")
    if snapshotRun is None:
        raise HTTPException(status_code=404, detail="Срез проекта не найден")

    output = io.StringIO(newline="")
    output.write("sep=;\n")
    writer = csv.writer(output, delimiter=";")
    writer.writerow(
        [
            "ID",
            "Группа Feature",
            "Тема",
            "Трекер",
            "Статус",
            "Готово, %",
            "Базовая оценка, ч",
            "План, ч",
            "План с рисками, ч",
            "Объем, ч",
            "Объем (для Плана с рисками), ч",
            "Остаток, ч",
            "Остаток (для Плана с рисками), ч",
            "Прогноз, ч",
            "Прогноз (для Плана с рисками), ч",
            "Факт всего, ч",
            "Факт за год, ч",
            "Закрыта",
            "Исполнитель",
            "Версия",
        ]
    )
    groupedIssues: dict[str, dict[str, object]] = {}
    for issue in exportPayload.get("issues") or []:
        groupId = issue.get("feature_group_issue_redmine_id")
        groupKey = f"feature-{groupId}" if groupId else "virtual-feature"
        groupEntry = groupedIssues.setdefault(
            groupKey,
            {
                "group_issue": issue,
                "child_issues": [],
            },
        )
        if not issue.get("is_feature_group_root"):
            castChildIssues = groupEntry["child_issues"]
            if isinstance(castChildIssues, list):
                castChildIssues.append(issue)

    for groupEntry in groupedIssues.values():
        issue = groupEntry.get("group_issue") or {}
        isVirtualGroup = bool(issue.get("feature_group_is_virtual"))
        groupId = issue.get("feature_group_issue_redmine_id")
        writer.writerow(
            [
                "" if isVirtualGroup else groupId or "",
                str(issue.get("feature_group_subject") or "без Feature"),
                str(issue.get("feature_group_subject") or "без Feature"),
                "—" if isVirtualGroup else str(issue.get("feature_group_tracker_name") or "Feature"),
                "—" if isVirtualGroup else str(issue.get("feature_group_status_name") or "—"),
                "—" if isVirtualGroup else (issue.get("feature_group_done_ratio") if issue.get("feature_group_done_ratio") is not None else 0),
                "—" if isVirtualGroup else formatPageHours(issue.get("feature_group_baseline_estimate_hours")),
                "—" if isVirtualGroup else formatPageHours(issue.get("feature_group_estimated_hours")),
                "—" if isVirtualGroup else formatPageHours(issue.get("feature_group_risk_estimate_hours")),
                "—",
                "—",
                "—",
                "—",
                formatPageHours(issue.get("feature_forecast_hours")),
                formatPageHours(issue.get("feature_risk_forecast_hours")),
                "—" if isVirtualGroup else formatPageHours(issue.get("feature_group_spent_hours")),
                "—" if isVirtualGroup else formatPageHours(issue.get("feature_group_spent_hours_year")),
                "—" if isVirtualGroup else formatSnapshotPageDateTime(issue.get("feature_group_closed_on")),
                "—" if isVirtualGroup else str(issue.get("feature_group_assigned_to_name") or "—"),
                "—" if isVirtualGroup else str(issue.get("feature_group_fixed_version_name") or "—"),
            ]
        )

        childIssues = groupEntry.get("child_issues")
        orderedIssues = buildSnapshotTreeOrderPy(childIssues if isinstance(childIssues, list) else [])
        for orderedIssue in orderedIssues:
            treeDepth = int(orderedIssue.get("__treeDepth") or 0)
            indentedSubject = f"{'  ' * treeDepth}{str(orderedIssue.get('subject') or '—')}"
            writer.writerow(
                [
                    orderedIssue.get("issue_redmine_id") or "",
                    str(orderedIssue.get("feature_group_subject") or "без Feature"),
                    indentedSubject,
                    str(orderedIssue.get("tracker_name") or "—"),
                    str(orderedIssue.get("status_name") or "—"),
                    orderedIssue.get("done_ratio") if orderedIssue.get("done_ratio") is not None else 0,
                    formatPageHours(orderedIssue.get("baseline_estimate_hours")),
                    formatPageHours(orderedIssue.get("estimated_hours")),
                    formatPageHours(orderedIssue.get("risk_estimate_hours")),
                    formatPageHours(orderedIssue.get("volume_hours")),
                    formatPageHours(orderedIssue.get("risk_volume_hours")),
                    formatPageHours(orderedIssue.get("remaining_hours")),
                    formatPageHours(orderedIssue.get("risk_remaining_hours")),
                    "",
                    "",
                    formatPageHours(orderedIssue.get("spent_hours")),
                    formatPageHours(orderedIssue.get("spent_hours_year")),
                    formatSnapshotPageDateTime(orderedIssue.get("closed_on")),
                    str(orderedIssue.get("assigned_to_name") or "—"),
                    str(orderedIssue.get("fixed_version_name") or "—"),
                ]
            )

    fileIdentifier = str(snapshotRun.get("project_identifier") or f"project_{project_redmine_id}")
    safeIdentifier = "".join(character if character.isalnum() or character in {"-", "_"} else "_" for character in fileIdentifier)
    fileDate = str(snapshotRun.get("captured_for_date") or "latest")
    fileName = f"snapshot_{safeIdentifier}_{fileDate}.csv"
    csvText = output.getvalue()
    csvBytes = csvText.encode("cp1251", errors="replace")
    return Response(
        content=csvBytes,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": f'attachment; filename="{fileName}"'},
    )


@app.get("/projects/{project_redmine_id}/time-entries")
def getProjectSnapshotTimeEntriesPage(
    project_redmine_id: int,
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    date_from: str | None = Query(None, description="Дата начала периода в формате YYYY-MM-DD"),
    date_to: str | None = Query(None, description="Дата конца периода в формате YYYY-MM-DD"),
) -> RedirectResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    queryParts = [f"project_redmine_id={quote(str(project_redmine_id))}"]
    if captured_for_date:
        queryParts.append(f"captured_for_date={quote(captured_for_date)}")
    if date_from:
        queryParts.append(f"date_from={quote(date_from)}")
    if date_to:
        queryParts.append(f"date_to={quote(date_to)}")
    return RedirectResponse(url=f"/time-entries?{'&'.join(queryParts)}", status_code=303)


@app.get("/time-entries", response_class=HTMLResponse)
def getGroupedSnapshotTimeEntriesPage(
    project_redmine_id: list[int] = Query([]),
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    date_from: str | None = Query(None, description="Дата начала периода в формате YYYY-MM-DD"),
    date_to: str | None = Query(None, description="Дата конца периода в формате YYYY-MM-DD"),
) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    ensureProjectsTable()
    return _renderHtmlPage(
        buildGroupedSnapshotTimeEntriesPage(
            project_redmine_id,
            captured_for_date,
            date_from,
            date_to,
        )
    )


@app.get("/time-entries/export.xls")
def exportGroupedSnapshotTimeEntriesExcel(
    request: Request,
    project_redmine_id: list[int] = Query([]),
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    date_from: str | None = Query(None, description="Дата начала периода в формате YYYY-MM-DD"),
    date_to: str | None = Query(None, description="Дата конца периода в формате YYYY-MM-DD"),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    ensureProjectsTable()

    today = date.today()
    selectedCapturedForDate = _normalizeSnapshotTimeEntriesDateValue(captured_for_date, today.isoformat())
    selectedDateFrom = _normalizeSnapshotTimeEntriesDateValue(date_from, date(today.year, 1, 1).isoformat())
    selectedDateTo = _normalizeSnapshotTimeEntriesDateValue(date_to, today.isoformat())
    if selectedDateFrom > selectedDateTo:
        selectedDateFrom, selectedDateTo = selectedDateTo, selectedDateFrom
    if (date.fromisoformat(selectedDateTo) - date.fromisoformat(selectedDateFrom)).days + 1 > SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS:
        raise HTTPException(
            status_code=400,
            detail=f"Период выгрузки списаний времени не должен превышать {SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS} дней.",
        )

    projectIds = sorted({int(projectId) for projectId in project_redmine_id if int(projectId or 0) > 0})
    storedProjectsById = {
        int(project.get("redmine_id") or 0): project
        for project in listStoredProjects()
        if int(project.get("redmine_id") or 0) > 0
    }
    timeEntries: list[dict[str, object]] = []
    for projectId in projectIds:
        try:
            snapshotPayload = getSnapshotTimeEntriesForProjectByDateRange(
                projectId,
                selectedCapturedForDate,
                selectedDateFrom,
                selectedDateTo,
            )
        except Exception:
            continue
        for entry in snapshotPayload.get("time_entries") or []:
            item = dict(entry)
            item.setdefault("project_redmine_id", projectId)
            if not item.get("project_name"):
                item["project_name"] = (storedProjectsById.get(projectId) or {}).get("name") or f"Проект {projectId}"
            timeEntries.append(item)

    filters = _buildSnapshotTimeEntryFiltersFromQueryParams(request.query_params)
    filters.pop("project_redmine_id", None)
    exportEntries = _applySnapshotTimeEntriesFilters(timeEntries, filters)
    projectPart = "_".join(str(projectId) for projectId in projectIds) or "projects"
    fileName = f"time_entries_{projectPart}_{selectedCapturedForDate}_{selectedDateFrom}_{selectedDateTo}.xls"
    return _buildSnapshotTimeEntriesExcelResponse(exportEntries, fileName)


@app.get("/projects/{project_redmine_id}/time-entries/export.csv")
def exportProjectSnapshotTimeEntriesCsv(
    request: Request,
    project_redmine_id: int,
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    date_from: str | None = Query(None, description="Дата начала периода в формате YYYY-MM-DD"),
    date_to: str | None = Query(None, description="Дата конца периода в формате YYYY-MM-DD"),
    id: str | None = Query(None),
    snapshot_run_id: str | None = Query(None),
    project_name: str | None = Query(None),
    time_entry_redmine_id: str | None = Query(None),
    issue_redmine_id: str | None = Query(None),
    issue_subject: str | None = Query(None),
    issue_tracker_name: str | None = Query(None),
    issue_status_name: str | None = Query(None),
    user_id: str | None = Query(None),
    user_name: str | None = Query(None),
    activity_id: str | None = Query(None),
    activity_name: str | None = Query(None),
    hours: str | None = Query(None),
    comments: str | None = Query(None),
    spent_on: str | None = Query(None),
    created_on: str | None = Query(None),
    updated_on: str | None = Query(None),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    queryParams = request.query_params
    filters = {
        "id": id,
        "snapshot_run_id": snapshot_run_id,
        "project_redmine_id": queryParams.get("project_redmine_id"),
        "project_name": project_name,
        "time_entry_redmine_id": time_entry_redmine_id,
        "issue_redmine_id": issue_redmine_id,
        "issue_subject": issue_subject,
        "issue_tracker_name": queryParams.getlist("issue_tracker_name") or issue_tracker_name,
        "issue_status_name": queryParams.getlist("issue_status_name") or issue_status_name,
        "user_id": user_id,
        "user_name": user_name,
        "activity_id": activity_id,
        "activity_name": queryParams.getlist("activity_name") or activity_name,
        "hours": hours,
        "comments": comments,
        "spent_on": spent_on,
        "created_on": created_on,
        "updated_on": updated_on,
    }
    today = date.today()
    selectedCapturedForDate = _normalizeSnapshotTimeEntriesDateValue(captured_for_date, today.isoformat())
    selectedDateFrom = _normalizeSnapshotTimeEntriesDateValue(date_from, date(today.year, 1, 1).isoformat())
    selectedDateTo = _normalizeSnapshotTimeEntriesDateValue(date_to, today.isoformat())
    if selectedDateFrom > selectedDateTo:
        selectedDateFrom, selectedDateTo = selectedDateTo, selectedDateFrom
    if (date.fromisoformat(selectedDateTo) - date.fromisoformat(selectedDateFrom)).days + 1 > SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS:
        raise HTTPException(
            status_code=400,
            detail=f"Период выгрузки списаний времени не должен превышать {SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS} дней.",
        )

    payload = getSnapshotTimeEntriesForProjectByDateRange(
        project_redmine_id,
        selectedCapturedForDate,
        selectedDateFrom,
        selectedDateTo,
    )
    snapshotRun = payload.get("snapshot_run")
    if snapshotRun is None:
        raise HTTPException(status_code=404, detail="Срез проекта не найден")

    exportEntries = _applySnapshotTimeEntriesFilters(list(payload.get("time_entries") or []), filters)

    output = io.StringIO(newline="")
    output.write("sep=;\n")
    writer = csv.writer(output, delimiter=";")
    writer.writerow([str(column["label"]) for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG])
    for entry in exportEntries:
        writer.writerow([
            _formatSnapshotTimeEntryCellValue(str(column["key"]), entry.get(column["key"]))
            for column in SNAPSHOT_TIME_ENTRY_COLUMN_CONFIG
        ])

    fileIdentifier = str(snapshotRun.get("project_identifier") or f"project_{project_redmine_id}")
    safeIdentifier = "".join(character if character.isalnum() or character in {"-", "_"} else "_" for character in fileIdentifier)
    fileName = f"time_entries_{safeIdentifier}_{selectedCapturedForDate}_{selectedDateFrom}_{selectedDateTo}.csv"
    csvBytes = output.getvalue().encode("cp1251", errors="replace")
    return Response(
        content=csvBytes,
        media_type="text/csv; charset=windows-1251",
        headers={"Content-Disposition": f'attachment; filename="{fileName}"'},
    )


@app.get("/projects/{project_redmine_id}/time-entries/export.xls")
def exportProjectSnapshotTimeEntriesExcel(
    request: Request,
    project_redmine_id: int,
    captured_for_date: str | None = Query(None, description="Дата среза в формате YYYY-MM-DD"),
    date_from: str | None = Query(None, description="Дата начала периода в формате YYYY-MM-DD"),
    date_to: str | None = Query(None, description="Дата конца периода в формате YYYY-MM-DD"),
) -> Response:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    today = date.today()
    selectedCapturedForDate = _normalizeSnapshotTimeEntriesDateValue(captured_for_date, today.isoformat())
    selectedDateFrom = _normalizeSnapshotTimeEntriesDateValue(date_from, date(today.year, 1, 1).isoformat())
    selectedDateTo = _normalizeSnapshotTimeEntriesDateValue(date_to, today.isoformat())
    if selectedDateFrom > selectedDateTo:
        selectedDateFrom, selectedDateTo = selectedDateTo, selectedDateFrom
    if (date.fromisoformat(selectedDateTo) - date.fromisoformat(selectedDateFrom)).days + 1 > SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS:
        raise HTTPException(
            status_code=400,
            detail=f"Период выгрузки списаний времени не должен превышать {SNAPSHOT_TIME_ENTRIES_MAX_RANGE_DAYS} дней.",
        )

    payload = getSnapshotTimeEntriesForProjectByDateRange(
        project_redmine_id,
        selectedCapturedForDate,
        selectedDateFrom,
        selectedDateTo,
    )
    snapshotRun = payload.get("snapshot_run")
    if snapshotRun is None:
        raise HTTPException(status_code=404, detail="Срез проекта не найден")

    filters = _buildSnapshotTimeEntryFiltersFromQueryParams(request.query_params)
    exportEntries = _applySnapshotTimeEntriesFilters(list(payload.get("time_entries") or []), filters)
    fileIdentifier = str(snapshotRun.get("project_identifier") or f"project_{project_redmine_id}")
    safeIdentifier = "".join(character if character.isalnum() or character in {"-", "_"} else "_" for character in fileIdentifier)
    fileName = f"time_entries_{safeIdentifier}_{selectedCapturedForDate}_{selectedDateFrom}_{selectedDateTo}.xls"
    return _buildSnapshotTimeEntriesExcelResponse(exportEntries, fileName)


@app.get("/projects/{project_redmine_id}/compare-snapshots", response_class=HTMLResponse)
def getProjectSnapshotComparePage(
    project_redmine_id: int,
    left_date: str | None = Query(None, description="Дата первого среза в формате YYYY-MM-DD"),
    right_date: str | None = Query(None, description="Дата второго среза в формате YYYY-MM-DD"),
    field: list[str] = Query([]),
    include_missing: int = Query(0),
) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    return _renderHtmlPage(
        buildSnapshotComparisonPage(
            project_redmine_id,
            left_date,
            right_date,
            field,
            includeMissingIssues=bool(include_missing),
        )
    )


@app.get("/projects/{project_redmine_id}/burndown", response_class=HTMLResponse)
def getProjectBurndownPage(
    project_redmine_id: int,
    start_date: str | None = Query(None),
    end_date: str | None = Query(None),
    p1: str | None = Query(None),
    p2: str | None = Query(None),
    use_risk_plan: int | None = Query(None),
    use_risk_plan_present: int | None = Query(None),
) -> HTMLResponse:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureProjectsTable()
    ensureIssueSnapshotTables()
    return _renderHtmlPage(
        buildBurndownPage(
            project_redmine_id,
            start_date,
            end_date,
            p1,
            p2,
            None if use_risk_plan_present is None and use_risk_plan is None else bool(use_risk_plan),
        )
    )


@app.post("/api/projects/refresh")
@notify_sync("Redmine", "Список проектов")
def refreshProjects() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    requireProjectSyncConfig()
    ensureProjectsTable()

    try:
        projects = fetchAllProjectsFromRedmine(config.redmineUrl, config.apiKey)
        syncStats = syncProjects(projects)
    except requests.RequestException as error:
        raise HTTPException(status_code=502, detail="Синхронизация Redmine не выполнена. " + safe_error(error)) from error

    return {
        "added_count": syncStats["added_count"],
        "updated_count": syncStats["updated_count"],
        "projects": listStoredProjects(),
    }


@app.post("/api/projects/settings")
def updateProjectSettings(request: Request, payload: ProjectSettingsUpdate) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    currentUser = _requireAuthenticatedUser(request)
    ensureProjectsTable()
    settingsStats = updateProjectLoadSettings(
        payload.enabled_project_ids,
        payload.partial_project_ids,
        str(currentUser.get("login") or ""),
    )
    return {
        "enabled_count": settingsStats["enabled_count"],
        "partial_count": settingsStats["partial_count"],
        "projects": listStoredProjects(),
    }


@app.get("/api/issues/snapshots/runs")
def getIssueSnapshotRuns() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    return {
        "snapshot_runs": listRecentIssueSnapshotRuns(limit=None),
        "total_count": countIssueSnapshotRuns(),
    }


@app.delete("/api/issues/snapshots/by-date")
def deleteIssueSnapshotsByDate(
    captured_for_date: str = Query(..., description="Дата в формате YYYY-MM-DD"),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()

    try:
        datetime.strptime(captured_for_date, "%Y-%m-%d")
    except ValueError as error:
        raise HTTPException(status_code=400, detail="captured_for_date must be YYYY-MM-DD") from error

    result = deleteIssueSnapshotsForDate(captured_for_date)
    result["snapshot_runs"] = listRecentIssueSnapshotRuns(limit=200)
    result["total_count"] = countIssueSnapshotRuns()
    return result


@app.delete("/api/issues/snapshots/project/{project_redmine_id}/by-date")
def deleteIssueSnapshotByProjectDate(
    project_redmine_id: int,
    captured_for_date: str = Query(..., description="Дата в формате YYYY-MM-DD"),
) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()

    try:
        datetime.strptime(captured_for_date, "%Y-%m-%d")
    except ValueError as error:
        raise HTTPException(status_code=400, detail="captured_for_date must be YYYY-MM-DD") from error

    result = deleteIssueSnapshotForProjectDate(project_redmine_id, captured_for_date)
    result["available_dates"] = getSnapshotIssuesForProjectByDate(project_redmine_id, None).get("available_dates", [])
    return result


@app.post("/api/issues/snapshots/prune")
def pruneIssueSnapshots() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    ensureIssueSnapshotTables()
    result = pruneUnchangedIssueSnapshots()
    result["snapshot_runs"] = listRecentIssueSnapshotRuns(limit=None)
    result["total_count"] = countIssueSnapshotRuns()
    return result


@app.post("/api/issues/snapshots/capture")
def captureIssueSnapshots() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    requireProjectSyncConfig()
    ensureProjectsTable()
    ensureIssueSnapshotTables()

    if isIssueSnapshotCaptureRunning():
        return {
            "started": False,
            "detail": "Получение срезов уже выполняется.",
            **getIssueSnapshotCaptureStatus(),
        }

    started = startIssueSnapshotCaptureInBackground()
    return {
        "started": started,
        "detail": "Получение срезов запущено в фоновом режиме.",
        **getIssueSnapshotCaptureStatus(),
    }


@app.post("/api/issues/snapshots/capture-project/{project_redmine_id}")
def captureIssueSnapshotByProject(project_redmine_id: int) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    requireProjectSyncConfig()
    ensureProjectsTable()
    ensureIssueSnapshotTables()

    if isIssueSnapshotCaptureRunning():
        return {
            "started": False,
            "detail": "Другое получение срезов уже выполняется.",
            **getIssueSnapshotCaptureStatus(),
        }

    project = next((item for item in listStoredProjects() if int(item.get("redmine_id") or 0) == project_redmine_id), None)
    if project is None:
        raise HTTPException(status_code=404, detail="Project not found")
    if not bool(project.get("is_enabled")):
        raise HTTPException(status_code=400, detail="Проект выключен для загрузки")

    started = startProjectIssueSnapshotCaptureInBackground(project_redmine_id)
    return {
        "started": started,
        "detail": f"Получение среза по проекту «{project.get('name') or project_redmine_id}» запущено.",
        **getIssueSnapshotCaptureStatus(),
    }


@app.post("/api/issues/snapshots/recapture-project/{project_redmine_id}")
def recaptureIssueSnapshotByProject(project_redmine_id: int) -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    requireProjectSyncConfig()
    ensureProjectsTable()
    ensureIssueSnapshotTables()

    if isIssueSnapshotCaptureRunning():
        return {
            "started": False,
            "detail": "Другое получение срезов уже выполняется.",
            **getIssueSnapshotCaptureStatus(),
        }

    project = next((item for item in listStoredProjects() if int(item.get("redmine_id") or 0) == project_redmine_id), None)
    if project is None:
        raise HTTPException(status_code=404, detail="Project not found")
    if not bool(project.get("is_enabled")):
        raise HTTPException(status_code=400, detail="Проект выключен для загрузки")

    capturedForDate = getSnapshotBusinessDateIso()
    deleteIssueSnapshotForProjectDate(project_redmine_id, capturedForDate)
    started = startProjectIssueSnapshotCaptureInBackground(project_redmine_id)

    return {
        **getIssueSnapshotCaptureStatus(),
        "started": started,
        "captured_for_date": capturedForDate,
        "detail": f"Повторное получение среза по проекту «{project.get('name') or project_redmine_id}» запущено.",
    }


@app.post("/api/issues/snapshots/recapture")
def recaptureIssueSnapshots() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    requireProjectSyncConfig()
    ensureProjectsTable()
    ensureIssueSnapshotTables()

    if isIssueSnapshotCaptureRunning():
        return {
            "started": False,
            "detail": "Другое получение срезов уже выполняется.",
            **getIssueSnapshotCaptureStatus(),
        }

    capturedForDate = getSnapshotBusinessDateIso()
    enabledProjects = [project for project in listStoredProjects() if bool(project.get("is_enabled"))]

    for project in enabledProjects:
        projectId = int(project.get("redmine_id") or 0)
        if projectId:
            deleteIssueSnapshotForProjectDate(projectId, capturedForDate)

    started = startIssueSnapshotCaptureInBackground()
    return {
        **getIssueSnapshotCaptureStatus(),
        "started": started,
        "captured_for_date": capturedForDate,
        "detail": "Обновление последних срезов запущено.",
    }
@app.get("/api/issues/snapshots/capture-status")
def getIssueSnapshotCaptureProgress() -> dict[str, object]:
    return getIssueSnapshotCaptureStatus()


@app.get("/api/issues/snapshots/capture-errors")
def getIssueSnapshotCaptureErrors(limit: int = Query(50, ge=1, le=500)) -> dict[str, object]:
    ensureIssueSnapshotTables()
    return {"errors": listIssueSnapshotCaptureErrors(limit)}


@app.get("/api/redmine/issues/{issue_redmine_id}/snapshot-diagnostics")
def getRedmineIssueSnapshotDiagnostics(
    issue_redmine_id: int,
    project_redmine_id: int = Query(..., description="Redmine ID проекта, для которого проверяем попадание в срез"),
) -> dict[str, object]:
    requireProjectSyncConfig()
    ensureProjectsTable()

    project = next((item for item in listStoredProjects() if int(item.get("redmine_id") or 0) == int(project_redmine_id)), None)
    if project is None:
        raise HTTPException(status_code=404, detail="Project not found")

    try:
        session = _buildRedmineApiSession()
        response = session.get(
            f"{config.redmineUrl.rstrip('/')}/issues/{issue_redmine_id}.json",
            params={"include": "children"},
            timeout=60,
        )
        response.raise_for_status()
        issuePayload = (response.json() or {}).get("issue") or {}
    except requests.HTTPError as error:
        statusCode = error.response.status_code if error.response is not None else 502
        raise HTTPException(status_code=statusCode, detail=f"Redmine issue request failed: {error}") from error
    except requests.RequestException as error:
        raise HTTPException(status_code=502, detail=f"Redmine request failed: {error}") from error

    issueProject = issuePayload.get("project") or {}
    issueProjectId = issueProject.get("id")
    issueProjectName = issueProject.get("name")
    issueProjectIdentifier = issueProject.get("identifier")
    partialLoad = bool(project.get("partial_load"))
    projectIdentifier = str(project.get("identifier") or "")
    cutoffDateIso = f"{datetime.now(UTC).year - 1}-01-01"

    exactProjectMatch = int(issueProjectId or 0) == int(project_redmine_id)
    if not exactProjectMatch:
        includedInSnapshot = False
        inclusionReason = (
            f"Задача сейчас относится к проекту «{issueProjectName or 'без названия'}» "
            f"(id={issueProjectId}), а срез собирается для проекта «{project.get('name') or project_redmine_id}» "
            f"(id={project_redmine_id}) без подпроектов."
        )
    elif not partialLoad:
        includedInSnapshot = True
        inclusionReason = (
            "Для проекта выключена частичная загрузка, поэтому в срез попадают все задачи самого проекта "
            "без дополнительного отбора по статусу или дате закрытия."
        )
    else:
        includedInSnapshot, inclusionReason = _isIssueIncludedByPartialRules(issuePayload, cutoffDateIso)

    return {
        "project": {
            "redmine_id": int(project_redmine_id),
            "name": project.get("name"),
            "identifier": projectIdentifier,
            "partial_load": partialLoad,
            "closed_on_cutoff": cutoffDateIso if partialLoad else None,
        },
        "issue": {
            "id": issue_redmine_id,
            "subject": issuePayload.get("subject"),
            "tracker": (issuePayload.get("tracker") or {}).get("name"),
            "status": (issuePayload.get("status") or {}).get("name"),
            "status_is_closed": bool((issuePayload.get("status") or {}).get("is_closed")),
            "project_id": issueProjectId,
            "project_name": issueProjectName,
            "project_identifier": issueProjectIdentifier,
            "parent_issue_id": (issuePayload.get("parent") or {}).get("id"),
            "baseline_estimate": next(
                (
                    field.get("value")
                    for field in (issuePayload.get("custom_fields") or [])
                    if str(field.get("name") or "") == "Базовая оценка"
                ),
                None,
            ),
            "estimated_hours": issuePayload.get("estimated_hours"),
            "spent_hours": issuePayload.get("spent_hours"),
            "closed_on": issuePayload.get("closed_on"),
            "updated_on": issuePayload.get("updated_on"),
        },
        "included_in_snapshot": includedInSnapshot,
        "reason": inclusionReason,
    }


@app.get("/api/redmine/projects/custom-field-diagnostics")
def getRedmineProjectCustomFieldDiagnostics(
    project_name: str = Query(..., description="Полное или частичное имя проекта в Redmine"),
    field_name: str = Query(..., description="Название или часть названия кастомного поля"),
    sample_size: int = Query(10, ge=1, le=30, description="Сколько задач проверить в проекте"),
) -> dict[str, object]:
    requireProjectSyncConfig()

    normalizedProjectQuery = _normalizeSearchText(project_name)
    if not normalizedProjectQuery:
        raise HTTPException(status_code=400, detail="project_name is empty")

    try:
        redmineProjects = fetchAllProjectsFromRedmine(config.redmineUrl, config.apiKey)
    except requests.RequestException as error:
        raise HTTPException(status_code=502, detail=f"Redmine projects request failed: {error}") from error

    matchedProject = next(
        (
            project
            for project in redmineProjects
            if normalizedProjectQuery in _normalizeSearchText(project.get("name"))
        ),
        None,
    )
    if matchedProject is None:
        raise HTTPException(status_code=404, detail="Project not found in Redmine")

    projectIdentifier = str(matchedProject.get("identifier") or "").strip()
    if not projectIdentifier:
        raise HTTPException(status_code=400, detail="Matched project has no identifier")

    try:
        session = _buildRedmineApiSession()
        response = session.get(
            f"{config.redmineUrl.rstrip('/')}/issues.json",
            params={
                "project_id": projectIdentifier,
                "subproject_id": "!*",
                "status_id": "*",
                "sort": "id:desc",
                "limit": sample_size,
            },
            timeout=90,
        )
        response.raise_for_status()
        issuesPayload = (response.json() or {}).get("issues") or []
    except requests.HTTPError as error:
        statusCode = error.response.status_code if error.response is not None else 502
        raise HTTPException(status_code=statusCode, detail=f"Redmine issues request failed: {error}") from error
    except requests.RequestException as error:
        raise HTTPException(status_code=502, detail=f"Redmine issues request failed: {error}") from error

    sampledIssues: list[dict[str, object]] = []
    issuesWithField: list[dict[str, object]] = []
    allMatchedFieldNames: dict[str, dict[str, object]] = {}

    for issuePayload in issuesPayload:
        matchingFields = _findMatchingCustomFields(issuePayload, field_name)
        issueInfo = {
            "id": issuePayload.get("id"),
            "subject": issuePayload.get("subject"),
            "tracker": (issuePayload.get("tracker") or {}).get("name"),
            "status": (issuePayload.get("status") or {}).get("name"),
            "matching_fields": matchingFields,
        }
        sampledIssues.append(issueInfo)
        if matchingFields:
            issuesWithField.append(issueInfo)
            for field in matchingFields:
                allMatchedFieldNames[str(field.get("name") or "")] = field

    return {
        "project": {
            "redmine_id": matchedProject.get("redmine_id"),
            "name": matchedProject.get("name"),
            "identifier": projectIdentifier,
        },
        "field_query": field_name,
        "sample_size": sample_size,
        "issues_checked": len(sampledIssues),
        "issues_with_field": len(issuesWithField),
        "field_visible": bool(issuesWithField),
        "matched_field_names": sorted(allMatchedFieldNames.keys()),
        "sampled_issues": sampledIssues,
        "issues_with_field_samples": issuesWithField,
    }


@app.get("/api/internal/bitrix/deal-attention")
def getBitrixDealAttentionReport(
    request: Request,
    year: int = Query(default_factory=lambda: date.today().year, ge=2000, le=2100),
) -> dict[str, object]:
    _requireBitrixAccess(request)
    requireBitrixConfig()
    try:
        return buildBitrixDealAttentionReport(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            year=year,
        )
    except requests.HTTPError as error:
        detail = "Bitrix24 deal attention report request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error


@app.get("/api/internal/bitrix/sales-analysis")
def getBitrixSalesAnalysisReport(
    request: Request,
    year: int = Query(default_factory=lambda: date.today().year, ge=2000, le=2100),
) -> dict[str, object]:
    _requireBitrixAccess(request)
    requireBitrixConfig()
    try:
        return buildBitrixSalesAnalysisReport(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            year=year,
        )
    except requests.HTTPError as error:
        detail = "Bitrix24 sales analysis request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"Bitrix24 sales analysis failed: {type(error).__name__}: {error}",
        ) from error


@app.get("/api/internal/bitrix/productive-stale-deals")
def getBitrixProductiveStaleDeals(
    request: Request,
    days: int = Query(30, ge=1, le=3650),
    category: str = Query("АСУРЭО", min_length=1, max_length=100),
) -> dict[str, object]:
    _requireBitrixAccess(request)
    requireBitrixConfig()
    try:
        if not config.databaseUrl:
            raise RuntimeError("DATABASE_URL is not set")
        snapshotPayload = enrichBitrixDealSnapshotResponsibleNames(
            getBitrixDealSnapshotItems(
                page=1,
                pageSize=5000,
                filters={"category_name": category},
            )
        )
        sourceDeals = [
            {
                "id": item.get("deal_id"),
                "title": item.get("title"),
                "stageId": item.get("stage_id"),
                "stageName": item.get("stage_name"),
                "categoryId": item.get("category_id"),
                "categoryName": item.get("category_name"),
                "assignedById": item.get("assigned_by_id"),
                "assignedByName": item.get("assigned_by_name"),
                "companyName": item.get("company_name"),
                "opportunity": item.get("opportunity"),
                "createdTime": item.get("created_time"),
            }
            for item in snapshotPayload.get("deals") or []
            if isinstance(item, dict)
        ]
        report = buildBitrixProductiveStaleDealReport(
            portalUrl=config.bitrixPortalUrl,
            credential=config.bitrixCredential,
            category=category,
            days=days,
            sourceDeals=sourceDeals,
            refreshSourceDeals=True,
        )
        report["snapshot_run"] = snapshotPayload.get("snapshot_run")
        return report
    except requests.HTTPError as error:
        detail = "Bitrix24 productive stale deals request failed."
        if error.response is not None:
            detail = f"{detail} HTTP {error.response.status_code}."
        raise HTTPException(status_code=502, detail=detail) from error
    except RuntimeError as error:
        raise HTTPException(status_code=502, detail=str(error)) from error
    except Exception as error:
        raise HTTPException(
            status_code=502,
            detail=f"Bitrix24 productive stale deals failed: {type(error).__name__}: {error}",
        ) from error


@app.get("/api/internal/bitrix/productive-stale-deals.csv")
def downloadBitrixProductiveStaleDeals(
    request: Request,
    days: int = Query(30, ge=1, le=3650),
    category: str = Query("АСУРЭО", min_length=1, max_length=100),
) -> Response:
    report = getBitrixProductiveStaleDeals(request, days, category)
    columns = [
        ("id", "ID"),
        ("title", "Сделка"),
        ("pipeline", "Воронка"),
        ("stage", "Стадия"),
        ("responsible", "Ответственный"),
        ("company", "Компания"),
        ("amount", "Сумма"),
        ("last_productive_time", "Последнее результативное действие"),
        ("last_productive_type", "Тип действия"),
        ("days_since_productive", "Дней без действия"),
        ("last_productive_text", "Комментарий / тема"),
        ("url", "Ссылка"),
    ]
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=[header for _, header in columns])
    writer.writeheader()
    for item in report.get("deals") or []:
        writer.writerow({header: item.get(key, "") for key, header in columns})
    return Response(
        content="\ufeff" + output.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": (
                f'attachment; filename="bitrix-{report["category"]}-productive-stale-'
                f'{report["as_of_date"]}.csv"'
            )
        },
    )


@app.get("/health")
async def health() -> dict[str, object]:
    bitrixCredentialNormalized = str(config.bitrixCredential or "").strip()
    return {
        "status": "ok",
        "build_id": APP_BUILD_ID,
        "environment": config.appEnv,
        "database_configured": bool(config.databaseUrl),
        "redmine_configured": bool(config.redmineUrl and config.apiKey),
        "bitrix_configured": bool(
            config.bitrixPortalUrl
            and bitrixCredentialNormalized
            and bitrixCredentialNormalized
            not in {
                "replace_me",
                "put_incoming_webhook_or_oauth_token_here",
                "set_me_in_render_dashboard",
            }
        ),
        "snapshot_timezone": config.snapshotTimezone,
        "snapshot_business_date": getSnapshotBusinessDateIso(),
        "render_git_commit": os.getenv("RENDER_GIT_COMMIT", ""),
        "render_git_branch": os.getenv("RENDER_GIT_BRANCH", ""),
        "render_service_id": os.getenv("RENDER_SERVICE_ID", ""),
        "render_service_name": os.getenv("RENDER_SERVICE_NAME", ""),
    }


@app.get("/db-health")
def databaseHealth() -> dict[str, object]:
    if not config.databaseUrl:
        raise HTTPException(status_code=400, detail="DATABASE_URL is not set")

    try:
        connected = checkDatabaseConnection()
    except Exception as error:  # pragma: no cover
        raise HTTPException(status_code=500, detail=str(error)) from error

    return {"status": "ok" if connected else "down", "connected": connected}


register_year_model(app, _requireAuthenticatedUser, _hasAnyRole, _renderHtmlPage)
register_cash_flow(app, _requireBitrixAccess, renderBitrixTopNavPage, _renderHtmlPage, SESSION_SECRET)
register_salaries(app, _requireAuthenticatedUser, _hasRole)
