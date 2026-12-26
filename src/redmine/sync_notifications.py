"""One email per synchronization, only to users who explicitly opted in."""

from datetime import datetime, timezone
from email.message import EmailMessage
from email.utils import formataddr, make_msgid
from functools import wraps
import inspect
import logging
import re
import smtplib
import ssl
from threading import Lock
from zoneinfo import ZoneInfo

from .config import loadConfig
from .db import listSyncStatusRecipients


logger = logging.getLogger(__name__)


def safe_error(error) -> str:
    """Do not include request URLs, credentials or database SQL in mail/API errors."""
    config = loadConfig()
    response = getattr(error, "response", None)
    if response is not None:
        return f"Внешняя система вернула HTTP {response.status_code}."
    if error.__class__.__module__.startswith("sqlalchemy"):
        return "Ошибка сохранения данных в базе. Подробности — в журнале сервера."
    value = str(getattr(error, "detail", error))
    for secret in (config.apiKey, config.bitrixCredential, config.smtpPassword, config.databaseUrl, config.renderApiKey):
        if secret:
            value = value.replace(str(secret), "[скрыто]")
    value = re.sub(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s<>]+", "[адрес скрыт]", value)
    return value[:1500] or error.__class__.__name__


def send_email(recipient: str, subject: str, body: str, message_id: str) -> None:
    config = loadConfig()
    if not config.smtpHost or not config.smtpFromEmail:
        raise RuntimeError("SMTP is not configured")
    message = EmailMessage()
    message["Subject"] = subject
    message["From"] = formataddr((config.smtpFromName, config.smtpFromEmail))
    message["To"] = recipient
    message["Message-ID"] = message_id
    message.set_content(body)
    context = ssl.create_default_context()
    if config.smtpUseSsl:
        smtp = smtplib.SMTP_SSL(config.smtpHost, config.smtpPort, timeout=30, context=context)
    else:
        smtp = smtplib.SMTP(config.smtpHost, config.smtpPort, timeout=30)
    with smtp:
        smtp.ehlo()
        if config.smtpUseTls and not config.smtpUseSsl:
            smtp.starttls(context=context)
            smtp.ehlo()
        if config.smtpUsername:
            smtp.login(config.smtpUsername, config.smtpPassword)
        smtp.send_message(message)


def summary_lines(result: dict) -> list[str]:
    labels = {
        "captured_for_date": "Дата среза", "added_count": "Добавлено проектов",
        "updated_count": "Обновлено проектов", "created_runs": "Создано срезов проектов",
        "captured_issues": "Загружено задач", "already_captured_projects": "Уже имели срез",
        "remaining_projects": "Осталось проектов без среза", "total_deals": "Сделки",
        "lead_total": "Лиды", "invoice_total": "Счета",
        "hours_from": "Начало периода", "time_entries": "Записей времени",
        "hours_projects": "Проектов", "hours_users": "Пользователей", "total_hours": "Всего часов",
        "downloaded": "Прочитано из Redmine (с проверками)", "reused": "Повторно использовано записей",
        "full_months": "Месяцев загружено полностью", "incremental_months": "Месяцев проверено по изменениям",
    }
    lines = [f"{label}: {result[key]}" for key, label in labels.items() if key in result]
    if result.get("sampled_months"):
        lines.append(f"Сверено по количеству и первой странице: {result['sampled_months']} мес. "
                     "Исправления старых часов могут потребовать полной сверки.")
    for entity, label in (("deal", "Сделки"), ("lead", "Лиды"), ("invoice", "Счета")):
        snapshot = (result.get("snapshots") or {}).get(entity)
        if snapshot is not None:
            lines.append(f"{label}: {snapshot.get('total_deals', snapshot.get('total_items', 0))}")
    requested = result.get("requested_entities") or []
    missing = set(requested) - set(result.get("snapshots") or {})
    if missing:
        names = {"deal": "сделки", "lead": "лиды", "invoice": "счета"}
        lines.append("Не завершены: " + ", ".join(names.get(key, key) for key in sorted(missing)))
    for skipped in result.get("skipped_projects") or []:
        lines.append(f"Ошибка: {skipped.get('project_name') or 'список проектов'}: {safe_error(skipped.get('reason', ''))}")
    return lines


class SyncReport:
    def __init__(self, source: str, operation: str):
        self.source = source
        self.operation = operation
        self.started_at = datetime.now(timezone.utc)
        self.finished = False
        self._lock = Lock()

    def finish(self, result: dict | None = None, error: Exception | None = None) -> None:
        # Retried Bitrix pages must not resend a completed run's notification.
        with self._lock:
            if self.finished:
                return
            self.finished = True
        result = result or {}
        try:
            recipients = listSyncStatusRecipients()
            if not recipients:
                return
            ended_at = datetime.now(timezone.utc)
            config = loadConfig()
            zone = ZoneInfo(config.snapshotTimezone)
            partial = bool(result.get("skipped_projects") or result.get("remaining_projects"))
            status = "Ошибка" if error else ("Завершено с ошибками" if partial else "Успешно")
            lines = [f"Синхронизация {self.source}: {status}", self.operation, "",
                     f"Начало: {self.started_at.astimezone(zone):%d.%m.%Y %H:%M:%S}",
                     f"Окончание: {ended_at.astimezone(zone):%d.%m.%Y %H:%M:%S} ({zone.key})",
                     f"Длительность: {int((ended_at - self.started_at).total_seconds())} с", "",
                     *summary_lines(result)]
            if error is not None:
                lines.extend(["", "Ошибка: " + safe_error(error)])
            if config.appBaseUrl:
                lines.extend(["", config.appBaseUrl.rstrip("/")])
            lines.extend(["", 'Вы получили письмо, потому что в вашей учетной записи включено «Получать статус синхронизации».'])
            sent = 0
            for recipient in recipients:
                try:
                    send_email(recipient, f"{self.source}: {status} — {self.operation}", "\n".join(lines), make_msgid())
                    sent += 1
                except Exception as mail_error:
                    # No credentials, recipient addresses or SMTP server responses in logs.
                    logger.error("Sync summary delivery failed: source=%s error_type=%s", self.source, type(mail_error).__name__)
            logger.info("Sync summary: source=%s status=%s recipients=%d sent=%d", self.source, status, len(recipients), sent)
            print(f"Sync summary: source={self.source} status={status} recipients={len(recipients)} sent={sent}", flush=True)
        except Exception as notification_error:
            logger.error("Sync summary unavailable: source=%s error_type=%s", self.source, type(notification_error).__name__)


def notify_sync(source: str, operation: str):
    def decorate(function):
        @wraps(function)
        def wrapper(*args, **kwargs):
            report = SyncReport(source, operation)
            try:
                result = function(*args, **kwargs)
            except Exception as error:
                report.finish(error=error)
                raise
            report.finish(result=result)
            return result
        # FastAPI must resolve annotations in the original function's module.
        wrapper.__signature__ = inspect.signature(function, eval_str=True)
        return wrapper
    return decorate
