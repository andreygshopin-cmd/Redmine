from unittest.mock import MagicMock

import pytest
import requests
from fastapi import HTTPException
from fastapi.testclient import TestClient
from sqlalchemy import create_engine, text
from sqlalchemy.pool import StaticPool

from src.redmine import app as web, db, snapshots
from src.redmine import sync_notifications as mail
from src.redmine.config import Config


@pytest.fixture
def deliveries(monkeypatch):
    delivered = []
    monkeypatch.setattr(mail, "listSyncStatusRecipients", lambda: ["subscriber@example.org"])
    monkeypatch.setattr(mail, "send_email", lambda *args: delivered.append(args))
    return delivered


def test_success_failure_partial_and_no_duplicate(deliveries):
    success = mail.SyncReport("Redmine", "Проекты")
    success.finish({"added_count": 3, "updated_count": 8})
    success.finish({"added_count": 3})
    mail.SyncReport("Redmine", "Срез").finish({"created_runs": 2, "remaining_projects": 1,
        "skipped_projects": [{"project_name": "Тест", "reason": "HTTP 418"}]})
    mail.SyncReport("Bitrix24", "Срез").finish(error=RuntimeError("CRM недоступна"))
    assert len(deliveries) == 3
    assert "Успешно" in deliveries[0][1] and "Добавлено проектов: 3" in deliveries[0][2]
    assert "Завершено с ошибками" in deliveries[1][1] and "Тест: HTTP 418" in deliveries[1][2]
    assert "Ошибка" in deliveries[2][1] and "CRM недоступна" in deliveries[2][2]


def test_no_subscribers_and_smtp_failure_do_not_change_sync_result(deliveries, monkeypatch):
    @mail.notify_sync("Redmine", "Проекты")
    def capture():
        return {"added_count": 7}
    monkeypatch.setattr(mail, "listSyncStatusRecipients", lambda: [])
    assert capture() == {"added_count": 7} and not deliveries
    monkeypatch.setattr(mail, "listSyncStatusRecipients", lambda: ["one@example.org", "two@example.org"])
    attempted = []
    def failed_smtp(recipient, *args):
        attempted.append(recipient)
        raise RuntimeError("smtp password must not appear in logs")
    monkeypatch.setattr(mail, "send_email", failed_smtp)
    assert capture() == {"added_count": 7}
    assert attempted == ["one@example.org", "two@example.org"]


def test_error_scrubs_credentials_and_urls(monkeypatch):
    monkeypatch.setattr(mail, "loadConfig", lambda: Config(apiKey="private-key", bitrixCredential="secret-hook"))
    message = mail.safe_error(RuntimeError("private-key https://crm.example.org/rest/secret-hook/items"))
    assert "private-key" not in message and "secret-hook" not in message and "https://" not in message
    response = requests.Response()
    response.status_code = 418
    assert "HTTP 418" in mail.safe_error(requests.HTTPError("private", response=response))


@pytest.fixture
def user_database(monkeypatch):
    engine = create_engine("sqlite://", connect_args={"check_same_thread": False}, poolclass=StaticPool)
    with engine.begin() as connection:
        connection.execute(text("""CREATE TABLE app_users (
            id INTEGER PRIMARY KEY, login TEXT UNIQUE, password_hash TEXT,
            roles TEXT, must_change_password BOOLEAN, receive_sync_status BOOLEAN NOT NULL DEFAULT FALSE,
            dashboard_settings TEXT, created_at TEXT DEFAULT CURRENT_TIMESTAMP, updated_at TEXT DEFAULT CURRENT_TIMESTAMP)
        """))
        connection.execute(text("INSERT INTO app_users (id, login, roles, must_change_password) VALUES (1,'z-admin','Admin',false)"))
    monkeypatch.setattr(db, "engine", engine)
    monkeypatch.setattr(db, "ensureUsersTable", lambda: None)
    monkeypatch.setattr(web, "_ensureAuthStorage", lambda: None)
    monkeypatch.setattr(web, "_getCurrentUser", lambda request: {"id": 1, "login": "z-admin", "roles": ["Admin"]})
    # Login lookup needs extra password-reset fields that are irrelevant to this fixture.
    monkeypatch.setattr(web, "getUserByLogin", lambda login: None)
    yield engine
    engine.dispose()


def test_admin_setting_defaults_off_persists_and_controls_recipients(user_database):
    client = TestClient(web.app)
    created = client.post("/api/admin/users", json={"login": "new@example.org", "password": "test-only", "roles": ["User"]})
    assert created.status_code == 200
    user = created.json()["user"]
    assert not user["receive_sync_status"] and db.listSyncStatusRecipients() == []
    path = f"/api/admin/users/{user['id']}"
    fields = {"login": "new@example.org", "roles": ["User"], "receive_sync_status": True}
    assert client.put(path, json=fields).json()["user"]["receive_sync_status"]
    assert client.get("/api/admin/users").json()["users"][0]["receive_sync_status"]
    assert db.listSyncStatusRecipients() == ["new@example.org"]
    # An older client omitting the flag must not silently unsubscribe the user.
    del fields["receive_sync_status"]
    assert client.put(path, json=fields).json()["user"]["receive_sync_status"]
    fields["receive_sync_status"] = False
    client.put(path, json=fields)
    assert db.listSyncStatusRecipients() == []


def test_redmine_http_error_is_json_and_sends_one_summary(monkeypatch, deliveries):
    monkeypatch.setattr(web, "_ensureAuthStorage", lambda: None)
    monkeypatch.setattr(web, "_getCurrentUser", lambda request: {"login": "admin", "roles": ["Admin"]})
    monkeypatch.setattr(web.config, "databaseUrl", "test")
    monkeypatch.setattr(web, "requireProjectSyncConfig", lambda: None)
    monkeypatch.setattr(web, "ensureProjectsTable", lambda: None)
    response = requests.Response()
    response.status_code = 418
    def fail(*args):
        raise requests.HTTPError("private-url", response=response)
    monkeypatch.setattr(web, "fetchAllProjectsFromRedmine", fail)
    result = TestClient(web.app).post("/api/projects/refresh")
    assert result.status_code == 502 and "HTTP 418" in result.json()["detail"]
    assert len(deliveries) == 1 and "HTTP 418" in deliveries[0][2]


@pytest.fixture
def bitrix(monkeypatch, deliveries):
    monkeypatch.setattr(web.config, "databaseUrl", "test")
    monkeypatch.setattr(web, "requireBitrixConfig", lambda: None)
    monkeypatch.setattr(web, "refreshBitrixUsersDictionary", lambda: {})
    monkeypatch.setattr(web, "refreshBitrixCompaniesDictionary", lambda: {})
    monkeypatch.setattr(web, "_bitrixCaptureSessions", {})
    monkeypatch.setattr(web, "finalizeBitrixCaptureEntity", lambda session, entity: {"total_items": len(session["items"][entity])})
    monkeypatch.setattr(web, "fetchBitrixDealsPage", lambda *a, **k: {"items": [{"id": 1}], "total": 1})
    monkeypatch.setattr(web, "fetchBitrixLeadsPage", lambda *a, **k: {"items": [{"id": 2}], "total": 1})
    monkeypatch.setattr(web, "fetchBitrixInvoicesPage", lambda *a, **k: {"items": [{"id": 3}], "total": 1})
    return web.startBitrixSnapshotCapture("deal,lead,invoice")["session_id"]


def test_bitrix_notifies_after_whole_batch_and_retries_can_recover(bitrix, deliveries, monkeypatch):
    def failing_page(*a, **k):
        raise RuntimeError("temporary failure")
    monkeypatch.setattr(web, "fetchBitrixInvoicesPage", failing_page)
    web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="deal"))
    web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="lead"))
    with pytest.raises(HTTPException):
        web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="invoice", final_attempt=False))
    assert not deliveries
    monkeypatch.setattr(web, "fetchBitrixInvoicesPage", lambda *a, **k: {"items": [{"id": 3}], "total": 1})
    web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="invoice"))
    web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="invoice"))
    assert len(deliveries) == 1 and "Успешно" in deliveries[0][1]
    assert all(value in deliveries[0][2] for value in ["Сделки: 1", "Лиды: 1", "Счета: 1"])


def test_bitrix_final_failure_retains_completed_counts(bitrix, deliveries, monkeypatch):
    web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="deal"))
    def failed(*a, **k):
        raise RuntimeError("Ошибка счета")
    monkeypatch.setattr(web, "fetchBitrixInvoicesPage", failed)
    with pytest.raises(HTTPException):
        web.captureBitrixSnapshotPage(web.BitrixCapturePagePayload(session_id=bitrix, entity="invoice"))
    web.abortBitrixSnapshotCapture(web.BitrixCaptureFinishPayload(session_id=bitrix))
    assert len(deliveries) == 1 and "Ошибка" in deliveries[0][1]
    assert "Сделки: 1" in deliveries[0][2] and "Не завершены: счета, лиды" in deliveries[0][2]


def test_bitrix_setup_failure_notifies(deliveries, monkeypatch):
    monkeypatch.setattr(web.config, "databaseUrl", "test")
    monkeypatch.setattr(web, "requireBitrixConfig", lambda: None)
    def failed():
        raise RuntimeError("Справочники не загружены")
    monkeypatch.setattr(web, "refreshBitrixUsersDictionary", failed)
    with pytest.raises(HTTPException):
        web.startBitrixSnapshotCapture("invoice")
    assert len(deliveries) == 1 and "Справочники не загружены" in deliveries[0][2]


@pytest.mark.parametrize("failed", [False, True])
def test_redmine_worker_success_and_failure_send_once(failed, deliveries, monkeypatch):
    monkeypatch.setattr(snapshots, "_ensureCaptureLockOwnership", lambda *args: True)
    monkeypatch.setattr(snapshots, "_lowerWorkerPriority", lambda: None)
    monkeypatch.setattr(snapshots, "_readCaptureStatusFromDisk", lambda: {})
    monkeypatch.setattr(snapshots, "_writeCaptureStatusToDisk", lambda *args: None)
    monkeypatch.setattr(snapshots, "updateIssueSnapshotCaptureStatus", lambda **kwargs: None)
    monkeypatch.setattr(snapshots, "_recordCaptureError", lambda *args, **kwargs: None)
    monkeypatch.setattr(snapshots, "_removeCaptureLock", lambda: None)
    def capture():
        if failed:
            raise RuntimeError("Redmine unavailable")
        return {"created_runs": 4, "captured_issues": 20}
    monkeypatch.setattr(snapshots, "captureAllIssueSnapshots", capture)
    if failed:
        with pytest.raises(RuntimeError):
            snapshots.runIssueSnapshotCaptureJob()
    else:
        assert snapshots.runIssueSnapshotCaptureJob()["created_runs"] == 4
    assert len(deliveries) == 1
    assert ("Ошибка" if failed else "Успешно") in deliveries[0][1]


def test_smtp_uses_tls_and_only_selected_recipient(monkeypatch):
    config = Config(smtpHost="smtp.example.org", smtpFromEmail="sender@example.org", smtpUsername="user", smtpPassword="secret", smtpUseTls=True, smtpUseSsl=False)
    monkeypatch.setattr(mail, "loadConfig", lambda: config)
    transport = MagicMock()
    monkeypatch.setattr(mail.smtplib, "SMTP", transport)
    mail.send_email("subscriber@example.org", "Результат", "Успешно", "<id@example.org>")
    smtp = transport.return_value.__enter__.return_value
    # send_email deliberately keeps the same SMTP instance inside the context.
    smtp = transport.return_value
    smtp.starttls.assert_called_once()
    smtp.login.assert_called_once_with("user", "secret")
    assert smtp.send_message.call_args.args[0]["To"] == "subscriber@example.org"
