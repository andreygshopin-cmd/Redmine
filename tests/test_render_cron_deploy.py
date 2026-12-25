import pytest

from scripts import deploy_render_cron as deploy


SHA = "a" * 40
SERVICE = "crn-test123"


def test_waits_for_live_cron_with_expected_revision(monkeypatch):
    calls = []
    responses = iter([{"id": "dep-test", "status": "build_in_progress"},
                      {"id": "dep-test", "status": "update_in_progress"},
                      {"id": "dep-test", "status": "live", "commit": {"id": SHA}}])
    def request(path, token, body=None):
        calls.append((path, body))
        return next(responses)
    monkeypatch.setattr(deploy, "render_request", request)
    monkeypatch.setattr(deploy.time, "sleep", lambda _: None)
    assert deploy.deploy_cron(SERVICE, SHA, "test")["commit"]["id"] == SHA
    assert calls[0] == (f"services/{SERVICE}/deploys", {"clearCache": "do_not_clear"})
    assert all(path.endswith("/dep-test") for path, _ in calls[1:])


@pytest.mark.parametrize("response, message", [
    ({"status": "live", "commit": {"id": "b" * 40}}, "revision mismatch"),
    ({"status": "live"}, "revision mismatch"),
    ({"status": "build_failed"}, "failed"),
    ({"status": "canceled"}, "failed"),
])
def test_failed_or_wrong_revision_blocks_website(monkeypatch, response, message):
    monkeypatch.setattr(deploy, "render_request", lambda *args: {"id": "dep-test", **response})
    with pytest.raises(RuntimeError, match=message):
        deploy.deploy_cron(SERVICE, SHA, "test")


def test_timeout_blocks_website(monkeypatch):
    monkeypatch.setattr(deploy, "render_request", lambda *args: {"id": "dep-test", "status": "queued"})
    with pytest.raises(RuntimeError, match="Timed out"):
        deploy.deploy_cron(SERVICE, SHA, "test", timeout=0)


def test_only_mail_settings_are_copied_to_both_cron_jobs(monkeypatch, capsys):
    calls = []
    def request(path, token, body=None, method=None):
        calls.append((path, body, method))
        return {"value": "private-setting"}
    monkeypatch.setattr(deploy, "render_request", request)
    deploy.sync_mail_settings("srv-web", ["crn-bitrix", "crn-redmine"], "token")
    writes = [call for call in calls if call[2] == "PUT"]
    assert len(writes) == 2 * len(deploy.MAIL_ENV_KEYS)
    assert all(path.rsplit("/", 1)[-1] in deploy.MAIL_ENV_KEYS for path, _, _ in calls)
    assert "private-setting" not in capsys.readouterr().out


def test_missing_mail_settings_stops_before_mutation(monkeypatch):
    calls = []
    def request(path, token, body=None, method=None):
        calls.append(method)
        return {}
    monkeypatch.setattr(deploy, "render_request", request)
    with pytest.raises(RuntimeError, match="unavailable"):
        deploy.sync_mail_settings("srv-web", ["crn-bitrix", "crn-redmine"], "token")
    assert "PUT" not in calls


def test_hours_job_gets_only_redmine_settings_without_logging_values(monkeypatch, capsys):
    writes = []

    def request(path, token, body=None, method=None):
        if method == "PUT":
            writes.append(path)
        return {"value": "private-setting"}

    monkeypatch.setattr(deploy, "render_request", request)
    deploy.sync_hours_settings("srv-web", "crn-bitrix", "token")
    assert writes == ["services/crn-bitrix/env-vars/REDMINE_URL", "services/crn-bitrix/env-vars/REDMINE_API_KEY"]
    assert "private-setting" not in capsys.readouterr().out
