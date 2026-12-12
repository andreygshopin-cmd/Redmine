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
