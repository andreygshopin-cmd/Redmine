"""Deploy both synchronization jobs before the website; keep their mail settings aligned."""

import json
import os
import re
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


FAILED = {"build_failed", "update_failed", "pre_deploy_failed", "canceled", "deactivated"}


def render_request(path, token, body=None, method=None):
    request = Request(
        "https://api.render.com/v1/" + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Accept": "application/json",
                 "Content-Type": "application/json"},
        method=method,
    )
    # Do not retry POST: a timed-out response may already have started a deploy.
    attempts = 1 if body is not None else 4
    for attempt in range(attempts):
        try:
            with urlopen(request, timeout=30) as response:
                return json.load(response)
        except (HTTPError, URLError, TimeoutError) as exc:
            status = getattr(exc, "code", None)
            if attempt + 1 == attempts or (status and status != 429 and status < 500):
                raise RuntimeError(f"Render API request failed (HTTP {status or 'connection error'}).") from None
            time.sleep(10)


def deploy_cron(service_id, expected_commit, token, timeout=900):
    if not re.fullmatch(r"crn-[a-z0-9]+", service_id):
        raise ValueError("RENDER_BITRIX_CRON_SERVICE_ID must identify a cron job")
    if not re.fullmatch(r"[a-f0-9]{40}", expected_commit):
        raise ValueError("EXPECTED_COMMIT_SHA must be a full commit SHA")
    if not token:
        raise ValueError("RENDER_CRON_DEPLOY_API_KEY is required")
    path = f"services/{service_id}/deploys"
    # Render cron jobs build the linked branch; the API does not support commitId for cron.
    deploy = render_request(path, token, {"clearCache": "do_not_clear"})
    deploy_id = deploy["id"]
    deadline = time.monotonic() + timeout
    while True:
        status = deploy.get("status")
        print(f"Cron deploy {deploy_id}: {status}", flush=True)
        if status == "live":
            actual_commit = (deploy.get("commit") or {}).get("id")
            if actual_commit != expected_commit:
                raise RuntimeError(f"Cron revision mismatch: expected {expected_commit}, got {actual_commit}. Website deploy stopped.")
            print(f"Cron {service_id} is live at {actual_commit}", flush=True)
            return deploy
        if status in FAILED:
            raise RuntimeError(f"Cron deploy {deploy_id} failed: {status}. Website deploy stopped.")
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Timed out waiting for cron deploy {deploy_id}. Website deploy stopped.")
        time.sleep(10)
        deploy = render_request(f"{path}/{deploy_id}", token)


MAIL_ENV_KEYS = ("APP_BASE_URL", "SMTP_HOST", "SMTP_PORT", "SMTP_USERNAME", "SMTP_PASSWORD",
                 "SMTP_FROM_EMAIL", "SMTP_FROM_NAME", "SMTP_USE_TLS", "SMTP_USE_SSL")


def sync_mail_settings(web_service_id, cron_service_ids, token):
    """Copy only existing mail settings inside Render; never print their values."""
    if not re.fullmatch(r"srv-[a-z0-9]+", web_service_id):
        raise ValueError("Expected a web service ID")
    if not all(re.fullmatch(r"crn-[a-z0-9]+", value) for value in cron_service_ids):
        raise ValueError("Expected cron service IDs")
    settings = {}
    for key in MAIL_ENV_KEYS:
        result = render_request(f"services/{web_service_id}/env-vars/{key}", token)
        value = result.get("value")
        if not isinstance(value, str):
            raise RuntimeError(f"Web service mail setting {key} is unavailable; deploy stopped.")
        settings[key] = value
    if not settings["SMTP_HOST"] or not settings["SMTP_FROM_EMAIL"]:
        raise RuntimeError("Web service SMTP is not configured; deploy stopped.")
    for service_id in cron_service_ids:
        for key, value in settings.items():
            render_request(f"services/{service_id}/env-vars/{key}", token, {"value": value}, method="PUT")
        print(f"Mail settings synchronized for {service_id} ({len(settings)} keys; values hidden)", flush=True)


def sync_hours_settings(web_service_id, bitrix_service_id, token):
    if not re.fullmatch(r"srv-[a-z0-9]+", web_service_id) or not re.fullmatch(r"crn-[a-z0-9]+", bitrix_service_id):
        raise ValueError("Expected web and cron service IDs")
    for name in ("REDMINE_URL", "REDMINE_API_KEY"):
        value = render_request(f"services/{web_service_id}/env-vars/{name}", token).get("value")
        if not isinstance(value, str) or not value.strip():
            raise RuntimeError(f"Missing Redmine setting: {name}")
        render_request(f"services/{bitrix_service_id}/env-vars/{name}", token, {"value": value}, method="PUT")


if __name__ == "__main__":
    token = os.environ["RENDER_CRON_DEPLOY_API_KEY"]
    service_ids = [os.environ["RENDER_BITRIX_CRON_SERVICE_ID"], os.environ["RENDER_REDMINE_CRON_SERVICE_ID"]]
    sync_mail_settings(os.environ["RENDER_WEB_SERVICE_ID"], service_ids, token)
    sync_hours_settings(os.environ["RENDER_WEB_SERVICE_ID"], service_ids[0], token)
    for service_id in service_ids:
        deploy_cron(service_id, os.environ["EXPECTED_COMMIT_SHA"], token)
