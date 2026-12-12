"""Deploy the Bitrix cron before the website and verify the exact source revision."""

import json
import os
import re
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen


FAILED = {"build_failed", "update_failed", "pre_deploy_failed", "canceled", "deactivated"}


def render_request(path, token, body=None):
    request = Request(
        "https://api.render.com/v1/" + path,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Authorization": "Bearer " + token, "Accept": "application/json",
                 "Content-Type": "application/json"},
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
            print(f"Bitrix cron is live at {actual_commit}", flush=True)
            return deploy
        if status in FAILED:
            raise RuntimeError(f"Cron deploy {deploy_id} failed: {status}. Website deploy stopped.")
        if time.monotonic() >= deadline:
            raise RuntimeError(f"Timed out waiting for cron deploy {deploy_id}. Website deploy stopped.")
        time.sleep(10)
        deploy = render_request(f"{path}/{deploy_id}", token)


if __name__ == "__main__":
    deploy_cron(os.environ["RENDER_BITRIX_CRON_SERVICE_ID"],
                os.environ["EXPECTED_COMMIT_SHA"], os.environ["RENDER_CRON_DEPLOY_API_KEY"])
