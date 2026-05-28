#!/usr/bin/env python3
"""One-shot bootstrap for the Face Detection API integration.

Steps (per the studied stub_analytics_api_integration repo):
  1. Admin login                  POST /rest/v1/login/sessions
  2. Enable allowRegisteringIntegrations  PATCH /rest/v3/system/settings
  3. Create integration request   POST /rest/v4/analytics/integrations/*/requests
  4. Approve the request          POST /rest/v4/analytics/integrations/*/requests/{userId}/approve
  5. Persist generated user/pass  → integration_credentials.json

Idempotent: if integration_credentials.json already exists, exits without
re-creating. Pass --reset to delete the prior integration first.
"""

import argparse
import json
import os
import sys
import uuid
from pathlib import Path

import requests
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

HERE = Path(__file__).parent
CONFIG_PATH = HERE / "config.json"
CREDS_PATH = HERE / "integration_credentials.json"
INTEGRATION_MANIFEST_PATH = HERE / "integration_manifest.json"
ENGINE_MANIFEST_PATH = HERE / "engine_manifest.json"


def load_config() -> dict:
    cfg = json.loads(CONFIG_PATH.read_text())
    if cfg["admin_pass"] == "REPLACE_ME":
        sys.exit("config.json: set admin_pass to your NX admin password.")
    return cfg


def base_url(cfg: dict) -> str:
    return f"https://{cfg['host']}:{cfg['port']}"


def admin_login(cfg: dict) -> str:
    r = requests.post(
        f"{base_url(cfg)}/rest/v1/login/sessions",
        json={"username": cfg["admin_user"], "password": cfg["admin_pass"]},
        verify=False,
        timeout=10,
    )
    r.raise_for_status()
    token = r.json().get("token")
    if not token:
        sys.exit(f"Login response missing token: {r.json()}")
    print(f"[1/4] admin login OK")
    return token


def enable_setting(cfg: dict, admin_token: str) -> None:
    r = requests.patch(
        f"{base_url(cfg)}/rest/v3/system/settings",
        json={"allowRegisteringIntegrations": True},
        headers={"Authorization": f"Bearer {admin_token}"},
        verify=False,
        timeout=10,
    )
    r.raise_for_status()
    print(f"[2/4] allowRegisteringIntegrations = true")


def create_request(cfg: dict, admin_token: str) -> dict:
    body = {
        "integrationManifest": json.loads(INTEGRATION_MANIFEST_PATH.read_text()),
        "engineManifest":      json.loads(ENGINE_MANIFEST_PATH.read_text()),
        "pinCode":             cfg.get("pin_code", "1234"),
    }
    r = requests.post(
        f"{base_url(cfg)}/rest/v4/analytics/integrations/*/requests",
        json=body,
        headers={"Authorization": f"Bearer {admin_token}"},
        verify=False,
        timeout=15,
    )
    if not r.ok:
        sys.exit(f"createRequest failed [{r.status_code}]: {r.text}")
    data = r.json()
    print(f"[3/4] integration request created — full response:")
    print(json.dumps(data, indent=2))
    return data


def _pick_user_id(req: dict, cfg: dict | None = None, admin_token: str | None = None) -> str:
    # Some builds return the user id directly. On 6.1.1.42649 they don't —
    # only requestId/username/password come back, so we look up the user
    # via /rest/v4/users by name.
    for k in ("integrationUserId", "userId", "id"):
        if k in req:
            return req[k]
    if isinstance(req.get("user"), dict) and "id" in req["user"]:
        return req["user"]["id"]

    username = req.get("username")
    if username and cfg and admin_token:
        r = requests.get(
            f"{base_url(cfg)}/rest/v4/users",
            headers={"Authorization": f"Bearer {admin_token}"},
            verify=False, timeout=10,
        )
        if r.ok and isinstance(r.json(), list):
            for u in r.json():
                if (u.get("name") or u.get("username")) == username:
                    return u["id"]

    sys.exit(f"no userId-shaped field in createRequest response: {list(req)}")


def _pick_request_id(req: dict) -> str:
    for k in ("requestId", "id"):
        if k in req:
            return req[k]
    sys.exit(f"no requestId-shaped field in createRequest response: {list(req)}")


def approve_request(cfg: dict, admin_token: str, req: dict) -> None:
    user_id = _pick_user_id(req, cfg, admin_token)
    request_id = _pick_request_id(req)
    print(f"[approve] user_id={user_id}, request_id={request_id}", flush=True)
    r = requests.post(
        f"{base_url(cfg)}/rest/v4/analytics/integrations/*/requests/{user_id}/approve",
        json={"requestId": request_id},
        headers={"Authorization": f"Bearer {admin_token}"},
        verify=False,
        timeout=10,
    )
    if not r.ok:
        sys.exit(f"approve failed [{r.status_code}]: {r.text}")
    print(f"[4/4] integration request approved")


def reset_existing(cfg: dict, admin_token: str) -> None:
    """Remove any prior Face Detection integration from the server, plus
    the local credentials file. Works whether or not the previous setup
    left a credentials file behind."""
    print(f"[reset] starting cleanup", flush=True)
    auth = {"Authorization": f"Bearer {admin_token}"}
    integration_id = json.loads(INTEGRATION_MANIFEST_PATH.read_text())["id"]
    print(f"[reset] target manifest id: {integration_id}", flush=True)

    base = base_url(cfg)

    # 1. Find the user UUID for this integration name (we logged 403 earlier
    #    deleting the user directly — it's readonly. We need this UUID to
    #    look up the parent integration / pending request.)
    user_uuid = None
    users_r = requests.get(f"{base}/rest/v4/users", headers=auth, verify=False, timeout=10)
    print(f"[reset] GET /rest/v4/users -> [{users_r.status_code}]", flush=True)
    if users_r.ok and isinstance(users_r.json(), list):
        for u in users_r.json():
            if (u.get("name") or u.get("username")) == integration_id:
                user_uuid = u.get("id")
                print(f"[reset] found integration user uuid={user_uuid}", flush=True)
                break

    # 2. List integrations and DELETE any whose manifest id matches.
    ints_r = requests.get(
        f"{base}/rest/v4/analytics/integrations",
        headers=auth, verify=False, timeout=10,
    )
    print(f"[reset] GET /rest/v4/analytics/integrations -> [{ints_r.status_code}]: {ints_r.text[:200]}", flush=True)
    if ints_r.ok:
        try:
            items = ints_r.json()
        except Exception:
            items = []
        if isinstance(items, list):
            print(f"[reset] integrations listed: {len(items)}", flush=True)
            for it in items:
                man = it.get("integrationManifest") or it.get("manifest") or {}
                man_id = (man.get("id") if isinstance(man, dict) else None) or it.get("id")
                int_uuid = it.get("id")
                # Match either by manifest id, or by integrationUserId pointing at our user
                user_match = (
                    user_uuid is not None
                    and (it.get("integrationUserId") == user_uuid
                         or it.get("userId") == user_uuid)
                )
                manifest_match = (man.get("id") if isinstance(man, dict) else None) == integration_id
                if manifest_match or user_match:
                    d = requests.delete(
                        f"{base}/rest/v4/analytics/integrations/{int_uuid}",
                        headers=auth, verify=False, timeout=10,
                    )
                    print(f"[reset] DELETE integration uuid={int_uuid} -> [{d.status_code}] {d.text[:120]}", flush=True)

    # 3. DELETE any pending request keyed on the user UUID.
    if user_uuid:
        for req_path in (
            f"{base}/rest/v4/analytics/integrations/*/requests/{user_uuid}",
            f"{base}/rest/v4/analytics/integrations/{integration_id}/requests/{user_uuid}",
        ):
            d = requests.delete(req_path, headers=auth, verify=False, timeout=10)
            print(f"[reset] DELETE {req_path.split('/rest')[-1]} -> [{d.status_code}] {d.text[:120]}", flush=True)
            if d.ok:
                break

    # 4. List any pending requests and dump them so we can see the schema.
    reqs_r = requests.get(
        f"{base}/rest/v4/analytics/integrations/*/requests",
        headers=auth, verify=False, timeout=10,
    )
    print(f"[reset] GET /rest/v4/analytics/integrations/*/requests -> [{reqs_r.status_code}]: {reqs_r.text[:400]}", flush=True)

    if CREDS_PATH.exists():
        CREDS_PATH.unlink()
        print(f"[reset] removed {CREDS_PATH.name}", flush=True)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true",
                    help="Delete prior integration_credentials.json + the "
                         "integration on the server before recreating.")
    args = ap.parse_args()

    cfg = load_config()
    admin_token = admin_login(cfg)

    if args.reset:
        reset_existing(cfg, admin_token)

    if CREDS_PATH.exists():
        print(f"integration_credentials.json already exists — nothing to do "
              f"(use --reset to recreate).")
        return

    enable_setting(cfg, admin_token)
    req = create_request(cfg, admin_token)
    approve_request(cfg, admin_token, req)

    creds = {
        "integration_user":    req.get("username"),
        "integration_pass":    req.get("password"),
        "integration_user_id": _pick_user_id(req, cfg, admin_token),
        "request_id":          _pick_request_id(req),
        "engine_id":           str(uuid.uuid4()),
    }
    CREDS_PATH.write_text(json.dumps(creds, indent=2))
    os.chmod(CREDS_PATH, 0o600)
    print(f"\nWrote {CREDS_PATH}")
    print(f"  integration_user = {creds['integration_user']}")
    print(f"  engine_id        = {creds['engine_id']}")
    print(f"\nNext: python3 face_push.py")


if __name__ == "__main__":
    main()
