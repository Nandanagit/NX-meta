#!/usr/bin/env python3
"""Face detection → NX Meta Analytics REST API.

REST does all the work (engine manifest, device-agent manifest, metadata push)
just like the Postman flow. A background WebSocket on /jsonrpc is held open
solely so NX's IntegrationConnection can call `deviceAgents.create` back into
the integration — without that callback the mediaserver never instantiates
the device agent and every subsequent REST manifest POST returns 500.

Wire format:
  - Auth:      POST /rest/v1/login/sessions  → bearer token
  - Engine:    POST /rest/v4/analytics/engines/{engineId}/manifest
                 body: {"engineManifest": {...}}
  - DevAgent:  POST /rest/v4/analytics/engines/{engineId}/deviceAgents/{deviceId}/manifest
                 body: {"deviceAgentManifest": {...}}
  - Metadata:  POST /rest/v4/analytics/engines/{engineId}/deviceAgents/{deviceId}/metadata/object
                 body: {"timestampUs": int, "durationUs": int, "objects": [...]}
  - WS:        wss://host:port/jsonrpc  (Bearer auth, JSON-RPC 2.0)

  engineId goes UNBRACED in the URL; deviceId goes BRACED (URL-encoded).
  boundingBox is the string "x,y,widthxheight" with normalized [0,1] coordinates
  (note the literal 'x' between width and height — from networkoptix/nx_open
  stub_analytics_api_integration/utils.js).
"""

import asyncio
import json
import logging
import sys
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import quote

import cv2
import requests
import urllib3

from rpc_client import RpcClient

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("to_nx")

HERE = Path(__file__).parent
CFG = json.loads((HERE / "config.json").read_text())
CREDS = json.loads((HERE / "integration_credentials.json").read_text())
ENGINE_MANIFEST = json.loads((HERE / "engine_manifest.json").read_text())
DEVICE_AGENT_MANIFEST = json.loads((HERE / "device_agent_manifest.json").read_text())

OBJECT_TYPE_ID = "com.mytest.facedetection.face"
BASE = f"https://{CFG['host']}:{CFG['port']}"
RTSP_URL = CFG["rtsp_url"].strip()
DEVICE_ID_BRACED = CFG["device_id"]                  # "{1cfdcdf7-…}"
DEVICE_ID_URL = quote(DEVICE_ID_BRACED, safe="")     # "%7B1cfdcdf7-…%7D"

session = requests.Session()
session.verify = False

device_agent_ready = threading.Event()
_logged_sample = False


# ---------------------------------------------------------------------------
# Auth
# ---------------------------------------------------------------------------

def login_admin() -> str:
    r = session.post(f"{BASE}/rest/v1/login/sessions",
                     json={"username": CFG["admin_user"],
                           "password": CFG["admin_pass"]},
                     timeout=10)
    r.raise_for_status()
    return r.json()["token"]


def login_integration() -> None:
    r = session.post(f"{BASE}/rest/v1/login/sessions",
                     json={"username": CREDS["integration_user"],
                           "password": CREDS["integration_pass"]},
                     timeout=10)
    r.raise_for_status()
    session.headers["Authorization"] = f"Bearer {r.json()['token']}"
    log.info("integration user logged in")


def discover_engine_id() -> str:
    """Look up NX's engine UUID for our integration (unbraced for REST URLs)."""
    admin_token = login_admin()
    r = session.get(f"{BASE}/rest/v4/analytics/engines",
                    headers={"Authorization": f"Bearer {admin_token}"},
                    timeout=10)
    r.raise_for_status()
    for e in r.json():
        if e.get("name") == "Face Detection":
            eid = e["id"].strip("{}")
            log.info("discovered engine_id=%s", eid)
            return eid
    raise RuntimeError("Face Detection engine not found on NX")


# ---------------------------------------------------------------------------
# REST helpers (retry once on 401)
# ---------------------------------------------------------------------------

def post(path: str, body: dict, timeout: float = 5.0) -> requests.Response:
    url = f"{BASE}{path}"
    r = session.post(url, json=body, timeout=timeout)
    if r.status_code == 401:
        log.info("401 on %s — re-logging in", path)
        login_integration()
        r = session.post(url, json=body, timeout=timeout)
    if not r.ok:
        log.error("POST %s → %d %s", path, r.status_code, r.text)
    r.raise_for_status()
    return r


# ---------------------------------------------------------------------------
# Pipeline
# ---------------------------------------------------------------------------

def push_engine_manifest(engine_id: str) -> None:
    post(f"/rest/v4/analytics/engines/{engine_id}/manifest",
         {"engineManifest": ENGINE_MANIFEST})
    log.info("engine manifest pushed")


def push_device_agent_manifest(engine_id: str) -> None:
    post(f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{DEVICE_ID_URL}/manifest",
         {"deviceAgentManifest": DEVICE_AGENT_MANIFEST})
    log.info("device-agent manifest pushed (deviceId=%s)", DEVICE_ID_BRACED)


def push_objects(engine_id: str, objects: list) -> None:
    global _logged_sample
    body = {"timestampMs": int(time.time() * 1000),
            "durationMs":  3000,
            "objects":     objects}
    if not _logged_sample:
        log.info("sample metadata payload: %s", json.dumps(body))
        _logged_sample = True
    post(f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{DEVICE_ID_URL}/metadata/object",
         body)


def bbox_to_string(x: float, y: float, w: float, h: float,
                   frame_w: int, frame_h: int) -> str:
    """NX format: 'x,y,widthxheight' — normalized [0,1]."""
    return f"{x/frame_w},{y/frame_h},{w/frame_w}x{h/frame_h}"


# ---------------------------------------------------------------------------
# WebSocket babysitter — holds /jsonrpc open so NX can call back
# ---------------------------------------------------------------------------

def ws_babysitter(token: str, engine_id_unbraced: str) -> None:
    """Run a JSON-RPC WS in this thread's own asyncio loop.

    Its only jobs are (a) be connected so NX's IntegrationConnection is alive
    and (b) answer the inbound `deviceAgents.create` call so the mediaserver
    finishes instantiating the device agent. Metadata still goes over REST in
    the main thread.
    """
    async def go() -> None:
        rpc = RpcClient()
        await rpc.connect(f"wss://{CFG['host']}:{CFG['port']}/jsonrpc",
                          bearer_token=token)

        async def on_create(params: dict) -> dict:
            log.info("WS: deviceAgents.create received: %s",
                     json.dumps(params)[:300])
            parameters = params.get("parameters") or {}
            target = params.get("target") or {}
            device_id = (parameters.get("id")
                         or params.get("deviceId")
                         or DEVICE_ID_BRACED)
            engine_id = (target.get("engineId")
                         or params.get("engineId")
                         or "{" + engine_id_unbraced + "}")
            log.info("WS: replying to deviceAgents.create (engine=%s device=%s)",
                     engine_id, device_id)
            device_agent_ready.set()
            return {
                "type": "ok",
                "data": {
                    "deviceAgentManifest": DEVICE_AGENT_MANIFEST,
                },
                "error": {
                    "errorCode": "noError",
                    "errorMessage": "",
                },
            }

        rpc.on("rest.v4.analytics.engines.deviceAgents.create", on_create)
        rpc.on("rest.v4.analytics.engines.settings.update",
               lambda _p: {"settingsValues": {}, "settingsModel": {}})
        rpc.on("rest.v4.analytics.engines.deviceAgents.settings.update",
               lambda _p: {"settingsValues": {}, "settingsModel": {}})
        rpc.on("rest.v4.analytics.engines.compatibilityInfo.get",
               lambda _p: {"compatibility": "compatible"})
        rpc.on("rest.v4.analytics.engines.executeAction", lambda _p: {})
        rpc.on("rest.v4.analytics.engines.deviceAgents.delete", lambda _p: {})
        rpc.on("rest.v4.analytics.engines.integrationSideSettings.get",
               lambda _p: {"settingsValues": {}, "settingsModel": {}})
        rpc.on("rest.v4.analytics.engines.deviceAgents.integrationSideSettings.get",
               lambda _p: {"settingsValues": {}, "settingsModel": {}})

        read_loop = asyncio.create_task(rpc.run())
        await rpc.request("rest.v4.analytics.subscribe", {})
        log.info("WS: subscribed")

        braced_engine = "{" + engine_id_unbraced + "}"
        await rpc.notify(
            "rest.v4.analytics.engines.manifest.create",
            {"id": braced_engine, "engineManifest": ENGINE_MANIFEST})
        log.info("WS: engine manifest pushed (engine=%s)", braced_engine)

        await read_loop

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(go())
    except Exception:
        log.exception("WS babysitter died")


def main() -> None:
    login_integration()
    engine_id = discover_engine_id()
    push_engine_manifest(engine_id)

    token = session.headers["Authorization"].split()[1]
    threading.Thread(target=ws_babysitter, args=(token, engine_id),
                     daemon=True, name="ws-babysitter").start()

    log.info("waiting for WebSocket handshake / deviceAgents.create ...")
    if not device_agent_ready.wait(timeout=30):
        log.error("WS never produced a device agent within 30s — aborting")
        sys.exit(1)

    log.info("opening source: %s", RTSP_URL)
    cap = cv2.VideoCapture(RTSP_URL, cv2.CAP_FFMPEG)
    cascade = cv2.CascadeClassifier(
        cv2.data.haarcascades + "haarcascade_frontalface_default.xml")

    pushed = 0
    last_log = time.monotonic()
    period = 1.0 / 30.0

    while True:
        ok, frame = cap.read()
        if not ok:
            log.warning("read failed; reopening source")
            cap.release()
            time.sleep(0.5)
            cap = cv2.VideoCapture(RTSP_URL, cv2.CAP_FFMPEG)
            continue

        h, w = frame.shape[:2]
        faces = cascade.detectMultiScale(
            cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY), 1.1, 5, minSize=(30, 30))

        if len(faces):
            objects = [{
                "typeId":      OBJECT_TYPE_ID,
                "trackId":     str(uuid.uuid4()),
                "boundingBox": bbox_to_string(x, y, fw, fh, w, h),
                "confidence":  0.9,
            } for (x, y, fw, fh) in faces]
            try:
                push_objects(engine_id, objects)
                pushed += len(faces)
            except requests.HTTPError as e:
                log.error("metadata push failed: %s", e)

        now = time.monotonic()
        if now - last_log > 2.0:
            log.info("cumulative faces pushed: %d", pushed)
            last_log = now

        time.sleep(period)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except Exception:
        log.exception("fatal")
        sys.exit(1)
