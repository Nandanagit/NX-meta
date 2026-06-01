#!/usr/bin/env python3
"""Detect the bright moving ball in an RTSP stream and draw its bounding box.

This is the detection-only build: it opens the RTSP stream, thresholds each
frame at pixel value > 200 (the white ball / bright region), groups the bright
pixels into the largest blob, draws a bounding box around it with OpenCV, and
shows it in a window.

The NX metadata-push wiring (REST login + engine/device-agent setup + WS
handshake + metadata POST) is COMMENTED OUT below — kept for reference so it can
be switched back on later.
"""

import logging
import sys
import threading
import time

import cv2
import numpy as np

# --- NX push imports (commented out) --------------------------------------
# import asyncio
# import json
# import uuid
# from pathlib import Path
# from urllib.parse import quote
# import requests
# import urllib3
# from rpc_client import RpcClient
# --------------------------------------------------------------------------

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("to_nx_circle")

# --- NX config / manifests (commented out) --------------------------------
# urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
# HERE = Path(__file__).parent
# CFG = json.loads((HERE / "config.json").read_text())
# CREDS = json.loads((HERE / "integration_credentials.json").read_text())
# ENGINE_MANIFEST = json.loads((HERE / "engine_manifest.json").read_text())
# DEVICE_AGENT_MANIFEST = json.loads((HERE / "device_agent_manifest.json").read_text())
# --------------------------------------------------------------------------

# --- detection / stream config -------------------------------------------
RTSP_URL = "rtsp://127.0.0.1:554/video"  # the rtsp_videotestsrc.py stream
BRIGHT_THRESH = 200          # pixel value strictly above this counts as "white"
MIN_BLOB_AREA = 20           # ignore specks smaller than this (px) — noise guard
# --------------------------------------------------------------------------

# --- NX metadata constants (commented out) --------------------------------
# PUSH_HZ = 15                 # metadata pushes per second
# DURATION_MS = 200            # how long each box stays (slightly > push period)
# OBJECT_TYPE_ID = "com.mytest.facedetection.face"
# TRACK_ID = str(uuid.uuid4())          # one persistent moving object
# BASE = f"https://{CFG['host']}:{CFG['port']}"
# DEVICE_ID_BRACED = CFG["device_id"]                  # fallback "{d437aaa7-…}"
# session = requests.Session()
# session.verify = False
# device_agent_ready = threading.Event()
# matched_device_id = None     # set from the create whose URL matches RTSP_URL
# _logged_sample = False
#
# def _url_matches(a: str, b: str) -> bool:
#     """Tolerant RTSP URL compare (ignore trailing slash / case)."""
#     return a.rstrip("/").lower() == b.rstrip("/").lower()
# --------------------------------------------------------------------------


# ---------------------------------------------------------------------------
# RTSP reader — own thread, always holds the latest frame (drops backlog so the
# detection box tracks "now", not a buffered past frame).
# ---------------------------------------------------------------------------

class RtspReader:
    def __init__(self, url: str):
        self.url = url
        self._frame = None
        self._lock = threading.Lock()
        self._opened = threading.Event()
        t = threading.Thread(target=self._loop, daemon=True, name="rtsp-reader")
        t.start()

    def _open(self):
        cap = cv2.VideoCapture(self.url, cv2.CAP_FFMPEG)
        try:
            cap.set(cv2.CAP_PROP_BUFFERSIZE, 1)
        except Exception:
            pass
        return cap

    def _loop(self):
        cap = self._open()
        if cap.isOpened():
            self._opened.set()
            log.info("RTSP opened: %s", self.url)
        else:
            log.error("could not open RTSP stream: %s", self.url)
        while True:
            ret, frame = cap.read()
            if not ret:
                log.warning("RTSP read failed — reopening")
                cap.release()
                time.sleep(0.5)
                cap = self._open()
                if cap.isOpened():
                    self._opened.set()
                continue
            with self._lock:
                self._frame = frame

    def wait_ready(self, timeout: float) -> bool:
        return self._opened.wait(timeout)

    def latest(self):
        with self._lock:
            return None if self._frame is None else self._frame


# ---------------------------------------------------------------------------
# Detection: bright pixels (>200) → largest blob → normalized bounding box
# ---------------------------------------------------------------------------

def detect_bright_bbox(frame):
    """Return (x, y, w, h) normalized to [0,1] for the largest bright blob, or None."""
    gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
    _, mask = cv2.threshold(gray, BRIGHT_THRESH, 255, cv2.THRESH_BINARY)
    # morphological open removes single-pixel noise; close merges nearby bright
    # pixels into one blob ("find the nearest pixels to make a bounding box").
    kernel = np.ones((5, 5), np.uint8)
    mask = cv2.morphologyEx(mask, cv2.MORPH_OPEN, kernel)
    mask = cv2.morphologyEx(mask, cv2.MORPH_CLOSE, kernel)

    contours, _ = cv2.findContours(mask, cv2.RETR_EXTERNAL, cv2.CHAIN_APPROX_SIMPLE)
    if not contours:
        return None
    c = max(contours, key=cv2.contourArea)
    if cv2.contourArea(c) < MIN_BLOB_AREA:
        return None

    x, y, w, h = cv2.boundingRect(c)
    H, W = gray.shape
    return (x / W, y / H, w / W, h / H)


def draw_bbox(frame, bbox, color=(0, 255, 0)):
    """Draw a normalized [0,1] bbox onto frame (in place) with a label."""
    H, W = frame.shape[:2]
    nx, ny, nw, nh = bbox
    x, y, w, h = int(nx * W), int(ny * H), int(nw * W), int(nh * H)
    cv2.rectangle(frame, (x, y), (x + w, y + h), color, 2)
    cv2.putText(frame, "white", (x, max(0, y - 8)),
                cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)
    return frame


# ---------------------------------------------------------------------------
# NX push helpers (COMMENTED OUT — detection-only build)
# ---------------------------------------------------------------------------

# def login_admin() -> str:
#     r = session.post(f"{BASE}/rest/v1/login/sessions",
#                      json={"username": CFG["admin_user"],
#                            "password": CFG["admin_pass"]},
#                      timeout=10)
#     r.raise_for_status()
#     return r.json()["token"]
#
#
# def login_integration() -> None:
#     r = session.post(f"{BASE}/rest/v1/login/sessions",
#                      json={"username": CREDS["integration_user"],
#                            "password": CREDS["integration_pass"]},
#                      timeout=10)
#     r.raise_for_status()
#     session.headers["Authorization"] = f"Bearer {r.json()['token']}"
#     log.info("integration user logged in")
#
#
# def discover_engine_id() -> str:
#     """Look up NX's engine UUID for our integration (unbraced for REST URLs)."""
#     admin_token = login_admin()
#     r = session.get(f"{BASE}/rest/v4/analytics/engines",
#                     headers={"Authorization": f"Bearer {admin_token}"},
#                     timeout=10)
#     r.raise_for_status()
#     for e in r.json():
#         if e.get("name") == "Face Detection":
#             eid = e["id"].strip("{}")
#             log.info("discovered engine_id=%s", eid)
#             return eid
#     raise RuntimeError("Face Detection engine not found on NX")
#
#
# def post(path: str, body: dict, timeout: float = 5.0) -> "requests.Response":
#     url = f"{BASE}{path}"
#     r = session.post(url, json=body, timeout=timeout)
#     if r.status_code == 401:
#         log.info("401 on %s — re-logging in", path)
#         login_integration()
#         r = session.post(url, json=body, timeout=timeout)
#     if not r.ok:
#         log.error("POST %s → %d %s", path, r.status_code, r.text)
#     r.raise_for_status()
#     return r
#
#
# def push_engine_manifest(engine_id: str) -> None:
#     post(f"/rest/v4/analytics/engines/{engine_id}/manifest",
#          {"engineManifest": ENGINE_MANIFEST})
#     log.info("engine manifest pushed")
#
#
# def push_objects(engine_id: str, device_url: str, objects: list) -> None:
#     global _logged_sample
#     body = {"timestampMs": int(time.time() * 1000),
#             "durationMs":  DURATION_MS,
#             "objects":     objects}
#     if not _logged_sample and objects:
#         log.info("sample metadata payload: %s", json.dumps(body))
#         _logged_sample = True
#     post(f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{device_url}/metadata/object",
#          body)
#
#
# def ws_babysitter(token: str, engine_id_unbraced: str) -> None:
#     async def go() -> None:
#         rpc = RpcClient()
#         await rpc.connect(f"wss://{CFG['host']}:{CFG['port']}/jsonrpc",
#                           bearer_token=token)
#
#         async def on_create(params: dict) -> dict:
#             global matched_device_id
#             log.info("WS: deviceAgents.create received: %s",
#                      json.dumps(params)[:300])
#             p = params.get("parameters") or {}
#             dev_id = p.get("id")
#             dev_url = p.get("url", "")
#             if dev_id and _url_matches(dev_url, RTSP_URL):
#                 matched_device_id = dev_id
#                 log.info("WS: matched analyzed stream → target device %s", dev_id)
#                 device_agent_ready.set()
#             return {
#                 "type": "ok",
#                 "data": {"deviceAgentManifest": DEVICE_AGENT_MANIFEST},
#                 "error": {"errorCode": "noError", "errorMessage": ""},
#             }
#
#         rpc.on("rest.v4.analytics.engines.deviceAgents.create", on_create)
#         rpc.on("rest.v4.analytics.engines.settings.update",
#                lambda _p: {"settingsValues": {}, "settingsModel": {}})
#         rpc.on("rest.v4.analytics.engines.deviceAgents.settings.update",
#                lambda _p: {"settingsValues": {}, "settingsModel": {}})
#         rpc.on("rest.v4.analytics.engines.compatibilityInfo.get",
#                lambda _p: {"compatibility": "compatible"})
#         rpc.on("rest.v4.analytics.engines.executeAction", lambda _p: {})
#         rpc.on("rest.v4.analytics.engines.deviceAgents.delete", lambda _p: {})
#         rpc.on("rest.v4.analytics.engines.integrationSideSettings.get",
#                lambda _p: {"settingsValues": {}, "settingsModel": {}})
#         rpc.on("rest.v4.analytics.engines.deviceAgents.integrationSideSettings.get",
#                lambda _p: {"settingsValues": {}, "settingsModel": {}})
#
#         read_loop = asyncio.create_task(rpc.run())
#         await rpc.request("rest.v4.analytics.subscribe", {})
#         log.info("WS: subscribed")
#
#         braced_engine = "{" + engine_id_unbraced + "}"
#         await rpc.notify(
#             "rest.v4.analytics.engines.manifest.create",
#             {"id": braced_engine, "engineManifest": ENGINE_MANIFEST})
#         log.info("WS: engine manifest pushed (engine=%s)", braced_engine)
#
#         await read_loop
#
#     loop = asyncio.new_event_loop()
#     asyncio.set_event_loop(loop)
#     try:
#         loop.run_until_complete(go())
#     except Exception:
#         log.exception("WS babysitter died")


# ---------------------------------------------------------------------------
# Main driver — read stream, detect white blob, draw bbox, show it
# ---------------------------------------------------------------------------

def main() -> None:
    reader = RtspReader(RTSP_URL)
    if not reader.wait_ready(timeout=15):
        log.error("RTSP stream %s not ready within 15s — aborting", RTSP_URL)
        sys.exit(1)

    log.info("showing white-space detection — press 'q' or ESC to quit")
    win = "white-space detection"

    while True:
        frame = reader.latest()
        if frame is None:
            if (cv2.waitKey(10) & 0xFF) in (ord("q"), 27):
                break
            continue

        vis = frame.copy()
        bbox = detect_bright_bbox(frame)
        if bbox is not None:
            draw_bbox(vis, bbox)
            x, y, w, h = bbox
            label = f"box: {x:.3f},{y:.3f},{w:.3f}x{h:.3f}"
        else:
            label = "no bright blob"
        cv2.putText(vis, label, (10, 25),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)

        cv2.imshow(win, vis)
        if (cv2.waitKey(1) & 0xFF) in (ord("q"), 27):
            break

    cv2.destroyAllWindows()


# ---------------------------------------------------------------------------
# NX push driver (COMMENTED OUT — was the original main())
# ---------------------------------------------------------------------------

# def main() -> None:
#     login_integration()
#     engine_id = discover_engine_id()
#     push_engine_manifest(engine_id)
#
#     token = session.headers["Authorization"].split()[1]
#     threading.Thread(target=ws_babysitter, args=(token, engine_id),
#                      daemon=True, name="ws-babysitter").start()
#
#     log.info("waiting for WebSocket handshake / deviceAgents.create matching %s ...",
#              RTSP_URL)
#     if not device_agent_ready.wait(timeout=30):
#         log.warning("no deviceAgents.create matched %s within 30s — "
#                     "falling back to config device_id %s", RTSP_URL, DEVICE_ID_BRACED)
#
#     device_id_braced = matched_device_id or DEVICE_ID_BRACED
#     device_url = quote(device_id_braced, safe="")
#     log.info("pushing metadata to device %s", device_id_braced)
#
#     reader = RtspReader(RTSP_URL)
#     if not reader.wait_ready(timeout=15):
#         log.error("RTSP stream %s not ready within 15s — aborting", RTSP_URL)
#         sys.exit(1)
#
#     log.info("tracking bright (>%d) blob and pushing boxes at %d Hz",
#              BRIGHT_THRESH, PUSH_HZ)
#     period = 1.0 / PUSH_HZ
#     pushed = hits = 0
#     last_log = time.monotonic()
#
#     while True:
#         frame = reader.latest()
#         if frame is None:
#             time.sleep(period)
#             continue
#
#         bbox = detect_bright_bbox(frame)
#         if bbox is not None:
#             x, y, w, h = bbox
#             objects = [{
#                 "typeId":      OBJECT_TYPE_ID,
#                 "trackId":     TRACK_ID,
#                 "boundingBox": f"{x},{y},{w}x{h}",
#                 "confidence":  0.9,
#             }]
#             hits += 1
#         else:
#             objects = []
#
#         try:
#             push_objects(engine_id, device_url, objects)
#             pushed += 1
#         except requests.HTTPError as e:
#             log.error("metadata push failed: %s", e)
#
#         now = time.monotonic()
#         if now - last_log > 2.0:
#             if bbox is not None:
#                 log.info("pushed=%d hits=%d  box=(%.3f,%.3f,%.3fx%.3f)",
#                          pushed, hits, *bbox)
#             else:
#                 log.info("pushed=%d hits=%d  (no bright blob this frame)",
#                          pushed, hits)
#             last_log = now
#
#         time.sleep(period)


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        pass
    except Exception:
        log.exception("fatal")
        sys.exit(1)
