#COPY OF TO_NX_CIRCLR.PY- SINGLE STREAM

#!/usr/bin/env python3
"""Detect the bright moving ball in an RTSP stream → push its bounding box to NX.

Opens the RTSP stream (rtsp_videotestsrc.py → videotestsrc pattern=18 ball),
thresholds each frame at pixel value > 200 (the white ball / bright region),
groups the bright pixels into the largest blob, takes its bounding box, and
pushes it to NX Meta as an analytics object overlay — TIME-SYNCHRONIZED so the
box sits on the ball on the live tile.

Time sync: each box is stamped with the wall-clock time at which its frame
arrived from the RTSP reader (not the later push time), so detection latency is
not baked into the timestamp. NX runs on the same host (config host=localhost),
so our wall clock == NX's server clock and the stamp lands on the matching live
video frame. Tune LATENCY_OFFSET_MS if a small residual drift remains.

Wire format (per done.txt):
  POST /rest/v4/analytics/engines/{engineId}/deviceAgents/{deviceId}/metadata/object
    body: {"timestampMs": int, "durationMs": int, "objects": [...]}
    boundingBox is the NX RectAsString "x,y,widthxheight", normalized [0,1].
  engineId UNBRACED in URLs; deviceId BRACED + URL-encoded.
  timestampMs / durationMs are MILLISECONDS (timestampUs is silently ignored).
"""

import asyncio
import json
import logging
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path
from urllib.parse import quote

import cv2
import numpy as np
import requests
import urllib3

from rpc_client import RpcClient

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("to_nx_circle")

HERE = Path(__file__).parent
CFG = json.loads((HERE / "config.json").read_text())
CREDS = json.loads((HERE / "integration_credentials.json").read_text())
ENGINE_MANIFEST = json.loads((HERE / "engine_manifest.json").read_text())
DEVICE_AGENT_MANIFEST = json.loads((HERE / "device_agent_manifest.json").read_text())

# --- detection / stream config -------------------------------------------
# READ_URL is what ffmpeg/ffprobe actually read. Reading the LAN IP
# (192.168.10.80) hangs locally on this host, but loopback works — so read via
# 127.0.0.1. CAMERA_URL is NX's advertised camera URL, used ONLY to match the
# push-target device in the deviceAgents.create handshake; it must equal exactly
# what NX shows for the camera.
READ_URL = "rtsp://127.0.0.1:554/video"            # ffmpeg reader + ffprobe (MediaMTX, loopback)
CAMERA_URL = "rtsp://192.168.10.80:554/video"      # device matching only (must equal NX's camera URL)
RTSP_TRANSPORT = "tcp"       # ffmpeg RTSP transport: "tcp" (reliable) or "udp"
FFMPEG_LOG = "/tmp/ffmpeg_to_nx_circle.log"  # ffmpeg stderr goes here for diagnosis
BRIGHT_THRESH = 200          # pixel value strictly above this counts as "white"
MIN_BLOB_AREA = 20           # ignore specks smaller than this (px) — noise guard
PUSH_HZ = 15                 # metadata pushes per second
DURATION_MS = 200            # how long each box stays (≥ 2× the push period)
LATENCY_OFFSET_MS = -3900 #-2590      # box lagged the ball by ~2.65s → pull stamp earlier
STALE_S = 1.0                # if no NEW frame for this long, stop pushing (clear box)
# --------------------------------------------------------------------------

OBJECT_TYPE_ID = "com.mytest.facedetection.face"
TRACK_ID = str(uuid.uuid4())          # one persistent moving object

BASE = f"https://{CFG['host']}:{CFG['port']}"
DEVICE_ID_BRACED = CFG["device_id"]                  # fallback "{d437aaa7-…}"

session = requests.Session()
session.verify = False

device_agent_ready = threading.Event()
# Set from the deviceAgents.create whose camera URL matches CAMERA_URL, so the
# metadata push targets the SAME device we're analyzing (not config's fallback).
matched_device_id = None
_logged_sample = False


def _url_matches(a: str, b: str) -> bool:
    """Tolerant RTSP URL compare (ignore trailing slash / case)."""
    return a.rstrip("/").lower() == b.rstrip("/").lower()


# ---------------------------------------------------------------------------
# RTSP reader — decodes the stream with a standalone `ffmpeg` subprocess into
# raw BGR frames (ffmpeg handles RTSP far more reliably than OpenCV's FFMPEG
# wrapper, which hard-stalls on this GstRtspServer stream, and needs no
# GStreamer-enabled cv2). Always holds the latest frame plus its arrival time.
# ---------------------------------------------------------------------------

def _probe_frame_size(url: str, transport: str = "tcp", default=(640, 360)):
    """Return (width, height) of the video stream via ffprobe, or a default."""
    try:
        out = subprocess.run(
            ["ffprobe", "-v", "error", "-rtsp_transport", transport,
             "-select_streams", "v:0", "-show_entries", "stream=width,height",
             "-of", "csv=p=0:s=x", url],
            capture_output=True, text=True, timeout=15)
        w, h = out.stdout.strip().split("x")
        return int(w), int(h)
    except Exception as e:
        log.warning("ffprobe size probe failed (%s) — using default %s", e, default)
        return default


class RtspReader:
    def __init__(self, url: str, transport: str = "tcp"):
        self.url = url
        self.transport = transport
        self.width, self.height = _probe_frame_size(url, transport)
        self._frame_bytes = self.width * self.height * 3
        self._frame = None
        self._recv_ms = 0
        self._lock = threading.Lock()
        self._opened = threading.Event()
        t = threading.Thread(target=self._loop, daemon=True, name="rtsp-reader")
        t.start()

    def _spawn(self):
        cmd = [
            "ffmpeg", "-nostdin", "-loglevel", "warning",
            "-rtsp_transport", self.transport,
            "-fflags", "nobuffer", "-flags", "low_delay",
            "-i", self.url,
            "-an", "-f", "rawvideo", "-pix_fmt", "bgr24", "-",
        ]
        # ffmpeg stderr → logfile so connection/decode errors are visible.
        errlog = open(FFMPEG_LOG, "ab", buffering=0)
        return subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                stderr=errlog, bufsize=0)

    @staticmethod
    def _read_exact(stream, n):
        """Read exactly n bytes (one frame) or return None on EOF."""
        buf = bytearray()
        while len(buf) < n:
            chunk = stream.read(n - len(buf))
            if not chunk:
                return None
            buf += chunk
        return bytes(buf)

    def _loop(self):
        while True:
            proc = self._spawn()
            got_first = False
            while True:
                raw = self._read_exact(proc.stdout, self._frame_bytes)
                recv_ms = int(time.time() * 1000)   # arrival → metadata timestamp
                if raw is None:
                    log.warning("ffmpeg produced no frame / stream ended — "
                                "restarting (see %s for ffmpeg errors)", FFMPEG_LOG)
                    break
                if not got_first:
                    got_first = True
                    self._opened.set()
                    log.info("RTSP opened (ffmpeg %s): %s  [%dx%d]",
                             self.transport, self.url, self.width, self.height)
                frame = np.frombuffer(raw, np.uint8).reshape(
                    (self.height, self.width, 3))
                with self._lock:
                    self._frame = frame
                    self._recv_ms = recv_ms
            try:
                proc.kill()
            except Exception:
                pass
            time.sleep(0.5)

    def wait_ready(self, timeout: float) -> bool:
        return self._opened.wait(timeout)

    def latest(self):
        """Return (frame, recv_ms) for the most recent frame, or (None, 0)."""
        with self._lock:
            if self._frame is None:
                return None, 0
            return self._frame, self._recv_ms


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


def push_engine_manifest(engine_id: str) -> None:
    post(f"/rest/v4/analytics/engines/{engine_id}/manifest",
         {"engineManifest": ENGINE_MANIFEST})
    log.info("engine manifest pushed")


def push_objects(engine_id: str, device_url: str, timestamp_ms: int,
                 objects: list) -> None:
    global _logged_sample
    body = {"timestampMs": timestamp_ms,
            "durationMs":  DURATION_MS,
            "objects":     objects}
    if not _logged_sample and objects:
        log.info("sample metadata payload: %s", json.dumps(body))
        _logged_sample = True
    post(f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{device_url}/metadata/object",
         body)


# ---------------------------------------------------------------------------
# WebSocket babysitter — holds /jsonrpc open so NX can call back
# ---------------------------------------------------------------------------

def ws_babysitter(token: str, engine_id_unbraced: str) -> None:
    async def go() -> None:
        rpc = RpcClient()
        await rpc.connect(f"wss://{CFG['host']}:{CFG['port']}/jsonrpc",
                          bearer_token=token)

        async def on_create(params: dict) -> dict:
            global matched_device_id
            log.info("WS: deviceAgents.create received: %s",
                     json.dumps(params)[:300])
            p = params.get("parameters") or {}
            dev_id = p.get("id")
            dev_url = p.get("url", "")
            # Only mark ready for the device whose camera URL == CAMERA_URL,
            # so we push the box to the exact stream we're analyzing.
            if dev_id and _url_matches(dev_url, CAMERA_URL):
                matched_device_id = dev_id
                log.info("WS: matched analyzed stream → target device %s", dev_id)
                device_agent_ready.set()
            # Always reply ok so NX instantiates every device agent it asks about.
            return {
                "type": "ok",
                "data": {"deviceAgentManifest": DEVICE_AGENT_MANIFEST},
                "error": {"errorCode": "noError", "errorMessage": ""},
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


# ---------------------------------------------------------------------------
# Main driver — read stream, detect white blob, push time-synced box to NX
# ---------------------------------------------------------------------------

def main() -> None:
    # Optional CLI override for fast latency tuning: `python3 to_nx_circle.py -300`
    # (negative pulls the box earlier; positive makes it lag more).
    global LATENCY_OFFSET_MS
    if len(sys.argv) > 1:
        try:
            LATENCY_OFFSET_MS = int(sys.argv[1])
        except ValueError:
            log.warning("ignoring non-integer offset arg: %r", sys.argv[1])
    log.info("LATENCY_OFFSET_MS = %d ms", LATENCY_OFFSET_MS)

    login_integration()
    engine_id = discover_engine_id()
    push_engine_manifest(engine_id)

    token = session.headers["Authorization"].split()[1]
    threading.Thread(target=ws_babysitter, args=(token, engine_id),
                     daemon=True, name="ws-babysitter").start()

    log.info("waiting for WebSocket handshake / deviceAgents.create matching %s ...",
             CAMERA_URL)
    if not device_agent_ready.wait(timeout=30):
        log.warning("no deviceAgents.create matched %s within 30s — "
                    "falling back to config device_id %s", CAMERA_URL, DEVICE_ID_BRACED)

    device_id_braced = matched_device_id or DEVICE_ID_BRACED
    device_url = quote(device_id_braced, safe="")
    log.info("pushing metadata to device %s", device_id_braced)

    reader = RtspReader(READ_URL, RTSP_TRANSPORT)
    if not reader.wait_ready(timeout=20):
        log.error("RTSP stream %s produced no frame within 20s — aborting. "
                  "Check %s and that the stream is up (ss -ltnp | grep 8555).",
                  READ_URL, FFMPEG_LOG)
        sys.exit(1)

    log.info("tracking bright (>%d) blob, pushing time-synced boxes at %d Hz",
             BRIGHT_THRESH, PUSH_HZ)
    period = 1.0 / PUSH_HZ
    pushed = hits = 0
    last_log = time.monotonic()
    prev_recv_ms = -1
    last_new_frame = time.monotonic()
    stalled = False

    while True:
        frame, recv_ms = reader.latest()
        now = time.monotonic()

        # Track frame freshness: only the arrival of a NEW frame resets the clock.
        if frame is not None and recv_ms != prev_recv_ms:
            prev_recv_ms = recv_ms
            last_new_frame = now
        stale = frame is None or (now - last_new_frame) > STALE_S

        bbox = None
        if stale:
            # Source not delivering new frames → don't push a frozen box; clear it.
            objects = []
            if not stalled:
                log.warning("stream stalled (no new frame for >%.1fs) — clearing box",
                            STALE_S)
                stalled = True
        else:
            if stalled:
                log.info("stream recovered")
                stalled = False
            bbox = detect_bright_bbox(frame)
            if bbox is not None:
                x, y, w, h = bbox
                objects = [{
                    "typeId":      OBJECT_TYPE_ID,
                    "trackId":     TRACK_ID,
                    "boundingBox": f"{x},{y},{w}x{h}",
                    "confidence":  0.9,
                }]
                hits += 1
            else:
                # nothing bright this frame → push empty list so a stale box clears
                objects = []

        # Stamp with the frame's arrival time (time sync); fall back to now() when
        # there is no fresh frame so an empty/clear push still lands at "now".
        ts_ms = (recv_ms if not stale else int(time.time() * 1000)) + LATENCY_OFFSET_MS
        try:
            push_objects(engine_id, device_url, ts_ms, objects)
            pushed += 1
        except requests.HTTPError as e:
            log.error("metadata push failed: %s", e)

        if now - last_log > 2.0:
            if stale:
                log.info("pushed=%d hits=%d  (stream stalled)", pushed, hits)
            elif bbox is not None:
                log.info("pushed=%d hits=%d  box=(%.3f,%.3f,%.3fx%.3f)",
                         pushed, hits, *bbox)
            else:
                log.info("pushed=%d hits=%d  (no bright blob this frame)",
                         pushed, hits)
            last_log = now

        time.sleep(period)


# ---------------------------------------------------------------------------
# Standalone local preview (additive; does NOT push to NX). Run with --preview.
# Reuses RtspReader + detect_bright_bbox; cv2 GUI runs on the main thread here.
# ---------------------------------------------------------------------------

def draw_bbox(frame, bbox, color=(0, 255, 0)):
    """Draw a normalized [0,1] bbox onto frame (in place) with a label."""
    H, W = frame.shape[:2]
    nx, ny, nw, nh = bbox
    x, y, w, h = int(nx * W), int(ny * H), int(nw * W), int(nh * H)
    cv2.rectangle(frame, (x, y), (x + w, y + h), color, 2)
    cv2.putText(frame, "white", (x, max(0, y - 8)),
                cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)
    return frame


def preview_main() -> None:
    """Show the decoded frames with the detected box in a cv2 window.

    Standalone: opens its own RtspReader on READ_URL, detects the bright blob,
    draws the box, and displays it. Press 'q' or ESC to quit. No NX metadata is
    pushed in this mode.
    """
    reader = RtspReader(READ_URL, RTSP_TRANSPORT)
    if not reader.wait_ready(timeout=20):
        log.error("RTSP stream %s produced no frame within 20s — aborting. "
                  "Check %s and that the stream is up.", READ_URL, FFMPEG_LOG)
        sys.exit(1)

    log.info("preview: showing %s — press 'q' or ESC to quit", READ_URL)
    win = "to_nx_circle preview"
    while True:
        frame, _ = reader.latest()
        if frame is None:
            if (cv2.waitKey(20) & 0xFF) in (ord("q"), 27):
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


if __name__ == "__main__":
    try:
        if "--preview" in sys.argv:
            preview_main()
        else:
            main()
    except KeyboardInterrupt:
        pass
    except Exception:
        log.exception("fatal")
        sys.exit(1)
