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
# Each stream is one MediaMTX path published by a gst-launch ball publisher and
# one NX camera. read_url is what ffmpeg/ffprobe actually read. Reading the LAN
# IP (192.168.10.80) hangs locally on this host, but loopback works — so read
# via 127.0.0.1. camera_url is NX's advertised camera URL, used ONLY to match the
# push-target device in the deviceAgents.create handshake; it must equal exactly
# what NX shows for the camera.
#
# detect.mode:
#   "bright" -> grayscale pixel value > BRIGHT_THRESH (the white ball)
#   "hsv"    -> OR of cv2.inRange over detect["ranges"] = [(lower, upper), ...]
#               in HSV (OpenCV H is 0-179). Red wraps the hue circle -> 2 ranges.
RTSP_TRANSPORT = "tcp"       # ffmpeg RTSP transport: "tcp" (reliable) or "udp"
FFMPEG_LOG = "/tmp/ffmpeg_to_nx_circle.log"  # ffmpeg stderr goes here for diagnosis
BRIGHT_THRESH = 200          # pixel value strictly above this counts as "white"
MIN_BLOB_AREA = 20           # ignore specks smaller than this (px) — noise guard
PUSH_HZ = 15                 # metadata pushes per second (per stream)
DURATION_MS = 300            # box hold window (>= 2x push period)
LATENCY_OFFSET_MS = -3900 #-2590  # default box stamp offset; box lagged ball ~3.9s
STALE_S = 1.0                # if no NEW frame for this long, stop pushing (clear box)

STREAMS = [
    {"name": "white",
     "read_url":   "rtsp://127.0.0.1:554/video1",
     "camera_url": "rtsp://192.168.10.80:554/video1",
     "type_id":    "com.mytest.ball.white",
     "track_id":   str(uuid.uuid4()),
     "detect":     {"mode": "bright"},
     "latency_offset_ms": -4200},
    {"name": "red",
     "read_url":   "rtsp://127.0.0.1:554/video2",
     "camera_url": "rtsp://192.168.10.80:554/video2",
     "type_id":    "com.mytest.ball.red",
     "track_id":   str(uuid.uuid4()),
     # red wraps the HSV hue circle → two ranges
     "detect":     {"mode": "hsv", "ranges": [([0, 120, 70], [10, 255, 255]),
                                              ([160, 120, 70], [180, 255, 255])]},
     "latency_offset_ms": -4100},
    {"name": "green",
     "read_url":   "rtsp://127.0.0.1:554/video3",
     "camera_url": "rtsp://192.168.10.80:554/video3",
     "type_id":    "com.mytest.ball.green",
     "track_id":   str(uuid.uuid4()),
     "detect":     {"mode": "hsv", "ranges": [([40, 80, 70], [85, 255, 255])]},
     "latency_offset_ms": -3900},
]
# --------------------------------------------------------------------------

BASE = f"https://{CFG['host']}:{CFG['port']}"
DEVICE_ID_BRACED = CFG["device_id"]                  # fallback "{d437aaa7-…}"

session = requests.Session()
session.verify = False

# Filled from each deviceAgents.create whose camera URL matches a STREAMS entry,
# so each stream's metadata push targets the SAME device NX is analyzing.
# Keyed by normalized camera_url -> braced device id. Each stream also carries its
# own threading.Event (stream["ready"]) set when its device agent is created.
matched_devices = {}
_devices_lock = threading.Lock()
_logged_sample = False
# Set by the WS babysitter once the engine manifest is bound to the WS session.
# main() waits on it before re-triggering the device agents (see rebind_agents).
engine_bound_evt = threading.Event()

for _s in STREAMS:
    _s["ready"] = threading.Event()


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
# Detection: a per-stream mask (bright pixels or HSV color range) → largest
# blob → normalized bounding box.
# ---------------------------------------------------------------------------

def _largest_blob_bbox(mask, shape):
    """Largest blob in `mask` → (x, y, w, h) normalized to [0,1], or None.

    Shared tail for both detection modes: morphological open removes single-pixel
    noise, close merges nearby pixels into one blob, then take the biggest contour.
    `shape` is the (H, W) of the source frame.
    """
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
    H, W = shape[:2]
    return (x / W, y / H, w / W, h / H)


def detect_bbox(frame, detect):
    """Return (x, y, w, h) normalized to [0,1] for the largest matching blob, or None.

    `detect` is a stream's detection config:
      {"mode": "bright"}                         -> grayscale > BRIGHT_THRESH
      {"mode": "hsv", "ranges": [(lo, hi), ...]} -> OR of cv2.inRange in HSV
    """
    mode = detect.get("mode", "bright")
    if mode == "hsv":
        hsv = cv2.cvtColor(frame, cv2.COLOR_BGR2HSV)
        mask = None
        for lo, hi in detect["ranges"]:
            m = cv2.inRange(hsv, np.array(lo, np.uint8), np.array(hi, np.uint8))
            mask = m if mask is None else cv2.bitwise_or(mask, m)
    else:
        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        _, mask = cv2.threshold(gray, BRIGHT_THRESH, 255, cv2.THRESH_BINARY)
    return _largest_blob_bbox(mask, frame.shape)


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


def rebind_agents(engine_id: str, device_ids_braced: list) -> None:
    """Re-trigger each device agent AFTER the WS engine bind, so it is wired into
    the analytics pipeline.

    NX floods deviceAgents.create on connect, before we bind the engine manifest to
    the WS session; agents created from those early replies are inert (metadata is
    accepted with HTTP 200 but silently dropped — 0 object tracks). Toggling the
    engine off→on in each device's userEnabledAnalyticsEngineIds makes NX delete and
    re-create the agent; the fresh create now arrives post-bind and the agent works.
    (This is the REST equivalent of the manual Camera Settings → Integrations off/on
    that was verified to make boxes appear.)
    """
    admin = login_admin()
    H = {"Authorization": f"Bearer {admin}"}
    braced = "{" + engine_id + "}"
    for dev in device_ids_braced:
        durl = quote(dev, safe="")
        try:
            r = session.get(f"{BASE}/rest/v3/devices/{durl}", headers=H, timeout=10)
            cur = (r.json() or {}).get("userEnabledAnalyticsEngineIds") or []
            without = [e for e in cur if e.strip("{}").lower() != engine_id.lower()]
            withn = without + [braced]
            session.patch(f"{BASE}/rest/v3/devices/{durl}", headers=H,
                          json={"userEnabledAnalyticsEngineIds": without}, timeout=10)
            time.sleep(0.6)
            session.patch(f"{BASE}/rest/v3/devices/{durl}", headers=H,
                          json={"userEnabledAnalyticsEngineIds": withn}, timeout=10)
            log.info("rebind: toggled analytics engine off→on for device %s", dev)
        except Exception as e:
            log.warning("rebind: toggle failed for device %s (%s)", dev, e)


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

        def on_create(params: dict) -> dict:
            log.info("WS: deviceAgents.create received: %s",
                     json.dumps(params)[:300])
            p = params.get("parameters") or {}
            dev_id = p.get("id")
            dev_url = p.get("url", "")
            # Match this device to a STREAMS entry by camera URL, so each stream
            # pushes boxes to the exact device NX is analyzing for it.
            if dev_id:
                for s in STREAMS:
                    if _url_matches(dev_url, s["camera_url"]):
                        with _devices_lock:
                            matched_devices[s["camera_url"]] = dev_id
                        log.info("WS: matched stream %r → target device %s",
                                 s["name"], dev_id)
                        s["ready"].set()
                        break
            # Reply ok immediately (NX serializes: it won't answer our subscribe
            # until this create is answered). Agents created here — before the engine
            # manifest is bound below — are NOT wired to the analytics pipeline, so
            # we re-trigger a fresh create per device AFTER binding (see rebind_*).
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

        # NX requires subscribe BEFORE manifest.create (sending manifest first is
        # rejected with "Integration has failed to subscribe").
        read_loop = asyncio.create_task(rpc.run())
        await rpc.request("rest.v4.analytics.subscribe", {})
        log.info("WS: subscribed")

        braced_engine = "{" + engine_id_unbraced + "}"
        await rpc.notify(
            "rest.v4.analytics.engines.manifest.create",
            {"id": braced_engine, "engineManifest": ENGINE_MANIFEST})
        log.info("WS: engine manifest pushed (engine=%s)", braced_engine)
        engine_bound_evt.set()   # let main() re-trigger the device agents now

        await read_loop

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(go())
    except Exception:
        log.exception("WS babysitter died")


# ---------------------------------------------------------------------------
# Per-stream driver — read one stream, detect its colored blob, push time-synced
# boxes to that stream's NX device. One of these runs per STREAMS entry.
# ---------------------------------------------------------------------------

def run_stream(stream: dict, engine_id: str) -> None:
    name = stream["name"]
    with _devices_lock:
        device_id_braced = matched_devices.get(stream["camera_url"])
    if not device_id_braced:
        # No deviceAgents.create matched this stream's camera_url. Pushing to the
        # shared config fallback would target an unrelated/stale device and spam
        # 500 "Device Agent not found" — so skip this stream instead.
        log.warning("[%s] no device agent for %s — skipping. Add a camera at that "
                    "EXACT url in NX, open it live, and enable the integration on it.",
                    name, stream["camera_url"])
        return
    device_url = quote(device_id_braced, safe="")
    offset_ms = stream.get("latency_offset_ms", LATENCY_OFFSET_MS)
    log.info("[%s] pushing metadata to device %s (offset=%d ms)",
             name, device_id_braced, offset_ms)

    reader = RtspReader(stream["read_url"], RTSP_TRANSPORT)
    if not reader.wait_ready(timeout=20):
        log.error("[%s] RTSP stream %s produced no frame within 20s — giving up "
                  "on this stream. Check %s and that the publisher is up.",
                  name, stream["read_url"], FFMPEG_LOG)
        return

    log.info("[%s] tracking %s blob, pushing time-synced boxes at %d Hz",
             name, stream["detect"].get("mode", "bright"), PUSH_HZ)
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
                log.warning("[%s] stream stalled (no new frame for >%.1fs) — clearing box",
                            name, STALE_S)
                stalled = True
        else:
            if stalled:
                log.info("[%s] stream recovered", name)
                stalled = False
            bbox = detect_bbox(frame, stream["detect"])
            if bbox is not None:
                x, y, w, h = bbox
                objects = [{
                    "typeId":      stream["type_id"],
                    "trackId":     stream["track_id"],
                    "boundingBox": f"{x},{y},{w}x{h}",
                    "confidence":  0.9,
                }]
                hits += 1
            else:
                # nothing matched this frame → push empty list so a stale box clears
                objects = []

        # Stamp with the frame's arrival time (time sync); fall back to now() when
        # there is no fresh frame so an empty/clear push still lands at "now".
        ts_ms = (recv_ms if not stale else int(time.time() * 1000)) + offset_ms
        try:
            push_objects(engine_id, device_url, ts_ms, objects)
            pushed += 1
        except requests.HTTPError as e:
            log.error("[%s] metadata push failed: %s", name, e)

        if now - last_log > 2.0:
            if stale:
                log.info("[%s] pushed=%d hits=%d  (stream stalled)", name, pushed, hits)
            elif bbox is not None:
                log.info("[%s] pushed=%d hits=%d  box=(%.3f,%.3f,%.3fx%.3f)",
                         name, pushed, hits, *bbox)
            else:
                log.info("[%s] pushed=%d hits=%d  (no blob this frame)",
                         name, pushed, hits)
            last_log = now

        time.sleep(period)


# ---------------------------------------------------------------------------
# Main driver — one login / engine / WebSocket, then one push loop per stream
# ---------------------------------------------------------------------------

def main() -> None:
    # Optional CLI override for fast latency tuning: `python3 to_nx_circle.py -300`
    # (negative pulls the box earlier; positive makes it lag more). Applied as the
    # global default to any stream that does not set its own latency_offset_ms.
    global LATENCY_OFFSET_MS
    if len(sys.argv) > 1:
        try:
            LATENCY_OFFSET_MS = int(sys.argv[1])
        except ValueError:
            log.warning("ignoring non-integer offset arg: %r", sys.argv[1])
    log.info("default LATENCY_OFFSET_MS = %d ms", LATENCY_OFFSET_MS)

    login_integration()
    engine_id = discover_engine_id()
    push_engine_manifest(engine_id)

    # Optional bisection helper: ONLY_STREAM=white runs a single stream.
    import os
    only = os.environ.get("ONLY_STREAM")
    active = [s for s in STREAMS if (only is None or s["name"] == only)]
    log.info("active streams: %s", [s["name"] for s in active])

    token = session.headers["Authorization"].split()[1]
    threading.Thread(target=ws_babysitter, args=(token, engine_id),
                     daemon=True, name="ws-babysitter").start()

    log.info("waiting up to 30s for deviceAgents.create for %d streams ...", len(active))
    deadline = time.monotonic() + 30
    for s in active:
        remaining = max(0.0, deadline - time.monotonic())
        if not s["ready"].wait(timeout=remaining):
            log.warning("[%s] no deviceAgents.create matched %s in time — "
                        "falling back to config device_id %s",
                        s["name"], s["camera_url"], DEVICE_ID_BRACED)

    # Auto-toggle (rebind) DISABLED for now — re-enable to make boxes render when
    # the cameras already had the integration enabled before this process connected.
    # # Wait for the WS engine bind, then re-trigger each matched device agent so it
    # # is created post-bind and actually wired into the analytics pipeline.
    # if engine_bound_evt.wait(timeout=15):
    #     with _devices_lock:
    #         dev_ids = [matched_devices[s["camera_url"]] for s in active
    #                    if s["camera_url"] in matched_devices]
    #     if dev_ids:
    #         rebind_agents(engine_id, dev_ids)
    #         log.info("waiting 4s for post-rebind deviceAgents.create ...")
    #         time.sleep(4)
    # else:
    #     log.warning("engine never bound over WS — skipping rebind")

    threads = []
    for s in active:
        t = threading.Thread(target=run_stream, args=(s, engine_id),
                             daemon=True, name=f"stream-{s['name']}")
        t.start()
        threads.append(t)

    # Keep the process (and the daemon WS + stream threads) alive.
    for t in threads:
        t.join()


# ---------------------------------------------------------------------------
# Standalone local preview (additive; does NOT push to NX). Run with --preview.
# Reuses RtspReader + detect_bbox; cv2 GUI runs on the main thread here. Useful
# for tuning a stream's HSV ranges:  to_nx_circle.py --preview red
# ---------------------------------------------------------------------------

def _stream_by_arg(arg):
    """Resolve a CLI stream selector (name or index) to a STREAMS entry."""
    if arg is None:
        return STREAMS[0]
    for s in STREAMS:
        if s["name"] == arg:
            return s
    try:
        return STREAMS[int(arg)]
    except (ValueError, IndexError):
        log.warning("unknown stream %r — defaulting to %r", arg, STREAMS[0]["name"])
        return STREAMS[0]


def draw_bbox(frame, bbox, label="obj", color=(0, 255, 0)):
    """Draw a normalized [0,1] bbox onto frame (in place) with a label."""
    H, W = frame.shape[:2]
    nx, ny, nw, nh = bbox
    x, y, w, h = int(nx * W), int(ny * H), int(nw * W), int(nh * H)
    cv2.rectangle(frame, (x, y), (x + w, y + h), color, 2)
    cv2.putText(frame, label, (x, max(0, y - 8)),
                cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)
    return frame


def preview_main(stream: dict) -> None:
    """Show the decoded frames of one stream with the detected box in a cv2 window.

    Standalone: opens its own RtspReader on the stream's read_url, detects the
    blob with the stream's detect config, draws the box, and displays it. Press
    'q' or ESC to quit. No NX metadata is pushed in this mode.
    """
    reader = RtspReader(stream["read_url"], RTSP_TRANSPORT)
    if not reader.wait_ready(timeout=20):
        log.error("RTSP stream %s produced no frame within 20s — aborting. "
                  "Check %s and that the stream is up.", stream["read_url"], FFMPEG_LOG)
        sys.exit(1)

    log.info("preview [%s]: showing %s — press 'q' or ESC to quit",
             stream["name"], stream["read_url"])
    win = f"to_nx_circle preview [{stream['name']}]"
    while True:
        frame, _ = reader.latest()
        if frame is None:
            if (cv2.waitKey(20) & 0xFF) in (ord("q"), 27):
                break
            continue

        vis = frame.copy()
        bbox = detect_bbox(frame, stream["detect"])
        if bbox is not None:
            draw_bbox(vis, bbox, stream["name"])
            x, y, w, h = bbox
            label = f"box: {x:.3f},{y:.3f},{w:.3f}x{h:.3f}"
        else:
            label = "no blob"
        cv2.putText(vis, label, (10, 25),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6, (0, 255, 255), 2)

        cv2.imshow(win, vis)
        if (cv2.waitKey(1) & 0xFF) in (ord("q"), 27):
            break

    cv2.destroyAllWindows()


if __name__ == "__main__":
    try:
        if "--preview" in sys.argv:
            # optional stream selector after --preview, e.g. `--preview red`
            i = sys.argv.index("--preview")
            sel = sys.argv[i + 1] if i + 1 < len(sys.argv) else None
            preview_main(_stream_by_arg(sel))
        else:
            main()
    except KeyboardInterrupt:
        pass
    except Exception:
        log.exception("fatal")
        sys.exit(1)
