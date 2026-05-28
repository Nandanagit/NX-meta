#!/usr/bin/env python3
"""Face Detection runtime for the Analytics REST API integration.

Long-running process. Lifecycle:
  1. Login as the integration user (POST /rest/v1/login/sessions).
  2. Open WebSocket /jsonrpc with _ticket=<token>.
  3. Subscribe + push engine manifest.
  4. On inbound deviceAgents.create, push the device-agent manifest.
  5. Open RTSP, run Haar cascade, push object metadata per frame.
"""

import asyncio
import json
import logging
import sys
import time
import uuid
from pathlib import Path

import cv2
import requests
import urllib3

from rpc_client import RpcClient

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("face_push")

HERE = Path(__file__).parent
CONFIG_PATH = HERE / "config.json"
CREDS_PATH = HERE / "integration_credentials.json"
ENGINE_MANIFEST_PATH = HERE / "engine_manifest.json"
DEVICE_AGENT_MANIFEST_PATH = HERE / "device_agent_manifest.json"

OBJECT_TYPE_ID = "com.mytest.facedetection.face"


def load_json(path: Path) -> dict:
    return json.loads(path.read_text())


def base_url(cfg: dict) -> str:
    return f"https://{cfg['host']}:{cfg['port']}"


def login_integration_user(cfg: dict, creds: dict) -> str:
    r = requests.post(
        f"{base_url(cfg)}/rest/v1/login/sessions",
        json={"username": creds["integration_user"],
              "password": creds["integration_pass"]},
        verify=False, timeout=10,
    )
    r.raise_for_status()
    token = r.json().get("token")
    if not token:
        raise RuntimeError(f"login response missing token: {r.json()}")
    log.info("integration user logged in")
    return token


def discover_engine_id(cfg: dict) -> str:
    """Look up NX's real engine UUID for our integration.

    NX assigns its own engine UUID when the integration request is approved.
    Client-generated UUIDs are not recognized, so we must discover the one
    NX created. Match by integration name (declared in integration_manifest.json).
    """
    integration_manifest = json.loads(
        (HERE / "integration_manifest.json").read_text())
    integration_name = integration_manifest["name"]

    r = requests.post(
        f"{base_url(cfg)}/rest/v1/login/sessions",
        json={"username": cfg["admin_user"], "password": cfg["admin_pass"]},
        verify=False, timeout=10,
    )
    r.raise_for_status()
    admin_token = r.json()["token"]

    r = requests.get(
        f"{base_url(cfg)}/rest/v4/analytics/engines",
        headers={"Authorization": f"Bearer {admin_token}"},
        verify=False, timeout=10,
    )
    r.raise_for_status()
    for e in r.json():
        if e.get("name") == integration_name:
            log.info("discovered engine_id=%s (name=%s)", e["id"], integration_name)
            return e["id"]
    raise RuntimeError(f"no engine found with name={integration_name!r}; "
                       f"available: {[e.get('name') for e in r.json()]}")


# ----------------------------------------------------------------------
# State + handlers
# ----------------------------------------------------------------------

class State:
    """Mutable state shared between handlers and the detection loop."""
    def __init__(self) -> None:
        self.device_agent_ready = asyncio.Event()
        self.device_id: str | None = None
        # engine_id NX uses in JSON-RPC has curly braces; the one returned
        # by /rest/v4/analytics/engines does not. They identify the same
        # engine, but only the braced form is accepted on the wire.
        self.engine_id: str | None = None


async def push_device_agent_manifest(rpc: RpcClient, engine_id: str, device_id: str) -> None:
    await rpc.notify(
        "rest.v4.analytics.engines.deviceAgents.manifest.create",
        {
            "engineId":            engine_id,
            "deviceId":            device_id,
            "deviceAgentManifest": load_json(DEVICE_AGENT_MANIFEST_PATH),
        },
    )
    log.info("deviceAgent manifest pushed for deviceId=%s", device_id)


def _extract_device_id(params: dict, fallback: str | None) -> str | None:
    # NX 6.1 nests the device under params['parameters']['id'].
    parameters = params.get("parameters") or {}
    return (parameters.get("id")
            or params.get("deviceId")
            or params.get("deviceAgentId")
            or fallback)


def _extract_engine_id(params: dict) -> str | None:
    # NX 6.1 nests the (braced) engineId under params['target']['engineId'].
    target = params.get("target") or {}
    return target.get("engineId") or params.get("engineId")


def make_handlers(rpc: RpcClient, creds: dict, cfg: dict, state: State) -> None:
    async def on_device_agent_create(params: dict) -> dict:
        log.info("deviceAgents.create received: %s", json.dumps(params)[:400])
        device_id = _extract_device_id(params, cfg.get("device_id"))
        engine_id = _extract_engine_id(params) or state.engine_id
        if engine_id:
            state.engine_id = engine_id
            log.info("using engine_id=%s from deviceAgents.create", engine_id)
        state.device_id = device_id
        await push_device_agent_manifest(rpc, state.engine_id, device_id)
        state.device_agent_ready.set()
        return {}

    def settings_update(_params: dict) -> dict:
        return {"settingsValues": {}, "settingsModel": {}}

    rpc.on("rest.v4.analytics.engines.deviceAgents.create", on_device_agent_create)
    rpc.on("rest.v4.analytics.engines.settings.update", settings_update)
    rpc.on("rest.v4.analytics.engines.deviceAgents.settings.update", settings_update)
    rpc.on("rest.v4.analytics.engines.executeAction", lambda _p: {})
    rpc.on("rest.v4.analytics.engines.compatibilityInfo.get",
           lambda _p: {"compatibility": "compatible"})
    rpc.on("rest.v4.analytics.engines.deviceAgents.delete",
           lambda p: log.info("deviceAgents.delete: %s", p) or {})
    rpc.on("rest.v4.analytics.engines.integrationSideSettings.get",
           lambda _p: {"settingsValues": {}, "settingsModel": {}})
    rpc.on("rest.v4.analytics.engines.deviceAgents.integrationSideSettings.get",
           lambda _p: {"settingsValues": {}, "settingsModel": {}})


# ----------------------------------------------------------------------
# Detection loop
# ----------------------------------------------------------------------

async def detection_loop(rpc: RpcClient, cfg: dict, creds: dict, state: State) -> None:
    log.info("waiting for deviceAgent (toggle Face Detection in NX Desktop "
             "→ Camera Settings → Integrations, or wait for warmup)")
    await state.device_agent_ready.wait()
    device_id = state.device_id or cfg["device_id"]
    engine_id = state.engine_id or creds["engine_id"]
    log.info("detection loop starting (engine_id=%s, device_id=%s)",
             engine_id, device_id)

    log.info("opening RTSP %s", cfg["rtsp_url"])
    cap = cv2.VideoCapture(cfg["rtsp_url"], cv2.CAP_FFMPEG)
    cascade = cv2.CascadeClassifier(
        cv2.data.haarcascades + "haarcascade_frontalface_default.xml")

    track_id = str(uuid.uuid4())
    period = 1.0 / 30.0
    duration_us = 33333
    pushed = 0
    last_log = time.monotonic()

    while True:
        ok, frame = cap.read()
        if not ok:
            log.warning("RTSP read failed; reopening")
            cap.release()
            await asyncio.sleep(0.5)
            cap = cv2.VideoCapture(cfg["rtsp_url"], cv2.CAP_FFMPEG)
            continue

        pts_us = int(cap.get(cv2.CAP_PROP_POS_MSEC) * 1000)
        if pts_us <= 0:
            pts_us = int(time.time() * 1_000_000)

        h, w = frame.shape[:2]
        gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
        faces = cascade.detectMultiScale(gray, 1.1, 5, minSize=(30, 30))

        if len(faces):
            objects = [{
                "typeId":      OBJECT_TYPE_ID,
                "trackId":     track_id,
                "boundingBox": {
                    "x":      float(x) / w,
                    "y":      float(y) / h,
                    "width":  float(fw) / w,
                    "height": float(fh) / h,
                },
                "confidence":  0.9,
            } for (x, y, fw, fh) in faces]

            await rpc.notify(
                "rest.v4.analytics.engines.deviceAgents.metadata.object.create",
                {
                    "engineId":    engine_id,
                    "deviceId":    device_id,
                    "timestampUs": pts_us,
                    "durationUs":  duration_us,
                    "objects":     objects,
                },
            )
            pushed += len(faces)

        now = time.monotonic()
        if now - last_log > 2.0:
            log.info("cumulative faces pushed: %d", pushed)
            last_log = now

        await asyncio.sleep(period)


# ----------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------

async def main() -> None:
    if not CREDS_PATH.exists():
        sys.exit("integration_credentials.json missing — run face_setup.py first.")
    cfg = load_json(CONFIG_PATH)
    creds = load_json(CREDS_PATH)

    # Override the client-generated engine_id with NX's real one.
    creds["engine_id"] = discover_engine_id(cfg)

    token = login_integration_user(cfg, creds)

    ws_url = f"wss://{cfg['host']}:{cfg['port']}/jsonrpc"
    rpc = RpcClient()
    await rpc.connect(ws_url, bearer_token=token)

    state = State()
    make_handlers(rpc, creds, cfg, state)

    # Start the read loop FIRST so request responses get processed.
    rpc_task = asyncio.create_task(rpc.run())

    # subscribe is a REQUEST (returns initial state), not a notification.
    sub_result = await rpc.request("rest.v4.analytics.subscribe", {})
    log.info("subscribed: %s", json.dumps(sub_result)[:300])

    # NX wires expect engine ids in {braced} form.
    braced_engine_id = creds["engine_id"]
    if not braced_engine_id.startswith("{"):
        braced_engine_id = "{" + braced_engine_id + "}"
    state.engine_id = braced_engine_id

    await rpc.notify(
        "rest.v4.analytics.engines.manifest.create",
        {
            "id":             braced_engine_id,
            "engineManifest": load_json(ENGINE_MANIFEST_PATH),
        },
    )
    log.info("engine manifest pushed (engine_id=%s)", braced_engine_id)

    # Warm-up: if no deviceAgents.create arrives within 3s (e.g. plugin was
    # already enabled before this process started), pre-arm with config.device_id.
    pre_device_id = cfg.get("device_id")
    if pre_device_id:
        async def warmup() -> None:
            await asyncio.sleep(3.0)
            if not state.device_agent_ready.is_set():
                log.info("no deviceAgents.create yet — warming up with "
                         "config.device_id=%s", pre_device_id)
                state.device_id = pre_device_id
                await push_device_agent_manifest(rpc, state.engine_id, pre_device_id)
                state.device_agent_ready.set()
        asyncio.create_task(warmup())

    await asyncio.gather(rpc_task, detection_loop(rpc, cfg, creds, state))


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
