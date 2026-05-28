# """
# NX Meta analytics overlay integration.

# NXMetaClient  — auth + REST API calls to NX Meta server
# OverlayPusher — background thread that reads BBoxAnimator state and
#                 POSTs normalized bounding box metadata to NX Meta at 25 fps
# """

# import logging
# import threading
# import time
# from typing import Optional

# import requests
# import urllib3

# urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# log = logging.getLogger(__name__)

# # ---------------------------------------------------------------------------
# # NXMetaClient
# # ---------------------------------------------------------------------------

# class NXMetaClient:
#     """
#     Thin wrapper around requests.Session for the NX Meta REST API.
#     Thread-safe: a single instance is shared by both OverlayPusher threads.
#     """

#     _DEFAULT_TOKEN_TTL = 7 * 3600          # 7 hours fallback if server omits expiry
#     _RETRY_ON_401 = True

#     def __init__(self, config: dict) -> None:
#         """
#         config — the 'nx_meta' sub-dict from config.json:
#             host, port, username, password, verify_ssl
#         """
#         self._host     = config["host"]
#         self._port     = int(config["port"])
#         self._username = config["username"]
#         self._password = config["password"]
#         self._verify   = bool(config.get("verify_ssl", False))
#         self._base_url = f"https://{self._host}:{self._port}"

#         self._token: Optional[str] = None
#         self._token_acquired_at: float = 0.0
#         self._token_ttl: float = self._DEFAULT_TOKEN_TTL
#         self._refresh_margin: float = 300.0   # updated from overlay config later

#         self._lock = threading.Lock()

#         self._session = requests.Session()
#         self._session.verify = self._verify
#         self._session.headers.update({"Content-Type": "application/json"})

#     # ------------------------------------------------------------------
#     # Auth
#     # ------------------------------------------------------------------

#     def set_refresh_margin(self, seconds: float) -> None:
#         self._refresh_margin = seconds

#     def login(self) -> None:
#         """POST /rest/v1/login/sessions and store the Bearer token."""
#         url  = f"{self._base_url}/rest/v1/login/sessions"
#         body = {"username": self._username, "password": self._password}
#         resp = self._session.post(url, json=body, timeout=10)
#         resp.raise_for_status()
#         data = resp.json()

#         token = data.get("token") or data.get("authToken")
#         if not token:
#             raise ValueError(f"Login response missing token: {data}")

#         # Some versions return expiry as milliseconds from epoch
#         exp_ms = data.get("expiresInS") or data.get("token_expiration_time_ms")
#         if exp_ms:
#             try:
#                 self._token_ttl = float(exp_ms)
#                 if self._token_ttl > 1e10:          # it's ms, convert to s
#                     self._token_ttl /= 1000.0
#             except (TypeError, ValueError):
#                 self._token_ttl = self._DEFAULT_TOKEN_TTL
#         else:
#             self._token_ttl = self._DEFAULT_TOKEN_TTL

#         with self._lock:
#             self._token = token
#             self._token_acquired_at = time.monotonic()

#         self._session.headers.update({"Authorization": f"Bearer {token}"})
#         log.info("Logged in to %s (token TTL %.0fs)", self._base_url, self._token_ttl)

#     def logout(self) -> None:
#         """DELETE /rest/v1/login/sessions/{token}. Best-effort."""
#         with self._lock:
#             token = self._token
#         if not token:
#             return
#         try:
#             url  = f"{self._base_url}/rest/v1/login/sessions/{token}"
#             self._session.delete(url, timeout=5)
#             log.info("Logged out from %s", self._base_url)
#         except Exception as exc:
#             log.warning("Logout failed (ignored): %s", exc)
#         with self._lock:
#             self._token = None

#     def ensure_auth(self) -> None:
#         """Re-login proactively if token is missing or near expiry."""
#         with self._lock:
#             age     = time.monotonic() - self._token_acquired_at
#             missing = self._token is None
#             stale   = age > (self._token_ttl - self._refresh_margin)

#         if missing or stale:
#             log.info("Refreshing NX Meta auth token (age=%.0fs)", age)
#             self.login()

#     # ------------------------------------------------------------------
#     # Device discovery
#     # ------------------------------------------------------------------

#     def get_devices(self) -> list:
#         """GET /rest/v2/devices — returns list of device dicts."""
#         return self._request("GET", "/rest/v2/devices").json()

#     # ------------------------------------------------------------------
#     # Analytics engine
#     # ------------------------------------------------------------------

#     def get_engines(self) -> list:
#         """GET /rest/v4/analytics/engines."""
#         return self._request("GET", "/rest/v4/analytics/engines").json()

#     def create_engine(self, manifest: dict) -> dict:
#         """POST /rest/v4/analytics/engines — register a new analytics engine."""
#         return self._request("POST", "/rest/v4/analytics/engines", json=manifest).json()

#     def get_or_create_engine(self, manifest: dict) -> str:
#         """Return engineId, creating the engine if it does not exist."""
#         engines = self.get_engines()
#         manifest_id = manifest.get("id", "")
#         for eng in engines:
#             if eng.get("integration", {}).get("id") == manifest_id or eng.get("id") == manifest_id:
#                 eid = eng.get("engineId") or eng.get("id")
#                 log.info("Analytics engine already registered: %s", eid)
#                 return eid
#         created = self.create_engine(manifest)
#         eid = created.get("engineId") or created.get("id")
#         log.info("Analytics engine created: %s", eid)
#         return eid

#     # ------------------------------------------------------------------
#     # Device agents
#     # ------------------------------------------------------------------

#     def get_device_agents(self, engine_id: str) -> list:
#         """GET /rest/v4/analytics/engines/{engineId}/deviceAgents."""
#         return self._request(
#             "GET", f"/rest/v4/analytics/engines/{engine_id}/deviceAgents"
#         ).json()

#     def create_device_agent(self, engine_id: str, device_id: str) -> dict:
#         """POST /rest/v4/analytics/engines/{engineId}/deviceAgents."""
#         return self._request(
#             "POST",
#             f"/rest/v4/analytics/engines/{engine_id}/deviceAgents",
#             json={"deviceId": device_id},
#         ).json()

#     def get_or_create_device_agent(self, engine_id: str, device_id: str) -> str:
#         """Return deviceAgentId, creating it if it does not exist."""
#         agents = self.get_device_agents(engine_id)
#         for agent in agents:
#             if agent.get("deviceId") == device_id:
#                 aid = agent.get("deviceAgentId") or agent.get("id")
#                 log.info("Device agent already exists for device %s: %s", device_id, aid)
#                 return aid
#         created = self.create_device_agent(engine_id, device_id)
#         aid = created.get("deviceAgentId") or created.get("id")
#         log.info("Device agent created for device %s: %s", device_id, aid)
#         return aid

#     # ------------------------------------------------------------------
#     # Metadata push (hot path — called at 25 fps per stream)
#     # ------------------------------------------------------------------

#     def post_metadata(
#         self,
#         engine_id: str,
#         device_agent_id: str,
#         timestamp_us: int,
#         duration_us: int,
#         objects: list,
#         timeout: float = 0.5,
#     ) -> None:
#         """
#         POST /rest/v4/analytics/engines/{engineId}/deviceAgents/{agentId}/metadata/object
#         Retries once on 401 after re-login.
#         """
#         path    = f"/rest/v4/analytics/engines/{engine_id}/deviceAgents/{device_agent_id}/metadata/object"
#         payload = {
#             "timestampUs": timestamp_us,
#             "durationUs":  duration_us,
#             "objects":     objects,
#         }
#         self._request("POST", path, json=payload, timeout=timeout)

#     # ------------------------------------------------------------------
#     # Internal
#     # ------------------------------------------------------------------

#     def _request(
#         self,
#         method: str,
#         path: str,
#         json: Optional[dict] = None,
#         retry_on_401: bool = True,
#         timeout: float = 10.0,
#     ) -> requests.Response:
#         self.ensure_auth()
#         url  = self._base_url + path
#         resp = self._session.request(method, url, json=json, timeout=timeout)

#         if resp.status_code == 401 and retry_on_401:
#             log.info("Got 401, re-logging in and retrying %s %s", method, path)
#             self.login()
#             resp = self._session.request(method, url, json=json, timeout=timeout)

#         resp.raise_for_status()
#         return resp


# # ---------------------------------------------------------------------------
# # OverlayPusher
# # ---------------------------------------------------------------------------

# class OverlayPusher:
#     """
#     Reads bbox state from a BBoxAnimator and POSTs normalized metadata to
#     NX Meta at the stream's configured FPS.  Runs as a daemon thread.
#     """

#     BBOX_W = 120
#     BBOX_H = 80

#     def __init__(
#         self,
#         client: NXMetaClient,
#         animator,           # BBoxAnimator instance
#         engine_id: str,
#         stream_cfg: dict,   # streams.streamN sub-dict from config.json
#         overlay_cfg: dict,  # overlay sub-dict from config.json
#     ) -> None:
#         self._client        = client
#         self._animator      = animator
#         self._engine_id     = engine_id
#         self._agent_id      = stream_cfg["device_agent_id"]
#         self._track_id      = stream_cfg["track_id"]
#         self._type_id       = stream_cfg["type_id"]
#         self._fps           = float(overlay_cfg.get("fps", 25))
#         self._confidence    = float(overlay_cfg.get("confidence", 0.95))
#         self._api_timeout   = float(overlay_cfg.get("api_timeout_seconds", 0.5))
#         self._max_lag       = int(overlay_cfg.get("max_lag_frames", 3))
#         self._out_w         = float(animator.out_w)
#         self._out_h         = float(animator.out_h)
#         self._stream_id     = animator.stream_id

#         # Precompute fixed normalized dimensions
#         self._bw = self.BBOX_W / self._out_w
#         self._bh = self.BBOX_H / self._out_h

#         self._running = False
#         self._thread: Optional[threading.Thread] = None

#     def start(self) -> None:
#         self._running = True
#         self._thread  = threading.Thread(
#             target=self._push_loop,
#             name=f"OverlayPusher-stream{self._stream_id}",
#             daemon=True,
#         )
#         self._thread.start()
#         log.info("OverlayPusher started for stream%d", self._stream_id)

#     def stop(self) -> None:
#         self._running = False
#         if self._thread:
#             self._thread.join(timeout=2.0)
#         log.info("OverlayPusher stopped for stream%d", self._stream_id)

#     # ------------------------------------------------------------------

#     def _push_loop(self) -> None:
#         interval   = 1.0 / self._fps
#         next_tick  = time.monotonic()
#         lag_limit  = interval * self._max_lag

#         while self._running:
#             t0 = time.monotonic()
#             try:
#                 x, y, fidx = self._animator.get_bbox_state()
#                 ts_us, dur_us = self._calc_timestamp(fidx)
#                 objects       = self._build_objects(x, y)
#                 self._client.post_metadata(
#                     self._engine_id,
#                     self._agent_id,
#                     ts_us,
#                     dur_us,
#                     objects,
#                     timeout=self._api_timeout,
#                 )
#             except Exception as exc:
#                 log.warning(
#                     "stream%d frame push skipped: %s",
#                     self._stream_id, exc,
#                 )

#             elapsed = time.monotonic() - t0
#             if elapsed > lag_limit:
#                 log.warning(
#                     "OverlayPusher stream%d lagging %.1f ms",
#                     self._stream_id, elapsed * 1000,
#                 )

#             next_tick += interval
#             sleep_for = next_tick - time.monotonic()
#             if sleep_for > 0:
#                 time.sleep(sleep_for)

#     def _build_objects(self, x: float, y: float) -> list:
#         bx = x / self._out_w
#         by = y / self._out_h
#         return [
#             {
#                 "trackId":     self._track_id,
#                 "typeId":      self._type_id,
#                 "boundingBox": {
#                     "x":      round(bx, 6),
#                     "y":      round(by, 6),
#                     "width":  round(self._bw, 6),
#                     "height": round(self._bh, 6),
#                 },
#                 "confidence":  self._confidence,
#                 "attributes":  {"label": f"stream{self._stream_id}"},
#             }
#         ]

#     def _calc_timestamp(self, frame_index: int) -> tuple:
#         dur_us = int(1_000_000 / self._fps)
#         ts_us  = frame_index * dur_us
#         return ts_us, dur_us
