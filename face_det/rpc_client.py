"""Minimal JSON-RPC 2.0 client over a single WebSocket connection.

Mirrors the role of stub_analytics_api_integration/json_rpc_client.js: send
notifications and requests, dispatch inbound requests/notifications to
registered handlers, correlate responses to outstanding requests.
"""

import asyncio
import itertools
import json
import logging
import ssl
from typing import Any, Awaitable, Callable

import websockets

log = logging.getLogger(__name__)

Handler = Callable[[dict], Awaitable[Any] | Any]


class RpcClient:
    def __init__(self) -> None:
        self._ws: websockets.WebSocketClientProtocol | None = None
        self._next_id = itertools.count(1)
        self._pending: dict[int, asyncio.Future] = {}
        self._handlers: dict[str, Handler] = {}
        self._send_lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def connect(self, url: str, bearer_token: str | None = None) -> None:
        ssl_ctx = ssl._create_unverified_context()
        kwargs: dict = dict(
            ssl=ssl_ctx,
            max_size=10 * 1024 * 1024,
            ping_interval=20,
            ping_timeout=20,
        )
        if bearer_token:
            # websockets >= 12 uses `additional_headers`; older uses `extra_headers`.
            kwargs["additional_headers"] = [("Authorization", f"Bearer {bearer_token}")]
        self._ws = await websockets.connect(url, **kwargs)
        log.info("RPC connected: %s", url)

    async def close(self) -> None:
        if self._ws is not None:
            await self._ws.close()
            self._ws = None

    # ------------------------------------------------------------------
    # Outbound
    # ------------------------------------------------------------------

    def on(self, method: str, handler: Handler) -> None:
        """Register a handler for inbound requests/notifications by method."""
        self._handlers[method] = handler

    async def notify(self, method: str, params: dict) -> None:
        await self._send({
            "jsonrpc": "2.0",
            "method":  method,
            "params":  params,
        })

    async def request(self, method: str, params: dict, timeout: float = 10.0) -> Any:
        rid = next(self._next_id)
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[rid] = fut
        try:
            await self._send({
                "jsonrpc": "2.0",
                "id":      rid,
                "method":  method,
                "params":  params,
            })
            return await asyncio.wait_for(fut, timeout)
        finally:
            self._pending.pop(rid, None)

    async def _send(self, msg: dict) -> None:
        assert self._ws is not None, "connect() first"
        async with self._send_lock:
            await self._ws.send(json.dumps(msg))
        log.debug("→ %s", msg.get("method") or f"reply id={msg.get('id')}")

    # ------------------------------------------------------------------
    # Inbound dispatch
    # ------------------------------------------------------------------

    async def run(self) -> None:
        """Read loop. Resolves pending futures and dispatches inbound to
        registered handlers. Returns when the WebSocket closes."""
        assert self._ws is not None, "connect() first"
        try:
            async for raw in self._ws:
                try:
                    msg = json.loads(raw)
                except Exception:
                    log.warning("non-JSON frame: %r", raw[:200])
                    continue
                await self._dispatch(msg)
        except websockets.ConnectionClosed as e:
            log.info("RPC closed: %s", e)

    async def _dispatch(self, msg: dict) -> None:
        # Response to one of our requests
        if "id" in msg and ("result" in msg or "error" in msg):
            fut = self._pending.get(msg["id"])
            if fut and not fut.done():
                if "error" in msg:
                    fut.set_exception(RuntimeError(msg["error"]))
                else:
                    fut.set_result(msg.get("result"))
            return

        method = msg.get("method")
        if not method:
            log.warning("frame without method or id: %r", msg)
            return

        handler = self._handlers.get(method)
        if handler is None:
            # No handler — if it's a request (has id) reply method-not-found.
            if "id" in msg:
                await self._send({
                    "jsonrpc": "2.0",
                    "id":      msg["id"],
                    "error":   {"code": -32601, "message": f"no handler for {method}"},
                })
            else:
                log.debug("ignoring inbound notification: %s", method)
            return

        try:
            result = handler(msg.get("params") or {})
            if asyncio.iscoroutine(result):
                result = await result
        except Exception as e:
            log.exception("handler %s raised", method)
            if "id" in msg:
                await self._send({
                    "jsonrpc": "2.0",
                    "id":      msg["id"],
                    "error":   {"code": -32000, "message": str(e)},
                })
            return

        if "id" in msg:
            await self._send({
                "jsonrpc": "2.0",
                "id":      msg["id"],
                "result":  result if result is not None else {},
            })
