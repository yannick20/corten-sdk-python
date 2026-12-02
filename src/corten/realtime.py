"""Multiplexed WebSocket realtime module with exponential backoff and auto re-subscribe."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from typing import Any, Literal, Protocol
from urllib.parse import quote

import websockets

from .http_transport import AuthCredentialsProvider
from .models import PresenceEvent, RealtimeEvent

RealtimeStatus = Literal["disconnected", "connecting", "connected"]


class WebSocketConnectionLike(Protocol):
    async def send(self, data: str) -> None: ...
    async def close(self) -> None: ...
    def __aiter__(self) -> AsyncIterator[str | bytes]: ...


WebSocketConnector = Callable[[str], Awaitable[WebSocketConnectionLike]]


async def _default_ws_connect(url: str) -> WebSocketConnectionLike:
    conn: Any = await websockets.connect(url)
    return conn  # type: ignore[no-any-return]


class RealtimeModule:
    def __init__(
        self,
        base_url: str,
        auth: AuthCredentialsProvider,
        *,
        ws_connect: WebSocketConnector | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._auth = auth
        self._ws_connect: WebSocketConnector = ws_connect or _default_ws_connect

        self._ws: WebSocketConnectionLike | None = None
        self._runner_task: asyncio.Task[None] | None = None
        self._connected_event = asyncio.Event()
        self._status: RealtimeStatus = "disconnected"
        self._manually_closed = False

        self._channel_queues: dict[str, set[asyncio.Queue[RealtimeEvent]]] = {}
        self._presence_queues: set[asyncio.Queue[PresenceEvent]] = set()

    @property
    def status(self) -> RealtimeStatus:
        return self._status

    def _build_ws_url(self, token: str) -> str:
        if self._base_url.startswith("https://"):
            ws_base = "wss://" + self._base_url[len("https://") :]
        elif self._base_url.startswith("http://"):
            ws_base = "ws://" + self._base_url[len("http://") :]
        else:
            ws_base = self._base_url
        return f"{ws_base}/v1/realtime?token={quote(token, safe='')}"

    def _has_active_listeners(self) -> bool:
        return bool(self._channel_queues) or bool(self._presence_queues)

    def _ensure_runner(self) -> None:
        if self._runner_task is not None and not self._runner_task.done():
            return
        self._manually_closed = False
        self._runner_task = asyncio.create_task(self._run_loop())

    async def wait_connected(self, timeout: float = 5.0) -> None:
        """Waits until the underlying WebSocket handshake completes."""
        self._ensure_runner()
        await asyncio.wait_for(self._connected_event.wait(), timeout=timeout)

    async def _send_raw(self, payload: dict[str, Any]) -> None:
        ws = self._ws
        if ws is not None and self._status == "connected":
            with suppress(Exception):
                await ws.send(json.dumps(payload))

    async def _run_loop(self) -> None:
        attempt = 0
        while not self._manually_closed and self._has_active_listeners():
            token = self._auth.access_token or self._auth.api_key
            if not token:
                self._status = "disconnected"
                return

            self._status = "connecting"
            self._connected_event.clear()

            try:
                ws = await self._ws_connect(self._build_ws_url(token))
                self._ws = ws
                self._status = "connected"
                attempt = 0

                for collection in list(self._channel_queues.keys()):
                    await self._send_raw({"type": "subscribe", "collection": collection})

                self._connected_event.set()

                async for raw in ws:
                    text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
                    try:
                        msg = json.loads(text)
                    except Exception:
                        continue
                    if not isinstance(msg, dict):
                        continue
                    self._dispatch(msg)
            except asyncio.CancelledError:
                break
            except Exception:
                pass
            finally:
                ws_to_close = self._ws
                self._ws = None
                self._status = "disconnected"
                self._connected_event.clear()
                if ws_to_close is not None:
                    with suppress(Exception):
                        await ws_to_close.close()

            if self._manually_closed or not self._has_active_listeners():
                break

            delay = min(2**attempt, 30)
            attempt += 1
            await asyncio.sleep(delay)
            if self._auth.can_auto_refresh:
                await self._auth.refresh_tokens()

    def _dispatch(self, msg: dict[str, Any]) -> None:
        msg_type = msg.get("type")
        if msg_type == "event":
            event = RealtimeEvent.from_dict(msg)
            queues = self._channel_queues.get(event.collection)
            if not queues:
                return
            for q in list(queues):
                q.put_nowait(event)
        elif msg_type == "presence":
            presence = PresenceEvent.from_dict(msg)
            for pq in list(self._presence_queues):
                pq.put_nowait(presence)

    async def subscribe(self, collection: str) -> AsyncIterator[RealtimeEvent]:
        """Async generator yielding real-time events for a collection or `conv:{id}`."""
        queue: asyncio.Queue[RealtimeEvent] = asyncio.Queue()
        is_first = collection not in self._channel_queues
        self._channel_queues.setdefault(collection, set()).add(queue)

        self._ensure_runner()
        if is_first and self._status == "connected":
            await self._send_raw({"type": "subscribe", "collection": collection})

        try:
            while True:
                yield await queue.get()
        finally:
            subs = self._channel_queues.get(collection)
            if subs is not None:
                subs.discard(queue)
                if not subs:
                    del self._channel_queues[collection]
                    await self._send_raw({"type": "unsubscribe", "collection": collection})
            if not self._has_active_listeners():
                await self.disconnect()

    async def presence(self) -> AsyncIterator[PresenceEvent]:
        """Async generator yielding online/offline presence events for the project."""
        queue: asyncio.Queue[PresenceEvent] = asyncio.Queue()
        self._presence_queues.add(queue)
        self._ensure_runner()

        try:
            while True:
                yield await queue.get()
        finally:
            self._presence_queues.discard(queue)
            if not self._has_active_listeners():
                await self.disconnect()

    async def disconnect(self) -> None:
        self._manually_closed = True
        ws = self._ws
        self._ws = None
        if ws is not None:
            with suppress(Exception):
                await ws.close()
        task = self._runner_task
        self._runner_task = None
        if task is not None and not task.done():
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        self._status = "disconnected"
        self._connected_event.clear()
