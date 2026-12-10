"""Official Python / FastAPI async SDK for Corten — real-time BaaS forged in Rust."""

from __future__ import annotations

from types import TracebackType

import httpx

from .auth import AuthListener, AuthModule
from .cron import CronJob, CronModule, CronRun
from .webhooks import WebhookDelivery, WebhookEndpoint, WebhookSecret, WebhooksModule
from .data import CollectionQuery, CollectionRef, DataModule, build_docs_query_string
from .errors import CortenError
from .functions import EdgeFunction, FunctionsModule, InvokeFunctionResult
from .inapp import InAppCampaign, InAppMessage, InAppModule
from .http_transport import HttpTransport
from .messaging import MessagingModule
from .models import (
    AuthChangeEvent,
    ChatMessage,
    Conversation,
    DeviceMetadata,
    Document,
    MessageReceipt,
    PresenceEntry,
    PresenceEvent,
    PushPlatform,
    RealtimeEvent,
    ReceiptEvent,
    RegisterDeviceRequest,
    SendPushRequest,
    SessionInfo,
    SortDirection,
    TokenPair,
    UploadResult,
    WhereFilter,
    WhereOp,
)
from .push import PushModule
from .realtime import (
    RealtimeModule,
    RealtimeStatus,
    WebSocketConnectionLike,
    WebSocketConnector,
)
from .storage import StorageModule
from .storage_adapter import MemorySessionStorage, SessionStorage


class AsyncCortenClient:
    """Async Corten client (`async with init(...) as corten:`)."""

    def __init__(
        self,
        *,
        url: str,
        api_key: str | None = None,
        auto_refresh: bool = True,
        timeout: float = 30.0,
        session_storage: SessionStorage | None = None,
        storage_key: str = "corten",
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
        ws_connect: WebSocketConnector | None = None,
    ) -> None:
        if not url.strip():
            raise ValueError("url must not be empty")

        self._http = HttpTransport(
            url,
            timeout=timeout,
            http_client=http_client,
            transport=transport,
        )
        self.auth = AuthModule(
            self._http,
            api_key=api_key,
            auto_refresh=auto_refresh,
            storage=session_storage or MemorySessionStorage(),
            storage_prefix=storage_key,
        )
        self._http.attach_auth(self.auth)

        self.realtime = RealtimeModule(url, self.auth, ws_connect=ws_connect)
        self.db = DataModule(self._http, self.realtime)
        self.messaging = MessagingModule(self._http, self.realtime)
        self.push = PushModule(self._http)
        self.storage = StorageModule(self._http)
        self._console_jwt: str | None = None
        self.cron = CronModule(self._http, lambda: self._console_jwt)
        self.webhooks = WebhooksModule(self._http, lambda: self._console_jwt)
        self.inapp = InAppModule(self._http, lambda: self._console_jwt)
        self.functions = FunctionsModule(self._http, lambda: self._console_jwt)

    def set_console_token(self, token: str | None) -> None:
        """Définit le JWT Console (niveau 1) — requis par ``cron``, ``webhooks`` et ``functions``."""
        self._console_jwt = token

    async def healthz(self) -> str:
        raw = await self._http.request_bytes("/healthz", auth="none")
        return raw.decode("utf-8").strip()

    async def disconnect(self) -> None:
        await self.realtime.disconnect()

    async def aclose(self) -> None:
        await self.realtime.disconnect()
        await self._http.aclose()

    async def __aenter__(self) -> AsyncCortenClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()


def init(
    *,
    url: str,
    api_key: str | None = None,
    auto_refresh: bool = True,
    timeout: float = 30.0,
    session_storage: SessionStorage | None = None,
    storage_key: str = "corten",
    http_client: httpx.AsyncClient | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
    ws_connect: WebSocketConnector | None = None,
) -> AsyncCortenClient:
    """Convenience factory matching Corten's cross-SDK API."""
    return AsyncCortenClient(
        url=url,
        api_key=api_key,
        auto_refresh=auto_refresh,
        timeout=timeout,
        session_storage=session_storage,
        storage_key=storage_key,
        http_client=http_client,
        transport=transport,
        ws_connect=ws_connect,
    )


__all__ = [
    "AsyncCortenClient",
    "AuthChangeEvent",
    "AuthListener",
    "AuthModule",
    "ChatMessage",
    "CollectionQuery",
    "CollectionRef",
    "Conversation",
    "CortenError",
    "DataModule",
    "DeviceMetadata",
    "Document",
    "InAppCampaign",
    "InAppMessage",
    "InAppModule",
    "MemorySessionStorage",
    "MessageReceipt",
    "MessagingModule",
    "PresenceEntry",
    "PresenceEvent",
    "PushModule",
    "PushPlatform",
    "RealtimeEvent",
    "RealtimeModule",
    "RealtimeStatus",
    "ReceiptEvent",
    "RegisterDeviceRequest",
    "SendPushRequest",
    "SessionInfo",
    "SessionStorage",
    "SortDirection",
    "StorageModule",
    "TokenPair",
    "UploadResult",
    "WebSocketConnectionLike",
    "WebSocketConnector",
    "WhereFilter",
    "WhereOp",
    "build_docs_query_string",
    "init",
]
