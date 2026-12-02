"""Messaging module: conversations, messages, read receipts and presence."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any
from urllib.parse import quote

from .http_transport import HttpTransport
from .models import (
    ChatMessage,
    Conversation,
    MessageReceipt,
    PresenceEntry,
    PresenceEvent,
    ReceiptEvent,
)
from .realtime import RealtimeModule


class MessagingModule:
    def __init__(self, http: HttpTransport, realtime: RealtimeModule) -> None:
        self._http = http
        self._realtime = realtime

    async def create_conversation(self, participants: list[str]) -> Conversation:
        res = await self._http.request_json(
            "POST",
            "/v1/conversations",
            auth="user",
            json={"participants": participants},
        )
        return Conversation.from_dict(res)

    async def list_conversations(self) -> list[Conversation]:
        res = await self._http.request_json("GET", "/v1/conversations", auth="user")
        return [Conversation.from_dict(item) for item in res]

    async def send_message(
        self, conversation_id: str, data: dict[str, Any]
    ) -> ChatMessage:
        res = await self._http.request_json(
            "POST",
            f"/v1/conversations/{quote(conversation_id, safe='')}/messages",
            auth="user",
            json={"data": data},
        )
        return ChatMessage.from_dict(res)

    async def list_messages(
        self,
        conversation_id: str,
        *,
        limit: int | None = None,
        before: str | None = None,
    ) -> list[ChatMessage]:
        parts: list[str] = []
        if limit is not None:
            parts.append(f"limit={limit}")
        if before is not None:
            parts.append(f"before={quote(before, safe=':')}")
        qs = f"?{'&'.join(parts)}" if parts else ""
        res = await self._http.request_json(
            "GET",
            f"/v1/conversations/{quote(conversation_id, safe='')}/messages{qs}",
            auth="user",
        )
        return [ChatMessage.from_dict(item) for item in res]

    async def mark_read(self, conversation_id: str) -> None:
        await self._http.request_json(
            "POST",
            f"/v1/conversations/{quote(conversation_id, safe='')}/read",
            auth="user",
        )

    async def list_receipts(self, conversation_id: str) -> list[MessageReceipt]:
        res = await self._http.request_json(
            "GET",
            f"/v1/conversations/{quote(conversation_id, safe='')}/receipts",
            auth="user",
        )
        return [MessageReceipt.from_dict(item) for item in res]

    async def presence(self, user_ids: list[str]) -> list[PresenceEntry]:
        joined = ",".join(quote(uid, safe="") for uid in user_ids)
        res = await self._http.request_json("GET", f"/v1/presence?user_ids={joined}")
        return [PresenceEntry.from_dict(item) for item in res]

    async def conversation_messages(
        self, conversation_id: str
    ) -> AsyncIterator[ChatMessage]:
        async for ev in self._realtime.subscribe(f"conv:{conversation_id}"):
            if ev.op == "message":
                yield ChatMessage.from_dict(ev.doc)

    async def conversation_receipts(
        self, conversation_id: str
    ) -> AsyncIterator[ReceiptEvent]:
        async for ev in self._realtime.subscribe(f"conv:{conversation_id}"):
            if ev.op == "receipt":
                yield ReceiptEvent.from_dict(ev.doc)

    def presence_stream(self) -> AsyncIterator[PresenceEvent]:
        return self._realtime.presence()
