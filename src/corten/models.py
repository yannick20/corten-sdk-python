"""Typed DTO models aligned 1:1 with corten-backend /v1."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Literal

WhereOp = Literal["==", "in", "<", "<=", ">", ">=", "contains"]
SortDirection = Literal["asc", "desc"]
AuthChangeEvent = Literal["SIGNED_IN", "TOKEN_REFRESHED", "SIGNED_OUT"]
PushPlatform = Literal["ios", "android", "web"]


@dataclass(frozen=True)
class DeviceMetadata:
    device_name: str | None = None
    platform: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if self.device_name is not None:
            out["device_name"] = self.device_name
        if self.platform is not None:
            out["platform"] = self.platform
        return out


@dataclass(frozen=True)
class TokenPair:
    access_token: str
    refresh_token: str
    expires_in: int
    user_id: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> TokenPair:
        return cls(
            access_token=str(data["access_token"]),
            refresh_token=str(data["refresh_token"]),
            expires_in=int(data["expires_in"]),
            user_id=str(data["user_id"]),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "access_token": self.access_token,
            "refresh_token": self.refresh_token,
            "expires_in": self.expires_in,
            "user_id": self.user_id,
        }


@dataclass(frozen=True)
class SessionInfo:
    id: str
    device_name: str | None
    platform: str | None
    created_at: str
    last_used_at: str | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> SessionInfo:
        return cls(
            id=str(data["id"]),
            device_name=data.get("device_name"),
            platform=data.get("platform"),
            created_at=str(data["created_at"]),
            last_used_at=data.get("last_used_at"),
        )


@dataclass(frozen=True)
class Document:
    id: str
    collection: str
    data: dict[str, Any]
    owner_id: str | None
    created_at: str
    updated_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Document:
        return cls(
            id=str(data["id"]),
            collection=str(data["collection"]),
            data=dict(data["data"]),
            owner_id=data.get("owner_id"),
            created_at=str(data["created_at"]),
            updated_at=str(data["updated_at"]),
        )


@dataclass(frozen=True)
class WhereFilter:
    field: str
    op: WhereOp
    value: Any


@dataclass(frozen=True)
class RealtimeEvent:
    collection: str
    op: str
    doc: dict[str, Any]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RealtimeEvent:
        return cls(
            collection=str(data["collection"]),
            op=str(data["op"]),
            doc=dict(data["doc"]),
        )


@dataclass(frozen=True)
class PresenceEvent:
    user_id: str
    online: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PresenceEvent:
        return cls(
            user_id=str(data["user_id"]),
            online=bool(data["online"]),
        )


@dataclass(frozen=True)
class Conversation:
    id: str
    participants: list[str]
    created_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Conversation:
        return cls(
            id=str(data["id"]),
            participants=[str(p) for p in data["participants"]],
            created_at=str(data["created_at"]),
        )


@dataclass(frozen=True)
class ChatMessage:
    id: str
    conversation_id: str
    sender_id: str
    data: dict[str, Any]
    created_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ChatMessage:
        return cls(
            id=str(data["id"]),
            conversation_id=str(data["conversation_id"]),
            sender_id=str(data["sender_id"]),
            data=dict(data["data"]),
            created_at=str(data["created_at"]),
        )


@dataclass(frozen=True)
class MessageReceipt:
    message_id: str
    user_id: str
    delivered_at: str | None
    read_at: str | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> MessageReceipt:
        return cls(
            message_id=str(data["message_id"]),
            user_id=str(data["user_id"]),
            delivered_at=data.get("delivered_at"),
            read_at=data.get("read_at"),
        )


@dataclass(frozen=True)
class ReceiptEvent:
    user_id: str
    marked: int
    read_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ReceiptEvent:
        return cls(
            user_id=str(data["user_id"]),
            marked=int(data["marked"]),
            read_at=str(data["read_at"]),
        )


@dataclass(frozen=True)
class PresenceEntry:
    user_id: str
    online: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PresenceEntry:
        return cls(
            user_id=str(data["user_id"]),
            online=bool(data["online"]),
        )


@dataclass(frozen=True)
class RegisterDeviceRequest:
    platform: PushPlatform
    token: str | None = None
    endpoint: str | None = None
    keys: dict[str, str] | None = None
    app_id: str | None = None

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"platform": self.platform}
        if self.token is not None:
            out["token"] = self.token
        if self.endpoint is not None:
            out["endpoint"] = self.endpoint
        if self.keys is not None:
            out["keys"] = self.keys
        if self.app_id is not None:
            out["app_id"] = self.app_id
        return out


@dataclass(frozen=True)
class SendPushRequest:
    user_ids: list[str]
    title: str
    body: str
    data: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "user_ids": self.user_ids,
            "title": self.title,
            "body": self.body,
            "data": self.data,
        }


@dataclass(frozen=True)
class UploadResult:
    file_id: str
    name: str
    size_bytes: int
    signed_url: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> UploadResult:
        return cls(
            file_id=str(data["file_id"]),
            name=str(data["name"]),
            size_bytes=int(data["size_bytes"]),
            signed_url=str(data["signed_url"]),
        )
