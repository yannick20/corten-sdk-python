"""Module WEBHOOKS sortants — POST signés HMAC-SHA256 vers votre
infrastructure à chaque événement data.

Routes Console (JWT développeur + ``?project=``). Le JWT console se
définit via :meth:`AsyncCortenClient.set_console_token`.

Vérification côté récepteur : ``X-Corten-Signature: t=<unix>,v1=HMAC-SHA256(secret, "<t>.<body>")``
— comparer en constant-time et rejeter un timestamp > 5 min (anti-replay).
"""

from __future__ import annotations

from dataclasses import dataclass
import builtins
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from .errors import CortenError
from .http_transport import HttpTransport

__all__ = ["WebhookEndpoint", "WebhookDelivery", "WebhookSecret", "WebhooksModule"]


@dataclass(slots=True)
class WebhookEndpoint:
    id: str
    url: str
    events: builtins.list[str]
    active: bool
    created_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WebhookEndpoint":
        return cls(
            id=data["id"],
            url=data["url"],
            events=data.get("events", []),
            active=data["active"],
            created_at=data["created_at"],
        )


@dataclass(slots=True)
class WebhookDelivery:
    id: str
    event: str
    status: str
    attempts: int
    last_status_code: int | None
    last_error: str | None
    created_at: str
    delivered_at: str | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WebhookDelivery":
        return cls(
            id=data["id"],
            event=data["event"],
            status=data["status"],
            attempts=data["attempts"],
            last_status_code=data.get("last_status_code"),
            last_error=data.get("last_error"),
            created_at=data["created_at"],
            delivered_at=data.get("delivered_at"),
        )


@dataclass(slots=True)
class WebhookSecret:
    """Secret HMAC — retourné UNE fois (création/rotation), stocké chiffré."""

    id: str
    secret: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "WebhookSecret":
        return cls(id=data["id"], secret=data["secret"])


class WebhooksModule:
    """CRUD Console des endpoints webhook + historique des livraisons."""

    def __init__(self, http: HttpTransport, console_token_getter: Callable[[], str | None]) -> None:
        self._http = http
        self._console_token = console_token_getter

    def _console_headers(self) -> dict[str, str]:
        token = self._console_token()
        if not token:
            raise CortenError(
                401,
                "unauthorized",
                "Console JWT required — call client.set_console_token() after console login",
            )
        return {"Authorization": f"Bearer {token}"}

    async def list(self, project_id: str) -> builtins.list[WebhookEndpoint]:
        data = await self._http.request_json(
            "GET",
            f"/console/webhooks?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return [WebhookEndpoint.from_dict(item) for item in data]

    async def create(
        self,
        project_id: str,
        *,
        url: str,
        events: builtins.list[str],
    ) -> WebhookSecret:
        """Crée un endpoint — le secret est retourné UNE seule fois."""
        data = await self._http.request_json(
            "POST",
            f"/console/webhooks?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
            json={"url": url, "events": events},
        )
        return WebhookSecret.from_dict(data)

    async def delete(self, project_id: str, endpoint_id: str) -> None:
        await self._http.request_json(
            "DELETE",
            f"/console/webhooks/{quote(endpoint_id, safe='')}?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )

    async def deliveries(self, project_id: str, endpoint_id: str) -> builtins.list[WebhookDelivery]:
        data = await self._http.request_json(
            "GET",
            f"/console/webhooks/{quote(endpoint_id, safe='')}/deliveries?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return [WebhookDelivery.from_dict(item) for item in data]

    async def rotate_secret(self, project_id: str, endpoint_id: str) -> WebhookSecret:
        """Rotation du secret — le nouveau est retourné UNE seule fois."""
        data = await self._http.request_json(
            "POST",
            f"/console/webhooks/{quote(endpoint_id, safe='')}/rotate?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return WebhookSecret.from_dict(data)
