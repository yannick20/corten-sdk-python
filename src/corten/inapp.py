"""Module IN-APP — campagnes de messages in-app (Console) + consommation
data-plane par l'utilisateur final.

Routes Console (JWT développeur + ``?project=``). Le JWT console se
définit via :meth:`AsyncCortenClient.set_console_token`.

Routes data-plane (``/v1/inapp``) : auth utilisateur par défaut, comme
le reste des routes ``/v1``.
"""

from __future__ import annotations

from dataclasses import dataclass
import builtins
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from .errors import CortenError
from .http_transport import HttpTransport

__all__ = ["InAppCampaign", "InAppMessage", "InAppModule"]


@dataclass(slots=True)
class InAppCampaign:
    id: str
    name: str
    trigger: Any
    audience: Any
    content: Any
    frequency_cap: int
    active: bool
    created_at: str
    impressions: int
    clicks: int

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "InAppCampaign":
        return cls(
            id=data["id"],
            name=data["name"],
            trigger=data.get("trigger"),
            audience=data.get("audience"),
            content=data.get("content"),
            frequency_cap=data.get("frequency_cap", 1),
            active=data["active"],
            created_at=data["created_at"],
            impressions=data.get("impressions", 0),
            clicks=data.get("clicks", 0),
        )


@dataclass(slots=True)
class InAppMessage:
    id: str
    name: str
    trigger: Any
    content: Any

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "InAppMessage":
        return cls(
            id=data["id"],
            name=data["name"],
            trigger=data.get("trigger"),
            content=data.get("content"),
        )


class InAppModule:
    """CRUD Console des campagnes in-app + lecture data-plane des messages."""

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

    async def list(self, project_id: str) -> builtins.list[InAppCampaign]:
        data = await self._http.request_json(
            "GET",
            f"/console/inapp?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return [InAppCampaign.from_dict(item) for item in data]

    async def create(
        self,
        project_id: str,
        *,
        name: str,
        trigger: dict[str, Any],
        audience: dict[str, Any],
        content: dict[str, Any],
        frequency_cap: int = 1,
    ) -> InAppCampaign:
        data = await self._http.request_json(
            "POST",
            f"/console/inapp?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
            json={
                "name": name,
                "trigger": trigger,
                "audience": audience,
                "content": content,
                "frequency_cap": frequency_cap,
            },
        )
        return InAppCampaign.from_dict(data)

    async def delete(self, project_id: str, campaign_id: str) -> None:
        await self._http.request_json(
            "DELETE",
            f"/console/inapp/{quote(campaign_id, safe='')}?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )

    async def toggle(self, project_id: str, campaign_id: str, *, active: bool) -> None:
        await self._http.request_json(
            "POST",
            f"/console/inapp/{quote(campaign_id, safe='')}/toggle",
            auth="none",
            headers=self._console_headers(),
            json={"project": project_id, "active": active},
        )

    async def messages(self) -> builtins.list[InAppMessage]:
        """Messages in-app éligibles pour l'utilisateur courant (auth par défaut)."""
        data = await self._http.request_json("GET", "/v1/inapp")
        return [InAppMessage.from_dict(item) for item in data]

    async def track(self, campaign_id: str) -> None:
        """Track une impression/click de campagne (auth par défaut)."""
        await self._http.request_json(
            "POST",
            "/v1/inapp/track",
            json={"campaign_id": campaign_id},
        )
