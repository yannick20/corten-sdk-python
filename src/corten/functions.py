"""Module EDGE FUNCTIONS (Cloud / Enterprise uniquement).

Fonctions JavaScript exécutées dans une sandbox Boa embarquée dans
corten-server : isolation par invocation, timeout strict, secrets
chiffrés AES-256-GCM par projet exposés via ``ctx.env``. Routes
absentes du binaire Community (404 en self-hosted).
"""

from __future__ import annotations

from dataclasses import dataclass
import builtins
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from .errors import CortenError
from .http_transport import HttpTransport

__all__ = ["EdgeFunction", "InvokeFunctionResult", "FunctionsModule"]


@dataclass(slots=True)
class EdgeFunction:
    id: str
    name: str
    version: int
    verify_jwt: bool
    timeout_ms: int
    secret_keys: list[str]
    enabled: bool
    created_at: str
    updated_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "EdgeFunction":
        return cls(
            id=data["id"],
            name=data["name"],
            version=data["version"],
            verify_jwt=data["verify_jwt"],
            timeout_ms=data["timeout_ms"],
            secret_keys=list(data.get("secret_keys", [])),
            enabled=data["enabled"],
            created_at=data["created_at"],
            updated_at=data["updated_at"],
        )


@dataclass(slots=True)
class InvokeFunctionResult:
    status: int
    body: Any
    duration_ms: int
    logs: list[str]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "InvokeFunctionResult":
        return cls(
            status=data["status"],
            body=data.get("body"),
            duration_ms=data["duration_ms"],
            logs=list(data.get("logs", [])),
        )


class FunctionsModule:
    """Déploiement, secrets, logs et invocation des Edge Functions."""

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

    async def list(self, project_id: str) -> builtins.list[EdgeFunction]:
        data = await self._http.request_json(
            "GET",
            f"/console/functions?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return [EdgeFunction.from_dict(item) for item in data]

    async def deploy(
        self,
        project_id: str,
        name: str,
        *,
        code: str,
        verify_jwt: bool = True,
        timeout_ms: int = 5_000,
        enabled: bool = True,
    ) -> EdgeFunction:
        data = await self._http.request_json(
            "PUT",
            f"/console/functions/{quote(name, safe='')}?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
            json={
                "code": code,
                "verify_jwt": verify_jwt,
                "timeout_ms": timeout_ms,
                "enabled": enabled,
            },
        )
        return EdgeFunction.from_dict(data)

    async def delete(self, project_id: str, name: str) -> None:
        await self._http.request_json(
            "DELETE",
            f"/console/functions/{quote(name, safe='')}?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )

    async def set_secrets(
        self, project_id: str, name: str, secrets: dict[str, str]
    ) -> None:
        await self._http.request_json(
            "PUT",
            f"/console/functions/{quote(name, safe='')}/secrets"
            f"?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
            json={"secrets": secrets},
        )

    async def logs(self, project_id: str, name: str, limit: int = 50) -> builtins.list[InvokeFunctionResult]:
        data = await self._http.request_json(
            "GET",
            f"/console/functions/{quote(name, safe='')}/logs"
            f"?project={quote(project_id, safe='')}&limit={limit}",
            auth="none",
            headers=self._console_headers(),
        )
        return [InvokeFunctionResult.from_dict(item) for item in data]

    async def invoke(
        self,
        name: str,
        body: Any = None,
        *,
        query: dict[str, str] | None = None,
    ) -> InvokeFunctionResult:
        path = f"/v1/functions/{quote(name, safe='')}"
        if query:
            from urllib.parse import urlencode

            path = f"{path}?{urlencode(query)}"
        data = await self._http.request_json("POST", path, auth="auto", json=body or {})
        return InvokeFunctionResult.from_dict(data)
