"""Module CRON JOBS & SCHEDULED TASKS (Community + Cloud).

Routes Console (JWT développeur + ``?project=``) et data-plane
(``/v1/cron``, api_key serveur uniquement). Le JWT console se définit
via :meth:`AsyncCortenClient.set_console_token`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import builtins
from collections.abc import Callable
from typing import Any
from urllib.parse import quote

from .errors import CortenError
from .http_transport import HttpTransport

__all__ = ["CronJob", "CronRun", "CronModule"]


@dataclass(slots=True)
class CronJob:
    id: str
    name: str
    schedule: str
    target_type: str
    target_url: str | None
    target_function: str | None
    http_method: str
    has_headers: bool
    payload: Any
    timeout_ms: int
    max_retries: int
    enabled: bool
    next_run_at: str
    last_run_at: str | None
    last_status: str | None
    created_at: str
    updated_at: str

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CronJob":
        return cls(
            id=data["id"],
            name=data["name"],
            schedule=data["schedule"],
            target_type=data["target_type"],
            target_url=data.get("target_url"),
            target_function=data.get("target_function"),
            http_method=data["http_method"],
            has_headers=data["has_headers"],
            payload=data.get("payload"),
            timeout_ms=data["timeout_ms"],
            max_retries=data["max_retries"],
            enabled=data["enabled"],
            next_run_at=data["next_run_at"],
            last_run_at=data.get("last_run_at"),
            last_status=data.get("last_status"),
            created_at=data["created_at"],
            updated_at=data["updated_at"],
        )


@dataclass(slots=True)
class CronRun:
    id: str
    job_id: str
    status: str
    attempt: int
    http_status: int | None
    duration_ms: int | None
    response_preview: str | None
    error_message: str | None
    started_at: str
    finished_at: str | None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "CronRun":
        return cls(
            id=data["id"],
            job_id=data["job_id"],
            status=data["status"],
            attempt=data["attempt"],
            http_status=data.get("http_status"),
            duration_ms=data.get("duration_ms"),
            response_preview=data.get("response_preview"),
            error_message=data.get("error_message"),
            started_at=data["started_at"],
            finished_at=data.get("finished_at"),
        )


class CronModule:
    """CRUD Console + déclenchement manuel des cron jobs du projet."""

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

    async def list(self, project_id: str) -> builtins.list[CronJob]:
        data = await self._http.request_json(
            "GET",
            f"/console/cron?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return [CronJob.from_dict(item) for item in data]

    async def create(
        self,
        project_id: str,
        *,
        name: str,
        schedule: str,
        target_type: str = "http",
        target_url: str | None = None,
        target_function: str | None = None,
        http_method: str = "POST",
        headers: dict[str, str] | None = None,
        payload: Any = None,
        timeout_ms: int = 10_000,
        max_retries: int = 3,
        enabled: bool = True,
    ) -> CronJob:
        body: dict[str, Any] = {
            "name": name,
            "schedule": schedule,
            "target_type": target_type,
            "http_method": http_method,
            "timeout_ms": timeout_ms,
            "max_retries": max_retries,
            "enabled": enabled,
        }
        if target_url is not None:
            body["target_url"] = target_url
        if target_function is not None:
            body["target_function"] = target_function
        if headers:
            body["headers"] = headers
        if payload is not None:
            body["payload"] = payload
        data = await self._http.request_json(
            "POST",
            f"/console/cron?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
            json=body,
        )
        return CronJob.from_dict(data)

    async def update(
        self,
        project_id: str,
        job_id: str,
        *,
        schedule: str | None = None,
        target_type: str | None = None,
        target_url: str | None = None,
        target_function: str | None = None,
        http_method: str | None = None,
        headers: dict[str, str] | None = None,
        payload: Any = None,
        timeout_ms: int | None = None,
        max_retries: int | None = None,
        enabled: bool | None = None,
    ) -> CronJob:
        body: dict[str, Any] = {}
        if schedule is not None:
            body["schedule"] = schedule
        if target_type is not None:
            body["target_type"] = target_type
        if target_url is not None:
            body["target_url"] = target_url
        if target_function is not None:
            body["target_function"] = target_function
        if http_method is not None:
            body["http_method"] = http_method
        if headers is not None:
            body["headers"] = headers
        if payload is not None:
            body["payload"] = payload
        if timeout_ms is not None:
            body["timeout_ms"] = timeout_ms
        if max_retries is not None:
            body["max_retries"] = max_retries
        if enabled is not None:
            body["enabled"] = enabled
        data = await self._http.request_json(
            "PUT",
            f"/console/cron/{quote(job_id, safe='')}?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
            json=body,
        )
        return CronJob.from_dict(data)

    async def delete(self, project_id: str, job_id: str) -> None:
        await self._http.request_json(
            "DELETE",
            f"/console/cron/{quote(job_id, safe='')}?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )

    async def trigger(self, project_id: str, job_id: str) -> CronRun:
        data = await self._http.request_json(
            "POST",
            f"/console/cron/{quote(job_id, safe='')}/trigger?project={quote(project_id, safe='')}",
            auth="none",
            headers=self._console_headers(),
        )
        return CronRun.from_dict(data)

    async def runs(self, project_id: str, job_id: str, limit: int = 20) -> builtins.list[CronRun]:
        data = await self._http.request_json(
            "GET",
            f"/console/cron/{quote(job_id, safe='')}/runs"
            f"?project={quote(project_id, safe='')}&limit={limit}",
            auth="none",
            headers=self._console_headers(),
        )
        return [CronRun.from_dict(item) for item in data]

    # --- Data-plane (api_key serveur) ------------------------------------

    async def list_server(self) -> builtins.list[CronJob]:
        data = await self._http.request_json("GET", "/v1/cron", auth="api_key")
        return [CronJob.from_dict(item) for item in data]

    async def trigger_server(self, name: str) -> CronRun:
        data = await self._http.request_json(
            "POST",
            f"/v1/cron/{quote(name, safe='')}/trigger",
            auth="api_key",
        )
        return CronRun.from_dict(data)
