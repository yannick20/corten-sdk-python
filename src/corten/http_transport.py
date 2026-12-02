"""Async HTTP transport powered by httpx with transparent 401 auto-refresh."""

from __future__ import annotations

from typing import Any, Literal, Protocol

import httpx

from .errors import CortenError

AuthMode = Literal["auto", "user", "api_key", "none"]


class AuthCredentialsProvider(Protocol):
    @property
    def access_token(self) -> str | None: ...

    @property
    def api_key(self) -> str | None: ...

    @property
    def can_auto_refresh(self) -> bool: ...

    async def refresh_tokens(self) -> bool: ...


class HttpTransport:
    def __init__(
        self,
        base_url: str,
        *,
        timeout: float = 30.0,
        http_client: httpx.AsyncClient | None = None,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            base_url=self.base_url,
            timeout=timeout,
            transport=transport,
        )
        self._auth: AuthCredentialsProvider | None = None

    def attach_auth(self, provider: AuthCredentialsProvider) -> None:
        self._auth = provider

    def _resolve_bearer(self, mode: AuthMode) -> str | None:
        assert self._auth is not None
        if mode == "none":
            return None
        if mode == "api_key":
            key = self._auth.api_key
            if not key:
                raise CortenError(401, "missing_api_key", "api_key is required for this operation")
            return key
        if mode == "user":
            token = self._auth.access_token
            if not token:
                raise CortenError(
                    401, "unauthorized", "User session required — call auth.login() first"
                )
            return token
        return self._auth.access_token or self._auth.api_key

    def _should_refresh(self, status: int, mode: AuthMode, is_retry: bool) -> bool:
        assert self._auth is not None
        return (
            status == 401
            and not is_retry
            and mode in ("auto", "user")
            and self._auth.access_token is not None
            and self._auth.can_auto_refresh
        )

    async def request_json(
        self,
        method: str,
        path: str,
        *,
        json: Any = None,
        auth: AuthMode = "auto",
        headers: dict[str, str] | None = None,
        is_retry: bool = False,
    ) -> Any:
        req_headers = dict(headers or {})
        bearer = self._resolve_bearer(auth)
        if bearer is not None:
            req_headers["Authorization"] = f"Bearer {bearer}"

        response = await self._client.request(
            method,
            f"{self.base_url}{path}",
            json=json,
            headers=req_headers,
        )

        if self._should_refresh(response.status_code, auth, is_retry):
            assert self._auth is not None
            if await self._auth.refresh_tokens():
                return await self.request_json(
                    method,
                    path,
                    json=json,
                    auth=auth,
                    headers=headers,
                    is_retry=True,
                )

        if response.status_code < 200 or response.status_code >= 300:
            raise CortenError.from_response(response)

        if response.status_code in (202, 204) or not response.content:
            return None

        parsed = response.json()
        if isinstance(parsed, dict) and "data" in parsed:
            return parsed["data"]
        return parsed

    async def request_bytes(
        self,
        path: str,
        *,
        auth: AuthMode = "auto",
        is_retry: bool = False,
    ) -> bytes:
        req_headers: dict[str, str] = {}
        bearer = self._resolve_bearer(auth)
        if bearer is not None:
            req_headers["Authorization"] = f"Bearer {bearer}"

        response = await self._client.get(f"{self.base_url}{path}", headers=req_headers)

        if self._should_refresh(response.status_code, auth, is_retry):
            assert self._auth is not None
            if await self._auth.refresh_tokens():
                return await self.request_bytes(path, auth=auth, is_retry=True)

        if response.status_code < 200 or response.status_code >= 300:
            raise CortenError.from_response(response)
        return response.content

    async def upload_multipart(
        self,
        path: str,
        *,
        data: bytes,
        filename: str,
        mime_type: str,
        auth: AuthMode = "auto",
        is_retry: bool = False,
    ) -> dict[str, Any]:
        req_headers: dict[str, str] = {}
        bearer = self._resolve_bearer(auth)
        if bearer is not None:
            req_headers["Authorization"] = f"Bearer {bearer}"

        response = await self._client.post(
            f"{self.base_url}{path}",
            headers=req_headers,
            files={"file": (filename, data, mime_type)},
        )

        if self._should_refresh(response.status_code, auth, is_retry):
            assert self._auth is not None
            if await self._auth.refresh_tokens():
                return await self.upload_multipart(
                    path,
                    data=data,
                    filename=filename,
                    mime_type=mime_type,
                    auth=auth,
                    is_retry=True,
                )

        if response.status_code < 200 or response.status_code >= 300:
            raise CortenError.from_response(response)

        parsed = response.json()
        return dict(parsed["data"])

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()
