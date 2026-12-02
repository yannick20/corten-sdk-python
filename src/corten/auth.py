"""Authentication module: Argon2id email/password, rotating JWT refresh, sessions & OAuth."""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from contextlib import suppress
from typing import Any
from urllib.parse import quote

from .http_transport import HttpTransport
from .models import AuthChangeEvent, DeviceMetadata, SessionInfo, TokenPair
from .storage_adapter import SessionStorage

AuthListener = Callable[[AuthChangeEvent, TokenPair | None], Any]


class AuthModule:
    def __init__(
        self,
        http: HttpTransport,
        api_key: str | None,
        auto_refresh: bool,
        storage: SessionStorage,
        storage_prefix: str,
    ) -> None:
        self._http = http
        self._api_key = api_key
        self._auto_refresh = auto_refresh
        self._storage = storage
        self._storage_key = f"{storage_prefix}:session"
        self._session: TokenPair | None = None
        self._refresh_lock = asyncio.Lock()
        self._refresh_in_flight: asyncio.Task[bool] | None = None
        self._listeners: set[AuthListener] = set()

    @property
    def current_session(self) -> TokenPair | None:
        return self._session

    @property
    def access_token(self) -> str | None:
        return self._session.access_token if self._session else None

    @property
    def api_key(self) -> str | None:
        return self._api_key

    @property
    def can_auto_refresh(self) -> bool:
        return self._auto_refresh and self._session is not None and bool(self._api_key)

    async def restore_session(self) -> TokenPair | None:
        raw = await self._storage.read(self._storage_key)
        if not raw:
            return None
        try:
            self._session = TokenPair.from_dict(json.loads(raw))
            return self._session
        except Exception:
            await self._storage.delete(self._storage_key)
            return None

    async def _persist(self, pair: TokenPair | None, event: AuthChangeEvent) -> None:
        self._session = pair
        if pair is not None:
            await self._storage.write(self._storage_key, json.dumps(pair.to_dict()))
        else:
            await self._storage.delete(self._storage_key)
        for listener in list(self._listeners):
            with suppress(Exception):
                listener(event, pair)

    async def set_session(self, pair: TokenPair | None) -> None:
        await self._persist(pair, "SIGNED_IN" if pair is not None else "SIGNED_OUT")

    def on_auth_state_change(self, listener: AuthListener) -> Callable[[], None]:
        self._listeners.add(listener)

        def unsubscribe() -> None:
            self._listeners.discard(listener)

        return unsubscribe

    async def refresh_tokens(self, device: DeviceMetadata | None = None) -> bool:
        """Deduplicates concurrent 401 refresh calls so only one rotation runs."""
        if self._session is None or not self._api_key:
            return False

        async with self._refresh_lock:
            if self._refresh_in_flight is not None:
                task = self._refresh_in_flight
            else:
                refresh_token = self._session.refresh_token

                async def _do_refresh() -> bool:
                    try:
                        payload: dict[str, Any] = {"refresh_token": refresh_token}
                        if device is not None:
                            payload.update(device.to_dict())
                        data = await self._http.request_json(
                            "POST",
                            "/v1/auth/refresh",
                            auth="api_key",
                            json=payload,
                        )
                        pair = TokenPair.from_dict(data)
                        await self._persist(pair, "TOKEN_REFRESHED")
                        return True
                    except Exception:
                        await self._persist(None, "SIGNED_OUT")
                        return False
                    finally:
                        self._refresh_in_flight = None

                task = asyncio.create_task(_do_refresh())
                self._refresh_in_flight = task

        return await task

    async def signup(self, email: str, password: str) -> TokenPair:
        data = await self._http.request_json(
            "POST",
            "/v1/auth/signup",
            auth="api_key",
            json={"email": email, "password": password},
        )
        pair = TokenPair.from_dict(data)
        await self._persist(pair, "SIGNED_IN")
        return pair

    async def login(
        self,
        email: str,
        password: str,
        *,
        device: DeviceMetadata | None = None,
    ) -> TokenPair:
        payload: dict[str, Any] = {"email": email, "password": password}
        if device is not None:
            payload.update(device.to_dict())
        data = await self._http.request_json(
            "POST",
            "/v1/auth/login",
            auth="api_key",
            json=payload,
        )
        pair = TokenPair.from_dict(data)
        await self._persist(pair, "SIGNED_IN")
        return pair

    async def refresh(self, *, device: DeviceMetadata | None = None) -> TokenPair:
        if self._session is None:
            raise RuntimeError("No refresh token available")
        payload: dict[str, Any] = {"refresh_token": self._session.refresh_token}
        if device is not None:
            payload.update(device.to_dict())
        data = await self._http.request_json(
            "POST",
            "/v1/auth/refresh",
            auth="api_key",
            json=payload,
        )
        pair = TokenPair.from_dict(data)
        await self._persist(pair, "TOKEN_REFRESHED")
        return pair

    async def logout(self) -> None:
        token = self._session.refresh_token if self._session else None
        await self._persist(None, "SIGNED_OUT")
        if token is not None:
            await self._http.request_json(
                "POST",
                "/v1/auth/logout",
                auth="none",
                json={"refresh_token": token},
            )

    async def logout_all(self) -> None:
        await self._http.request_json("POST", "/v1/auth/logout-all", auth="user")
        await self._persist(None, "SIGNED_OUT")

    async def sessions(self) -> list[SessionInfo]:
        data = await self._http.request_json("GET", "/v1/auth/sessions", auth="user")
        return [SessionInfo.from_dict(item) for item in data]

    async def revoke_session(self, session_id: str) -> None:
        await self._http.request_json(
            "DELETE",
            f"/v1/auth/sessions/{quote(session_id, safe='')}",
            auth="user",
        )

    async def change_password(self, current_password: str, new_password: str) -> None:
        await self._http.request_json(
            "POST",
            "/v1/auth/password",
            auth="user",
            json={
                "current_password": current_password,
                "new_password": new_password,
            },
        )
        await self._persist(None, "SIGNED_OUT")

    async def forgot_password(self, email: str) -> None:
        await self._http.request_json(
            "POST",
            "/v1/auth/forgot",
            auth="api_key",
            json={"email": email},
        )

    async def reset_password(self, token: str, new_password: str) -> None:
        await self._http.request_json(
            "POST",
            "/v1/auth/reset",
            auth="none",
            json={"token": token, "new_password": new_password},
        )

    async def login_with_google(
        self, id_token: str, *, device: DeviceMetadata | None = None
    ) -> TokenPair:
        payload: dict[str, Any] = {"id_token": id_token}
        if device is not None:
            payload.update(device.to_dict())
        data = await self._http.request_json(
            "POST", "/v1/auth/oauth/google", auth="api_key", json=payload
        )
        pair = TokenPair.from_dict(data)
        await self._persist(pair, "SIGNED_IN")
        return pair

    async def login_with_apple(
        self, id_token: str, *, device: DeviceMetadata | None = None
    ) -> TokenPair:
        payload: dict[str, Any] = {"id_token": id_token}
        if device is not None:
            payload.update(device.to_dict())
        data = await self._http.request_json(
            "POST", "/v1/auth/oauth/apple", auth="api_key", json=payload
        )
        pair = TokenPair.from_dict(data)
        await self._persist(pair, "SIGNED_IN")
        return pair

    async def login_with_github(
        self, code: str, *, device: DeviceMetadata | None = None
    ) -> TokenPair:
        payload: dict[str, Any] = {"code": code}
        if device is not None:
            payload.update(device.to_dict())
        data = await self._http.request_json(
            "POST", "/v1/auth/oauth/github", auth="api_key", json=payload
        )
        pair = TokenPair.from_dict(data)
        await self._persist(pair, "SIGNED_IN")
        return pair
