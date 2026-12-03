"""Unit tests for corten-sdk (no live server required)."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import aclosing

import httpx
import pytest

from corten import (
    CortenError,
    MemorySessionStorage,
    TokenPair,
    WhereFilter,
    build_docs_query_string,
    init,
)


class _FakeWebSocket:
    def __init__(self, url: str) -> None:
        self.url = url
        self.sent: list[str] = []
        self.closed = False
        self._incoming: asyncio.Queue[str | None] = asyncio.Queue()

    async def send(self, data: str) -> None:
        self.sent.append(data)

    async def close(self) -> None:
        if not self.closed:
            self.closed = True
            self._incoming.put_nowait(None)

    def emit(self, payload: dict[str, object]) -> None:
        self._incoming.put_nowait(json.dumps(payload))

    def __aiter__(self) -> AsyncIterator[str | bytes]:
        return self

    async def __anext__(self) -> str | bytes:
        item = await self._incoming.get()
        if item is None:
            raise StopAsyncIteration
        return item


def test_build_docs_query_string_encodes_all_v1_operators() -> None:
    qs = build_docs_query_string(
        "tasks",
        filters=[
            WhereFilter(field="done", op="==", value=False),
            WhereFilter(field="status", op="in", value=["open", "wip"]),
            WhereFilter(field="priority", op=">=", value=3),
            WhereFilter(field="priority", op="<", value=10),
            WhereFilter(field="title", op="contains", value="rust"),
        ],
        sort_field="created_at",
        sort_direction="desc",
        limit=25,
        offset=50,
    )

    assert "collection=tasks" in qs
    assert "f.done=false" in qs
    assert "f.status.in=open,wip" in qs
    assert "f.priority.gte=3" in qs
    assert "f.priority.lt=10" in qs
    assert "f.title.contains=rust" in qs
    assert "sort=created_at:desc" in qs
    assert "limit=25" in qs
    assert "offset=50" in qs


async def test_corten_error_parses_body_and_retry_after() -> None:
    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            429,
            json={"error": "too_many_requests", "message": "quota exceeded"},
            headers={"retry-after": "3600"},
        )

    async with init(
        url="http://example.test",
        api_key="corten_k",
        transport=httpx.MockTransport(handler),
    ) as corten:
        with pytest.raises(CortenError) as exc_info:
            await corten.db.collection("todos").list()

    err = exc_info.value
    assert err.status == 429
    assert err.code == "too_many_requests"
    assert err.message == "quota exceeded"
    assert err.retry_after == 3600


async def test_auto_refresh_mutex_deduplicates_concurrent_401s() -> None:
    refresh_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal refresh_calls
        auth = request.headers.get("Authorization", "")

        if request.url.path == "/v1/auth/refresh":
            refresh_calls += 1
            time.sleep(0.02)
            return httpx.Response(
                200,
                json={
                    "data": {
                        "access_token": "fresh-jwt",
                        "refresh_token": "fresh-refresh",
                        "expires_in": 900,
                        "user_id": "u-1",
                    }
                },
            )

        if auth == "Bearer expired-jwt":
            return httpx.Response(401, json={"error": "unauthorized", "message": "expired"})
        if auth == "Bearer fresh-jwt":
            return httpx.Response(
                200,
                json={
                    "data": [
                        {
                            "id": "d-1",
                            "collection": "todos",
                            "data": {"ok": True},
                            "owner_id": "u-1",
                            "created_at": "2026-12-01T00:00:00Z",
                            "updated_at": "2026-12-01T00:00:00Z",
                        }
                    ]
                },
            )

        return httpx.Response(500, json={"error": "internal", "message": "unexpected"})

    storage = MemorySessionStorage()
    async with init(
        url="http://example.test",
        api_key="corten_k",
        session_storage=storage,
        transport=httpx.MockTransport(handler),
    ) as corten:
        await corten.auth.set_session(
            TokenPair(
                access_token="expired-jwt",
                refresh_token="old-refresh",
                expires_in=900,
                user_id="u-1",
            )
        )

        r1, r2, r3 = await asyncio.gather(
            corten.db.collection("todos").list(),
            corten.db.collection("todos").list(),
            corten.db.collection("todos").list(),
        )

        assert refresh_calls == 1
        assert len(r1) == len(r2) == len(r3) == 1
        assert corten.auth.current_session is not None
        assert corten.auth.current_session.access_token == "fresh-jwt"

    async with init(
        url="http://example.test",
        api_key="corten_k",
        session_storage=storage,
        transport=httpx.MockTransport(handler),
    ) as restored:
        pair = await restored.auth.restore_session()
        assert pair is not None
        assert pair.refresh_token == "fresh-refresh"


async def test_realtime_multiplexing_over_single_socket() -> None:
    sockets: list[_FakeWebSocket] = []

    async def fake_connect(url: str) -> _FakeWebSocket:
        ws = _FakeWebSocket(url)
        sockets.append(ws)
        return ws

    async with init(
        url="https://api.corten.dev",
        api_key="corten_k",
        ws_connect=fake_connect,
    ) as corten:
        events: list[str] = []
        presence: list[bool] = []

        async def consume_events() -> None:
            async with aclosing(corten.realtime.subscribe("todos")) as stream:
                async for ev in stream:
                    events.append(ev.op)
                    break

        async def consume_presence() -> None:
            async with aclosing(corten.realtime.presence()) as stream:
                async for p in stream:
                    presence.append(p.online)
                    break

        t1 = asyncio.create_task(consume_events())
        t2 = asyncio.create_task(consume_presence())

        await corten.realtime.wait_connected()
        await asyncio.sleep(0.02)

        assert len(sockets) == 1
        assert sockets[0].url == "wss://api.corten.dev/v1/realtime?token=corten_k"
        assert json.dumps({"type": "subscribe", "collection": "todos"}) in sockets[0].sent

        sockets[0].emit(
            {"type": "event", "collection": "todos", "op": "created", "doc": {"id": "1"}}
        )
        sockets[0].emit({"type": "presence", "user_id": "u-2", "online": True})

        await asyncio.gather(t1, t2)
        assert events == ["created"]
        assert presence == [True]
        assert sockets[0].closed is True
        assert corten.realtime.status == "disconnected"


async def test_user_only_endpoint_raises_without_session() -> None:
    async with init(
        url="http://example.test",
        api_key="corten_k",
        transport=httpx.MockTransport(lambda _: httpx.Response(500)),
    ) as corten:
        with pytest.raises(CortenError) as exc_info:
            await corten.auth.sessions()
        assert exc_info.value.status == 401


async def test_cron_module_uses_console_token_and_data_plane_api_key() -> None:
    seen: list[tuple[str, str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(
            (request.method, str(request.url), request.headers.get("Authorization", ""))
        )
        if request.url.path == "/console/cron":
            return httpx.Response(
                201,
                json={
                    "data": {
                        "id": "job-1",
                        "name": "nightly",
                        "schedule": "0 3 * * *",
                        "target_type": "http",
                        "target_url": "https://example.com/hook",
                        "target_function": None,
                        "http_method": "POST",
                        "has_headers": True,
                        "payload": {},
                        "timeout_ms": 10000,
                        "max_retries": 3,
                        "enabled": True,
                        "next_run_at": "2026-12-04T03:00:00Z",
                        "last_run_at": None,
                        "last_status": None,
                        "created_at": "2026-12-03T00:00:00Z",
                        "updated_at": "2026-12-03T00:00:00Z",
                    }
                },
            )
        if request.url.path == "/v1/cron/nightly/trigger":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "id": "run-1",
                        "job_id": "job-1",
                        "status": "success",
                        "attempt": 1,
                        "http_status": 200,
                        "duration_ms": 42,
                        "response_preview": "pong",
                        "error_message": None,
                        "started_at": "2026-12-03T00:00:00Z",
                        "finished_at": "2026-12-03T00:00:00Z",
                    }
                },
            )
        return httpx.Response(404, json={"error": "not_found", "message": "nope"})

    async with init(
        url="http://example.test",
        api_key="corten_k",
        transport=httpx.MockTransport(handler),
    ) as corten:
        # Sans console token → CortenError avant tout appel HTTP
        with pytest.raises(CortenError):
            await corten.cron.create(
                "proj-1",
                name="nightly",
                schedule="0 3 * * *",
                target_url="https://example.com/hook",
            )

        corten.set_console_token("console_jwt")
        job = await corten.cron.create(
            "proj-1",
            name="nightly",
            schedule="0 3 * * *",
            target_url="https://example.com/hook",
            headers={"X-Secret": "v"},
        )
        assert job.id == "job-1"

        run = await corten.cron.trigger_server("nightly")
        assert run.status == "success"

    method_console, url_console, auth_console = seen[0]
    assert method_console == "POST"
    assert url_console == "http://example.test/console/cron?project=proj-1"
    assert auth_console == "Bearer console_jwt"

    method_server, url_server, auth_server = seen[-1]
    assert method_server == "POST"
    assert url_server == "http://example.test/v1/cron/nightly/trigger"
    assert auth_server == "Bearer corten_k"


async def test_functions_module_deploy_invoke_and_secrets() -> None:
    seen: list[tuple[str, str, str, bytes | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(
            (
                request.method,
                str(request.url),
                request.headers.get("Authorization", ""),
                request.read(),
            )
        )
        if request.method == "PUT" and request.url.path == "/console/functions/hello":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "id": "fn-1",
                        "name": "hello",
                        "version": 1,
                        "verify_jwt": True,
                        "timeout_ms": 5000,
                        "secret_keys": [],
                        "enabled": True,
                        "created_at": "2026-12-03T00:00:00Z",
                        "updated_at": "2026-12-03T00:00:00Z",
                    }
                },
            )
        if request.method == "PUT" and request.url.path == "/console/functions/hello/secrets":
            return httpx.Response(204)
        if request.url.path == "/v1/functions/hello":
            return httpx.Response(
                200,
                json={
                    "data": {
                        "status": 200,
                        "body": {"echo": "hi"},
                        "duration_ms": 3,
                        "logs": ["invoked"],
                    }
                },
            )
        return httpx.Response(404, json={"error": "not_found", "message": "nope"})

    async with init(
        url="http://example.test",
        api_key="corten_k",
        transport=httpx.MockTransport(handler),
    ) as corten:
        corten.set_console_token("console_jwt")
        fn = await corten.functions.deploy(
            "proj-1",
            "hello",
            code="function handler(req, ctx) { return { status: 200, body: req.body }; }",
        )
        assert fn.version == 1

        await corten.functions.set_secrets("proj-1", "hello", {"API_KEY": "s3cret"})

        res = await corten.functions.invoke("hello", {"name": "hi"})
        assert res.body == {"echo": "hi"}
        assert res.logs == ["invoked"]

    deploy_method, deploy_url, deploy_auth, deploy_body = seen[0]
    assert deploy_method == "PUT"
    assert deploy_url == "http://example.test/console/functions/hello?project=proj-1"
    assert deploy_auth == "Bearer console_jwt"
    assert b"handler" in (deploy_body or b"")

    secrets_method, secrets_url, _, secrets_body = seen[1]
    assert secrets_method == "PUT"
    assert secrets_url == "http://example.test/console/functions/hello/secrets?project=proj-1"
    assert b"s3cret" in (secrets_body or b"")

    invoke_method, invoke_url, invoke_auth, _ = seen[2]
    assert invoke_method == "POST"
    assert invoke_url == "http://example.test/v1/functions/hello"
    assert invoke_auth == "Bearer corten_k"
