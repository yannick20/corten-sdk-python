"""Live integration test against a real corten-server on localhost:8080.

Run with: CORTEN_RUN_E2E=1 pytest -m e2e
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import time
from collections.abc import Callable
from contextlib import suppress
from typing import TypeVar
from urllib.parse import parse_qs, urlparse

import httpx
import pytest

from corten import (
    DeviceMetadata,
    Document,
    RegisterDeviceRequest,
    SendPushRequest,
    init,
)

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.skipif(
        os.environ.get("CORTEN_RUN_E2E") != "1",
        reason="Set CORTEN_RUN_E2E=1 to run against live corten-server",
    ),
]

BASE_URL = os.environ.get("CORTEN_URL", "http://localhost:8080")
T = TypeVar("T")


async def _wait_for(predicate: Callable[[], T | None], timeout: float = 4.0) -> T:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        res = predicate()
        if res is not None:
            return res
        await asyncio.sleep(0.04)
    raise TimeoutError(f"Condition not met within {timeout}s")


async def _create_ephemeral_project() -> tuple[str, str | None]:
    existing = os.environ.get("CORTEN_TEST_API_KEY", "")
    if existing:
        return existing, None

    async with httpx.AsyncClient() as client:
        health = await client.get(f"{BASE_URL}/healthz")
        health.raise_for_status()

        email = f"py-e2e-{os.urandom(4).hex()}@test.local"
        password = "PythonPassword123!"

        signup = await client.post(
            f"{BASE_URL}/console/auth/signup",
            json={"email": email, "password": password, "name": "Python SDK E2E"},
        )
        assert signup.status_code == 201

        activate = subprocess.run(
            [
                "docker",
                "exec",
                "corten-postgres",
                "psql",
                "-U",
                "corten",
                "-d",
                "corten",
                "-t",
                "-A",
                "-c",
                (
                    f"UPDATE developers SET status = 'active', verify_compte = true "
                    f"WHERE email = '{email}' RETURNING id;"
                ),
            ],
            capture_output=True,
            text=True,
            check=True,
        )
        dev_id = activate.stdout.strip().splitlines()[0]

        login = await client.post(
            f"{BASE_URL}/console/auth/login",
            json={
                "email": email,
                "password": password,
                "device_name": "python-e2e",
                "platform": "python",
            },
        )
        assert login.status_code == 200
        console_jwt = login.json()["data"]["access_token"]

        proj = await client.post(
            f"{BASE_URL}/console/projects",
            headers={"Authorization": f"Bearer {console_jwt}"},
            json={"name": "python-sdk-e2e"},
        )
        assert proj.status_code == 201
        return str(proj.json()["data"]["api_key"]), dev_id


def _cleanup_developer(dev_id: str | None) -> None:
    if not dev_id:
        return
    with suppress(Exception):
        subprocess.run(
            [
                "docker",
                "exec",
                "corten-postgres",
                "psql",
                "-U",
                "corten",
                "-d",
                "corten",
                "-c",
                f"DELETE FROM developers WHERE id = '{dev_id}';",
            ],
            check=False,
        )


async def test_live_e2e_all_modules() -> None:
    api_key, dev_id = await _create_ephemeral_project()

    try:
        async with (
            init(url=BASE_URL, api_key=api_key) as alice,
            init(url=BASE_URL, api_key=api_key) as bob,
            init(url=BASE_URL, api_key=api_key) as server,
        ):
            # 1. Healthz
            assert await alice.healthz() == "ok"

            # 2. Auth : signup, refresh rotation, sessions
            ts = os.urandom(4).hex()
            alice_tokens = await alice.auth.signup(f"alice-{ts}@py.test", "AlicePass123!")
            bob_tokens = await bob.auth.signup(f"bob-{ts}@py.test", "BobPass123!")

            rotated = await alice.auth.refresh(
                device=DeviceMetadata(device_name="fastapi-worker", platform="python")
            )
            assert rotated.refresh_token != alice_tokens.refresh_token

            sessions = await alice.auth.sessions()
            assert len(sessions) >= 1

            # 3. DATA : CRUD + query builder + live snapshots()
            todos = alice.db.collection("todos")
            snapshots: list[list[Document]] = []

            async def collect_snapshots() -> None:
                async for batch in todos.snapshots():
                    snapshots.append(batch)

            snap_task = asyncio.create_task(collect_snapshots())
            await _wait_for(lambda: True if snapshots else None)

            created = await todos.add(
                {"text": "Build Python SDK", "done": False, "priority": 5}
            )
            await _wait_for(
                lambda: True if any(d.id == created.id for s in snapshots for d in s) else None
            )

            fetched = await todos.get(created.id)
            assert fetched.data["priority"] == 5

            queried = await (
                todos.where("priority", ">=", 4)
                .where("text", "contains", "Python")
                .order_by("created_at", "desc")
                .limit(10)
                .get()
            )
            assert any(d.id == created.id for d in queried)

            updated = await todos.update(
                created.id,
                {"text": "Ship Python SDK", "done": True, "priority": 5},
            )
            assert updated.data["done"] is True

            await todos.delete(created.id)
            await _wait_for(
                lambda: True
                if snapshots and all(d.id != created.id for d in snapshots[-1])
                else None
            )
            snap_task.cancel()
            with suppress(asyncio.CancelledError):
                await snap_task

            # 4. MESSAGING + RECEIPTS + PRESENCE
            conv = await alice.messaging.create_conversation([bob_tokens.user_id])
            live_msgs: list[str] = []
            live_receipts: list[str] = []

            async def collect_msgs() -> None:
                async for m in bob.messaging.conversation_messages(conv.id):
                    live_msgs.append(str(m.data["text"]))

            async def collect_receipts() -> None:
                async for r in alice.messaging.conversation_receipts(conv.id):
                    live_receipts.append(r.user_id)

            msg_task = asyncio.create_task(collect_msgs())
            rec_task = asyncio.create_task(collect_receipts())

            await alice.realtime.wait_connected()
            await bob.realtime.wait_connected()
            await asyncio.sleep(0.15)

            pres = await alice.messaging.presence([alice_tokens.user_id, bob_tokens.user_id])
            assert all(p.online for p in pres)

            await alice.messaging.send_message(conv.id, {"text": "Hello from Python SDK!"})
            await _wait_for(lambda: True if "Hello from Python SDK!" in live_msgs else None)

            await bob.messaging.mark_read(conv.id)
            await _wait_for(lambda: True if bob_tokens.user_id in live_receipts else None)

            receipts = await alice.messaging.list_receipts(conv.id)
            assert any(r.user_id == bob_tokens.user_id and r.read_at is not None for r in receipts)

            msg_task.cancel()
            rec_task.cancel()
            with suppress(asyncio.CancelledError):
                await msg_task
            with suppress(asyncio.CancelledError):
                await rec_task

            # 5. STORAGE : upload chiffré -> download déchiffré -> URL signée -> delete
            payload = b"Encrypted content from corten-sdk-python"
            uploaded = await alice.storage.upload(
                payload, filename="python.txt", mime_type="text/plain"
            )
            assert uploaded.size_bytes == len(payload)

            downloaded = await alice.storage.download(uploaded.file_id)
            assert downloaded == payload

            signed_url = alice.storage.resolve_signed_url(uploaded.signed_url)
            signed_token = parse_qs(urlparse(signed_url).query)["token"][0]
            signed_bytes = await alice.storage.download(
                uploaded.file_id, signed_token=signed_token
            )
            assert signed_bytes == payload

            await alice.storage.delete(uploaded.file_id)

            # 6. PUSH
            await alice.push.register(
                RegisterDeviceRequest(
                    platform="android",
                    token="fake-fcm-token-python-e2e",
                    app_id="dev.corten.python.e2e",
                )
            )
            await server.push.send(
                SendPushRequest(
                    user_ids=[alice_tokens.user_id],
                    title="Python SDK E2E",
                    body="Queued via corten-sdk-python",
                )
            )

            # 7. Logout
            await alice.auth.logout()
            await bob.auth.logout()
            assert alice.auth.current_session is None
    finally:
        _cleanup_developer(dev_id)
