# `corten-sdk` (Python / FastAPI)

Official async Python SDK for [Corten](https://github.com/yannick20/corten-backend) — real-time BaaS forged in Rust.

- **Async-first** (`httpx` + `websockets`): native fit for **FastAPI**, Starlette, bots and async workers
- **Strict typing** (`py.typed`, validated with `mypy --strict`)
- **Transparent JWT auto-refresh** on `401` with `asyncio.Lock` deduplication
- **Multiplexed WebSocket realtime** with exponential backoff & auto re-subscribe
- **Async generators**: `async for docs in corten.db.collection("todos").snapshots():`

## Installation

```bash
pip install "git+https://github.com/yannick20/corten-sdk-python.git"
# or with uv
uv add "git+https://github.com/yannick20/corten-sdk-python.git"
```

## Quickstart

```python
import asyncio
import os
from corten import DeviceMetadata, SendPushRequest, init


async def main() -> None:
    async with init(
        url="http://localhost:8080",
        api_key=os.environ["CORTEN_API_KEY"],
    ) as corten:
        # 1. Auth
        await corten.auth.login(
            "alice@example.com",
            "SuperSecret123!",
            device=DeviceMetadata(device_name="fastapi-worker", platform="python"),
        )

        # 2. JSONB documents + chainable queries
        todos = corten.db.collection("todos")
        doc = await todos.add({"text": "Try Corten Python SDK", "done": False, "priority": 5})

        open_todos = await (
            todos.where("done", "==", False)
            .where("priority", ">=", 3)
            .order_by("created_at", "desc")
            .limit(20)
            .get()
        )

        # 3. Live real-time snapshots (WebSocket)
        async for docs in todos.snapshots():
            print("Live todos:", len(docs))
            break

        # 4. Messaging, receipts & presence
        conv = await corten.messaging.create_conversation([bob_user_id])
        await corten.messaging.send_message(conv.id, {"text": "Hello from Python!"})
        await corten.messaging.mark_read(conv.id)
        online = await corten.messaging.presence([bob_user_id])

        # 5. Encrypted storage
        uploaded = await corten.storage.upload(b"hello", filename="hello.txt", mime_type="text/plain")
        raw = await corten.storage.download(uploaded.file_id)

        # 6. Push notifications (Cloud / Enterprise edition)
        await corten.push.send(
            SendPushRequest(user_ids=[doc.owner_id], title="Done", body="Task synced")
        )


asyncio.run(main())
```

## FastAPI Example

```python
from contextlib import asynccontextmanager
from fastapi import FastAPI
from corten import AsyncCortenClient, init

corten: AsyncCortenClient


@asynccontextmanager
async def lifespan(_: FastAPI):
    global corten
    corten = init(url="http://localhost:8080", api_key="corten_...")
    try:
        yield
    finally:
        await corten.aclose()


app = FastAPI(lifespan=lifespan)


@app.get("/health")
async def health():
    return {"corten": await corten.healthz()}
```

## Development

```bash
uv venv && source .venv/bin/activate
uv pip install -e ".[dev]"
ruff check src tests
mypy
pytest -m "not e2e"               # unit tests
CORTEN_RUN_E2E=1 pytest -m e2e    # live integration test against localhost:8080
```

## License

Apache-2.0
