"""DATA module: JSONB CRUD, chainable queries and live WebSocket snapshots."""

from __future__ import annotations

import asyncio
import builtins
from collections.abc import AsyncIterator
from contextlib import suppress
from typing import Any
from urllib.parse import quote

from .http_transport import HttpTransport
from .models import Document, RealtimeEvent, SortDirection, WhereFilter, WhereOp
from .realtime import RealtimeModule


def build_docs_query_string(
    collection: str,
    *,
    filters: list[WhereFilter] | None = None,
    sort_field: str | None = None,
    sort_direction: SortDirection = "asc",
    limit: int | None = None,
    offset: int | None = None,
) -> str:
    """Builds the exact query string accepted by `GET /v1/docs`.

    Keeps `:` (`sort=field:desc`) and `,` (`f.field.in=a,b`) unencoded to match
    `corten-server`'s query parser.
    """
    parts = [f"collection={quote(collection, safe='')}"]

    if filters:
        for f in filters:
            key = _encode_filter_key(f.field, f.op)
            if isinstance(f.value, (list, tuple, set)):
                val = ",".join(quote(_stringify(v), safe="") for v in f.value)
            else:
                val = quote(_stringify(f.value), safe="")
            parts.append(f"{key}={val}")

    if sort_field is not None:
        parts.append(f"sort={quote(sort_field, safe='')}:{sort_direction}")
    if limit is not None:
        parts.append(f"limit={limit}")
    if offset is not None:
        parts.append(f"offset={offset}")

    return "&".join(parts)


def _stringify(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _encode_filter_key(field: str, op: WhereOp) -> str:
    if op == "==":
        return f"f.{field}"
    if op == "in":
        return f"f.{field}.in"
    if op == "<":
        return f"f.{field}.lt"
    if op == "<=":
        return f"f.{field}.lte"
    if op == ">":
        return f"f.{field}.gt"
    if op == ">=":
        return f"f.{field}.gte"
    return f"f.{field}.contains"


class CollectionQuery:
    def __init__(
        self,
        collection_name: str,
        http: HttpTransport,
        realtime: RealtimeModule,
    ) -> None:
        self._collection_name = collection_name
        self._http = http
        self._realtime = realtime
        self._filters: list[WhereFilter] = []
        self._sort_field: str | None = None
        self._sort_direction: SortDirection = "asc"
        self._limit: int | None = None
        self._offset: int | None = None

    def where(self, field: str, op: WhereOp, value: Any) -> CollectionQuery:
        self._filters.append(WhereFilter(field=field, op=op, value=value))
        return self

    def order_by(
        self, field: str, direction: SortDirection = "asc"
    ) -> CollectionQuery:
        self._sort_field = field
        self._sort_direction = direction
        return self

    def limit(self, n: int) -> CollectionQuery:
        self._limit = n
        return self

    def offset(self, n: int) -> CollectionQuery:
        self._offset = n
        return self

    async def get(self) -> list[Document]:
        qs = build_docs_query_string(
            self._collection_name,
            filters=self._filters or None,
            sort_field=self._sort_field,
            sort_direction=self._sort_direction,
            limit=self._limit,
            offset=self._offset,
        )
        data = await self._http.request_json("GET", f"/v1/docs?{qs}")
        return [Document.from_dict(item) for item in data]

    async def snapshots(self) -> AsyncIterator[list[Document]]:
        """Yields the initial document list, then updated lists on live WebSocket events."""
        docs: dict[str, Document] = {}
        events_queue: asyncio.Queue[RealtimeEvent] = asyncio.Queue()

        async def _pump() -> None:
            async for ev in self._realtime.subscribe(self._collection_name):
                events_queue.put_nowait(ev)

        pump_task = asyncio.create_task(_pump())
        try:
            await self._realtime.wait_connected()
            initial = await self.get()
            for doc in initial:
                docs[doc.id] = doc
            yield list(docs.values())

            while True:
                ev = await events_queue.get()
                if ev.op in ("created", "updated"):
                    doc = Document.from_dict(ev.doc)
                    docs[doc.id] = doc
                    yield list(docs.values())
                elif ev.op == "deleted":
                    doc_id = ev.doc.get("id")
                    if isinstance(doc_id, str) and doc_id in docs:
                        del docs[doc_id]
                        yield list(docs.values())
        finally:
            pump_task.cancel()
            with suppress(asyncio.CancelledError):
                await pump_task


class CollectionRef:
    def __init__(
        self,
        name: str,
        http: HttpTransport,
        realtime: RealtimeModule,
    ) -> None:
        self.name = name
        self._http = http
        self._realtime = realtime

    def _query(self) -> CollectionQuery:
        return CollectionQuery(self.name, self._http, self._realtime)

    async def add(self, data: dict[str, Any]) -> Document:
        res = await self._http.request_json(
            "POST",
            "/v1/docs",
            json={"collection": self.name, "data": data},
        )
        return Document.from_dict(res)

    async def get(self, doc_id: str) -> Document:
        res = await self._http.request_json(
            "GET", f"/v1/docs/{quote(doc_id, safe='')}"
        )
        return Document.from_dict(res)

    async def list(
        self, *, limit: int | None = None, offset: int | None = None
    ) -> list[Document]:
        q = self._query()
        if limit is not None:
            q.limit(limit)
        if offset is not None:
            q.offset(offset)
        return await q.get()

    async def update(self, doc_id: str, data: dict[str, Any]) -> Document:
        res = await self._http.request_json(
            "PUT",
            f"/v1/docs/{quote(doc_id, safe='')}",
            json={"data": data},
        )
        return Document.from_dict(res)

    async def delete(self, doc_id: str) -> None:
        await self._http.request_json(
            "DELETE", f"/v1/docs/{quote(doc_id, safe='')}"
        )

    def where(self, field: str, op: WhereOp, value: Any) -> CollectionQuery:
        return self._query().where(field, op, value)

    def order_by(
        self, field: str, direction: SortDirection = "asc"
    ) -> CollectionQuery:
        return self._query().order_by(field, direction)

    def limit(self, n: int) -> CollectionQuery:
        return self._query().limit(n)

    def offset(self, n: int) -> CollectionQuery:
        return self._query().offset(n)

    def snapshots(self) -> AsyncIterator[builtins.list[Document]]:
        return self._query().snapshots()

    def events(self) -> AsyncIterator[RealtimeEvent]:
        return self._realtime.subscribe(self.name)


class DataModule:
    def __init__(self, http: HttpTransport, realtime: RealtimeModule) -> None:
        self._http = http
        self._realtime = realtime

    def collection(self, name: str) -> CollectionRef:
        return CollectionRef(name, self._http, self._realtime)
