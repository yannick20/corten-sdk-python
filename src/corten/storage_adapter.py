"""Pluggable async session storage adapters."""

from __future__ import annotations

from typing import Protocol


class SessionStorage(Protocol):
    async def read(self, key: str) -> str | None: ...
    async def write(self, key: str, value: str) -> None: ...
    async def delete(self, key: str) -> None: ...


class MemorySessionStorage:
    """In-memory session store (default for services, scripts and tests)."""

    def __init__(self) -> None:
        self._store: dict[str, str] = {}

    async def read(self, key: str) -> str | None:
        return self._store.get(key)

    async def write(self, key: str, value: str) -> None:
        self._store[key] = value

    async def delete(self, key: str) -> None:
        self._store.pop(key, None)
