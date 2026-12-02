"""Structured errors returned by corten-server."""

from __future__ import annotations

import httpx


class CortenError(Exception):
    """HTTP error returned by `corten-server` (`{ "error", "message" }`)."""

    def __init__(
        self,
        status: int,
        code: str,
        message: str,
        retry_after: int | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.retry_after = retry_after

    def __repr__(self) -> str:
        retry = f", retry_after={self.retry_after}" if self.retry_after is not None else ""
        return (
            f"CortenError(status={self.status}, code={self.code!r}, "
            f"message={self.message!r}{retry})"
        )

    @classmethod
    def from_response(cls, response: httpx.Response) -> CortenError:
        code = f"http_{response.status_code}"
        message = response.reason_phrase or f"Request failed ({response.status_code})"

        try:
            body = response.json()
            if isinstance(body, dict):
                if isinstance(body.get("error"), str):
                    code = body["error"]
                if isinstance(body.get("message"), str):
                    message = body["message"]
        except Exception:
            pass

        retry_raw = response.headers.get("retry-after")
        retry_after: int | None = None
        if retry_raw is not None:
            try:
                retry_after = int(retry_raw)
            except ValueError:
                retry_after = None

        return cls(
            status=response.status_code,
            code=code,
            message=message,
            retry_after=retry_after,
        )
