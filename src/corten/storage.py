"""Encrypted object storage module (AES-256-GCM per project on MinIO/S3)."""

from __future__ import annotations

from urllib.parse import quote

from .http_transport import HttpTransport
from .models import UploadResult


class StorageModule:
    def __init__(self, http: HttpTransport) -> None:
        self._http = http

    async def upload(
        self,
        data: bytes,
        *,
        filename: str = "file.bin",
        mime_type: str = "application/octet-stream",
    ) -> UploadResult:
        res = await self._http.upload_multipart(
            "/v1/storage/upload",
            data=data,
            filename=filename,
            mime_type=mime_type,
        )
        return UploadResult.from_dict(res)

    async def download(
        self, file_id: str, *, signed_token: str | None = None
    ) -> bytes:
        qs = f"?token={quote(signed_token, safe='')}" if signed_token else ""
        return await self._http.request_bytes(
            f"/v1/storage/files/{quote(file_id, safe='')}{qs}",
            auth="none" if signed_token else "auto",
        )

    def resolve_signed_url(self, signed_url: str) -> str:
        if signed_url.startswith(("http://", "https://")):
            return signed_url
        normalized = signed_url if signed_url.startswith("/") else f"/{signed_url}"
        return f"{self._http.base_url}{normalized}"

    async def delete(self, file_id: str) -> None:
        await self._http.request_json(
            "DELETE", f"/v1/storage/files/{quote(file_id, safe='')}"
        )
