"""Push notifications module (Cloud / Enterprise edition)."""

from __future__ import annotations

from urllib.parse import quote

from .http_transport import HttpTransport
from .models import RegisterDeviceRequest, SendPushRequest


class PushModule:
    def __init__(self, http: HttpTransport) -> None:
        self._http = http

    async def register(self, device: RegisterDeviceRequest) -> None:
        await self._http.request_json(
            "POST",
            "/v1/devices",
            auth="user",
            json=device.to_dict(),
        )

    async def unregister(self, device_id: str) -> None:
        await self._http.request_json(
            "DELETE",
            f"/v1/devices/{quote(device_id, safe='')}",
            auth="user",
        )

    async def send(self, request: SendPushRequest) -> None:
        await self._http.request_json(
            "POST",
            "/v1/push",
            auth="auto",
            json=request.to_dict(),
        )
