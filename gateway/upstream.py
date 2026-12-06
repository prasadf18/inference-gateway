"""Client for the model fleet (here: the mock model servers)."""

from collections.abc import AsyncIterator

import httpx
import orjson

from .errors import UpstreamError


class Upstream:
    def __init__(self, base_url: str, timeout_s: float):
        self._client = httpx.AsyncClient(
            base_url=base_url,
            timeout=httpx.Timeout(timeout_s, connect=2.0),
            limits=httpx.Limits(max_connections=2000, max_keepalive_connections=500),
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def infer(self, model: str, version: str, payload: dict) -> dict:
        try:
            resp = await self._client.post(
                f"/infer/{model}", content=orjson.dumps({"version": version, "payload": payload})
            , headers={"content-type": "application/json"})
        except httpx.TimeoutException as exc:
            raise UpstreamError(504, "upstream_timeout", "Model fleet timed out.") from exc
        except httpx.TransportError as exc:
            raise UpstreamError(502, "upstream_unreachable", "Model fleet unreachable.") from exc
        if resp.status_code >= 500:
            raise UpstreamError(502, "upstream_error", f"Model fleet returned {resp.status_code}.")
        if resp.status_code >= 400:
            raise UpstreamError(502, "upstream_rejected", f"Model fleet rejected: {resp.text[:200]}")
        return orjson.loads(resp.content)

    async def stream(self, model: str, version: str, payload: dict) -> AsyncIterator[dict]:
        try:
            async with self._client.stream(
                "POST",
                f"/stream/{model}",
                content=orjson.dumps({"version": version, "payload": payload}),
                headers={"content-type": "application/json"},
            ) as resp:
                if resp.status_code >= 400:
                    raise UpstreamError(502, "upstream_error", f"Model fleet returned {resp.status_code}.")
                async for line in resp.aiter_lines():
                    if line:
                        yield orjson.loads(line)
        except httpx.TimeoutException as exc:
            raise UpstreamError(504, "upstream_timeout", "Model fleet timed out.") from exc
        except httpx.TransportError as exc:
            raise UpstreamError(502, "upstream_unreachable", "Model fleet unreachable.") from exc
