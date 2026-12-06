"""The gateway's core request pipeline, shared by HTTP, WebSocket and gRPC.

authenticate -> rate limit -> priority gate -> route (canary) -> upstream
-> metrics + request-log event.
"""

import time
import uuid
from collections.abc import AsyncIterator
from dataclasses import dataclass, field

from . import metrics
from .config import settings
from .errors import GatewayError, UpstreamError
from .events import EventSink
from .plans import MODELS, PLANS
from .priority import GateFull, GateTimeout, PriorityGate
from .ratelimit import RateLimiter
from .routing import Router
from .security import Authenticator, Identity
from .upstream import Upstream


@dataclass
class Result:
    body: dict
    version: str
    request_id: str
    remaining: int


@dataclass
class _Rec:
    """Mutable record of one request; becomes a metrics sample + a log event."""

    ident: Identity
    model: str
    protocol: str
    request_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    started: float = field(default_factory=time.perf_counter)
    ts: float = field(default_factory=time.time)
    status: int = 200
    error: str = ""
    version: str = ""
    canary: bool = False
    fallback: bool = False
    remaining: int = 0
    queue_s: float = 0.0
    upstream_s: float = 0.0
    ttft_s: float = 0.0
    input_units: int = 0
    output_units: int = 0


def estimate_input_units(model: str, payload: dict) -> int:
    if model == "llm":
        return sum(len(m.get("content", "").split()) for m in payload.get("messages", []))
    if model == "asr":
        return int(payload.get("audio_seconds", 0) * 1000)
    return len(payload.get("text", ""))


class Gateway:
    def __init__(
        self,
        *,
        auth: Authenticator,
        limiter: RateLimiter,
        gate: PriorityGate,
        router: Router,
        upstream: Upstream,
        sink: EventSink,
    ):
        self.auth = auth
        self.limiter = limiter
        self.gate = gate
        self.router = router
        self.upstream = upstream
        self.sink = sink

    async def authenticate(self, raw_key: str | None) -> Identity:
        return await self.auth.authenticate(raw_key)

    # ---------------------------------------------------------------- unary
    async def infer(self, ident: Identity, model: str, payload: dict, protocol: str) -> Result:
        self._check_model(model)
        rec = _Rec(ident, model, protocol)
        rec.input_units = estimate_input_units(model, payload)
        try:
            rec.remaining = await self.limiter.check(ident.tenant_id, ident.plan)
            await self._enter(rec)
            try:
                body = await self._call(rec, payload)
            finally:
                self._leave()
            usage = body.get("usage", {})
            rec.input_units = usage.get("input_tokens", rec.input_units)
            rec.output_units = usage.get("output_tokens", usage.get("output_units", 0))
            return Result(body, rec.version, rec.request_id, rec.remaining)
        except GatewayError as exc:
            self._fail(rec, exc)
            raise
        except Exception as exc:
            err = GatewayError(500, "internal", "Internal error.")
            self._fail(rec, err)
            raise err from exc
        finally:
            self._finish(rec)

    # -------------------------------------------------------------- streaming
    async def infer_stream(
        self, ident: Identity, model: str, payload: dict, protocol: str
    ) -> AsyncIterator[dict]:
        self._check_model(model)
        rec = _Rec(ident, model, protocol)
        rec.input_units = estimate_input_units(model, payload)
        entered = False
        try:
            rec.remaining = await self.limiter.check(ident.tenant_id, ident.plan)
            await self._enter(rec)
            entered = True
            pick = await self.router.pick(model)
            rec.version, rec.canary = pick.version, pick.canary
            t_up = time.perf_counter()
            first = True
            try:
                try:
                    async for chunk in self._stream_from(rec, model, pick.version, payload):
                        if first:
                            rec.ttft_s = time.perf_counter() - t_up
                            first = False
                        yield chunk
                except UpstreamError:
                    # Canary failed before any token was sent: retry on stable.
                    if not (pick.canary and first):
                        raise
                    rec.fallback, rec.version = True, pick.stable
                    metrics.CANARY_FALLBACK.labels(model).inc()
                    async for chunk in self._stream_from(rec, model, pick.stable, payload):
                        if first:
                            rec.ttft_s = time.perf_counter() - t_up
                            first = False
                        yield chunk
            except UpstreamError as exc:
                raise GatewayError(exc.status, exc.code, str(exc)) from exc
            finally:
                rec.upstream_s = time.perf_counter() - t_up
        except GatewayError as exc:
            self._fail(rec, exc)
            raise
        finally:
            if entered:
                self._leave()
            self._finish(rec)

    async def _stream_from(self, rec: _Rec, model: str, version: str, payload: dict):
        async for chunk in self.upstream.stream(model, version, payload):
            if chunk.get("done"):
                rec.output_units = chunk.get("output_tokens", 0)
            yield chunk

    # --------------------------------------------------------------- helpers
    @staticmethod
    def _check_model(model: str) -> None:
        if model not in MODELS:
            raise GatewayError(404, "unknown_model", f"Unknown model '{model}'.")

    async def _enter(self, rec: _Rec) -> None:
        t = time.perf_counter()
        try:
            await self.gate.acquire(PLANS[rec.ident.plan].priority, settings.gate_timeout_s)
        except (GateFull, GateTimeout) as exc:
            raise GatewayError(
                503, "overloaded", "Gateway is saturated; retry shortly.", {"Retry-After": "1"}
            ) from exc
        rec.queue_s = time.perf_counter() - t
        metrics.INFLIGHT.inc()

    def _leave(self) -> None:
        self.gate.release()
        metrics.INFLIGHT.dec()

    async def _call(self, rec: _Rec, payload: dict) -> dict:
        pick = await self.router.pick(rec.model)
        rec.version, rec.canary = pick.version, pick.canary
        t = time.perf_counter()
        try:
            try:
                return await self.upstream.infer(rec.model, pick.version, payload)
            except UpstreamError:
                if not pick.canary:
                    raise
                # The canary failed: the client should never see it. Retry on stable.
                rec.fallback, rec.version = True, pick.stable
                metrics.CANARY_FALLBACK.labels(rec.model).inc()
                return await self.upstream.infer(rec.model, pick.stable, payload)
        except UpstreamError as exc:
            raise GatewayError(exc.status, exc.code, str(exc)) from exc
        finally:
            rec.upstream_s = time.perf_counter() - t

    @staticmethod
    def _fail(rec: _Rec, exc: GatewayError) -> None:
        rec.status, rec.error = exc.status, exc.code
        exc.request_id = rec.request_id

    def _finish(self, rec: _Rec) -> None:
        latency = time.perf_counter() - rec.started
        plan = rec.ident.plan
        metrics.REQUESTS.labels(rec.model, rec.protocol, str(rec.status), plan).inc()
        metrics.LATENCY.labels(rec.model, rec.protocol).observe(latency)
        metrics.QUEUE_WAIT.labels(plan).observe(rec.queue_s)
        if rec.version and rec.upstream_s:
            metrics.UPSTREAM_LATENCY.labels(rec.model, rec.version).observe(rec.upstream_s)
        if rec.status == 429:
            metrics.RATE_LIMITED.labels(plan).inc()
        self.sink.emit(
            {
                "ts": rec.ts,
                "request_id": rec.request_id,
                "tenant_id": rec.ident.tenant_id,
                "plan": plan,
                "model": rec.model,
                "version": rec.version or "none",
                "protocol": rec.protocol,
                "status": rec.status,
                "latency_ms": round(latency * 1000, 2),
                "queue_ms": round(rec.queue_s * 1000, 2),
                "upstream_ms": round(rec.upstream_s * 1000, 2),
                "ttft_ms": round(rec.ttft_s * 1000, 2),
                "input_units": rec.input_units,
                "output_units": rec.output_units,
                "error": rec.error,
                "canary": int(rec.canary),
                "fallback": int(rec.fallback),
            }
        )
