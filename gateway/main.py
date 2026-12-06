"""FastAPI application: HTTP + WebSocket endpoints, plus the admin API."""

import contextlib
import logging
from contextlib import aclosing, asynccontextmanager
from typing import Literal

import asyncpg
import redis.asyncio as aioredis
from fastapi import Depends, FastAPI, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, ORJSONResponse
from pydantic import BaseModel, Field, ValidationError

from . import metrics, telemetry
from .config import settings
from .errors import GatewayError
from .events import EventSink
from .plans import PLANS
from .priority import PriorityGate
from .ratelimit import RateLimiter
from .routing import Route, Router
from .security import Authenticator, Identity, check_admin, extract_key
from .service import Gateway
from .upstream import Upstream

log = logging.getLogger("gateway")


# ----------------------------------------------------------------- schemas
class AsrRequest(BaseModel):
    audio_seconds: float = Field(gt=0, le=600, description="Length of the audio clip")
    language: str = "hi-IN"


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(max_length=20_000)


class ChatRequest(BaseModel):
    messages: list[ChatMessage] = Field(min_length=1, max_length=100)
    max_tokens: int = Field(64, ge=1, le=1024)


class TtsRequest(BaseModel):
    text: str = Field(min_length=1, max_length=5000)
    voice: str = "meera"


class RouteConfig(BaseModel):
    stable: str = "v1"
    canary: str | None = None
    canary_pct: float = Field(0, ge=0, le=100)


# --------------------------------------------------------------- lifecycle
@asynccontextmanager
async def lifespan(app: FastAPI):
    redis = aioredis.from_url(settings.redis_url, decode_responses=True, max_connections=200)
    pool = await asyncpg.create_pool(settings.postgres_dsn, min_size=2, max_size=10)
    upstream = Upstream(settings.upstream_url, settings.upstream_timeout_s)
    sink = EventSink(redis, settings.stream_name, settings.stream_maxlen)
    sink.start()
    app.state.redis, app.state.pool = redis, pool
    app.state.router = Router(redis)
    app.state.gw = Gateway(
        auth=Authenticator(redis, pool),
        limiter=RateLimiter(redis),
        gate=PriorityGate(settings.gate_limit, settings.gate_max_queue),
        router=app.state.router,
        upstream=upstream,
        sink=sink,
    )

    grpc_server = None
    if settings.grpc_port:
        try:
            from .grpc_server import start_grpc

            grpc_server = await start_grpc(app.state.gw, settings.grpc_port)
        except ImportError:
            log.warning("gRPC stubs not generated; gRPC disabled (see README)")

    yield

    if grpc_server:
        await grpc_server.stop(grace=2)
    await sink.close()
    await upstream.close()
    await pool.close()
    await redis.aclose()


app = FastAPI(
    title="Inference Gateway",
    version="1.0.0",
    default_response_class=ORJSONResponse,
    lifespan=lifespan,
)
telemetry.setup(app)


@app.exception_handler(GatewayError)
async def gateway_error_handler(_: Request, exc: GatewayError):
    headers = dict(exc.headers)
    if exc.request_id:
        headers["X-Request-Id"] = exc.request_id
    return JSONResponse(exc.body(), status_code=exc.status, headers=headers)


# ------------------------------------------------------------- dependencies
async def identity(request: Request) -> Identity:
    return await request.app.state.gw.authenticate(extract_key(request.headers))


async def admin(request: Request) -> None:
    if not check_admin(request.headers.get("x-admin-token"), settings.admin_token):
        raise GatewayError(403, "forbidden", "Admin token required.")


async def _run(request: Request, ident: Identity, model: str, body: BaseModel, response: Response):
    result = await request.app.state.gw.infer(ident, model, body.model_dump(), "http")
    response.headers["X-Request-Id"] = result.request_id
    response.headers["X-Model-Version"] = result.version
    response.headers["X-RateLimit-Remaining"] = str(result.remaining)
    return result.body


# --------------------------------------------------------------- model APIs
@app.post("/v1/asr", tags=["models"])
async def asr(body: AsrRequest, request: Request, response: Response,
              ident: Identity = Depends(identity)):
    return await _run(request, ident, "asr", body, response)


@app.post("/v1/llm/chat", tags=["models"])
async def llm_chat(body: ChatRequest, request: Request, response: Response,
                   ident: Identity = Depends(identity)):
    return await _run(request, ident, "llm", body, response)


@app.post("/v1/tts", tags=["models"])
async def tts(body: TtsRequest, request: Request, response: Response,
              ident: Identity = Depends(identity)):
    return await _run(request, ident, "tts", body, response)


@app.websocket("/v1/llm/stream")
async def llm_stream(ws: WebSocket):
    """Send one ChatRequest JSON per turn; receive `{"token": ...}` frames then `{"done": true}`.

    Browsers can't set headers on WebSockets, so `?api_key=` is also accepted.
    """
    gw: Gateway = ws.app.state.gw
    key = extract_key(ws.headers) or ws.query_params.get("api_key")
    try:
        ident = await gw.authenticate(key)
    except GatewayError:
        await ws.close(code=4401)
        return
    await ws.accept()
    try:
        while True:
            msg = await ws.receive_json()
            try:
                req = ChatRequest.model_validate(msg)
            except ValidationError:
                await ws.send_json({"error": {"code": "invalid_request", "message": "Bad payload."}})
                continue
            try:
                async with aclosing(
                    gw.infer_stream(ident, "llm", req.model_dump(), "websocket")
                ) as stream:
                    async for chunk in stream:
                        await ws.send_json(chunk)
            except GatewayError as exc:
                await ws.send_json(exc.body())
    except WebSocketDisconnect:
        pass


# -------------------------------------------------------------- admin / ops
@app.get("/admin/routes", tags=["admin"], dependencies=[Depends(admin)])
async def get_routes(request: Request):
    router: Router = request.app.state.router
    out = {}
    for model in ("asr", "llm", "tts"):
        r = await router.get(model)
        out[model] = {"stable": r.stable, "canary": r.canary, "canary_pct": r.canary_pct}
    return out


@app.put("/admin/routes/{model}", tags=["admin"], dependencies=[Depends(admin)])
async def put_route(model: str, cfg: RouteConfig, request: Request):
    if model not in ("asr", "llm", "tts"):
        raise GatewayError(404, "unknown_model", f"Unknown model '{model}'.")
    await request.app.state.router.set(model, Route(cfg.stable, cfg.canary, cfg.canary_pct))
    return {"model": model, **cfg.model_dump()}


@app.get("/admin/plans", tags=["admin"], dependencies=[Depends(admin)])
async def get_plans():
    return {k: vars(v) for k, v in PLANS.items()}


@app.get("/healthz", tags=["ops"])
async def healthz():
    return {"status": "ok"}


@app.get("/readyz", tags=["ops"])
async def readyz(request: Request):
    try:
        await request.app.state.redis.ping()
        await request.app.state.pool.fetchval("SELECT 1")
    except Exception as exc:
        raise GatewayError(503, "not_ready", "Dependencies unavailable.") from exc
    return {"status": "ready"}


@app.get("/metrics", tags=["ops"], include_in_schema=False)
async def prometheus_metrics():
    payload, content_type = metrics.render()
    return Response(payload, media_type=content_type)


with contextlib.suppress(Exception):
    import uvloop  # noqa: F401  (uvicorn picks it up via --loop uvloop)
