"""Mock model fleet.

Stands in for GPU-backed ASR / LLM / TTS servers. It does no ML; it reproduces
what matters to a gateway: realistic (log-normal) latencies, token-by-token
streaming, per-version behaviour, and injectable failures for canary tests.

Env:
  LATENCY_SCALE   multiply all latencies (0.1 = 10x faster models)
  V2_ERROR_RATE   fraction of v2 requests that fail with 503
Runtime chaos:
  POST /_chaos {"v2_error_rate": 0.5}
"""

import asyncio
import math
import os
import random

import orjson
from fastapi import FastAPI, HTTPException
from fastapi.responses import ORJSONResponse, StreamingResponse

app = FastAPI(default_response_class=ORJSONResponse, docs_url=None, redoc_url=None)

SCALE = float(os.environ.get("LATENCY_SCALE", "1"))
CHAOS = {"v2_error_rate": float(os.environ.get("V2_ERROR_RATE", "0"))}
SPEED = {"v1": 1.0, "v2": 0.8}  # the new version is a bit faster

WORDS = (
    "the model answer is that context matters because order changes outcomes "
    "and systems should degrade gracefully under load while staying observable"
).split()


def _sleep_s(median_ms: float, version: str, sigma: float = 0.35) -> float:
    return median_ms * math.exp(random.gauss(0, sigma)) * SPEED.get(version, 1.0) * SCALE / 1000


def _maybe_fail(version: str) -> None:
    if version == "v2" and random.random() < CHAOS["v2_error_rate"]:
        raise HTTPException(503, "v2 backend unavailable")


@app.post("/_chaos")
async def chaos(cfg: dict):
    CHAOS["v2_error_rate"] = float(cfg.get("v2_error_rate", 0))
    return CHAOS


@app.get("/healthz")
async def healthz():
    return {"status": "ok"}


@app.post("/infer/{model}")
async def infer(model: str, body: dict):
    version = body.get("version", "v1")
    p = body.get("payload", {})
    _maybe_fail(version)

    if model == "asr":
        secs = float(p.get("audio_seconds", 5))
        await asyncio.sleep(_sleep_s(120 + 40 * min(secs, 30), version))
        n_words = max(1, int(secs * 2.5))
        return {
            "text": " ".join(random.choices(WORDS, k=n_words)),
            "language": p.get("language", "hi-IN"),
            "duration_s": secs,
            "usage": {"input_tokens": int(secs * 1000), "output_tokens": n_words},
        }

    if model == "tts":
        text = p.get("text", "")
        await asyncio.sleep(_sleep_s(100 + 0.4 * len(text), version))
        duration = len(text) * 0.06
        return {
            "voice": p.get("voice", "meera"),
            "audio_bytes": int(duration * 32000),
            "duration_s": round(duration, 2),
            "usage": {"input_tokens": len(text), "output_tokens": int(duration * 1000)},
        }

    if model == "llm":
        max_tokens = int(p.get("max_tokens", 64))
        n = min(max_tokens, random.randint(8, 64))
        await asyncio.sleep(_sleep_s(150, version) + n * 0.012 * SPEED.get(version, 1) * SCALE)
        prompt_tokens = sum(len(m.get("content", "").split()) for m in p.get("messages", []))
        return {
            "text": " ".join(random.choices(WORDS, k=n)),
            "usage": {"input_tokens": prompt_tokens, "output_tokens": n},
        }

    raise HTTPException(404, f"unknown model {model}")


@app.post("/stream/{model}")
async def stream(model: str, body: dict):
    if model != "llm":
        raise HTTPException(404, "streaming only supported for llm")
    version = body.get("version", "v1")
    p = body.get("payload", {})
    _maybe_fail(version)
    n = min(int(p.get("max_tokens", 64)), random.randint(8, 64))

    async def gen():
        await asyncio.sleep(_sleep_s(150, version))  # time to first token
        for _ in range(n):
            yield orjson.dumps({"token": random.choice(WORDS) + " "}) + b"\n"
            await asyncio.sleep(0.012 * SPEED.get(version, 1) * SCALE)
        yield orjson.dumps({"done": True, "output_tokens": n}) + b"\n"

    return StreamingResponse(gen(), media_type="application/x-ndjson")
