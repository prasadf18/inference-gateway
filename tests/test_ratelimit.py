"""Integration test: needs a real Redis (Lua script). Skipped if none is reachable."""

import asyncio
import os
import uuid

import pytest
import redis.asyncio as aioredis

from gateway.errors import GatewayError
from gateway.ratelimit import RateLimiter

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6380/0")


@pytest.fixture
async def redis_client():
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    try:
        await r.ping()
    except Exception:
        pytest.skip("redis not available")
    yield r
    await r.aclose()


async def test_free_plan_burst_then_429(redis_client):
    limiter = RateLimiter(redis_client)
    tenant = uuid.uuid4().int % 10**9  # unique bucket per test run
    for _ in range(10):  # free plan burst = 10
        await limiter.check(tenant, "free")
    with pytest.raises(GatewayError) as exc:
        await limiter.check(tenant, "free")
    assert exc.value.status == 429
    assert int(exc.value.headers["Retry-After"]) >= 1


async def test_tokens_refill_over_time(redis_client):
    limiter = RateLimiter(redis_client)
    tenant = uuid.uuid4().int % 10**9
    for _ in range(10):
        await limiter.check(tenant, "free")
    await asyncio.sleep(0.5)  # 5 req/s * 0.5s ~= 2 tokens back
    await limiter.check(tenant, "free")


async def test_buckets_are_per_tenant(redis_client):
    limiter = RateLimiter(redis_client)
    a, b = uuid.uuid4().int % 10**9, uuid.uuid4().int % 10**9
    for _ in range(10):
        await limiter.check(a, "free")
    await limiter.check(b, "free")  # b is unaffected by a's exhaustion
