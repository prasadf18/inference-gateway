"""Distributed token-bucket rate limiter.

The whole check-and-take is one Lua script so it is atomic across every
gateway worker and replica, and uses Redis' own clock so replicas never
disagree about time.
"""

import math

from redis.asyncio import Redis

from .errors import GatewayError
from .plans import PLANS

_LUA = """
local key   = KEYS[1]
local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local cost  = tonumber(ARGV[3])

local t   = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)

local d = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(d[1])
local ts = tonumber(d[2])
if tokens == nil then tokens = burst; ts = now end

tokens = math.min(burst, tokens + math.max(0, now - ts) * rate / 1000)

local allowed = 0
local retry_ms = 0
if tokens >= cost then
  tokens = tokens - cost
  allowed = 1
else
  retry_ms = math.ceil((cost - tokens) * 1000 / rate)
end

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, math.ceil(burst / rate * 1000) * 2 + 1000)
return {allowed, math.floor(tokens), retry_ms}
"""


class RateLimiter:
    def __init__(self, redis: Redis):
        self._script = redis.register_script(_LUA)

    async def check(self, tenant_id: int, plan_name: str, cost: int = 1) -> int:
        """Take `cost` tokens. Returns tokens remaining or raises a 429."""
        plan = PLANS[plan_name]
        allowed, remaining, retry_ms = await self._script(
            keys=[f"rl:{tenant_id}"], args=[plan.rate, plan.burst, cost]
        )
        if not allowed:
            retry_s = max(1, math.ceil(retry_ms / 1000))
            raise GatewayError(
                429,
                "rate_limited",
                f"Rate limit of {plan.rate:g} req/s exceeded for plan '{plan.name}'.",
                {"Retry-After": str(retry_s), "X-RateLimit-Remaining": "0"},
            )
        return int(remaining)
