"""Version routing with percentage-based canary rollout.

Route config lives in Redis (`route:<model>`), so it can be changed at runtime
via the admin API, with no redeploy and the same view across every replica.
Workers cache it for a couple of seconds to keep Redis off the hot path.
"""

import random
import time
from dataclasses import dataclass

from redis.asyncio import Redis


@dataclass(frozen=True)
class Route:
    stable: str = "v1"
    canary: str | None = None
    canary_pct: float = 0.0  # 0..100


@dataclass(frozen=True)
class Pick:
    version: str
    canary: bool
    stable: str


def choose(route: Route, roll: float) -> Pick:
    """`roll` is uniform in [0, 100). Pure so it is trivial to unit-test."""
    if route.canary and roll < route.canary_pct:
        return Pick(route.canary, True, route.stable)
    return Pick(route.stable, False, route.stable)


class Router:
    CACHE_TTL = 2.0

    def __init__(self, redis: Redis):
        self._redis = redis
        self._cache: dict[str, tuple[float, Route]] = {}

    async def get(self, model: str) -> Route:
        now = time.monotonic()
        hit = self._cache.get(model)
        if hit and hit[0] > now:
            return hit[1]
        raw = await self._redis.hgetall(f"route:{model}")
        route = (
            Route(
                stable=raw.get("stable", "v1"),
                canary=raw.get("canary") or None,
                canary_pct=float(raw.get("canary_pct", 0)),
            )
            if raw
            else Route()
        )
        self._cache[model] = (now + self.CACHE_TTL, route)
        return route

    async def pick(self, model: str) -> Pick:
        return choose(await self.get(model), random.random() * 100)

    async def set(self, model: str, route: Route) -> None:
        await self._redis.hset(
            f"route:{model}",
            mapping={
                "stable": route.stable,
                "canary": route.canary or "",
                "canary_pct": route.canary_pct,
            },
        )
        self._cache.pop(model, None)
