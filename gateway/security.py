"""API-key authentication.

Keys are stored only as SHA-256 hashes. Lookups go through a short-lived Redis
cache (including negative results, so a flood of bad keys can't hammer
Postgres).
"""

import hashlib
import hmac
from dataclasses import dataclass

import asyncpg
import orjson
from redis.asyncio import Redis

from .errors import GatewayError

_POS_TTL = 60
_NEG_TTL = 10


@dataclass(frozen=True)
class Identity:
    tenant_id: int
    plan: str
    key_id: int


def hash_key(raw: str) -> str:
    return hashlib.sha256(raw.encode()).hexdigest()


def extract_key(headers) -> str | None:
    """Accepts `Authorization: Bearer <key>` or `X-API-Key: <key>`."""
    auth = headers.get("authorization")
    if auth and auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return headers.get("x-api-key")


def check_admin(token: str | None, expected: str) -> bool:
    return bool(token) and hmac.compare_digest(token, expected)


class Authenticator:
    def __init__(self, redis: Redis, pool: asyncpg.Pool):
        self._redis = redis
        self._pool = pool

    async def authenticate(self, raw_key: str | None) -> Identity:
        if not raw_key:
            raise GatewayError(
                401, "missing_api_key", "Provide an API key via 'Authorization: Bearer'."
            )
        digest = hash_key(raw_key)
        cache_key = f"key:{digest}"

        cached = await self._redis.get(cache_key)
        if cached is not None:
            data = orjson.loads(cached)
            if data is None:
                raise _invalid()
            return Identity(data["t"], data["p"], data["k"])

        row = await self._pool.fetchrow(
            """SELECT k.id AS key_id, t.id AS tenant_id, t.plan
               FROM api_keys k JOIN tenants t ON t.id = k.tenant_id
               WHERE k.key_hash = $1 AND k.active""",
            digest,
        )
        if row is None:
            await self._redis.set(cache_key, "null", ex=_NEG_TTL)
            raise _invalid()
        ident = Identity(row["tenant_id"], row["plan"], row["key_id"])
        await self._redis.set(
            cache_key,
            orjson.dumps({"t": ident.tenant_id, "p": ident.plan, "k": ident.key_id}),
            ex=_POS_TTL,
        )
        return ident


def _invalid() -> GatewayError:
    return GatewayError(401, "invalid_api_key", "The API key is invalid or revoked.")
