"""Redis Stream -> ClickHouse log shipper.

Uses a consumer group so you can run several of these for throughput, and
only XACKs after ClickHouse has accepted the batch, so a crash re-delivers
instead of losing events (at-least-once). On start it first drains its own
pending list.
"""

import asyncio
import logging
import os
import time
from datetime import UTC, datetime

import clickhouse_connect
import orjson
import redis.asyncio as aioredis
from redis.exceptions import ResponseError

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
log = logging.getLogger("log_consumer")

REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
STREAM = os.environ.get("EVENT_STREAM", "requests")
GROUP = os.environ.get("CONSUMER_GROUP", "clickhouse-writers")
CONSUMER = os.environ.get("CONSUMER_NAME", os.uname().nodename if hasattr(os, "uname") else "c1")
BATCH = int(os.environ.get("BATCH_SIZE", "5000"))

CH_HOST = os.environ.get("CLICKHOUSE_HOST", "localhost")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CH_USER = os.environ.get("CLICKHOUSE_USER", "gateway")
CH_PASSWORD = os.environ.get("CLICKHOUSE_PASSWORD", "gateway")
CH_DB = os.environ.get("CLICKHOUSE_DB", "gateway")

COLUMNS = [
    "ts", "request_id", "tenant_id", "plan", "model", "version", "protocol", "status",
    "latency_ms", "queue_ms", "upstream_ms", "ttft_ms", "input_units", "output_units",
    "error", "canary", "fallback",
]  # fmt: skip


def to_row(ev: dict) -> list:
    ev["ts"] = datetime.fromtimestamp(ev["ts"], tz=UTC)
    ev["request_id"] = _uuid(ev["request_id"])
    return [ev[c] for c in COLUMNS]


def _uuid(hex_id: str):
    import uuid

    return uuid.UUID(hex_id)


async def main() -> None:
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    ch = clickhouse_connect.get_client(
        host=CH_HOST, port=CH_PORT, username=CH_USER, password=CH_PASSWORD, database=CH_DB
    )
    try:
        await r.xgroup_create(STREAM, GROUP, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise

    log.info("consuming %s as %s/%s -> clickhouse %s:%s", STREAM, GROUP, CONSUMER, CH_HOST, CH_PORT)
    read_id = "0"  # first drain our pending entries, then switch to new ones
    total, window_start, window_n = 0, time.monotonic(), 0

    while True:
        resp = await r.xreadgroup(GROUP, CONSUMER, {STREAM: read_id}, count=BATCH, block=1000)
        entries = resp[0][1] if resp else []
        if not entries:
            read_id = ">"
            continue

        ids = [e[0] for e in entries]
        rows = []
        for _, fields in entries:
            try:
                rows.append(to_row(orjson.loads(fields["d"])))
            except Exception:
                log.exception("dropping malformed event")

        while True:  # retry until ClickHouse accepts the batch
            try:
                if rows:
                    await asyncio.to_thread(ch.insert, "request_logs", rows, column_names=COLUMNS)
                await r.xack(STREAM, GROUP, *ids)
                break
            except Exception:
                log.exception("clickhouse insert failed; retrying in 2s")
                await asyncio.sleep(2)

        total += len(rows)
        window_n += len(rows)
        if time.monotonic() - window_start >= 5:
            rate = window_n / (time.monotonic() - window_start)
            log.info("inserted=%d total=%d rate=%.0f ev/s", window_n, total, rate)
            window_start, window_n = time.monotonic(), 0


if __name__ == "__main__":
    asyncio.run(main())
