"""Request-log pipeline: gateway -> Redis Stream -> log consumer -> ClickHouse.

`emit()` is synchronous and O(1) so it never adds latency to a request. A
background task ships events to the stream in pipelined batches. If Redis is
slow and the buffer fills up we drop events (and count them) rather than
back-pressure the API: losing a log line is better than failing a request.
"""

import asyncio
import contextlib
from collections import deque

import orjson
from redis.asyncio import Redis

from . import metrics


class EventSink:
    def __init__(
        self,
        redis: Redis,
        stream: str,
        maxlen: int,
        batch: int = 500,
        interval: float = 0.05,
        max_buffer: int = 100_000,
    ):
        self._redis = redis
        self._stream = stream
        self._maxlen = maxlen
        self._batch = batch
        self._interval = interval
        self._max_buffer = max_buffer
        self._buf: deque[dict] = deque()
        self._wake = asyncio.Event()
        self._task: asyncio.Task | None = None
        self._closed = False

    def start(self) -> None:
        self._task = asyncio.create_task(self._run(), name="event-sink")

    def emit(self, event: dict) -> None:
        if len(self._buf) >= self._max_buffer:
            metrics.EVENTS_DROPPED.inc()
            return
        self._buf.append(event)
        if len(self._buf) >= self._batch:
            self._wake.set()

    async def _run(self) -> None:
        while not self._closed:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), self._interval)
            self._wake.clear()
            await self._flush()

    async def _flush(self) -> None:
        while self._buf:
            n = min(len(self._buf), self._batch)
            batch = [self._buf.popleft() for _ in range(n)]
            try:
                pipe = self._redis.pipeline(transaction=False)
                for ev in batch:
                    pipe.xadd(
                        self._stream,
                        {"d": orjson.dumps(ev).decode()},
                        maxlen=self._maxlen,
                        approximate=True,
                    )
                await pipe.execute()
            except Exception:
                metrics.EVENTS_DROPPED.inc(len(batch))
                return

    async def close(self) -> None:
        self._closed = True
        self._wake.set()
        if self._task:
            await self._task
        await self._flush()
