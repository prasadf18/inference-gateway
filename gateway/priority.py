"""A priority-aware concurrency gate.

Up to `limit` requests run at once. When the gateway is saturated, waiting
requests are admitted in (priority, arrival) order, so an enterprise request
overtakes queued free-tier requests. Slots are handed directly from `release()`
to the best waiter, so there is no thundering herd and no starvation within a
priority class.
"""

import asyncio
import heapq
import itertools


class GateFull(Exception):
    """The wait queue is full: shed load immediately."""


class GateTimeout(Exception):
    """Waited too long for a slot."""


class PriorityGate:
    def __init__(self, limit: int, max_queue: int):
        self._free = limit
        self._max_queue = max_queue
        self._heap: list[tuple[int, int, asyncio.Future]] = []
        self._seq = itertools.count()

    @property
    def waiting(self) -> int:
        return len(self._heap)

    async def acquire(self, priority: int, timeout: float) -> None:
        if self._free > 0:  # free > 0 implies nobody is waiting
            self._free -= 1
            return
        if len(self._heap) >= self._max_queue:
            raise GateFull
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        heapq.heappush(self._heap, (priority, next(self._seq), fut))
        try:
            await asyncio.wait_for(fut, timeout)
        except TimeoutError:
            raise GateTimeout from None
        except asyncio.CancelledError:
            # Caller went away. If we were already handed a slot, give it back.
            if fut.done() and not fut.cancelled():
                self.release()
            raise

    def release(self) -> None:
        while self._heap:
            _, _, fut = heapq.heappop(self._heap)
            if not fut.done():  # skip waiters that timed out or were cancelled
                fut.set_result(None)
                return
        self._free += 1
