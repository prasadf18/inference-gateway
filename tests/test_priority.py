import asyncio

import pytest

from gateway.priority import GateFull, GateTimeout, PriorityGate


async def test_fast_path_when_capacity_available():
    gate = PriorityGate(limit=2, max_queue=10)
    await gate.acquire(2, timeout=1)
    await gate.acquire(2, timeout=1)
    assert gate.waiting == 0


async def test_higher_priority_overtakes_queued_lower_priority():
    gate = PriorityGate(limit=1, max_queue=10)
    await gate.acquire(2, timeout=1)  # holds the only slot
    order: list[str] = []

    async def worker(name: str, prio: int):
        await gate.acquire(prio, timeout=2)
        order.append(name)
        gate.release()

    free = asyncio.create_task(worker("free", 2))
    await asyncio.sleep(0.01)  # free-tier request queues first...
    ent = asyncio.create_task(worker("enterprise", 0))
    await asyncio.sleep(0.01)  # ...then an enterprise request arrives

    gate.release()
    await asyncio.gather(free, ent)
    assert order == ["enterprise", "free"]


async def test_fifo_within_same_priority():
    gate = PriorityGate(limit=1, max_queue=10)
    await gate.acquire(1, timeout=1)
    order: list[int] = []

    async def worker(i: int):
        await gate.acquire(1, timeout=2)
        order.append(i)
        gate.release()

    tasks = []
    for i in range(5):
        tasks.append(asyncio.create_task(worker(i)))
        await asyncio.sleep(0.005)
    gate.release()
    await asyncio.gather(*tasks)
    assert order == [0, 1, 2, 3, 4]


async def test_sheds_load_when_queue_full():
    gate = PriorityGate(limit=1, max_queue=1)
    await gate.acquire(1, timeout=1)
    waiter = asyncio.create_task(gate.acquire(1, timeout=1))
    await asyncio.sleep(0.01)
    with pytest.raises(GateFull):
        await gate.acquire(1, timeout=1)
    gate.release()
    await waiter


async def test_timeout_does_not_leak_a_slot():
    gate = PriorityGate(limit=1, max_queue=10)
    await gate.acquire(1, timeout=1)
    with pytest.raises(GateTimeout):
        await gate.acquire(1, timeout=0.05)
    gate.release()  # the timed-out waiter must be skipped, slot returned
    await gate.acquire(1, timeout=0.05)  # would time out if the slot leaked
