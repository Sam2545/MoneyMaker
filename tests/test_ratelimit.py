import asyncio
import time

from moneymaker.ratelimit import TokenBucket


async def test_reads_leave_the_reserve_and_an_order_takes_it_at_once():
    b = TokenBucket(rate=5, capacity=5)
    for _ in range(3):                       # a position check: 3 reads in a burst
        await b.acquire(reserve=2)
    assert not b.try_acquire(reserve=2)      # a fourth read would eat the reserve
    t = time.monotonic()
    await b.acquire_first()                  # the order does not wait
    await b.acquire_first()                  # nor its unwind
    assert time.monotonic() - t < 0.01


async def test_an_order_goes_ahead_of_reads_waiting_for_tokens():
    b = TokenBucket(rate=20, capacity=2)
    await b.acquire()
    await b.acquire()
    done = []

    async def read(i):
        await b.acquire()
        done.append(f"read{i}")

    async def order():
        await b.acquire_first()
        done.append("order")

    reads = [asyncio.create_task(read(i)) for i in range(3)]
    await asyncio.sleep(0)
    await order()
    await asyncio.gather(*reads)
    assert done[0] == "order"
    assert done[1:] == ["read0", "read1", "read2"]
