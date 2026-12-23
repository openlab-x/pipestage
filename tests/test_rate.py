"""throttle, debounce, and concurrent stages fed by a slow source."""

import asyncio
import time

import pytest

from pipestage import stream

BOTH = pytest.mark.parametrize("ordered", [True, False])


async def same(x: int) -> int:
    return x


async def test_throttle_keeps_items_and_order():
    assert await stream(range(10)).throttle(1000).collect() == list(range(10))


async def test_throttle_empty():
    assert await stream([]).throttle(1).collect() == []


async def test_throttle_first_item_is_immediate():
    async with asyncio.timeout(1):
        assert await stream([1, 2]).throttle(1, per=60).first() == 1


async def test_throttle_limits_rate():
    start = time.perf_counter()
    await stream(range(11)).throttle(50).collect()
    # 10 gaps of 20ms, small allowance for timer resolution
    assert time.perf_counter() - start >= 0.18


async def test_throttle_per():
    start = time.perf_counter()
    await stream(range(5)).throttle(5, per=0.25).collect()
    assert time.perf_counter() - start >= 0.18


async def test_throttle_does_not_burst_after_idle():
    async def source():
        yield 0
        await asyncio.sleep(0.3)
        for i in range(1, 4):
            yield i

    times = []
    async for _ in stream(source()).throttle(20):
        times.append(time.perf_counter())
    # items 1 to 3 arrive together after the pause but stay spaced out
    assert times[3] - times[1] >= 0.08


async def test_throttle_limits_concurrent_starts():
    starts: list[float] = []

    async def work(x: int) -> int:
        starts.append(time.perf_counter())
        await asyncio.sleep(0.1)
        return x

    result = await stream(range(8)).throttle(40).map(work, concurrency=8).collect()
    assert result == list(range(8))
    assert starts[-1] - starts[0] >= 0.155


@pytest.mark.parametrize("value", [0, -1, float("nan")])
def test_throttle_validation(value):
    with pytest.raises(ValueError, match="rate"):
        stream([1]).throttle(value)
    with pytest.raises(ValueError, match="per"):
        stream([1]).throttle(1, per=value)


@BOTH
async def test_slow_source_does_not_hold_back_results(ordered):
    async def source():
        yield 1
        await asyncio.sleep(30)
        yield 2

    s = stream(source()).map(same, concurrency=4, ordered=ordered)
    async with asyncio.timeout(2):
        assert await s.first() == 1


@BOTH
async def test_slow_consumer_bounds_pulled_items(ordered):
    pulled = 0

    async def source():
        nonlocal pulled
        for i in range(1000):
            pulled += 1
            yield i

    s = stream(source()).map(same, concurrency=2, ordered=ordered)
    it = s.__aiter__()
    for _ in range(3):
        await it.__anext__()
        await asyncio.sleep(0.02)
    # window of 4, plus the 2 items already handed back for more
    assert pulled <= 6
    await s.aclose()


@BOTH
async def test_source_error_propagates(ordered):
    async def source():
        yield 1
        raise RuntimeError("source")

    async with asyncio.timeout(2):
        with pytest.raises(RuntimeError, match="source"):
            await stream(source()).map(same, concurrency=3, ordered=ordered).collect()


@BOTH
async def test_fn_raising_cancelled_does_not_hang(ordered):
    async def cancel(x: int) -> int:
        raise asyncio.CancelledError

    async with asyncio.timeout(2):
        with pytest.raises(asyncio.CancelledError):
            await stream([1]).map(cancel, concurrency=2, ordered=ordered).collect()


@BOTH
async def test_aclose_leaves_no_tasks_behind(ordered):
    before = asyncio.all_tasks()

    async def slow(x: int) -> int:
        await asyncio.sleep(0.01 if x == 0 else 30)
        return x

    s = (
        stream(range(100))
        .throttle(500)
        .map(slow, concurrency=3, ordered=ordered)
        .map(same, concurrency=3, ordered=ordered)
    )
    async with asyncio.timeout(2):
        await s.__aiter__().__anext__()
    await s.aclose()
    await asyncio.sleep(0.05)
    assert asyncio.all_tasks() == before


@BOTH
async def test_cancelling_the_consumer_cleans_up(ordered):
    before = asyncio.all_tasks()

    async def hang(x: int) -> int:
        await asyncio.sleep(30)
        return x

    consumer = asyncio.create_task(
        stream(range(100)).map(hang, concurrency=3, ordered=ordered).collect()
    )
    await asyncio.sleep(0.02)
    consumer.cancel()
    with pytest.raises(asyncio.CancelledError):
        await consumer
    await asyncio.sleep(0.02)
    assert asyncio.all_tasks() == before


def timed(*steps):
    """Source that yields each (delay, item) after sleeping delay seconds."""

    async def source():
        for delay, item in steps:
            await asyncio.sleep(delay)
            yield item

    return source()


async def test_debounce_keeps_last_of_each_burst():
    src = timed((0, 1), (0.01, 2), (0.01, 3), (0.2, 4), (0.01, 5), (0.2, 6))
    assert await stream(src).debounce(0.08).collect() == [3, 5, 6]


async def test_debounce_emits_held_item_when_source_ends():
    start = time.perf_counter()
    assert await stream([1, 2, 3]).debounce(10).collect() == [3]
    assert time.perf_counter() - start < 1


async def test_debounce_emits_after_quiet_period():
    async def source():
        yield 1
        await asyncio.sleep(30)
        yield 2

    start = time.perf_counter()
    async with asyncio.timeout(2):
        assert await stream(source()).debounce(0.05).first() == 1
    assert time.perf_counter() - start >= 0.04


async def test_debounce_empty_and_none_items():
    assert await stream([]).debounce(0.01).collect() == []
    assert await stream([None]).debounce(0.01).collect() == [None]


async def test_debounce_source_error_propagates():
    async def source():
        yield 1
        raise RuntimeError("source")

    with pytest.raises(RuntimeError, match="source"):
        await stream(source()).debounce(0.01).collect()


async def test_debounce_timeout_error_from_source_is_not_swallowed():
    async def source():
        yield 1
        raise TimeoutError("source")

    with pytest.raises(TimeoutError, match="source"):
        await stream(source()).debounce(5).collect()


async def test_debounce_aclose_leaves_no_tasks_behind():
    before = asyncio.all_tasks()

    async def source():
        yield 1
        await asyncio.sleep(0.2)
        yield 2
        await asyncio.sleep(30)

    s = stream(source()).debounce(0.05)
    async with asyncio.timeout(2):
        assert await s.__aiter__().__anext__() == 1
    await s.aclose()
    await asyncio.sleep(0.02)
    assert asyncio.all_tasks() == before


@pytest.mark.parametrize("value", [0, -1, float("nan")])
def test_debounce_validation(value):
    with pytest.raises(ValueError, match="seconds"):
        stream([1]).debounce(value)
