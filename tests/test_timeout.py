"""Per-item timeout on map, filter, flat_map and for_each."""

import asyncio
import gc

import pytest

from pipestage import stream

MODES = [(1, True), (3, True), (3, False)]


async def hang(x: int) -> int:
    await asyncio.sleep(30)
    return x


async def quick(x: int) -> int:
    await asyncio.sleep(0.001)
    return x


@pytest.mark.parametrize("concurrency,ordered", MODES)
@pytest.mark.parametrize("method", ["map", "filter", "flat_map"])
async def test_stage_timeout_raises(method, concurrency, ordered):
    s = getattr(stream(range(5)), method)(
        hang, concurrency=concurrency, ordered=ordered, timeout=0.02
    )
    async with asyncio.timeout(5):
        with pytest.raises(TimeoutError):
            await s.collect()


@pytest.mark.parametrize("concurrency,ordered", MODES)
async def test_for_each_timeout_raises(concurrency, ordered):
    async with asyncio.timeout(5):
        with pytest.raises(TimeoutError):
            await stream(range(5)).for_each(
                hang, concurrency=concurrency, ordered=ordered, timeout=0.02
            )


@pytest.mark.parametrize("concurrency,ordered", MODES)
async def test_fast_items_unaffected(concurrency, ordered):
    result = await (
        stream(range(20))
        .map(quick, concurrency=concurrency, ordered=ordered, timeout=5)
        .collect()
    )
    assert sorted(result) == list(range(20))


async def test_filter_and_flat_map_results_with_timeout():
    async def is_even(x: int) -> bool:
        return x % 2 == 0

    async def twice(x: int) -> list[int]:
        return [x, x]

    result = await (
        stream(range(5))
        .filter(is_even, concurrency=2, timeout=5)
        .flat_map(twice, concurrency=2, timeout=5)
        .collect()
    )
    assert result == [0, 0, 2, 2, 4, 4]


async def test_sync_fn_with_timeout():
    assert await stream([1, 2]).map(lambda x: x * 2, timeout=1).collect() == [2, 4]


@pytest.mark.parametrize("ordered", [True, False])
async def test_waiting_for_a_slot_does_not_count(ordered):
    """Window is 4 tasks but only 2 slots, so items queue for longer than a
    single call takes. Counting the queue time would trip the timeout."""

    async def work(x: int) -> int:
        await asyncio.sleep(0.2)
        return x

    result = await (
        stream(range(4))
        .map(work, concurrency=2, ordered=ordered, timeout=0.35)
        .collect()
    )
    assert sorted(result) == [0, 1, 2, 3]


@pytest.mark.parametrize("ordered", [True, False])
async def test_timeout_cancels_inflight_tasks(ordered):
    started: list[int] = []
    cancelled: list[int] = []

    async def work(x: int) -> int:
        started.append(x)
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            cancelled.append(x)
            raise
        return x

    with pytest.raises(TimeoutError):
        await (
            stream(range(10))
            .map(work, concurrency=3, ordered=ordered, timeout=0.05)
            .collect()
        )
    await asyncio.sleep(0.01)
    assert sorted(cancelled) == sorted(started)
    assert len(started) < 10


async def test_timeout_error_raised_by_fn_is_unchanged():
    err = TimeoutError("from fn")

    async def fail(x: int) -> int:
        raise err

    with pytest.raises(TimeoutError) as info:
        await stream([1]).map(fail, timeout=5).collect()
    assert info.value is err


@pytest.mark.parametrize("value", [0, -1, float("nan")])
@pytest.mark.parametrize("method", ["map", "filter", "flat_map"])
def test_invalid_timeout(method, value):
    with pytest.raises(ValueError, match="timeout"):
        getattr(stream([1]), method)(quick, timeout=value)


async def test_invalid_timeout_for_each():
    with pytest.raises(ValueError, match="timeout"):
        await stream([1]).for_each(quick, timeout=0)


async def test_simultaneous_timeouts_leave_no_unretrieved_errors():
    """Several ordered tasks time out together. Only the first is raised, the
    others must not surface as "Task exception was never retrieved"."""
    reported: list[dict] = []
    asyncio.get_running_loop().set_exception_handler(
        lambda _, context: reported.append(context)
    )

    with pytest.raises(TimeoutError):
        await stream(range(10)).map(hang, concurrency=5, timeout=0.02).collect()
    await asyncio.sleep(0.01)
    gc.collect()
    assert reported == []
