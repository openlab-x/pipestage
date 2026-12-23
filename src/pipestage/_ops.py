from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterable, AsyncIterator, Callable, Iterable
from typing import Any

from ._utils import _coerce, _try_aclose, to_async_iter

_SKIP: Any = object()
_END: Any = object()


def _discard_error(task: asyncio.Task[Any]) -> None:
    # only the first failure is raised; reading the others stops asyncio from
    # logging "Task exception was never retrieved" for each of them
    if not task.cancelled():
        task.exception()


def _cancel_all(tasks: Iterable[asyncio.Task[Any]]) -> None:
    # synchronous — safe to call from inside an async generator's except/finally block
    # (awaiting inside those blocks is unreliable when the frame is closed externally)
    for t in tasks:
        if t.done():
            _discard_error(t)
        else:
            t.add_done_callback(_discard_error)
            t.cancel()


async def _map_serial(
    source: AsyncIterable[Any], fn: Callable[..., Any]
) -> AsyncIterator[Any]:
    async for item in source:
        yield await _coerce(fn, item)


async def _feed(
    source: AsyncIterable[Any],
    room: asyncio.Semaphore,
    spawn: Callable[[Any], None],
    finish: Callable[[BaseException | None], None],
) -> None:
    # Pulls the source in its own task, so a slow source never holds back
    # results that are already finished. `room` caps how far it runs ahead.
    it = source.__aiter__()
    error: BaseException | None = None
    try:
        while True:
            await room.acquire()
            try:
                item = await it.__anext__()
            except StopAsyncIteration:
                break
            spawn(item)
    except BaseException as exc:
        error = exc
    finish(error)
    await _try_aclose(it)


async def _map_ordered(
    source: AsyncIterable[Any], fn: Callable[..., Any], concurrency: int
) -> AsyncIterator[Any]:
    # Sliding window: at most concurrency * 2 items pulled but not yet consumed.
    # Tasks are queued in input order and awaited from the front.
    sem = asyncio.Semaphore(concurrency)
    room = asyncio.Semaphore(concurrency * 2)
    tasks: deque[asyncio.Task[Any]] = deque()
    # a task per item, then the source error or None once the source ends
    queue: asyncio.Queue[asyncio.Task[Any] | BaseException | None] = asyncio.Queue()

    async def bounded(item: Any) -> Any:
        async with sem:
            return await _coerce(fn, item)

    def spawn(item: Any) -> None:
        task = asyncio.create_task(bounded(item))
        tasks.append(task)
        queue.put_nowait(task)

    feeder = asyncio.create_task(_feed(source, room, spawn, queue.put_nowait))
    try:
        while True:
            entry = await queue.get()
            if entry is None:
                return
            if isinstance(entry, BaseException):
                raise entry
            tasks.popleft()
            yield await entry
            room.release()
    except BaseException:
        _cancel_all([feeder, *tasks])
        raise


async def _map_unordered(
    source: AsyncIterable[Any], fn: Callable[..., Any], concurrency: int
) -> AsyncIterator[Any]:
    # Sliding window, same as _map_ordered, but results are pushed to a queue
    # as tasks complete so they can be emitted out of order as they're ready.
    sem = asyncio.Semaphore(concurrency)
    room = asyncio.Semaphore(concurrency * 2)
    tasks: set[asyncio.Task[Any]] = set()
    result_q: asyncio.Queue[tuple[BaseException | None, Any]] = asyncio.Queue()
    exhausted = False
    pending = 0

    async def worker(item: Any) -> None:
        try:
            async with sem:
                val = await _coerce(fn, item)
        except BaseException as exc:
            result_q.put_nowait((exc, None))
        else:
            result_q.put_nowait((None, val))

    def spawn(item: Any) -> None:
        nonlocal pending
        pending += 1
        task = asyncio.create_task(worker(item))
        tasks.add(task)
        task.add_done_callback(tasks.discard)

    def finish(error: BaseException | None) -> None:
        nonlocal exhausted
        exhausted = True
        # also wakes the consumer if it is waiting with nothing left to come
        result_q.put_nowait((error, _END))

    feeder = asyncio.create_task(_feed(source, room, spawn, finish))
    try:
        while pending > 0 or not exhausted:
            exc, val = await result_q.get()
            if exc is not None:
                raise exc
            if val is _END:
                continue
            pending -= 1
            yield val
            room.release()
    except BaseException:
        _cancel_all([feeder, *tasks])
        raise


def _with_timeout(fn: Callable[..., Any], timeout: float) -> Callable[..., Any]:
    # runs inside the semaphore, so waiting for a free slot does not count
    async def call(item: Any) -> Any:
        async with asyncio.timeout(timeout):
            return await _coerce(fn, item)

    return call


def map_stage(
    source: AsyncIterable[Any],
    fn: Callable[..., Any],
    concurrency: int,
    ordered: bool,
    timeout: float | None = None,
) -> AsyncIterator[Any]:
    if timeout is not None:
        fn = _with_timeout(fn, timeout)
    if concurrency == 1:
        return _map_serial(source, fn)
    if ordered:
        return _map_ordered(source, fn, concurrency)
    return _map_unordered(source, fn, concurrency)


async def filter_stage(
    source: AsyncIterable[Any],
    pred: Callable[..., Any],
    concurrency: int,
    ordered: bool,
    timeout: float | None = None,
) -> AsyncIterator[Any]:
    # reuse map_stage for concurrency/ordering logic; sentinel drops non-matching items
    async def apply(item: Any) -> Any:
        return item if await _coerce(pred, item) else _SKIP

    async for result in map_stage(source, apply, concurrency, ordered, timeout):
        if result is not _SKIP:
            yield result


async def batch_stage(
    source: AsyncIterable[Any], size: int
) -> AsyncIterator[list[Any]]:
    buf: list[Any] = []
    async for item in source:
        buf.append(item)
        if len(buf) >= size:
            yield buf
            buf = []
    if buf:
        yield buf


async def take_stage(source: AsyncIterable[Any], n: int) -> AsyncIterator[Any]:
    it = source.__aiter__()
    try:
        if n <= 0:
            return
        count = 0
        async for item in it:
            yield item
            count += 1
            if count >= n:
                break
    finally:
        await _try_aclose(it)


async def throttle_stage(
    source: AsyncIterable[Any], interval: float
) -> AsyncIterator[Any]:
    # Each item gets a slot `interval` after the previous slot. Following the
    # schedule rather than sleeping a fixed time keeps the average rate exact
    # on coarse timers, and idle time is never saved up into a burst.
    loop = asyncio.get_running_loop()
    next_slot = loop.time()
    async for item in source:
        now = loop.time()
        slot = max(now, next_slot)
        if slot > now:
            await asyncio.sleep(slot - now)
        next_slot = slot + interval
        yield item


async def debounce_stage(
    source: AsyncIterable[Any], wait: float
) -> AsyncIterator[Any]:
    # Holds the newest item and emits it once `wait` seconds pass with no newer
    # one. The source is pulled in its own task so the quiet period can be
    # timed while waiting for it. When the source ends the held item is
    # emitted right away.
    room = asyncio.Semaphore(1)
    queue: asyncio.Queue[tuple[BaseException | None, Any]] = asyncio.Queue()

    def spawn(item: Any) -> None:
        queue.put_nowait((None, item))

    def finish(error: BaseException | None) -> None:
        queue.put_nowait((error, _END))

    feeder = asyncio.create_task(_feed(source, room, spawn, finish))
    held: Any = _END
    try:
        while True:
            quiet = False
            if held is _END:
                exc, val = await queue.get()
            else:
                try:
                    async with asyncio.timeout(wait):
                        exc, val = await queue.get()
                except TimeoutError:
                    quiet = True
            if quiet:
                item, held = held, _END
                yield item
                continue
            if exc is not None:
                raise exc
            if val is _END:
                if held is not _END:
                    yield held
                return
            held = val
            room.release()
    except BaseException:
        _cancel_all([feeder])
        raise


async def flat_map_stage(
    source: AsyncIterable[Any],
    fn: Callable[..., Any],
    concurrency: int,
    ordered: bool,
    timeout: float | None = None,
) -> AsyncIterator[Any]:
    async for sub in map_stage(source, fn, concurrency, ordered, timeout):
        async for item in to_async_iter(sub):
            yield item
