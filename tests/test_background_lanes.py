"""Background lanes: work nobody waits on yields to live callers on one quota.

Live callers draw from the shared limiter itself; the background lane holds a
share of it. Whenever the two compete, for a freed permit or for what a
throttle leaves, the background lane gives way first.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import pytest

from hyperlimit import AdaptiveLimiter, Lane, PartitionedLimiter

from tests._fake_time import FakeTime, drain


def _quota(
    fake: FakeTime, *, share: float = 0.75, **limiter_kwargs
) -> tuple[AdaptiveLimiter, Lane]:
    defaults = dict(
        initial=16,
        floor=3,
        cap=64,
        cooldown_seconds=30.0,
        clock=fake.clock,
        sleep=fake.sleep,
    )
    defaults.update(limiter_kwargs)
    live = AdaptiveLimiter(**defaults)
    return live, PartitionedLimiter(live, {"batch": share}, background=["batch"]).lane("batch")


class Callers:
    """Callers that hold their permit until told to finish, in the order they were admitted."""

    def __init__(self) -> None:
        self.admitted: list[str] = []
        self._finish: dict[str, asyncio.Event] = {}
        self._tasks: list[asyncio.Task[None]] = []

    def start(self, limiter: AdaptiveLimiter | Lane, *names: str) -> None:
        for name in names:
            self._finish[name] = asyncio.Event()
            self._tasks.append(asyncio.create_task(self._hold(limiter, name)))

    async def _hold(self, limiter: AdaptiveLimiter | Lane, name: str) -> None:
        async with limiter:
            self.admitted.append(name)
            await self._finish[name].wait()

    async def finish(self, *names: str) -> None:
        for name in names:
            self._finish[name].set()
        await drain()

    async def finish_all(self) -> None:
        for finish in self._finish.values():
            finish.set()
        await asyncio.gather(*self._tasks)


def _run(scenario: Callable[[Callers], Awaitable[None]]) -> None:
    async def main() -> None:
        callers = Callers()
        await scenario(callers)
        await callers.finish_all()

    asyncio.run(asyncio.wait_for(main(), 5))


def _names(prefix: str, count: int) -> list[str]:
    return [f"{prefix}{i}" for i in range(count)]


def test_a_live_caller_takes_a_freed_permit_ahead_of_background_callers_waiting_longer() -> None:
    fake = FakeTime()
    live, batch = _quota(fake, share=1.0, initial=4, floor=1)

    async def scenario(callers: Callers) -> None:
        callers.start(live, "holds0", "holds1")
        callers.start(batch, *_names("batch", 6))
        await drain()
        assert callers.admitted == ["holds0", "holds1", "batch0", "batch1"]

        callers.start(live, "live0", "live1")
        await drain()
        await callers.finish("holds0")
        await callers.finish("holds1")
        assert callers.admitted[4:] == ["live0", "live1"]

        await callers.finish("live0")
        assert callers.admitted[6:] == ["batch2"]

    _run(scenario)


def test_a_background_throttle_pauses_the_background_and_not_the_live_callers() -> None:
    fake = FakeTime()
    live, batch = _quota(fake)

    async def scenario(callers: Callers) -> None:
        await batch.record_throttle(retry_after=20.0)
        assert live.limit == 8
        assert not live.paused

        callers.start(batch, "batch0")
        callers.start(live, "live0", "live1")
        await drain()
        assert callers.admitted == ["live0", "live1"]

        fake.advance(20.0)
        await drain()
        assert callers.admitted == ["live0", "live1", "batch0"]

    _run(scenario)


def test_a_live_throttle_sheds_the_background_in_flight_before_it_pauses_live_callers() -> None:
    fake = FakeTime()
    live, batch = _quota(fake)

    async def scenario(callers: Callers) -> None:
        callers.start(live, "live0", "live1")
        callers.start(batch, "batch0", "batch1")
        await drain()

        await live.record_throttle(retry_after=20.0)
        await live.record_throttle(retry_after=20.0)
        assert live.limit == 8, "both calls in flight answer one storm: one cut"
        callers.start(batch, "batch2")
        callers.start(live, "live2")
        await drain()
        assert callers.admitted[4:] == ["live2"]

        await live.record_throttle(retry_after=5.0)
        assert live.limit == 4, "shedding the background was not enough"
        assert live.paused
        callers.start(live, "live3")
        await callers.finish("live0", "live1", "batch0")
        assert callers.admitted[5:] == [], "two of four permits are free and nobody is let in"

        fake.advance(5.0)
        await drain()
        assert callers.admitted[5:] == ["live3"], "the server's 5 s are over for live callers"

        fake.advance(14.0)
        await callers.finish("live2")
        assert callers.admitted[6:] == [], "the 20 s it asked for first still hold the background"
        fake.advance(1.0)
        await drain()
        assert callers.admitted[6:] == ["batch2"]

    _run(scenario)


def test_a_longer_ask_inside_the_window_holds_the_background_and_not_the_live_callers() -> None:
    fake = FakeTime()
    live, batch = _quota(fake)

    async def scenario(callers: Callers) -> None:
        await batch.record_throttle(retry_after=5.0)
        await batch.record_throttle(retry_after=20.0)
        assert live.limit == 8
        callers.start(batch, "batch0")
        callers.start(live, "live0")
        await drain()
        fake.advance(19.0)
        await drain()
        assert callers.admitted == ["live0"]
        fake.advance(1.0)
        await drain()
        assert callers.admitted == ["live0", "batch0"]

    _run(scenario)


def test_with_no_background_call_in_flight_a_live_throttle_pauses_live_callers() -> None:
    fake = FakeTime()
    live, _ = _quota(fake)

    async def scenario(callers: Callers) -> None:
        await live.record_throttle(retry_after=20.0)
        callers.start(live, "live0")
        await drain()
        assert live.paused
        assert callers.admitted == []

        fake.advance(20.0)
        await drain()
        assert callers.admitted == ["live0"]

    _run(scenario)


def test_background_calls_in_flight_at_a_cut_do_not_take_the_live_callers_part() -> None:
    fake = FakeTime()
    live, batch = _quota(fake)

    async def scenario(callers: Callers) -> None:
        callers.start(batch, *_names("batch", 20))
        await drain()
        assert len(callers.admitted) == 12

        await batch.record_throttle(retry_after=1.0)
        callers.start(live, *_names("live", 3))
        await drain()
        assert live.limit == 8
        assert callers.admitted[12:] == ["live0", "live1"], "8 less the background's new share of 6"

        fake.advance(1.0)
        await callers.finish(*_names("batch", 6))
        assert callers.admitted[14:] == [], "six background calls are still in flight"
        await callers.finish("batch6")
        assert callers.admitted[14:] == ["live2"]
        await callers.finish("batch7", "live0", "live1")
        assert callers.admitted[15:] == ["batch12", "batch13"]

    _run(scenario)


def test_background_callers_queued_before_a_cut_get_no_more_than_their_new_share() -> None:
    fake = FakeTime()
    live, batch = _quota(fake)

    async def scenario(callers: Callers) -> None:
        callers.start(live, *_names("live", 10))
        callers.start(batch, *_names("batch", 12))
        await drain()
        assert len(callers.admitted) == 16

        await batch.record_throttle(retry_after=1.0)
        fake.advance(1.0)
        await callers.finish("batch0", *_names("live", 10))
        assert live.active == 6, "of 8 permits, the two the background's share leaves stay free"

    _run(scenario)


def test_a_live_caller_cancelled_as_a_permit_frees_leaves_it_to_the_background() -> None:
    fake = FakeTime()
    live, batch = _quota(fake, share=1.0, initial=1, floor=1)

    async def scenario(callers: Callers) -> None:
        await live.acquire()
        callers.start(batch, "batch0")
        await drain()
        gives_up = asyncio.create_task(live.acquire())
        await drain()

        await live.release()
        gives_up.cancel()
        await drain()
        assert gives_up.cancelled()
        assert callers.admitted == ["batch0"]

    _run(scenario)


def test_the_last_live_caller_admitted_hands_what_is_left_to_the_background() -> None:
    fake = FakeTime()
    live, batch = _quota(fake, share=1.0, initial=1, floor=1, successes_per_increase=1)

    async def scenario(callers: Callers) -> None:
        callers.start(live, "live0")
        await drain()
        callers.start(batch, "batch0")
        callers.start(live, "live1")
        await drain()
        await live.record_success()
        await live.record_success()
        await drain()
        assert callers.admitted == ["live0", "live1", "batch0"], "three permits for three callers"

    _run(scenario)


def test_a_paused_background_queue_is_no_evidence_for_a_higher_limit() -> None:
    fake = FakeTime()
    live, batch = _quota(fake, successes_per_increase=1)

    async def scenario(callers: Callers) -> None:
        await batch.record_throttle(retry_after=20.0)
        callers.start(batch, *_names("batch", 30))
        callers.start(live, "live0")
        await drain()
        for _ in range(10):
            await live.record_success()
        assert live.limit == 8, "one call of 8 in flight says nothing about 9"

        callers.start(live, "live1", "live2", "live3")
        await drain()
        await live.record_success()
        assert live.limit == 9
        fake.advance(20.0)

    _run(scenario)


def test_halve_only_limiters_shed_nothing() -> None:
    fake = FakeTime()
    live, batch = _quota(fake, pause_on_throttle=False)

    async def scenario(callers: Callers) -> None:
        await batch.record_throttle()
        callers.start(batch, "batch0")
        callers.start(live, "live0")
        await drain()
        await live.record_throttle()
        assert live.limit == 8
        assert sorted(callers.admitted) == ["batch0", "live0"]

    _run(scenario)


def test_a_live_admission_costs_the_same_behind_any_background_queue() -> None:
    def clock_reads(queued: int) -> int:
        fake = FakeTime()
        reads = 0

        def clock() -> float:
            nonlocal reads
            reads += 1
            return fake.now

        live, batch = _quota(fake, clock=clock)

        async def main() -> int:
            await batch.record_throttle(retry_after=1.0)
            fake.advance(1.0)
            tasks = [asyncio.create_task(batch.acquire()) for _ in range(queued)]
            await drain()
            before = reads
            async with live:
                await drain()
            await drain()
            spent = reads - before
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            return spent

        return asyncio.run(main())

    assert clock_reads(500) == clock_reads(5_000)


def test_a_background_lane_must_be_one_of_the_shares() -> None:
    limiter = AdaptiveLimiter(initial=4, floor=1, cap=8)
    with pytest.raises(ValueError, match="nightly"):
        PartitionedLimiter(limiter, {"batch": 0.5}, background=["nightly"])
