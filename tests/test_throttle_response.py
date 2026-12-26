"""Retry-After cooldowns, lane-wide pause on throttle, and cooldown jitter."""

from __future__ import annotations

import asyncio
import logging
import math

import pytest

from hyperlimit import AdaptiveLimiter

from tests._fake_time import FakeTime, drain


def _limiter(fake: FakeTime, **kwargs) -> AdaptiveLimiter:
    defaults = dict(
        initial=8,
        floor=1,
        cap=12,
        cooldown_seconds=30.0,
        clock=fake.clock,
        sleep=fake.sleep,
    )
    defaults.update(kwargs)
    return AdaptiveLimiter(**defaults)


########## Retry-After as the cooldown ##########


def test_sane_retry_after_sets_the_cooldown_window() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.record_throttle(retry_after=10.0)  # 8 -> 4, window 10s
        fake.advance(11)
        await limiter.record_throttle()  # past the 10s window: cuts again
        await drain()

    asyncio.run(main())
    assert limiter.limit == 2


async def _resumes_after(fake: FakeTime, limiter: AdaptiveLimiter, seconds: float) -> None:
    waiter = asyncio.create_task(limiter.acquire())
    await drain()
    fake.advance(seconds - 1)
    await drain()
    assert not waiter.done()
    fake.advance(1)
    await drain()
    assert waiter.done()


@pytest.mark.parametrize("asked", [31.0, 61.0, 120.0, 600.0])
def test_admissions_resume_no_earlier_than_the_server_asked(asked: float) -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.record_throttle(retry_after=asked)
        await _resumes_after(fake, limiter, asked)

    asyncio.run(main())


def test_an_ask_above_max_retry_after_pauses_for_the_maximum_and_says_so(
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake = FakeTime()
    limiter = _limiter(fake, max_retry_after=90.0)

    async def main() -> None:
        await limiter.record_throttle(retry_after=3600.0)
        await _resumes_after(fake, limiter, 90.0)

    with caplog.at_level(logging.WARNING, logger="hyperlimit._limiter"):
        asyncio.run(main())
    assert "3600" in caplog.text
    assert "max_retry_after" in caplog.text


@pytest.mark.parametrize("asked", [None, 0.0, -2.0, math.nan, math.inf])
def test_an_ask_that_names_no_wait_falls_back_to_the_fixed_cooldown(asked: float | None) -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.record_throttle(retry_after=asked)
        await _resumes_after(fake, limiter, 30.0)

    asyncio.run(main())


def test_retry_after_within_window_is_absorbed() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.record_throttle(retry_after=20.0)  # 8 -> 4
        fake.advance(5)
        await limiter.record_throttle(retry_after=1.0)  # inside the 20s window
        await drain()

    asyncio.run(main())
    assert limiter.limit == 4


def test_a_longer_ask_inside_the_window_extends_the_pause_without_a_second_cut() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.record_throttle(retry_after=5.0)  # 8 -> 4
        fake.advance(1)
        await limiter.record_throttle(retry_after=20.0)
        await limiter.record_throttle(retry_after=2.0)
        await limiter.record_throttle()
        assert limiter.limit == 4
        await _resumes_after(fake, limiter, 20.0)

    asyncio.run(main())


def test_without_a_pause_later_asks_do_not_postpone_the_next_cut() -> None:
    fake = FakeTime()
    limiter = _limiter(fake, pause_on_throttle=False)

    async def main() -> None:
        await limiter.record_throttle(retry_after=10.0)  # 8 -> 4
        fake.advance(9)
        await limiter.record_throttle(retry_after=10.0)
        fake.advance(1)
        await limiter.record_throttle(retry_after=10.0)

    asyncio.run(main())
    assert limiter.limit == 2


########## lane-wide pause on throttle ##########


def test_throttle_pauses_new_admissions_until_the_window_ends() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)
    admitted: list[str] = []

    async def main() -> None:
        await limiter.record_throttle(retry_after=10.0)

        async def enter() -> None:
            async with limiter:
                admitted.append("in")

        task = asyncio.create_task(enter())
        await drain()
        assert admitted == []  # paused: no new admissions
        fake.advance(10.0)
        await drain()
        assert admitted == ["in"]  # waker fired, waiter admitted
        await task

    asyncio.run(main())


def test_pause_does_not_evict_permits_already_held() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.acquire()
        await limiter.record_throttle()
        assert limiter.active == 1  # held work keeps running
        await limiter.release()

    asyncio.run(main())


def test_pause_can_be_disabled() -> None:
    fake = FakeTime()
    limiter = _limiter(fake, pause_on_throttle=False)
    admitted: list[str] = []

    async def main() -> None:
        await limiter.record_throttle()

        async def enter() -> None:
            async with limiter:
                admitted.append("in")

        task = asyncio.create_task(enter())
        await drain()
        await task

    asyncio.run(main())
    assert admitted == ["in"]


def test_snapshot_reports_pause_state() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        assert limiter.snapshot()["paused"] is False
        await limiter.record_throttle(retry_after=10.0)
        assert limiter.snapshot()["paused"] is True
        fake.advance(10.0)
        await drain()
        assert limiter.snapshot()["paused"] is False

    asyncio.run(main())


########## jitter on the cooldown window ##########


def test_jitter_extends_the_window_via_injected_rng() -> None:
    fake = FakeTime()
    limiter = _limiter(fake, jitter=0.5, rng=lambda: 1.0)  # window * 1.5

    async def main() -> None:
        await limiter.record_throttle(retry_after=10.0)  # window = 15s
        fake.advance(11)
        await limiter.record_throttle()  # still inside the jittered window
        fake.advance(5)
        await limiter.record_throttle()  # past it: cuts again
        await drain()

    asyncio.run(main())
    assert limiter.limit == 2


def test_zero_jitter_is_the_default_and_changes_nothing() -> None:
    fake = FakeTime()
    limiter = _limiter(fake)

    async def main() -> None:
        await limiter.record_throttle(retry_after=10.0)
        await drain()
        assert fake.pending_sleeps == [10.0]

    asyncio.run(main())
