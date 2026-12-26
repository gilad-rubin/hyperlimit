"""TokenBudget: a continuous-refill tokens-per-minute bucket beside the permits."""

from __future__ import annotations

import asyncio

import pytest

from hyperlimit import TokenBudget

from tests._fake_time import FakeTime, drain


def test_spend_within_budget_is_immediate() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)

    async def main() -> None:
        await budget.spend(1000)
        await budget.spend(2000)

    asyncio.run(main())
    assert budget.available == 3000


def test_spend_waits_for_refill_when_the_bucket_runs_dry() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)  # 100 tokens/s
    done: list[str] = []

    async def main() -> None:
        await budget.spend(6000)  # bucket empty

        async def spender() -> None:
            await budget.spend(500)
            done.append("spent")

        task = asyncio.create_task(spender())
        await drain()
        assert done == []
        fake.advance(5.0)  # refills exactly 500
        await drain()
        assert done == ["spent"]
        await task

    asyncio.run(main())


def test_refill_never_exceeds_capacity() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)

    async def main() -> None:
        await budget.spend(1000)
        fake.advance(3600)
        await budget.spend(0)  # touch to refill

    asyncio.run(main())
    assert budget.available == 6000


def test_oversized_request_admits_at_full_bucket_and_debts_forward() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)
    done: list[str] = []

    async def main() -> None:
        await budget.spend(9000)  # bigger than a full bucket: admitted, debt -3000
        assert budget.available == -3000

        async def spender() -> None:
            await budget.spend(100)
            done.append("spent")

        task = asyncio.create_task(spender())
        await drain()
        assert done == []  # the debt delays followers
        fake.advance(31.0)  # 3000 debt + 100 tokens at 100/s
        await drain()
        assert done == ["spent"]
        await task

    asyncio.run(main())


def test_adjust_reconciles_estimate_with_actual_usage() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)

    async def main() -> None:
        await budget.spend(2000)  # estimated
        budget.adjust(500)  # actual was 1500: refund the difference

    asyncio.run(main())
    assert budget.available == 4500


def test_rejects_a_nonpositive_rate() -> None:
    with pytest.raises(ValueError):
        TokenBudget(0)


@pytest.mark.parametrize(("tokens", "wait"), [(3000, 30), (6000, 60), (9000, 60)])
def test_small_arrivals_never_overtake_a_large_request_that_asked_first(
    tokens: float, wait: int
) -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)  # 100 tokens/s
    admitted: list[str] = []

    async def spender(name: str, tokens: float) -> None:
        await budget.spend(tokens)
        admitted.append(name)

    async def small_stream() -> None:
        while True:
            await spender("small", 100)

    async def main() -> None:
        await budget.spend(6000)  # bucket empty
        large = asyncio.create_task(spender("large", tokens))
        await drain()
        streams = [asyncio.create_task(small_stream()) for _ in range(2)]
        for _ in range(wait - 1):
            fake.advance(1.0)
            await drain()
        assert admitted == []
        fake.advance(1.0)
        await drain()
        assert admitted == ["large"]
        fake.advance(1.0 + max(0, tokens - 6000) / 100)
        await drain()
        assert admitted == ["large", "small"]  # and the small ones go on after it
        await large
        for stream in streams:
            stream.cancel()

    asyncio.run(main())


def test_a_refund_admits_the_waiting_request_at_once() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)

    async def main() -> None:
        await budget.spend(6000)
        waiting = asyncio.create_task(budget.spend(3000))
        await drain()
        budget.adjust(2000)
        await drain()
        assert not waiting.done()  # still 1000 short
        budget.adjust(1000)
        await drain()
        assert waiting.done()

    asyncio.run(main())
    assert budget.available == 0


def test_a_cancelled_wait_leaves_the_queue_to_the_next_request() -> None:
    fake = FakeTime()
    budget = TokenBudget(6000, clock=fake.clock, sleep=fake.sleep)

    async def main() -> None:
        await budget.spend(6000)
        large = asyncio.create_task(budget.spend(6000))
        await drain()
        small = asyncio.create_task(budget.spend(100))
        await drain()
        large.cancel()
        await drain()
        fake.advance(1.0)
        await drain()
        assert large.cancelled()
        assert small.done()

    asyncio.run(main())
    assert budget.available == 0
