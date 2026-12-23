import asyncio

import pytest
from adaptation import GLOBAL_LIMIT, WINDOW_SIZE, AdaptiveLimiter, EndpointStats


def test_fast_responses_increase_limit_gradually_up_to_global_limit():
    stats = EndpointStats(3)
    for _ in range(2):
        stats.record(True, 100)
    assert stats.limit == 3
    stats.record(True, 100)
    assert stats.limit == 4
    for _ in range(100):
        stats.record(True, 100)
    assert stats.limit == GLOBAL_LIMIT
    assert len(stats.samples) == WINDOW_SIZE


@pytest.mark.parametrize("success,elapsed_ms", [(False, 100), (True, 2001)])
def test_failures_or_slow_responses_decrease_limit_to_one(success, elapsed_ms):
    stats = EndpointStats(3)
    stats.record(success, elapsed_ms)
    assert stats.limit == 2
    for _ in range(5):
        stats.record(success, elapsed_ms)
    assert stats.limit == 1


def test_exactly_thirty_percent_errors_does_not_reduce_limit():
    stats = EndpointStats(3)
    for _ in range(7):
        stats.record(True, 250)
    for _ in range(3):
        stats.record(False, 250)
    assert stats.limit == 3
    stats.record(False, 250)
    assert stats.limit == 2


def test_old_failures_leave_window_and_endpoint_can_recover():
    stats = EndpointStats(3)
    for _ in range(WINDOW_SIZE):
        stats.record(False, 100)
    assert stats.limit == 1
    for _ in range(WINDOW_SIZE):
        stats.record(True, 100)
    assert stats.success_rate == 1
    assert stats.limit == 2


def test_limit_is_shared_for_the_same_url_across_batches():
    async def check():
        limiter = AdaptiveLimiter()
        url = "http://example.test/profile"
        other_url = "http://example.test/inventory"
        first = limiter.new_batch([url, other_url], 1)
        second = limiter.new_batch([url, other_url], 3)
        endpoint = first.endpoints[url]
        assert second.endpoints[url] is endpoint
        assert first.endpoints[other_url] is not endpoint

        await limiter.acquire(first, endpoint)
        waiting = asyncio.create_task(limiter.acquire(second, endpoint))
        await asyncio.sleep(0)
        assert not waiting.done()
        await limiter.release(first, endpoint, (False, 100))
        await asyncio.wait_for(waiting, timeout=1)
        await limiter.release(second, endpoint, (True, 100))
        assert endpoint.snapshot()["success_rate"] == 0.5
        assert first.peak == second.peak == 1
        assert limiter.active == 0

    asyncio.run(check())


def test_global_limit_applies_across_batches_with_distinct_urls():
    async def check():
        limiter = AdaptiveLimiter()
        active = []
        for index in range(GLOBAL_LIMIT):
            url = f"http://example.test/{index}"
            batch = limiter.new_batch([url], 1)
            endpoint = batch.endpoints[url]
            await limiter.acquire(batch, endpoint)
            active.append((batch, endpoint))
        url = "http://example.test/extra"
        batch = limiter.new_batch([url], 1)
        endpoint = batch.endpoints[url]
        waiting = asyncio.create_task(limiter.acquire(batch, endpoint))
        await asyncio.sleep(0)
        assert not waiting.done()
        await limiter.release(*active.pop(), None)
        await asyncio.wait_for(waiting, timeout=1)
        await limiter.release(batch, endpoint, None)
        for batch, endpoint in active:
            await limiter.release(batch, endpoint, None)
        assert limiter.active == 0

    asyncio.run(check())
