import asyncio
from collections import deque
from dataclasses import dataclass, field

WINDOW_SIZE = 20
GLOBAL_LIMIT = 12
GROWTH_SAMPLES = 3


@dataclass
class EndpointStats:
    limit: int
    samples: deque[tuple[bool, float]] = field(
        default_factory=lambda: deque(maxlen=WINDOW_SIZE)
    )
    active: int = 0
    healthy_streak: int = 0

    @property
    def success_rate(self) -> float:
        return sum(success for success, _ in self.samples) / len(self.samples)

    @property
    def average_ms(self) -> float:
        return sum(ms for _, ms in self.samples) / len(self.samples)

    def record(self, success: bool, elapsed_ms: float) -> None:
        self.samples.append((success, elapsed_ms))
        if self.success_rate < 0.70 or self.average_ms > 2000:
            self.limit = max(1, self.limit - 1)
            self.healthy_streak = 0
        elif (
            success and elapsed_ms < 200
            and self.success_rate >= 0.90 and self.average_ms < 200
        ):
            self.healthy_streak += 1
            if self.healthy_streak == GROWTH_SAMPLES:
                self.limit = min(GLOBAL_LIMIT, self.limit + 1)
                self.healthy_streak = 0
        else:
            self.healthy_streak = 0

    def snapshot(self) -> dict:
        return {
            "success_rate": round(self.success_rate, 4),
            "avg_ms": round(self.average_ms, 2),
            "adjusted_concurrency": self.limit,
        }


@dataclass
class AdaptiveBatch:
    endpoints: dict[str, EndpointStats]
    active: int = 0
    peak: int = 0

    @property
    def limit(self) -> int:
        return max(endpoint.limit for endpoint in self.endpoints.values())


class AdaptiveLimiter:
    def __init__(self) -> None:
        self.endpoints: dict[str, EndpointStats] = {}
        self.active = 0
        self.condition = asyncio.Condition()

    def new_batch(self, urls: list[str], initial_limit: int) -> AdaptiveBatch:
        for url in dict.fromkeys(urls):
            if url not in self.endpoints:
                self.endpoints[url] = EndpointStats(min(initial_limit, GLOBAL_LIMIT))
        return AdaptiveBatch({url: self.endpoints[url] for url in urls})

    async def acquire(
        self, batch: AdaptiveBatch, endpoint: EndpointStats
    ) -> None:
        async with self.condition:
            await self.condition.wait_for(
                lambda: self.active < GLOBAL_LIMIT
                and batch.active < batch.limit
                and endpoint.active < endpoint.limit
            )
            self.active += 1
            batch.active += 1
            batch.peak = max(batch.peak, batch.active)
            endpoint.active += 1

    async def release(
        self, batch: AdaptiveBatch, endpoint: EndpointStats, sample: tuple[bool, float] | None
    ) -> None:
        async with self.condition:
            if sample is not None:
                endpoint.record(*sample)
            self.active -= 1
            batch.active -= 1
            endpoint.active -= 1
            self.condition.notify_all()
