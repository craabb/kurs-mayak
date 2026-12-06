"""Monitoring wrappers for the worker's dependency ports."""

from collections.abc import Sequence
from datetime import datetime

from contracts import AssetPair, Quote
from monitoring import Monitoring
from ports import HistoryProvider, QuoteProvider, Scheduler


class ObservedQuoteProvider:
    def __init__(
        self, provider: QuoteProvider, monitoring: Monitoring, *, source: str = "quote_provider"
    ) -> None:
        self._provider = provider
        self._monitoring = monitoring
        self._source = source

    async def get_batch(self, pairs: Sequence[AssetPair]) -> Sequence[Quote]:
        pair_id = pairs[0].id if len(pairs) == 1 else None
        async with self._monitoring.operation(
            f"{self._source}_get_batch", dependency=self._source, pair_id=pair_id
        ):
            quotes = await self._provider.get_batch(pairs)
            if quotes:
                self._monitoring.quote_observed(min(q.quoted_at for q in quotes))
            return quotes


class ObservedHistoryProvider:
    def __init__(self, provider: HistoryProvider, monitoring: Monitoring) -> None:
        self._provider = provider
        self._monitoring = monitoring

    async def get_series_batch(self, *args, **kwargs):
        batch_method = getattr(self._provider, "get_series_batch", None)
        if batch_method is None:
            raise AttributeError("Underlying history provider has no batch method")
        async with self._monitoring.operation(
            "history_provider_get_series_batch", dependency="history_provider"
        ):
            return await batch_method(*args, **kwargs)

    async def get_series(
        self, pair: AssetPair, start: datetime, end: datetime
    ) -> Sequence[Quote]:
        async with self._monitoring.operation(
            "history_provider_get_series", dependency="history_provider", pair_id=pair.id
        ):
            return await self._provider.get_series(pair, start, end)


class ObservedScheduler:
    def __init__(self, scheduler: Scheduler, monitoring: Monitoring) -> None:
        self._scheduler = scheduler
        self._monitoring = monitoring

    async def tick(self) -> None:
        await self._scheduler.tick()
        self._monitoring.check_observed()