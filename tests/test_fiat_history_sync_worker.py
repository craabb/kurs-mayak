"""Tests for FiatHistorySyncWorker and CompositeWorker."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import pytest

from bot import CompositeWorker
from contracts import AppError, AssetPair, ErrorCode, Quote, SeriesKind
from infrastructure.db.catalog import PAIRS
from infrastructure.providers.fiat_history import ProviderRateLimitError
from market import FiatHistorySyncWorker
from ports import UnitOfWork

FIAT_PAIRS = [
    AssetPair(p["id"], p["base_code"], p["quote_code"], p["kind"])  # type: ignore[arg-type]
    for p in PAIRS
    if p["kind"] == "fiat"
]
CRYPTO_BTC_USD = AssetPair(UUID(int=901), "BTC", "USD", "crypto")
NOW = datetime(2026, 12, 4, 18, 30, tzinfo=UTC)
CURRENT_HOUR = datetime(2026, 12, 4, 18, 0, tzinfo=UTC)


@dataclass
class FrozenClock:
    value: datetime = NOW

    def now(self) -> datetime:
        return self.value


class ManualScheduler:
    def __init__(self, ticks_before_stop: int = 1) -> None:
        self.ticks = 0
        self._limit = ticks_before_stop

    async def tick(self) -> None:
        if self.ticks >= self._limit:
            raise asyncio.CancelledError
        self.ticks += 1


@dataclass
class MemoryHistoryRepo:
    stored: dict[tuple[UUID, str, datetime], Quote] = field(default_factory=dict)
    saves: list[tuple[list[Quote], SeriesKind]] = field(default_factory=list)

    async def get_pair(self, pair_id: UUID) -> AssetPair | None:
        return None

    async def latest(
        self, pair_id: UUID, *, kind: SeriesKind, source: str | None = None
    ) -> Quote | None:
        return None

    async def get_series(
        self, pair_id: UUID, start: datetime, end: datetime, *, kind: SeriesKind
    ) -> Sequence[Quote]:
        if kind != "hour":
            return []
        items = [
            quote
            for (pid, _src, ts), quote in self.stored.items()
            if pid == pair_id and start <= ts <= end
        ]
        return sorted(items, key=lambda q: q.quoted_at)

    async def save(self, quotes: Sequence[Quote], *, kind: SeriesKind) -> None:
        items = list(quotes)
        self.saves.append((items, kind))
        for quote in items:
            self.stored[(quote.pair_id, quote.source, quote.quoted_at)] = quote


@dataclass
class MemoryUoW:
    quotes: MemoryHistoryRepo
    committed: int = 0
    alerts: object = None
    sessions: object = None
    outbox: object = None

    async def commit(self) -> None:
        self.committed += 1


@dataclass
class ScriptedHistoryProvider:
    clock: FrozenClock
    fail_rub: AppError | None = None
    empty_rub: bool = False
    batch_calls: list[tuple[list[AssetPair], datetime, datetime]] = field(default_factory=list)

    async def get_series(
        self, pair: AssetPair, start: datetime, end: datetime
    ) -> Sequence[Quote]:
        return await self.get_series_batch([pair], start, end)

    async def get_series_batch(
        self, pairs: Sequence[AssetPair], start: datetime, end: datetime
    ) -> Sequence[Quote]:
        self.batch_calls.append((list(pairs), start, end))
        if self.fail_rub is not None and any("RUB" in (p.base_code, p.quote_code) for p in pairs):
            raise self.fail_rub
        now = self.clock.now().astimezone(UTC)
        quotes: list[Quote] = []
        cursor = start.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        end_hour = end.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
        while cursor <= end_hour:
            for pair in pairs:
                if self.empty_rub and "RUB" in (pair.base_code, pair.quote_code):
                    continue
                quotes.append(Quote(pair.id, Decimal("95.5"), "scripted", cursor, now))
            cursor += timedelta(hours=1)
        return quotes


def _make_worker(
    clock: FrozenClock,
    repo: MemoryHistoryRepo,
    provider: ScriptedHistoryProvider,
    scheduler: ManualScheduler | None = None,
) -> tuple[FiatHistorySyncWorker, list[MemoryUoW]]:
    uows: list[MemoryUoW] = []

    @asynccontextmanager
    async def open_uow() -> AsyncIterator[UnitOfWork]:
        uow = MemoryUoW(quotes=repo)
        uows.append(uow)
        yield uow  # type: ignore[misc]

    async def load_pairs() -> Sequence[AssetPair]:
        return [*FIAT_PAIRS, CRYPTO_BTC_USD]

    worker = FiatHistorySyncWorker(
        provider,
        open_uow,
        clock,
        scheduler or ManualScheduler(),
        load_pairs,
    )
    return worker, uows


@pytest.mark.asyncio
async def test_startup_sync_backfills_30_days_of_fiat_pairs_in_one_batch() -> None:
    clock = FrozenClock()
    repo = MemoryHistoryRepo()
    provider = ScriptedHistoryProvider(clock)
    worker, uows = _make_worker(clock, repo, provider)

    assert await worker.sync_on_startup() is True
    assert len(provider.batch_calls) == 1
    pairs, start, end = provider.batch_calls[0]
    assert set(pairs) == set(FIAT_PAIRS)
    assert len(pairs) == len(FIAT_PAIRS)
    assert start == CURRENT_HOUR - timedelta(days=30)
    assert end == CURRENT_HOUR
    assert repo.saves[-1][1] == "hour"
    assert uows[-1].committed == 1


@pytest.mark.asyncio
async def test_startup_sync_skips_when_already_up_to_date_and_tails_when_behind() -> None:
    clock = FrozenClock()
    repo = MemoryHistoryRepo()
    provider = ScriptedHistoryProvider(clock)
    worker, _ = _make_worker(clock, repo, provider)

    await worker.sync_on_startup()
    provider.batch_calls.clear()

    # Fresh worker on already-populated DB up to CURRENT_HOUR makes 0 calls
    worker2, _ = _make_worker(clock, repo, provider)
    assert await worker2.sync_on_startup() is False
    assert provider.batch_calls == []

    # Advance 2 hours -> new worker only requests tail from previous hour to new hour
    clock.value = NOW + timedelta(hours=2)
    worker3, _ = _make_worker(clock, repo, provider)
    assert await worker3.sync_on_startup() is True
    assert len(provider.batch_calls) == 1
    _, start, end = provider.batch_calls[0]
    assert start == CURRENT_HOUR
    assert end == CURRENT_HOUR + timedelta(hours=2)


@pytest.mark.asyncio
async def test_step_syncs_once_per_closed_hour_and_respects_weekend_empty_rub() -> None:
    clock = FrozenClock()
    repo = MemoryHistoryRepo()
    provider = ScriptedHistoryProvider(clock)
    worker, _ = _make_worker(clock, repo, provider)

    await worker.sync_on_startup()
    provider.batch_calls.clear()

    # Same UTC hour -> step() skips
    clock.value = NOW + timedelta(minutes=15)
    assert await worker.step() is False
    assert provider.batch_calls == []

    # Next UTC hour -> step() syncs once, even if RUB returns empty (weekend)
    provider.empty_rub = True
    clock.value = CURRENT_HOUR + timedelta(hours=1, minutes=1)
    assert await worker.step() is True
    assert len(provider.batch_calls) == 1

    # Next 30s tick in same hour -> does NOT spam provider again
    clock.value = clock.value + timedelta(seconds=30)
    assert await worker.step() is False
    assert len(provider.batch_calls) == 1


@pytest.mark.asyncio
async def test_twelvedata_failure_preserves_bitstamp_sync_and_retries_after_cooldown() -> None:
    clock = FrozenClock()
    repo = MemoryHistoryRepo()
    provider = ScriptedHistoryProvider(
        clock,
        fail_rub=ProviderRateLimitError(
            "rate limited",
            correlation_id=UUID(int=1),
            retry_after_seconds=120.0,
        ),
    )
    worker, _ = _make_worker(clock, repo, provider)

    # Startup saves Bitstamp pairs despite Twelve Data failure
    assert await worker.sync_on_startup() is True
    saved_pair_ids = {q.pair_id for q in repo.stored.values()}
    bitstamp_ids = {p.id for p in FIAT_PAIRS if "RUB" not in (p.base_code, p.quote_code)}
    assert saved_pair_ids == bitstamp_ids

    # Within retry_after_seconds (120s), step() does not hit RUB again
    provider.batch_calls.clear()
    clock.value = NOW + timedelta(seconds=60)
    assert await worker.step() is False
    assert provider.batch_calls == []

    # After cooldown expires and Twelve Data recovers, RUB pairs are backfilled
    provider.fail_rub = None
    clock.value = NOW + timedelta(seconds=121)
    assert await worker.step() is True
    saved_pair_ids = {q.pair_id for q in repo.stored.values()}
    assert saved_pair_ids == {p.id for p in FIAT_PAIRS}


@pytest.mark.asyncio
async def test_composite_worker_runs_startup_and_scheduler_ticks() -> None:
    @dataclass
    class StubWorker:
        startup_calls: int = 0
        step_calls: int = 0
        result: bool = True

        async def sync_on_startup(self) -> bool:
            self.startup_calls += 1
            return self.result

        async def step(self) -> bool:
            self.step_calls += 1
            return self.result

    scheduler = ManualScheduler(ticks_before_stop=2)
    w1 = StubWorker(result=False)
    w2 = StubWorker(result=True)
    composite = CompositeWorker(scheduler, [w1, w2])

    with pytest.raises(asyncio.CancelledError):
        await composite.run_forever()

    assert w1.startup_calls == 1
    assert w2.startup_calls == 1
    assert w1.step_calls == 2
    assert w2.step_calls == 2
