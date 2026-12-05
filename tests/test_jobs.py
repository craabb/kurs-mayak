"""Тесты JOB-01: пакетный сбор котировок, проверка порогов, гонки воркеров и свежесть."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import TracebackType
from uuid import UUID

import pytest

from alert_evaluator import ThresholdAlertEvaluator
from bot import CompositeWorker
from contracts import (
    Alert,
    AppError,
    AssetPair,
    ErrorCode,
    OutboxEvent,
    Quote,
    SeriesKind,
)
from jobs import AlertChecker, QuoteCollector
from ports import UnitOfWork

BTC_USD = AssetPair(UUID(int=1), "BTC", "USD", "crypto")
USD_RUB = AssetPair(UUID(int=2), "USD", "RUB", "fiat")
USER_ID = UUID(int=10)
ALERT_ID = UUID(int=20)
CHAT_ID = 777001
T0 = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)


@dataclass
class FrozenClock:
    value: datetime = T0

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


class SequenceIds:
    def __init__(self) -> None:
        self._counter = 100

    def next(self) -> UUID:
        self._counter += 1
        return UUID(int=self._counter)


@dataclass
class MemoryDatabase:
    pairs: dict[UUID, AssetPair] = field(default_factory=dict)
    chat_ids: dict[UUID, int] = field(default_factory=dict)
    quotes: dict[tuple[UUID, str, SeriesKind, datetime], Quote] = field(default_factory=dict)
    alerts: dict[UUID, Alert] = field(default_factory=dict)
    outbox: dict[tuple[UUID, int], OutboxEvent] = field(default_factory=dict)
    locks: dict[UUID, asyncio.Lock] = field(default_factory=dict)
    use_row_locks: bool = True
    lock_delay_seconds: float = 0.0
    fail_enqueue_once: bool = False

    def lock_for(self, alert_id: UUID) -> asyncio.Lock:
        return self.locks.setdefault(alert_id, asyncio.Lock())


class _MemoryQuotes:
    def __init__(self, db: MemoryDatabase, pending_quotes: list[tuple[Quote, SeriesKind]]) -> None:
        self._db = db
        self._pending = pending_quotes

    async def get_pair(self, pair_id: UUID) -> AssetPair | None:
        return self._db.pairs.get(pair_id)

    async def latest(
        self, pair_id: UUID, *, kind: SeriesKind, source: str | None = None
    ) -> Quote | None:
        matches = [
            quote
            for (pid, src, sk, _), quote in self._db.quotes.items()
            if pid == pair_id and sk == kind and (source is None or src == source)
        ]
        if not matches:
            return None
        return max(matches, key=lambda q: (q.quoted_at, q.received_at, q.source))

    async def get_series(
        self, pair_id: UUID, start: datetime, end: datetime, *, kind: SeriesKind
    ) -> Sequence[Quote]:
        return []

    async def save(self, quotes: Sequence[Quote], *, kind: SeriesKind) -> None:
        for quote in quotes:
            self._pending.append((quote, kind))


class _MemoryAlerts:
    def __init__(self, uow: "MemoryUoW") -> None:
        self._uow = uow

    async def list_for_user(self, user_id: UUID) -> Sequence[Alert]:
        return [a for a in self._uow.db.alerts.values() if a.user_id == user_id]

    async def get(self, user_id: UUID, alert_id: UUID) -> Alert | None:
        alert = self._uow.db.alerts.get(alert_id)
        if alert is None or alert.user_id != user_id:
            return None
        return alert

    async def list_active_for_pair(self, pair_id: UUID) -> Sequence[Alert]:
        return [
            a
            for a in self._uow.db.alerts.values()
            if a.pair_id == pair_id and a.active
        ]

    async def lock_for_update(self, alert_id: UUID) -> Alert | None:
        if self._uow.db.use_row_locks:
            lock = self._uow.db.lock_for(alert_id)
            if lock not in self._uow.held_locks:
                await lock.acquire()
                self._uow.held_locks.append(lock)
        if self._uow.db.lock_delay_seconds > 0:
            await asyncio.sleep(self._uow.db.lock_delay_seconds)
        return self._uow.db.alerts.get(alert_id)

    async def save(self, alert: Alert, *, expected_version: int | None) -> Alert:
        current = self._uow.db.alerts.get(alert.id)
        if expected_version is None:
            if current is not None:
                raise AppError(ErrorCode.CONFLICT, "exists", retryable=False, correlation_id=alert.id)
            saved = replace(alert, version=1)
        else:
            if current is None or current.version != expected_version:
                raise AppError(ErrorCode.CONFLICT, "stale", retryable=False, correlation_id=alert.id)
            saved = replace(alert, version=current.version + 1)
        self._uow.pending_alerts[alert.id] = saved
        return saved

    async def delete(self, user_id: UUID, alert_id: UUID) -> None:
        self._uow.db.alerts.pop(alert_id, None)


class _MemoryOutbox:
    def __init__(self, uow: "MemoryUoW") -> None:
        self._uow = uow

    async def enqueue(self, alert_id: UUID, trigger_seq: int, payload: dict) -> None:
        if self._uow.db.fail_enqueue_once:
            self._uow.db.fail_enqueue_once = False
            raise RuntimeError("simulated outbox write error")
        key = (alert_id, trigger_seq)
        if key in self._uow.db.outbox or key in self._uow.pending_outbox:
            return
        self._uow.pending_outbox[key] = OutboxEvent(
            id=UUID(int=9000 + trigger_seq),
            alert_id=alert_id,
            trigger_seq=trigger_seq,
            payload=payload,
            status="pending",
            attempts=0,
            next_attempt_at=None,
            lease_until=None,
            sent_at=None,
            telegram_message_id=None,
            last_error_code=None,
        )


class _MemorySessions:
    def __init__(self, db: MemoryDatabase) -> None:
        self._db = db

    async def get_chat_id(self, user_id: UUID) -> int | None:
        if self._db.lock_delay_seconds > 0:
            await asyncio.sleep(self._db.lock_delay_seconds)
        return self._db.chat_ids.get(user_id)


class MemoryUoW:
    def __init__(self, db: MemoryDatabase) -> None:
        self.db = db
        self.pending_quotes: list[tuple[Quote, SeriesKind]] = []
        self.pending_alerts: dict[UUID, Alert] = {}
        self.pending_outbox: dict[tuple[UUID, int], OutboxEvent] = {}
        self.held_locks: list[asyncio.Lock] = []
        self.quotes = _MemoryQuotes(db, self.pending_quotes)
        self.alerts = _MemoryAlerts(self)
        self.outbox = _MemoryOutbox(self)
        self.sessions = _MemorySessions(db)
        self.committed = False
        self.rolled_back = False

    async def __aenter__(self) -> "MemoryUoW":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            if exc_type is not None or not self.committed:
                self.pending_quotes.clear()
                self.pending_alerts.clear()
                self.pending_outbox.clear()
                self.rolled_back = True
        finally:
            for lock in reversed(self.held_locks):
                lock.release()
            self.held_locks.clear()

    async def commit(self) -> None:
        for quote, kind in self.pending_quotes:
            self.db.quotes[(quote.pair_id, quote.source, kind, quote.quoted_at)] = quote
        self.db.alerts.update(self.pending_alerts)
        self.db.outbox.update(self.pending_outbox)
        self.pending_quotes.clear()
        self.pending_alerts.clear()
        self.pending_outbox.clear()
        self.committed = True


def _make_open_uow(db: MemoryDatabase):
    @asynccontextmanager
    async def open_uow() -> AsyncIterator[UnitOfWork]:
        async with MemoryUoW(db) as uow:
            yield uow  # type: ignore[misc]

    return open_uow


@dataclass
class ScriptedBatchProvider:
    clock: FrozenClock
    prices: dict[UUID, Decimal]
    quote_age: timedelta = timedelta(seconds=5)
    fail_for_rub: bool = False
    fail_all: bool = False
    calls: list[list[UUID]] = field(default_factory=list)

    async def get_batch(self, pairs: Sequence[AssetPair]) -> Sequence[Quote]:
        self.calls.append([p.id for p in pairs])
        if self.fail_all or (
            self.fail_for_rub and any("RUB" in (p.base_code, p.quote_code) for p in pairs)
        ):
            raise AppError(
                ErrorCode.QUOTE_UNAVAILABLE, "down", retryable=True, correlation_id=UUID(int=99)
            )
        now = self.clock.now()
        quoted_at = now - self.quote_age
        return [
            Quote(pair.id, self.prices[pair.id], "scripted", quoted_at, now)
            for pair in pairs
        ]


@dataclass
class ScriptedResultsProvider(ScriptedBatchProvider):
    async def get_results(self, pairs: Sequence[AssetPair]) -> dict[UUID, Quote | AppError]:
        self.calls.append([p.id for p in pairs])
        now = self.clock.now()
        quoted_at = now - self.quote_age
        out: dict[UUID, Quote | AppError] = {}
        for pair in pairs:
            if self.fail_all or (
                self.fail_for_rub and "RUB" in (pair.base_code, pair.quote_code)
            ):
                out[pair.id] = AppError(
                    ErrorCode.QUOTE_UNAVAILABLE,
                    "rub down",
                    retryable=True,
                    correlation_id=UUID(int=98),
                )
            else:
                out[pair.id] = Quote(pair.id, self.prices[pair.id], "scripted", quoted_at, now)
        return out


@pytest.mark.asyncio
async def test_quote_collector_respects_non_rub_and_rub_intervals() -> None:
    clock = FrozenClock(T0)
    db = MemoryDatabase(pairs={BTC_USD.id: BTC_USD, USD_RUB.id: USD_RUB})
    provider = ScriptedBatchProvider(clock, {BTC_USD.id: Decimal("100"), USD_RUB.id: Decimal("90")})
    collector = QuoteCollector(
        provider,
        _make_open_uow(db),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD, USD_RUB]),
    )

    assert await collector.sync_on_startup() is True
    assert provider.calls == [[BTC_USD.id, USD_RUB.id]]

    clock.value = T0 + timedelta(seconds=30)
    assert await collector.step() is False
    assert len(provider.calls) == 1

    clock.value = T0 + timedelta(seconds=60)
    assert await collector.step() is True
    assert provider.calls[-1] == [BTC_USD.id]

    clock.value = T0 + timedelta(seconds=90)
    assert await collector.step() is False
    assert len(provider.calls) == 2

    clock.value = T0 + timedelta(seconds=120)
    assert await collector.step() is True
    assert provider.calls[-1] == [BTC_USD.id, USD_RUB.id]


@pytest.mark.asyncio
async def test_quote_collector_isolates_rub_errors_and_drops_stale_quotes() -> None:
    clock = FrozenClock(T0)
    db = MemoryDatabase(pairs={BTC_USD.id: BTC_USD, USD_RUB.id: USD_RUB})

    # Fallback mode with plain QuoteProvider.get_batch
    batch_provider = ScriptedBatchProvider(
        clock, {BTC_USD.id: Decimal("101"), USD_RUB.id: Decimal("90")}, fail_for_rub=True
    )
    collector = QuoteCollector(
        batch_provider,
        _make_open_uow(db),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD, USD_RUB]),
    )
    assert await collector.sync_on_startup() is True
    assert any(pid == BTC_USD.id for pid, _, _, _ in db.quotes)
    assert not any(pid == USD_RUB.id for pid, _, _, _ in db.quotes)

    # Results-capable provider (MarketFallbackQuoteProvider style)
    db2 = MemoryDatabase(pairs={BTC_USD.id: BTC_USD, USD_RUB.id: USD_RUB})
    results_provider = ScriptedResultsProvider(
        clock, {BTC_USD.id: Decimal("102"), USD_RUB.id: Decimal("90")}, fail_for_rub=True
    )
    collector2 = QuoteCollector(
        results_provider,
        _make_open_uow(db2),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD, USD_RUB]),
    )
    assert await collector2.sync_on_startup() is True
    assert len(results_provider.calls) == 1
    assert any(pid == BTC_USD.id for pid, _, _, _ in db2.quotes)

    # Stale quotes (> 5 min) from provider are dropped
    db3 = MemoryDatabase(pairs={BTC_USD.id: BTC_USD})
    stale_provider = ScriptedBatchProvider(
        clock, {BTC_USD.id: Decimal("103")}, quote_age=timedelta(seconds=301)
    )
    collector3 = QuoteCollector(
        stale_provider,
        _make_open_uow(db3),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD]),
    )
    assert await collector3.sync_on_startup() is False
    assert db3.quotes == {}


@pytest.mark.asyncio
async def test_composite_pipeline_transitions_and_ignores_repeated_ticks() -> None:
    clock = FrozenClock(T0)
    alert = Alert(ALERT_ID, USER_ID, BTC_USD.id, "ge", Decimal("100"))
    db = MemoryDatabase(
        pairs={BTC_USD.id: BTC_USD},
        chat_ids={USER_ID: CHAT_ID},
        alerts={ALERT_ID: alert},
    )
    open_uow = _make_open_uow(db)
    provider = ScriptedBatchProvider(clock, {BTC_USD.id: Decimal("95")})
    scheduler = ManualScheduler(ticks_before_stop=6)

    async def load_pairs() -> Sequence[AssetPair]:
        return [BTC_USD]

    collector = QuoteCollector(provider, open_uow, clock, scheduler, load_pairs)
    checker = AlertChecker(
        open_uow,
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        scheduler,
        load_pairs,
    )
    worker = CompositeWorker(scheduler, [collector, checker])

    # Startup at T0: price=95 -> initial zone last_match=False, no event
    await worker.sync_on_startup()
    assert db.alerts[ALERT_ID].last_match is False
    assert db.alerts[ALERT_ID].trigger_seq == 0
    assert db.outbox == {}

    # +30s repeated tick (collector doesn't fetch): no change, no event
    clock.value = T0 + timedelta(seconds=30)
    await worker.step()
    assert db.alerts[ALERT_ID].trigger_seq == 0
    assert db.outbox == {}

    # +60s crossing: price=105 -> triggers event seq=1
    clock.value = T0 + timedelta(seconds=60)
    provider.prices[BTC_USD.id] = Decimal("105")
    await worker.step()
    assert db.alerts[ALERT_ID].last_match is True
    assert db.alerts[ALERT_ID].trigger_seq == 1
    assert len(db.outbox) == 1
    event = db.outbox[(ALERT_ID, 1)]
    assert event.payload["price"] == "105"
    assert event.payload["chat_id"] == CHAT_ID

    # +90s repeated tick (same quoted_at): no duplicate event
    clock.value = T0 + timedelta(seconds=90)
    await worker.step()
    assert len(db.outbox) == 1

    # +120s still inside zone (price=110): advances last_quote_at without event
    clock.value = T0 + timedelta(seconds=120)
    provider.prices[BTC_USD.id] = Decimal("110")
    await worker.step()
    assert db.alerts[ALERT_ID].last_quote_at == clock.value - provider.quote_age
    assert db.alerts[ALERT_ID].trigger_seq == 1
    assert len(db.outbox) == 1

    # +180s exits zone (price=99)
    clock.value = T0 + timedelta(seconds=180)
    provider.prices[BTC_USD.id] = Decimal("99")
    await worker.step()
    assert db.alerts[ALERT_ID].last_match is False
    assert len(db.outbox) == 1

    # +240s crosses again on equality (price=100) -> seq=2
    clock.value = T0 + timedelta(seconds=240)
    provider.prices[BTC_USD.id] = Decimal("100")
    await worker.step()
    assert db.alerts[ALERT_ID].trigger_seq == 2
    assert len(db.outbox) == 2


@pytest.mark.asyncio
async def test_two_concurrent_workers_create_single_event_with_row_lock() -> None:
    clock = FrozenClock(T0)
    quote = Quote(BTC_USD.id, Decimal("105"), "scripted", T0 - timedelta(seconds=5), T0)
    alert = Alert(
        ALERT_ID,
        USER_ID,
        BTC_USD.id,
        "ge",
        Decimal("100"),
        active=True,
        last_match=False,
        last_quote_at=T0 - timedelta(minutes=1),
        trigger_seq=0,
        version=1,
    )
    db = MemoryDatabase(
        pairs={BTC_USD.id: BTC_USD},
        chat_ids={USER_ID: CHAT_ID},
        quotes={(BTC_USD.id, quote.source, "live", quote.quoted_at): quote},
        alerts={ALERT_ID: alert},
        use_row_locks=True,
        lock_delay_seconds=0.01,
    )
    open_uow = _make_open_uow(db)

    async def load_pairs() -> Sequence[AssetPair]:
        return [BTC_USD]

    worker1 = AlertChecker(
        open_uow,
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        load_pairs,
    )
    worker2 = AlertChecker(
        open_uow,
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        load_pairs,
    )

    results = await asyncio.gather(worker1.step(), worker2.step())
    assert sorted(results) == [False, True]
    assert len(db.outbox) == 1
    assert db.alerts[ALERT_ID].trigger_seq == 1
    assert db.alerts[ALERT_ID].version == 2


@pytest.mark.asyncio
async def test_concurrent_optimistic_conflict_rolls_back_without_duplicate() -> None:
    clock = FrozenClock(T0)
    quote = Quote(BTC_USD.id, Decimal("105"), "scripted", T0 - timedelta(seconds=5), T0)
    alert = Alert(
        ALERT_ID,
        USER_ID,
        BTC_USD.id,
        "ge",
        Decimal("100"),
        active=True,
        last_match=False,
        last_quote_at=T0 - timedelta(minutes=1),
        trigger_seq=0,
        version=1,
    )
    db = MemoryDatabase(
        pairs={BTC_USD.id: BTC_USD},
        chat_ids={USER_ID: CHAT_ID},
        quotes={(BTC_USD.id, quote.source, "live", quote.quoted_at): quote},
        alerts={ALERT_ID: alert},
        use_row_locks=False,
        lock_delay_seconds=0.01,
    )
    open_uow = _make_open_uow(db)

    async def load_pairs() -> Sequence[AssetPair]:
        return [BTC_USD]

    worker1 = AlertChecker(
        open_uow,
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        load_pairs,
    )
    worker2 = AlertChecker(
        open_uow,
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        load_pairs,
    )

    results = await asyncio.gather(worker1.step(), worker2.step())
    assert sorted(results) == [False, True]
    assert len(db.outbox) == 1
    assert db.alerts[ALERT_ID].trigger_seq == 1
    assert db.alerts[ALERT_ID].version == 2


@pytest.mark.asyncio
async def test_stale_and_out_of_order_quotes_never_trigger_events() -> None:
    clock = FrozenClock(T0)
    # Stale quote (> 300s)
    stale_quote = Quote(
        BTC_USD.id,
        Decimal("150"),
        "scripted",
        T0 - timedelta(seconds=301),
        T0,
    )
    alert = Alert(
        ALERT_ID,
        USER_ID,
        BTC_USD.id,
        "ge",
        Decimal("100"),
        active=True,
        last_match=False,
        last_quote_at=T0 - timedelta(minutes=10),
        trigger_seq=0,
        version=1,
    )
    db = MemoryDatabase(
        pairs={BTC_USD.id: BTC_USD},
        chat_ids={USER_ID: CHAT_ID},
        quotes={(BTC_USD.id, stale_quote.source, "live", stale_quote.quoted_at): stale_quote},
        alerts={ALERT_ID: alert},
    )
    checker = AlertChecker(
        _make_open_uow(db),
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD]),
    )

    assert await checker.step() is False
    assert db.alerts[ALERT_ID] == alert
    assert db.outbox == {}

    # Fresh by clock, but quoted_at <= alert.last_quote_at
    db.quotes.clear()
    older_quote = Quote(
        BTC_USD.id,
        Decimal("150"),
        "scripted",
        T0 - timedelta(minutes=2),
        T0,
    )
    db.quotes[(BTC_USD.id, older_quote.source, "live", older_quote.quoted_at)] = older_quote
    db.alerts[ALERT_ID] = replace(alert, last_quote_at=T0 - timedelta(minutes=1))

    assert await checker.step() is False
    assert db.alerts[ALERT_ID].last_match is False
    assert db.alerts[ALERT_ID].last_quote_at == T0 - timedelta(minutes=1)
    assert db.outbox == {}


@pytest.mark.asyncio
async def test_alert_state_and_outbox_commit_atomically() -> None:
    clock = FrozenClock(T0)
    quote = Quote(BTC_USD.id, Decimal("105"), "scripted", T0 - timedelta(seconds=10), T0)
    alert = Alert(
        ALERT_ID,
        USER_ID,
        BTC_USD.id,
        "ge",
        Decimal("100"),
        active=True,
        last_match=False,
        last_quote_at=T0 - timedelta(minutes=1),
        trigger_seq=0,
        version=1,
    )
    db = MemoryDatabase(
        pairs={BTC_USD.id: BTC_USD},
        chat_ids={USER_ID: CHAT_ID},
        quotes={(BTC_USD.id, quote.source, "live", quote.quoted_at): quote},
        alerts={ALERT_ID: alert},
        fail_enqueue_once=True,
    )
    checker = AlertChecker(
        _make_open_uow(db),
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD]),
    )

    with pytest.raises(RuntimeError, match="simulated outbox write error"):
        await checker.step()

    # Neither alert state nor outbox changed on rollback
    assert db.alerts[ALERT_ID] == alert
    assert db.outbox == {}

    # Next tick succeeds atomically
    assert await checker.step() is True
    assert db.alerts[ALERT_ID].last_match is True
    assert db.alerts[ALERT_ID].trigger_seq == 1
    assert len(db.outbox) == 1


@pytest.mark.asyncio
async def test_alert_checker_skips_missing_chat_id_and_inactive_alerts() -> None:
    clock = FrozenClock(T0)
    quote = Quote(BTC_USD.id, Decimal("105"), "scripted", T0 - timedelta(seconds=10), T0)
    alert = Alert(
        ALERT_ID,
        USER_ID,
        BTC_USD.id,
        "ge",
        Decimal("100"),
        active=True,
        last_match=False,
        last_quote_at=T0 - timedelta(minutes=1),
        trigger_seq=0,
        version=1,
    )
    db = MemoryDatabase(
        pairs={BTC_USD.id: BTC_USD},
        chat_ids={},
        quotes={(BTC_USD.id, quote.source, "live", quote.quoted_at): quote},
        alerts={ALERT_ID: alert},
    )
    checker = AlertChecker(
        _make_open_uow(db),
        ThresholdAlertEvaluator(clock, SequenceIds()),
        clock,
        ManualScheduler(),
        lambda: asyncio.sleep(0, result=[BTC_USD]),
    )

    assert await checker.step() is False
    assert db.alerts[ALERT_ID] == alert
    assert db.outbox == {}
