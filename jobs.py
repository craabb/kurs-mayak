"""Фоновый сбор актуальных котировок и проверка активных порогов (JOB-01, HLD 2)."""

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, timedelta
import logging
import time
from uuid import UUID, uuid4

from contracts import AlertState, AppError, AssetPair, ErrorCode, Quote, trigger_payload
from ports import Clock, OpenUnitOfWork, QuoteProvider, Scheduler
from services import AlertEvaluator

logger = logging.getLogger(__name__)

DEFAULT_NON_RUB_INTERVAL = timedelta(seconds=60)
DEFAULT_RUB_INTERVAL = timedelta(seconds=120)
DEFAULT_RETRY_COOLDOWN = timedelta(seconds=30)


def _split_quote_groups(pairs: Sequence[AssetPair]) -> dict[str, list[AssetPair]]:
    return {
        "non_rub": [p for p in pairs if "RUB" not in (p.base_code, p.quote_code)],
        "rub": [p for p in pairs if "RUB" in (p.base_code, p.quote_code)],
    }


def _filter_fresh(
    quotes: Sequence[Quote], now: datetime, *, operation: str, correlation_id: UUID
) -> list[Quote]:
    fresh: list[Quote] = []
    for quote in quotes:
        if quote.is_fresh(now):
            fresh.append(quote)
        else:
            logger.warning(
                "dropping stale quote from provider",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": operation,
                    "pair_id": str(quote.pair_id),
                    "code": ErrorCode.STALE_QUOTE.value,
                    "age_seconds": round((now - quote.quoted_at).total_seconds(), 2),
                },
            )
    return fresh


class QuoteCollector:
    """Периодически собирает live-котировки пакетами и сохраняет в quotes (NF_Data_1, HLD 2)."""

    def __init__(
        self,
        quote_provider: QuoteProvider,
        open_uow: OpenUnitOfWork,
        clock: Clock,
        scheduler: Scheduler,
        load_pairs: Callable[[], Awaitable[Sequence[AssetPair]]],
        *,
        non_rub_interval: timedelta = DEFAULT_NON_RUB_INTERVAL,
        rub_interval: timedelta = DEFAULT_RUB_INTERVAL,
        retry_cooldown: timedelta = DEFAULT_RETRY_COOLDOWN,
    ) -> None:
        if non_rub_interval <= timedelta(0) or rub_interval <= timedelta(0):
            raise ValueError("Интервал опроса котировок должен быть положительным")
        if retry_cooldown < timedelta(0):
            raise ValueError("retry_cooldown не может быть отрицательным")
        self._quote_provider = quote_provider
        self._open_uow = open_uow
        self._clock = clock
        self._scheduler = scheduler
        self._load_pairs = load_pairs
        self._intervals = {"non_rub": non_rub_interval, "rub": rub_interval}
        self._retry_cooldown = retry_cooldown
        self._next_fetch_at: dict[str, datetime | None] = {"non_rub": None, "rub": None}

    def _schedule_next(self, group: str, when: datetime) -> None:
        self._next_fetch_at[group] = when + self._intervals[group]

    def _schedule_retry(self, group: str, now: datetime) -> None:
        self._next_fetch_at[group] = now + self._retry_cooldown

    async def _fetch_via_results(
        self,
        due_groups: dict[str, list[AssetPair]],
        now: datetime,
        *,
        operation: str,
        correlation_id: UUID,
    ) -> list[Quote]:
        results_loader = getattr(self._quote_provider, "get_results")
        requested = [pair for pairs in due_groups.values() for pair in pairs]
        results: dict[UUID, Quote | AppError] = await results_loader(requested)
        quotes: list[Quote] = []
        for group, pairs in due_groups.items():
            group_quotes: list[Quote] = []
            first_error: AppError | None = None
            for pair in pairs:
                result = results.get(pair.id)
                if isinstance(result, Quote):
                    group_quotes.append(result)
                elif isinstance(result, AppError) and first_error is None:
                    first_error = result
            if group_quotes:
                quotes.extend(group_quotes)
                self._schedule_next(group, now)
            elif first_error is not None:
                logger.warning(
                    "quote group collection failed",
                    extra={
                        "correlation_id": str(correlation_id),
                        "operation": operation,
                        "group": group,
                        "code": first_error.code.value,
                    },
                )
                self._schedule_retry(group, now)
            else:
                self._schedule_retry(group, now)
        return quotes

    async def _fetch_group_batch(
        self,
        group: str,
        pairs: Sequence[AssetPair],
        now: datetime,
        *,
        operation: str,
        correlation_id: UUID,
    ) -> list[Quote]:
        try:
            quotes = list(await self._quote_provider.get_batch(pairs))
        except AppError as exc:
            logger.warning(
                "quote group collection failed",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": operation,
                    "group": group,
                    "code": exc.code.value,
                },
            )
            self._schedule_retry(group, now)
            return []
        self._schedule_next(group, now)
        return quotes

    async def _collect_groups(
        self, due_groups: dict[str, list[AssetPair]], now: datetime, *, operation: str
    ) -> bool:
        if not due_groups:
            return False

        started = time.monotonic()
        correlation_id = uuid4()
        results_loader = getattr(self._quote_provider, "get_results", None)

        if callable(results_loader):
            quotes = await self._fetch_via_results(
                due_groups, now, operation=operation, correlation_id=correlation_id
            )
        elif "non_rub" in due_groups and "rub" in due_groups:
            combined = [*due_groups["non_rub"], *due_groups["rub"]]
            try:
                quotes = list(await self._quote_provider.get_batch(combined))
                self._schedule_next("non_rub", now)
                self._schedule_next("rub", now)
            except AppError as exc:
                logger.warning(
                    "combined quote collection failed; isolating non_rub group",
                    extra={
                        "correlation_id": str(correlation_id),
                        "operation": operation,
                        "code": exc.code.value,
                    },
                )
                self._schedule_retry("rub", now)
                quotes = await self._fetch_group_batch(
                    "non_rub",
                    due_groups["non_rub"],
                    now,
                    operation=operation,
                    correlation_id=correlation_id,
                )
        else:
            group, pairs = next(iter(due_groups.items()))
            quotes = await self._fetch_group_batch(
                group, pairs, now, operation=operation, correlation_id=correlation_id
            )

        fresh = _filter_fresh(quotes, now, operation=operation, correlation_id=correlation_id)
        if fresh:
            async with self._open_uow() as uow:
                await uow.quotes.save(fresh, kind="live")
                await uow.commit()

        duration_ms = round((time.monotonic() - started) * 1000, 2)
        if fresh:
            max_age = max((now - q.quoted_at).total_seconds() for q in fresh)
            logger.info(
                "live quotes collected",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": operation,
                    "count": len(fresh),
                    "age_seconds": round(max_age, 2),
                    "duration_ms": duration_ms,
                },
            )
        return bool(fresh)

    async def sync_on_startup(self) -> bool:
        """Собирает недостающие или устаревшие live-котировки при запуске."""
        now = self._clock.now().astimezone(UTC)
        pairs = list(await self._load_pairs())
        if not pairs:
            return False

        groups = _split_quote_groups(pairs)
        due_groups: dict[str, list[AssetPair]] = {}
        async with self._open_uow() as uow:
            for group, group_pairs in groups.items():
                if not group_pairs:
                    continue
                cached_list = [
                    await uow.quotes.latest(pair.id, kind="live") for pair in group_pairs
                ]
                if all(c is not None and c.is_fresh(now) for c in cached_list):
                    earliest_received = min(
                        c.received_at.astimezone(UTC) for c in cached_list if c is not None
                    )
                    self._schedule_next(group, earliest_received)
                else:
                    due_groups[group] = group_pairs

        return await self._collect_groups(due_groups, now, operation="quotes.collect.startup")

    async def step(self) -> bool:
        """Выполняет пакетный сбор котировок для групп, чей интервал наступил."""
        now = self._clock.now().astimezone(UTC)
        if all(
            next_at is not None and now < next_at for next_at in self._next_fetch_at.values()
        ):
            return False

        pairs = list(await self._load_pairs())
        if not pairs:
            return False

        groups = _split_quote_groups(pairs)
        due_groups = {
            group: group_pairs
            for group, group_pairs in groups.items()
            if group_pairs
            and (self._next_fetch_at[group] is None or now >= self._next_fetch_at[group])  # type: ignore[operator]
        }
        return await self._collect_groups(due_groups, now, operation="quotes.collect")

    async def run_forever(self) -> None:
        await self.sync_on_startup()
        while True:
            await self._scheduler.tick()
            await self.step()


class AlertChecker:
    """Проверяет активные пороги по свежим котировкам и пишет в outbox в одной транзакции."""

    def __init__(
        self,
        open_uow: OpenUnitOfWork,
        evaluator: AlertEvaluator,
        clock: Clock,
        scheduler: Scheduler,
        load_pairs: Callable[[], Awaitable[Sequence[AssetPair]]],
    ) -> None:
        self._open_uow = open_uow
        self._evaluator = evaluator
        self._clock = clock
        self._scheduler = scheduler
        self._load_pairs = load_pairs

    async def _evaluate_one(
        self,
        pair: AssetPair,
        alert_id: UUID,
        quote: Quote,
        *,
        correlation_id: UUID,
    ) -> tuple[bool, bool]:
        try:
            async with self._open_uow() as uow:
                locked = await uow.alerts.lock_for_update(alert_id)
                if locked is None or not locked.active:
                    return False, False
                chat_id = await uow.sessions.get_chat_id(locked.user_id)
                if chat_id is None:
                    logger.warning(
                        "user chat_id missing for active alert",
                        extra={
                            "correlation_id": str(correlation_id),
                            "operation": "alerts.check",
                            "pair_id": str(pair.id),
                            "alert_id": str(alert_id),
                        },
                    )
                    return False, False

                changed, event = self._evaluator.evaluate(
                    AlertState(alert=locked, pair=pair, chat_id=chat_id),
                    quote,
                )
                if changed.alert == locked:
                    return False, False

                await uow.alerts.save(changed.alert, expected_version=locked.version)
                if event is not None:
                    await uow.outbox.enqueue(
                        event.alert_id,
                        event.trigger_seq,
                        trigger_payload(event),
                    )
                await uow.commit()
        except AppError as exc:
            if exc.code == ErrorCode.CONFLICT:
                logger.info(
                    "alert check skipped due to concurrent update",
                    extra={
                        "correlation_id": str(correlation_id),
                        "operation": "alerts.check",
                        "pair_id": str(pair.id),
                        "alert_id": str(alert_id),
                        "code": exc.code.value,
                    },
                )
                return False, False
            raise

        if event is not None:
            logger.info(
                "alert triggered and queued to outbox",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": "alerts.trigger",
                    "pair_id": str(pair.id),
                    "alert_id": str(alert_id),
                    "trigger_seq": event.trigger_seq,
                },
            )
            return True, True
        return True, False

    async def _check_all(self, *, operation: str) -> bool:
        started = time.monotonic()
        correlation_id = uuid4()
        now = self._clock.now().astimezone(UTC)
        pairs = list(await self._load_pairs())
        if not pairs:
            return False

        work_items: list[tuple[AssetPair, Quote, list[UUID]]] = []
        async with self._open_uow() as uow:
            for pair in pairs:
                active_alerts = await uow.alerts.list_active_for_pair(pair.id)
                if not active_alerts:
                    continue
                quote = await uow.quotes.latest(pair.id, kind="live")
                if quote is None or not quote.is_fresh(now):
                    if quote is not None:
                        logger.warning(
                            "skipping stale live quote for alert check",
                            extra={
                                "correlation_id": str(correlation_id),
                                "operation": operation,
                                "pair_id": str(pair.id),
                                "code": ErrorCode.STALE_QUOTE.value,
                                "age_seconds": round((now - quote.quoted_at).total_seconds(), 2),
                            },
                        )
                    continue
                candidate_ids = [
                    alert.id
                    for alert in active_alerts
                    if alert.last_quote_at is None or quote.quoted_at > alert.last_quote_at
                ]
                if candidate_ids:
                    work_items.append((pair, quote, candidate_ids))

        if not work_items:
            return False

        updated_count = 0
        triggered_count = 0
        for pair, quote, candidate_ids in work_items:
            for alert_id in candidate_ids:
                updated, triggered = await self._evaluate_one(
                    pair, alert_id, quote, correlation_id=correlation_id
                )
                if updated:
                    updated_count += 1
                if triggered:
                    triggered_count += 1

        duration_ms = round((time.monotonic() - started) * 1000, 2)
        if updated_count:
            logger.info(
                "active alerts checked",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": operation,
                    "updated": updated_count,
                    "triggered": triggered_count,
                    "duration_ms": duration_ms,
                },
            )
        return updated_count > 0

    async def sync_on_startup(self) -> bool:
        return await self._check_all(operation="alerts.check.startup")

    async def step(self) -> bool:
        return await self._check_all(operation="alerts.check")

    async def run_forever(self) -> None:
        await self.sync_on_startup()
        while True:
            await self._scheduler.tick()
            await self.step()
