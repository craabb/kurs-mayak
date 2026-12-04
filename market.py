"""Market services and daily synchronized fiat cache worker."""

from collections.abc import Awaitable, Callable, Sequence
from datetime import UTC, datetime, time as dt_time, timedelta
from decimal import Decimal
import logging
from uuid import UUID, uuid4

from application import MarketServices
from contracts import AppError, AssetPair, ConversionDirection, ConversionResult, ErrorCode, Quote
from conversion import DecimalConversionService
from ports import Clock, HistoryProvider, OpenUnitOfWork, QuoteProvider, Scheduler
from services import ConversionService, RateService

logger = logging.getLogger(__name__)

DEFAULT_UPDATE_TIME_UTC = dt_time(0, 0, tzinfo=UTC)
DEFAULT_SYNC_WINDOW = timedelta(minutes=5)
PAIR_NOT_FOUND_MESSAGE = "Выбранная валютная пара не найдена."
QUOTE_UNAVAILABLE_MESSAGE = "Данные о курсе временно недоступны. Попробуйте позже."
CRYPTO_UNAVAILABLE_MESSAGE = "Криптовалютные данные временно недоступны. Попробуйте позже."


def latest_cycle_start(now: datetime, update_time_utc: dt_time = DEFAULT_UPDATE_TIME_UTC) -> datetime:
    """Return the start timestamp of the latest daily currencyapi update cycle."""
    utc_now = now.astimezone(UTC)
    candidate = datetime.combine(utc_now.date(), update_time_utc).replace(tzinfo=UTC)
    if utc_now >= candidate:
        return candidate
    return candidate - timedelta(days=1)


class _UnimplementedConversionService(ConversionService):
    async def convert(
        self, pair_id: UUID, direction: ConversionDirection, amount: Decimal
    ) -> ConversionResult:
        raise NotImplementedError("ConversionService ещё не подключён")


class MarketRateService(RateService):
    def __init__(
        self,
        refresh_provider: QuoteProvider,
        open_uow: OpenUnitOfWork,
        clock: Clock,
    ) -> None:
        self._refresh_provider = refresh_provider
        self._open_uow = open_uow
        self._clock = clock

    async def _read_cached(self, pair_id: UUID) -> tuple[AssetPair, Quote | None]:
        async with self._open_uow() as uow:
            pair = await uow.quotes.get_pair(pair_id)
            if pair is None:
                raise AppError(
                    ErrorCode.INVALID_PAIR,
                    PAIR_NOT_FOUND_MESSAGE,
                    retryable=False,
                    correlation_id=uuid4(),
                )
            return pair, await uow.quotes.latest(pair_id, kind="live")

    @staticmethod
    def _unavailable(
        pair: AssetPair, code: ErrorCode = ErrorCode.QUOTE_UNAVAILABLE
    ) -> AppError:
        message = (
            CRYPTO_UNAVAILABLE_MESSAGE
            if pair.kind == "crypto"
            else QUOTE_UNAVAILABLE_MESSAGE
        )
        return AppError(code, message, retryable=True, correlation_id=uuid4())

    async def get_current(self, pair_id: UUID) -> Quote:
        pair, cached = await self._read_cached(pair_id)
        if cached is not None and cached.is_fresh(self._clock.now()):
            return cached

        try:
            quotes = await self._refresh_provider.get_batch([pair])
        except AppError as error:
            if pair.kind == "crypto" and error.code in (
                ErrorCode.QUOTE_UNAVAILABLE,
                ErrorCode.STALE_QUOTE,
            ):
                raise AppError(
                    error.code,
                    CRYPTO_UNAVAILABLE_MESSAGE,
                    retryable=error.retryable,
                    correlation_id=error.correlation_id,
                ) from error
            raise

        quote = next((item for item in quotes if item.pair_id == pair_id), None)
        if quote is None:
            raise self._unavailable(pair)
        if not quote.is_fresh(self._clock.now()):
            raise self._unavailable(pair, ErrorCode.STALE_QUOTE)

        async with self._open_uow() as uow:
            await uow.quotes.save([quote], kind="live")
            await uow.commit()

        if not quote.is_fresh(self._clock.now()):
            raise self._unavailable(pair, ErrorCode.STALE_QUOTE)
        return quote

    async def refresh_current(self, pair_id: UUID) -> Quote:
        return await self.get_current(pair_id)


class FiatCacheSyncWorker:
    """Syncs all fiat pairs once per day within 5 minutes of currencyapi's daily update."""

    def __init__(
        self,
        quote_provider: QuoteProvider,
        open_uow: OpenUnitOfWork,
        clock: Clock,
        scheduler: Scheduler,
        load_fiat_pairs: Callable[[], Awaitable[Sequence[AssetPair]]],
        *,
        update_time_utc: dt_time = DEFAULT_UPDATE_TIME_UTC,
        sync_window: timedelta = DEFAULT_SYNC_WINDOW,
    ) -> None:
        self._quote_provider = quote_provider
        self._open_uow = open_uow
        self._clock = clock
        self._scheduler = scheduler
        self._load_fiat_pairs = load_fiat_pairs
        self._update_time_utc = update_time_utc
        self._sync_window = sync_window
        self._next_cycle_start = latest_cycle_start(clock.now(), update_time_utc) + timedelta(days=1)

    async def _fetch_and_save(self, fiat_pairs: Sequence[AssetPair]) -> Sequence[Quote]:
        quotes = await self._quote_provider.get_batch(fiat_pairs)
        if quotes:
            async with self._open_uow() as uow:
                await uow.quotes.save(quotes, kind="live")
                await uow.commit()
        return quotes

    async def sync_on_startup(self) -> bool:
        """Populate missing or outdated daily fiat cache entries when the bot starts."""
        now = self._clock.now().astimezone(UTC)
        cycle_start = latest_cycle_start(now, self._update_time_utc)
        fiat_pairs = [pair for pair in await self._load_fiat_pairs() if pair.kind == "fiat"]
        if not fiat_pairs:
            return False

        needs_sync = False
        async with self._open_uow() as uow:
            for pair in fiat_pairs:
                cached = await uow.quotes.latest(
                    pair.id, kind="live", source="currencyapi"
                )
                if cached is None or cached.received_at.astimezone(UTC) < cycle_start:
                    needs_sync = True
                    break

        if not needs_sync:
            return False

        try:
            quotes = await self._fetch_and_save(fiat_pairs)
        except AppError as exc:
            logger.warning(
                "startup fiat cache sync failed",
                extra={
                    "operation": "fiat_sync.startup",
                    "code": exc.code.value,
                    "correlation_id": str(exc.correlation_id),
                },
            )
            return False

        logger.info(
            "startup fiat cache synced",
            extra={
                "operation": "fiat_sync.startup",
                "count": len(quotes),
            },
        )
        return bool(quotes)

    def _advance_cycle(self, now: datetime) -> None:
        self._next_cycle_start = latest_cycle_start(now, self._update_time_utc) + timedelta(days=1)

    async def step(self) -> bool:
        """Execute one scheduler check; syncs inside the daily 5-minute window."""
        now = self._clock.now().astimezone(UTC)
        if now < self._next_cycle_start:
            return False

        window_end = self._next_cycle_start + self._sync_window
        fiat_pairs = [pair for pair in await self._load_fiat_pairs() if pair.kind == "fiat"]
        if not fiat_pairs:
            self._advance_cycle(now)
            return False

        try:
            quotes = await self._quote_provider.get_batch(fiat_pairs)
        except AppError as exc:
            logger.warning(
                "daily fiat cache sync request failed",
                extra={
                    "operation": "fiat_sync.daily",
                    "code": exc.code.value,
                    "correlation_id": str(exc.correlation_id),
                },
            )
            if now >= window_end:
                self._advance_cycle(now)
            return False

        if not quotes:
            if now >= window_end:
                self._advance_cycle(now)
            return False

        age = max(now - quote.quoted_at.astimezone(UTC) for quote in quotes)
        if age <= self._sync_window:
            async with self._open_uow() as uow:
                await uow.quotes.save(quotes, kind="live")
                await uow.commit()
            logger.info(
                "daily fiat cache synchronized within 5m window",
                extra={
                    "operation": "fiat_sync.daily",
                    "count": len(quotes),
                    "age_seconds": round(age.total_seconds(), 2),
                },
            )
            self._advance_cycle(now)
            return True

        if now < window_end:
            return False

        async with self._open_uow() as uow:
            await uow.quotes.save(quotes, kind="live")
            await uow.commit()
        logger.warning(
            "daily fiat cache synced after 5m window elapsed",
            extra={
                "operation": "fiat_sync.daily",
                "count": len(quotes),
                "age_seconds": round(age.total_seconds(), 2),
            },
        )
        self._advance_cycle(now)
        return True

    async def run_forever(self) -> None:
        await self.sync_on_startup()
        while True:
            await self._scheduler.tick()
            await self.step()


def _floor_hour(value: datetime) -> datetime:
    utc = value.astimezone(UTC)
    return utc.replace(minute=0, second=0, microsecond=0)


def _split_fiat_groups(pairs: Sequence[AssetPair]) -> tuple[list[AssetPair], list[AssetPair]]:
    bitstamp = [pair for pair in pairs if "RUB" not in (pair.base_code, pair.quote_code)]
    rub = [pair for pair in pairs if "RUB" in (pair.base_code, pair.quote_code)]
    return bitstamp, rub


class FiatHistorySyncWorker:
    """Syncs closed hourly fiat series (up to 30 days) into PostgreSQL."""

    def __init__(
        self,
        history_provider: HistoryProvider,
        open_uow: OpenUnitOfWork,
        clock: Clock,
        scheduler: Scheduler,
        load_fiat_pairs: Callable[[], Awaitable[Sequence[AssetPair]]],
        *,
        history_days: int = 30,
        include_crypto: bool = False,
        retry_cooldown: timedelta = timedelta(minutes=5),
    ) -> None:
        if history_days <= 0:
            raise ValueError("history_days должен быть положительным")
        self._history_provider = history_provider
        self._open_uow = open_uow
        self._clock = clock
        self._scheduler = scheduler
        self._load_fiat_pairs = load_fiat_pairs
        self._history_days = history_days
        self._include_crypto = include_crypto
        self._retry_cooldown = retry_cooldown
        self._synced_hour: dict[str, datetime | None] = {"bitstamp": None, "rub": None}
        self._retry_after: dict[str, datetime | None] = {"bitstamp": None, "rub": None}

    async def _fetch_series(
        self, pairs: Sequence[AssetPair], start: datetime, end: datetime
    ) -> list[Quote]:
        batch_loader = getattr(self._history_provider, "get_series_batch", None)
        if callable(batch_loader):
            return list(await batch_loader(pairs, start, end))
        quotes: list[Quote] = []
        for pair in pairs:
            quotes.extend(await self._history_provider.get_series(pair, start, end))
        return quotes

    async def _save_hourly(self, quotes: Sequence[Quote]) -> None:
        if not quotes:
            return
        async with self._open_uow() as uow:
            for offset in range(0, len(quotes), 1000):
                await uow.quotes.save(quotes[offset:offset + 1000], kind="hour")
            await uow.commit()

    def _mark_retry(self, group: str, now: datetime, exc: AppError) -> None:
        delay = getattr(exc, "retry_after_seconds", None)
        cooldown = (
            timedelta(seconds=float(delay))
            if isinstance(delay, (int, float)) and delay > 0
            else self._retry_cooldown
        )
        self._retry_after[group] = now + cooldown

    def _mark_synced(self, group: str, current_hour: datetime) -> None:
        self._synced_hour[group] = current_hour
        self._retry_after[group] = None

    async def _sync_group(
        self,
        group: str,
        pairs: Sequence[AssetPair],
        start: datetime,
        current_hour: datetime,
        now: datetime,
        operation: str,
    ) -> bool:
        try:
            quotes = await self._fetch_series(pairs, start, current_hour)
        except AppError as exc:
            logger.warning(
                "fiat history sync failed",
                extra={
                    "operation": operation,
                    "group": group,
                    "code": exc.code.value,
                    "correlation_id": str(exc.correlation_id),
                },
            )
            self._mark_retry(group, now, exc)
            return False

        await self._save_hourly(quotes)
        self._mark_synced(group, current_hour)
        logger.info(
            "fiat history synchronized",
            extra={
                "operation": operation,
                "group": group,
                "count": len(quotes),
            },
        )
        return True

    async def _sync_ranges(
        self,
        bitstamp_pairs: Sequence[AssetPair],
        bitstamp_start: datetime | None,
        rub_pairs: Sequence[AssetPair],
        rub_start: datetime | None,
        current_hour: datetime,
        now: datetime,
        operation: str,
    ) -> bool:
        if (
            bitstamp_pairs
            and rub_pairs
            and bitstamp_start is not None
            and rub_start is not None
            and bitstamp_start == rub_start
        ):
            try:
                quotes = await self._fetch_series(
                    [*bitstamp_pairs, *rub_pairs], bitstamp_start, current_hour
                )
            except AppError as exc:
                logger.warning(
                    "combined fiat history sync failed; falling back to bitstamp",
                    extra={
                        "operation": operation,
                        "code": exc.code.value,
                        "correlation_id": str(exc.correlation_id),
                    },
                )
                self._mark_retry("rub", now, exc)
                return await self._sync_group(
                    "bitstamp", bitstamp_pairs, bitstamp_start, current_hour, now, operation
                )

            await self._save_hourly(quotes)
            self._mark_synced("bitstamp", current_hour)
            self._mark_synced("rub", current_hour)
            logger.info(
                "fiat history synchronized",
                extra={
                    "operation": operation,
                    "group": "all",
                    "count": len(quotes),
                },
            )
            return True

        synced = False
        if bitstamp_pairs and bitstamp_start is not None:
            synced = (
                await self._sync_group(
                    "bitstamp", bitstamp_pairs, bitstamp_start, current_hour, now, operation
                )
                or synced
            )
        if rub_pairs and rub_start is not None:
            synced = (
                await self._sync_group(
                    "rub", rub_pairs, rub_start, current_hour, now, operation
                )
                or synced
            )
        return synced

    async def _group_start_from_db(
        self,
        pairs: Sequence[AssetPair],
        window_start: datetime,
        current_hour: datetime,
    ) -> datetime | None:
        if not pairs:
            return None
        async with self._open_uow() as uow:
            series_list = [
                await uow.quotes.get_series(pair.id, window_start, current_hour, kind="hour")
                for pair in pairs
            ]
        if any(not series for series in series_list):
            return window_start
        earliest = max(
            min(point.quoted_at.astimezone(UTC) for point in series)
            for series in series_list
        )
        if earliest > window_start + timedelta(days=3):
            return window_start
        latest = min(
            max(point.quoted_at.astimezone(UTC) for point in series)
            for series in series_list
        )
        if latest < current_hour:
            return latest
        return None

    async def sync_on_startup(self) -> bool:
        """Backfill missing hourly fiat history (up to 30 days) on startup."""
        now = self._clock.now().astimezone(UTC)
        current_hour = _floor_hour(now)
        window_start = current_hour - timedelta(days=self._history_days)
        fiat_pairs = [
            pair for pair in await self._load_fiat_pairs()
            if pair.kind == "fiat" or (self._include_crypto and pair.kind == "crypto")
        ]
        if not fiat_pairs:
            return False

        bitstamp_pairs, rub_pairs = _split_fiat_groups(fiat_pairs)
        bitstamp_start = await self._group_start_from_db(
            bitstamp_pairs, window_start, current_hour
        )
        rub_start = await self._group_start_from_db(rub_pairs, window_start, current_hour)

        if bitstamp_pairs and bitstamp_start is None:
            self._mark_synced("bitstamp", current_hour)
        if rub_pairs and rub_start is None:
            self._mark_synced("rub", current_hour)
        if bitstamp_start is None and rub_start is None:
            return False

        return await self._sync_ranges(
            bitstamp_pairs,
            bitstamp_start,
            rub_pairs,
            rub_start,
            current_hour,
            now,
            "fiat_history.startup",
        )

    def _due_start(
        self,
        group: str,
        pairs: Sequence[AssetPair],
        window_start: datetime,
        current_hour: datetime,
        now: datetime,
    ) -> datetime | None:
        if not pairs:
            return None
        synced_hour = self._synced_hour[group]
        if synced_hour is not None and synced_hour >= current_hour:
            return None
        retry_at = self._retry_after[group]
        if retry_at is not None and now < retry_at:
            return None
        return synced_hour if synced_hour is not None else window_start

    async def step(self) -> bool:
        """Sync newly closed hourly candles once per closed UTC hour."""
        now = self._clock.now().astimezone(UTC)
        current_hour = _floor_hour(now)
        window_start = current_hour - timedelta(days=self._history_days)

        bitstamp_due = self._synced_hour["bitstamp"] is None or self._synced_hour["bitstamp"] < current_hour
        rub_due = self._synced_hour["rub"] is None or self._synced_hour["rub"] < current_hour
        if not bitstamp_due and not rub_due:
            return False

        fiat_pairs = [
            pair for pair in await self._load_fiat_pairs()
            if pair.kind == "fiat" or (self._include_crypto and pair.kind == "crypto")
        ]
        if not fiat_pairs:
            return False

        bitstamp_pairs, rub_pairs = _split_fiat_groups(fiat_pairs)
        bitstamp_start = self._due_start("bitstamp", bitstamp_pairs, window_start, current_hour, now)
        rub_start = self._due_start("rub", rub_pairs, window_start, current_hour, now)
        if bitstamp_start is None and rub_start is None:
            return False

        return await self._sync_ranges(
            bitstamp_pairs,
            bitstamp_start,
            rub_pairs,
            rub_start,
            current_hour,
            now,
            "fiat_history.hourly",
        )

    async def run_forever(self) -> None:
        await self.sync_on_startup()
        while True:
            await self._scheduler.tick()
            await self.step()


def build_market(
    refresh_provider: QuoteProvider,
    open_uow: OpenUnitOfWork,
    clock: Clock,
) -> MarketServices:
    rates = MarketRateService(refresh_provider, open_uow, clock)
    return MarketServices(
        rates=rates,
        conversion=DecimalConversionService(rates, open_uow),
    )
