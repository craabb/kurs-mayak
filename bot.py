import asyncio
import logging
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager, suppress
from datetime import UTC, time as dt_time
from os import environ
from typing import Protocol
from uuid import UUID, uuid4

from aiogram import Bot, Dispatcher
from aiogram.exceptions import TelegramNetworkError, TelegramRetryAfter, TelegramServerError
from aiohttp import web
from sqlalchemy import text
import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from alert_evaluator import ThresholdAlertEvaluator
from alerts import AlertManagementService
from application import Adapters, UtcClock, build_application
from contracts import DialogSession
from dynamics import HourlyDynamicsService
from infrastructure.db.pair_catalog import list_enabled_pairs, list_pairs_by_id
from infrastructure.db.session_repository import PostgresSessionRepository
from infrastructure.db.unit_of_work import build_open_uow
from infrastructure.providers.currencyapi import DEFAULT_BASE_URL, CurrencyApiQuoteProvider
from infrastructure.providers.fiat_history import FiatHistoryProvider
from infrastructure.providers.market_fallbacks import MarketFallbackQuoteProvider
from jobs import AlertChecker, QuoteCollector
from market import DEFAULT_UPDATE_TIME_UTC, FiatCacheSyncWorker, FiatHistorySyncWorker, build_market
from monitoring import Monitoring, configure_logging
from monitored_adapters import ObservedQuoteProvider
from ports import IdGenerator, Scheduler, SessionRepository
from services import ConversionService, DynamicsService, RateService
from telegram_alerts import ALERTS, alert_setup_screen, create_alert_router
from telegram_conversion import create_conversion_router
from telegram_dynamics import DYNAMICS, create_dynamics_router, period_screen
from telegram_menu import create_menu_router
from telegram_pair_selection import create_pair_selection_router
from telegram_rates import RATE_TITLES, create_rate_router, render_rate_for_session
from outbox_delivery import OutboxDeliveryWorker
from telegram_delivery import TelegramMessenger


class _SyncWorker(Protocol):
    async def sync_on_startup(self) -> bool: ...

    async def step(self) -> bool: ...


class CompositeWorker:
    """Runs multiple startup-and-tick workers under a single scheduler loop."""

    def __init__(self, scheduler: Scheduler, workers: Sequence[_SyncWorker]) -> None:
        self._scheduler = scheduler
        self._workers = tuple(workers)

    async def sync_on_startup(self) -> bool:
        synced = False
        for worker in self._workers:
            synced = await worker.sync_on_startup() or synced
        return synced

    async def step(self) -> bool:
        synced = False
        for worker in self._workers:
            synced = await worker.step() or synced
        return synced

    async def run_forever(self) -> None:
        await self.sync_on_startup()
        while True:
            await self._scheduler.tick()
            await self.step()


class IntervalScheduler(Scheduler):
    """Asyncio scheduler waking up every fixed interval."""

    def __init__(self, interval_seconds: float = 30.0) -> None:
        if interval_seconds <= 0:
            raise ValueError("interval_seconds должен быть положительным")
        self._interval_seconds = interval_seconds

    async def tick(self) -> None:
        await asyncio.sleep(self._interval_seconds)


def parse_update_time_utc(raw: str | None) -> dt_time:
    """Parse CURRENCYAPI_UPDATE_UTC ('HH:MM' or 'HH:MM:SS') into aware UTC time."""
    if raw is None or not raw.strip():
        return DEFAULT_UPDATE_TIME_UTC
    parsed = dt_time.fromisoformat(raw.strip())
    return parsed.replace(tzinfo=UTC)


def create_dispatcher(
    sessions: async_sessionmaker,
    rate_service: RateService | None = None,
    dynamics_service: DynamicsService | None = None,
    conversion_service: ConversionService | None = None,
    *,
    alert_ids: IdGenerator | None = None,
    monitoring: Monitoring | None = None,
) -> Dispatcher:
    @asynccontextmanager
    async def open_user_transaction(
        telegram_user_id: int, chat_id: int, create: bool
    ) -> AsyncIterator[tuple[UUID | None, PostgresSessionRepository, AsyncSession]]:
        async with sessions.begin() as transaction:
            repository = PostgresSessionRepository(transaction)
            user_id = await repository.get_user_id(telegram_user_id, chat_id, create=create)
            yield user_id, repository, transaction

    @asynccontextmanager
    async def open_dialog(
        telegram_user_id: int, chat_id: int, create: bool
    ) -> AsyncIterator[tuple[UUID | None, SessionRepository]]:
        async with open_user_transaction(telegram_user_id, chat_id, create) as (user_id, repository, _):
            yield user_id, repository

    @asynccontextmanager
    async def open_alert_dialog(telegram_user_id: int, chat_id: int):
        assert alert_ids is not None
        async with open_user_transaction(telegram_user_id, chat_id, False) as (user_id, repository, transaction):
            # Service commits release a savepoint. The outer transaction commits
            # the alert and its dialog together while holding the user's lock.
            alert_sessions = async_sessionmaker(
                await transaction.connection(), join_transaction_mode="create_savepoint"
            )
            service = AlertManagementService(build_open_uow(alert_sessions), alert_ids)

            async def load_alert_pairs(ids: Sequence[UUID]):
                return await list_pairs_by_id(transaction, ids)

            yield user_id, repository, service, load_alert_pairs

    async def load_pairs():
        async with sessions() as session:
            return await list_enabled_pairs(session)

    async def render_selected(session: DialogSession):
        if alert_ids is not None and session.state == ALERTS:
            return alert_setup_screen(session)
        if dynamics_service is not None and session.state == DYNAMICS:
            return period_screen(session)
        if rate_service is not None and session.state in RATE_TITLES:
            return await render_rate_for_session(
                session, rate_service, include_conversion=conversion_service is not None
            )
        return None

    dispatcher = Dispatcher()
    if monitoring is not None:
        @dispatcher.update.outer_middleware()
        async def monitor_update(handler, event, data):
            async with monitoring.operation("telegram_update"):
                return await handler(event, data)
    if rate_service is not None and conversion_service is not None:
        dispatcher.include_router(
            create_conversion_router(open_dialog, rate_service, conversion_service)
        )
    if alert_ids is not None:
        dispatcher.include_router(create_alert_router(open_alert_dialog))
    dispatcher.include_router(
        create_pair_selection_router(open_dialog, load_pairs, render_selected=render_selected)
    )
    if rate_service is not None:
        dispatcher.include_router(create_rate_router(
            open_dialog, rate_service, include_conversion=conversion_service is not None
        ))
    if dynamics_service is not None:
        dispatcher.include_router(create_dynamics_router(open_dialog, dynamics_service))
    dispatcher.include_router(create_menu_router(open_dialog))
    return dispatcher


async def main() -> None:
    configure_logging()
    token = environ["BOT_TOKEN"]
    database_url = environ["DATABASE_URL"]
    currencyapi_key = environ["CURRENCYAPI_KEY"]
    currencyapi_base_url = environ.get("CURRENCYAPI_BASE_URL", DEFAULT_BASE_URL)
    update_time_utc = parse_update_time_utc(environ.get("CURRENCYAPI_UPDATE_UTC"))

    engine = create_async_engine(database_url)
    session_factory = async_sessionmaker(engine, expire_on_commit=False)
    http_client = httpx.AsyncClient(timeout=15.0)
    clock = UtcClock()

    async def load_pairs():
        async with session_factory() as session:
            return await list_enabled_pairs(session)

    async def check_database():
        async with engine.connect() as connection:
            await connection.execute(text("SELECT 1 FROM dialog_sessions LIMIT 1"))

    async def read_outbox():
        async with engine.connect() as connection:
            result = await connection.execute(text(
                "SELECT status, count(*), "
                "max(extract(epoch FROM now() - next_attempt_at)) "
                "FILTER (WHERE next_attempt_at <= now()) "
                "FROM notification_outbox "
                "WHERE status IN ('pending', 'retry', 'sending', 'unknown', 'failed') "
                "GROUP BY status"
            ))
            counts = {}
            oldest_due = 0.0
            for status, count, overdue in result:
                counts[status] = count
                if status in ("pending", "retry") and overdue is not None:
                    oldest_due = max(oldest_due, float(overdue))
            return counts, oldest_due

    monitoring = Monitoring(check_database, read_outbox)
    runner = web.AppRunner(monitoring.web_app(), access_log=None)
    worker_task: asyncio.Task[None] | None = None
    try:
        async with monitoring.operation("bot_startup"):
            await runner.setup()
            site = web.TCPSite(
                runner, environ.get("OPS_HOST", "127.0.0.1"),
                int(environ.get("OPS_PORT", "8080")),
            )
            await site.start()
        twelvedata_api_key = environ.get("TWELVEDATA_API_KEY", "")
        refresh_provider = MarketFallbackQuoteProvider(
            http_client,
            twelvedata_api_key,
            clock,
        )
        history_provider = FiatHistoryProvider(
            http_client,
            twelvedata_api_key,
            clock,
            include_crypto=True,
        )
        currencyapi = ObservedQuoteProvider(CurrencyApiQuoteProvider(
            http_client,
            currencyapi_key,
            clock,
            base_url=currencyapi_base_url,
        ), monitoring, source="currencyapi")

        async with Bot(token) as bot:

            adapters = Adapters(
                quote_provider=refresh_provider,
                history_provider=history_provider,
                open_uow=build_open_uow(session_factory),
                scheduler=IntervalScheduler(30.0),
                messenger=TelegramMessenger(bot),
                clock=clock,
            )
            app = build_application(
                adapters,
                build_market=build_market,
                build_dynamics=lambda _provider, open_uow, clock: HourlyDynamicsService(open_uow, clock),
                build_bot=lambda services, *_: create_dispatcher(
                    session_factory, services.market.rates, dynamics_service=services.dynamics,
                    conversion_service=services.market.conversion,
                    alert_ids=adapters.ids, monitoring=monitoring,
                ),
                build_worker=lambda _services, deps: CompositeWorker(
                    deps.scheduler,
                    [
                        FiatCacheSyncWorker(
                            currencyapi,
                            deps.open_uow,
                            deps.clock,
                            deps.scheduler,
                            load_pairs,
                            update_time_utc=update_time_utc,
                        ),
                        FiatHistorySyncWorker(
                            deps.history_provider,
                            deps.open_uow,
                            deps.clock,
                            deps.scheduler,
                            load_pairs,
                            include_crypto=True,
                        ),
                        QuoteCollector(
                            deps.quote_provider,
                            deps.open_uow,
                            deps.clock,
                            deps.scheduler,
                            load_pairs,
                        ),
                        AlertChecker(
                            deps.open_uow,
                            ThresholdAlertEvaluator(deps.clock, deps.ids),
                            deps.clock,
                            deps.scheduler,
                            load_pairs,
                        ),
                    ],
                ),
                monitoring=monitoring,
            )
            @bot.session.middleware()
            async def monitor_telegram(make_request, bot, method):
                async with monitoring.operation("telegram_api", dependency="telegram"):
                    return await make_request(bot, method)

            while True:
                try:
                    await bot.me()
                except TelegramRetryAfter as error:
                    await asyncio.sleep(error.retry_after)
                except (TelegramNetworkError, TelegramServerError):
                    await asyncio.sleep(5)
                else:
                    break
            delivery = OutboxDeliveryWorker(
                adapters.open_uow,
                adapters.messenger,
                adapters.clock,
                IntervalScheduler(1.0),
            )
            async with asyncio.TaskGroup() as tasks:
                delivery_task = tasks.create_task(delivery.run_forever())
                worker_task = asyncio.create_task(app.worker.run_forever())
                try:
                    await app.bot.start_polling(bot, close_bot_session=False)
                finally:
                    delivery_task.cancel()
    finally:
        if worker_task is not None:
            worker_task.cancel()
            with suppress(asyncio.CancelledError):
                await worker_task
        await runner.cleanup()
        await http_client.aclose()
        await engine.dispose()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
    except Exception:
        logging.getLogger("kurs_mayak.ops").error(
            "",
            extra={
                "correlation_id": str(uuid4()),
                "operation": "bot_run",
                "code": "InternalError",
            },
        )
        raise SystemExit("Bot stopped. See the structured operations log.") from None
