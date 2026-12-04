"""Tests for FiatHistoryProvider (Bitstamp EUR/USD + Twelve Data USD/RUB)."""

from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID

import httpx
import pytest

from contracts import AppError, AssetPair, ErrorCode, Quote, SeriesKind
from dynamics import HourlyDynamicsService
from infrastructure.db.catalog import PAIRS
from infrastructure.providers.fiat_history import (
    BITSTAMP_OHLC_URL,
    BITSTAMP_SOURCE,
    CROSS_SOURCE,
    ProviderRateLimitError,
    TWELVEDATA_SOURCE,
    TWELVEDATA_TIME_SERIES_URL,
    FiatHistoryProvider,
)
from ports import UnitOfWork

NOW = datetime(2026, 12, 4, 18, 30, tzinfo=UTC)
CURRENT_HOUR = datetime(2026, 12, 4, 18, 0, tzinfo=UTC)
FIAT_PAIRS = [
    AssetPair(p["id"], p["base_code"], p["quote_code"], p["kind"])  # type: ignore[arg-type]
    for p in PAIRS
    if p["kind"] == "fiat"
]
PAIR_BY_CODE = {(p.base_code, p.quote_code): p for p in FIAT_PAIRS}


@dataclass
class FrozenClock:
    value: datetime = NOW

    def now(self) -> datetime:
        return self.value


@dataclass
class MemoryHourlyRepo:
    pairs: dict[UUID, AssetPair] = field(default_factory=lambda: {p.id: p for p in FIAT_PAIRS})
    stored: dict[tuple[UUID, str, datetime], Quote] = field(default_factory=dict)

    async def get_pair(self, pair_id: UUID) -> AssetPair | None:
        return self.pairs.get(pair_id)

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
        return sorted(items, key=lambda q: (q.quoted_at, q.source))

    async def save(self, quotes: Sequence[Quote], *, kind: SeriesKind) -> None:
        assert kind == "hour"
        for quote in quotes:
            self.stored[(quote.pair_id, quote.source, quote.quoted_at)] = quote


def _bitstamp_candle(open_at: datetime, close: str) -> dict[str, str]:
    return {
        "timestamp": str(int(open_at.timestamp())),
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": "10",
    }


def _td_candle(open_at: datetime, close: str) -> dict[str, str]:
    return {
        "datetime": open_at.strftime("%Y-%m-%d %H:%M:%S"),
        "open": close,
        "high": close,
        "low": close,
        "close": close,
    }


@pytest.mark.asyncio
async def test_fetches_closed_candles_and_computes_cross_and_inverse_rates() -> None:
    requests: list[httpx.Request] = []
    # Window [15:30, 18:30] -> closed hours 16:00, 17:00, 18:00 (open: 15:00, 16:00, 17:00)
    h15 = datetime(2026, 12, 4, 15, 0, tzinfo=UTC)
    h16 = datetime(2026, 12, 4, 16, 0, tzinfo=UTC)
    h17 = datetime(2026, 12, 4, 17, 0, tzinfo=UTC)
    h18_unclosed = datetime(2026, 12, 4, 18, 0, tzinfo=UTC)

    def handle(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if str(request.url).startswith(BITSTAMP_OHLC_URL):
            assert request.url.params["step"] == "3600"
            assert request.url.params["exclude_current_candle"] == "true"
            return httpx.Response(
                200,
                json={
                    "data": {
                        "pair": "EUR/USD",
                        "ohlc": [
                            _bitstamp_candle(h15, "1.10"),
                            _bitstamp_candle(h16, "1.20"),
                            _bitstamp_candle(h17, "1.25"),
                        ],
                    }
                },
            )
        assert str(request.url).startswith(TWELVEDATA_TIME_SERIES_URL)
        assert request.url.params["symbol"] == "USD/RUB"
        assert request.url.params["interval"] == "1h"
        assert request.url.params["timezone"] == "UTC"
        assert request.headers["Authorization"] == "apikey td-secret"
        # Include an unclosed current bar (18:00) that must be filtered out.
        return httpx.Response(
            200,
            json={
                "status": "ok",
                "values": [
                    _td_candle(h18_unclosed, "999.0"),
                    _td_candle(h17, "100"),
                    _td_candle(h16, "95"),
                    _td_candle(h15, "90"),
                ],
            },
        )

    start = NOW - timedelta(hours=3)
    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        quotes = await provider.get_series_batch(FIAT_PAIRS, start, NOW)

    assert len(requests) == 2

    by_pair: dict[tuple[str, str], list[Quote]] = {}
    for quote in quotes:
        pair = next(p for p in FIAT_PAIRS if p.id == quote.pair_id)
        by_pair.setdefault((pair.base_code, pair.quote_code), []).append(quote)

    expected_times = [
        datetime(2026, 12, 4, 16, 0, tzinfo=UTC),
        datetime(2026, 12, 4, 17, 0, tzinfo=UTC),
        datetime(2026, 12, 4, 18, 0, tzinfo=UTC),
    ]
    assert [q.quoted_at for q in by_pair[("EUR", "USD")]] == expected_times
    assert [q.price for q in by_pair[("EUR", "USD")]] == [
        Decimal("1.10"),
        Decimal("1.20"),
        Decimal("1.25"),
    ]
    assert all(q.source == BITSTAMP_SOURCE for q in by_pair[("EUR", "USD")])

    assert [q.price for q in by_pair[("USD", "EUR")]] == [
        Decimal(1) / Decimal("1.10"),
        Decimal(1) / Decimal("1.20"),
        Decimal(1) / Decimal("1.25"),
    ]
    assert all(q.source == BITSTAMP_SOURCE for q in by_pair[("USD", "EUR")])

    assert [q.quoted_at for q in by_pair[("USD", "RUB")]] == expected_times
    assert [q.price for q in by_pair[("USD", "RUB")]] == [
        Decimal("90"),
        Decimal("95"),
        Decimal("100"),
    ]
    assert all(q.source == TWELVEDATA_SOURCE for q in by_pair[("USD", "RUB")])

    assert [q.price for q in by_pair[("RUB", "USD")]] == [
        Decimal(1) / Decimal("90"),
        Decimal(1) / Decimal("95"),
        Decimal(1) / Decimal("100"),
    ]
    assert all(q.source == TWELVEDATA_SOURCE for q in by_pair[("RUB", "USD")])

    assert [q.quoted_at for q in by_pair[("EUR", "RUB")]] == expected_times
    assert [q.price for q in by_pair[("EUR", "RUB")]] == [
        Decimal("99.00"),
        Decimal("114.00"),
        Decimal("125.00"),
    ]
    assert all(q.source == CROSS_SOURCE for q in by_pair[("EUR", "RUB")])

    assert [q.price for q in by_pair[("RUB", "EUR")]] == [
        Decimal(1) / Decimal("99.00"),
        Decimal(1) / Decimal("114.00"),
        Decimal(1) / Decimal("125.00"),
    ]
    assert all(q.source == CROSS_SOURCE for q in by_pair[("RUB", "EUR")])


@pytest.mark.asyncio
async def test_chunking_sorts_and_deduplicates_overlapping_boundary_hours() -> None:
    bitstamp_calls = 0
    td_calls = 0
    # Request exact hour range [12:00, 18:00] -> open hours 11:00..17:00 (7 candles)
    start = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)
    end = datetime(2026, 12, 4, 18, 0, tzinfo=UTC)

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal bitstamp_calls, td_calls
        if str(request.url).startswith(BITSTAMP_OHLC_URL):
            bitstamp_calls += 1
            req_start = int(request.url.params["start"])
            req_end = int(request.url.params["end"])
            # Simulate overlapping boundary hour (include req_end + 1h on chunk 1)
            extra_end = req_end + 3600 if bitstamp_calls == 1 else req_end
            candles = [
                _bitstamp_candle(datetime.fromtimestamp(ts, tz=UTC), f"1.{idx + 10}")
                for idx, ts in enumerate(range(req_start, extra_end + 1, 3600))
            ]
            # Shuffle order to verify sorting
            candles.reverse()
            return httpx.Response(200, json={"data": {"ohlc": candles}})

        td_calls += 1
        c_start = datetime.strptime(request.url.params["start_date"], "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=UTC
        )
        c_end = datetime.strptime(request.url.params["end_date"], "%Y-%m-%d %H:%M:%S").replace(
            tzinfo=UTC
        )
        # Overlap previous boundary by 1h on chunk 2
        overlap_start = c_start - timedelta(hours=1) if td_calls == 2 else c_start
        values = []
        cursor = overlap_start
        while cursor <= c_end:
            values.append(_td_candle(cursor, "95.5"))
            cursor += timedelta(hours=1)
        values.reverse()
        return httpx.Response(200, json={"status": "ok", "values": values})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = FiatHistoryProvider(
            client,
            "td-secret",
            FrozenClock(end),
            bitstamp_chunk_limit=3,
            twelvedata_chunk_limit=4,
        )
        eur_rub = PAIR_BY_CODE[("EUR", "RUB")]
        series = await provider.get_series(eur_rub, start, end)

    assert bitstamp_calls == 3  # 7 hours / chunk 3 -> 3 chunks
    assert td_calls == 2  # 7 hours / chunk 4 -> 2 chunks
    timestamps = [q.quoted_at for q in series]
    assert len(timestamps) == 7
    assert timestamps == sorted(timestamps)
    assert len(set(timestamps)) == 7
    assert timestamps[0] == start
    assert timestamps[-1] == end


@pytest.mark.asyncio
async def test_missing_component_hours_preserve_gaps_visible_to_dynamics_service() -> None:
    # Window: 1 day ending at NOW (18:30Z -> closed hours prev_day 19:00 .. today 18:00 = 24 hours)
    start = NOW - timedelta(days=1)
    first_open = datetime(2026, 12, 3, 18, 0, tzinfo=UTC)  # closes 19:00
    hours = [first_open + timedelta(hours=i) for i in range(24)]
    missing_td_hour = first_open + timedelta(hours=5)
    missing_bs_hour = first_open + timedelta(hours=10)

    def handle(request: httpx.Request) -> httpx.Response:
        if str(request.url).startswith(BITSTAMP_OHLC_URL):
            candles = [
                _bitstamp_candle(h, "1.10") for h in hours if h != missing_bs_hour
            ]
            return httpx.Response(200, json={"data": {"ohlc": candles}})
        values = [_td_candle(h, "95.0") for h in hours if h != missing_td_hour]
        return httpx.Response(200, json={"status": "ok", "values": values})

    repo = MemoryHourlyRepo()

    @asynccontextmanager
    async def open_uow() -> AsyncIterator[UnitOfWork]:
        yield type("UOW", (), {"quotes": repo})()  # type: ignore[misc]

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        quotes = await provider.get_series_batch(FIAT_PAIRS, start, NOW)

    await repo.save(quotes, kind="hour")
    service = HourlyDynamicsService(open_uow, FrozenClock())

    eur_usd_dyn = await service.analyze(PAIR_BY_CODE[("EUR", "USD")].id, 1)
    usd_rub_dyn = await service.analyze(PAIR_BY_CODE[("USD", "RUB")].id, 1)
    eur_rub_dyn = await service.analyze(PAIR_BY_CODE[("EUR", "RUB")].id, 1)
    rub_eur_dyn = await service.analyze(PAIR_BY_CODE[("RUB", "EUR")].id, 1)

    assert eur_usd_dyn.sample_count == 23
    assert usd_rub_dyn.sample_count == 23
    assert eur_rub_dyn.sample_count == 22
    assert rub_eur_dyn.sample_count == 22


@pytest.mark.asyncio
async def test_missing_boundary_hour_in_usd_rub_causes_history_incomplete() -> None:
    start = NOW - timedelta(days=1)
    first_open = datetime(2026, 12, 3, 18, 0, tzinfo=UTC)
    hours = [first_open + timedelta(hours=i) for i in range(24)]
    last_open = hours[-1]  # closes at 18:00 today; omitting simulates weekend close

    def handle(request: httpx.Request) -> httpx.Response:
        if str(request.url).startswith(BITSTAMP_OHLC_URL):
            return httpx.Response(
                200, json={"data": {"ohlc": [_bitstamp_candle(h, "1.10") for h in hours]}}
            )
        return httpx.Response(
            200,
            json={"status": "ok", "values": [_td_candle(h, "95.0") for h in hours if h != last_open]},
        )

    repo = MemoryHourlyRepo()

    @asynccontextmanager
    async def open_uow() -> AsyncIterator[UnitOfWork]:
        yield type("UOW", (), {"quotes": repo})()  # type: ignore[misc]

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        quotes = await provider.get_series_batch(FIAT_PAIRS, start, NOW)

    await repo.save(quotes, kind="hour")
    service = HourlyDynamicsService(open_uow, FrozenClock())

    # EUR/USD still succeeds (24 points), while EUR/RUB sees missing boundary hour -> HistoryIncomplete
    assert (await service.analyze(PAIR_BY_CODE[("EUR", "USD")].id, 1)).sample_count == 24
    with pytest.raises(AppError) as caught:
        await service.analyze(PAIR_BY_CODE[("EUR", "RUB")].id, 1)
    assert caught.value.code is ErrorCode.HISTORY_INCOMPLETE


@pytest.mark.asyncio
@pytest.mark.parametrize("days", [1, 7, 30])
async def test_30_day_load_serves_1_7_30_days_for_all_fiat_pairs(days: int) -> None:
    start_30d = NOW - timedelta(days=30)
    first_open = datetime(2026, 11, 4, 18, 0, tzinfo=UTC)  # closes 19:00
    hours = [first_open + timedelta(hours=i) for i in range(720)]
    calls = 0

    def handle(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if str(request.url).startswith(BITSTAMP_OHLC_URL):
            return httpx.Response(
                200,
                json={
                    "data": {
                        "ohlc": [
                            _bitstamp_candle(h, "1.10" if i == 0 else "1.20")
                            for i, h in enumerate(hours)
                        ]
                    }
                },
            )
        return httpx.Response(
            200,
            json={
                "status": "ok",
                "values": [
                    _td_candle(h, "90" if i == 0 else "100")
                    for i, h in enumerate(hours)
                ],
            },
        )

    repo = MemoryHourlyRepo()

    @asynccontextmanager
    async def open_uow() -> AsyncIterator[UnitOfWork]:
        yield type("UOW", (), {"quotes": repo})()  # type: ignore[misc]

    async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        quotes = await provider.get_series_batch(FIAT_PAIRS, start_30d, NOW)

    assert calls == 2  # 1 Bitstamp + 1 Twelve Data for all 6 pairs over 30 days
    await repo.save(quotes, kind="hour")

    service = HourlyDynamicsService(open_uow, FrozenClock())
    for pair in FIAT_PAIRS:
        result = await service.analyze(pair.id, days)  # type: ignore[arg-type]
        assert result.sample_count == days * 24


@pytest.mark.asyncio
async def test_handles_rate_limits_missing_key_and_empty_no_data_responses() -> None:
    def bitstamp_rate_limit(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400,
            headers={"Retry-After": "12"},
            json={"code": "400.002", "errors": ["Rate limit exceeded"]},
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(bitstamp_rate_limit)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        with pytest.raises(ProviderRateLimitError) as caught:
            await provider.get_series(PAIR_BY_CODE[("EUR", "USD")], NOW - timedelta(days=1), NOW)
    assert caught.value.code is ErrorCode.QUOTE_UNAVAILABLE
    assert caught.value.retryable
    assert caught.value.retry_after_seconds == 12.0

    # Empty Twelve Data key only breaks RUB pairs, not Bitstamp pairs
    def bitstamp_ok(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"data": {"ohlc": []}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(bitstamp_ok)) as client:
        provider = FiatHistoryProvider(client, "", FrozenClock())
        assert await provider.get_series(PAIR_BY_CODE[("EUR", "USD")], NOW - timedelta(days=1), NOW) == []
        with pytest.raises(AppError) as caught_td:
            await provider.get_series(PAIR_BY_CODE[("USD", "RUB")], NOW - timedelta(days=1), NOW)
    assert caught_td.value.code is ErrorCode.QUOTE_UNAVAILABLE

    # Twelve Data "No data is available" 400 JSON returns empty gaps rather than raising
    def td_no_data(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "code": 400,
                "message": "No data is available on the specified dates.",
                "status": "error",
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(td_no_data)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        assert await provider.get_series(PAIR_BY_CODE[("USD", "RUB")], NOW - timedelta(days=1), NOW) == []

    # Twelve Data 429 JSON raises ProviderRateLimitError
    def td_429(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"code": 429, "message": "Credits exhausted", "status": "error"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(td_429)) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        with pytest.raises(ProviderRateLimitError):
            await provider.get_series(PAIR_BY_CODE[("USD", "RUB")], NOW - timedelta(days=1), NOW)


@pytest.mark.asyncio
async def test_rejects_crypto_or_invalid_pairs() -> None:
    async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: httpx.Response(200))) as client:
        provider = FiatHistoryProvider(client, "td-secret", FrozenClock())
        crypto_pair = AssetPair(UUID(int=99), "BTC", "USD", "crypto")
        with pytest.raises(AppError) as caught_crypto:
            await provider.get_series(crypto_pair, NOW - timedelta(days=1), NOW)
        assert caught_crypto.value.code is ErrorCode.UNSUPPORTED_ASSET

        bad_fiat = AssetPair(UUID(int=98), "USD", "USD", "fiat")
        with pytest.raises(AppError) as caught_invalid:
            await provider.get_series(bad_fiat, NOW - timedelta(days=1), NOW)
        assert caught_invalid.value.code is ErrorCode.INVALID_PAIR
