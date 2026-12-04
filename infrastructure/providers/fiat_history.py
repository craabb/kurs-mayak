"""Hourly fiat history provider using Bitstamp OHLC (EUR/USD) and Twelve Data (USD/RUB)."""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
import json
import logging
import time
from uuid import UUID, uuid4

import httpx

from contracts import AppError, AssetPair, ErrorCode, Quote
from ports import Clock, HistoryProvider

logger = logging.getLogger(__name__)

BITSTAMP_OHLC_URL = "https://www.bitstamp.net/api/v2/ohlc/eurusd/"
CRYPTO_MARKETS = {
    ("BTC", "USD"): "btcusd",
    ("BTC", "EUR"): "btceur",
    ("BTC", "RUB"): "btcusd",
    ("ETH", "USD"): "ethusd",
    ("ETH", "EUR"): "etheur",
    ("ETH", "RUB"): "ethusd",
}
TWELVEDATA_TIME_SERIES_URL = "https://api.twelvedata.com/time_series"
BITSTAMP_SOURCE = "bitstamp"
TWELVEDATA_SOURCE = "twelvedata"
CROSS_SOURCE = "bitstamp+twelvedata"

FIAT_CODES = frozenset({"USD", "EUR", "RUB"})
HOUR = timedelta(hours=1)
BITSTAMP_MAX_CANDLES = 1000
TWELVEDATA_MAX_CANDLES = 5000

HISTORY_UNAVAILABLE_MESSAGE = "Исторические данные временно недоступны. Попробуйте позже."
UNSUPPORTED_ASSET_MESSAGE = "Поддерживаются только валютные пары."
INVALID_PAIR_MESSAGE = "Выбранная валютная пара не поддерживается."


class ProviderRateLimitError(AppError):
    """Retryable upstream rate-limit error carrying optional Retry-After delay."""

    def __init__(
        self,
        user_message: str,
        *,
        correlation_id: UUID,
        retry_after_seconds: float | None = None,
    ) -> None:
        super().__init__(
            ErrorCode.QUOTE_UNAVAILABLE,
            user_message,
            retryable=True,
            correlation_id=correlation_id,
        )
        self.retry_after_seconds = retry_after_seconds


def floor_hour(value: datetime) -> datetime:
    """Truncate an aware datetime to the start of its UTC hour."""
    utc = value.astimezone(UTC)
    return utc.replace(minute=0, second=0, microsecond=0)


def _unavailable_error(correlation_id: UUID) -> AppError:
    return AppError(
        ErrorCode.QUOTE_UNAVAILABLE,
        HISTORY_UNAVAILABLE_MESSAGE,
        retryable=True,
        correlation_id=correlation_id,
    )


def _require_aware_range(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    if start.utcoffset() is None or end.utcoffset() is None:
        raise ValueError("Границы периода должны содержать часовой пояс")
    start_utc = start.astimezone(UTC)
    end_utc = end.astimezone(UTC)
    if start_utc >= end_utc:
        raise ValueError("Начало периода должно быть раньше окончания")
    return start_utc, end_utc


def _validate_fiat_pairs(pairs: Sequence[AssetPair], correlation_id: UUID) -> None:
    for pair in pairs:
        if pair.kind != "fiat":
            raise AppError(
                ErrorCode.UNSUPPORTED_ASSET,
                UNSUPPORTED_ASSET_MESSAGE,
                retryable=False,
                correlation_id=correlation_id,
            )
        if (
            pair.base_code not in FIAT_CODES
            or pair.quote_code not in FIAT_CODES
            or pair.base_code == pair.quote_code
        ):
            raise AppError(
                ErrorCode.INVALID_PAIR,
                INVALID_PAIR_MESSAGE,
                retryable=False,
                correlation_id=correlation_id,
            )


def _parse_positive_decimal(value: object) -> Decimal | None:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        return None
    try:
        parsed = value if isinstance(value, Decimal) else Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not parsed.is_finite() or parsed <= 0:
        return None
    return parsed


def _parse_retry_after(response: httpx.Response) -> float | None:
    raw = response.headers.get("Retry-After")
    if raw is None:
        return None
    try:
        seconds = float(raw.strip())
    except ValueError:
        return None
    return seconds if seconds > 0 else None


def _parse_twelvedata_datetime(raw: object) -> datetime | None:
    if not isinstance(raw, str) or not raw.strip():
        return None
    text = raw.strip()
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        try:
            parsed = datetime.strptime(text, "%Y-%m-%d %H:%M:%S")
        except ValueError:
            return None
    if parsed.utcoffset() is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _merge_candles(
    chunks: Sequence[Sequence[tuple[datetime, Decimal]]],
    *,
    first_close: datetime,
    last_close: datetime,
) -> dict[datetime, Decimal]:
    """Sort and deduplicate closed hourly candles by UTC close timestamp."""
    by_hour: dict[datetime, Decimal] = {}
    for chunk in chunks:
        for close_at, price in chunk:
            if first_close <= close_at <= last_close:
                by_hour[close_at] = price
    return dict(sorted(by_hour.items()))


def _iter_chunks(
    open_start: datetime, open_end: datetime, max_candles: int
) -> Sequence[tuple[datetime, datetime]]:
    chunks: list[tuple[datetime, datetime]] = []
    cursor = open_start
    step_span = timedelta(hours=max_candles - 1)
    while cursor <= open_end:
        chunk_end = min(open_end, cursor + step_span)
        chunks.append((cursor, chunk_end))
        cursor = chunk_end + HOUR
    return chunks


def _build_pair_quotes(
    pair: AssetPair,
    eur_usd: dict[datetime, Decimal],
    usd_rub: dict[datetime, Decimal],
    received_at: datetime,
) -> list[Quote]:
    base, quote = pair.base_code, pair.quote_code
    if (base, quote) == ("EUR", "USD"):
        return [
            Quote(pair.id, price, BITSTAMP_SOURCE, close_at, received_at)
            for close_at, price in eur_usd.items()
        ]
    if (base, quote) == ("USD", "EUR"):
        return [
            Quote(pair.id, Decimal(1) / price, BITSTAMP_SOURCE, close_at, received_at)
            for close_at, price in eur_usd.items()
        ]
    if (base, quote) == ("USD", "RUB"):
        return [
            Quote(pair.id, price, TWELVEDATA_SOURCE, close_at, received_at)
            for close_at, price in usd_rub.items()
        ]
    if (base, quote) == ("RUB", "USD"):
        return [
            Quote(pair.id, Decimal(1) / price, TWELVEDATA_SOURCE, close_at, received_at)
            for close_at, price in usd_rub.items()
        ]

    common_hours = sorted(eur_usd.keys() & usd_rub.keys())
    if (base, quote) == ("EUR", "RUB"):
        return [
            Quote(
                pair.id,
                eur_usd[close_at] * usd_rub[close_at],
                CROSS_SOURCE,
                close_at,
                received_at,
            )
            for close_at in common_hours
        ]
    # ("RUB", "EUR")
    return [
        Quote(
            pair.id,
            Decimal(1) / (eur_usd[close_at] * usd_rub[close_at]),
            CROSS_SOURCE,
            close_at,
            received_at,
        )
        for close_at in common_hours
    ]


class FiatHistoryProvider(HistoryProvider):
    """Fetches closed 1h fiat history from Bitstamp (EUR/USD) and Twelve Data (USD/RUB)."""

    def __init__(
        self,
        client: httpx.AsyncClient,
        twelvedata_api_key: str | None,
        clock: Clock,
        *,
        bitstamp_url: str = BITSTAMP_OHLC_URL,
        twelvedata_url: str = TWELVEDATA_TIME_SERIES_URL,
        bitstamp_chunk_limit: int = BITSTAMP_MAX_CANDLES,
        twelvedata_chunk_limit: int = TWELVEDATA_MAX_CANDLES,
        timeout: float = 10.0,
        include_crypto: bool = False,
    ) -> None:
        if bitstamp_chunk_limit < 1 or bitstamp_chunk_limit > BITSTAMP_MAX_CANDLES:
            raise ValueError(f"bitstamp_chunk_limit должен быть в диапазоне 1..{BITSTAMP_MAX_CANDLES}")
        if twelvedata_chunk_limit < 1 or twelvedata_chunk_limit > TWELVEDATA_MAX_CANDLES:
            raise ValueError(
                f"twelvedata_chunk_limit должен быть в диапазоне 1..{TWELVEDATA_MAX_CANDLES}"
            )
        self._client = client
        self._twelvedata_api_key = (twelvedata_api_key or "").strip()
        self._clock = clock
        self._bitstamp_url = bitstamp_url
        self._twelvedata_url = twelvedata_url
        self._bitstamp_chunk_limit = bitstamp_chunk_limit
        self._twelvedata_chunk_limit = twelvedata_chunk_limit
        self._timeout = timeout
        self._include_crypto = include_crypto

    async def _request_json(
        self,
        url: str,
        *,
        params: dict[str, str],
        headers: dict[str, str] | None,
        operation: str,
        correlation_id: UUID,
    ) -> object:
        started = time.monotonic()
        try:
            response = await self._client.get(
                url,
                params=params,
                headers=headers,
                timeout=self._timeout,
            )
            if response.status_code == 429:
                retry_after = _parse_retry_after(response)
                raise ProviderRateLimitError(
                    HISTORY_UNAVAILABLE_MESSAGE,
                    correlation_id=correlation_id,
                    retry_after_seconds=retry_after,
                )
            payload = json.loads(response.text, parse_float=Decimal, parse_int=Decimal)
            if response.status_code == 400 and isinstance(payload, dict):
                code = str(payload.get("code", ""))
                if code == "400.002":
                    raise ProviderRateLimitError(
                        HISTORY_UNAVAILABLE_MESSAGE,
                        correlation_id=correlation_id,
                        retry_after_seconds=_parse_retry_after(response),
                    )
            response.raise_for_status()
            return payload
        except ProviderRateLimitError:
            duration_ms = round((time.monotonic() - started) * 1000, 2)
            logger.warning(
                "fiat history provider rate limited",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": operation,
                    "code": ErrorCode.QUOTE_UNAVAILABLE.value,
                    "duration_ms": duration_ms,
                },
            )
            raise
        except (httpx.HTTPError, ValueError) as exc:
            duration_ms = round((time.monotonic() - started) * 1000, 2)
            logger.warning(
                "fiat history request failed",
                extra={
                    "correlation_id": str(correlation_id),
                    "operation": operation,
                    "code": ErrorCode.QUOTE_UNAVAILABLE.value,
                    "duration_ms": duration_ms,
                },
            )
            raise _unavailable_error(correlation_id) from exc

    async def _fetch_bitstamp_chunk(
            self,
            chunk_start: datetime,
            chunk_end: datetime,
            correlation_id: UUID,
            *,
            market_symbol: str = "eurusd",
    ) -> list[tuple[datetime, Decimal]]:
        url = (
            self._bitstamp_url if market_symbol == "eurusd"
            else f"https://www.bitstamp.net/api/v2/ohlc/{market_symbol}/"
        )
        params = {
            "step": "3600",
            "exclude_current_candle": "true",
            "limit": str(self._bitstamp_chunk_limit),
            "start": str(int(chunk_start.timestamp())),
            "end": str(int(chunk_end.timestamp())),
        }
        payload = await self._request_json(
            url,
            params=params,
            headers=None,
            operation="bitstamp.ohlc",
            correlation_id=correlation_id,
        )
        if not isinstance(payload, dict):
            raise _unavailable_error(correlation_id)
        data = payload.get("data")
        if not isinstance(data, dict):
            raise _unavailable_error(correlation_id)
        candles = data.get("ohlc")
        if not isinstance(candles, list):
            raise _unavailable_error(correlation_id)

        points: list[tuple[datetime, Decimal]] = []
        for row in candles:
            if not isinstance(row, dict):
                continue
            ts = row.get("timestamp")
            if isinstance(ts, bool) or not isinstance(ts, (Decimal, int, str)):
                continue
            try:
                seconds = int(ts)
                if seconds <= 0:
                    continue
                open_at = datetime.fromtimestamp(seconds, tz=UTC)
            except (ValueError, OverflowError, OSError):
                continue
            price = _parse_positive_decimal(row.get("close"))
            if price is None or open_at != floor_hour(open_at):
                continue
            points.append((open_at + HOUR, price))
        return points

    async def _fetch_twelvedata_chunk(
        self, chunk_start: datetime, chunk_end: datetime, correlation_id: UUID
    ) -> list[tuple[datetime, Decimal]]:
        params = {
            "symbol": "USD/RUB",
            "interval": "1h",
            "timezone": "UTC",
            "start_date": chunk_start.strftime("%Y-%m-%d %H:%M:%S"),
            "end_date": (chunk_end + HOUR - timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S"),
            "outputsize": str(self._twelvedata_chunk_limit),
            "order": "ASC",
        }
        payload = await self._request_json(
            self._twelvedata_url,
            params=params,
            headers={"Authorization": f"apikey {self._twelvedata_api_key}"},
            operation="twelvedata.time_series",
            correlation_id=correlation_id,
        )
        if not isinstance(payload, dict):
            raise _unavailable_error(correlation_id)

        if payload.get("status") == "error":
            code = payload.get("code")
            message = str(payload.get("message", ""))
            if str(code) == "429":
                raise ProviderRateLimitError(
                    HISTORY_UNAVAILABLE_MESSAGE,
                    correlation_id=correlation_id,
                )
            if str(code) == "400" and "no data" in message.lower():
                return []
            raise _unavailable_error(correlation_id)

        values = payload.get("values")
        if values is None:
            return []
        if not isinstance(values, list):
            raise _unavailable_error(correlation_id)

        points: list[tuple[datetime, Decimal]] = []
        for row in values:
            if not isinstance(row, dict):
                continue
            open_at = _parse_twelvedata_datetime(row.get("datetime"))
            if open_at is None or open_at != floor_hour(open_at):
                continue
            price = _parse_positive_decimal(row.get("close"))
            if price is None:
                continue
            points.append((open_at + HOUR, price))
        return points

    async def _fetch_bitstamp_series(
            self,
            market_symbol: str,
            open_start: datetime,
            open_end: datetime,
            *,
            first_close: datetime,
            last_close: datetime,
            correlation_id: UUID,
    ) -> dict[datetime, Decimal]:
        chunks = [
            await self._fetch_bitstamp_chunk(
                chunk_start,
                chunk_end,
                correlation_id,
                market_symbol=market_symbol,
            )
            for chunk_start, chunk_end in _iter_chunks(
                open_start, open_end, self._bitstamp_chunk_limit,
            )
        ]
        return _merge_candles(chunks, first_close=first_close, last_close=last_close)

    async def _fetch_usd_rub(
        self,
        open_start: datetime,
        open_end: datetime,
        *,
        first_close: datetime,
        last_close: datetime,
        correlation_id: UUID,
    ) -> dict[datetime, Decimal]:
        if not self._twelvedata_api_key:
            raise _unavailable_error(correlation_id)
        chunks = [
            await self._fetch_twelvedata_chunk(chunk_start, chunk_end, correlation_id)
            for chunk_start, chunk_end in _iter_chunks(
                open_start, open_end, self._twelvedata_chunk_limit
            )
        ]
        return _merge_candles(chunks, first_close=first_close, last_close=last_close)

    async def get_series_batch(
            self, pairs: Sequence[AssetPair], start: datetime, end: datetime
    ) -> Sequence[Quote]:
        start, end = _require_aware_range(start, end)
        fiat_pairs = [
            pair for pair in pairs
            if pair.kind != "crypto" or not self._include_crypto
        ]
        correlation_id = uuid4()
        _validate_fiat_pairs(fiat_pairs, correlation_id)

        markets_by_pair: dict[UUID, str] = {}
        if self._include_crypto:
            for pair in pairs:
                if pair.kind != "crypto":
                    continue
                market = CRYPTO_MARKETS.get((pair.base_code, pair.quote_code))
                if market is None:
                    raise AppError(
                        ErrorCode.INVALID_PAIR,
                        INVALID_PAIR_MESSAGE,
                        retryable=False,
                        correlation_id=correlation_id,
                    )
                markets_by_pair[pair.id] = market

        first_close = floor_hour(start)
        if first_close < start:
            first_close += HOUR
        last_close = min(floor_hour(end), floor_hour(self._clock.now()))
        if not pairs or first_close > last_close:
            return []
        open_start, open_end = first_close - HOUR, last_close - HOUR

        markets = set(markets_by_pair.values())
        if any("EUR" in (pair.base_code, pair.quote_code) for pair in fiat_pairs):
            markets.add("eurusd")

        requests = {
            market: self._fetch_bitstamp_series(
                market, open_start, open_end,
                first_close=first_close,
                last_close=last_close,
                correlation_id=correlation_id,
            )
            for market in sorted(markets)
        }
        if any("RUB" in (pair.base_code, pair.quote_code) for pair in pairs):
            requests["USD/RUB"] = self._fetch_usd_rub(
                open_start, open_end,
                first_close=first_close,
                last_close=last_close,
                correlation_id=correlation_id,
            )

        fetched = await asyncio.gather(*requests.values())
        series = dict(zip(requests, fetched, strict=True))
        eur_usd = series.get("eurusd", {})
        usd_rub = series.get("USD/RUB", {})
        received_at = self._clock.now().astimezone(UTC)
        quotes: list[Quote] = []

        for pair in pairs:
            if pair.kind != "crypto":
                quotes.extend(_build_pair_quotes(pair, eur_usd, usd_rub, received_at))
                continue

            prices = series[markets_by_pair[pair.id]]
            source = BITSTAMP_SOURCE
            if pair.quote_code == "RUB":
                source = CROSS_SOURCE
                prices = {
                    hour: price * usd_rub[hour]
                    for hour, price in prices.items()
                    if hour in usd_rub
                }

            quotes.extend(
                Quote(pair.id, price, source, hour, received_at)
                for hour, price in prices.items()
            )
        return quotes

    async def get_series(
        self, pair: AssetPair, start: datetime, end: datetime
    ) -> Sequence[Quote]:
        return await self.get_series_batch([pair], start, end)
