from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal, localcontext
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from contracts import AppError, AssetPair, ErrorCode, Quote
from conversion import DecimalConversionService, parse_amount


def make_service(kind, base, price):
    pair = AssetPair(uuid4(), base, "USD", kind)
    now = datetime.now(UTC)
    rates = SimpleNamespace(
        get_current=AsyncMock(return_value=Quote(pair.id, Decimal(price), "test", now, now))
    )
    quotes = SimpleNamespace(get_pair=AsyncMock(return_value=pair))

    @asynccontextmanager
    async def open_uow():
        yield SimpleNamespace(quotes=quotes)

    return DecimalConversionService(rates, open_uow), pair.id, rates


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("kind", "base", "direction", "amount", "price", "display"),
    [
        ("crypto", "BTC", "to_quote", " 2,00 ", "0.5025", "1,01 USD"),
        ("crypto", "BTC", "to_base", "2.00000003", "2", "1,00000002 BTC"),
        ("crypto", "BTC", "to_base", "0.000000009", "1", "Менее 0,00000001 BTC"),
        ("crypto", "BTC", "to_base", "0.00000001", "1", "0,00000001 BTC"),
        ("fiat", "EUR", "to_base", "2.01", "2", "1,01 EUR"),
        ("fiat", "EUR", "to_quote", "1", "1.004999999999999999999999999999999999999", "1,00 USD"),
    ],
)
async def test_conversion_display(kind, base, direction, amount, price, display):
    service, pair_id, rates = make_service(kind, base, price)
    with localcontext() as context:
        context.prec = 3
        result = await service.convert(pair_id, direction, amount)
    assert result.display_value == display
    assert result.quote is rates.get_current.return_value


@pytest.mark.asyncio
async def test_conversion_retains_unrounded_amount():
    service, pair_id, _ = make_service("crypto", "BTC", "0.5025")
    result = await service.convert(pair_id, "to_quote", Decimal("2.00"))
    assert result.output_amount == Decimal("1.005")
    assert result.input_amount == Decimal("2.00")


@pytest.mark.asyncio
@pytest.mark.parametrize("direction,amount,price,display", [
    ("to_quote", "1", "1.004999", "1,00 USD"),
    ("to_quote", "1", "1.005000", "1,01 USD"),
    ("to_quote", "1", "1.005001", "1,01 USD"),
    ("to_base", "2.0000000299", "2", "1,00000001 BTC"),
    ("to_base", "2.0000000300", "2", "1,00000002 BTC"),
    ("to_base", "2.0000000301", "2", "1,00000002 BTC"),
    ("to_base", "0.000000019999", "2", "Менее 0,00000001 BTC"),
    ("to_base", "0.000000020000", "2", "0,00000001 BTC"),
    ("to_base", "0.000000020001", "2", "0,00000001 BTC"),
])
async def test_crypto_rounding_boundaries(direction, amount, price, display):
    service, pair_id, _ = make_service("crypto", "BTC", price)
    result = await service.convert(pair_id, direction, amount)
    assert result.display_value == display


@pytest.mark.asyncio
async def test_crypto_amount_precision_is_checked_before_getting_quote():
    service, pair_id, rates = make_service("crypto", "BTC", "1")
    with pytest.raises(AppError) as error:
        await service.convert(pair_id, "to_quote", "1.000000000")
    assert error.value.code == ErrorCode.PRECISION_EXCEEDED
    rates.get_current.assert_not_called()


@pytest.mark.parametrize(
    ("value", "code"),
    [
        ("NaN", ErrorCode.INVALID_NUMBER),
        (Decimal("sNaN"), ErrorCode.INVALID_NUMBER),
        ("Infinity", ErrorCode.INVALID_NUMBER),
        ("1e3", ErrorCode.INVALID_NUMBER),
        ("1,2.3", ErrorCode.INVALID_NUMBER),
        ("1 000", ErrorCode.INVALID_NUMBER),
        ("", ErrorCode.INVALID_NUMBER),
        ("-1", ErrorCode.NON_POSITIVE_VALUE),
        ("-0,00", ErrorCode.NON_POSITIVE_VALUE),
    ],
)
def test_invalid_amount(value, code):
    with pytest.raises(AppError) as error:
        parse_amount(value)
    assert error.value.code == code
