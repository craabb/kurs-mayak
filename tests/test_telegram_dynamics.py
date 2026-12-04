"""Tests for dynamics screen rounding and formatting rules (HIST-01)."""

from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID

import pytest

from contracts import DialogSession, DynamicsResult
from telegram_dynamics import (
    DYNAMICS_RESULT,
    _result_screen,
    format_dynamics_minmax,
    format_dynamics_value,
)


@pytest.mark.parametrize(
    ("raw", "signed", "expected"),
    [
        ("-0.00007670048940079023961369764", True, "-0.000077"),
        ("-0.68518289", True, "-0.69"),
        ("10.12345678", True, "+10.12"),
        ("10.05064", False, "10.0506"),
        ("0.0999", False, "0.1"),
        ("-0.0055", True, "-0.0055"),
        ("0.00555", True, "+0.0056"),
        ("-0.00555", True, "-0.0056"),
        ("0.000000145", False, "0.00000015"),
        ("0.000000009", True, "+Менее 0.00000001"),
        ("-0.000000004", True, "-Менее 0.00000001"),
        ("0.000000004", False, "Менее 0.00000001"),
        ("0", True, "0"),
        ("90", False, "90"),
    ],
)
def test_format_dynamics_value_rounding_rules(raw: str, signed: bool, expected: str) -> None:
    assert format_dynamics_value(Decimal(raw), signed=signed) == expected


@pytest.mark.parametrize(
    ("minimum", "maximum", "expected_min", "expected_max"),
    [
        (
            "0.01110478946796754252483985364",
            "0.01120377651442060776263049944",
            "0.011105",
            "0.011204",
        ),
        ("90", "120", "90", "120"),
        ("95.1234", "95.1234", "95.12", "95.12"),
        ("90.1234", "95.1234", "90.12", "95.12"),
        ("0.000000004", "0.000000015", "Менее 0.00000001", "0.00000002"),
        ("1.000000004", "1.000000015", "1", "1.00000002"),
    ],
)
def test_format_dynamics_minmax_rules(
    minimum: str, maximum: str, expected_min: str, expected_max: str
) -> None:
    assert format_dynamics_minmax(Decimal(minimum), Decimal(maximum)) == (
        expected_min,
        expected_max,
    )


def test_result_screen_matches_rub_eur_rounding_example() -> None:
    session = DialogSession(
        user_id=UUID(int=1),
        state=DYNAMICS_RESULT,
        payload={"base_code": "RUB", "quote_code": "EUR"},
        version=2,
    )
    result = DynamicsResult(
        pair_id=UUID(int=2),
        period_start=datetime(2026, 12, 3, 17, 0, tzinfo=UTC),
        period_end=datetime(2026, 12, 4, 16, 0, tzinfo=UTC),
        start_price=Decimal("0.0111941634"),
        end_price=Decimal("0.0111174629"),
        absolute_change=Decimal("-0.00007670048940079023961369764"),
        percent_change=Decimal("-0.68518289"),
        minimum=Decimal("0.01110478946796754252483985364"),
        maximum=Decimal("0.01120377651442060776263049944"),
        direction="down",
        sample_count=24,
        source="bitstamp+twelvedata",
    )

    text, _ = _result_screen(session, result, "1 день")

    assert (
        text
        == "Динамика\n"
        "RUB/EUR\n"
        "Период анализа: 1 день\n\n"
        "Изменение (Δ): -0.000077 EUR\n"
        "Изменение (Δ%): -0.69%\n"
        "Направление: снижение\n"
        "Минимум: 0.011105 EUR\n"
        "Максимум: 0.011204 EUR\n\n"
        "Фактическое начало: 03.12.2026 17:00:00 UTC\n"
        "Фактический конец: 04.12.2026 16:00:00 UTC"
    )
