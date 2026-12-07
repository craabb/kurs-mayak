"""Проверки ALERT-02: переходы порога, время точки и повторное включение."""

from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import pytest

from alert_evaluator import ThresholdAlertEvaluator, evaluate_alert
from alerts import AlertManagementService
from contracts import Alert, AlertState, AssetPair, Quote, TriggerEvent, trigger_payload


NOW = datetime(2026, 12, 5, 12, 0, tzinfo=UTC)
PAIR = AssetPair(UUID(int=1), "BTC", "USD", "crypto")
EVENT_ID = UUID(int=5)


def initial(*, condition="ge", last_match=None, active=True, seq=0, last_time=None):
    return AlertState(
        Alert(
            UUID(int=2), UUID(int=3), PAIR.id, condition, Decimal("100"),
            active=active, last_match=last_match, last_quote_at=last_time,
            trigger_seq=seq, version=7,
        ),
        PAIR,
        123456,
    )


def point(price, seconds=0, **changes):
    moment = NOW + timedelta(seconds=seconds)
    quote = Quote(PAIR.id, Decimal(price), "fixture", moment, moment + timedelta(seconds=1))
    return replace(quote, **changes)


def evaluate(state, quote):
    return evaluate_alert(state, quote, event_id=EVENT_ID, detected_at=NOW + timedelta(minutes=1))


@pytest.mark.parametrize("condition,price,matches", [
    ("ge", "99.9999999999999999999999999999", False),
    ("ge", "100", True), ("ge", "101", True),
    ("le", "99", True), ("le", "100", True),
    ("le", "100.0000000000000000000000000001", False),
])
def test_first_observation_records_zone_without_sending(condition, price, matches):
    before = initial(condition=condition, seq=4)
    after, event = evaluate(before, point(price))
    assert event is None
    assert after.alert.last_match is matches
    assert after.alert.last_quote_at == NOW
    assert after.alert.trigger_seq == 4
    assert before.alert.last_match is None and before.alert.last_quote_at is None


@pytest.mark.parametrize("condition,price", [("ge", "100"), ("ge", "101"), ("le", "100"), ("le", "99")])
def test_false_to_true_produces_complete_event_and_preserves_input(condition, price):
    before = initial(condition=condition, last_match=False, seq=9, last_time=NOW-timedelta(seconds=1))
    quote = point(price)
    after, event = evaluate(before, quote)
    assert after.alert == replace(before.alert, last_match=True, last_quote_at=NOW, trigger_seq=10)
    assert after.pair is before.pair and after.chat_id == before.chat_id
    assert event == TriggerEvent(
        EVENT_ID, before.alert.id, 10, PAIR, Decimal(price), Decimal("100"),
        condition, NOW+timedelta(minutes=1), NOW, before.chat_id,
    )
    assert before.alert.last_match is False and before.alert.trigger_seq == 9
    payload = trigger_payload(event)
    assert payload["trigger_seq"] == 10 and payload["price"] == price
    assert payload["chat_id"] == before.chat_id


@pytest.mark.parametrize("condition,outside,inside", [
    ("ge", "99", "101"),
    ("le", "101", "99"),
    ("ge", "99.9999999999999999999999999999", "100.0000000000000000000000000001"),
    ("le", "100.0000000000000000000000000001", "99.9999999999999999999999999999"),
])
def test_repeat_in_same_zone_is_silent_and_new_crossing_gets_next_sequence(condition, outside, inside):
    state = initial(condition=condition, seq=5)
    event_steps, sequences = [], []
    prices = [outside, "100", inside, "100", outside, "100", inside]
    for step, price in enumerate(prices):
        state, event = evaluate(state, point(price, step))
        assert state.alert.last_match is (step not in (0, 4))
        if event:
            assert event.price == Decimal("100")
            event_steps.append(step)
            sequences.append(event.trigger_seq)
    assert event_steps == [1, 5]
    assert sequences == [6, 7]
    assert state.alert.last_match is True and state.alert.trigger_seq == 7


@pytest.mark.parametrize("condition,previous,price,new_match", [
    ("ge", True, "100", True), ("ge", True, "99", False), ("ge", False, "99", False),
    ("le", True, "100", True), ("le", True, "101", False), ("le", False, "101", False),
])
def test_non_triggering_new_points_still_advance_time(condition, previous, price, new_match):
    before = initial(condition=condition, last_match=previous, seq=2, last_time=NOW-timedelta(seconds=1))
    after, event = evaluate(before, point(price))
    assert event is None and after.alert.last_match is new_match
    assert after.alert.last_quote_at == NOW and after.alert.trigger_seq == 2


@pytest.mark.parametrize("seconds", [0, -1, -60])
@pytest.mark.parametrize("last_match,price", [(False, "101"), (True, "99")])
def test_duplicate_or_older_point_does_not_change_zone_even_if_received_later(seconds, last_match, price):
    before = initial(last_match=last_match, seq=3, last_time=NOW)
    quote = point(price, seconds, received_at=NOW+timedelta(hours=1))
    after, event = evaluate(before, quote)
    assert after is before and event is None


def test_replaying_triggering_point_does_not_create_second_event():
    state = initial(last_match=False, last_time=NOW-timedelta(seconds=1))
    state, event = evaluate(state, point("100"))
    replayed, repeated = evaluate(state, point("101"))
    assert event is not None and state.alert.trigger_seq == 1
    assert replayed is state and repeated is None


def test_older_point_cannot_rearm_an_already_matching_alert():
    state = initial(last_match=True, seq=1, last_time=NOW)
    ignored, event = evaluate(state, point("99", -1))
    assert ignored is state and event is None
    after, event = evaluate(ignored, point("101", 1))
    assert event is None and after.alert.trigger_seq == 1


def test_microsecond_newer_point_is_not_a_duplicate():
    state = initial(last_match=False, last_time=NOW)
    quote = point("100", quoted_at=NOW+timedelta(microseconds=1))
    after, event = evaluate(state, quote)
    assert event is not None and after.alert.last_quote_at == quote.quoted_at


def test_equal_instant_in_different_time_zone_is_a_duplicate():
    moscow = timezone(timedelta(hours=3))
    before = initial(last_match=False, last_time=NOW.astimezone(moscow))
    after, event = evaluate(before, point("100"))
    assert after is before and event is None


@pytest.mark.parametrize("last_match", [None, False, True])
def test_inactive_alert_keeps_entire_state(last_match):
    before = initial(active=False, last_match=last_match, seq=8, last_time=NOW-timedelta(seconds=1))
    after, event = evaluate(before, point("101"))
    assert after is before and event is None


def test_pure_function_is_deterministic_for_identical_inputs():
    state = initial(last_match=False, last_time=NOW-timedelta(seconds=1))
    quote = point("100")
    assert evaluate(state, quote) == evaluate(state, quote)


def test_wrong_quote_or_state_pair_is_rejected():
    state = initial(last_match=False)
    wrong_pair = replace(PAIR, id=UUID(int=99))
    for bad_state, bad_quote in [
        (state, point("100", pair_id=wrong_pair.id)),
        (replace(state, pair=wrong_pair), point("100")),
    ]:
        with pytest.raises(ValueError, match="Пара котировки"):
            evaluate(bad_state, bad_quote)


def test_unknown_condition_is_rejected():
    with pytest.raises(ValueError, match="условие порога"):
        evaluate(initial(condition="gt"), point("100"))


def test_naive_last_time_is_rejected():
    with pytest.raises(ValueError, match="last_quote_at"):
        evaluate(initial(last_match=False, last_time=NOW.replace(tzinfo=None)), point("100"))


def test_naive_detection_time_is_rejected_for_event():
    with pytest.raises(ValueError, match="detected_at"):
        evaluate_alert(
            initial(last_match=False), point("100"), event_id=EVENT_ID,
            detected_at=NOW.replace(tzinfo=None),
        )


def test_contract_adapter_reads_clock_and_id_only_when_event_is_created():
    clock = SimpleNamespace(now=Mock(return_value=NOW+timedelta(seconds=30)))
    ids = SimpleNamespace(next=Mock(side_effect=[UUID(int=10), UUID(int=11)]))
    evaluator = ThresholdAlertEvaluator(clock, ids)
    state = initial()
    events = []
    for step, price in enumerate(["99", "100", "101", "99", "100"]):
        state, event = evaluator.evaluate(state, point(price, step))
        if event:
            events.append(event)
    assert [event.id for event in events] == [UUID(int=10), UUID(int=11)]
    assert all(event.detected_at == NOW+timedelta(seconds=30) for event in events)
    assert [event.quoted_at for event in events] == [NOW+timedelta(seconds=1), NOW+timedelta(seconds=4)]
    assert ids.next.call_count == 2 and clock.now.call_count == 2


def test_independent_alerts_for_the_same_pair_have_independent_sequences():
    first = initial(last_match=False, seq=1)
    second = initial(last_match=True, seq=4)
    second = replace(second, alert=replace(second.alert, id=UUID(int=50)))
    first, first_event = evaluate(first, point("101"))
    second, second_event = evaluate(second, point("101"))
    assert first_event.trigger_seq == 2
    assert second_event is None and second.alert.trigger_seq == 4


@pytest.mark.asyncio
@pytest.mark.parametrize("condition,outside,inside", [("ge", "99", "101"), ("le", "101", "99")])
async def test_real_management_service_reactivation_resets_baseline_and_preserves_sequence(condition, outside, inside):
    from contextlib import asynccontextmanager
    from unittest.mock import AsyncMock

    state = initial(condition=condition, last_match=False, last_time=NOW-timedelta(seconds=1))
    state, first_event = evaluate(state, point(inside))
    assert first_event.trigger_seq == 1
    row = state.alert

    async def get(actor_id, alert_id):
        assert actor_id == row.user_id and alert_id == row.id
        return row

    async def save(value, *, expected_version):
        nonlocal row
        assert expected_version == row.version
        row = replace(value, version=row.version+1)
        return row

    uow = SimpleNamespace(
        alerts=SimpleNamespace(get=get, save=save),
        outbox=SimpleNamespace(cancel_for_alert=AsyncMock()), commit=AsyncMock(),
    )
    @asynccontextmanager
    async def open_uow():
        yield uow

    service = AlertManagementService(open_uow, SimpleNamespace(next=Mock()))
    row = await service.set_active(row.user_id, row.id, False)
    disabled_state = replace(state, alert=row)
    assert evaluate(disabled_state, point(inside, 1)) == (disabled_state, None)
    row = await service.set_active(row.user_id, row.id, True)
    assert row.last_match is None and row.last_quote_at is None and row.trigger_seq == 1
    state = replace(state, alert=row)
    state, event = evaluate(state, point(inside, 2))
    assert event is None and state.alert.last_match is True
    state, event = evaluate(state, point(outside, 3))
    assert event is None and state.alert.last_match is False
    state, event = evaluate(state, point(inside, 4))
    assert event.trigger_seq == 2 and state.alert.trigger_seq == 2
