"""Переходы порога и формирование событий без работы с БД и Telegram."""

from dataclasses import replace
from datetime import datetime
from uuid import UUID

from contracts import AlertState, Quote, TriggerEvent
from ports import Clock, IdGenerator
from services import AlertEvaluator


def _transition(state: AlertState, quote: Quote) -> tuple[AlertState, bool]:
    alert = state.alert
    if not alert.active:
        return state, False
    if alert.pair_id != state.pair.id or quote.pair_id != alert.pair_id:
        raise ValueError("Пара котировки должна совпадать с парой уведомления")
    if alert.condition not in ("ge", "le"):
        raise ValueError("Неизвестное условие порога")

    previous_time = alert.last_quote_at
    if previous_time is not None:
        if previous_time.utcoffset() is None:
            raise ValueError("last_quote_at должен содержать часовой пояс")
        if quote.quoted_at <= previous_time:
            return state, False

    matches = (
        quote.price >= alert.threshold if alert.condition == "ge"
        else quote.price <= alert.threshold
    )
    triggered = alert.last_match is False and matches
    changed = replace(
        alert,
        last_match=matches,
        last_quote_at=quote.quoted_at,
        trigger_seq=alert.trigger_seq + (1 if triggered else 0),
    )
    return replace(state, alert=changed), triggered


def _make_event(
    state: AlertState, quote: Quote, event_id: UUID, detected_at: datetime
) -> TriggerEvent:
    if detected_at.utcoffset() is None:
        raise ValueError("detected_at должен содержать часовой пояс")
    alert = state.alert
    return TriggerEvent(
        id=event_id,
        alert_id=alert.id,
        trigger_seq=alert.trigger_seq,
        pair=state.pair,
        price=quote.price,
        threshold=alert.threshold,
        condition=alert.condition,
        detected_at=detected_at,
        quoted_at=quote.quoted_at,
        chat_id=state.chat_id,
    )


def evaluate_alert(
    state: AlertState,
    quote: Quote,
    *,
    event_id: UUID,
    detected_at: datetime,
) -> tuple[AlertState, TriggerEvent | None]:
    """Чистая функция: идентификатор и время обнаружения передаются явно.

    None в last_match означает первое наблюдение после создания или включения.
    Оно фиксирует исходную зону, без события. Временной порядок определяется
    по quoted_at, независимо от времени загрузки котировки.
    """
    changed, triggered = _transition(state, quote)
    event = _make_event(changed, quote, event_id, detected_at) if triggered else None
    return changed, event


class ThresholdAlertEvaluator(AlertEvaluator):
    """Адаптер контракта HLD 4.2 с подменяемыми часами и генератором UUID."""

    def __init__(self, clock: Clock, ids: IdGenerator) -> None:
        self._clock = clock
        self._ids = ids

    def evaluate(
        self, state: AlertState, quote: Quote
    ) -> tuple[AlertState, TriggerEvent | None]:
        changed, triggered = _transition(state, quote)
        if not triggered:
            return changed, None
        return changed, _make_event(changed, quote, self._ids.next(), self._clock.now())
