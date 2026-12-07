from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from contracts import AssetPair, OutboxEvent, TriggerEvent, trigger_payload
from outbox_delivery import OutboxDeliveryWorker
from ports import OutboxRepository
from telegram_delivery import TelegramMessenger


@pytest.mark.asyncio
@pytest.mark.parametrize("condition,price,symbol", [("ge", "101.25", "≥"), ("le", "98.75", "≤")])
async def test_alert_from_outbox_reaches_telegram_with_required_fields(telegram_api, condition, price, symbol):
    bot, requests = telegram_api
    detected_at = datetime(2026, 12, 5, 12, 0, 7, tzinfo=UTC)
    event = TriggerEvent(
        id=UUID(int=1), alert_id=UUID(int=2), trigger_seq=1,
        pair=AssetPair(UUID(int=3), "BTC", "USD", "crypto"),
        price=Decimal(price), threshold=Decimal("100"), condition=condition,
        detected_at=detected_at, quoted_at=detected_at - timedelta(seconds=5), chat_id=42,
    )
    row = OutboxEvent(
        id=event.id, alert_id=event.alert_id, trigger_seq=event.trigger_seq,
        payload=trigger_payload(event), status="pending", attempts=0,
        next_attempt_at=None, lease_until=None, sent_at=None,
        telegram_message_id=None, last_error_code=None,
    )
    outbox = AsyncMock(spec=OutboxRepository)
    outbox.fetch_due.return_value = [row]
    outbox.lease.return_value = outbox.mark_attempt_started.return_value = True
    outbox.finish_delivery.return_value = "sent"

    @asynccontextmanager
    async def open_uow():
        yield SimpleNamespace(outbox=outbox, commit=AsyncMock())

    now = detected_at + timedelta(seconds=1)
    worker = OutboxDeliveryWorker(open_uow, TelegramMessenger(bot), SimpleNamespace(now=lambda: now), AsyncMock())
    await worker.step()

    (request,) = requests
    method, form = request
    assert method == "sendMessage" and form["chat_id"] == "42"
    assert form["text"].splitlines() == [
        "Сработало уведомление по BTC/USD",
        f"Курс: {price.replace('.', ',')} USD",
        f"Условие: курс {symbol} 100 USD",
        "Время срабатывания: 05.12.2026 12:00:07 UTC",
    ]
    outbox.finish_delivery.assert_awaited_once()
    delivery = outbox.finish_delivery.await_args
    assert delivery.args == (event.id,)
    assert delivery.kwargs["status"] == "sent" and delivery.kwargs["message_id"] == 1
