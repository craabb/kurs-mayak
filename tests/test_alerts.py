from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from alerts import AlertManagementService
from contracts import AppError, AssetPair, ErrorCode


def setup_service():
    pair = AssetPair(uuid4(), "BTC", "USD", "crypto")
    rows = {}

    async def get(actor_id, alert_id):
        return rows.get((actor_id, alert_id))

    async def save(alert, *, expected_version):
        key = alert.user_id, alert.id
        previous = rows.get(key)
        assert expected_version == (previous.version if previous else None)
        saved = replace(alert, version=(expected_version or 0) + 1)
        rows[key] = saved
        return saved

    async def delete(actor_id, alert_id):
        if rows.pop((actor_id, alert_id), None) is None:
            raise AppError(
                ErrorCode.NOT_FOUND, "Уведомление не найдено.",
                retryable=False, correlation_id=uuid4(),
            )

    uow = SimpleNamespace(
        quotes=SimpleNamespace(get_pair=AsyncMock(side_effect=lambda id: pair if id == pair.id else None)),
        alerts=SimpleNamespace(
            get=AsyncMock(side_effect=get),
            save=AsyncMock(side_effect=save),
            delete=AsyncMock(side_effect=delete),
            list_for_user=AsyncMock(side_effect=lambda actor: [
                alert for (owner, _), alert in rows.items() if owner == actor
            ]),
        ),
        outbox=SimpleNamespace(cancel_for_alert=AsyncMock()),
        commit=AsyncMock(),
    )

    @asynccontextmanager
    async def open_uow():
        yield uow

    def new_service():
        return AlertManagementService(open_uow, SimpleNamespace(next=uuid4))

    return new_service, pair.id, uow, rows


@pytest.mark.asyncio
async def test_alert_lifecycle_uses_repository_and_preserves_trigger_sequence():
    new_service, pair_id, uow, rows = setup_service()
    actor = uuid4()
    alert = await new_service().create(actor, pair_id, "ge", Decimal("12.34"))
    assert alert.active and alert.last_match is None
    assert (alert.pair_id, alert.condition, alert.threshold) == (pair_id, "ge", Decimal("12.34"))
    assert await new_service().list(actor) == [alert]

    rows[actor, alert.id] = replace(
        alert, last_match=True, last_quote_at=datetime.now(UTC), trigger_seq=5,
    )
    disabled = await new_service().set_active(actor, alert.id, False)
    assert not disabled.active
    assert await new_service().set_active(actor, alert.id, False) == disabled
    assert await new_service().list(actor) == [disabled]
    uow.outbox.cancel_for_alert.assert_awaited_once_with(alert.id, include_sending=False)

    enabled = await new_service().set_active(actor, alert.id, True)
    assert enabled.active and enabled.last_match is None and enabled.last_quote_at is None
    assert enabled.trigger_seq == 5
    await new_service().delete(actor, alert.id)
    assert await new_service().list(actor) == []
    assert uow.commit.await_count == 4


@pytest.mark.asyncio
async def test_foreign_and_missing_alert_give_the_same_error():
    new_service, pair_id, uow, _ = setup_service()
    service = new_service()
    owner, stranger = uuid4(), uuid4()
    alert = await service.create(owner, pair_id, "le", Decimal("1"))
    assert await service.list(stranger) == []
    for operation in (service.set_active, service.delete):
        outcomes = []
        args = (False,) if operation == service.set_active else ()
        for target in (alert.id, uuid4()):
            with pytest.raises(AppError) as error:
                await operation(stranger, target, *args)
            outcomes.append((error.value.code, error.value.user_message, error.value.retryable))
        assert outcomes == [(ErrorCode.NOT_FOUND, "Уведомление не найдено.", False)] * 2
    assert await service.list(owner) == [alert]
    uow.commit.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("condition", "threshold", "code"),
    [
        ("gt", Decimal("1"), ErrorCode.INVALID_CONDITION),
        ("ge", "1", ErrorCode.INVALID_NUMBER),
        ("ge", Decimal("sNaN"), ErrorCode.INVALID_NUMBER),
        ("le", Decimal("Infinity"), ErrorCode.INVALID_NUMBER),
        ("le", Decimal("0"), ErrorCode.NON_POSITIVE_VALUE),
        ("le", Decimal("-1"), ErrorCode.NON_POSITIVE_VALUE),
    ],
)
async def test_invalid_alert_is_not_saved(condition, threshold, code):
    new_service, pair_id, uow, _ = setup_service()
    with pytest.raises(AppError) as error:
        await new_service().create(uuid4(), pair_id, condition, threshold)
    assert error.value.code == code
    uow.alerts.save.assert_not_called()


@pytest.mark.asyncio
async def test_unknown_pair_is_not_saved():
    new_service, _, uow, _ = setup_service()
    with pytest.raises(AppError) as error:
        await new_service().create(uuid4(), uuid4(), "ge", Decimal("1"))
    assert error.value.code == ErrorCode.INVALID_PAIR
    uow.alerts.save.assert_not_called()