"""Управление пороговыми уведомлениями от имени пользователя."""

from collections.abc import Sequence
from dataclasses import replace
from decimal import Decimal
from uuid import UUID, uuid4

from contracts import Alert, AlertCondition, AppError, ErrorCode
from ports import IdGenerator, OpenUnitOfWork


def _error(code: ErrorCode, message: str) -> AppError:
    return AppError(code, message, retryable=False, correlation_id=uuid4())


class AlertManagementService:
    def __init__(self, open_uow: OpenUnitOfWork, ids: IdGenerator) -> None:
        self._open_uow = open_uow
        self._ids = ids

    async def create(
        self, actor_id: UUID, pair_id: UUID, condition: AlertCondition, threshold: Decimal
    ) -> Alert:
        if condition not in ("ge", "le"):
            raise _error(ErrorCode.INVALID_CONDITION, "Выберите допустимое условие.")
        if not isinstance(threshold, Decimal) or not threshold.is_finite():
            raise _error(ErrorCode.INVALID_NUMBER, "Введите числовое значение.")
        if threshold <= 0:
            raise _error(ErrorCode.NON_POSITIVE_VALUE, "Значение должно быть больше нуля.")

        async with self._open_uow() as uow:
            if await uow.quotes.get_pair(pair_id) is None:
                raise _error(ErrorCode.INVALID_PAIR, "Пара активов не найдена.")
            alert = Alert(self._ids.next(), actor_id, pair_id, condition, threshold)
            saved = await uow.alerts.save(alert, expected_version=None)
            await uow.commit()
            return saved

    async def list(self, actor_id: UUID) -> Sequence[Alert]:
        async with self._open_uow() as uow:
            return await uow.alerts.list_for_user(actor_id)

    async def set_active(self, actor_id: UUID, alert_id: UUID, active: bool) -> Alert:
        async with self._open_uow() as uow:
            alert = await uow.alerts.get(actor_id, alert_id)
            if alert is None:
                raise _error(ErrorCode.NOT_FOUND, "Уведомление не найдено.")
            if alert.active == active:
                return alert

            changed = (
                replace(alert, active=True, last_match=None, last_quote_at=None)
                if active else replace(alert, active=False)
            )
            saved = await uow.alerts.save(changed, expected_version=alert.version)
            if not active:
                await uow.outbox.cancel_for_alert(alert_id, include_sending=False)
            await uow.commit()
            return saved

    async def delete(self, actor_id: UUID, alert_id: UUID) -> None:
        async with self._open_uow() as uow:
            await uow.alerts.delete(actor_id, alert_id)
            await uow.commit()