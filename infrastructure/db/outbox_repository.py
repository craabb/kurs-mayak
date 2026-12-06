"""Async PostgreSQL implementation of OutboxRepository (DB-03)."""

from collections.abc import Sequence
from datetime import datetime
from uuid import UUID, uuid4

from sqlalchemy import select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from contracts import OutboxEvent
from infrastructure.db.models import NotificationOutboxModel
from sqlalchemy import func, or_, select, update

from contracts import OutboxEvent, OutboxStatus
from infrastructure.db.models import AlertModel, NotificationOutboxModel


class PostgresOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_contract(row: NotificationOutboxModel) -> OutboxEvent:
        return OutboxEvent(
            id=row.id,
            alert_id=row.alert_id,
            trigger_seq=row.trigger_seq,
            payload=row.payload,
            status=row.status,  # type: ignore[arg-type]
            attempts=row.attempts,
            next_attempt_at=row.next_attempt_at,
            lease_until=row.lease_until,
            sent_at=row.sent_at,
            telegram_message_id=row.telegram_message_id,
            last_error_code=row.last_error_code,
        )

    async def enqueue(
        self, alert_id: UUID, trigger_seq: int, payload: dict
    ) -> None:
        """Идемпотентная вставка: UNIQUE(alert_id, trigger_seq) (HLD 6.1)."""
        statement = insert(NotificationOutboxModel).values(
            id=uuid4(),
            alert_id=alert_id,
            trigger_seq=trigger_seq,
            payload=payload,
            status="pending",
            attempts=0,
            next_attempt_at=func.now(),
        )
        await self._session.execute(
            statement.on_conflict_do_nothing(
                index_elements=[
                    NotificationOutboxModel.alert_id,
                    NotificationOutboxModel.trigger_seq,
                ]
            )
        )
        await self._session.flush()

    async def fetch_due(self, now: datetime, *, limit: int) -> Sequence[OutboxEvent]:
        rows = (
            await self._session.scalars(
                select(NotificationOutboxModel)
                .where(
                    NotificationOutboxModel.status.in_(("pending", "retry")),
                    or_(
                        NotificationOutboxModel.next_attempt_at.is_(None),
                        NotificationOutboxModel.next_attempt_at <= now,
                    ),
                )
                .order_by(
                    NotificationOutboxModel.next_attempt_at.asc().nulls_first(),
                    NotificationOutboxModel.id,
                )
                .limit(limit)
            )
        ).all()
        return [self._to_contract(row) for row in rows]

    async def lease(
            self, event_id: UUID, *, now: datetime, until: datetime, expected_attempts: int
    ) -> bool:
        row = NotificationOutboxModel
        result = await self._session.execute(
            update(row)
            .where(
                row.id == event_id,
                row.status.in_(("pending", "retry")),
                or_(row.next_attempt_at.is_(None), row.next_attempt_at <= now),
                row.attempts == expected_attempts,
            )
            .values(
                status="sending",
                lease_until=until,
                attempts=row.attempts + 1,
                attempt_started_at=None,
            )
        )
        return result.rowcount == 1

    async def expire_leases(self, now: datetime) -> None:
        row = NotificationOutboxModel
        expired = (
            row.status == "sending",
            or_(row.lease_until.is_(None), row.lease_until <= now),
        )
        await self._session.execute(
            update(row)
            .where(*expired, row.attempt_started_at.is_(None))
            .values(
                status="retry",
                attempts=func.greatest(row.attempts - 1, 0),
                lease_until=None,
                next_attempt_at=now,
                last_error_code="LeaseExpiredBeforeSend",
            )
        )
        await self._session.execute(
            update(row)
            .where(*expired, row.attempt_started_at.is_not(None))
            .values(
                status="unknown",
                lease_until=None,
                next_attempt_at=None,
                last_error_code="LeaseExpired",
            )
        )

    async def mark_attempt_started(
            self, event_id: UUID, *, attempt: int, lease_until: datetime, started_at: datetime
    ) -> bool:
        row = NotificationOutboxModel
        result = await self._session.execute(
            update(row)
            .where(
                row.id == event_id,
                row.status == "sending",
                row.attempts == attempt,
                row.lease_until == lease_until,
                row.lease_until > started_at,
                row.attempt_started_at.is_(None),
            )
            .values(
                attempt_started_at=started_at,
                first_attempt_at=func.coalesce(row.first_attempt_at, started_at),
            )
        )
        return result.rowcount == 1

    async def finish_delivery(
            self,
            event_id: UUID,
            *,
            attempt: int,
            lease_until: datetime,
            status: OutboxStatus,
            finished_at: datetime,
            attempted_at: datetime | None,
            next_attempt_at: datetime | None = None,
            message_id: int | None = None,
            error: str | None = None,
    ) -> OutboxStatus | None:
        row = NotificationOutboxModel

        if status == "retry":
            active = await self._session.scalar(
                select(AlertModel.active)
                .join(row, row.alert_id == AlertModel.id)
                .where(row.id == event_id)
                .with_for_update(of=AlertModel)
            )
            if not active:
                status, next_attempt_at = "cancelled", None

        result = await self._session.execute(
            update(row)
            .where(
                row.id == event_id,
                row.status == "sending",
                row.attempts == attempt,
                row.lease_until == lease_until,
            )
            .values(
                status=status,
                first_attempt_at=func.coalesce(row.first_attempt_at, attempted_at),
                next_attempt_at=next_attempt_at,
                lease_until=None,
                sent_at=finished_at if status == "sent" else None,
                telegram_message_id=message_id,
                last_error_code=error,
            )
        )
        return status if result.rowcount == 1 else None

    async def cancel_for_alert(self, alert_id: UUID, *, include_sending: bool = True) -> None:
        row = NotificationOutboxModel
        cancellable = (
            row.status.in_(("pending", "retry", "sending"))
            if include_sending
            else or_(
                row.status.in_(("pending", "retry")),
                (row.status == "sending") & row.attempt_started_at.is_(None),
            )
        )
        await self._session.execute(
            update(row)
            .where(row.alert_id == alert_id, cancellable)
            .values(status="cancelled", lease_until=None, next_attempt_at=None)
        )
        await self._session.flush()