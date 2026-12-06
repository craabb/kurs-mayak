import asyncio
import logging
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation
from uuid import UUID

from contracts import AssetPair, OutboxEvent, OutboxStatus, TriggerEvent
from ports import Clock, DeliveryFailed, DeliveryRetry, DeliveryUncertain
from ports import Messenger, OpenUnitOfWork, Scheduler

logger = logging.getLogger(__name__)

BATCH_SIZE = 20
LEASE_FOR = timedelta(seconds=30)
SEND_TIMEOUT = 10
MAX_ATTEMPTS = 5


def _decode(row: OutboxEvent) -> TriggerEvent:
    data = row.payload
    kind, condition = data["kind"], data["condition"]
    if kind not in ("fiat", "crypto") or condition not in ("ge", "le"):
        raise ValueError("Invalid pair kind or alert condition")

    price = Decimal(str(data["price"]))
    threshold = Decimal(str(data["threshold"]))
    if any(not value.is_finite() or value <= 0 for value in (price, threshold)):
        raise ValueError("Invalid price or threshold")

    detected_at = datetime.fromisoformat(str(data["detected_at"]))
    quoted_at = datetime.fromisoformat(str(data["quoted_at"]))
    if detected_at.utcoffset() is None or quoted_at.utcoffset() is None:
        raise ValueError("Missing timezone")

    return TriggerEvent(
        id=row.id,
        alert_id=row.alert_id,
        trigger_seq=row.trigger_seq,
        pair=AssetPair(
            UUID(str(data["pair_id"])),
            str(data["base_code"]),
            str(data["quote_code"]),
            kind,
        ),
        price=price,
        threshold=threshold,
        condition=condition,
        detected_at=detected_at,
        quoted_at=quoted_at,
        chat_id=int(str(data["chat_id"])),
    )


class OutboxDeliveryWorker:
    def __init__(
        self,
        open_uow: OpenUnitOfWork,
        messenger: Messenger,
        clock: Clock,
        scheduler: Scheduler,
    ) -> None:
        self._open_uow = open_uow
        self._messenger = messenger
        self._clock = clock
        self._scheduler = scheduler

    async def step(self) -> None:
        now = self._clock.now()
        async with self._open_uow() as uow:
            await uow.outbox.expire_leases(now)
            rows = await uow.outbox.fetch_due(now, limit=BATCH_SIZE)
            await uow.commit()
        async with asyncio.TaskGroup() as deliveries:
            for row in rows:
                deliveries.create_task(self._deliver(row))

    async def run_forever(self) -> None:
        while True:
            await self.step()
            await self._scheduler.tick()

    async def _deliver(self, row: OutboxEvent) -> None:
        now = self._clock.now()
        until = now + LEASE_FOR
        async with self._open_uow() as uow:
            if not await uow.outbox.lease(
                row.id, now=now, until=until, expected_attempts=row.attempts,
            ):
                return
            await uow.commit()

        attempt = row.attempts + 1
        started_at = next_attempt_at = message_id = error = None
        status: OutboxStatus = "failed"

        try:
            event = _decode(row)
        except (KeyError, ValueError, TypeError, InvalidOperation):
            error = "InvalidPayload"
        else:
            started_at = self._clock.now()
            async with self._open_uow() as uow:
                if not await uow.outbox.mark_attempt_started(
                        row.id, attempt=attempt, lease_until=until, started_at=started_at,
                ):
                    return
                await uow.commit()

            send_started_at = self._clock.now()
            remaining = (until - send_started_at).total_seconds()
            if remaining <= 0:
                return

            if attempt == 1:
                delay = (send_started_at - event.detected_at).total_seconds()
                logger.info("", extra={
                    "operation": "outbox.first_attempt",
                    "correlation_id": str(row.id),
                    "alert_id": str(row.alert_id),
                    "code": "OK" if delay <= 60 else "DeadlineExceeded",
                    "age_seconds": delay,
                })

            try:
                async with asyncio.timeout(min(SEND_TIMEOUT, remaining)):
                    message_id = await self._messenger.send_alert(event)
                status = "sent"
            except DeliveryRetry as exc:
                error = str(exc)
                if attempt < MAX_ATTEMPTS:
                    status = "retry"
                    next_attempt_at = self._clock.now() + timedelta(
                        seconds=max(1, exc.retry_after)
                    )
            except DeliveryFailed as exc:
                error = str(exc) or "DeliveryFailed"
            except (DeliveryUncertain, TimeoutError) as exc:
                status = "unknown"
                error = str(exc) or type(exc).__name__

        async with self._open_uow() as uow:
            saved_status = await uow.outbox.finish_delivery(
                row.id,
                attempt=attempt,
                lease_until=until,
                status=status,
                finished_at=self._clock.now(),
                attempted_at=started_at,
                next_attempt_at=next_attempt_at,
                message_id=message_id,
                error=error,
            )
            await uow.commit()

        if saved_status is not None:
            logger.info("", extra={
                "operation": f"outbox.{saved_status}",
                "correlation_id": str(row.id),
                "alert_id": str(row.alert_id),
                "code": error or "OK",
            })