"""Internal health endpoints, safe structured logs and Prometheus metrics."""

import asyncio
import json
import logging
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from contextlib import asynccontextmanager
from contextvars import ContextVar
from datetime import datetime
from time import monotonic, time
from uuid import UUID, uuid4

from aiohttp import web

from contracts import AppError

correlation_id: ContextVar[UUID | None] = ContextVar("correlation_id", default=None)
_LOG = logging.getLogger("kurs_mayak.ops")
_BUCKETS = (0.1, 0.5, 1.0, 1.5, 3.0, 10.0)
_QUEUE_STATES = ("pending", "retry", "sending", "unknown", "failed")


class SafeJsonFormatter(logging.Formatter):
    """Emit only whitelisted operational fields, never message or exception text."""

    def format(self, record: logging.LogRecord) -> str:
        fields = {
            "correlation_id": getattr(record, "correlation_id", ""),
            "operation": getattr(record, "operation", record.name),
            "code": getattr(record, "code", "Log"),
            "duration_ms": getattr(record, "duration_ms", None),
        }
        for key in ("pair_id", "alert_id", "age_seconds", "dependency"):
            value = getattr(record, key, None)
            if value is not None:
                fields[key] = value
        return json.dumps(fields, separators=(",", ":"), ensure_ascii=False)


def configure_logging() -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(SafeJsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(logging.INFO)


class Monitoring:
    def __init__(
        self,
        check_database: Callable[[], Awaitable[None]],
        read_outbox: Callable[[], Awaitable[tuple[Mapping[str, int], float]]],
    ) -> None:
        self._check_database = check_database
        self._read_outbox = read_outbox
        self._requests: Counter[tuple[str, str]] = Counter()
        self._duration_sum: Counter[str] = Counter()
        self._duration_buckets: Counter[tuple[str, float]] = Counter()
        self._dependency_up: dict[str, bool] = {}
        self._dependency_errors: Counter[str] = Counter()
        self._quote_timestamp: float | None = None
        self._last_check: float | None = None
        self._check_interval: float | None = None

    @asynccontextmanager
    async def operation(
        self,
        name: str,
        *,
        dependency: str | None = None,
        pair_id: UUID | None = None,
        alert_id: UUID | None = None,
    ) -> AsyncIterator[None]:
        operation_id = correlation_id.get() or uuid4()
        context_token = correlation_id.set(operation_id)
        started = monotonic()
        result = "success"
        code = "OK"
        try:
            yield
        except asyncio.CancelledError:
            result = "cancelled"
            code = "Cancelled"
            raise
        except Exception as error:
            result = "error"
            code = error.code.value if isinstance(error, AppError) else "InternalError"
            raise
        finally:
            elapsed = monotonic() - started
            self._requests[name, result] += 1
            self._duration_sum[name] += elapsed
            for boundary in _BUCKETS:
                if elapsed <= boundary:
                    self._duration_buckets[name, boundary] += 1
            if dependency is not None and result != "cancelled":
                self._dependency_up[dependency] = result == "success"
                if result == "error":
                    self._dependency_errors[dependency] += 1
            fields = {
                "correlation_id": str(operation_id),
                "operation": name,
                "code": code,
                "duration_ms": round(elapsed * 1000, 3),
            }
            if pair_id is not None:
                fields["pair_id"] = str(pair_id)
            if alert_id is not None:
                fields["alert_id"] = str(alert_id)
            _LOG.info("", extra=fields)
            correlation_id.reset(context_token)

    def quote_observed(self, quoted_at: datetime) -> None:
        self._quote_timestamp = quoted_at.timestamp()

    def check_observed(self) -> None:
        current = monotonic()
        if self._last_check is not None:
            self._check_interval = current - self._last_check
        self._last_check = current

    async def _probe[T](self, action: Callable[[], Awaitable[T]], dependency: str):
        try:
            async with self.operation(f"probe_{dependency}", dependency=dependency):
                async with asyncio.timeout(2):
                    return True, await action()
        except Exception:
            return False, None

    async def _live(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def _ready(self, request: web.Request) -> web.Response:
        ready, _ = await self._probe(self._check_database, "postgres")
        return web.json_response(
            {"status": "ok" if ready else "degraded"},
            status=200 if ready else 503,
        )

    async def _metrics(self, request: web.Request) -> web.Response:
        ready, _ = await self._probe(self._check_database, "postgres")
        queue_ok, queue_data = await self._probe(self._read_outbox, "outbox")
        lines = [
            "# TYPE mayak_ready gauge",
            f"mayak_ready {int(ready)}",
            "# TYPE mayak_operation_total counter",
        ]
        lines.extend(
            f'mayak_operation_total{{operation="{operation}",result="{result}"}} {count}'
            for (operation, result), count in sorted(self._requests.items())
        )
        lines.append("# TYPE mayak_operation_seconds histogram")
        for operation, duration in sorted(self._duration_sum.items()):
            count = sum(value for (name, _), value in self._requests.items() if name == operation)
            for boundary in _BUCKETS:
                lines.append(
                    f'mayak_operation_seconds_bucket{{operation="{operation}",le="{boundary:g}"}} '
                    f'{self._duration_buckets[operation, boundary]}'
                )
            lines.extend((
                f'mayak_operation_seconds_bucket{{operation="{operation}",le="+Inf"}} {count}',
                f'mayak_operation_seconds_count{{operation="{operation}"}} {count}',
                f'mayak_operation_seconds_sum{{operation="{operation}"}} {duration}',
            ))
        lines.extend((
            "# TYPE mayak_dependency_up gauge",
            *(
                f'mayak_dependency_up{{dependency="{name}"}} {int(ok)}'
                for name, ok in sorted(self._dependency_up.items())
            ),
            "# TYPE mayak_dependency_errors_total counter",
            *(
                f'mayak_dependency_errors_total{{dependency="{name}"}} {self._dependency_errors[name]}'
                for name in sorted(self._dependency_up)
            ),
        ))
        if self._quote_timestamp is not None:
            lines.append(f"mayak_quote_age_seconds {max(0.0, time() - self._quote_timestamp)}")
        if self._last_check is not None:
            lines.append(f"mayak_seconds_since_check {monotonic() - self._last_check}")
        if self._check_interval is not None:
            lines.append(f"mayak_check_interval_seconds {self._check_interval}")
        if queue_ok and queue_data is not None:
            counts, oldest_due = queue_data
            lines.append(f"mayak_outbox_oldest_due_seconds {oldest_due}")
            lines.extend(
                f'mayak_outbox_rows{{status="{status}"}} {counts.get(status, 0)}'
                for status in _QUEUE_STATES
            )
        return web.Response(text="\n".join(lines) + "\n", content_type="text/plain")

    def web_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/health/live", self._live)
        app.router.add_get("/health/ready", self._ready)
        app.router.add_get("/metrics", self._metrics)
        return app