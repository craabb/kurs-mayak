import json
import logging
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from aiohttp.test_utils import TestClient, TestServer

from monitored_adapters import ObservedQuoteProvider, ObservedScheduler
from monitoring import Monitoring, SafeJsonFormatter


@pytest.mark.asyncio
async def test_health_and_metrics_expose_dependency_degradation_safely(caplog):
    database = {"available": True}

    async def check_database():
        if not database["available"]:
            raise RuntimeError("postgres password and full private message")

    async def read_outbox():
        return {"pending": 2, "retry": 1, "unknown": 1}, 75.0

    provider = SimpleNamespace(
        get_batch=AsyncMock(side_effect=RuntimeError("api key and private message"))
    )
    monitoring = Monitoring(check_database, read_outbox)
    quotes = ObservedQuoteProvider(provider, monitoring)
    scheduler = ObservedScheduler(SimpleNamespace(tick=AsyncMock()), monitoring)
    scheduler._scheduler.tick.side_effect = None

    with caplog.at_level(logging.INFO):
        async with TestClient(TestServer(monitoring.web_app())) as client:
            assert (await client.get("/health/live")).status == 200
            assert (await client.get("/health/ready")).status == 200
            first_check = datetime.now(UTC) - timedelta(seconds=350)
            monitoring.quote_observed(first_check)
            await scheduler.tick()
            await scheduler.tick()

            with pytest.raises(RuntimeError):
                await quotes.get_batch([])

            metrics = await (await client.get("/metrics")).text()
            assert "mayak_ready 1" in metrics
            assert 'mayak_dependency_up{dependency="quote_provider"} 0' in metrics
            assert 'mayak_dependency_errors_total{dependency="quote_provider"} 1' in metrics
            assert 'mayak_outbox_rows{status="unknown"} 1' in metrics
            assert "mayak_outbox_oldest_due_seconds 75.0" in metrics
            assert "mayak_check_interval_seconds " in metrics
            assert float(next(
                row.split()[1] for row in metrics.splitlines()
                if row.startswith("mayak_quote_age_seconds ")
            )) >= 350

            database["available"] = False
            assert (await client.get("/health/live")).status == 200
            assert (await client.get("/health/ready")).status == 503
            assert "mayak_ready 0" in await (await client.get("/metrics")).text()

    records = [
        json.loads(SafeJsonFormatter().format(record))
        for record in caplog.records
        if record.name == "kurs_mayak.ops"
    ]
    failed = next(record for record in records if record["operation"] == "quote_provider_get_batch")
    assert failed["code"] == "InternalError"
    assert failed["correlation_id"]
    assert "password" not in caplog.text
    assert "private message" not in caplog.text