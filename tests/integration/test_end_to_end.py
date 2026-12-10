import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select, text

from app.core.config import Settings
from app.domain.errors import StorageUnavailableError
from app.main import create_app
from app.repositories.database import (
    SqlAlchemyUnitOfWork,
    create_db_engine,
    create_session_factory,
)
from app.repositories.models import EventModel
from app.repositories.stream_repository import RedisStreamRepository, create_redis_client
from app.services.event_processor import EventProcessorService
from app.worker.runner import WorkerRunner


@pytest.fixture
async def live_env() -> AsyncIterator[dict[str, object]]:
    """Provide clean Postgres + Redis clients and a wired FastAPI app per test."""
    settings = Settings(_env_file=None)
    engine = create_db_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    redis = create_redis_client(settings.redis_url)

    async with session_factory() as session:
        await session.execute(text("TRUNCATE TABLE events, calls RESTART IDENTITY"))
        await session.commit()

    await redis.delete(settings.redis_stream_name, settings.redis_dlq_stream_name)

    stream_repo = RedisStreamRepository(
        redis,
        stream_name=settings.redis_stream_name,
        group_name=settings.redis_consumer_group,
        consumer_name="integration-worker",
        dlq_stream_name=settings.redis_dlq_stream_name,
    )
    await stream_repo.ensure_group()

    app = create_app(settings)
    app.state.engine = engine
    app.state.session_factory = session_factory
    app.state.redis = redis

    processor = EventProcessorService(lambda: SqlAlchemyUnitOfWork(session_factory))
    runner = WorkerRunner(
        stream_repo,
        processor,
        block_ms=100,
        claim_interval_ms=20,
        claim_min_idle_ms=20,
        max_deliveries=4,
    )

    try:
        yield {
            "settings": settings,
            "session_factory": session_factory,
            "redis": redis,
            "stream_repo": stream_repo,
            "runner": runner,
            "processor": processor,
            "app": app,
        }
    finally:
        await redis.aclose()
        await engine.dispose()


async def _drain_worker(runner: WorkerRunner, expected_min: int) -> None:
    total = 0
    for _ in range(20):
        total += await runner.run_once()
        if total >= expected_min:
            return
        await asyncio.sleep(0.05)


async def test_e2e_duplicate_webhook_delivery(live_env: dict[str, object]) -> None:
    """Duplicate webhook deliveries are stored once in events and project cleanly."""
    app = live_env["app"]
    runner: WorkerRunner = live_env["runner"]  # type: ignore[assignment]
    session_factory = live_env["session_factory"]

    payload = {
        "event_id": "evt_dup_1",
        "call_id": "call_dup_1",
        "status": "initiated",
        "timestamp": "2024-01-15T10:30:00Z",
        "metadata": {"provider": "twilio"},
    }

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        r1 = await client.post("/webhooks/calls", json=payload)
        r2 = await client.post("/webhooks/calls", json=payload)
        await _drain_worker(runner, expected_min=2)
        state_resp = await client.get("/calls/call_dup_1")
        health_resp = await client.get("/health")

    assert r1.status_code == 202
    assert r2.status_code == 202
    assert health_resp.status_code == 200
    assert state_resp.status_code == 200
    assert state_resp.json()["status"] == "initiated"

    async with session_factory() as session:  # type: ignore[operator]
        count = await session.scalar(
            select(func.count()).select_from(EventModel).where(EventModel.event_id == "evt_dup_1"),
        )
    assert count == 1


async def test_e2e_out_of_order_and_3_event_metadata_commutativity(
    live_env: dict[str, object],
) -> None:
    """Completed before ringing/in-progress preserves completed and merges metadata by rank."""
    app = live_env["app"]
    runner: WorkerRunner = live_env["runner"]  # type: ignore[assignment]

    events = [
        {
            "event_id": "evt_3",
            "call_id": "call_ooo_1",
            "status": "completed",
            "timestamp": "2024-01-15T10:32:00Z",
            "metadata": {"done": True},
        },
        {
            "event_id": "evt_1",
            "call_id": "call_ooo_1",
            "status": "ringing",
            "timestamp": "2024-01-15T10:30:00Z",
            "metadata": {"k": "from_ringing"},
        },
        {
            "event_id": "evt_2",
            "call_id": "call_ooo_1",
            "status": "in-progress",
            "timestamp": "2024-01-15T10:31:00Z",
            "metadata": {"k": "from_in_progress"},
        },
    ]

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        for body in events:
            resp = await client.post("/webhooks/calls", json=body)
            assert resp.status_code == 202

        await _drain_worker(runner, expected_min=3)
        state_resp = await client.get("/calls/call_ooo_1")

    assert state_resp.status_code == 200
    body = state_resp.json()
    assert body["status"] == "completed"
    assert body["last_event_id"] == "evt_3"
    assert body["metadata"] == {"k": "from_in_progress", "done": True}


async def test_e2e_terminal_tie_break_prefers_failed(live_env: dict[str, object]) -> None:
    """Identical timestamps between completed and failed converge to failed."""
    app = live_env["app"]
    runner: WorkerRunner = live_env["runner"]  # type: ignore[assignment]

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_f",
                "call_id": "call_tie",
                "status": "failed",
                "timestamp": "2024-01-15T10:30:00Z",
                "metadata": {"err": "carrier_drop"},
            },
        )
        await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_c",
                "call_id": "call_tie",
                "status": "completed",
                "timestamp": "2024-01-15T10:30:00Z",
                "metadata": {"duration": 0},
            },
        )
        await _drain_worker(runner, expected_min=2)
        state_resp = await client.get("/calls/call_tie")

    assert state_resp.status_code == 200
    assert state_resp.json()["status"] == "failed"
    assert state_resp.json()["metadata"] == {"err": "carrier_drop", "duration": 0}


async def test_e2e_concurrent_out_of_order_workers_serialize_safely(
    live_env: dict[str, object],
) -> None:
    """Concurrent FOR UPDATE transactions never allow lower-rank event to overwrite completed."""
    session_factory = live_env["session_factory"]
    app = live_env["app"]

    from app.domain.entities import WebhookEvent
    from app.domain.enums import CallStatus

    proc_a = EventProcessorService(lambda: SqlAlchemyUnitOfWork(session_factory))
    proc_b = EventProcessorService(lambda: SqlAlchemyUnitOfWork(session_factory))

    evt_completed = WebhookEvent(
        event_id="evt_conc_done",
        call_id="call_conc",
        status=CallStatus.COMPLETED,
        event_timestamp=datetime(2024, 1, 15, 10, 35, 0, tzinfo=UTC),
        metadata={"duration": 55},
    )
    evt_in_progress = WebhookEvent(
        event_id="evt_conc_prog",
        call_id="call_conc",
        status=CallStatus.IN_PROGRESS,
        event_timestamp=datetime(2024, 1, 15, 10, 31, 0, tzinfo=UTC),
        metadata={"codec": "opus"},
    )

    await asyncio.gather(proc_a.process_event(evt_completed), proc_b.process_event(evt_in_progress))

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.get("/calls/call_conc")

    assert resp.status_code == 200
    assert resp.json()["status"] == "completed"
    assert resp.json()["metadata"] == {"codec": "opus", "duration": 55}


async def test_e2e_worker_retries_4_times_then_routes_to_dlq(
    live_env: dict[str, object],
) -> None:
    """Real Redis Stream consumer retries 3 times (4 total deliveries) before moving to DLQ."""
    settings: Settings = live_env["settings"]  # type: ignore[assignment]
    redis = live_env["redis"]
    stream_repo: RedisStreamRepository = live_env["stream_repo"]  # type: ignore[assignment]

    from app.domain.entities import WebhookEvent
    from app.domain.enums import CallStatus

    failing_processor = AsyncMock()
    failing_processor.process_event.side_effect = StorageUnavailableError("simulated db outage")

    runner = WorkerRunner(
        stream_repo,
        failing_processor,
        block_ms=50,
        claim_interval_ms=20,
        claim_min_idle_ms=20,
        max_deliveries=4,
    )

    await stream_repo.publish_event(
        WebhookEvent(
            event_id="evt_poison",
            call_id="call_poison",
            status=CallStatus.RINGING,
            event_timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
        ),
    )

    for _ in range(5):
        await asyncio.sleep(0.03)
        await runner.run_once()

    assert failing_processor.process_event.await_count == 4
    dlq_entries = await redis.xrange(settings.redis_dlq_stream_name)  # type: ignore[attr-defined]
    pending_info = await redis.xpending(  # type: ignore[attr-defined]
        settings.redis_stream_name,
        settings.redis_consumer_group,
    )
    assert len(dlq_entries) == 1
    assert dlq_entries[0][1]["delivery_count"] == "5"
    assert pending_info["pending"] == 0
