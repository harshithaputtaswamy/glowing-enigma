from collections.abc import AsyncIterator
from datetime import UTC, datetime
from unittest.mock import AsyncMock

from httpx import ASGITransport, AsyncClient

from app.api.dependencies import get_call_repository, get_stream_repository
from app.core.config import Settings
from app.domain.entities import CallState
from app.domain.enums import CallStatus
from app.domain.errors import QueueUnavailableError, StorageUnavailableError
from app.main import create_app


def _build_test_app(
    *,
    max_body_bytes: int = 65536,
    call_repo: AsyncMock | None = None,
    stream_repo: AsyncMock | None = None,
):
    settings = Settings(_env_file=None, max_request_body_bytes=max_body_bytes)
    app = create_app(settings)
    resolved_call_repo = call_repo or AsyncMock()
    resolved_stream_repo = stream_repo or AsyncMock()
    app.dependency_overrides[get_call_repository] = lambda: resolved_call_repo
    app.dependency_overrides[get_stream_repository] = lambda: resolved_stream_repo
    return app, resolved_call_repo, resolved_stream_repo


async def test_post_webhook_returns_202_and_enqueues() -> None:
    """POST /webhooks/calls validates payload, enqueues to stream, and returns 202."""
    app, _, stream_repo = _build_test_app()
    stream_repo.publish_event.return_value = "1705314600000-0"

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_abc123",
                "call_id": "call_xyz",
                "status": "completed",
                "timestamp": "2024-01-15T10:30:00Z",
                "metadata": {"duration": 30},
            },
        )

    assert resp.status_code == 202
    assert resp.json() == {
        "accepted": True,
        "event_id": "evt_abc123",
        "call_id": "call_xyz",
        "stream_id": "1705314600000-0",
    }
    stream_repo.publish_event.assert_awaited_once()


async def test_post_webhook_rejects_unknown_fields() -> None:
    """Strict Pydantic config extra='forbid' returns 422 on unknown fields."""
    app, _, _ = _build_test_app()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_1",
                "call_id": "call_1",
                "status": "initiated",
                "timestamp": "2024-01-15T10:30:00Z",
                "unexpected": "nope",
            },
        )

    assert resp.status_code == 422


async def test_post_webhook_rejects_naive_timestamp_and_invalid_status() -> None:
    """Naive timestamps and invalid statuses return 422."""
    app, _, _ = _build_test_app()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        naive_resp = await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_1",
                "call_id": "call_1",
                "status": "initiated",
                "timestamp": "2024-01-15T10:30:00",
            },
        )
        bad_status_resp = await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_1",
                "call_id": "call_1",
                "status": "unknown",
                "timestamp": "2024-01-15T10:30:00Z",
            },
        )

    assert naive_resp.status_code == 422
    assert bad_status_resp.status_code == 422


async def test_post_webhook_enforces_max_body_size_header_and_stream() -> None:
    """Middleware enforces max body size with 413 for both Content-Length and chunked bodies."""
    app, _, _ = _build_test_app(max_body_bytes=1024)
    oversized = b'{"event_id":"' + b"x" * 1200 + b'"}'

    async def chunked_body() -> AsyncIterator[bytes]:
        yield oversized[:600]
        yield oversized[600:]

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        header_resp = await client.post(
            "/webhooks/calls",
            content=oversized,
            headers={"Content-Type": "application/json"},
        )
        stream_resp = await client.post(
            "/webhooks/calls",
            content=chunked_body(),
            headers={"Content-Type": "application/json"},
        )

    assert header_resp.status_code == 413
    assert stream_resp.status_code == 413


async def test_post_webhook_maps_queue_unavailable_to_503() -> None:
    """QueueUnavailableError maps explicitly to HTTP 503."""
    app, _, stream_repo = _build_test_app()
    stream_repo.publish_event.side_effect = QueueUnavailableError(
        "Redis down",
        call_id="call_1",
        event_id="evt_1",
    )

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        resp = await client.post(
            "/webhooks/calls",
            json={
                "event_id": "evt_1",
                "call_id": "call_1",
                "status": "initiated",
                "timestamp": "2024-01-15T10:30:00Z",
            },
        )

    assert resp.status_code == 503


async def test_get_call_returns_state_or_404() -> None:
    """GET /calls/{call_id} returns projected state when found and 404 when missing."""
    app, call_repo, _ = _build_test_app()
    now = datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)
    call_repo.get_by_id.side_effect = [
        CallState(
            call_id="call_xyz",
            status=CallStatus.COMPLETED,
            status_rank=4,
            last_event_id="evt_done",
            last_event_timestamp=now,
            metadata={"duration": 15},
            created_at=now,
            updated_at=now,
        ),
        None,
    ]

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        found = await client.get("/calls/call_xyz")
        missing = await client.get("/calls/missing")

    assert found.status_code == 200
    assert found.json()["status"] == "completed"
    assert found.json()["metadata"] == {"duration": 15}
    assert missing.status_code == 404


async def test_health_endpoint_returns_200_or_503() -> None:
    """GET /health returns 200 when healthy and 503 when a dependency fails."""
    app, call_repo, stream_repo = _build_test_app()

    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        ok_resp = await client.get("/health")
        call_repo.ping.side_effect = StorageUnavailableError("db down")
        down_resp = await client.get("/health")

    assert ok_resp.status_code == 200
    assert ok_resp.json() == {"status": "ok", "postgres": "ok", "redis": "ok"}
    assert down_resp.status_code == 503
    stream_repo.ping.assert_awaited_once()
