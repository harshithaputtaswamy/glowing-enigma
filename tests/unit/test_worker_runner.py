from datetime import UTC, datetime
from unittest.mock import AsyncMock

from app.domain.entities import WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import StorageUnavailableError
from app.domain.protocols import StreamMessage
from app.worker.runner import WorkerRunner


def _message(
    stream_id: str, delivery_count: int = 1, parse_error: str | None = None
) -> StreamMessage:
    event = (
        None
        if parse_error
        else WebhookEvent(
            event_id="evt_1",
            call_id="call_1",
            status=CallStatus.COMPLETED,
            event_timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
        )
    )
    return StreamMessage(
        stream_id=stream_id,
        event=event,
        delivery_count=delivery_count,
        raw_payload='{"event_id":"evt_1"}',
        parse_error=parse_error,
    )


async def test_worker_acks_after_successful_processing() -> None:
    """Successful processing calls XACK after processor.process_event succeeds."""
    stream_repo = AsyncMock()
    stream_repo.reclaim_stale.return_value = []
    stream_repo.read_new.return_value = [_message("1-0")]

    processor = AsyncMock()
    processor.process_event.return_value = True

    runner = WorkerRunner(stream_repo, processor, claim_interval_ms=0)
    handled = await runner.run_once()

    assert handled == 1
    processor.process_event.assert_awaited_once()
    stream_repo.ack.assert_awaited_once_with("1-0")
    stream_repo.send_to_dlq.assert_not_awaited()


async def test_worker_does_not_ack_when_processing_fails() -> None:
    """When processor raises, message stays un-acked in PEL for retry."""
    stream_repo = AsyncMock()
    stream_repo.reclaim_stale.return_value = [_message("1-0", delivery_count=4)]
    stream_repo.read_new.return_value = []

    processor = AsyncMock()
    processor.process_event.side_effect = StorageUnavailableError("db down")

    runner = WorkerRunner(stream_repo, processor, claim_interval_ms=0, max_deliveries=4)
    handled = await runner.run_once()

    assert handled == 1
    processor.process_event.assert_awaited_once()
    stream_repo.ack.assert_not_awaited()
    stream_repo.send_to_dlq.assert_not_awaited()


async def test_worker_routes_to_dlq_after_exceeding_max_deliveries() -> None:
    """Delivery count > 4 skips processing, writes to DLQ, and acks original message."""
    msg = _message("1-0", delivery_count=5)
    stream_repo = AsyncMock()
    stream_repo.reclaim_stale.return_value = [msg]
    stream_repo.read_new.return_value = []

    processor = AsyncMock()
    runner = WorkerRunner(stream_repo, processor, claim_interval_ms=0, max_deliveries=4)
    await runner.run_once()

    processor.process_event.assert_not_awaited()
    stream_repo.send_to_dlq.assert_awaited_once()
    stream_repo.ack.assert_awaited_once_with("1-0")


async def test_worker_routes_malformed_message_directly_to_dlq() -> None:
    """Unparseable stream payloads go straight to DLQ and get acked."""
    msg = _message("2-0", parse_error="Invalid stream payload")
    stream_repo = AsyncMock()
    stream_repo.reclaim_stale.return_value = []
    stream_repo.read_new.return_value = [msg]

    processor = AsyncMock()
    runner = WorkerRunner(stream_repo, processor, claim_interval_ms=5000, clock=lambda: 0.0)
    await runner.run_once()

    processor.process_event.assert_not_awaited()
    stream_repo.send_to_dlq.assert_awaited_once_with(msg, "Invalid stream payload")
    stream_repo.ack.assert_awaited_once_with("2-0")
