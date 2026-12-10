import json
from datetime import UTC, datetime
from unittest.mock import AsyncMock

import pytest
from redis.exceptions import RedisError, ResponseError

from app.domain.entities import WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import QueueUnavailableError
from app.repositories.stream_repository import RedisStreamRepository


def _repo(redis: AsyncMock) -> RedisStreamRepository:
    return RedisStreamRepository(
        redis,
        stream_name="calls:events",
        group_name="calls-workers",
        consumer_name="worker-1",
        dlq_stream_name="calls:events:dlq",
    )


def _sample_event() -> WebhookEvent:
    return WebhookEvent(
        event_id="evt_1",
        call_id="call_1",
        status=CallStatus.COMPLETED,
        event_timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
        metadata={"duration": 12},
    )


async def test_publish_event_writes_json_payload() -> None:
    """publish_event serializes WebhookEvent and returns Redis stream entry ID."""
    redis = AsyncMock()
    redis.xadd.return_value = "1705314600000-0"

    stream_id = await _repo(redis).publish_event(_sample_event())

    assert stream_id == "1705314600000-0"
    stream_name, fields = redis.xadd.call_args.args
    assert stream_name == "calls:events"
    decoded = json.loads(fields["payload"])
    assert decoded["event_id"] == "evt_1"
    assert decoded["status"] == "completed"


async def test_publish_event_wraps_redis_error() -> None:
    """publish_event wraps RedisError as QueueUnavailableError with correlation IDs."""
    redis = AsyncMock()
    redis.xadd.side_effect = RedisError("redis down")

    with pytest.raises(QueueUnavailableError) as exc_info:
        await _repo(redis).publish_event(_sample_event())

    assert exc_info.value.call_id == "call_1"
    assert exc_info.value.event_id == "evt_1"


async def test_ensure_group_ignores_busygroup_only() -> None:
    """ensure_group suppresses BUSYGROUP and raises on other ResponseError."""
    redis = AsyncMock()
    redis.xgroup_create.side_effect = ResponseError("BUSYGROUP Consumer Group name already exists")
    await _repo(redis).ensure_group()

    redis.xgroup_create.side_effect = ResponseError("WRONGTYPE Operation against wrong key")
    with pytest.raises(QueueUnavailableError):
        await _repo(redis).ensure_group()


async def test_read_new_decodes_valid_and_corrupt_messages() -> None:
    """read_new captures parse errors on malformed entries instead of failing the batch."""
    redis = AsyncMock()
    valid_payload = json.dumps(
        {
            "event_id": "evt_ok",
            "call_id": "call_1",
            "status": "ringing",
            "event_timestamp": "2024-01-15T10:30:00+00:00",
            "metadata": {},
        },
    )
    redis.xreadgroup.return_value = [
        (
            "calls:events",
            [
                ("1-0", {"payload": valid_payload}),
                ("2-0", {"payload": "{not-json"}),
            ],
        ),
    ]

    messages = await _repo(redis).read_new(count=10, block_ms=100)

    assert len(messages) == 2
    assert messages[0].event is not None
    assert messages[0].event.status == CallStatus.RINGING
    assert messages[0].parse_error is None

    assert messages[1].event is None
    assert messages[1].parse_error is not None
    assert messages[1].stream_id == "2-0"


async def test_reclaim_stale_attaches_xpending_delivery_counts() -> None:
    """reclaim_stale merges xautoclaim entries with xpending_range delivery counts."""
    redis = AsyncMock()
    payload = json.dumps(
        {
            "event_id": "evt_retry",
            "call_id": "call_1",
            "status": "initiated",
            "event_timestamp": "2024-01-15T10:30:00+00:00",
            "metadata": {},
        },
    )
    redis.xautoclaim.return_value = ["0-0", [("10-0", {"payload": payload})], []]
    redis.xpending_range.return_value = [{"message_id": "10-0", "times_delivered": 5}]

    messages = await _repo(redis).reclaim_stale(min_idle_ms=100, count=10)

    assert len(messages) == 1
    assert messages[0].delivery_count == 5
    assert messages[0].event is not None
    assert messages[0].event.event_id == "evt_retry"


async def test_send_to_dlq_writes_error_metadata() -> None:
    """send_to_dlq writes original stream ID, count, error, and payload to DLQ stream."""
    redis = AsyncMock()
    redis.xadd.return_value = "99-0"
    redis.xreadgroup.return_value = [("calls:events", [("5-0", {"payload": "bad"})])]

    repo = _repo(redis)
    messages = await repo.read_new(count=1, block_ms=100)
    dlq_id = await repo.send_to_dlq(messages[0], "Invalid stream payload")

    assert dlq_id == "99-0"
    dlq_stream, fields = redis.xadd.call_args.args
    assert dlq_stream == "calls:events:dlq"
    assert fields["original_stream_id"] == "5-0"
    assert fields["error"] == "Invalid stream payload"
    assert fields["payload"] == "bad"
