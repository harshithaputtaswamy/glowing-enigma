import json
from datetime import datetime
from typing import Any

from redis.asyncio import Redis
from redis.exceptions import RedisError, ResponseError

from app.domain.entities import WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import QueueUnavailableError
from app.domain.protocols import StreamMessage


def create_redis_client(redis_url: str) -> Redis:
    """Create an async Redis client with UTF-8 string decoding enabled."""
    return Redis.from_url(redis_url, decode_responses=True)


class RedisStreamRepository:
    """Redis Streams adapter implementing StreamRepositoryProtocol."""

    def __init__(
        self,
        redis: Redis,
        *,
        stream_name: str,
        group_name: str,
        consumer_name: str,
        dlq_stream_name: str,
    ) -> None:
        self._redis = redis
        self._stream_name = stream_name
        self._group_name = group_name
        self._consumer_name = consumer_name
        self._dlq_stream_name = dlq_stream_name

    async def publish_event(self, event: WebhookEvent) -> str:
        """Enqueue a webhook event into Redis Streams and return its entry ID."""
        payload = _serialize_event(event)
        try:
            stream_id = await self._redis.xadd(self._stream_name, {"payload": payload})
        except RedisError as exc:
            raise QueueUnavailableError(
                "Failed to publish event to stream",
                call_id=event.call_id,
                event_id=event.event_id,
            ) from exc
        return str(stream_id)

    async def ensure_group(self) -> None:
        """Create the consumer group idempotently."""
        try:
            await self._redis.xgroup_create(
                name=self._stream_name,
                groupname=self._group_name,
                id="0",
                mkstream=True,
            )
        except ResponseError as exc:
            if "BUSYGROUP" in str(exc):
                return
            raise QueueUnavailableError("Failed to create stream consumer group") from exc
        except RedisError as exc:
            raise QueueUnavailableError("Failed to create stream consumer group") from exc

    async def read_new(self, count: int, block_ms: int) -> list[StreamMessage]:
        """Read unconsumed messages using XREADGROUP '>'."""
        try:
            response = await self._redis.xreadgroup(
                groupname=self._group_name,
                consumername=self._consumer_name,
                streams={self._stream_name: ">"},
                count=count,
                block=block_ms,
            )
        except RedisError as exc:
            raise QueueUnavailableError("Failed to read from stream") from exc

        if not response:
            return []
        _, entries = response[0]
        return [_decode_message(entry_id, fields, delivery_count=1) for entry_id, fields in entries]

    async def reclaim_stale(self, min_idle_ms: int, count: int) -> list[StreamMessage]:
        """Reclaim idle pending messages via XAUTOCLAIM and attach XPENDING counts."""
        try:
            claimed = await self._redis.xautoclaim(
                name=self._stream_name,
                groupname=self._group_name,
                consumername=self._consumer_name,
                min_idle_time=min_idle_ms,
                start_id="0-0",
                count=count,
            )
            entries = claimed[1] if len(claimed) > 1 else []
            if not entries:
                return []
            counts = await self._fetch_delivery_counts(entries)
        except RedisError as exc:
            raise QueueUnavailableError("Failed to reclaim pending stream messages") from exc

        return [
            _decode_message(entry_id, fields, delivery_count=counts.get(entry_id, 1))
            for entry_id, fields in entries
        ]

    async def ack(self, stream_id: str) -> None:
        """Acknowledge a processed stream message."""
        try:
            await self._redis.xack(self._stream_name, self._group_name, stream_id)
        except RedisError as exc:
            raise QueueUnavailableError(f"Failed to acknowledge stream entry {stream_id}") from exc

    async def send_to_dlq(self, message: StreamMessage, error_reason: str) -> str:
        """Write a poison-pill message to the dead-letter stream."""
        fields = {
            "original_stream_id": message.stream_id,
            "delivery_count": str(message.delivery_count),
            "error": error_reason,
            "payload": message.raw_payload,
        }
        try:
            dlq_id = await self._redis.xadd(self._dlq_stream_name, fields)
        except RedisError as exc:
            raise QueueUnavailableError(
                f"Failed to write stream entry {message.stream_id} to DLQ",
            ) from exc
        return str(dlq_id)

    async def ping(self) -> None:
        """Verify Redis connectivity."""
        try:
            await self._redis.ping()
        except RedisError as exc:
            raise QueueUnavailableError("Redis health check failed") from exc

    async def _fetch_delivery_counts(
        self, entries: list[tuple[str, dict[str, Any]]]
    ) -> dict[str, int]:
        pending = await self._redis.xpending_range(
            name=self._stream_name,
            groupname=self._group_name,
            min=entries[0][0],
            max=entries[-1][0],
            count=len(entries),
        )
        return {str(item["message_id"]): int(item["times_delivered"]) for item in pending}


def _serialize_event(event: WebhookEvent) -> str:
    return json.dumps(
        {
            "event_id": event.event_id,
            "call_id": event.call_id,
            "status": str(event.status),
            "event_timestamp": event.event_timestamp.isoformat(),
            "metadata": event.metadata,
        },
    )


def _decode_message(
    stream_id: str,
    fields: dict[str, Any],
    *,
    delivery_count: int,
) -> StreamMessage:
    raw_payload = str(fields.get("payload", ""))
    try:
        data = json.loads(raw_payload)
        event = WebhookEvent(
            event_id=str(data["event_id"]),
            call_id=str(data["call_id"]),
            status=CallStatus(data["status"]),
            event_timestamp=datetime.fromisoformat(str(data["event_timestamp"])),
            metadata=dict(data.get("metadata") or {}),
        )
    except (KeyError, TypeError, ValueError) as exc:
        return StreamMessage(
            stream_id=str(stream_id),
            event=None,
            delivery_count=delivery_count,
            raw_payload=raw_payload,
            parse_error=f"Invalid stream payload: {exc}",
        )

    return StreamMessage(
        stream_id=str(stream_id),
        event=event,
        delivery_count=delivery_count,
        raw_payload=raw_payload,
    )
