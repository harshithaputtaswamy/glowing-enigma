from dataclasses import dataclass
from typing import Any, Protocol, Self

from app.domain.entities import CallState, WebhookEvent


@dataclass(frozen=True, slots=True)
class StreamMessage:
    """Envelope representing a message read from a stream consumer group."""

    stream_id: str
    event: WebhookEvent | None
    delivery_count: int = 1
    raw_payload: str = ""
    parse_error: str | None = None


class CallRepositoryProtocol(Protocol):
    """Persistence contract for call events and projected call state."""

    async def get_by_id(self, call_id: str) -> CallState | None:
        """Fetch projected state for call_id, or None if not found."""
        ...

    async def insert_event_if_new(self, event: WebhookEvent) -> bool:
        """Insert event atomically; return False if event_id already exists."""
        ...

    async def ensure_call_row(self, event: WebhookEvent) -> None:
        """Ensure a row exists in calls for event.call_id before locking."""
        ...

    async def get_for_update(self, call_id: str) -> CallState | None:
        """Fetch and row-lock the current projected call state."""
        ...

    async def list_events_for_call(self, call_id: str) -> list[WebhookEvent]:
        """Fetch all recorded events for call_id."""
        ...

    async def update_call(self, state: CallState) -> None:
        """Persist updated projected call state."""
        ...

    async def ping(self) -> None:
        """Verify database connectivity."""
        ...


class UnitOfWorkProtocol(Protocol):
    """Transaction boundary owning a CallRepository instance."""

    calls: CallRepositoryProtocol

    async def __aenter__(self) -> Self:
        """Enter transaction scope."""
        ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        """Exit transaction scope, rolling back on failure."""
        ...

    async def commit(self) -> None:
        """Commit the active transaction."""
        ...

    async def rollback(self) -> None:
        """Roll back the active transaction."""
        ...


class StreamRepositoryProtocol(Protocol):
    """Broker contract for publishing and consuming webhook events."""

    async def publish_event(self, event: WebhookEvent) -> str:
        """Enqueue a webhook event and return its stream message ID."""
        ...

    async def ensure_group(self) -> None:
        """Ensure the consumer group exists on the target stream."""
        ...

    async def read_new(self, count: int, block_ms: int) -> list[StreamMessage]:
        """Read newly arrived unconsumed messages from the stream."""
        ...

    async def reclaim_stale(self, min_idle_ms: int, count: int) -> list[StreamMessage]:
        """Reclaim idle pending messages with their delivery counts."""
        ...

    async def ack(self, stream_id: str) -> None:
        """Acknowledge successful processing of a stream message."""
        ...

    async def send_to_dlq(self, message: StreamMessage, error_reason: str) -> str:
        """Route a poison-pill message to the dead-letter stream."""
        ...

    async def ping(self) -> None:
        """Verify stream broker connectivity."""
        ...
