from datetime import UTC, datetime
from typing import Any

from app.domain.entities import CallState, WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import InvalidEventDataError


def resolve_next_state(current: CallState | None, event: WebhookEvent) -> CallState:
    """Compute the deterministic next CallState given the current state and an event."""
    normalized_ts = _normalize_utc(event.event_timestamp, event)
    normalized_event = WebhookEvent(
        event_id=event.event_id,
        call_id=event.call_id,
        status=event.status,
        event_timestamp=normalized_ts,
        metadata=dict(event.metadata),
    )

    if current is None:
        return CallState(
            call_id=normalized_event.call_id,
            status=normalized_event.status,
            status_rank=normalized_event.status.rank,
            last_event_id=normalized_event.event_id,
            last_event_timestamp=normalized_event.event_timestamp,
            metadata=dict(normalized_event.metadata),
        )

    incoming_wins = _should_advance_status(current, normalized_event)
    merged_metadata = _merge_metadata(
        current.metadata,
        normalized_event.metadata,
        incoming_wins=incoming_wins,
    )

    if not incoming_wins:
        return CallState(
            call_id=current.call_id,
            status=current.status,
            status_rank=current.status_rank,
            last_event_id=current.last_event_id,
            last_event_timestamp=current.last_event_timestamp,
            metadata=merged_metadata,
            created_at=current.created_at,
            updated_at=current.updated_at,
        )

    return CallState(
        call_id=current.call_id,
        status=normalized_event.status,
        status_rank=normalized_event.status.rank,
        last_event_id=normalized_event.event_id,
        last_event_timestamp=normalized_event.event_timestamp,
        metadata=merged_metadata,
        created_at=current.created_at,
        updated_at=current.updated_at,
    )


def _normalize_utc(timestamp: datetime, event: WebhookEvent) -> datetime:
    """Ensure event timestamps are timezone-aware and normalized to UTC."""
    if timestamp.tzinfo is None or timestamp.utcoffset() is None:
        raise InvalidEventDataError(
            "event_timestamp must be timezone-aware",
            call_id=event.call_id,
            event_id=event.event_id,
        )
    return timestamp.astimezone(UTC)


def _should_advance_status(current: CallState, event: WebhookEvent) -> bool:
    """Determine if incoming event should take over projected status and timestamp."""
    incoming_rank = event.status.rank
    if incoming_rank != current.status_rank:
        return incoming_rank > current.status_rank

    current_ts = _normalize_utc(current.last_event_timestamp, event)
    if event.event_timestamp != current_ts:
        return event.event_timestamp > current_ts

    if event.status != current.status:
        return event.status == CallStatus.FAILED and current.status == CallStatus.COMPLETED

    return event.event_id > current.last_event_id


def _merge_metadata(
    existing: dict[str, Any],
    incoming: dict[str, Any],
    *,
    incoming_wins: bool,
) -> dict[str, Any]:
    """Merge metadata so higher-precedence events overwrite conflicts and stale events backfill."""
    if incoming_wins:
        return {**existing, **incoming}
    return {**incoming, **existing}
