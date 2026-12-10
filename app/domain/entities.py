from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

from app.domain.enums import CallStatus


@dataclass(frozen=True, slots=True)
class WebhookEvent:
    """Immutable domain representation of a call status webhook event."""

    event_id: str
    call_id: str
    status: CallStatus
    event_timestamp: datetime
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class CallState:
    """Projected current state of a call."""

    call_id: str
    status: CallStatus
    status_rank: int
    last_event_id: str
    last_event_timestamp: datetime
    metadata: dict[str, Any] = field(default_factory=dict)
    created_at: datetime | None = None
    updated_at: datetime | None = None
