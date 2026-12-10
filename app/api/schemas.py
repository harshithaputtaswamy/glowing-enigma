from datetime import datetime
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.domain.entities import CallState, WebhookEvent
from app.domain.enums import CallStatus


class WebhookEventRequest(BaseModel):
    """Strict incoming telephony webhook payload."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=255)
    call_id: str = Field(min_length=1, max_length=255)
    status: CallStatus
    timestamp: datetime
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("timestamp")
    @classmethod
    def require_timezone_aware(cls, value: datetime) -> datetime:
        """Reject naive datetimes so all timestamps carry explicit timezone offsets."""
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include a timezone offset (e.g. 'Z' or '+00:00')")
        return value

    def to_domain(self) -> WebhookEvent:
        """Convert validated API schema to a pure domain WebhookEvent."""
        return WebhookEvent(
            event_id=self.event_id,
            call_id=self.call_id,
            status=self.status,
            event_timestamp=self.timestamp,
            metadata=dict(self.metadata),
        )


class WebhookAcceptedResponse(BaseModel):
    """Response returned when a webhook event is queued for processing."""

    accepted: bool = True
    event_id: str
    call_id: str
    stream_id: str


class CallStateResponse(BaseModel):
    """Current projected call state returned by GET /calls/{call_id}."""

    call_id: str
    status: CallStatus
    last_event_id: str
    last_event_timestamp: datetime
    metadata: dict[str, Any]
    created_at: datetime | None = None
    updated_at: datetime | None = None

    @classmethod
    def from_domain(cls, state: CallState) -> Self:
        """Convert a domain CallState into an API response schema."""
        return cls(
            call_id=state.call_id,
            status=state.status,
            last_event_id=state.last_event_id,
            last_event_timestamp=state.last_event_timestamp,
            metadata=dict(state.metadata),
            created_at=state.created_at,
            updated_at=state.updated_at,
        )


class HealthResponse(BaseModel):
    """Service health response verifying Postgres and Redis connectivity."""

    status: Literal["ok"] = "ok"
    postgres: Literal["ok"] = "ok"
    redis: Literal["ok"] = "ok"
