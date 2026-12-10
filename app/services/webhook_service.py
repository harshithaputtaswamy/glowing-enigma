import logging

from app.domain.entities import WebhookEvent
from app.domain.protocols import StreamRepositoryProtocol

logger = logging.getLogger(__name__)


class WebhookService:
    """Validates and enqueues incoming webhook events into the stream broker."""

    def __init__(self, stream_repo: StreamRepositoryProtocol) -> None:
        self._stream_repo = stream_repo

    async def ingest_event(self, event: WebhookEvent) -> str:
        """Publish an incoming event asynchronously and return its stream ID."""
        stream_id = await self._stream_repo.publish_event(event)
        logger.info(
            "Accepted webhook event",
            extra={
                "call_id": event.call_id,
                "event_id": event.event_id,
                "status": str(event.status),
                "stream_id": stream_id,
            },
        )
        return stream_id
