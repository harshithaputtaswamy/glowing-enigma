import asyncio
import logging
from collections.abc import Callable
from time import monotonic

from app.domain.protocols import StreamMessage, StreamRepositoryProtocol
from app.services.event_processor import EventProcessorService

logger = logging.getLogger(__name__)


class WorkerRunner:
    """Consumes call events from Redis Streams with retry and DLQ recovery."""

    def __init__(
        self,
        stream_repo: StreamRepositoryProtocol,
        processor: EventProcessorService,
        *,
        batch_size: int = 10,
        block_ms: int = 2000,
        claim_interval_ms: int = 5000,
        claim_min_idle_ms: int = 5000,
        max_deliveries: int = 4,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        self._stream_repo = stream_repo
        self._processor = processor
        self._batch_size = batch_size
        self._block_ms = block_ms
        self._claim_interval_sec = claim_interval_ms / 1000.0
        self._claim_min_idle_ms = claim_min_idle_ms
        self._max_deliveries = max_deliveries
        self._clock = clock
        self._last_claim_at = -self._claim_interval_sec

    async def run_once(self) -> int:
        """Process one reclaim sweep (if due) and one batch of new messages."""
        processed = 0
        if self._should_reclaim():
            reclaimed = await self._stream_repo.reclaim_stale(
                min_idle_ms=self._claim_min_idle_ms,
                count=self._batch_size,
            )
            processed += await self._process_batch(reclaimed)
            self._last_claim_at = self._clock()

        new_messages = await self._stream_repo.read_new(
            count=self._batch_size,
            block_ms=self._block_ms,
        )
        processed += await self._process_batch(new_messages)
        return processed

    async def run_forever(self, stop_event: asyncio.Event) -> None:
        """Continuously consume messages until stop_event is set."""
        await self._stream_repo.ensure_group()
        logger.info("Worker consumer started")

        while not stop_event.is_set():
            try:
                await self.run_once()
            except Exception:
                logger.exception("Worker iteration failed; backing off before retry")
                await _wait_or_stop(stop_event, timeout_sec=1.0)

        logger.info("Worker consumer stopped")

    def _should_reclaim(self) -> bool:
        return (self._clock() - self._last_claim_at) >= self._claim_interval_sec

    async def _process_batch(self, messages: list[StreamMessage]) -> int:
        handled = 0
        for message in messages:
            await self._handle_message(message)
            handled += 1
        return handled

    async def _handle_message(self, message: StreamMessage) -> None:
        if message.parse_error is not None or message.event is None:
            reason = message.parse_error or "Missing decoded event"
            await self._route_to_dlq(message, reason)
            return

        if message.delivery_count > self._max_deliveries:
            reason = f"Exceeded max deliveries ({self._max_deliveries})"
            await self._route_to_dlq(message, reason)
            return

        event = message.event
        try:
            is_new = await self._processor.process_event(event)
        except Exception:
            logger.exception(
                "Failed to process event; leaving message pending for retry",
                extra={
                    "stream_id": message.stream_id,
                    "call_id": event.call_id,
                    "event_id": event.event_id,
                    "delivery_count": message.delivery_count,
                },
            )
            return

        await self._stream_repo.ack(message.stream_id)
        logger.info(
            "Processed webhook event" if is_new else "Skipped duplicate webhook event",
            extra={
                "stream_id": message.stream_id,
                "call_id": event.call_id,
                "event_id": event.event_id,
                "status": str(event.status),
                "delivery_count": message.delivery_count,
            },
        )

    async def _route_to_dlq(self, message: StreamMessage, reason: str) -> None:
        dlq_id = await self._stream_repo.send_to_dlq(message, reason)
        await self._stream_repo.ack(message.stream_id)
        event = message.event
        logger.error(
            "Routed message to dead-letter stream",
            extra={
                "stream_id": message.stream_id,
                "call_id": event.call_id if event else None,
                "event_id": event.event_id if event else None,
                "delivery_count": message.delivery_count,
            },
        )
        logger.debug("DLQ entry created: %s", dlq_id)


async def _wait_or_stop(stop_event: asyncio.Event, timeout_sec: float) -> None:
    try:
        await asyncio.wait_for(stop_event.wait(), timeout=timeout_sec)
    except TimeoutError:
        return
