from typing import Any

from sqlalchemy import Row, func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.entities import CallState, WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import StorageUnavailableError
from app.repositories.models import CallModel, EventModel

_CALL_COLUMNS = (
    CallModel.call_id,
    CallModel.status,
    CallModel.status_rank,
    CallModel.last_event_id,
    CallModel.last_event_timestamp,
    CallModel.call_metadata,
    CallModel.created_at,
    CallModel.updated_at,
)

_EVENT_COLUMNS = (
    EventModel.event_id,
    EventModel.call_id,
    EventModel.status,
    EventModel.event_timestamp,
    EventModel.call_metadata,
)


class PostgresCallRepository:
    """PostgreSQL persistence adapter implementing CallRepositoryProtocol."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_by_id(self, call_id: str) -> CallState | None:
        """Fetch projected call state by call_id, returning None if absent."""
        return await self._fetch_call_state(call_id, for_update=False)

    async def get_for_update(self, call_id: str) -> CallState | None:
        """Fetch and row-lock projected call state inside the current transaction."""
        return await self._fetch_call_state(call_id, for_update=True)

    async def list_events_for_call(self, call_id: str) -> list[WebhookEvent]:
        """Fetch all recorded immutable events for call_id."""
        stmt = (
            select(*_EVENT_COLUMNS)
            .where(EventModel.call_id == call_id)
            .order_by(EventModel.event_timestamp.asc(), EventModel.id.asc())
        )
        try:
            result = await self._session.execute(stmt)
        except SQLAlchemyError as exc:
            raise StorageUnavailableError(
                "Failed to list events for call", call_id=call_id
            ) from exc

        return [_row_to_webhook_event(row) for row in result.all()]

    async def insert_event_if_new(self, event: WebhookEvent) -> bool:
        """Insert event atomically; return False when event_id already exists."""
        stmt = (
            pg_insert(EventModel)
            .values(
                event_id=event.event_id,
                call_id=event.call_id,
                status=str(event.status),
                event_timestamp=event.event_timestamp,
                call_metadata=dict(event.metadata),
            )
            .on_conflict_do_nothing(index_elements=[EventModel.event_id])
            .returning(EventModel.id)
        )
        try:
            result = await self._session.execute(stmt)
        except SQLAlchemyError as exc:
            raise StorageUnavailableError(
                "Failed to insert webhook event",
                call_id=event.call_id,
                event_id=event.event_id,
            ) from exc
        return result.scalar_one_or_none() is not None

    async def ensure_call_row(self, event: WebhookEvent) -> None:
        """Insert initial call row if missing so FOR UPDATE can acquire a row lock."""
        stmt = (
            pg_insert(CallModel)
            .values(
                call_id=event.call_id,
                status=str(event.status),
                status_rank=event.status.rank,
                last_event_id=event.event_id,
                last_event_timestamp=event.event_timestamp,
                call_metadata=dict(event.metadata),
            )
            .on_conflict_do_nothing(index_elements=[CallModel.call_id])
        )
        try:
            await self._session.execute(stmt)
        except SQLAlchemyError as exc:
            raise StorageUnavailableError(
                "Failed to ensure call row exists",
                call_id=event.call_id,
                event_id=event.event_id,
            ) from exc

    async def update_call(self, state: CallState) -> None:
        """Persist updated projected call state."""
        stmt = (
            update(CallModel)
            .where(CallModel.call_id == state.call_id)
            .values(
                status=str(state.status),
                status_rank=state.status_rank,
                last_event_id=state.last_event_id,
                last_event_timestamp=state.last_event_timestamp,
                call_metadata=dict(state.metadata),
                updated_at=func.now(),
            )
        )
        try:
            await self._session.execute(stmt)
        except SQLAlchemyError as exc:
            raise StorageUnavailableError(
                "Failed to update call state",
                call_id=state.call_id,
                event_id=state.last_event_id,
            ) from exc

    async def ping(self) -> None:
        """Verify PostgreSQL connectivity."""
        try:
            await self._session.execute(select(1))
        except SQLAlchemyError as exc:
            raise StorageUnavailableError("Database health check failed") from exc

    async def _fetch_call_state(self, call_id: str, *, for_update: bool) -> CallState | None:
        stmt = select(*_CALL_COLUMNS).where(CallModel.call_id == call_id)
        if for_update:
            stmt = stmt.with_for_update()

        try:
            result = await self._session.execute(stmt)
        except SQLAlchemyError as exc:
            raise StorageUnavailableError("Failed to query call state", call_id=call_id) from exc

        row = result.one_or_none()
        if row is None:
            return None
        return _row_to_call_state(row)


def _row_to_call_state(row: Row[Any]) -> CallState:
    """Convert an explicit column projection row into a domain CallState."""
    return CallState(
        call_id=row.call_id,
        status=CallStatus(row.status),
        status_rank=row.status_rank,
        last_event_id=row.last_event_id,
        last_event_timestamp=row.last_event_timestamp,
        metadata=dict(row.call_metadata),
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _row_to_webhook_event(row: Row[Any]) -> WebhookEvent:
    """Convert an explicit event projection row into a domain WebhookEvent."""
    return WebhookEvent(
        event_id=row.event_id,
        call_id=row.call_id,
        status=CallStatus(row.status),
        event_timestamp=row.event_timestamp,
        metadata=dict(row.call_metadata),
    )
