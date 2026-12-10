from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import SQLAlchemyError

from app.domain.entities import CallState, WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import StorageUnavailableError
from app.repositories.call_repository import PostgresCallRepository, _row_to_call_state


def _sample_event() -> WebhookEvent:
    return WebhookEvent(
        event_id="evt_123",
        call_id="call_abc",
        status=CallStatus.IN_PROGRESS,
        event_timestamp=datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC),
        metadata={"carrier": "twilio"},
    )


def _sample_row() -> SimpleNamespace:
    now = datetime(2024, 1, 15, 10, 31, 0, tzinfo=UTC)
    return SimpleNamespace(
        call_id="call_abc",
        status="completed",
        status_rank=4,
        last_event_id="evt_done",
        last_event_timestamp=now,
        call_metadata={"duration": 42},
        created_at=now,
        updated_at=now,
    )


def test_row_to_call_state_maps_fields() -> None:
    """_row_to_call_state converts an explicit row into a domain CallState."""
    row = _sample_row()
    state = _row_to_call_state(row)

    assert isinstance(state, CallState)
    assert state.call_id == "call_abc"
    assert state.status == CallStatus.COMPLETED
    assert state.status_rank == 4
    assert state.metadata == {"duration": 42}
    assert state.metadata is not row.call_metadata


async def test_get_by_id_returns_none_when_absent() -> None:
    """get_by_id returns None when the call does not exist."""
    result = MagicMock()
    result.one_or_none.return_value = None
    session = AsyncMock()
    session.execute.return_value = result

    repo = PostgresCallRepository(session)
    found = await repo.get_by_id("missing_call")

    assert found is None
    compiled_sql = str(
        session.execute.call_args.args[0].compile(dialect=postgresql.dialect()),
    )
    assert "SELECT *" not in compiled_sql
    assert "FOR UPDATE" not in compiled_sql


async def test_get_for_update_locks_row_and_maps_state() -> None:
    """get_for_update uses SELECT ... FOR UPDATE and returns mapped CallState."""
    result = MagicMock()
    result.one_or_none.return_value = _sample_row()
    session = AsyncMock()
    session.execute.return_value = result

    repo = PostgresCallRepository(session)
    state = await repo.get_for_update("call_abc")

    assert state is not None
    assert state.status == CallStatus.COMPLETED
    compiled_sql = str(
        session.execute.call_args.args[0].compile(dialect=postgresql.dialect()),
    )
    assert "FOR UPDATE" in compiled_sql
    assert "SELECT *" not in compiled_sql


async def test_insert_event_if_new_handles_new_and_duplicate() -> None:
    """insert_event_if_new returns True on insert and False on ON CONFLICT DO NOTHING."""
    session = AsyncMock()
    new_result = MagicMock()
    new_result.scalar_one_or_none.return_value = 101
    dup_result = MagicMock()
    dup_result.scalar_one_or_none.return_value = None
    session.execute.side_effect = [new_result, dup_result]

    repo = PostgresCallRepository(session)
    event = _sample_event()

    assert await repo.insert_event_if_new(event) is True
    assert await repo.insert_event_if_new(event) is False

    compiled_sql = str(
        session.execute.call_args_list[0].args[0].compile(dialect=postgresql.dialect()),
    )
    assert "ON CONFLICT (event_id) DO NOTHING" in compiled_sql
    assert "RETURNING events.id" in compiled_sql


async def test_repository_wraps_sqlalchemy_error_with_correlation_context() -> None:
    """SQLAlchemyError raises StorageUnavailableError carrying call_id and event_id."""
    session = AsyncMock()
    session.execute.side_effect = SQLAlchemyError("connection lost")

    repo = PostgresCallRepository(session)
    event = _sample_event()

    with pytest.raises(StorageUnavailableError) as exc_info:
        await repo.insert_event_if_new(event)

    assert exc_info.value.call_id == "call_abc"
    assert exc_info.value.event_id == "evt_123"


async def test_list_events_for_call_queries_explicit_columns_and_maps_events() -> None:
    """list_events_for_call selects explicit columns and maps rows to WebhookEvent."""
    ts = datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)
    row = SimpleNamespace(
        event_id="evt_1",
        call_id="call_abc",
        status="ringing",
        event_timestamp=ts,
        call_metadata={"carrier": "twilio"},
    )
    result = MagicMock()
    result.all.return_value = [row]
    session = AsyncMock()
    session.execute.return_value = result

    repo = PostgresCallRepository(session)
    events = await repo.list_events_for_call("call_abc")

    assert events == [
        WebhookEvent(
            event_id="evt_1",
            call_id="call_abc",
            status=CallStatus.RINGING,
            event_timestamp=ts,
            metadata={"carrier": "twilio"},
        ),
    ]
    compiled_sql = str(
        session.execute.call_args.args[0].compile(dialect=postgresql.dialect()),
    )
    assert "SELECT *" not in compiled_sql
