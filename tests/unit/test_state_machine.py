import itertools
from datetime import UTC, datetime, timedelta, timezone

import pytest

from app.domain.entities import CallState, WebhookEvent
from app.domain.enums import CallStatus
from app.domain.errors import InvalidEventDataError
from app.domain.state_machine import project_call_state, resolve_next_state


def _event(
    event_id: str,
    status: CallStatus,
    offset_seconds: int = 0,
    metadata: dict | None = None,
) -> WebhookEvent:
    base = datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)
    return WebhookEvent(
        event_id=event_id,
        call_id="call_xyz",
        status=status,
        event_timestamp=base + timedelta(seconds=offset_seconds),
        metadata=metadata or {},
    )


def _apply_sequence(events: list[WebhookEvent]) -> CallState:
    state: CallState | None = None
    for evt in events:
        state = resolve_next_state(state, evt)
    assert state is not None
    return state


def test_initial_event_creates_state() -> None:
    """First event sets status, rank, timestamp, and metadata directly."""
    evt = _event("evt_1", CallStatus.INITIATED, metadata={"direction": "outbound"})
    state = resolve_next_state(None, evt)

    assert state.call_id == "call_xyz"
    assert state.status == CallStatus.INITIATED
    assert state.status_rank == 1
    assert state.last_event_id == "evt_1"
    assert state.metadata == {"direction": "outbound"}


def test_monotonic_progression() -> None:
    """Events arriving in lifecycle order advance cleanly."""
    events = [
        _event("evt_1", CallStatus.INITIATED, 0, {"a": 1}),
        _event("evt_2", CallStatus.RINGING, 5, {"b": 2}),
        _event("evt_3", CallStatus.IN_PROGRESS, 10, {"c": 3}),
        _event("evt_4", CallStatus.COMPLETED, 30, {"duration": 20}),
    ]
    state = _apply_sequence(events)

    assert state.status == CallStatus.COMPLETED
    assert state.status_rank == 4
    assert state.last_event_id == "evt_4"
    assert state.metadata == {"a": 1, "b": 2, "c": 3, "duration": 20}


def test_completed_before_in_progress_preserves_completed_and_backfills_metadata() -> None:
    """Late lower-rank event does not regress status and only backfills missing keys."""
    completed = _event(
        "evt_done",
        CallStatus.COMPLETED,
        offset_seconds=30,
        metadata={"end_reason": "hangup", "duration": 20},
    )
    late_in_progress = _event(
        "evt_prog",
        CallStatus.IN_PROGRESS,
        offset_seconds=45,  # Even with skewed newer clock, rank wins
        metadata={"end_reason": "none", "codec": "opus"},
    )

    state = _apply_sequence([completed, late_in_progress])

    assert state.status == CallStatus.COMPLETED
    assert state.last_event_id == "evt_done"
    assert state.metadata == {"end_reason": "hangup", "duration": 20, "codec": "opus"}


def test_higher_rank_wins_even_with_older_timestamp() -> None:
    """Fixed rank overrides provider clock skew between non-equal ranks."""
    skewed_initiated = _event("evt_init", CallStatus.INITIATED, offset_seconds=100)
    completed = _event("evt_done", CallStatus.COMPLETED, offset_seconds=10)

    state = _apply_sequence([skewed_initiated, completed])

    assert state.status == CallStatus.COMPLETED
    assert state.last_event_id == "evt_done"


def test_terminal_tie_break_prefers_newer_timestamp() -> None:
    """Between completed and failed, newer event_timestamp wins regardless of order."""
    earlier_failed = _event("evt_1", CallStatus.FAILED, 10, {"reason": "timeout"})
    later_completed = _event("evt_2", CallStatus.COMPLETED, 20, {"reason": "ok", "sec": 5})

    state_a = _apply_sequence([earlier_failed, later_completed])
    state_b = _apply_sequence([later_completed, earlier_failed])

    assert state_a.status == CallStatus.COMPLETED
    assert state_a == state_b
    assert state_a.metadata == {"reason": "ok", "sec": 5}


def test_terminal_identical_timestamp_prefers_failed_over_completed() -> None:
    """Identical timestamps between completed and failed break conservatively to failed."""
    completed = _event("evt_c", CallStatus.COMPLETED, 15, {"source": "c", "only_c": 1})
    failed = _event("evt_f", CallStatus.FAILED, 15, {"source": "f", "only_f": 2})

    state_cf = _apply_sequence([completed, failed])
    state_fc = _apply_sequence([failed, completed])

    assert state_cf.status == CallStatus.FAILED
    assert state_cf.last_event_id == "evt_f"
    assert state_cf == state_fc
    assert state_cf.metadata == {"source": "f", "only_c": 1, "only_f": 2}


def test_all_arrival_permutations_converge_to_identical_state() -> None:
    """Commutativity property: any arrival order produces the exact same CallState."""
    events = [
        _event("evt_1", CallStatus.INITIATED, 0, {"shared": "init", "k1": 1}),
        _event("evt_2", CallStatus.RINGING, 5, {"shared": "ring", "k2": 2}),
        _event("evt_3", CallStatus.IN_PROGRESS, 10, {"shared": "prog", "k3": 3}),
        _event("evt_4", CallStatus.COMPLETED, 20, {"shared": "done", "k4": 4}),
    ]

    results = [_apply_sequence(list(perm)) for perm in itertools.permutations(events)]
    first = results[0]

    assert first.status == CallStatus.COMPLETED
    assert first.metadata == {"shared": "done", "k1": 1, "k2": 2, "k3": 3, "k4": 4}
    assert all(result == first for result in results)


def test_normalizes_non_utc_offset_timestamps() -> None:
    """Timezone-aware non-UTC timestamps convert cleanly to UTC."""
    ist = timezone(timedelta(hours=5, minutes=30))
    evt = WebhookEvent(
        event_id="evt_tz",
        call_id="call_tz",
        status=CallStatus.INITIATED,
        event_timestamp=datetime(2024, 1, 15, 16, 0, 0, tzinfo=ist),
    )

    state = resolve_next_state(None, evt)

    assert state.last_event_timestamp == datetime(2024, 1, 15, 10, 30, 0, tzinfo=UTC)


def test_rejects_naive_timestamp() -> None:
    """Naive timestamps without tzinfo raise InvalidEventDataError with context."""
    evt = WebhookEvent(
        event_id="evt_naive",
        call_id="call_naive",
        status=CallStatus.INITIATED,
        event_timestamp=datetime(2024, 1, 15, 10, 30, 0),
    )

    with pytest.raises(InvalidEventDataError) as exc_info:
        resolve_next_state(None, evt)

    assert exc_info.value.call_id == "call_naive"
    assert exc_info.value.event_id == "evt_naive"


def test_status_is_terminal_property() -> None:
    """Only completed and failed are marked terminal."""
    assert not CallStatus.INITIATED.is_terminal
    assert not CallStatus.RINGING.is_terminal
    assert not CallStatus.IN_PROGRESS.is_terminal
    assert CallStatus.COMPLETED.is_terminal
    assert CallStatus.FAILED.is_terminal


def test_resolve_next_state_rejects_mismatched_call_id() -> None:
    """resolve_next_state rejects applying an event belonging to a different call_id."""
    current = resolve_next_state(None, _event("evt_1", CallStatus.RINGING, 0))
    mismatched = WebhookEvent(
        event_id="evt_9",
        call_id="call_other",
        status=CallStatus.COMPLETED,
        event_timestamp=datetime(2024, 1, 15, 10, 31, 0, tzinfo=UTC),
    )

    with pytest.raises(InvalidEventDataError) as exc_info:
        resolve_next_state(current, mismatched)

    assert exc_info.value.call_id == "call_other"
    assert exc_info.value.event_id == "evt_9"


def test_project_call_state_3_event_metadata_is_commutative() -> None:
    """Higher-rank stale event metadata beats lower-rank stale metadata in every order."""
    e1 = _event("evt_1", CallStatus.RINGING, 5, {"k": "from_ringing"})
    e2 = _event("evt_2", CallStatus.IN_PROGRESS, 10, {"k": "from_in_progress"})
    e3 = _event("evt_3", CallStatus.COMPLETED, 20, {"done": True})

    projected = [project_call_state(list(perm)) for perm in itertools.permutations([e1, e2, e3])]
    expected = projected[0]

    assert expected.status == CallStatus.COMPLETED
    assert expected.last_event_id == "evt_3"
    assert expected.metadata == {"k": "from_in_progress", "done": True}
    assert all(state == expected for state in projected)


def test_project_call_state_rejects_empty_and_mismatched_call_ids() -> None:
    """project_call_state enforces non-empty events belonging to one call_id."""
    with pytest.raises(InvalidEventDataError):
        project_call_state([])

    evt_a = _event("evt_1", CallStatus.INITIATED, 0)
    evt_b = WebhookEvent(
        event_id="evt_2",
        call_id="call_other",
        status=CallStatus.COMPLETED,
        event_timestamp=datetime(2024, 1, 15, 10, 31, 0, tzinfo=UTC),
    )

    with pytest.raises(InvalidEventDataError):
        project_call_state([evt_a, evt_b])
