from datetime import UTC, datetime
from typing import Self

from app.domain.entities import CallState, WebhookEvent
from app.domain.enums import CallStatus
from app.services.event_processor import EventProcessorService


class _FakeCallStore:
    def __init__(self) -> None:
        self.events: dict[str, WebhookEvent] = {}
        self.calls: dict[str, CallState] = {}
        self.commits = 0
        self.rollbacks = 0


class _FakeCallRepository:
    def __init__(self, store: _FakeCallStore) -> None:
        self._store = store

    async def get_by_id(self, call_id: str) -> CallState | None:
        return self._store.calls.get(call_id)

    async def insert_event_if_new(self, event: WebhookEvent) -> bool:
        if event.event_id in self._store.events:
            return False
        self._store.events[event.event_id] = event
        return True

    async def ensure_call_row(self, event: WebhookEvent) -> None:
        if event.call_id in self._store.calls:
            return
        self._store.calls[event.call_id] = CallState(
            call_id=event.call_id,
            status=event.status,
            status_rank=event.status.rank,
            last_event_id=event.event_id,
            last_event_timestamp=event.event_timestamp,
            metadata=dict(event.metadata),
        )

    async def get_for_update(self, call_id: str) -> CallState | None:
        return self._store.calls.get(call_id)

    async def list_events_for_call(self, call_id: str) -> list[WebhookEvent]:
        return [evt for evt in self._store.events.values() if evt.call_id == call_id]

    async def update_call(self, state: CallState) -> None:
        self._store.calls[state.call_id] = state

    async def ping(self) -> None:
        return None


class _FakeUnitOfWork:
    def __init__(self, store: _FakeCallStore) -> None:
        self._store = store
        self.calls = _FakeCallRepository(store)
        self._committed = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        if exc_type is not None or not self._committed:
            await self.rollback()

    async def commit(self) -> None:
        self._committed = True
        self._store.commits += 1

    async def rollback(self) -> None:
        self._store.rollbacks += 1


def _event(event_id: str, status: CallStatus, ts_sec: int, metadata: dict) -> WebhookEvent:
    return WebhookEvent(
        event_id=event_id,
        call_id="call_xyz",
        status=status,
        event_timestamp=datetime(2024, 1, 15, 10, 30, ts_sec, tzinfo=UTC),
        metadata=metadata,
    )


async def test_process_event_deduplicates_duplicate_events() -> None:
    """Duplicate event_id commits cleanly, returns False, and does not mutate call state."""
    store = _FakeCallStore()
    service = EventProcessorService(lambda: _FakeUnitOfWork(store))
    evt = _event("evt_1", CallStatus.INITIATED, 0, {"a": 1})

    first = await service.process_event(evt)
    second = await service.process_event(evt)

    assert first is True
    assert second is False
    assert len(store.events) == 1
    assert store.commits == 2
    assert store.calls["call_xyz"].status == CallStatus.INITIATED


async def test_process_event_handles_out_of_order_and_merges_metadata() -> None:
    """Completed arriving before in-progress retains completed and backfills metadata."""
    store = _FakeCallStore()
    service = EventProcessorService(lambda: _FakeUnitOfWork(store))

    await service.process_event(
        _event("evt_done", CallStatus.COMPLETED, 20, {"end_reason": "hangup"}),
    )
    await service.process_event(
        _event("evt_prog", CallStatus.IN_PROGRESS, 10, {"end_reason": "active", "codec": "opus"}),
    )

    state = store.calls["call_xyz"]
    assert state.status == CallStatus.COMPLETED
    assert state.last_event_id == "evt_done"
    assert state.metadata == {"end_reason": "hangup", "codec": "opus"}


async def test_process_event_3_event_metadata_is_commutative() -> None:
    """E1->E2->E3 and E3->E1->E2 converge to the exact same metadata and status."""
    e1 = _event("evt_1", CallStatus.RINGING, 5, {"k": "from_ringing"})
    e2 = _event("evt_2", CallStatus.IN_PROGRESS, 10, {"k": "from_in_progress"})
    e3 = _event("evt_3", CallStatus.COMPLETED, 20, {"done": True})

    store_forward = _FakeCallStore()
    svc_forward = EventProcessorService(lambda: _FakeUnitOfWork(store_forward))
    for evt in (e1, e2, e3):
        await svc_forward.process_event(evt)

    store_ooo = _FakeCallStore()
    svc_ooo = EventProcessorService(lambda: _FakeUnitOfWork(store_ooo))
    for evt in (e3, e1, e2):
        await svc_ooo.process_event(evt)

    assert store_forward.calls["call_xyz"] == store_ooo.calls["call_xyz"]
    assert store_ooo.calls["call_xyz"].metadata == {"k": "from_in_progress", "done": True}
