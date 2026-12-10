from collections.abc import Callable

from app.domain.entities import WebhookEvent
from app.domain.protocols import UnitOfWorkProtocol
from app.domain.state_machine import project_call_state


class EventProcessorService:
    """Processes one webhook event atomically inside a database transaction."""

    def __init__(self, uow_factory: Callable[[], UnitOfWorkProtocol]) -> None:
        self._uow_factory = uow_factory

    async def process_event(self, event: WebhookEvent) -> bool:
        """Persist event and project call state; return False if duplicate."""
        async with self._uow_factory() as uow:
            is_new = await uow.calls.insert_event_if_new(event)
            if not is_new:
                await uow.commit()
                return False

            await uow.calls.ensure_call_row(event)
            await uow.calls.get_for_update(event.call_id)
            events = await uow.calls.list_events_for_call(event.call_id)
            next_state = project_call_state(events)
            await uow.calls.update_call(next_state)
            await uow.commit()
            return True
