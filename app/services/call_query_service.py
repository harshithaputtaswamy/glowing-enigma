from app.domain.entities import CallState
from app.domain.errors import CallNotFoundError
from app.domain.protocols import CallRepositoryProtocol, StreamRepositoryProtocol


class CallQueryService:
    """Serves current call state queries and dependency health checks."""

    def __init__(
        self,
        call_repo: CallRepositoryProtocol,
        stream_repo: StreamRepositoryProtocol,
    ) -> None:
        self._call_repo = call_repo
        self._stream_repo = stream_repo

    async def get_call(self, call_id: str) -> CallState:
        """Fetch projected call state or raise CallNotFoundError."""
        state = await self._call_repo.get_by_id(call_id)
        if state is None:
            raise CallNotFoundError(f"Call '{call_id}' not found", call_id=call_id)
        return state

    async def check_health(self) -> None:
        """Verify both PostgreSQL and Redis Streams are reachable."""
        await self._call_repo.ping()
        await self._stream_repo.ping()
