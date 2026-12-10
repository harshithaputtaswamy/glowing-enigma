from collections.abc import AsyncIterator
from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.domain.protocols import CallRepositoryProtocol, StreamRepositoryProtocol
from app.repositories.call_repository import PostgresCallRepository
from app.repositories.stream_repository import RedisStreamRepository
from app.services.call_query_service import CallQueryService
from app.services.webhook_service import WebhookService


async def get_db_session(request: Request) -> AsyncIterator[AsyncSession]:
    """Yield a scoped AsyncSession from application state."""
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        yield session


def get_call_repository(
    session: Annotated[AsyncSession, Depends(get_db_session)],
) -> CallRepositoryProtocol:
    """Build a PostgresCallRepository bound to the request session."""
    return PostgresCallRepository(session)


def get_stream_repository(request: Request) -> StreamRepositoryProtocol:
    """Build a RedisStreamRepository bound to application Redis pool."""
    settings: Settings = request.app.state.settings
    return RedisStreamRepository(
        request.app.state.redis,
        stream_name=settings.redis_stream_name,
        group_name=settings.redis_consumer_group,
        consumer_name="api-producer",
        dlq_stream_name=settings.redis_dlq_stream_name,
    )


def get_webhook_service(
    stream_repo: Annotated[StreamRepositoryProtocol, Depends(get_stream_repository)],
) -> WebhookService:
    """Dependency provider for WebhookService."""
    return WebhookService(stream_repo)


def get_call_query_service(
    call_repo: Annotated[CallRepositoryProtocol, Depends(get_call_repository)],
    stream_repo: Annotated[StreamRepositoryProtocol, Depends(get_stream_repository)],
) -> CallQueryService:
    """Dependency provider for CallQueryService."""
    return CallQueryService(call_repo=call_repo, stream_repo=stream_repo)
