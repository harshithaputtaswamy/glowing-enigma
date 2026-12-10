from typing import Any, Self

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.domain.errors import StorageUnavailableError
from app.repositories.call_repository import PostgresCallRepository


def create_db_engine(database_url: str) -> AsyncEngine:
    """Create an async SQLAlchemy engine configured for Postgres connection pooling."""
    return create_async_engine(
        database_url,
        pool_pre_ping=True,
        pool_size=10,
        max_overflow=20,
    )


def create_session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    """Create an AsyncSession factory that preserves attributes after commit."""
    return async_sessionmaker(
        bind=engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )


class SqlAlchemyUnitOfWork:
    """Async SQLAlchemy Unit of Work managing a single database transaction."""

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory
        self._session: AsyncSession | None = None
        self._committed = False
        self.calls: PostgresCallRepository

    async def __aenter__(self) -> Self:
        self._session = self._session_factory()
        self._committed = False
        self.calls = PostgresCallRepository(self._session)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        if self._session is None:
            return
        try:
            if exc_type is not None or not self._committed:
                await self._session.rollback()
        finally:
            await self._session.close()
            self._session = None

    async def commit(self) -> None:
        """Commit the current database transaction."""
        if self._session is None:
            raise StorageUnavailableError("Cannot commit outside an active UnitOfWork")
        try:
            await self._session.commit()
            self._committed = True
        except SQLAlchemyError as exc:
            raise StorageUnavailableError("Failed to commit database transaction") from exc

    async def rollback(self) -> None:
        """Roll back the current database transaction."""
        if self._session is None:
            return
        await self._session.rollback()
