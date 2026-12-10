from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.errors import register_exception_handlers
from app.api.middleware import MaxBodySizeMiddleware
from app.api.routes import router
from app.core.config import Settings, get_settings
from app.core.logging import configure_logging
from app.repositories.database import create_db_engine, create_session_factory
from app.repositories.stream_repository import create_redis_client


@asynccontextmanager
async def _lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings: Settings = app.state.settings
    engine = create_db_engine(settings.database_url)
    redis = create_redis_client(settings.redis_url)

    app.state.engine = engine
    app.state.session_factory = create_session_factory(engine)
    app.state.redis = redis

    try:
        yield
    finally:
        await redis.aclose()
        await engine.dispose()


def create_app(settings: Settings | None = None) -> FastAPI:
    """Create and configure the FastAPI application."""
    resolved_settings = settings or get_settings()
    configure_logging(resolved_settings.log_level)

    application = FastAPI(
        title="Call Status Webhook Service",
        version="0.1.0",
        lifespan=_lifespan,
    )
    application.state.settings = resolved_settings
    application.add_middleware(
        MaxBodySizeMiddleware,
        max_bytes=resolved_settings.max_request_body_bytes,
    )
    register_exception_handlers(application)
    application.include_router(router)
    return application


app = create_app()
