import asyncio
import signal

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.repositories.database import (
    SqlAlchemyUnitOfWork,
    create_db_engine,
    create_session_factory,
)
from app.repositories.stream_repository import RedisStreamRepository, create_redis_client
from app.services.event_processor import EventProcessorService
from app.worker.runner import WorkerRunner


async def run_worker() -> None:
    """Initialize worker dependencies and run the stream consumer until signaled."""
    settings = get_settings()
    configure_logging(settings.log_level)

    engine = create_db_engine(settings.database_url)
    session_factory = create_session_factory(engine)
    redis = create_redis_client(settings.redis_url)

    stream_repo = RedisStreamRepository(
        redis,
        stream_name=settings.redis_stream_name,
        group_name=settings.redis_consumer_group,
        consumer_name=settings.worker_consumer_name,
        dlq_stream_name=settings.redis_dlq_stream_name,
    )
    processor = EventProcessorService(lambda: SqlAlchemyUnitOfWork(session_factory))
    runner = WorkerRunner(
        stream_repo,
        processor,
        batch_size=settings.worker_batch_size,
        block_ms=settings.worker_block_ms,
        claim_interval_ms=settings.worker_claim_interval_ms,
        claim_min_idle_ms=settings.worker_claim_min_idle_ms,
        max_deliveries=settings.worker_max_deliveries,
    )

    stop_event = _create_stop_event()
    try:
        await runner.run_forever(stop_event)
    finally:
        await redis.aclose()
        await engine.dispose()


def _create_stop_event() -> asyncio.Event:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            signal.signal(sig, lambda _s, _f: stop_event.set())
    return stop_event


def main() -> None:
    """CLI entrypoint for the call-status Redis Stream worker."""
    asyncio.run(run_worker())


if __name__ == "__main__":
    main()
