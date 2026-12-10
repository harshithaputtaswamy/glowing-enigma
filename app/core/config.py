from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed application settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    app_env: str = Field(default="local")
    log_level: str = Field(default="INFO")

    database_url: str = Field(
        default="postgresql+asyncpg://postgres:postgres@localhost:5432/calls_db",
    )
    redis_url: str = Field(default="redis://localhost:6379/0")

    redis_stream_name: str = Field(default="calls:events")
    redis_consumer_group: str = Field(default="calls-workers")
    redis_dlq_stream_name: str = Field(default="calls:events:dlq")

    worker_consumer_name: str = Field(default="worker-1")
    worker_batch_size: int = Field(default=10, ge=1, le=500)
    worker_block_ms: int = Field(default=2000, ge=100, le=30000)
    worker_claim_interval_ms: int = Field(default=5000, ge=50)
    worker_claim_min_idle_ms: int = Field(default=5000, ge=10)
    worker_max_deliveries: int = Field(default=4, ge=1, le=20)

    max_request_body_bytes: int = Field(default=65536, ge=1024, le=10485760)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance."""
    return Settings()
