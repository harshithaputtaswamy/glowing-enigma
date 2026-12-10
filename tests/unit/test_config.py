import json
import logging

import pytest
from pydantic import ValidationError

from app.core.config import Settings, get_settings
from app.core.logging import JsonFormatter, configure_logging


def test_settings_defaults() -> None:
    """Verify default settings match the service contract."""
    settings = Settings(_env_file=None)

    assert settings.app_env == "local"
    assert settings.redis_stream_name == "calls:events"
    assert settings.redis_dlq_stream_name == "calls:events:dlq"
    assert settings.worker_max_deliveries == 4
    assert settings.max_request_body_bytes == 65536


def test_settings_reads_env_overrides(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify environment variables override default settings."""
    monkeypatch.setenv("APP_ENV", "test")
    monkeypatch.setenv("WORKER_MAX_DELIVERIES", "6")
    monkeypatch.setenv("MAX_REQUEST_BODY_BYTES", "8192")

    settings = Settings(_env_file=None)

    assert settings.app_env == "test"
    assert settings.worker_max_deliveries == 6
    assert settings.max_request_body_bytes == 8192


def test_settings_rejects_out_of_bounds_values() -> None:
    """Verify invalid numeric bounds fail validation immediately."""
    with pytest.raises(ValidationError):
        Settings(_env_file=None, worker_max_deliveries=0)

    with pytest.raises(ValidationError):
        Settings(_env_file=None, max_request_body_bytes=512)


def test_get_settings_returns_cached_instance() -> None:
    """Verify get_settings caches the Settings object across calls."""
    get_settings.cache_clear()
    first = get_settings()
    second = get_settings()

    assert first is second


def test_json_formatter_includes_correlation_fields() -> None:
    """Verify JsonFormatter serializes standard fields and extra correlation keys."""
    formatter = JsonFormatter()
    record = logging.LogRecord(
        name="app.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="webhook accepted",
        args=(),
        exc_info=None,
    )
    record.call_id = "call_123"
    record.event_id = "evt_456"

    parsed = json.loads(formatter.format(record))

    assert parsed["level"] == "INFO"
    assert parsed["message"] == "webhook accepted"
    assert parsed["call_id"] == "call_123"
    assert parsed["event_id"] == "evt_456"
    assert "timestamp" in parsed


def test_configure_logging_rejects_invalid_level() -> None:
    """Verify configure_logging raises ValueError on unknown log levels."""
    with pytest.raises(ValueError, match="Invalid log level"):
        configure_logging("NOT_A_LEVEL")
