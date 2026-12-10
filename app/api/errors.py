import logging

from fastapi import FastAPI, Request, status
from fastapi.responses import JSONResponse

from app.domain.errors import (
    CallNotFoundError,
    DomainError,
    InvalidEventDataError,
    PayloadTooLargeError,
    QueueUnavailableError,
    StorageUnavailableError,
)

logger = logging.getLogger(__name__)

_ERROR_STATUS_MAP: dict[type[DomainError], int] = {
    CallNotFoundError: status.HTTP_404_NOT_FOUND,
    InvalidEventDataError: status.HTTP_422_UNPROCESSABLE_CONTENT,
    PayloadTooLargeError: status.HTTP_413_CONTENT_TOO_LARGE,
    QueueUnavailableError: status.HTTP_503_SERVICE_UNAVAILABLE,
    StorageUnavailableError: status.HTTP_503_SERVICE_UNAVAILABLE,
}


def register_exception_handlers(app: FastAPI) -> None:
    """Register explicit domain exception to HTTP status code handlers."""

    @app.exception_handler(DomainError)
    async def handle_domain_error(_request: Request, exc: DomainError) -> JSONResponse:
        status_code = _ERROR_STATUS_MAP.get(type(exc), status.HTTP_500_INTERNAL_SERVER_ERROR)
        log_fn = logger.warning if status_code < 500 else logger.error
        log_fn(
            exc.message,
            extra={"call_id": exc.call_id, "event_id": exc.event_id},
        )
        return JSONResponse(status_code=status_code, content={"detail": exc.message})
