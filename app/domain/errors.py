class DomainError(Exception):
    """Base exception for domain and infrastructure boundary failures."""

    def __init__(
        self,
        message: str,
        *,
        call_id: str | None = None,
        event_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.call_id = call_id
        self.event_id = event_id


class CallNotFoundError(DomainError):
    """Raised when a requested call projection does not exist."""


class InvalidEventDataError(DomainError):
    """Raised when event data violates domain invariants."""


class PayloadTooLargeError(DomainError):
    """Raised when an incoming webhook payload exceeds configured byte limits."""


class QueueUnavailableError(DomainError):
    """Raised when the message broker cannot be reached."""


class StorageUnavailableError(DomainError):
    """Raised when persistent database storage cannot be reached."""
