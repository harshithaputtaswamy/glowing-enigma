from enum import StrEnum


class CallStatus(StrEnum):
    """Canonical lifecycle statuses for a call."""

    INITIATED = "initiated"
    RINGING = "ringing"
    IN_PROGRESS = "in-progress"
    COMPLETED = "completed"
    FAILED = "failed"

    @property
    def rank(self) -> int:
        """Return the fixed monotonic rank for this call status."""
        return _STATUS_RANKS[self]

    @property
    def is_terminal(self) -> bool:
        """Return True when this status represents a terminal call state."""
        return self in _TERMINAL_STATUSES


_STATUS_RANKS: dict[CallStatus, int] = {
    CallStatus.INITIATED: 1,
    CallStatus.RINGING: 2,
    CallStatus.IN_PROGRESS: 3,
    CallStatus.COMPLETED: 4,
    CallStatus.FAILED: 4,
}

_TERMINAL_STATUSES: frozenset[CallStatus] = frozenset(
    {CallStatus.COMPLETED, CallStatus.FAILED},
)
