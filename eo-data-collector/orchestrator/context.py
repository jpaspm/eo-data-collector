"""Invocation-scoped execution context and cooperative timeout handling."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from common.exceptions import ExecutionTimeoutError


@dataclass(frozen=True, slots=True)
class ExecutionContext:
    """Immutable invocation data passed through every orchestration stage."""

    execution_id: str
    started_at: datetime
    deadline: datetime
    retry_attempts: int = 3
    minimum_remaining_seconds: float = 3.0

    @classmethod
    def from_lambda(cls, lambda_context: Any, retry_attempts: int = 3) -> "ExecutionContext":
        """Create a context using the Lambda request ID and remaining-time API."""
        request_id = getattr(lambda_context, "aws_request_id", None)
        remaining_millis = getattr(lambda_context, "get_remaining_time_in_millis", lambda: 0)()
        if not isinstance(request_id, str) or not request_id or not isinstance(remaining_millis, int):
            raise ValueError("Lambda context must provide aws_request_id and remaining execution time")
        started_at = datetime.now(UTC)
        return cls(request_id, started_at, started_at + timedelta(milliseconds=remaining_millis), retry_attempts)

    def remaining_seconds(self, now: datetime | None = None) -> float:
        """Return remaining execution time from an injectable clock point."""
        current = now or datetime.now(UTC)
        return max(0.0, (self.deadline - current).total_seconds())

    def ensure_time_remaining(self, stage: str, now: datetime | None = None) -> None:
        """Prevent a new stage from starting when Lambda cannot finish it safely."""
        if self.remaining_seconds(now) < self.minimum_remaining_seconds:
            raise ExecutionTimeoutError(f"Insufficient time remaining to start {stage}")
