"""Shared invocation state, metrics, and cooperative timeout handling."""

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any
from uuid import uuid4

from common.exceptions import ExecutionTimeoutError


class ExecutionStatus(StrEnum):
    """Lifecycle status for a complete observability execution."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    COMPLETED_WITH_ERRORS = "completed_with_errors"
    TIMED_OUT = "timed_out"


@dataclass(frozen=True, slots=True)
class ExecutionIssue:
    """A timestamped warning or failure retained in the execution summary."""

    collector_name: str | None
    message: str
    timestamp: datetime

    def to_dict(self) -> dict[str, str | None]:
        return {"collector_name": self.collector_name, "message": self.message, "timestamp": self.timestamp.isoformat()}


@dataclass(slots=True)
class ExecutionContext:
    """Mutable state shared by the handler, orchestrator, plugins, and adapters."""

    execution_id: str
    request_id: str
    started_at: datetime
    deadline: datetime
    retry_attempts: int = 3
    minimum_remaining_seconds: float = 3.0
    ended_at: datetime | None = None
    current_collector: str | None = None
    status: ExecutionStatus = ExecutionStatus.PENDING
    metrics: dict[str, float] = field(default_factory=dict)
    failures: list[ExecutionIssue] = field(default_factory=list)
    warnings: list[ExecutionIssue] = field(default_factory=list)
    collected_record_counts: dict[str, int] = field(default_factory=dict)

    @classmethod
    def from_lambda(cls, lambda_context: Any, retry_attempts: int = 3) -> "ExecutionContext":
        """Create a context from the AWS request ID and remaining-time API."""
        request_id = getattr(lambda_context, "aws_request_id", None)
        remaining_millis = getattr(lambda_context, "get_remaining_time_in_millis", lambda: 0)()
        if not isinstance(request_id, str) or not request_id or not isinstance(remaining_millis, int):
            raise ValueError("Lambda context must provide aws_request_id and remaining execution time")
        started_at = datetime.now(UTC)
        return cls(str(uuid4()), request_id, started_at, started_at + timedelta(milliseconds=remaining_millis), retry_attempts)

    @property
    def elapsed_seconds(self) -> float:
        """Return elapsed execution duration, ending at completion when available."""
        end = self.ended_at or datetime.now(UTC)
        return max(0.0, (end - self.started_at).total_seconds())

    @property
    def execution_start_time(self) -> datetime:
        """Expose the explicit enterprise-facing execution start timestamp."""
        return self.started_at

    @property
    def execution_end_time(self) -> datetime | None:
        """Expose the explicit enterprise-facing execution end timestamp."""
        return self.ended_at

    def start(self) -> None:
        """Mark the execution active before orchestration begins."""
        self.status = ExecutionStatus.RUNNING

    def begin_collector(self, collector_name: str) -> None:
        """Set the currently executing collector for logs and downstream services."""
        self.current_collector = collector_name

    def end_collector(self) -> None:
        """Clear collector-specific state after its graceful shutdown."""
        self.current_collector = None

    def increment_records(self, collector_name: str, count: int) -> None:
        """Accumulate normalized records collected by each plugin."""
        if count < 0:
            raise ValueError("record count increment cannot be negative")
        self.collected_record_counts[collector_name] = self.collected_record_counts.get(collector_name, 0) + count

    def record_metric(self, name: str, value: float) -> None:
        """Record a numeric metric under a stable application-defined name."""
        self.metrics[name] = float(value)

    def increment_metric(self, name: str, value: float = 1.0) -> None:
        """Add a non-negative counter contribution from any shared component."""
        self.metrics[name] = self.metrics.get(name, 0.0) + float(value)

    def add_failure(self, message: str, collector_name: str | None = None, now: datetime | None = None) -> None:
        """Record a bounded-summary failure without raising a secondary exception."""
        self.failures.append(ExecutionIssue(collector_name, message, now or datetime.now(UTC)))

    def add_warning(self, message: str, collector_name: str | None = None, now: datetime | None = None) -> None:
        """Record a non-fatal warning for operations and auditability."""
        self.warnings.append(ExecutionIssue(collector_name, message, now or datetime.now(UTC)))

    def remaining_seconds(self, now: datetime | None = None) -> float:
        """Return remaining execution time from an injectable clock point."""
        current = now or datetime.now(UTC)
        return max(0.0, (self.deadline - current).total_seconds())

    def ensure_time_remaining(self, stage: str, now: datetime | None = None) -> None:
        """Prevent a new stage from starting when Lambda cannot finish it safely."""
        if self.remaining_seconds(now) < self.minimum_remaining_seconds:
            raise ExecutionTimeoutError(f"Insufficient time remaining to start {stage}")

    def finish(self, status: ExecutionStatus, now: datetime | None = None) -> None:
        """Finalize status and end time exactly once per invocation."""
        self.status = status
        self.current_collector = None
        self.ended_at = now or datetime.now(UTC)
        self.record_metric("execution.elapsed_seconds", self.elapsed_seconds)
        self.record_metric("execution.failure_count", len(self.failures))
        self.record_metric("execution.warning_count", len(self.warnings))
        self.record_metric("execution.collected_records", sum(self.collected_record_counts.values()))

    def to_dict(self) -> dict[str, Any]:
        """Serialize all execution state with ISO-8601 times for API responses."""
        return {
            "execution_id": self.execution_id,
            "request_id": self.request_id,
            "started_at": self.started_at.isoformat(),
            "ended_at": self.ended_at.isoformat() if self.ended_at else None,
            "execution_start_time": self.execution_start_time.isoformat(),
            "execution_end_time": self.execution_end_time.isoformat() if self.execution_end_time else None,
            "elapsed_seconds": self.elapsed_seconds,
            "current_collector": self.current_collector,
            "status": self.status.value,
            "metrics": dict(self.metrics),
            "failures": [issue.to_dict() for issue in self.failures],
            "warnings": [issue.to_dict() for issue in self.warnings],
            "collected_record_counts": dict(self.collected_record_counts),
        }

    def to_json(self) -> str:
        """Serialize the context to a machine-readable JSON document."""
        return json.dumps(self.to_dict(), separators=(",", ":"))
