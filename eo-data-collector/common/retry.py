"""Enterprise retry, circuit-breaker, metrics, and dead-letter primitives."""

import random
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from enum import StrEnum
from time import monotonic, sleep
from typing import Any, ParamSpec, Protocol, TypeVar

from common.exceptions import CircuitOpenError, ExternalServiceError
from common.logging import ContextLoggerAdapter, get_logger

P = ParamSpec("P")
T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Bounded retry policy with exponential-backoff and jitter controls."""

    maximum_attempts: int = 3
    initial_delay_seconds: float = 0.25
    maximum_delay_seconds: float = 10.0
    multiplier: float = 2.0
    jitter_ratio: float = 0.2
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,)

    def __post_init__(self) -> None:
        if self.maximum_attempts < 1 or self.initial_delay_seconds < 0 or self.maximum_delay_seconds < 0:
            raise ValueError("Retry policy attempts and delays must be non-negative, with at least one attempt")
        if self.multiplier < 1 or not 0 <= self.jitter_ratio <= 1 or not self.retryable_exceptions:
            raise ValueError("Retry policy multiplier, jitter_ratio, or retryable_exceptions is invalid")

    def delay_for_retry(self, retry_number: int, random_fn: Callable[[], float] = random.random) -> float:
        """Return capped exponential delay with symmetric percentage jitter."""
        if retry_number < 1:
            raise ValueError("retry_number must be positive")
        base = min(self.maximum_delay_seconds, self.initial_delay_seconds * (self.multiplier ** (retry_number - 1)))
        return max(0.0, base * (1 + ((random_fn() * 2) - 1) * self.jitter_ratio))

    def is_retryable(self, error: Exception) -> bool:
        """Return whether this exception class is permitted by policy to retry."""
        return isinstance(error, self.retryable_exceptions)


class CircuitState(StrEnum):
    """Standard circuit-breaker states."""

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


@dataclass(slots=True)
class CircuitBreaker:
    """In-memory circuit breaker for one process/Lambda execution environment."""

    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0
    state: CircuitState = CircuitState.CLOSED
    _consecutive_failures: int = 0
    _opened_at: float | None = None

    def __post_init__(self) -> None:
        if self.failure_threshold < 1 or self.recovery_timeout_seconds < 0:
            raise ValueError("Circuit breaker threshold and recovery timeout are invalid")

    def allow_request(self, now: float = monotonic()) -> bool:
        """Return whether an operation may proceed; open circuits transition to half-open."""
        if self.state is CircuitState.CLOSED:
            return True
        if self.state is CircuitState.OPEN and self._opened_at is not None and now - self._opened_at >= self.recovery_timeout_seconds:
            self.state = CircuitState.HALF_OPEN
            return True
        return self.state is CircuitState.HALF_OPEN

    def record_success(self) -> None:
        """Close the circuit after any successful operation or half-open probe."""
        self.state = CircuitState.CLOSED
        self._consecutive_failures = 0
        self._opened_at = None

    def record_failure(self, now: float = monotonic()) -> None:
        """Open the circuit after the configured consecutive-failure threshold."""
        self._consecutive_failures += 1
        if self.state is CircuitState.HALF_OPEN or self._consecutive_failures >= self.failure_threshold:
            self.state = CircuitState.OPEN
            self._opened_at = now


@dataclass(frozen=True, slots=True)
class DeadLetterRecord:
    """A sanitized operation failure suitable for a durable dead-letter sink."""

    operation_name: str
    error_type: str
    error_message: str
    attempts: int
    payload: Mapping[str, Any] = field(default_factory=dict)


class DeadLetterSink(Protocol):
    """Optional durable destination for exhausted retry operations."""

    def publish(self, record: DeadLetterRecord) -> None: ...


@dataclass(slots=True)
class RetryMetrics:
    """Counters for retries, exhaustion, circuit rejection, and dead lettering."""

    retry_count: int = 0
    exhausted_count: int = 0
    circuit_open_count: int = 0
    dead_letter_count: int = 0


class RetryExecutor:
    """Execute operations consistently under enterprise retry controls."""

    def __init__(
        self,
        policy: RetryPolicy = RetryPolicy(),
        circuit_breaker: CircuitBreaker | None = None,
        dead_letter_sink: DeadLetterSink | None = None,
        metrics: RetryMetrics | None = None,
        logger: ContextLoggerAdapter | None = None,
        sleep_fn: Callable[[float], None] = sleep,
        random_fn: Callable[[], float] = random.random,
        monotonic_fn: Callable[[], float] = monotonic,
    ) -> None:
        self._policy = policy
        self._circuit_breaker = circuit_breaker
        self._dead_letter_sink = dead_letter_sink
        self.metrics = metrics or RetryMetrics()
        self._logger = logger or get_logger(__name__)
        self._sleep_fn = sleep_fn
        self._random_fn = random_fn
        self._monotonic_fn = monotonic_fn

    def execute(
        self,
        operation: Callable[[], T],
        operation_name: str = "operation",
        dead_letter_payload: Mapping[str, Any] | None = None,
        on_retry: Callable[[int, Exception], None] | None = None,
    ) -> T:
        """Execute, retry retryable errors, and dead-letter terminal failures."""
        if self._circuit_breaker is not None and not self._circuit_breaker.allow_request(self._monotonic_fn()):
            self.metrics.circuit_open_count += 1
            error = CircuitOpenError(f"Circuit is open for {operation_name}")
            self._logger.warning("Retry circuit rejected operation", extra={"context": {"operation": operation_name}})
            raise error
        for attempt in range(1, self._policy.maximum_attempts + 1):
            try:
                result = operation()
                if self._circuit_breaker is not None:
                    self._circuit_breaker.record_success()
                return result
            except Exception as error:
                retryable = self._policy.is_retryable(error)
                terminal = not retryable or attempt == self._policy.maximum_attempts
                if terminal:
                    self.metrics.exhausted_count += 1
                    if self._circuit_breaker is not None:
                        self._circuit_breaker.record_failure(self._monotonic_fn())
                    self._dead_letter(operation_name, error, attempt, dead_letter_payload)
                    self._logger.error("Retry operation exhausted", extra={"context": {"operation": operation_name, "attempts": attempt, "retryable": retryable}})
                    raise ExternalServiceError(f"{operation_name} failed after {attempt} attempt(s)") from error
                self.metrics.retry_count += 1
                if self._circuit_breaker is not None:
                    self._circuit_breaker.record_failure(self._monotonic_fn())
                if on_retry is not None:
                    on_retry(attempt, error)
                delay = self._policy.delay_for_retry(attempt, self._random_fn)
                self._logger.warning("Retrying operation", extra={"context": {"operation": operation_name, "attempt": attempt, "delay_seconds": delay, "error_type": type(error).__name__}})
                self._sleep_fn(delay)
        raise AssertionError("unreachable")

    def _dead_letter(self, operation_name: str, error: Exception, attempts: int, payload: Mapping[str, Any] | None) -> None:
        if self._dead_letter_sink is None:
            return
        self._dead_letter_sink.publish(DeadLetterRecord(operation_name, type(error).__name__, str(error), attempts, payload or {}))
        self.metrics.dead_letter_count += 1
