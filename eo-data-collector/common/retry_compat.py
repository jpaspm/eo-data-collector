"""Backward-compatible function façade for the enterprise retry executor."""

from collections.abc import Callable, Mapping
from time import sleep
from typing import Any, ParamSpec, TypeVar

from common.retry import CircuitBreaker, DeadLetterSink, RetryExecutor, RetryMetrics, RetryPolicy

P = ParamSpec("P")
T = TypeVar("T")


def retry(
    operation: Callable[P, T],
    *args: P.args,
    attempts: int = 3,
    initial_delay_seconds: float = 0.25,
    sleep_fn: Callable[[float], None] = sleep,
    on_retry: Callable[[int, Exception], None] | None = None,
    policy: RetryPolicy | None = None,
    circuit_breaker: CircuitBreaker | None = None,
    dead_letter_sink: DeadLetterSink | None = None,
    dead_letter_payload: Mapping[str, Any] | None = None,
    operation_name: str | None = None,
    metrics: RetryMetrics | None = None,
    random_fn: Callable[[], float] | None = None,
    **kwargs: P.kwargs,
) -> T:
    """Execute using the enterprise framework while retaining legacy call sites."""
    effective_policy = policy or RetryPolicy(maximum_attempts=attempts, initial_delay_seconds=initial_delay_seconds)
    executor = RetryExecutor(effective_policy, circuit_breaker, dead_letter_sink, metrics, sleep_fn=sleep_fn, random_fn=random_fn or __import__("random").random)
    return executor.execute(lambda: operation(*args, **kwargs), operation_name or getattr(operation, "__name__", "operation"), dead_letter_payload, on_retry)
