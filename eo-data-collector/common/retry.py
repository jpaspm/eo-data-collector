"""Small, dependency-free retry utility for transient I/O."""

from collections.abc import Callable
from time import sleep
from typing import ParamSpec, TypeVar

from common.exceptions import ExternalServiceError

P = ParamSpec("P")
T = TypeVar("T")


def retry(
    operation: Callable[P, T],
    *args: P.args,
    attempts: int = 3,
    initial_delay_seconds: float = 0.25,
    sleep_fn: Callable[[float], None] = sleep,
    on_retry: Callable[[int, Exception], None] | None = None,
    **kwargs: P.kwargs,
) -> T:
    """Call an operation with bounded exponential backoff.

    The original exception is retained as the cause to make failures diagnosable.
    """
    if attempts < 1:
        raise ValueError("attempts must be at least 1")
    last_error: Exception | None = None
    for attempt in range(attempts):
        try:
            return operation(*args, **kwargs)
        except Exception as exc:  # External client exceptions have no common base class.
            last_error = exc
            if attempt < attempts - 1:
                if on_retry is not None:
                    on_retry(attempt + 1, exc)
                sleep_fn(initial_delay_seconds * (2**attempt))
    raise ExternalServiceError(f"Operation failed after {attempts} attempts") from last_error
