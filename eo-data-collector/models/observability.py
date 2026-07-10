"""Immutable domain models shared across collectors and quality checks."""

from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any, Mapping


class ObservationType(StrEnum):
    """Supported observation categories."""

    LOG = "log"
    METRIC = "metric"
    TRACE = "trace"
    EVENT = "event"


@dataclass(frozen=True, slots=True)
class Observation:
    """A normalized, transport-agnostic observability record."""

    observation_type: ObservationType
    name: str
    timestamp: datetime
    attributes: Mapping[str, Any] = field(default_factory=dict)
    value: float | int | str | None = None


@dataclass(frozen=True, slots=True)
class CollectionResult:
    """The result returned by a collector for a single invocation."""

    collector_name: str
    observations: tuple[Observation, ...]
    collected_at: datetime
    cursor: str | None = None
