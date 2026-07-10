"""Data quality extension point."""

from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Sequence

from models.observability import Observation


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Outcome of a quality rule evaluation."""

    rule_name: str
    passed: bool
    message: str | None = None


class DataQualityValidator(ABC):
    """Validate normalized observations independently of collection."""

    @abstractmethod
    def validate(self, observations: Sequence[Observation]) -> tuple[ValidationResult, ...]:
        """Return one result per applied quality rule."""
