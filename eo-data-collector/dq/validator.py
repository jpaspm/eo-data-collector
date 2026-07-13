"""Data quality contracts and immutable validation outcomes."""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Sequence

from models.observability import Observation


@dataclass(frozen=True, slots=True)
class ValidationResult:
    """Outcome of applying one configured rule to an observation collection."""

    rule_name: str
    passed: bool
    message: str | None = None
    rule_type: str = ""
    evaluated_records: int = 0
    failed_records: int = 0
    failure_examples: tuple[str, ...] = field(default_factory=tuple)


class DataQualityValidator(ABC):
    """Validate normalized observations independently of collection and delivery."""

    @abstractmethod
    def validate(self, observations: Sequence[Observation]) -> tuple[ValidationResult, ...]:
        """Return one result per applied quality rule."""
