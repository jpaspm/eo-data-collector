"""Extension point for data source integrations."""

from abc import ABC, abstractmethod
from typing import Any, Mapping

from models.observability import CollectionResult


class Collector(ABC):
    """Collect normalized observations from one source.

    Implementations own source-specific concerns and must not depend on transport
    or deployment code.
    """

    @property
    @abstractmethod
    def name(self) -> str:
        """Return a stable collector identifier."""

    @abstractmethod
    def collect(self, event: Mapping[str, Any]) -> CollectionResult:
        """Collect records from the supplied invocation event."""
