"""Example test skeleton for collector implementations."""

from datetime import UTC, datetime
from typing import Mapping

from collectors.base import Collector
from models.observability import CollectionResult


class ExampleCollector(Collector):
    @property
    def name(self) -> str:
        return "example"

    def collect(self, event: Mapping[str, object]) -> CollectionResult:
        return CollectionResult(self.name, (), datetime.now(UTC))


def test_collector_implements_contract() -> None:
    result = ExampleCollector().collect({})
    assert result.collector_name == "example"
