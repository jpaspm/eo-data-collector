"""Tests for dynamic collector discovery and lifecycle orchestration."""

from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Mapping

from collectors.plugin import CollectorPluginConfig, CollectorServices
from collectors.registry import CollectorFramework, CollectorRegistry
from config.collectors import load_collector_configs
from models.observability import CollectionResult, Observation, ObservationType


class FakeSourceAdapter:
    def collect(self, event: Mapping[str, Any]) -> CollectionResult:
        assert event == {"source": "test"}
        observation = Observation(
            ObservationType.EVENT, "kafka.message", datetime(2026, 7, 13, tzinfo=UTC),
            attributes={"topic": "orders", "partition": 0, "offset": 1}, value="value",
        )
        return CollectionResult("kafka", (observation,), datetime(2026, 7, 13, tzinfo=UTC))


class FakeUploader:
    def __init__(self) -> None:
        self.uploaded: list[CollectionResult] = []

    def upload(self, result: CollectionResult) -> Mapping[str, Any]:
        self.uploaded.append(result)
        return {"uploaded": len(result.observations)}


def test_registry_discovers_all_builtin_plugins() -> None:
    registry = CollectorRegistry.discover()

    assert registry.names == ("appdynamics", "kafka", "servicenow", "splunk")


def test_framework_runs_only_enabled_collectors() -> None:
    registry = CollectorRegistry.discover()
    uploader = FakeUploader()
    config = CollectorPluginConfig("kafka", True, {"dq_rules_path": "dq/rules/default.yaml"})
    disabled = CollectorPluginConfig("splunk", False, {})
    framework = CollectorFramework(registry, (config, disabled), CollectorServices({"kafka": FakeSourceAdapter()}, uploader))

    executions = framework.run_enabled({"source": "test"})

    assert len(executions) == 1
    assert executions[0].collector_name == "kafka"
    assert executions[0].dq_report.passed is True
    assert executions[0].upload_result == {"uploaded": 1}
    assert len(uploader.uploaded) == 1


def test_configuration_loader_controls_enabled_collectors(tmp_path: Path) -> None:
    config_path = tmp_path / "collectors.yaml"
    config_path.write_text("""collectors:
  - name: kafka
    enabled: false
    settings: {}
  - name: splunk
    enabled: true
    settings:
      dq_rules_path: dq/rules/default.yaml
""", encoding="utf-8")

    configs = load_collector_configs(config_path)

    assert [config.name for config in configs if config.enabled] == ["splunk"]
