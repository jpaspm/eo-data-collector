"""Unit tests for orchestration sequencing, retries, timeouts, and shutdown."""

from collections.abc import Mapping, Sequence
from datetime import UTC, datetime, timedelta
import json
from typing import Any

from collectors.plugin import CollectorPlugin, CollectorPluginConfig, CollectorServices
from dq.reporters import DQReport
from dq.validator import ValidationResult
from models.observability import CollectionResult
from orchestrator.context import ExecutionContext
from orchestrator.service import EnterpriseObservabilityOrchestrator


class FakePlugin(CollectorPlugin):
    def __init__(self, fail_first_collect: bool = False) -> None:
        self.fail_first_collect = fail_first_collect
        self.collect_calls = 0
        self.initialized = False
        self.shutdown_called = False
        self.execution_context: Any | None = None

    @property
    def name(self) -> str:
        return "fake"

    def initialize(self, config: CollectorPluginConfig, services: CollectorServices) -> None:
        self.initialized = True
        self.execution_context = services.execution_context

    def collect(self, event: Mapping[str, Any]) -> CollectionResult:
        self.collect_calls += 1
        if self.fail_first_collect and self.collect_calls == 1:
            raise RuntimeError("transient")
        return CollectionResult("fake", (), datetime(2026, 7, 13, tzinfo=UTC))

    def validate(self, result: CollectionResult) -> DQReport:
        return DQReport(datetime(2026, 7, 13, tzinfo=UTC), 0, (ValidationResult("rule", True),))

    def upload(self, result: CollectionResult) -> Mapping[str, Any]:
        return {"uploaded": True}

    def shutdown(self) -> None:
        self.shutdown_called = True


class FakeRegistry:
    def __init__(self, plugin: FakePlugin) -> None:
        self.plugin = plugin

    def create(self, name: str) -> FakePlugin:
        assert name == "fake"
        return self.plugin


def _context(now: datetime, remaining_seconds: float = 60) -> ExecutionContext:
    return ExecutionContext("execution-1", "request-1", now, now + timedelta(seconds=remaining_seconds), retry_attempts=2)


def test_orchestrator_retries_runs_all_stages_generates_reports_and_shuts_down() -> None:
    now = datetime(2026, 7, 13, tzinfo=UTC)
    plugin = FakePlugin(fail_first_collect=True)
    orchestrator = EnterpriseObservabilityOrchestrator(
        configuration_loader=lambda: (CollectorPluginConfig("fake", True),),
        registry_factory=lambda: FakeRegistry(plugin),
        services_factory=lambda _configs, _context: CollectorServices({}),
        report_renderers={"json": lambda _report: "json", "csv": lambda _report: "csv", "html": lambda _report: "html"},
        now=lambda: now,
    )

    summary = orchestrator.execute({}, _context(now))

    collector = summary.collector_summaries[0]
    assert summary.status == "succeeded"
    assert collector.status == "succeeded"
    assert collector.reports == {"json": "json", "csv": "csv", "html": "html"}
    assert collector.upload_result == {"uploaded": True}
    assert plugin.collect_calls == 2
    assert plugin.shutdown_called is True
    assert plugin.execution_context is not None
    assert summary.context["collected_record_counts"] == {"fake": 0}
    assert summary.context["status"] == "succeeded"
    assert json.loads(summary.to_json())["execution_id"] == "execution-1"


def test_orchestrator_records_timeout_and_skips_subsequent_enabled_collectors() -> None:
    now = datetime(2026, 7, 13, tzinfo=UTC)
    plugin = FakePlugin()
    orchestrator = EnterpriseObservabilityOrchestrator(
        configuration_loader=lambda: (CollectorPluginConfig("fake", True), CollectorPluginConfig("fake", True)),
        registry_factory=lambda: FakeRegistry(plugin),
        services_factory=lambda _configs, _context: CollectorServices({}),
        now=lambda: now,
    )

    summary = orchestrator.execute({}, _context(now, remaining_seconds=1))

    assert summary.status == "timed_out"
    assert [item.status for item in summary.collector_summaries] == ["timed_out", "skipped"]
    assert plugin.shutdown_called is False


def test_orchestrator_preserves_collector_failure_and_runs_graceful_shutdown() -> None:
    now = datetime(2026, 7, 13, tzinfo=UTC)
    plugin = FakePlugin()
    plugin.upload = lambda _result: (_ for _ in ()).throw(RuntimeError("upload failed"))  # type: ignore[method-assign]
    orchestrator = EnterpriseObservabilityOrchestrator(
        configuration_loader=lambda: (CollectorPluginConfig("fake", True),),
        registry_factory=lambda: FakeRegistry(plugin),
        services_factory=lambda _configs, _context: CollectorServices({}),
        now=lambda: now,
    )

    summary = orchestrator.execute({}, _context(now))

    assert summary.status == "completed_with_errors"
    assert summary.collector_summaries[0].status == "failed"
    assert plugin.shutdown_called is True


def test_execution_context_rejects_late_stage() -> None:
    now = datetime(2026, 7, 13, tzinfo=UTC)
    context = _context(now, remaining_seconds=2)

    try:
        context.ensure_time_remaining("collect", now)
    except Exception as error:
        assert "collect" in str(error)
    else:
        raise AssertionError("Expected timeout guard to reject the stage")
