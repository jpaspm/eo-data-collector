"""Testable application service that coordinates the collector lifecycle."""

import json
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from typing import Any, Literal, Protocol

from common.exceptions import ExecutionTimeoutError
from common.logging import ContextLoggerAdapter, get_logger
from common.retry import retry
from collectors.plugin import CollectorPlugin, CollectorPluginConfig, CollectorServices
from collectors.registry import CollectorRegistry
from dq.reporters import DQReport, render_csv, render_html, render_json
from orchestrator.context import ExecutionContext, ExecutionStatus
from metrics.enterprise import MetricNames

CollectorExecutionStatus = Literal["succeeded", "failed", "timed_out", "skipped"]


class RegistryDiscoverer(Protocol):
    """Minimal dynamic registry surface used by the orchestrator."""

    def create(self, name: str) -> CollectorPlugin: ...


class MetricsPublisher(Protocol):
    """Publishes finalized shared-context metrics without coupling orchestration to AWS."""

    def publish(self, context: ExecutionContext) -> None: ...


@dataclass(frozen=True, slots=True)
class CollectorExecutionSummary:
    """One collector's independently observable execution outcome."""

    collector_name: str
    status: CollectorExecutionStatus
    started_at: datetime
    completed_at: datetime
    record_count: int = 0
    dq_passed: bool | None = None
    reports: Mapping[str, str] = field(default_factory=dict)
    upload_result: Mapping[str, Any] | None = None
    error: str | None = None


@dataclass(frozen=True, slots=True)
class ExecutionSummary:
    """The complete, serializable result of one orchestrator invocation."""

    execution_id: str
    started_at: datetime
    completed_at: datetime
    status: str
    collector_summaries: tuple[CollectorExecutionSummary, ...]
    context: Mapping[str, Any]

    def to_dict(self) -> dict[str, Any]:
        """Create a response-safe, JSON-serializable summary."""
        payload = asdict(self)
        payload["started_at"] = self.started_at.isoformat()
        payload["completed_at"] = self.completed_at.isoformat()
        for item in payload["collector_summaries"]:
            item["started_at"] = item["started_at"].isoformat()
            item["completed_at"] = item["completed_at"].isoformat()
        return payload

    def to_json(self) -> str:
        """Generate the complete machine-readable execution-summary JSON."""
        return json.dumps(self.to_dict(), separators=(",", ":"), default=str)


ServicesFactory = Callable[[Sequence[CollectorPluginConfig], ExecutionContext], CollectorServices]
ConfigLoader = Callable[[], Sequence[CollectorPluginConfig]]
RegistryFactory = Callable[[], RegistryDiscoverer]
ReportRenderer = Callable[[DQReport], str]


class EnterpriseObservabilityOrchestrator:
    """Coordinate configuration, discovery, lifecycle stages, reports, and shutdown."""

    def __init__(
        self,
        configuration_loader: ConfigLoader,
        registry_factory: RegistryFactory = CollectorRegistry.discover,
        services_factory: ServicesFactory | None = None,
        logger: ContextLoggerAdapter | None = None,
        report_renderers: Mapping[str, ReportRenderer] | None = None,
        metrics_publisher: MetricsPublisher | None = None,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._configuration_loader = configuration_loader
        self._registry_factory = registry_factory
        self._services_factory = services_factory or (lambda _configs, _context: CollectorServices({}))
        self._logger = logger or get_logger(__name__)
        self._report_renderers = dict(report_renderers or {"json": render_json, "csv": render_csv, "html": render_html})
        self._metrics_publisher = metrics_publisher
        self._now = now

    def execute(self, event: Mapping[str, Any], context: ExecutionContext) -> ExecutionSummary:
        """Run all enabled collectors, preserving individual results on failure."""
        context.start()
        self._logger.info("Orchestration started", extra={"context": {"execution_id": context.execution_id}})
        configurations = tuple(self._configuration_loader())
        registry = self._registry_factory()
        services = self._services_factory(configurations, context)
        if services.execution_context is None:
            services = CollectorServices(services.source_adapters, services.uploader, context)
        summaries: list[CollectorExecutionSummary] = []
        timed_out = False
        for configuration in configurations:
            if not configuration.enabled:
                summaries.append(self._skipped(configuration.name))
                continue
            if timed_out:
                summaries.append(self._skipped(configuration.name, "Skipped after execution timeout"))
                continue
            summary = self._execute_collector(registry, configuration, services, event, context)
            summaries.append(summary)
            timed_out = summary.status == "timed_out"
        completed_at = self._now()
        status = _overall_status(summaries)
        context.finish(_context_status(status), completed_at)
        if self._metrics_publisher is not None:
            try:
                self._metrics_publisher.publish(context)
            except Exception:
                context.add_warning("CloudWatch metrics publication failed", now=self._now())
                context.increment_metric("metrics.cloudwatch_publish_failures")
                self._logger.exception("CloudWatch metrics publication failed")
        result = ExecutionSummary(context.execution_id, context.started_at, completed_at, status, tuple(summaries), context.to_dict())
        self._logger.info("Orchestration completed", extra={"context": {"execution_id": context.execution_id, "status": status, "collector_count": len(summaries)}})
        return result

    def _execute_collector(self, registry: RegistryDiscoverer, config: CollectorPluginConfig, services: CollectorServices, event: Mapping[str, Any], context: ExecutionContext) -> CollectorExecutionSummary:
        started_at = self._now()
        plugin: CollectorPlugin | None = None
        try:
            context.ensure_time_remaining(f"initialize:{config.name}", started_at)
            context.begin_collector(config.name)
            plugin = registry.create(config.name)
            plugin.initialize(config, services)
            context.ensure_time_remaining(f"collect:{config.name}", self._now())
            collection = retry(plugin.collect, event, attempts=context.retry_attempts, on_retry=lambda _attempt, _error: context.increment_metric(MetricNames.RETRY_COUNT))
            context.increment_records(config.name, len(collection.observations))
            context.record_metric(f"collector.{config.name}.records", len(collection.observations))
            context.increment_metric(MetricNames.RECORDS_READ, len(collection.observations))
            context.ensure_time_remaining(f"validate:{config.name}", self._now())
            dq_started_at = self._now()
            dq_report = retry(plugin.validate, collection, attempts=context.retry_attempts, on_retry=lambda _attempt, _error: context.increment_metric(MetricNames.RETRY_COUNT))
            context.increment_metric(MetricNames.DQ_RUNTIME, (self._now() - dq_started_at).total_seconds())
            reports = {
                name: retry(renderer, dq_report, attempts=context.retry_attempts, on_retry=lambda _attempt, _error: context.increment_metric(MetricNames.RETRY_COUNT))
                for name, renderer in self._report_renderers.items()
            }
            context.ensure_time_remaining(f"upload:{config.name}", self._now())
            upload_result = retry(plugin.upload, collection, attempts=context.retry_attempts, on_retry=lambda _attempt, _error: context.increment_metric(MetricNames.RETRY_COUNT))
            self._logger.info("Collector completed", extra={"context": {"collector": config.name, "record_count": len(collection.observations), "dq_passed": dq_report.passed}})
            return CollectorExecutionSummary(config.name, "succeeded", started_at, self._now(), len(collection.observations), dq_report.passed, reports, _upload_payload(upload_result))
        except ExecutionTimeoutError as exc:
            context.add_failure(str(exc), config.name, self._now())
            self._logger.warning("Collector timed out", extra={"context": {"collector": config.name, "error": str(exc)}})
            return CollectorExecutionSummary(config.name, "timed_out", started_at, self._now(), error=str(exc))
        except Exception as exc:
            context.add_failure(str(exc), config.name, self._now())
            self._logger.exception("Collector failed", extra={"context": {"collector": config.name}})
            return CollectorExecutionSummary(config.name, "failed", started_at, self._now(), error=str(exc))
        finally:
            context.increment_metric(MetricNames.COLLECTOR_RUNTIME, (self._now() - started_at).total_seconds())
            if plugin is not None:
                try:
                    plugin.shutdown()
                except Exception:
                    context.add_warning("Collector graceful shutdown failed", config.name, self._now())
                    self._logger.exception("Collector graceful shutdown failed", extra={"context": {"collector": config.name}})
            context.end_collector()

    def _skipped(self, name: str, reason: str | None = None) -> CollectorExecutionSummary:
        now = self._now()
        return CollectorExecutionSummary(name, "skipped", now, now, error=reason)


def _upload_payload(upload_result: Any) -> Mapping[str, Any] | None:
    if upload_result is None:
        return None
    if hasattr(upload_result, "__dataclass_fields__"):
        return asdict(upload_result)
    return upload_result if isinstance(upload_result, Mapping) else {"result": str(upload_result)}


def _overall_status(summaries: Sequence[CollectorExecutionSummary]) -> str:
    statuses = {summary.status for summary in summaries}
    if "timed_out" in statuses:
        return "timed_out"
    if "failed" in statuses:
        return "completed_with_errors"
    return "succeeded"


def _context_status(status: str) -> ExecutionStatus:
    return {
        "succeeded": ExecutionStatus.SUCCEEDED,
        "completed_with_errors": ExecutionStatus.COMPLETED_WITH_ERRORS,
        "timed_out": ExecutionStatus.TIMED_OUT,
    }[status]
