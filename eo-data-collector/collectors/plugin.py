"""Lifecycle contracts for dynamically discovered collector plugins."""

from abc import ABC, abstractmethod
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Protocol

from common.exceptions import ConfigurationError
from dq.engine import DQEngine
from dq.reporters import DQReport, create_report
from models.observability import CollectionResult

if TYPE_CHECKING:
    from orchestrator.context import ExecutionContext


class SourceAdapter(Protocol):
    """Source-specific adapter supplied to a plugin at initialization time."""

    def collect(self, event: Mapping[str, Any]) -> CollectionResult: ...


class ResultUploader(Protocol):
    """Output adapter supplied to a plugin at initialization time."""

    def upload(self, result: CollectionResult) -> Any: ...


@dataclass(frozen=True, slots=True)
class CollectorPluginConfig:
    """One collector entry from the configuration-driven plugin manifest."""

    name: str
    enabled: bool
    settings: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class CollectorServices:
    """Explicit dependencies shared with plugins; no plugin creates cloud clients."""

    source_adapters: Mapping[str, SourceAdapter]
    uploader: ResultUploader | None = None
    execution_context: "ExecutionContext | None" = None


@dataclass(frozen=True, slots=True)
class PluginExecution:
    """The complete output of a collector lifecycle run."""

    collector_name: str
    collection: CollectionResult
    dq_report: DQReport
    upload_result: Any | None


class PluginCollector(ABC):
    """A discoverable collector with explicit, independently testable lifecycle steps."""

    @property
    @abstractmethod
    def name(self) -> str:
        """Return the stable configuration and discovery identifier."""

    @abstractmethod
    def initialize(self, config: CollectorPluginConfig, services: CollectorServices) -> None:
        """Validate configuration and receive dependencies before collection."""

    @abstractmethod
    def collect(self, event: Mapping[str, Any]) -> CollectionResult:
        """Collect normalized observations from the configured source."""

    @abstractmethod
    def validate(self, result: CollectionResult) -> DQReport:
        """Execute the configured data-quality rules for collected observations."""

    @abstractmethod
    def upload(self, result: CollectionResult) -> Any | None:
        """Deliver the collection result using the configured output adapter."""

    def shutdown(self) -> None:
        """Release plugin resources after success, failure, or timeout."""

    def run(self, event: Mapping[str, Any]) -> PluginExecution:
        """Execute the lifecycle in the required collection, validation, upload order."""
        result = self.collect(event)
        report = self.validate(result)
        upload_result = self.upload(result)
        return PluginExecution(self.name, result, report, upload_result)


class AdapterPluginCollector(PluginCollector):
    """Reusable lifecycle implementation for collector-specific source adapters."""

    default_rules_path = "dq/rules/default.yaml"

    def __init__(self) -> None:
        self._source: SourceAdapter | None = None
        self._uploader: ResultUploader | None = None
        self._dq_engine: DQEngine | None = None
        self._execution_context: ExecutionContext | None = None

    def initialize(self, config: CollectorPluginConfig, services: CollectorServices) -> None:
        """Bind the enabled plugin to its injected source, DQ rules, and uploader."""
        if config.name != self.name:
            raise ConfigurationError(f"Configuration name {config.name} does not match plugin {self.name}")
        if not config.enabled:
            raise ConfigurationError(f"Cannot initialize disabled collector {self.name}")
        source = services.source_adapters.get(self.name)
        if source is None:
            raise ConfigurationError(f"No source adapter was supplied for collector {self.name}")
        rules_path = config.settings.get("dq_rules_path", self.default_rules_path)
        if not isinstance(rules_path, str) or not rules_path:
            raise ConfigurationError(f"Collector {self.name} has invalid dq_rules_path")
        self._source = source
        self._uploader = services.uploader
        self._dq_engine = DQEngine.from_yaml_file(rules_path)
        self._execution_context = services.execution_context

    def collect(self, event: Mapping[str, Any]) -> CollectionResult:
        """Delegate source-specific work to the injected adapter."""
        return self._require_source().collect(event)

    def validate(self, result: CollectionResult) -> DQReport:
        """Generate a DQ report from the configured local rule set."""
        report = create_report(self._require_engine().validate(result.observations), len(result.observations))
        if self._execution_context is not None:
            failed_rules = sum(not validation.passed for validation in report.results)
            self._execution_context.record_metric(f"collector.{self.name}.dq_failed_rules", failed_rules)
            if failed_rules:
                self._execution_context.add_warning(f"{failed_rules} DQ rules failed", self.name)
        return report

    def upload(self, result: CollectionResult) -> Any | None:
        """Deliver collected records if an uploader was configured."""
        return self._uploader.upload(result) if self._uploader is not None else None

    def shutdown(self) -> None:
        """Close an adapter when it explicitly exposes a close operation."""
        source = self._source
        close = getattr(source, "close", None)
        if callable(close):
            close()

    def _require_source(self) -> SourceAdapter:
        if self._source is None:
            raise ConfigurationError(f"Collector {self.name} must be initialized before collect")
        return self._source

    def _require_engine(self) -> DQEngine:
        if self._dq_engine is None:
            raise ConfigurationError(f"Collector {self.name} must be initialized before validate")
        return self._dq_engine
