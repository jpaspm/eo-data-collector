"""Dynamic plugin discovery and configuration-driven lifecycle orchestration."""

import importlib
import inspect
import pkgutil
from collections.abc import Mapping, Sequence
from importlib.metadata import entry_points
from typing import Any

from common.exceptions import ConfigurationError
from collectors.plugin import CollectorPlugin, CollectorPluginConfig, CollectorServices, PluginExecution


class CollectorRegistry:
    """Discover local and installed collector plugins without hard-coded imports."""

    def __init__(self, plugins: Mapping[str, type[CollectorPlugin]]) -> None:
        self._plugins = dict(plugins)

    @classmethod
    def discover(cls) -> "CollectorRegistry":
        """Discover modules in `collectors.plugins` and package entry points."""
        discovered: dict[str, type[CollectorPlugin]] = {}
        package = importlib.import_module("collectors.plugins")
        for module_info in pkgutil.iter_modules(package.__path__, f"{package.__name__}."):
            cls._register_module(discovered, importlib.import_module(module_info.name))
        for entry_point in entry_points(group="enterprise_observability.collectors"):
            candidate = entry_point.load()
            if not inspect.isclass(candidate) or not issubclass(candidate, CollectorPlugin):
                raise ConfigurationError(f"Collector entry point {entry_point.name} is not a PluginCollector")
            cls._register(discovered, candidate)
        return cls(discovered)

    @staticmethod
    def _register_module(registry: dict[str, type[CollectorPlugin]], module: Any) -> None:
        for _, candidate in inspect.getmembers(module, inspect.isclass):
            if candidate is not CollectorPlugin and issubclass(candidate, CollectorPlugin) and candidate.__module__ == module.__name__:
                CollectorRegistry._register(registry, candidate)

    @staticmethod
    def _register(registry: dict[str, type[CollectorPlugin]], candidate: type[CollectorPlugin]) -> None:
        name = candidate().name
        if name in registry:
            raise ConfigurationError(f"Duplicate collector plugin name: {name}")
        registry[name] = candidate

    @property
    def names(self) -> tuple[str, ...]:
        """Return discovered collector names in deterministic order."""
        return tuple(sorted(self._plugins))

    def create(self, name: str) -> CollectorPlugin:
        """Create a new, uninitialized plugin instance by its configured name."""
        try:
            return self._plugins[name]()
        except KeyError as exc:
            raise ConfigurationError(f"Unknown collector plugin: {name}") from exc


class CollectorFramework:
    """Run only enabled collector plugins from the configuration manifest."""

    def __init__(self, registry: CollectorRegistry, configurations: Sequence[CollectorPluginConfig], services: CollectorServices) -> None:
        self._registry = registry
        self._configurations = tuple(configurations)
        self._services = services

    def run_enabled(self, event: Mapping[str, Any]) -> tuple[PluginExecution, ...]:
        """Discover-configured plugins are initialized and run independently."""
        executions: list[PluginExecution] = []
        for config in self._configurations:
            if not config.enabled:
                continue
            plugin = self._registry.create(config.name)
            plugin.initialize(config, self._services)
            executions.append(plugin.run(event))
        return tuple(executions)
