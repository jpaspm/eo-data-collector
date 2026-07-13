"""Configuration loader for enabled collector plugins."""

from collections.abc import Mapping
from pathlib import Path
from typing import Any

import yaml

from common.exceptions import ConfigurationError
from collectors.plugin import CollectorPluginConfig


def load_collector_configs(path: str | Path) -> tuple[CollectorPluginConfig, ...]:
    """Load the local YAML manifest that controls enabled collector plugins."""
    try:
        document = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigurationError(f"Unable to load collector configuration from {path}") from exc
    if not isinstance(document, Mapping) or not isinstance(document.get("collectors"), list):
        raise ConfigurationError("Collector configuration must contain a collectors list")
    configs: list[CollectorPluginConfig] = []
    seen: set[str] = set()
    for index, raw in enumerate(document["collectors"]):
        if not isinstance(raw, Mapping):
            raise ConfigurationError(f"Collector configuration {index} must be a mapping")
        name, enabled, settings = raw.get("name"), raw.get("enabled"), raw.get("settings", {})
        if not isinstance(name, str) or not name or not isinstance(enabled, bool) or not isinstance(settings, Mapping):
            raise ConfigurationError(f"Collector configuration {index} is invalid")
        if name in seen:
            raise ConfigurationError(f"Collector configuration has duplicate name: {name}")
        seen.add(name)
        configs.append(CollectorPluginConfig(name, enabled, dict(settings)))
    return tuple(configs)
