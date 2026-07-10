"""Environment-based configuration with explicit validation."""

import os
from dataclasses import dataclass
from typing import Mapping

from common.exceptions import ConfigurationError


@dataclass(frozen=True, slots=True)
class Settings:
    """Runtime configuration. Extend with non-secret settings only."""

    environment: str
    log_level: str
    service_name: str
    max_records_per_invocation: int


def load_settings(environ: Mapping[str, str] | None = None) -> Settings:
    """Load validated settings from an injected mapping or process environment."""
    source = os.environ if environ is None else environ
    environment = source.get("ENVIRONMENT", "development")
    log_level = source.get("LOG_LEVEL", "INFO").upper()
    service_name = source.get("SERVICE_NAME", "enterprise-observability-collector")
    try:
        max_records = int(source.get("MAX_RECORDS_PER_INVOCATION", "1000"))
    except ValueError as exc:
        raise ConfigurationError("MAX_RECORDS_PER_INVOCATION must be an integer") from exc
    if log_level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ConfigurationError("LOG_LEVEL must be a standard Python logging level")
    if not environment.strip() or not service_name.strip() or max_records < 1:
        raise ConfigurationError("environment, service_name, and positive record limit are required")
    return Settings(environment, log_level, service_name, max_records)
