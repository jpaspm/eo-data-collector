"""Structured, Lambda-safe logging."""

import json
import logging
import sys
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any


class JsonFormatter(logging.Formatter):
    """Render records as one JSON object suitable for CloudWatch Logs."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        context = getattr(record, "context", None)
        if isinstance(context, Mapping):
            payload.update(context)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, separators=(",", ":"))


def configure_logging(level: str = "INFO") -> None:
    """Configure the root logger once; safe to call during Lambda warm starts."""
    root = logging.getLogger()
    root.setLevel(level.upper())
    if any(isinstance(handler.formatter, JsonFormatter) for handler in root.handlers):
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root.handlers.clear()
    root.addHandler(handler)


class ContextLoggerAdapter(logging.LoggerAdapter[logging.Logger]):
    """Attach immutable request context without forcing callers to format strings."""

    def process(self, msg: Any, kwargs: dict[str, Any]) -> tuple[Any, dict[str, Any]]:
        extra = kwargs.setdefault("extra", {})
        supplied = extra.setdefault("context", {})
        extra["context"] = {**self.extra, **supplied}
        return msg, kwargs


def get_logger(name: str, **context: Any) -> ContextLoggerAdapter:
    """Return a structured logger with optional static context."""
    return ContextLoggerAdapter(logging.getLogger(name), context)
