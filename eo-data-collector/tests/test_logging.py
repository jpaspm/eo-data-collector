"""Tests for logging composition."""

import json
import logging

from common.logging import JsonFormatter


def test_json_formatter_includes_context() -> None:
    record = logging.LogRecord("test", logging.INFO, "", 0, "hello", (), None)
    record.context = {"request_id": "abc"}  # type: ignore[attr-defined]
    payload = json.loads(JsonFormatter().format(record))
    assert payload["message"] == "hello"
    assert payload["request_id"] == "abc"
