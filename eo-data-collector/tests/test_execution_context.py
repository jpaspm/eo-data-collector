"""Unit tests for shared execution context state and serialization."""

import json
from datetime import UTC, datetime, timedelta

from orchestrator.context import ExecutionContext, ExecutionStatus


def test_execution_context_tracks_shared_lifecycle_state_and_serializes() -> None:
    start = datetime(2026, 7, 13, 12, 0, tzinfo=UTC)
    context = ExecutionContext("execution-1", "request-1", start, start + timedelta(minutes=5))

    context.start()
    context.begin_collector("kafka")
    context.increment_records("kafka", 12)
    context.record_metric("collector.kafka.latency_ms", 42.5)
    context.add_warning("sample was truncated", "kafka", start + timedelta(seconds=1))
    context.add_failure("upload failed", "kafka", start + timedelta(seconds=2))
    context.finish(ExecutionStatus.COMPLETED_WITH_ERRORS, start + timedelta(seconds=4))

    payload = context.to_dict()
    assert payload["execution_id"] == "execution-1"
    assert payload["request_id"] == "request-1"
    assert payload["status"] == "completed_with_errors"
    assert payload["execution_start_time"] == start.isoformat()
    assert payload["execution_end_time"] == (start + timedelta(seconds=4)).isoformat()
    assert payload["current_collector"] is None
    assert payload["elapsed_seconds"] == 4.0
    assert payload["collected_record_counts"] == {"kafka": 12}
    assert payload["metrics"]["execution.collected_records"] == 12.0
    assert payload["failures"][0]["message"] == "upload failed"
    assert json.loads(context.to_json())["warnings"][0]["collector_name"] == "kafka"


def test_execution_context_uses_distinct_execution_and_request_ids() -> None:
    start = datetime(2026, 7, 13, tzinfo=UTC)
    context = ExecutionContext("execution-abc", "lambda-request-xyz", start, start + timedelta(minutes=1))

    assert context.execution_id != context.request_id
