"""Unit tests for configuration-driven data quality validation and reports."""

import csv
import json
from datetime import UTC, datetime
from pathlib import Path

from dq.engine import DQEngine
from dq.reporters import create_report, render_csv, render_html, render_json
from dq.validator import ValidationResult
from models.observability import Observation, ObservationType


def _observation(**attributes: object) -> Observation:
    return Observation(
        ObservationType.EVENT,
        "kafka.message",
        datetime(2026, 7, 13, tzinfo=UTC),
        attributes={"topic": "orders", "partition": 1, "offset": 5, **attributes},
        value="message",
    )


def test_engine_evaluates_all_requested_rule_types(tmp_path: Path) -> None:
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text("""rules:
  - name: required
    type: required_fields
    fields: [attributes.topic, attributes.partition]
  - name: complete
    type: completeness
    field: attributes.topic
    minimum_ratio: 1.0
  - name: topic-regex
    type: regex
    field: attributes.topic
    pattern: '[a-z]+'
  - name: partition-type
    type: datatype
    field: attributes.partition
    data_type: integer
  - name: topic-consistency
    type: consistency
    field: attributes.topic
    allowed_values: [orders]
""", encoding="utf-8")

    results = DQEngine.from_yaml_file(rules_path).validate([_observation(), _observation(topic="")])

    assert [result.rule_name for result in results] == ["required", "complete", "topic-regex", "partition-type", "topic-consistency"]
    assert results[0].failed_records == 1
    assert results[1].passed is False
    assert results[2].passed is False
    assert results[3].passed is True
    assert results[4].passed is False


def test_consistency_can_compare_two_fields(tmp_path: Path) -> None:
    rules_path = tmp_path / "rules.yaml"
    rules_path.write_text("""rules:
  - name: correlated-fields
    type: consistency
    field: attributes.topic
    equals_field: attributes.expected_topic
""", encoding="utf-8")

    result = DQEngine.from_yaml_file(rules_path).validate([_observation(expected_topic="invoices")])[0]

    assert result.passed is False
    assert "does not equal" in (result.message or "")


def test_reporters_generate_json_csv_and_html() -> None:
    results = DQEngine.from_yaml_file(Path("dq/rules/default.yaml")).validate([_observation()])
    report = create_report(results, 1)

    json_report = json.loads(render_json(report))
    csv_rows = list(csv.DictReader(render_csv(report).splitlines()))
    html_report = render_html(report)

    assert json_report["passed"] is True
    assert len(csv_rows) == len(results)
    assert "Data Quality Report: PASS" in html_report


def test_html_report_escapes_failure_content() -> None:
    report = create_report((ValidationResult("unsafe", False, "<script>", failure_examples=("<bad>",)),), 1)

    html_report = render_html(report)
    assert "&lt;script&gt;" in html_report
    assert "&lt;bad&gt;" in html_report
