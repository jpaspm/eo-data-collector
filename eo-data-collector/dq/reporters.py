"""Portable JSON, CSV, and HTML data quality report renderers."""

import csv
import html
import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from io import StringIO
from typing import Sequence

from dq.validator import ValidationResult


@dataclass(frozen=True, slots=True)
class DQReport:
    """Complete validation report suitable for a report renderer."""

    generated_at: datetime
    record_count: int
    results: tuple[ValidationResult, ...]

    @property
    def passed(self) -> bool:
        return all(result.passed for result in self.results)


def create_report(results: Sequence[ValidationResult], record_count: int) -> DQReport:
    """Create an immutable report at the point validation completes."""
    return DQReport(datetime.now(UTC), record_count, tuple(results))


def render_json(report: DQReport) -> str:
    """Render a machine-readable JSON DQ report."""
    return json.dumps(_payload(report), indent=2, default=str)


def render_csv(report: DQReport) -> str:
    """Render one CSV row per configured rule."""
    output = StringIO()
    writer = csv.DictWriter(output, fieldnames=["rule_name", "rule_type", "passed", "evaluated_records", "failed_records", "message", "failure_examples"])
    writer.writeheader()
    for result in report.results:
        writer.writerow({
            "rule_name": result.rule_name, "rule_type": result.rule_type, "passed": result.passed,
            "evaluated_records": result.evaluated_records, "failed_records": result.failed_records,
            "message": result.message or "", "failure_examples": " | ".join(result.failure_examples),
        })
    return output.getvalue()


def render_html(report: DQReport) -> str:
    """Render a self-contained, escaped HTML DQ report."""
    rows = "".join(
        "<tr>" + "".join(f"<td>{html.escape(str(value))}</td>" for value in (
            result.rule_name, result.rule_type, "PASS" if result.passed else "FAIL", result.evaluated_records,
            result.failed_records, result.message or "", "<br>".join(result.failure_examples),
        )) + "</tr>"
        for result in report.results
    )
    status = "PASS" if report.passed else "FAIL"
    return f"<!doctype html><html><head><meta charset=\"utf-8\"><title>DQ Report</title></head><body><h1>Data Quality Report: {status}</h1><p>Generated: {report.generated_at.isoformat()} | Records: {report.record_count}</p><table border=\"1\"><thead><tr><th>Rule</th><th>Type</th><th>Status</th><th>Evaluated</th><th>Failed</th><th>Message</th><th>Examples</th></tr></thead><tbody>{rows}</tbody></table></body></html>"


def _payload(report: DQReport) -> dict[str, object]:
    return {
        "generated_at": report.generated_at.isoformat(),
        "record_count": report.record_count,
        "passed": report.passed,
        "results": [asdict(result) for result in report.results],
    }
