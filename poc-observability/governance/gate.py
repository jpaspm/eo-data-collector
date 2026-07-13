#!/usr/bin/env python3
"""Governance gate for enterprise observability MELT PoC.

Checks:
- required fields by signal type
- UTC ISO8601 timestamps
- allowed severity/environment/outcome
- metric unit policy
- correlation key presence
- scorecard vs KPI targets
"""

from __future__ import annotations

import argparse
import json
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ISO_8601_UTC_MS = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?Z$")


@dataclass
class Result:
    total: int = 0
    invalid: int = 0
    logs_total: int = 0
    logs_with_trace: int = 0
    correlation_ok: int = 0
    required_present: int = 0


def get_nested(doc: dict[str, Any], key: str) -> Any:
    if key in doc:
        return doc[key]
    cur: Any = doc
    for part in key.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


def is_valid_ts(ts: str) -> bool:
    if not isinstance(ts, str) or not ISO_8601_UTC_MS.match(ts):
        return False
    try:
        datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def validate_record(signal: str, rec: dict[str, Any], rules: dict[str, Any]) -> list[str]:
    errors: list[str] = []

    for field in rules["required_fields"]["common"]:
        if get_nested(rec, field) in (None, ""):
            errors.append(f"missing common field: {field}")

    for field in rules["required_fields"][signal]:
        if get_nested(rec, field) in (None, ""):
            errors.append(f"missing {signal} field: {field}")

    ts = get_nested(rec, "timestamp")
    if not is_valid_ts(ts):
        errors.append("invalid timestamp: must be UTC ISO8601")

    env = get_nested(rec, "environment")
    if env not in rules["allowed"]["environment"]:
        errors.append("invalid environment")

    if signal == "logs":
        sev = get_nested(rec, "severity")
        if sev not in rules["allowed"]["severity"]:
            errors.append("invalid severity")

    if signal == "metrics":
        unit = get_nested(rec, "unit")
        if unit not in rules["allowed"]["metric_units"]:
            errors.append("invalid metric unit")

    if signal == "events":
        outcome = get_nested(rec, "event.outcome")
        if outcome not in rules["allowed"]["event_outcome"]:
            errors.append("invalid event.outcome")

    return errors


def iter_jsonl(path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError as exc:
                rows.append({"_parse_error": f"line {i}: {exc}"})
    return rows


def pct(n: int, d: int) -> float:
    return round((n / d) * 100, 2) if d else 0.0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--rules", required=True)
    parser.add_argument("--logs", required=True)
    parser.add_argument("--metrics", required=True)
    parser.add_argument("--events", required=True)
    parser.add_argument("--traces", required=True)
    args = parser.parse_args()

    with open(args.rules, "r", encoding="utf-8") as f:
        rules = json.load(f)

    files = {
        "logs": Path(args.logs),
        "metrics": Path(args.metrics),
        "events": Path(args.events),
        "traces": Path(args.traces),
    }

    result = Result()
    findings: list[dict[str, Any]] = []

    for signal, path in files.items():
        for idx, rec in enumerate(iter_jsonl(path), 1):
            result.total += 1
            if signal == "logs":
                result.logs_total += 1
                if get_nested(rec, "trace_id") not in (None, ""):
                    result.logs_with_trace += 1

            corr_keys = rules["correlation"]["required_any"]
            if any(get_nested(rec, k) not in (None, "") for k in corr_keys):
                result.correlation_ok += 1

            errs = validate_record(signal, rec, rules)
            if errs:
                result.invalid += 1
                findings.append({"signal": signal, "record": idx, "errors": errs})
            else:
                result.required_present += 1

    scorecard = {
        "tag_completeness_pct": pct(result.required_present, result.total),
        "logs_with_trace_id_pct": pct(result.logs_with_trace, result.logs_total),
        "invalid_schema_rate_pct": pct(result.invalid, result.total),
        "correlation_success_pct": pct(result.correlation_ok, result.total),
    }

    targets = rules["kpi_targets"]
    gate_failures = []
    if scorecard["tag_completeness_pct"] < targets["tag_completeness_pct"]:
        gate_failures.append("tag_completeness_pct below target")
    if scorecard["logs_with_trace_id_pct"] < targets["logs_with_trace_id_pct"]:
        gate_failures.append("logs_with_trace_id_pct below target")
    if scorecard["invalid_schema_rate_pct"] > targets["invalid_schema_rate_pct"]:
        gate_failures.append("invalid_schema_rate_pct above target")
    if scorecard["correlation_success_pct"] < targets["correlation_success_pct"]:
        gate_failures.append("correlation_success_pct below target")

    report = {
        "summary": {
            "total_records": result.total,
            "invalid_records": result.invalid,
            "gate_status": "FAIL" if gate_failures else "PASS",
        },
        "scorecard": scorecard,
        "targets": targets,
        "gate_failures": gate_failures,
        "findings": findings,
        "generated_at": datetime.now(timezone.utc).isoformat(),
    }

    print(json.dumps(report, indent=2))
    return 1 if gate_failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
