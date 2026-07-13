#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"

python3 "$ROOT/governance/gate.py" \
  --rules "$ROOT/governance/rules.json" \
  --logs "$ROOT/sample-data/sample-logs.jsonl" \
  --metrics "$ROOT/sample-data/sample-metrics.jsonl" \
  --events "$ROOT/sample-data/sample-events.jsonl" \
  --traces "$ROOT/sample-data/sample-traces.jsonl"
