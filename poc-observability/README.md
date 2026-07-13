# Enterprise Observability Standardization PoC

This PoC implements standardization for MELT telemetry using your `Standard_MELT` requirements:
- Mandatory identity tags (`service.name`, `environment`, `business.unit`)
- UTC ISO8601 timestamps
- Unified severity model (`DEBUG/INFO/WARN/ERROR/CRITICAL`)
- Correlation keys (`trace_id`, `transaction_id`)
- Governance gate with KPI scorecard thresholds

## Folder Layout
- `otel/otel-collector.yaml`: ingest + normalize + non-compliant drop for logs
- `vector/vector.yaml`: network/syslog normalization to OTLP
- `telegraf/telegraf.conf`: infra + DB metric collection pattern
- `governance/rules.json`: governance contract and KPI targets
- `governance/gate.py`: validation + gate enforcement
- `sample-data/*.jsonl`: valid and invalid sample records
- `scripts/run-governance-gate.sh`: one-command governance gate run
- `scripts/run-governance-gate-pass.sh`: compliant sample gate run

## Run Governance Gate (PoC)
```bash
cd /Users/jps/Documents/New\ project/poc-observability
chmod +x scripts/run-governance-gate.sh governance/gate.py
./scripts/run-governance-gate.sh
```

Expected: `FAIL` with findings, because sample data intentionally includes non-compliant records.

Run compliant samples:
```bash
./scripts/run-governance-gate-pass.sh
```
Expected: `PASS` with 100% scorecard.

## Run Collector + Vector
```bash
cd /Users/jps/Documents/New\ project/poc-observability
mkdir -p out
docker compose up -d
```

Notes:
- Collector ingests sample logs from `sample-data/sample-logs.jsonl`.
- Normalized and compliant logs are written to `out/accepted-logs.jsonl`.

## Governance Controls Covered
- Reject telemetry when:
  - `service.name` missing
  - `environment` missing/invalid
  - timestamp not UTC ISO8601
  - severity outside enterprise model
  - metric unit not in allowed standard set
- Scorecard with targets:
  - tag completeness > 95%
  - logs with trace ID > 90%
  - invalid schema rate < 1%
  - correlation success > 90%
