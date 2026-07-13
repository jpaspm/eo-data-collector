# Architecture

## Layers

`handler.py` is the Lambda composition root. It loads settings, configures logging, and delegates to future application services. It must not contain collection logic.

`collectors/` owns source-facing implementations behind the `Collector` interface. `delivery/` owns output adapters. `models/` contains the immutable normalized data model. `dq/` loads declarative local rules, validates models independently of their source, and renders JSON/CSV/HTML reports. `common/` and `config/` contain cross-cutting services.

The collector plugin framework discovers modules under `collectors.plugins` and optional installed entry points. Its configuration manifest selects enabled plugins. Plugins are given source adapters, DQ configuration, and output adapters through `initialize()`, then execute `collect()`, `validate()`, and `upload()` in order.

`orchestrator/` is the application layer. It owns lifecycle ordering, bounded retries, deadline checks, report rendering, result aggregation, and graceful shutdown. `handler.py` is only an AWS Lambda adapter; AWS client composition is isolated in `orchestrator/factory.py`. The orchestration service accepts configuration, registry, services, clock, logging, and report-renderer dependencies by injection, so each stage is unit-testable without AWS services.

`ExecutionContext` is the shared invocation dataclass. It carries execution/request identity, timing, current collector, metrics, record counts, warnings, failures, and status through handler composition, collector services, and orchestration. Its JSON-safe serialization is embedded in every execution summary.

`metrics/` maps the shared context's enterprise counters to CloudWatch metric data in batches of 20. Its client is injected from Lambda composition, keeping CloudWatch publication testable and preventing metrics-delivery faults from failing collector execution.

## Dependency direction

```text
handler -> config, common, collectors, delivery
collectors -> models
delivery -> models, common
dq -> models
config -> common
```

The Kafka adapter depends only on minimal S3, Secrets Manager, and consumer protocols, allowing fakes in unit tests. AWS SDK and `confluent-kafka` construction is limited to the Lambda composition root.

## Operational design

Logs are newline-delimited JSON to stdout for Lambda/CloudWatch ingestion. The Kafka adapter reads its `sources.yaml` configuration from S3, retrieves TLS material from Secrets Manager, writes certificates under `/tmp/<aws_request_id>/` with restrictive permissions, and removes them in a `finally` block. The S3 delivery adapter writes compressed or plain JSONL samples, per-topic metadata, and execution summaries with retries. Models are frozen dataclasses to prevent mutation across pipeline steps.
