# Changelog

All notable changes are documented here following Keep a Changelog conventions.

## [Unreleased]

### Added

- Kafka collector with S3 source configuration, Secrets Manager TLS material, bounded sampling, retries, and unit tests.
- Partitioned S3 Kafka sample delivery with compression, metadata, execution summaries, retries, and unit tests.
- Configuration-driven DQ engine with completeness, consistency, required field, regex, and datatype rules plus JSON, CSV, and HTML reports.
- Dynamically discovered, configuration-controlled Kafka, Splunk, AppDynamics, and ServiceNow collector plugins with a common lifecycle.
- Enterprise Observability Orchestrator with execution context, timeout handling, graceful shutdown, lifecycle retries, execution summaries, report rendering, and sequence diagrams.
- Shared serializable ExecutionContext with identity, timing, metrics, collector counts, warnings, failures, and lifecycle status.
- Enterprise metrics for execution, Kafka, retry, byte, runtime, and upload activity with CloudWatch publication and execution-summary JSON.

## [0.1.0] - 2026-07-10

### Added

- Initial AWS Lambda Python 3.12 framework scaffold.
- Structured logging, environment configuration, immutable models, collector and data-quality contracts.
