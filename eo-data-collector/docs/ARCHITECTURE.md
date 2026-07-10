# Architecture

## Layers

`handler.py` is the Lambda composition root. It loads settings, configures logging, and delegates to future application services. It must not contain collection logic.

`collectors/` owns source-facing implementations behind the `Collector` interface. `models/` contains the immutable normalized data model. `dq/` validates models independently of their source. `common/` and `config/` contain cross-cutting services.

## Dependency direction

```text
handler -> config, common
collectors -> models
dq -> models
config -> common
```

The Kafka adapter depends only on minimal S3, Secrets Manager, and consumer protocols, allowing fakes in unit tests. AWS SDK and `confluent-kafka` construction is limited to the Lambda composition root.

## Operational design

Logs are newline-delimited JSON to stdout for Lambda/CloudWatch ingestion. The Kafka adapter reads its `sources.yaml` configuration from S3, retrieves TLS material from Secrets Manager, writes certificates under `/tmp/<aws_request_id>/` with restrictive permissions, and removes them in a `finally` block. It returns a bounded message sample and never uploads any data to S3. Models are frozen dataclasses to prevent mutation across pipeline steps.
