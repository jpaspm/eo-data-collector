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

No domain component depends on AWS SDKs, messaging, storage, or secret-management services. Those integrations, if approved later, belong behind new adapters and are wired at the composition root.

## Operational design

Logs are newline-delimited JSON to stdout for Lambda/CloudWatch ingestion. Settings use environment variables and have no secret retrieval capability. Models are frozen dataclasses to prevent mutation across pipeline steps.
