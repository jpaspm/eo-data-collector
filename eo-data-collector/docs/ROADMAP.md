# Roadmap

## Phase 1 — Framework foundation

- [x] Domain models, configuration, logging, abstract contracts, tests, and scripts.
- [x] Kafka sampling with S3 configuration and Secrets Manager TLS support.
- [x] Partitioned S3 sample delivery, metadata, and execution summaries.

## Phase 2 — Application orchestration

- [ ] Add an injected collector registry and orchestration service.
- [ ] Define error handling, retry, and idempotency policies.
- [ ] Add contract and mutation test coverage.

## Phase 3 — Approved adapters

- [ ] Evaluate and implement source/delivery adapters only after architecture and security approval.
- [ ] Add infrastructure-as-code and CI/CD gates.

New source and delivery integrations require architecture and security approval before implementation.
