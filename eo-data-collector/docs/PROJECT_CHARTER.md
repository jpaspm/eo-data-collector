# Project Charter

## Purpose

Provide a maintainable foundation for enterprise teams to develop observability data collectors that run on AWS Lambda.

## Objectives

- Establish stable, transport-agnostic observation contracts.
- Make extensions independently testable through dependency boundaries.
- Provide operationally useful JSON logs and validated configuration.

## In scope

Framework contracts, runtime configuration, logging, Kafka sampling, S3 sample delivery, package build/deploy scripts, and unit-test coverage.

## Out of scope

Concrete source connectors beyond Kafka, non-S3 delivery adapters, and infrastructure provisioning.

## Success measures

Every new collector can be implemented against the `Collector` abstraction and tested without AWS services; all baseline tests and static checks pass in CI.
