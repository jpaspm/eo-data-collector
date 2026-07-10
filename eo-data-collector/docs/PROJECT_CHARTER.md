# Project Charter

## Purpose

Provide a maintainable foundation for enterprise teams to develop observability data collectors that run on AWS Lambda.

## Objectives

- Establish stable, transport-agnostic observation contracts.
- Make extensions independently testable through dependency boundaries.
- Provide operationally useful JSON logs and validated configuration.

## In scope

Framework contracts, runtime configuration, logging, package build/deploy scripts, and unit-test scaffolding.

## Out of scope

Kafka, S3, Secrets Manager, concrete source connectors, storage/delivery adapters, and infrastructure provisioning.

## Success measures

Every new collector can be implemented against the `Collector` abstraction and tested without AWS services; all baseline tests and static checks pass in CI.
