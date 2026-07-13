"""AWS Lambda composition factory; cloud dependencies are created only here."""

import os
from collections.abc import Mapping, Sequence
from typing import Any

from common.logging import ContextLoggerAdapter
from config import Settings, load_collector_configs
from collectors.kafka import KafkaCollector
from collectors.plugin import CollectorPluginConfig, CollectorServices
from delivery.s3_uploader import S3SampleUploader, UploadConfig
from metrics.enterprise import CloudWatchMetricsPublisher
from orchestrator.context import ExecutionContext
from orchestrator.service import EnterpriseObservabilityOrchestrator


def build_lambda_orchestrator(settings: Settings, context: ExecutionContext, logger: ContextLoggerAdapter) -> EnterpriseObservabilityOrchestrator:
    """Compose AWS-backed adapters without placing business logic in the handler."""
    configuration_path = os.environ.get("COLLECTOR_CONFIG_PATH", "config/collectors.yaml")

    def configuration_loader() -> tuple[CollectorPluginConfig, ...]:
        return load_collector_configs(configuration_path)

    def services_factory(configurations: Sequence[CollectorPluginConfig], execution: ExecutionContext) -> CollectorServices:
        import boto3

        source_adapters: dict[str, Any] = {}
        if any(config.name == "kafka" and config.enabled for config in configurations):
            source_adapters["kafka"] = KafkaCollector(
                s3_client=boto3.client("s3"),
                secrets_client=boto3.client("secretsmanager"),
                consumer_factory=_consumer_factory,
                sources_bucket=_required_environment("KAFKA_SOURCES_BUCKET"),
                sources_key="sources.yaml",
                request_id=execution.request_id,
                logger=logger,
                execution_context=execution,
            )
        uploader = None
        if any(config.enabled for config in configurations):
            uploader = S3SampleUploader(
                client=boto3.client("s3"),
                config=UploadConfig(
                    bucket=_required_environment("S3_SAMPLE_BUCKET"),
                    environment="prod",
                    compression=os.environ.get("S3_COMPRESSION", "gzip"),
                ),
                execution_id=execution.execution_id,
                logger=logger,
                execution_context=execution,
            )
        return CollectorServices(source_adapters=source_adapters, uploader=uploader, execution_context=execution)

    import boto3

    return EnterpriseObservabilityOrchestrator(
        configuration_loader,
        services_factory=services_factory,
        logger=logger,
        metrics_publisher=CloudWatchMetricsPublisher(boto3.client("cloudwatch"), settings.environment),
    )


def _required_environment(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _consumer_factory(config: Mapping[str, str]) -> Any:
    from confluent_kafka import Consumer

    return Consumer(dict(config))
