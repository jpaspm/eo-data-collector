"""AWS Lambda composition root; business logic stays in injectable components."""

import os
from typing import Any, Mapping

from common.logging import configure_logging, get_logger
from config import load_collector_configs, load_settings
from collectors.kafka import KafkaCollector
from collectors.plugin import CollectorServices
from collectors.registry import CollectorFramework, CollectorRegistry
from delivery.s3_uploader import S3SampleUploader, UploadConfig


def _required_environment(name: str) -> str:
    """Read an explicitly required Lambda configuration value."""
    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _consumer_factory(config: Mapping[str, str]) -> Any:
    """Delay the optional native client import until the Lambda is invoked."""
    from confluent_kafka import Consumer

    return Consumer(dict(config))


def lambda_handler(event: Mapping[str, Any], context: Any) -> dict[str, Any]:
    """Run the enabled dynamically discovered collector plugins."""
    settings = load_settings()
    configure_logging(settings.log_level)
    request_id = getattr(context, "aws_request_id", None)
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("Lambda context must provide aws_request_id")
    logger = get_logger(__name__, service=settings.service_name, request_id=request_id)
    try:
        import boto3

        configuration_path = os.environ.get("COLLECTOR_CONFIG_PATH", "config/collectors.yaml")
        configurations = load_collector_configs(configuration_path)
        source_adapters: dict[str, Any] = {}
        if any(config.name == "kafka" and config.enabled for config in configurations):
            source_adapters["kafka"] = KafkaCollector(
                s3_client=boto3.client("s3"),
                secrets_client=boto3.client("secretsmanager"),
                consumer_factory=_consumer_factory,
                sources_bucket=_required_environment("KAFKA_SOURCES_BUCKET"),
                sources_key="sources.yaml",
                request_id=request_id,
                logger=logger,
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
                execution_id=request_id,
                logger=logger,
            )
        framework = CollectorFramework(
            CollectorRegistry.discover(),
            configurations,
            CollectorServices(source_adapters=source_adapters, uploader=uploader),
        )
        executions = framework.run_enabled(event)
        messages = [
            {"collector": execution.collector_name, "value": item.value, "timestamp": item.timestamp.isoformat(), **dict(item.attributes)}
            for execution in executions for item in execution.collection.observations
        ]
        summaries = [
            {"collector": execution.collector_name, "total_records": getattr(execution.upload_result, "total_records", 0), "summary_key": getattr(execution.upload_result, "summary_key", None), "dq_passed": execution.dq_report.passed}
            for execution in executions
        ]
        return {
            "statusCode": 200,
            "body": {
                "messages": messages,
                "execution_summaries": summaries,
            },
        }
    except Exception:
        logger.exception("Lambda collector plugin invocation failed")
        raise
