"""AWS Lambda composition root; business logic stays in injectable components."""

import os
from typing import Any, Mapping

from common.logging import configure_logging, get_logger
from config import load_settings
from collectors.kafka import KafkaCollector
from delivery.s3_uploader import S3SampleUploader, UploadConfig


def _required_environment(name: str) -> str:
    """Read an explicitly required Lambda configuration value."""
    import os

    value = os.environ.get(name)
    if not value:
        raise ValueError(f"Missing required environment variable: {name}")
    return value


def _consumer_factory(config: Mapping[str, str]) -> Any:
    """Delay the optional native client import until the Lambda is invoked."""
    from confluent_kafka import Consumer

    return Consumer(dict(config))


def lambda_handler(event: Mapping[str, Any], context: Any) -> dict[str, Any]:
    """Collect the configured Kafka message sample and return it to the caller."""
    settings = load_settings()
    configure_logging(settings.log_level)
    request_id = getattr(context, "aws_request_id", None)
    if not isinstance(request_id, str) or not request_id:
        raise ValueError("Lambda context must provide aws_request_id")
    logger = get_logger(__name__, service=settings.service_name, request_id=request_id)
    try:
        import boto3

        collector = KafkaCollector(
            s3_client=boto3.client("s3"),
            secrets_client=boto3.client("secretsmanager"),
            consumer_factory=_consumer_factory,
            sources_bucket=_required_environment("KAFKA_SOURCES_BUCKET"),
            sources_key="sources.yaml",
            request_id=request_id,
            logger=logger,
        )
        result = collector.collect(event)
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
        summary = uploader.upload(result)
        return {
            "statusCode": 200,
            "body": {
                "collector": result.collector_name,
                "messages": [
                    {"value": item.value, "timestamp": item.timestamp.isoformat(), **dict(item.attributes)}
                    for item in result.observations
                ],
                "execution_summary": {
                    "total_records": summary.total_records,
                    "summary_key": summary.summary_key,
                },
            },
        }
    except Exception:
        logger.exception("Lambda Kafka collection invocation failed")
        raise
