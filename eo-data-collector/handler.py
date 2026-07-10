"""AWS Lambda composition root; business logic stays in injectable components."""

from typing import Any, Mapping

from common.logging import configure_logging, get_logger
from config import load_settings


def lambda_handler(event: Mapping[str, Any], context: Any) -> dict[str, Any]:
    """Validate runtime setup and acknowledge the framework invocation.

    Collector registration and delivery adapters are intentionally not implemented.
    """
    settings = load_settings()
    configure_logging(settings.log_level)
    request_id = getattr(context, "aws_request_id", None)
    logger = get_logger(__name__, service=settings.service_name, request_id=request_id)
    logger.info("Framework invocation received")
    return {"statusCode": 200, "body": {"message": "Framework ready", "collectors": 0}}
