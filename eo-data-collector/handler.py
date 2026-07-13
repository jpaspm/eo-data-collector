"""Thin AWS Lambda adapter for the Enterprise Observability Orchestrator."""

from typing import Any, Mapping

from common.logging import configure_logging, get_logger
from config import load_settings
from orchestrator.context import ExecutionContext
from orchestrator.factory import build_lambda_orchestrator


def lambda_handler(event: Mapping[str, Any], lambda_context: Any) -> dict[str, Any]:
    """Load runtime settings, delegate execution, and return its summary."""
    settings = load_settings()
    configure_logging(settings.log_level)
    execution_context = ExecutionContext.from_lambda(lambda_context)
    logger = get_logger(__name__, service=settings.service_name, execution_id=execution_context.execution_id, request_id=execution_context.request_id)
    summary = build_lambda_orchestrator(settings, execution_context, logger).execute(event, execution_context)
    return {"statusCode": 200, "body": summary.to_dict()}
