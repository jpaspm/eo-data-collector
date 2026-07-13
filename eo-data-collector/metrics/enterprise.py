"""CloudWatch metric publication from the shared execution context."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from orchestrator.context import ExecutionContext


class MetricNames:
    """Stable metric keys shared by collectors, delivery adapters, and orchestration."""

    EXECUTION_TIME = "execution.elapsed_seconds"
    RECORDS_READ = "records.read"
    RECORDS_UPLOADED = "records.uploaded"
    KAFKA_BROKERS = "kafka.brokers"
    KAFKA_TOPICS = "kafka.topics"
    FAILED_TOPICS = "kafka.failed_topics"
    RETRY_COUNT = "retries.count"
    BYTES_READ = "bytes.read"
    BYTES_UPLOADED = "bytes.uploaded"
    COLLECTOR_RUNTIME = "collector.runtime_seconds"
    DQ_RUNTIME = "dq.runtime_seconds"


class CloudWatchClient(Protocol):
    """Minimal CloudWatch interface, designed for unit-test fakes."""

    def put_metric_data(self, *, Namespace: str, MetricData: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]: ...


@dataclass(frozen=True, slots=True)
class CloudWatchMetricsPublisher:
    """Publish execution metrics in CloudWatch-sized batches of at most 20."""

    client: CloudWatchClient
    environment: str
    namespace: str = "EnterpriseObservability"

    def publish(self, context: ExecutionContext) -> None:
        """Publish all numeric shared-context metrics with low-cardinality dimensions."""
        metric_data = [self._datum(name, value, context.ended_at or context.started_at) for name, value in context.metrics.items()]
        for index in range(0, len(metric_data), 20):
            self.client.put_metric_data(Namespace=self.namespace, MetricData=metric_data[index:index + 20])

    def _datum(self, name: str, value: float, timestamp: datetime) -> Mapping[str, Any]:
        return {
            "MetricName": _cloudwatch_name(name),
            "Value": value,
            "Unit": _unit(name),
            "Timestamp": timestamp,
            "Dimensions": [{"Name": "Environment", "Value": self.environment}],
        }


def _cloudwatch_name(name: str) -> str:
    mapping = {
        MetricNames.EXECUTION_TIME: "ExecutionTime",
        MetricNames.RECORDS_READ: "RecordsRead",
        MetricNames.RECORDS_UPLOADED: "RecordsUploaded",
        MetricNames.KAFKA_BROKERS: "KafkaBrokers",
        MetricNames.KAFKA_TOPICS: "KafkaTopics",
        MetricNames.FAILED_TOPICS: "FailedTopics",
        MetricNames.RETRY_COUNT: "RetryCount",
        MetricNames.BYTES_READ: "BytesRead",
        MetricNames.BYTES_UPLOADED: "BytesUploaded",
        MetricNames.COLLECTOR_RUNTIME: "CollectorRuntime",
        MetricNames.DQ_RUNTIME: "DQRuntime",
    }
    return mapping.get(name, "Enterprise." + name.replace(".", "_"))


def _unit(name: str) -> str:
    if "bytes" in name:
        return "Bytes"
    if "time" in name or "runtime" in name or "elapsed" in name:
        return "Seconds"
    return "Count"
