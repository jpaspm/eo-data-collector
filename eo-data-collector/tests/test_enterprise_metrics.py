"""Unit tests for CloudWatch enterprise metric publication."""

from datetime import UTC, datetime, timedelta
from typing import Any, Mapping, Sequence

from metrics.enterprise import CloudWatchMetricsPublisher, MetricNames
from orchestrator.context import ExecutionContext, ExecutionStatus


class FakeCloudWatchClient:
    def __init__(self) -> None:
        self.calls: list[tuple[str, Sequence[Mapping[str, Any]]]] = []

    def put_metric_data(self, *, Namespace: str, MetricData: Sequence[Mapping[str, Any]]) -> Mapping[str, Any]:
        self.calls.append((Namespace, MetricData))
        return {}


def test_cloudwatch_publisher_maps_metrics_and_batches_data() -> None:
    start = datetime(2026, 7, 13, tzinfo=UTC)
    context = ExecutionContext("execution-1", "request-1", start, start + timedelta(minutes=1))
    context.record_metric(MetricNames.RECORDS_READ, 12)
    context.record_metric(MetricNames.RECORDS_UPLOADED, 10)
    context.record_metric(MetricNames.KAFKA_BROKERS, 3)
    context.record_metric(MetricNames.KAFKA_TOPICS, 2)
    context.record_metric(MetricNames.FAILED_TOPICS, 1)
    context.record_metric(MetricNames.RETRY_COUNT, 4)
    context.record_metric(MetricNames.BYTES_READ, 500)
    context.record_metric(MetricNames.BYTES_UPLOADED, 300)
    context.record_metric(MetricNames.COLLECTOR_RUNTIME, 1.25)
    context.record_metric(MetricNames.DQ_RUNTIME, 0.5)
    for index in range(11):
        context.record_metric(f"custom.metric.{index}", index)
    context.finish(ExecutionStatus.SUCCEEDED, start + timedelta(seconds=2))
    client = FakeCloudWatchClient()

    CloudWatchMetricsPublisher(client, "prod").publish(context)

    assert [len(call[1]) for call in client.calls] == [20, 5]
    metric_data = [datum for _, batch in client.calls for datum in batch]
    records_read = next(datum for datum in metric_data if datum["MetricName"] == "RecordsRead")
    bytes_uploaded = next(datum for datum in metric_data if datum["MetricName"] == "BytesUploaded")
    assert records_read["Value"] == 12.0
    assert bytes_uploaded["Unit"] == "Bytes"
    assert records_read["Dimensions"] == [{"Name": "Environment", "Value": "prod"}]
