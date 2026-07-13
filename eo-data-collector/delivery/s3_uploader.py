"""Reliable, partitioned S3 delivery for Kafka samples."""

import gzip
import json
import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

from common.exceptions import ConfigurationError
from common.logging import ContextLoggerAdapter, get_logger
from common.retry import retry
from models.observability import CollectionResult, Observation

if TYPE_CHECKING:
    from orchestrator.context import ExecutionContext

_SAFE_PATH_COMPONENT = re.compile(r"^[A-Za-z0-9._-]+$")


class S3PutClient(Protocol):
    """Minimal S3 interface required for output delivery."""

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str, **kwargs: Any) -> Mapping[str, Any]: ...


@dataclass(frozen=True, slots=True)
class UploadConfig:
    """Output location and transport settings for a single execution."""

    bucket: str
    environment: str = "prod"
    compression: str = "gzip"
    retry_attempts: int = 3

    def __post_init__(self) -> None:
        if not self.bucket.strip() or not _SAFE_PATH_COMPONENT.fullmatch(self.environment):
            raise ConfigurationError("S3 bucket and environment must be valid")
        if self.compression not in {"gzip", "none"}:
            raise ConfigurationError("S3 compression must be gzip or none")
        if not 1 <= self.retry_attempts <= 10:
            raise ConfigurationError("S3 retry_attempts must be between 1 and 10")


@dataclass(frozen=True, slots=True)
class TopicUpload:
    """Artifacts written for a topic during an execution."""

    topic: str
    record_count: int
    sample_key: str
    metadata_key: str


@dataclass(frozen=True, slots=True)
class ExecutionSummary:
    """Execution-level output record that is also persisted to S3."""

    execution_id: str
    collector_name: str
    environment: str
    started_at: str
    completed_at: str
    total_records: int
    topic_uploads: tuple[TopicUpload, ...]
    summary_key: str


class S3SampleUploader:
    """Write topic-partitioned Kafka samples, metadata, and an execution summary."""

    def __init__(
        self,
        client: S3PutClient,
        config: UploadConfig,
        execution_id: str,
        logger: ContextLoggerAdapter | None = None,
        execution_context: "ExecutionContext | None" = None,
    ) -> None:
        if not _SAFE_PATH_COMPONENT.fullmatch(execution_id):
            raise ConfigurationError("execution_id contains unsafe S3 key characters")
        self._client = client
        self._config = config
        self._execution_id = execution_id
        self._logger = logger or get_logger(__name__, execution_id=execution_id, delivery="s3")
        self._execution_context = execution_context

    def upload(self, result: CollectionResult) -> ExecutionSummary:
        """Upload all samples and associated records; return the persisted summary."""
        grouped = self._group_by_topic(result.observations)
        completed_at = datetime.now(UTC)
        uploads = tuple(self._upload_topic(topic, observations, result, completed_at) for topic, observations in grouped.items())
        summary_key = self._summary_key(completed_at)
        summary = ExecutionSummary(
            execution_id=self._execution_id,
            collector_name=result.collector_name,
            environment=self._config.environment,
            started_at=result.collected_at.isoformat(),
            completed_at=completed_at.isoformat(),
            total_records=len(result.observations),
            topic_uploads=uploads,
            summary_key=summary_key,
        )
        self._put_json(summary_key, _summary_payload(summary))
        if self._execution_context is not None:
            from metrics.enterprise import MetricNames

            self._execution_context.increment_metric(MetricNames.RECORDS_UPLOADED, summary.total_records)
        self._logger.info("Kafka samples uploaded", extra={"context": {"total_records": summary.total_records, "topic_count": len(uploads), "summary_key": summary_key}})
        return summary

    def _upload_topic(
        self, topic: str, observations: Sequence[Observation], result: CollectionResult, execution_time: datetime,
    ) -> TopicUpload:
        prefix = self._topic_prefix(topic, execution_time)
        sample_key = f"{prefix}/{self._execution_id}-samples.jsonl" + (".gz" if self._config.compression == "gzip" else "")
        payload = self._serialize_observations(observations)
        self._put_sample(sample_key, payload)
        metadata_key = f"{prefix}/{self._execution_id}-metadata.json"
        self._put_json(metadata_key, {
            "execution_id": self._execution_id,
            "collector_name": result.collector_name,
            "environment": self._config.environment,
            "topic": topic,
            "record_count": len(observations),
            "sample_key": sample_key,
            "compression": self._config.compression,
            "collected_at": result.collected_at.isoformat(),
            "uploaded_at": execution_time.isoformat(),
        })
        return TopicUpload(topic, len(observations), sample_key, metadata_key)

    def _put_sample(self, key: str, payload: bytes) -> None:
        kwargs: dict[str, Any] = {}
        if self._config.compression == "gzip":
            kwargs["ContentEncoding"] = "gzip"
        self._put(key, payload, "application/x-ndjson", **kwargs)

    def _put_json(self, key: str, payload: Mapping[str, Any]) -> None:
        self._put(key, json.dumps(payload, separators=(",", ":"), default=str).encode("utf-8"), "application/json")

    def _put(self, key: str, body: bytes, content_type: str, **kwargs: Any) -> None:
        retry(
            self._client.put_object,
            Bucket=self._config.bucket,
            Key=key,
            Body=body,
            ContentType=content_type,
            attempts=self._config.retry_attempts,
            on_retry=self._record_retry,
            **kwargs,
        )
        if self._execution_context is not None:
            from metrics.enterprise import MetricNames

            self._execution_context.increment_metric(MetricNames.BYTES_UPLOADED, len(body))

    def _record_retry(self, _attempt: int, _error: Exception) -> None:
        if self._execution_context is None:
            return
        from metrics.enterprise import MetricNames

        self._execution_context.increment_metric(MetricNames.RETRY_COUNT)

    def _serialize_observations(self, observations: Sequence[Observation]) -> bytes:
        lines = [json.dumps(_observation_payload(item), separators=(",", ":"), default=str) for item in observations]
        raw = ("\n".join(lines) + "\n").encode("utf-8") if lines else b""
        return gzip.compress(raw) if self._config.compression == "gzip" else raw

    @staticmethod
    def _group_by_topic(observations: Sequence[Observation]) -> Mapping[str, list[Observation]]:
        grouped: dict[str, list[Observation]] = defaultdict(list)
        for observation in observations:
            topic = observation.attributes.get("topic")
            if not isinstance(topic, str) or not _SAFE_PATH_COMPONENT.fullmatch(topic):
                raise ConfigurationError("Every Kafka observation must have a safe topic attribute")
            grouped[topic].append(observation)
        return grouped

    def _topic_prefix(self, topic: str, execution_time: datetime) -> str:
        return f"raw/kafka/{self._config.environment}/{topic}/{execution_time:%Y/%m/%d/%H}"

    def _summary_key(self, execution_time: datetime) -> str:
        return f"raw/kafka/{self._config.environment}/_executions/{execution_time:%Y/%m/%d/%H}/{self._execution_id}-summary.json"


def _observation_payload(observation: Observation) -> Mapping[str, Any]:
    return {
        "name": observation.name,
        "observation_type": observation.observation_type,
        "timestamp": observation.timestamp.isoformat(),
        "value": observation.value,
        "attributes": dict(observation.attributes),
    }


def _summary_payload(summary: ExecutionSummary) -> Mapping[str, Any]:
    payload = asdict(summary)
    payload["topic_uploads"] = [asdict(item) for item in summary.topic_uploads]
    return payload
