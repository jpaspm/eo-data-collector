"""Kafka collector backed by S3 configuration and Secrets Manager TLS material."""

import json
import os
import shutil
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

import yaml

from collectors.base import Collector
from common.exceptions import CollectionError, ConfigurationError, ExternalServiceError
from common.logging import ContextLoggerAdapter, get_logger
from common.retry import retry
from models.observability import CollectionResult, Observation, ObservationType

if TYPE_CHECKING:
    from orchestrator.context import ExecutionContext
    from metrics.enterprise import MetricNames


class S3Client(Protocol):
    """Minimal S3 client surface required by this adapter."""

    def get_object(self, *, Bucket: str, Key: str) -> Mapping[str, Any]: ...


class SecretsManagerClient(Protocol):
    """Minimal Secrets Manager client surface required by this adapter."""

    def get_secret_value(self, *, SecretId: str) -> Mapping[str, Any]: ...


class KafkaMessage(Protocol):
    """Subset of confluent-kafka Message required by the collector."""

    def error(self) -> Any | None: ...
    def value(self) -> bytes | None: ...
    def key(self) -> bytes | None: ...
    def topic(self) -> str: ...
    def partition(self) -> int: ...
    def offset(self) -> int: ...
    def timestamp(self) -> tuple[int, int]: ...


class KafkaConsumer(Protocol):
    """Subset of confluent-kafka Consumer required by the collector."""

    def subscribe(self, topics: Sequence[str]) -> None: ...
    def poll(self, timeout: float | None = None) -> KafkaMessage | None: ...
    def close(self) -> None: ...


@dataclass(frozen=True, slots=True)
class KafkaSourceConfig:
    """Validated Kafka settings read from the S3 source document."""

    brokers: tuple[str, ...]
    topics: tuple[str, ...]
    sample_size: int
    ssl_secret_id: str
    consumer_group_id: str = "enterprise-observability-collector"
    poll_timeout_seconds: float = 1.0
    retry_attempts: int = 3

    @classmethod
    def from_mapping(cls, document: Mapping[str, Any]) -> "KafkaSourceConfig":
        """Parse the `kafka` section of sources.yaml and enforce safe limits."""
        raw = document.get("kafka", document)
        if not isinstance(raw, Mapping):
            raise ConfigurationError("sources.yaml kafka configuration must be a mapping")
        brokers = _required_strings(raw, "brokers")
        topics = _required_strings(raw, "topics")
        secret_id = _required_string(raw, "ssl_secret_id")
        try:
            sample_size = int(raw.get("sample_size", 100))
            retries = int(raw.get("retry_attempts", 3))
            timeout = float(raw.get("poll_timeout_seconds", 1.0))
        except (TypeError, ValueError) as exc:
            raise ConfigurationError("Kafka numerical settings must be valid numbers") from exc
        if not 1 <= sample_size <= 10_000 or not 1 <= retries <= 10 or timeout <= 0:
            raise ConfigurationError("Kafka sample_size, retry_attempts, or poll_timeout_seconds is invalid")
        return cls(brokers, topics, sample_size, secret_id, str(raw.get("consumer_group_id", cls.consumer_group_id)), timeout, retries)


def _required_strings(source: Mapping[str, Any], key: str) -> tuple[str, ...]:
    value = source.get(key)
    if not isinstance(value, list) or not value or not all(isinstance(item, str) and item.strip() for item in value):
        raise ConfigurationError(f"Kafka {key} must be a non-empty list of strings")
    return tuple(value)


def _required_string(source: Mapping[str, Any], key: str) -> str:
    value = source.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ConfigurationError(f"Kafka {key} is required")
    return value


class KafkaCollector(Collector):
    """Consume a bounded sample of TLS-enabled Kafka messages.

    Clients and consumer construction are injected so unit tests never need AWS or
    a Kafka broker. TLS files are removed after each invocation.
    """

    def __init__(
        self,
        s3_client: S3Client,
        secrets_client: SecretsManagerClient,
        consumer_factory: Callable[[Mapping[str, str]], KafkaConsumer],
        sources_bucket: str,
        sources_key: str,
        request_id: str,
        logger: ContextLoggerAdapter | None = None,
        execution_context: "ExecutionContext | None" = None,
    ) -> None:
        self._s3_client = s3_client
        self._secrets_client = secrets_client
        self._consumer_factory = consumer_factory
        self._sources_bucket = sources_bucket
        self._sources_key = sources_key
        self._request_id = request_id
        self._logger = logger or get_logger(__name__, collector=self.name, request_id=request_id)
        self._execution_context = execution_context

    @property
    def name(self) -> str:
        return "kafka"

    def collect(self, event: Mapping[str, Any]) -> CollectionResult:
        """Read configuration and return up to its configured message sample size."""
        del event  # Invocation payload is intentionally not trusted for source configuration.
        config = self._load_config()
        self._record_kafka_configuration_metrics(config)
        certificate_dir = self._certificate_dir()
        consumer: KafkaConsumer | None = None
        try:
            certificate_paths = self._write_certificates(config.ssl_secret_id, certificate_dir, config.retry_attempts)
            consumer = retry(
                self._consumer_factory,
                self._consumer_config(config, certificate_paths),
                attempts=config.retry_attempts,
                on_retry=self._record_retry,
            )
            consumer.subscribe(config.topics)
            observations = self._poll_messages(consumer, config)
            self._record_collection_metrics(observations)
            self._logger.info("Kafka collection completed", extra={"context": {"message_count": len(observations), "topics": list(config.topics)}})
            return CollectionResult(self.name, tuple(observations), datetime.now(UTC))
        except (ConfigurationError, ExternalServiceError):
            raise
        except Exception as exc:
            self._logger.exception("Kafka collection failed")
            raise CollectionError("Kafka collection failed") from exc
        finally:
            try:
                if consumer is not None:
                    consumer.close()
            except Exception:
                self._logger.exception("Kafka consumer close failed")
            finally:
                shutil.rmtree(certificate_dir, ignore_errors=True)

    def _load_config(self) -> KafkaSourceConfig:
        def get_document() -> Mapping[str, Any]:
            response = self._s3_client.get_object(Bucket=self._sources_bucket, Key=self._sources_key)
            body = response.get("Body")
            if body is None or not hasattr(body, "read"):
                raise ConfigurationError("S3 sources.yaml response has no readable Body")
            content = body.read()
            text = content.decode("utf-8") if isinstance(content, bytes) else str(content)
            parsed = yaml.safe_load(text)
            if not isinstance(parsed, Mapping):
                raise ConfigurationError("sources.yaml must contain a mapping")
            return parsed

        document = retry(get_document, attempts=3, on_retry=self._record_retry)
        return KafkaSourceConfig.from_mapping(document)

    def _certificate_dir(self) -> Path:
        safe_id = "".join(character for character in self._request_id if character.isalnum() or character in "-_")
        if not safe_id:
            raise ConfigurationError("A valid aws_request_id is required for Kafka TLS files")
        path = Path("/tmp") / safe_id
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        os.chmod(path, 0o700)
        return path

    def _write_certificates(self, secret_id: str, directory: Path, attempts: int) -> Mapping[str, Path]:
        response = retry(self._secrets_client.get_secret_value, SecretId=secret_id, attempts=attempts, on_retry=self._record_retry)
        secret_string = response.get("SecretString")
        if not isinstance(secret_string, str):
            raise ConfigurationError("Kafka TLS secret must use SecretString JSON")
        try:
            secret = json.loads(secret_string)
        except json.JSONDecodeError as exc:
            raise ConfigurationError("Kafka TLS secret must be valid JSON") from exc
        if not isinstance(secret, Mapping):
            raise ConfigurationError("Kafka TLS secret must be a JSON object")
        values = {"ca.pem": secret.get("ca_certificate"), "client.pem": secret.get("certificate"), "client.key": secret.get("private_key")}
        if not all(isinstance(value, str) and value for value in values.values()):
            raise ConfigurationError("Kafka TLS secret requires ca_certificate, certificate, and private_key")
        paths: dict[str, Path] = {}
        for filename, value in values.items():
            path = directory / filename
            _write_private_file(path, value)
            paths[filename] = path
        return paths

    @staticmethod
    def _consumer_config(config: KafkaSourceConfig, certificates: Mapping[str, Path]) -> Mapping[str, str]:
        return {
            "bootstrap.servers": ",".join(config.brokers),
            "group.id": config.consumer_group_id,
            "auto.offset.reset": "latest",
            "enable.auto.commit": "false",
            "security.protocol": "SSL",
            "ssl.ca.location": str(certificates["ca.pem"]),
            "ssl.certificate.location": str(certificates["client.pem"]),
            "ssl.key.location": str(certificates["client.key"]),
        }

    def _poll_messages(self, consumer: KafkaConsumer, config: KafkaSourceConfig) -> list[Observation]:
        observations: list[Observation] = []
        empty_polls = 0
        while len(observations) < config.sample_size and empty_polls < config.retry_attempts:
            message = retry(consumer.poll, config.poll_timeout_seconds, attempts=config.retry_attempts, on_retry=self._record_retry)
            if message is None:
                empty_polls += 1
                continue
            if message.error() is not None:
                self._record_failed_topic(message.topic())
                raise CollectionError(f"Kafka message error: {message.error()}")
            observations.append(self._to_observation(message))
        return observations

    @staticmethod
    def _to_observation(message: KafkaMessage) -> Observation:
        _, timestamp_ms = message.timestamp()
        timestamp = datetime.fromtimestamp(timestamp_ms / 1000, tz=UTC) if timestamp_ms >= 0 else datetime.now(UTC)
        value = message.value()
        key = message.key()
        return Observation(
            observation_type=ObservationType.EVENT,
            name="kafka.message",
            timestamp=timestamp,
            value=value.decode("utf-8", errors="replace") if value is not None else None,
            attributes={
                "topic": message.topic(), "partition": message.partition(), "offset": message.offset(),
                "key": key.decode("utf-8", errors="replace") if key else None,
                "payload_size_bytes": len(value) if value is not None else 0,
            },
        )

    def _record_kafka_configuration_metrics(self, config: KafkaSourceConfig) -> None:
        if self._execution_context is None:
            return
        from metrics.enterprise import MetricNames

        self._execution_context.record_metric(MetricNames.KAFKA_BROKERS, len(config.brokers))
        self._execution_context.record_metric(MetricNames.KAFKA_TOPICS, len(config.topics))

    def _record_collection_metrics(self, observations: Sequence[Observation]) -> None:
        if self._execution_context is None:
            return
        from metrics.enterprise import MetricNames

        self._execution_context.increment_metric(MetricNames.BYTES_READ, sum(int(item.attributes.get("payload_size_bytes", 0)) for item in observations))

    def _record_failed_topic(self, topic: str) -> None:
        if self._execution_context is None:
            return
        from metrics.enterprise import MetricNames

        self._execution_context.increment_metric(MetricNames.FAILED_TOPICS)
        self._execution_context.add_warning(f"Kafka message error for topic {topic}", self.name)

    def _record_retry(self, _attempt: int, _error: Exception) -> None:
        if self._execution_context is None:
            return
        from metrics.enterprise import MetricNames

        self._execution_context.increment_metric(MetricNames.RETRY_COUNT)


def _write_private_file(path: Path, content: str) -> None:
    """Write TLS material without a permissive creation window or symlink following."""
    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC
    if hasattr(os, "O_NOFOLLOW"):
        flags |= os.O_NOFOLLOW
    descriptor = os.open(path, flags, 0o600)
    os.fchmod(descriptor, 0o600)
    with os.fdopen(descriptor, "w", encoding="utf-8") as certificate_file:
        certificate_file.write(content)
