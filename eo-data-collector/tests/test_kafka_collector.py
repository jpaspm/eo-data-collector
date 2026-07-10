"""Unit tests for the Kafka collector with no AWS or broker dependencies."""

import io
import json
from pathlib import Path
from typing import Any, Mapping, Sequence

import pytest

from collectors.kafka import KafkaCollector, KafkaSourceConfig
from common.exceptions import ConfigurationError, ExternalServiceError
from common.retry import retry


class FakeS3Client:
    def __init__(self, document: str) -> None:
        self.document = document
        self.calls = 0

    def get_object(self, *, Bucket: str, Key: str) -> Mapping[str, Any]:
        self.calls += 1
        assert Bucket == "config-bucket"
        assert Key == "sources.yaml"
        return {"Body": io.BytesIO(self.document.encode())}


class FakeSecretsClient:
    def get_secret_value(self, *, SecretId: str) -> Mapping[str, Any]:
        assert SecretId == "kafka/tls"
        return {"SecretString": json.dumps({"ca_certificate": "CA", "certificate": "CERT", "private_key": "KEY"})}


class FakeMessage:
    def error(self) -> None:
        return None

    def value(self) -> bytes:
        return b'{"hello":"world"}'

    def key(self) -> bytes:
        return b"message-key"

    def topic(self) -> str:
        return "orders"

    def partition(self) -> int:
        return 2

    def offset(self) -> int:
        return 11

    def timestamp(self) -> tuple[int, int]:
        return (1, 1_700_000_000_000)


class FakeConsumer:
    def __init__(self) -> None:
        self.closed = False
        self.topics: list[str] = []
        self.messages: list[FakeMessage | None] = [FakeMessage(), None]

    def subscribe(self, topics: Sequence[str]) -> None:
        self.topics = list(topics)

    def poll(self, timeout: float | None = None) -> FakeMessage | None:
        assert timeout == 0.01
        return self.messages.pop(0) if self.messages else None

    def close(self) -> None:
        self.closed = True


def test_kafka_collector_returns_messages_and_removes_certificates() -> None:
    consumer = FakeConsumer()
    captured_config: dict[str, str] = {}
    request_id = "test-kafka-request"
    document = """kafka:
  brokers: [broker-a:9093, broker-b:9093]
  topics: [orders, invoices]
  sample_size: 2
  ssl_secret_id: kafka/tls
  poll_timeout_seconds: 0.01
  retry_attempts: 1
"""

    def consumer_factory(config: Mapping[str, str]) -> FakeConsumer:
        captured_config.update(config)
        return consumer

    result = KafkaCollector(
        FakeS3Client(document), FakeSecretsClient(), consumer_factory,
        "config-bucket", "sources.yaml", request_id,
    ).collect({})

    assert consumer.closed
    assert consumer.topics == ["orders", "invoices"]
    assert result.observations[0].value == '{"hello":"world"}'
    assert result.observations[0].attributes["offset"] == 11
    assert captured_config["bootstrap.servers"] == "broker-a:9093,broker-b:9093"
    assert not (Path("/tmp") / request_id).exists()


def test_kafka_config_requires_non_empty_brokers() -> None:
    with pytest.raises(ConfigurationError, match="brokers"):
        KafkaSourceConfig.from_mapping({"brokers": [], "topics": ["orders"], "ssl_secret_id": "tls"})


def test_retry_retries_transient_failure_without_sleeping() -> None:
    calls = 0

    def operation() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RuntimeError("transient")
        return "ok"

    assert retry(operation, attempts=2, sleep_fn=lambda _: None) == "ok"
    assert calls == 2


def test_retry_raises_framework_exception_after_exhaustion() -> None:
    with pytest.raises(ExternalServiceError):
        retry(lambda: (_ for _ in ()).throw(RuntimeError("unavailable")), attempts=2, sleep_fn=lambda _: None)
