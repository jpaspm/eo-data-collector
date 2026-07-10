"""Unit tests for partitioned S3 sample delivery."""

import gzip
import json
from datetime import UTC, datetime
from typing import Any, Mapping

from delivery.s3_uploader import S3SampleUploader, UploadConfig
from models.observability import CollectionResult, Observation, ObservationType


class FakeS3Client:
    def __init__(self, fail_first_write: bool = False) -> None:
        self.fail_first_write = fail_first_write
        self.calls = 0
        self.objects: list[dict[str, Any]] = []

    def put_object(self, *, Bucket: str, Key: str, Body: bytes, ContentType: str, **kwargs: Any) -> Mapping[str, Any]:
        self.calls += 1
        if self.fail_first_write and self.calls == 1:
            raise RuntimeError("temporary S3 failure")
        self.objects.append({"bucket": Bucket, "key": Key, "body": Body, "content_type": ContentType, **kwargs})
        return {"ETag": "etag"}


def _result() -> CollectionResult:
    observation = Observation(
        observation_type=ObservationType.EVENT,
        name="kafka.message",
        timestamp=datetime(2026, 7, 10, 17, 0, tzinfo=UTC),
        value="payload",
        attributes={"topic": "orders", "partition": 0, "offset": 3, "key": "id-3"},
    )
    return CollectionResult("kafka", (observation,), datetime(2026, 7, 10, 17, 0, tzinfo=UTC))


def test_upload_writes_compressed_sample_metadata_and_summary() -> None:
    client = FakeS3Client()
    summary = S3SampleUploader(client, UploadConfig("sample-bucket", compression="gzip"), "request-123").upload(_result())

    assert summary.total_records == 1
    assert len(client.objects) == 3
    sample, metadata, execution_summary = client.objects
    assert sample["bucket"] == "sample-bucket"
    assert sample["key"].startswith("raw/kafka/prod/orders/")
    assert sample["key"].endswith("request-123-samples.jsonl.gz")
    assert sample["ContentEncoding"] == "gzip"
    assert json.loads(gzip.decompress(sample["body"]))["value"] == "payload"
    assert metadata["key"].endswith("request-123-metadata.json")
    assert "/_executions/" in execution_summary["key"]
    assert json.loads(execution_summary["body"])["total_records"] == 1


def test_upload_retries_transient_s3_failure() -> None:
    client = FakeS3Client(fail_first_write=True)
    S3SampleUploader(client, UploadConfig("sample-bucket", retry_attempts=2), "request-123").upload(_result())

    assert client.calls == 4  # failed sample write, retried sample, metadata, summary
    assert len(client.objects) == 3


def test_uncompressed_upload_has_no_content_encoding() -> None:
    client = FakeS3Client()
    S3SampleUploader(client, UploadConfig("sample-bucket", compression="none"), "request-123").upload(_result())

    assert client.objects[0]["key"].endswith(".jsonl")
    assert "ContentEncoding" not in client.objects[0]
