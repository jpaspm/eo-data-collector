# Enterprise Observability Data Collection Framework

A modular Python 3.12 framework for collecting, validating, and delivering normalized observability data on AWS Lambda. It includes a TLS-enabled Kafka collector whose configuration is read from S3, whose client certificates are retrieved from Secrets Manager, and whose samples are delivered to partitioned S3 paths.

## Layout

- `common/`: exceptions and structured JSON logging
- `config/`: validated environment configuration
- `models/`: immutable domain contracts
- `collectors/`: abstract source-collector contract
- `dq/`: configuration-driven validation engine, rules, and report renderers
- `handler.py`: Lambda composition root
- `tests/`: unit-test skeletons

## Local development

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt
pytest
ruff check .
mypy .
./build.sh
```

## Deploy

Set `LAMBDA_FUNCTION_NAME` to an existing Lambda function and run `./deploy.sh`. The function handler is `handler.lambda_handler`; the deployment script uploads the locally built zip directly to Lambda.

## Kafka collector configuration

Set `KAFKA_SOURCES_BUCKET` on the Lambda. The collector reads `sources.yaml` from that bucket on every invocation. Its required shape is:

```yaml
kafka:
  brokers: ["broker-a.example:9093", "broker-b.example:9093"]
  topics: ["application-events", "audit-events"]
  sample_size: 100
  ssl_secret_id: "production/kafka/tls"
  consumer_group_id: "observability-sampler"
  poll_timeout_seconds: 1.0
  retry_attempts: 3
```

The named Secrets Manager secret must be a JSON `SecretString` containing `ca_certificate`, `certificate`, and `private_key`. Each invocation writes these files with restrictive permissions to `/tmp/<aws_request_id>/` and removes the directory after collection. Returned Lambda messages include value, topic, partition, offset, key, and timestamp.

## S3 sample delivery

Set `S3_SAMPLE_BUCKET` on the Lambda. Set `S3_COMPRESSION` to `gzip` (default) or `none`. For each topic, samples are stored as JSONL under `raw/kafka/prod/<topic>/yyyy/MM/dd/HH/`; gzip samples use `.jsonl.gz` and `Content-Encoding: gzip`. A metadata JSON object is written alongside each sample. The execution summary is written under `raw/kafka/prod/_executions/yyyy/MM/dd/HH/`.

Grant the execution role `s3:GetObject` for `sources.yaml`, `s3:PutObject` for the sample bucket prefixes, and `secretsmanager:GetSecretValue` for the named certificate secret.

## Data quality engine

Rules are YAML files under `dq/rules/`; [default.yaml](dq/rules/default.yaml) is a ready-to-use Kafka baseline. Create an engine with `DQEngine.from_yaml_file(...)`, call `validate(observations)`, and use `create_report` with `render_json`, `render_csv`, or `render_html` to generate reports. Supported rule types are `completeness`, `consistency`, `required_fields`, `regex`, and `datatype`.

Fields may refer to `name`, `observation_type`, `timestamp`, `value`, or nested attributes such as `attributes.topic`. Consistency rules compare a field with either `allowed_values` or another `equals_field`; datatype values are `string`, `integer`, `number`, `boolean`, `datetime`, `object`, and `array`.

See [the architecture](docs/ARCHITECTURE.md) and [coding standards](docs/CODING_STANDARDS.md).
