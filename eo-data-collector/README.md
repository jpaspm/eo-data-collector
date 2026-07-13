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

## Collector plugins

The plugin framework dynamically discovers built-in and installed collector plugins. Each uses the lifecycle `initialize()`, `collect()`, `validate()`, and `upload()`. Built-in plugins are Kafka, Splunk, AppDynamics, and ServiceNow. Configure which run in [config/collectors.yaml](config/collectors.yaml); only enabled collectors are initialized. Each plugin receives its source adapter and uploader as dependencies, so integrations remain independently testable and credentials/client construction stays outside plugin code.

The Lambda reads `COLLECTOR_CONFIG_PATH` when set, otherwise it uses `config/collectors.yaml`. The default enables Kafka only. Enable an additional plugin only when its approved source adapter has been supplied to the application composition root.

## Enterprise Observability Orchestrator

The Lambda handler is intentionally thin: it loads runtime settings, creates an execution context, delegates to the orchestrator, and returns its execution summary. [The orchestrator](orchestrator/service.py) loads collector configuration, discovers enabled plugins, initializes and executes their lifecycle, runs DQ validation, generates JSON/CSV/HTML reports, records results, and performs graceful shutdown in a `finally` block.

Each invocation has a shared dataclass `ExecutionContext` containing distinct execution and request IDs, start/end time, elapsed duration, deadline, retry policy, current collector, metrics, warnings, failures, collected-record counts, and execution status. It is injected into collector services and updated by the orchestrator, then serialized into the returned execution summary. Before every lifecycle stage the orchestrator checks remaining Lambda time; a collector that cannot safely start is marked timed out, then remaining enabled collectors are skipped. Collection, validation, report rendering, and upload stages use bounded retries. See [the sequence diagrams](docs/SEQUENCE_DIAGRAMS.md).

## Enterprise metrics

The shared execution context captures execution time, records read/uploaded, Kafka broker/topic/failed-topic counts, retry count, bytes read/uploaded, collector runtime, and DQ runtime. At completion these metrics are published to the `EnterpriseObservability` CloudWatch namespace with an `Environment` dimension, and the full execution-summary JSON is returned by the Lambda handler. CloudWatch publishing is injected and non-fatal: a publication failure is recorded as a context warning.

See [the architecture](docs/ARCHITECTURE.md) and [coding standards](docs/CODING_STANDARDS.md).
