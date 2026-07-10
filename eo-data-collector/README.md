# Enterprise Observability Data Collection Framework

A modular Python 3.12 framework for collecting and validating normalized observability data on AWS Lambda. It provides contracts and composition infrastructure only; it does not include Kafka, S3, Secrets Manager, collector integrations, or delivery implementations.

## Layout

- `common/`: exceptions and structured JSON logging
- `config/`: validated environment configuration
- `models/`: immutable domain contracts
- `collectors/`: abstract source-collector contract
- `dq/`: abstract data-quality contract
- `handler.py`: Lambda composition root
- `tests/`: unit-test skeletons

## Local development

```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pytest
ruff check .
mypy .
./build.sh
```

## Deploy

Set `LAMBDA_FUNCTION_NAME` to an existing Lambda function and run `./deploy.sh`. The function handler is `handler.lambda_handler`. The deployment script uploads the locally built zip directly to Lambda and does not implement an S3 integration.

See [the architecture](docs/ARCHITECTURE.md) and [coding standards](docs/CODING_STANDARDS.md).
