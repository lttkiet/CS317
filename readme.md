# Fraud Detection Service

Self-hosted fraud scoring with an authenticated API, PostgreSQL storage, Kafka delivery, and Spark inference. Transactions are scored asynchronously on a single Docker host.

## Setup

Requires Docker Engine, Compose 2.24.4+, Python 3.10+, and about 8 GB available RAM.

```bash
make configure                 # Generate private credentials in .env
# Place approved feature data at data/bootstrap.csv.
docker compose up -d --build postgres kafka spark-master spark-worker init
docker compose run --rm training --project_id local --model_path /models \
  --input_csv /data/bootstrap.csv
make up
```

Bootstrap data requires `tx_datetime`, `tx_fraud`, and the features listed in [training/constants.py](training/constants.py). Validate model accuracy and capacity before live traffic. Without an active model, accepted transactions remain pending.

For isolated synthetic testing, use `make demo`; stop it with `docker compose -p fraud-demo down`. Synthetic results do not establish fraud accuracy. GCP configuration is maintained separately from this Docker deployment.

## API

Documentation: <http://localhost:8000/docs>. Send credentials in `X-API-Key`: use `API_KEY` for transactions and `LABEL_API_KEY` for labels and operations.

| Endpoint | Behavior |
| --- | --- |
| `POST /v1/transactions` | Durably accepts a transaction; returns `202`. |
| `GET /v1/transactions/{id}` | Returns `queued`, `processing`, or `scored`; unknown IDs return `404`. |
| `PUT /v1/transactions/{id}/label` | Records an immutable adjudicated label for a scored transaction. |
| `GET /v1/operations` | Reports pending requests, outbox age, stream activity, and rejections. |
| `GET /health/live` | Checks the process. |
| `GET /health/ready` | Checks ingestion storage; scoring readiness is separate. |

```bash
curl http://localhost:8000/v1/transactions \
  -H "X-API-Key: $API_KEY" -H 'Content-Type: application/json' \
  -d '{"TRANSACTION_ID":1001,"TX_DATETIME":"2026-01-01T10:00:00Z",
       "CUSTOMER_ID":42,"TERMINAL_ID":7,"TX_AMOUNT":75.25,
       "TX_TIME_SECONDS":86400,"TX_TIME_DAYS":1}'
```

Repeating an ID with the same normalized payload is safe; conflicting transactions or labels return `409`. Label payloads use `{"tx_fraud":1,"tx_fraud_scenario":1}`.

IDs must be nonnegative 64-bit integers, unique across the deployment. Amounts must be positive, finite, and at most 1 billion in one agreed currency. Timestamps require a timezone and normalize to UTC; future times beyond five minutes are rejected. Requests are limited to 16 KiB and reject unknown fields.

Use one fixed reference epoch for `TX_TIME_SECONDS` across training and upstream producers. `TX_TIME_DAYS` must equal `TX_TIME_SECONDS // 86400`. The API is single-tenant; its ingestion key can read every decision.

## Models

Customer features use 1, 7, and 30-day history, including the current event. Equal timestamps are ordered by transaction ID. Terminal risk uses labeled history ending seven days before the event and excludes labels received afterward. Definitions: [streaming/persistence.py](streaming/persistence.py).

Training uses chronological 60/20/20 training, validation, and test partitions, with at least 20 examples per class in each partition. Parameter selection uses temporal folds; threshold tuning uses validation. Set promotion floors with `--min_precision` and `--min_recall`; `--skip_cv` skips parameter search.

Models are immutable. `/models/active.json` identifies the artifact, feature order, version, and tuned threshold. Failed refreshes retain the current model. Predictions record their model version and remain unchanged on replay. Synthetic models require `ALLOW_SYNTHETIC_MODEL=true`.

## Operations

```bash
make health                    # Service status
make logs                      # Follow logs
make dashboard                 # Start Streamlit and Grafana
make training                  # Retrain from stored features and labels
make backup                    # PostgreSQL dump in backups/
make down                      # Stop while preserving volumes
```

Local interfaces: API `:8000`, Streamlit `:8501`, Grafana `:3000`. All bind to `127.0.0.1`; database, broker, and Spark ports remain internal. For remote access, configure TLS and request limits using [deploy/nginx.conf.example](deploy/nginx.conf.example), and protect operator interfaces with authentication. Application roles have restricted database access; dashboards are read-only. Keep credentials and backups private.

Monitor pending counts, oldest outbox age, rejections, and stream progress. Kafka delivery is at-least-once; database constraints preserve the first committed decision. Invalid events record their Kafka coordinates in `rejected_transactions`; investigate before the seven-day broker retention expires. Conflicting IDs stop scoring for reconciliation.

Startup applies checksummed migrations. Reconcile duplicate historical IDs before upgrading; do not edit applied migrations. Keep the Compose project name stable to retain its volumes. Migrate existing bind-mounted models and checkpoints explicitly.

## Recovery

`make backup` covers PostgreSQL only. For a coordinated backup, stop ingestion, relay, training, and streaming, then back up PostgreSQL, models, and checkpoints together. Keep encrypted off-host copies and test restoration in an isolated deployment.

Restore into an empty recovery database:

```bash
docker compose exec -T postgres pg_restore -U fraud -d fraud_detection \
  --no-owner --exit-on-error < backups/your-backup.dump
```

Restore matching models and checkpoints before resuming. With an empty broker, reset publication state for accepted but unscored outbox records to republish them. Verify counts and sample decisions. Retain IDs and outbox records for the required retry horizon.

Rollback a model by stopping training and atomically restoring a validated `active.json`. Rotate API keys in `.env` and recreate API/relay; database password changes also require updating the database roles.

## Verification

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
pytest -q
python scripts/smoke.py
```

Database tests require `TEST_DATABASE_URL` pointing to a disposable database named `test_*`; they recreate its schema. Spark checks run in the streaming image. The smoke test creates and removes an isolated Docker stack. Review dependency updates and benchmark representative traffic before release.
