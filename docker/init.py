#!/usr/bin/env python3
"""Init container — creates the Kafka topic and migrates PostgreSQL.

Runs once at startup before any application service.
"""

import os
import sys
import time
import psycopg2
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from migrate import migrate
from psycopg2 import sql

KAFKA_BOOTSTRAP = os.environ["KAFKA_BOOTSTRAP"]
KAFKA_RETENTION_MS = os.environ.get("KAFKA_RETENTION_MS", "604800000")
POSTGRES_HOST = os.environ["POSTGRES_HOST"]
POSTGRES_DB = os.environ["POSTGRES_DB"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]

EXPECTED_PARTITIONS = 10


def wait_for_kafka(bootstrap: str, timeout: int = 60):
    print(f"[init] Waiting for Kafka at {bootstrap}...")
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            admin = KafkaAdminClient(
                bootstrap_servers=bootstrap, request_timeout_ms=5000
            )
            admin.list_topics()
            admin.close()
            print("[init] Kafka is ready")
            return
        except Exception:
            time.sleep(2)
    print("[init] ERROR: Kafka not ready within timeout")
    sys.exit(1)


def create_kafka_topic(bootstrap: str, topic: str, partitions: int = 10, rf: int = 1):
    print(f"[init] Creating Kafka topic: {topic}")
    admin = KafkaAdminClient(bootstrap_servers=bootstrap)
    try:
        new_topics = [
            NewTopic(
                name=topic,
                num_partitions=partitions,
                replication_factor=rf,
                topic_configs={
                    "retention.ms": KAFKA_RETENTION_MS,
                    "cleanup.policy": "delete",
                    "min.insync.replicas": "1",
                },
            )
        ]
        admin.create_topics(new_topics)
        print(f"[init] Topic '{topic}' created ({partitions} partitions)")
    except TopicAlreadyExistsError:
        existing = admin.describe_topics([topic])
        actual = len(existing[0]["partitions"])
        if actual != EXPECTED_PARTITIONS:
            print(
                f"[init] WARNING: Topic '{topic}' has {actual} partitions, expected {EXPECTED_PARTITIONS}"
            )
        else:
            print(f"[init] Topic '{topic}' already exists with {actual} partitions")
    finally:
        admin.close()


def init_postgres():
    print("[init] Initializing PostgreSQL schema...")
    conn = psycopg2.connect(
        host=POSTGRES_HOST,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )
    try:
        migrate(conn, "/app/migrations")
        with conn, conn.cursor() as cur:
            roles = {
                "fraud_reader": "DASHBOARD_DB_PASSWORD",
                "fraud_api": "API_DB_PASSWORD",
                "fraud_worker": "WORKER_DB_PASSWORD",
            }
            for role, secret in roles.items():
                cur.execute("SELECT 1 FROM pg_roles WHERE rolname=%s", (role,))
                if not cur.fetchone():
                    cur.execute(
                        sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(role))
                    )
                cur.execute(
                    sql.SQL("ALTER ROLE {} PASSWORD {}").format(
                        sql.Identifier(role), sql.Literal(os.environ[secret])
                    )
                )
                cur.execute(
                    sql.SQL("GRANT CONNECT ON DATABASE fraud_detection TO {}").format(
                        sql.Identifier(role)
                    )
                )
                cur.execute(
                    sql.SQL("GRANT USAGE ON SCHEMA public TO {}").format(
                        sql.Identifier(role)
                    )
                )
            cur.execute("""GRANT SELECT ON streaming_predictions, model_versions,
                           data_drift_report, concept_drift_report TO fraud_reader""")
            cur.execute("""GRANT SELECT ON streaming_predictions, transaction_outbox,
                           ground_truth_labels, streaming_batches, rejected_transactions TO fraud_api""")
            cur.execute(
                "GRANT INSERT ON transaction_outbox, ground_truth_labels TO fraud_api"
            )
            cur.execute("""GRANT SELECT ON streaming_predictions, transaction_outbox, ground_truth_labels,
                           transaction_history, model_versions, streaming_batches, rejected_transactions,
                           mlops_training_view TO fraud_worker""")
            cur.execute("""GRANT INSERT ON streaming_predictions, transaction_history, model_versions,
                           streaming_batches, rejected_transactions TO fraud_worker""")
            cur.execute(
                "GRANT UPDATE ON transaction_outbox, streaming_batches TO fraud_worker"
            )
        print("[init] Schema migrated; read-only operator role configured")
    finally:
        conn.close()


def main():
    print("=" * 60)
    print("  Fraud Detection Pipeline — Local Init")
    print("=" * 60)

    wait_for_kafka(KAFKA_BOOTSTRAP)
    create_kafka_topic(KAFKA_BOOTSTRAP, "transactions_topic", partitions=10)
    init_postgres()

    print("=" * 60)
    print("  Init complete — all services ready")
    print("=" * 60)


if __name__ == "__main__":
    main()
