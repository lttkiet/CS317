"""Ordered, checksummed migrations for both fresh and existing PostgreSQL volumes."""

import hashlib
import os
from pathlib import Path

import psycopg2


def migrate(conn, directory):
    # Serialize deployers; each migration and its ledger row commit together.
    with conn, conn.cursor() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(317001)")
        cur.execute("""CREATE TABLE IF NOT EXISTS schema_migrations (
                       name TEXT PRIMARY KEY, checksum TEXT NOT NULL,
                       applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())""")
        for path in sorted(Path(directory).glob("*.sql")):
            sql = path.read_text()
            checksum = hashlib.sha256(sql.encode()).hexdigest()
            cur.execute(
                "SELECT checksum FROM schema_migrations WHERE name=%s", (path.name,)
            )
            previous = cur.fetchone()
            if previous:
                if previous[0] != checksum:
                    raise RuntimeError(f"Applied migration changed: {path.name}")
                continue
            cur.execute(sql)
            cur.execute(
                "INSERT INTO schema_migrations(name, checksum) VALUES (%s, %s)",
                (path.name, checksum),
            )


def main():
    conn = psycopg2.connect(
        host=os.environ.get("POSTGRES_HOST", "postgres"),
        dbname=os.environ.get("POSTGRES_DB", "fraud_detection"),
        user=os.environ.get("POSTGRES_USER", "fraud"),
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )
    try:
        migrate(conn, "/app/migrations")
    finally:
        conn.close()


if __name__ == "__main__":
    main()
