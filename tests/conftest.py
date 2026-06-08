import os
from pathlib import Path

import psycopg2
import pytest

from api.store import Store
from docker.migrate import migrate


@pytest.fixture
def database():
    url = os.environ.get("TEST_DATABASE_URL")
    if not url:
        pytest.skip("TEST_DATABASE_URL is required for PostgreSQL integration tests")
    conn = psycopg2.connect(url)
    # The test database must be dedicated; no test touches a deployment database.
    assert conn.info.dbname.startswith("test_"), (
        "Use a dedicated database prefixed test_"
    )
    with conn, conn.cursor() as cur:
        cur.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public")
    root = Path(__file__).resolve().parents[1]
    # Migration 001 is the existing schema, kept unchanged for legacy compatibility.
    with conn, conn.cursor() as cur:
        cur.execute((root / "docker/db/init/01_schema.sql").read_text())
    migrate(conn, root / "docker/db/migrations")
    yield conn
    conn.close()


@pytest.fixture
def store(database):
    result = Store(os.environ["TEST_DATABASE_URL"])
    yield result
    result.close()
