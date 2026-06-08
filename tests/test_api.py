from copy import deepcopy
from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient
from psycopg2 import OperationalError

from api.app import create_app
from api.config import Settings
from api.models import Transaction
from api.store import Conflict

KEY = "a" * 64
PAYLOAD = {
    "TRANSACTION_ID": 100,
    "TX_DATETIME": "2026-01-01T00:00:00Z",
    "CUSTOMER_ID": 20,
    "TERMINAL_ID": 30,
    "TX_AMOUNT": 42.5,
    "TX_TIME_SECONDS": 86400,
    "TX_TIME_DAYS": 1,
}


class MemoryStore:
    def __init__(self):
        self.rows = {}

    def close(self):
        pass

    def ready(self):
        pass

    def accept(self, payload):
        tx_id = payload["TRANSACTION_ID"]
        if tx_id in self.rows:
            if self.rows[tx_id] != payload:
                raise Conflict("Transaction ID already exists with a different payload")
            return False
        self.rows[tx_id] = deepcopy(payload)
        return True

    def get(self, tx_id):
        return {"status": "queued"} if tx_id in self.rows else None


@pytest.fixture
def client():
    with TestClient(create_app(Settings(KEY, "unused"), MemoryStore())) as result:
        yield result


def test_auth_required(client):
    assert client.post("/v1/transactions", json=PAYLOAD).status_code == 401
    assert client.get("/v1/transactions/100").status_code == 401
    assert (
        client.put("/v1/transactions/100/label", json={"tx_fraud": 1}).status_code
        == 401
    )


def test_accept_retry_conflict_and_status(client):
    headers = {"X-API-Key": KEY}
    first = client.post("/v1/transactions", json=PAYLOAD, headers=headers)
    assert first.status_code == 202
    assert first.headers["location"] == "/v1/transactions/100"
    assert first.json()["duplicate"] is False
    assert (
        client.post("/v1/transactions", json=PAYLOAD, headers=headers).json()[
            "duplicate"
        ]
        is True
    )
    assert (
        client.post(
            "/v1/transactions", json={**PAYLOAD, "TX_AMOUNT": 99}, headers=headers
        ).status_code
        == 409
    )
    assert (
        client.get("/v1/transactions/100", headers=headers).json()["status"] == "queued"
    )
    assert client.get("/v1/transactions/101", headers=headers).status_code == 404


@pytest.mark.parametrize(
    "change",
    [
        {"TX_AMOUNT": -1},
        {"TX_AMOUNT": 0},
        {"TX_AMOUNT": "NaN"},
        {"TX_AMOUNT": "Infinity"},
        {"TRANSACTION_ID": True},
        {"TRANSACTION_ID": 2**63},
        {"CUSTOMER_ID": -1},
        {"TX_DATETIME": "2026-01-01T00:00:00"},
        {"TX_DATETIME": "2100-01-01T00:00:00Z"},
        {"tx_fraud": 1},
        {"TX_TIME_SECONDS": "123"},
        {"TX_AMOUNT": True},
        {"TX_TIME_DAYS": 2},
    ],
)
def test_invalid_input(client, change):
    assert (
        client.post(
            "/v1/transactions", json={**PAYLOAD, **change}, headers={"X-API-Key": KEY}
        ).status_code
        == 422
    )


def test_timezone_normalization():
    tx = Transaction(**{**PAYLOAD, "TX_DATETIME": "2026-01-01T07:00:00+07:00"})
    assert tx.TX_DATETIME == datetime(2026, 1, 1, tzinfo=timezone.utc)


def test_short_secret_fails_at_startup(monkeypatch):
    monkeypatch.setenv("API_KEY", "default")
    with pytest.raises(ValueError, match="32"):
        Settings.from_env()


def test_database_unavailable_is_retryable():
    class BrokenStore(MemoryStore):
        def ready(self):
            raise OperationalError("secret backend error")

    with TestClient(create_app(Settings(KEY, "unused"), BrokenStore())) as client:
        response = client.get("/health/ready")
        assert response.status_code == 503
        assert response.headers["retry-after"] == "5"
        assert "secret" not in response.text
        assert client.get("/health/live").status_code == 200


def test_request_body_limit(client):
    response = client.post(
        "/v1/transactions",
        content=b" " * 20000,
        headers={"X-API-Key": KEY, "Content-Type": "application/json"},
    )
    assert response.status_code == 413


def test_ingestion_key_cannot_adjudicate_labels(client):
    assert (
        client.put(
            "/v1/transactions/100/label",
            json={"tx_fraud": 1},
            headers={"X-API-Key": KEY},
        ).status_code
        == 401
    )
