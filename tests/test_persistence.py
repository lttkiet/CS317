import pytest
from psycopg2 import IntegrityError

from api.models import Label, Transaction
from api.relay import publish_pending
from api.store import Conflict
from streaming.persistence import feature_query, write_predictions
from tests.test_api import PAYLOAD


class Producer:
    def __init__(self, fail=False):
        self.fail = fail
        self.messages = []

    def produce(self, topic, **kwargs):
        self.messages.append(kwargs)
        kwargs["on_delivery"]("broker failure" if self.fail else None, None)

    def flush(self, timeout):
        return 0


def test_durable_accept_and_retry(store):
    payload = Transaction(**PAYLOAD).model_dump(mode="json")
    assert store.accept(payload)
    assert not store.accept(payload)
    with pytest.raises(Conflict):
        store.accept({**payload, "TX_AMOUNT": 100})
    assert store.get(100) == {"status": "queued"}


def test_concurrent_identical_requests_create_one_outbox_record(store):
    from concurrent.futures import ThreadPoolExecutor

    payload = Transaction(**PAYLOAD).model_dump(mode="json")
    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(lambda _: store.accept(payload), range(8)))
    assert sum(results) == 1


def test_outbox_does_not_mark_failed_delivery(store, database):
    store.accept(Transaction(**PAYLOAD).model_dump(mode="json"))
    with pytest.raises(RuntimeError, match="acknowledge"):
        publish_pending(store, Producer(fail=True), "test")
    assert store.get(100)["status"] == "queued"
    success = Producer()
    assert publish_pending(store, success, "test") == 1
    assert store.get(100)["status"] == "processing"
    assert publish_pending(store, success, "test") == 0


def test_migration_checksums(database, tmp_path):
    from docker.migrate import migrate

    path = tmp_path / "100_test.sql"
    path.write_text("CREATE TABLE test_migration(id int)")
    migrate(database, tmp_path)
    migrate(database, tmp_path)
    path.write_text("DROP TABLE test_migration")
    with pytest.raises(RuntimeError, match="changed"):
        migrate(database, tmp_path)


def test_historical_features_and_no_future_label_leakage(database):
    with database, database.cursor() as cur:
        cur.execute("""INSERT INTO transaction_history VALUES
          (1,'2026-01-01 09:00Z',10,20,10,0,0),
          (2,'2026-01-09 09:00Z',10,20,30,0,0),
          (3,'2026-01-09 10:00Z',10,20,50,0,0),
          (4,'2026-01-09 11:00Z',10,20,1000,0,0),
          (5,'2026-01-01 11:00Z',11,20,5,0,0)""")
        cur.execute("""INSERT INTO ground_truth_labels VALUES
            (1,1,1,'2026-01-08 10:00Z'), (5,1,1,'2026-01-10 10:00Z')""")
        cur.execute(feature_query([3]))
        row = dict(zip((col.name for col in cur.description), cur.fetchone()))
    assert row["customer_id_nb_tx_1day_window"] == 2
    assert row["customer_id_avg_amount_1day_window"] == 40
    assert row["customer_id_nb_tx_30day_window"] == 3
    assert row["terminal_id_nb_tx_7day_window"] == 1
    assert row["terminal_id_risk_7day_window"] == 1
    assert row["terminal_id_risk_1day_window"] == 0


def test_prediction_replays_keep_original_decision(database):
    import os
    from urllib.parse import urlparse

    parsed = urlparse(os.environ["TEST_DATABASE_URL"])
    config = dict(
        pg_host=parsed.hostname,
        pg_port=parsed.port,
        pg_db=parsed.path[1:],
        pg_user=parsed.username,
        pg_password=parsed.password,
        query_name="test",
    )
    columns = [
        "transaction_id",
        "tx_datetime",
        "customer_id",
        "terminal_id",
        "tx_amount",
        "fraud_probability",
        "is_fraud_predicted",
        "predicted_at",
        "model_version",
    ]

    class Frame:
        def __init__(self, probability=0.9):
            self.columns = columns
            self.probability = probability

        def toLocalIterator(self):
            return iter(
                [
                    (
                        99,
                        "2026-01-01T00:00:00Z",
                        1,
                        1,
                        10,
                        self.probability,
                        1,
                        "2026-01-01T00:00:01Z",
                        "first",
                    )
                ]
            )

    write_predictions(Frame(), config, 1)
    write_predictions(Frame(0.1), config, 1)
    with database.cursor() as cur:
        cur.execute(
            "SELECT fraud_probability,COUNT(*) OVER() FROM streaming_predictions"
        )
        assert cur.fetchone() == (0.9, 1)
        cur.execute("SELECT COUNT(*) FROM streaming_batches")
        assert cur.fetchone()[0] == 1
    with pytest.raises(IntegrityError):
        write_predictions(Frame(1.1), config, 2)

    class PartiallyInvalidFrame(Frame):
        def toLocalIterator(self):
            for tx_id in range(1000, 1501):
                yield (
                    tx_id,
                    "2026-01-01T00:00:00Z",
                    1,
                    1,
                    10,
                    1.1 if tx_id == 1500 else 0.5,
                    1,
                    "2026-01-01T00:00:01Z",
                    "first",
                )

    with pytest.raises(IntegrityError):
        write_predictions(PartiallyInvalidFrame(), config, 3)
    with database.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM streaming_predictions")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT COUNT(*) FROM streaming_batches WHERE batch_id=3")
        assert cur.fetchone()[0] == 0


def test_adjudicated_label_is_immutable(store, database):
    with database, database.cursor() as cur:
        cur.execute("""INSERT INTO streaming_predictions
         (transaction_id,tx_datetime,customer_id,terminal_id,tx_amount,
          fraud_probability,is_fraud_predicted,predicted_at)
         VALUES (100,NOW(),20,30,10,0.8,1,NOW())""")
    assert store.label(100, Label(tx_fraud=1))
    assert store.label(100, Label(tx_fraud=1))
    with pytest.raises(Conflict):
        store.label(100, Label(tx_fraud=0))
    assert not store.label(101, Label(tx_fraud=0))
