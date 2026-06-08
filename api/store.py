from contextlib import contextmanager

from psycopg2.extras import Json, RealDictCursor
from psycopg2.pool import ThreadedConnectionPool


class Conflict(Exception):
    """An immutable identifier was reused with a different payload."""


class Store:
    def __init__(self, database_url):
        self.pool = ThreadedConnectionPool(
            1, 10, database_url, connect_timeout=5, options="-c statement_timeout=10000"
        )

    @contextmanager
    def connection(self):
        conn = self.pool.getconn()
        try:
            with conn:
                yield conn
        finally:
            self.pool.putconn(conn)

    def close(self):
        self.pool.closeall()

    def ready(self):
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute("SELECT 1 FROM transaction_outbox LIMIT 1")

    def accept(self, payload):
        tx_id = payload["TRANSACTION_ID"]
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """INSERT INTO transaction_outbox(transaction_id, payload)
                           VALUES (%s, %s) ON CONFLICT DO NOTHING RETURNING transaction_id""",
                (tx_id, Json(payload)),
            )
            if cur.fetchone():
                return True
            cur.execute(
                "SELECT payload FROM transaction_outbox WHERE transaction_id = %s",
                (tx_id,),
            )
            if cur.fetchone()[0] != payload:
                raise Conflict("Transaction ID already exists with a different payload")
            return False

    def get(self, tx_id):
        with (
            self.connection() as conn,
            conn.cursor(cursor_factory=RealDictCursor) as cur,
        ):
            cur.execute(
                "SELECT * FROM streaming_predictions WHERE transaction_id = %s",
                (tx_id,),
            )
            prediction = cur.fetchone()
            if prediction:
                return {"status": "scored", "prediction": dict(prediction)}
            cur.execute(
                "SELECT published_at FROM transaction_outbox WHERE transaction_id = %s",
                (tx_id,),
            )
            accepted = cur.fetchone()
            if accepted is None:
                return None
            return {"status": "processing" if accepted["published_at"] else "queued"}

    def label(self, tx_id, label):
        with self.connection() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT 1 FROM streaming_predictions WHERE transaction_id = %s""",
                (tx_id,),
            )
            if not cur.fetchone():
                return False
            cur.execute(
                """INSERT INTO ground_truth_labels
                           (transaction_id, tx_fraud, tx_fraud_scenario)
                           VALUES (%s, %s, %s) ON CONFLICT DO NOTHING RETURNING transaction_id""",
                (tx_id, label.tx_fraud, label.tx_fraud_scenario),
            )
            if not cur.fetchone():
                cur.execute(
                    "SELECT tx_fraud, tx_fraud_scenario FROM ground_truth_labels WHERE transaction_id=%s",
                    (tx_id,),
                )
                if cur.fetchone() != (label.tx_fraud, label.tx_fraud_scenario):
                    raise Conflict("A different adjudicated label already exists")
            return True

    def operations(self):
        with (
            self.connection() as conn,
            conn.cursor(cursor_factory=RealDictCursor) as cur,
        ):
            cur.execute("""SELECT
                (SELECT COUNT(*) FROM transaction_outbox WHERE published_at IS NULL) AS outbox_pending,
                (SELECT EXTRACT(EPOCH FROM NOW()-MIN(accepted_at)) FROM transaction_outbox
                 WHERE published_at IS NULL) AS oldest_pending_seconds,
                (SELECT MAX(completed_at) FROM streaming_batches) AS last_stream_batch,
                (SELECT COUNT(*) FROM rejected_transactions WHERE rejected_at>NOW()-INTERVAL '1 hour')
                 AS rejected_last_hour,
                (SELECT COUNT(*) FROM transaction_outbox o WHERE NOT EXISTS
                 (SELECT 1 FROM streaming_predictions p WHERE p.transaction_id=o.transaction_id))
                 AS awaiting_prediction""")
            return dict(cur.fetchone())
