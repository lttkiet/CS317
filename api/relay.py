"""Transactional outbox relay. Crash after publish may redeliver; sink deduplicates."""

import json
import logging
import signal
import threading

from confluent_kafka import Producer

from api.config import Settings
from api.store import Store

logger = logging.getLogger(__name__)


def publish_pending(store, producer, topic):
    # Row locks allow multiple relay processes without concurrent delivery of a row.
    with store.connection() as conn, conn.cursor() as cur:
        cur.execute("""SELECT transaction_id, payload FROM transaction_outbox
                       WHERE published_at IS NULL ORDER BY accepted_at
                       LIMIT 100 FOR UPDATE SKIP LOCKED""")
        rows = cur.fetchall()
        for tx_id, payload in rows:
            delivered = []
            producer.produce(
                topic,
                key=str(tx_id).encode(),
                value=json.dumps(payload).encode(),
                on_delivery=lambda err, msg: delivered.append(err),
            )
            remaining = producer.flush(10)
            if remaining or len(delivered) != 1 or delivered[0] is not None:
                raise RuntimeError("Kafka did not acknowledge outbox delivery")
            cur.execute(
                "UPDATE transaction_outbox SET published_at=NOW() WHERE transaction_id=%s",
                (tx_id,),
            )
        return len(rows)


def main():
    logging.basicConfig(level=logging.INFO)
    settings = Settings.from_env()
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    store = Store(settings.database_url)
    producer = Producer(
        {
            "bootstrap.servers": settings.kafka_servers,
            "enable.idempotence": True,
            "acks": "all",
            "delivery.timeout.ms": 10000,
        }
    )
    try:
        while not stop.is_set():
            try:
                count = publish_pending(store, producer, settings.kafka_topic)
                if not count:
                    stop.wait(1)
            except Exception:
                logger.exception("Outbox delivery failed; pending rows will retry")
                stop.wait(5)
    finally:
        producer.flush(10)
        store.close()


if __name__ == "__main__":
    main()
