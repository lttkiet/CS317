"""Bounded PostgreSQL IO and point-in-time features for the self-hosted pipeline."""

from contextlib import contextmanager
from itertools import islice

import psycopg2
from psycopg2.extras import execute_values

RAW_COLUMNS = (
    "transaction_id",
    "tx_datetime",
    "customer_id",
    "terminal_id",
    "tx_amount",
    "tx_time_seconds",
    "tx_time_days",
)


@contextmanager
def connection(config):
    conn = psycopg2.connect(
        host=config["pg_host"],
        port=config["pg_port"],
        dbname=config["pg_db"],
        user=config["pg_user"],
        password=config["pg_password"],
        connect_timeout=10,
        options="-c statement_timeout=120000 -c timezone=UTC",
    )
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def chunks(rows, size=500):
    iterator = iter(rows)
    while page := list(islice(iterator, size)):
        yield page


def write_predictions(df, config, batch_id):
    # One transaction covers every page and the batch marker. Replays preserve the
    # first committed decision even after the active model or history changes.
    columns = ", ".join(df.columns)
    with connection(config) as conn, conn.cursor() as cur:
        for page in chunks(tuple(row) for row in df.toLocalIterator()):
            execute_values(
                cur,
                f"INSERT INTO streaming_predictions ({columns}) VALUES %s "
                "ON CONFLICT (transaction_id) DO NOTHING",
                page,
            )
        cur.execute(
            """INSERT INTO streaming_batches(query_name,batch_id) VALUES (%s,%s)
                       ON CONFLICT (query_name,batch_id) DO UPDATE SET completed_at=NOW()""",
            (config.get("query_name", "fraud-v1"), batch_id),
        )


def save_history(df, config):
    from datetime import timezone

    with connection(config) as conn, conn.cursor() as cur:
        for page in chunks(
            tuple(row[c.upper()] for c in RAW_COLUMNS) for row in df.toLocalIterator()
        ):
            page = [
                (
                    row[0],
                    row[1].replace(tzinfo=timezone.utc)
                    if row[1].tzinfo is None
                    else row[1],
                    *row[2:],
                )
                for row in page
            ]
            execute_values(
                cur,
                "INSERT INTO transaction_history VALUES %s "
                "ON CONFLICT (transaction_id) DO NOTHING",
                page,
            )
            # Reusing an ID must never change the input associated with a decision.
            cur.execute(
                "SELECT "
                + ",".join(RAW_COLUMNS)
                + " FROM transaction_history WHERE transaction_id=ANY(%s)",
                ([row[0] for row in page],),
            )
            stored = {row[0]: tuple(row) for row in cur.fetchall()}
            for row in page:
                if stored[row[0]] != tuple(row):
                    raise ValueError(
                        "Conflicting transaction ID in Kafka; reconcile before replay"
                    )


def mark_completed(config, batch_id):
    with connection(config) as conn, conn.cursor() as cur:
        cur.execute(
            "INSERT INTO streaming_batches(query_name,batch_id) VALUES (%s,%s) ON CONFLICT DO NOTHING",
            (config.get("query_name", "fraud-v1"), batch_id),
        )


def quarantine(df, config):
    with connection(config) as conn, conn.cursor() as cur:
        for page in chunks(
            (row["_topic"], row["_partition"], row["_offset"], "invalid_transaction")
            for row in df.toLocalIterator()
        ):
            execute_values(
                cur,
                """INSERT INTO rejected_transactions
                           (topic, partition_id, offset_id, reason) VALUES %s
                           ON CONFLICT DO NOTHING""",
                page,
            )


def feature_query(ids):
    """Indexed history lookups; no future events or not-yet-received labels.

    Customer windows include this event and break timestamp ties by ID. Terminal
    windows end seven days before the event and use only labels available then.
    This query also serves as the documented feature definition for training.
    """
    id_list = ",".join(str(int(value)) for value in ids)
    if not id_list:
        raise ValueError("Feature query requires transaction IDs")
    cols, joins = [], []
    for days in (1, 7, 30):
        cols.extend(
            [
                f"c{days}.n AS customer_id_nb_tx_{days}day_window",
                f"c{days}.amount AS customer_id_avg_amount_{days}day_window",
                f"t{days}.n AS terminal_id_nb_tx_{days}day_window",
                f"COALESCE(t{days}.risk,0.0) AS terminal_id_risk_{days}day_window",
            ]
        )
        joins.append(f"""CROSS JOIN LATERAL (
            SELECT COUNT(*) AS n, AVG(h.tx_amount) AS amount FROM transaction_history h
            WHERE h.customer_id=e.customer_id
              AND h.tx_datetime >= e.tx_datetime - INTERVAL '{days} days'
              AND (h.tx_datetime,h.transaction_id) <= (e.tx_datetime,e.transaction_id)
        ) c{days}
        CROSS JOIN LATERAL (
            SELECT COUNT(*) AS n, AVG(g.tx_fraud::float8) AS risk
            FROM transaction_history h JOIN ground_truth_labels g USING(transaction_id)
            WHERE h.terminal_id=e.terminal_id
              AND h.tx_datetime >= e.tx_datetime - INTERVAL '{days + 7} days'
              AND h.tx_datetime < e.tx_datetime - INTERVAL '7 days'
              AND g.label_received_at <= e.tx_datetime
        ) t{days}""")
    return f"""SELECT e.*, {", ".join(cols)} FROM transaction_history e
               {" ".join(joins)} WHERE e.transaction_id IN ({id_list})"""


def history_features(spark, batch_df, config):
    save_history(batch_df, config)
    ids = (row[0] for row in batch_df.select("TRANSACTION_ID").toLocalIterator())
    # Kafka maxOffsetsPerTrigger bounds the IDs; history remains in PostgreSQL.
    query = feature_query(ids)
    url = f"jdbc:postgresql://{config['pg_host']}:{config['pg_port']}/{config['pg_db']}"
    return spark.read.jdbc(
        url=url,
        table=f"({query}) AS feature_batch",
        properties={
            "user": config["pg_user"],
            "password": config["pg_password"],
            "driver": "org.postgresql.Driver",
        },
    )
