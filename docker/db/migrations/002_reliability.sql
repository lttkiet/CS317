-- Refuse ambiguous upgrades instead of silently deleting historical decisions.
-- If legacy IDs are duplicated, reconcile them before retrying this migration.
CREATE UNIQUE INDEX IF NOT EXISTS uq_predictions_transaction ON streaming_predictions(transaction_id);
CREATE UNIQUE INDEX IF NOT EXISTS uq_labels_transaction ON ground_truth_labels(transaction_id);

ALTER TABLE streaming_predictions ADD CONSTRAINT valid_probability CHECK (fraud_probability BETWEEN 0 AND 1);
ALTER TABLE streaming_predictions ADD CONSTRAINT valid_prediction CHECK (is_fraud_predicted IN (0, 1));
ALTER TABLE ground_truth_labels ADD CONSTRAINT valid_label CHECK (tx_fraud IN (0, 1));

CREATE TABLE transaction_outbox (
    transaction_id BIGINT PRIMARY KEY CHECK (transaction_id >= 0),
    payload JSONB NOT NULL,
    accepted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at TIMESTAMPTZ
);
CREATE INDEX idx_outbox_pending ON transaction_outbox(accepted_at) WHERE published_at IS NULL;

CREATE TABLE transaction_history (
    transaction_id BIGINT PRIMARY KEY,
    tx_datetime TIMESTAMPTZ NOT NULL,
    customer_id BIGINT NOT NULL,
    terminal_id BIGINT NOT NULL,
    tx_amount DOUBLE PRECISION NOT NULL CHECK (tx_amount > 0 AND tx_amount < 'Infinity'::float8),
    tx_time_seconds BIGINT NOT NULL,
    tx_time_days BIGINT NOT NULL
);
CREATE INDEX idx_history_customer_time ON transaction_history(customer_id, tx_datetime);
CREATE INDEX idx_history_terminal_time ON transaction_history(terminal_id, tx_datetime);

CREATE TABLE rejected_transactions (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id BIGINT NOT NULL,
    reason TEXT NOT NULL,
    rejected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY(topic, partition_id, offset_id)
);

-- No raw payload is copied to the rejection table; Kafka retains it for investigation.
CREATE TABLE streaming_batches (
    query_name TEXT NOT NULL,
    batch_id BIGINT NOT NULL,
    completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY(query_name, batch_id)
);
