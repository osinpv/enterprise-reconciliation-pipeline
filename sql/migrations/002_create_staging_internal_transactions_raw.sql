CREATE TABLE IF NOT EXISTS staging.internal_transactions_raw (
    raw_id              BIGSERIAL PRIMARY KEY,
    transaction_id      VARCHAR(100),
    merchant_id         VARCHAR(100),
    customer_id         VARCHAR(100),
    transaction_date    DATE,
    amount              NUMERIC(18, 2),
    currency            VARCHAR(3),
    status              VARCHAR(50),
    payment_method      VARCHAR(50),
    source_system       VARCHAR(100),
    source_file_name    VARCHAR(500),
    airflow_dag_id      VARCHAR(250),
    airflow_run_id      VARCHAR(250),
    loaded_at           TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_internal_transactions_raw_txn_id
ON staging.internal_transactions_raw (transaction_id);

CREATE INDEX IF NOT EXISTS ix_internal_transactions_raw_loaded_at
ON staging.internal_transactions_raw (loaded_at);