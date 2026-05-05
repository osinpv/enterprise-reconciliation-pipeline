CREATE TABLE IF NOT EXISTS core.internal_transactions (
    transaction_id      VARCHAR(100) PRIMARY KEY,
    merchant_id         VARCHAR(100) NOT NULL,
    customer_id         VARCHAR(100),
    transaction_date    DATE NOT NULL,
    amount              NUMERIC(18, 2) NOT NULL,
    currency            VARCHAR(3) NOT NULL,
    status              VARCHAR(50) NOT NULL,
    payment_method      VARCHAR(50),
    source_system       VARCHAR(100) NOT NULL,
    first_loaded_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_updated_at     TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_airflow_run_id VARCHAR(250)
);

CREATE INDEX IF NOT EXISTS ix_core_internal_transactions_merchant_date
ON core.internal_transactions (merchant_id, transaction_date);

CREATE INDEX IF NOT EXISTS ix_core_internal_transactions_status
ON core.internal_transactions (status);

CREATE INDEX IF NOT EXISTS ix_core_internal_transactions_date
ON core.internal_transactions (transaction_date);