CREATE TABLE IF NOT EXISTS recon.transaction_match_result (
    match_result_id       BIGSERIAL PRIMARY KEY,
    reconciliation_date   DATE NOT NULL,
    transaction_id        VARCHAR(100),
    settlement_id         VARCHAR(100),
    merchant_id           VARCHAR(100),
    internal_amount       NUMERIC(18, 2),
    settlement_amount     NUMERIC(18, 2),
    internal_currency     VARCHAR(3),
    settlement_currency   VARCHAR(3),
    internal_status       VARCHAR(50),
    settlement_status     VARCHAR(50),
    match_status          VARCHAR(100) NOT NULL,
    exception_reason      TEXT,
    airflow_run_id        VARCHAR(250),
    created_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_transaction_match_result_txn_id
ON recon.transaction_match_result (transaction_id);

CREATE INDEX IF NOT EXISTS ix_transaction_match_result_status
ON recon.transaction_match_result (match_status);

CREATE INDEX IF NOT EXISTS ix_transaction_match_result_date
ON recon.transaction_match_result (reconciliation_date);