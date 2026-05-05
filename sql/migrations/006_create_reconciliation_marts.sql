CREATE TABLE IF NOT EXISTS mart.daily_reconciliation_summary (
    summary_date          DATE NOT NULL,
    match_status          VARCHAR(100) NOT NULL,
    record_count          INTEGER NOT NULL,
    total_internal_amount NUMERIC(18, 2),
    total_settlement_amount NUMERIC(18, 2),
    created_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_updated_at       TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (summary_date, match_status)
);

CREATE TABLE IF NOT EXISTS mart.reconciliation_exceptions_report (
    report_id             BIGSERIAL PRIMARY KEY,
    reconciliation_date   DATE NOT NULL,
    transaction_id        VARCHAR(100),
    settlement_id         VARCHAR(100),
    merchant_id           VARCHAR(100),
    internal_amount       NUMERIC(18, 2),
    settlement_amount     NUMERIC(18, 2),
    internal_currency     VARCHAR(3),
    settlement_currency   VARCHAR(3),
    match_status          VARCHAR(100) NOT NULL,
    exception_reason      TEXT,
    created_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_reconciliation_exceptions_report_date
ON mart.reconciliation_exceptions_report (reconciliation_date);

CREATE INDEX IF NOT EXISTS ix_reconciliation_exceptions_report_status
ON mart.reconciliation_exceptions_report (match_status);

CREATE INDEX IF NOT EXISTS ix_reconciliation_exceptions_report_txn_id
ON mart.reconciliation_exceptions_report (transaction_id);