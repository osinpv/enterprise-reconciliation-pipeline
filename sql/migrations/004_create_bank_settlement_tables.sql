CREATE TABLE IF NOT EXISTS staging.bank_settlements_raw (
    raw_id               BIGSERIAL PRIMARY KEY,
    settlement_id        VARCHAR(100),
    transaction_id       VARCHAR(100),
    merchant_id          VARCHAR(100),
    settlement_date      DATE,
    settlement_amount    NUMERIC(18, 2),
    currency             VARCHAR(3),
    settlement_status    VARCHAR(50),
    bank_reference       VARCHAR(100),
    source_system        VARCHAR(100),
    source_file_name     VARCHAR(500),
    airflow_dag_id       VARCHAR(250),
    airflow_run_id       VARCHAR(250),
    loaded_at            TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS ix_bank_settlements_raw_txn_id
ON staging.bank_settlements_raw (transaction_id);

CREATE INDEX IF NOT EXISTS ix_bank_settlements_raw_settlement_id
ON staging.bank_settlements_raw (settlement_id);

CREATE TABLE IF NOT EXISTS core.bank_settlements (
    settlement_id        VARCHAR(100) PRIMARY KEY,
    transaction_id       VARCHAR(100) NOT NULL,
    merchant_id          VARCHAR(100) NOT NULL,
    settlement_date      DATE NOT NULL,
    settlement_amount    NUMERIC(18, 2) NOT NULL,
    currency             VARCHAR(3) NOT NULL,
    settlement_status    VARCHAR(50) NOT NULL,
    bank_reference       VARCHAR(100),
    source_system        VARCHAR(100) NOT NULL,
    first_loaded_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_updated_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    last_airflow_run_id  VARCHAR(250)
);

CREATE INDEX IF NOT EXISTS ix_core_bank_settlements_txn_id
ON core.bank_settlements (transaction_id);

CREATE INDEX IF NOT EXISTS ix_core_bank_settlements_merchant_date
ON core.bank_settlements (merchant_id, settlement_date);