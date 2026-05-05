CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS recon;
CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS mart;

CREATE TABLE IF NOT EXISTS audit.pipeline_run_log (
    run_log_id      BIGSERIAL PRIMARY KEY,
    dag_id          VARCHAR(250) NOT NULL,
    task_id         VARCHAR(250),
    run_id          VARCHAR(250),
    status          VARCHAR(50) NOT NULL,
    message         TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS audit.data_quality_check (
    check_id        BIGSERIAL PRIMARY KEY,
    dag_id          VARCHAR(250) NOT NULL,
    run_id          VARCHAR(250),
    check_name      VARCHAR(250) NOT NULL,
    status          VARCHAR(50) NOT NULL,
    failed_count    INTEGER,
    message         TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS audit.file_load_log (
    file_load_id    BIGSERIAL PRIMARY KEY,
    dag_id          VARCHAR(250) NOT NULL,
    run_id          VARCHAR(250),
    file_name       VARCHAR(500) NOT NULL,
    source_system   VARCHAR(100),
    rows_loaded     INTEGER,
    status          VARCHAR(50) NOT NULL,
    message         TEXT,
    created_at      TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);