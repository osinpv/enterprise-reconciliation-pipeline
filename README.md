# Enterprise Reconciliation Pipeline with Apache Airflow

A production-style data engineering portfolio project that simulates an enterprise financial reconciliation pipeline.

The project uses Apache Airflow to orchestrate ingestion, validation, reconciliation, audit logging, and reporting over mock financial transaction and bank settlement data.

## Project Overview

This project simulates a common enterprise data workflow in financial and payment processing systems:

1. Load internal transaction records from source files.
2. Load bank settlement records from source files.
3. Validate raw data quality.
4. Persist clean data into core tables.
5. Reconcile internal transactions against bank settlement records.
6. Detect reconciliation exceptions.
7. Build reporting marts for operational review.
8. Store audit logs for pipeline observability.

The goal of the project is to demonstrate practical data engineering patterns using Airflow, PostgreSQL, Python, and SQL.

## Architecture

```text
CSV Source Files
      |
      v
Apache Airflow DAGs
      |
      v
PostgreSQL Staging Tables
      |
      v
Data Quality Checks
      |
      v
PostgreSQL Core Tables
      |
      v
Reconciliation Logic
      |
      v
Exception Detection
      |
      v
Reporting Marts
      |
      v
Audit Tables
```

## Technology Stack

- Apache Airflow
- PostgreSQL
- Docker Compose
- Python
- SQL
- DBeaver
- Git / GitHub

## Main Components

### Airflow DAGs

| DAG | Purpose |
|---|---|
| `hello_reconciliation_pipeline` | Initial connectivity test DAG |
| `daily_transaction_ingestion` | Loads internal transaction data into staging and core tables |
| `daily_bank_settlement_ingestion` | Loads bank settlement data into staging and core tables |
| `daily_transaction_reconciliation` | Runs transaction matching and builds reconciliation results |
| `daily_enterprise_reconciliation_pipeline` | Master orchestration DAG that runs the full pipeline end-to-end |

## Database Schemas

| Schema | Purpose |
|---|---|
| `staging` | Raw loaded source data |
| `core` | Cleaned and business-ready transaction data |
| `recon` | Reconciliation results and exception classification |
| `mart` | Reporting-ready summary and exception tables |
| `audit` | Pipeline run logs, file load logs, and data quality check results |

## Data Flow

### Internal Transactions

```text
internal_transactions_2026_05_05.csv
        |
        v
daily_transaction_ingestion
        |
        v
staging.internal_transactions_raw
        |
        v
core.internal_transactions
```

### Bank Settlements

```text
bank_settlement_2026_05_05.csv
        |
        v
daily_bank_settlement_ingestion
        |
        v
staging.bank_settlements_raw
        |
        v
core.bank_settlements
```

### Reconciliation and Reporting

```text
core.internal_transactions
core.bank_settlements
        |
        v
daily_transaction_reconciliation
        |
        v
recon.transaction_match_result
        |
        v
mart.daily_reconciliation_summary
mart.reconciliation_exceptions_report
```

## Reconciliation Rules

The pipeline identifies several reconciliation outcomes:

| Match Status | Description |
|---|---|
| `MATCHED` | Internal transaction and bank settlement match |
| `AMOUNT_MISMATCH` | Transaction exists in both sources but amounts differ |
| `CURRENCY_MISMATCH` | Transaction exists in both sources but currencies differ |
| `INTERNAL_ONLY` | Internal transaction exists but bank settlement is missing |
| `BANK_ONLY` | Bank settlement exists but internal transaction is missing |

## Sample Reconciliation Scenarios

The sample data intentionally includes several reconciliation cases:

| Transaction | Scenario |
|---|---|
| `TXN-100001` | Matched |
| `TXN-100002` | Matched |
| `TXN-100003` | Exists in both sources |
| `TXN-100004` | Amount mismatch |
| `TXN-100005` | Internal transaction exists, bank settlement missing |
| `TXN-999999` | Bank settlement exists, internal transaction missing |

## Project Structure

```text
enterprise-reconciliation-pipeline/
|
├── dags/
│   ├── hello_reconciliation_pipeline.py
│   ├── daily_transaction_ingestion.py
│   ├── daily_bank_settlement_ingestion.py
│   ├── daily_transaction_reconciliation.py
│   └── daily_enterprise_reconciliation_pipeline.py
|
├── data/
│   └── input/
│       ├── internal_transactions_2026_05_05.csv
│       └── bank_settlement_2026_05_05.csv
|
├── sql/
│   ├── migrations/
│   │   ├── 000_create_schemas.sql
│   │   ├── 001_create_audit_tables.sql
│   │   ├── 002_create_staging_internal_transactions_raw.sql
│   │   ├── 003_create_core_internal_transactions.sql
│   │   ├── 004_create_bank_settlement_tables.sql
│   │   ├── 005_create_reconciliation_result.sql
│   │   └── 006_create_reconciliation_marts.sql
│   │
│   └── schema/
|
├── logs/
├── plugins/
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

## How to Run Locally

### 1. Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/enterprise-reconciliation-pipeline.git
cd enterprise-reconciliation-pipeline
```

### 2. Create local environment file

For Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

For macOS/Linux:

```bash
cp .env.example .env
```

### 3. Start PostgreSQL services

```bash
docker compose up -d airflow-postgres app-postgres
```

### 4. Run database migrations

```bash
docker compose run --rm db-migrations
```

### 5. Initialize Airflow

```bash
docker compose up airflow-init
```

### 6. Start Airflow

```bash
docker compose up
```

Airflow UI will be available at:

```text
http://localhost:8080
```

Default local credentials:

```text
Username: admin
Password: admin
```

## Running the Pipeline

In Airflow UI, trigger the master DAG:

```text
daily_enterprise_reconciliation_pipeline
```

This DAG runs the full process:

```text
1. Load internal transactions
2. Load bank settlements
3. Run reconciliation
4. Build reporting marts
5. Write audit logs
```

## Useful SQL Checks

### Check reconciliation result summary

```sql
SELECT
    match_status,
    COUNT(*) AS cnt
FROM recon.transaction_match_result
GROUP BY match_status
ORDER BY match_status;
```

Expected result:

```text
AMOUNT_MISMATCH  1
BANK_ONLY        1
INTERNAL_ONLY    1
MATCHED          3
```

### Check reporting mart

```sql
SELECT *
FROM mart.daily_reconciliation_summary
ORDER BY summary_date, match_status;
```

### Check exception report

```sql
SELECT *
FROM mart.reconciliation_exceptions_report
ORDER BY match_status, transaction_id;
```

### Check audit logs

```sql
SELECT *
FROM audit.pipeline_run_log
ORDER BY created_at DESC;
```

```sql
SELECT *
FROM audit.file_load_log
ORDER BY created_at DESC;
```

```sql
SELECT *
FROM audit.data_quality_check
ORDER BY created_at DESC;
```

## Key Data Engineering Concepts Demonstrated

- Apache Airflow DAG design
- End-to-end orchestration
- File-based ingestion
- PostgreSQL staging and core schemas
- SQL-based transformations
- Data quality checks
- Audit logging
- Idempotent pipeline behavior
- Reconciliation logic
- Exception detection
- Reporting mart generation
- Dockerized local development environment
- Version-controlled database DDL

## Portfolio Value

This project demonstrates a realistic enterprise data pipeline pattern commonly used in financial services, payment processing, banking operations, and back-office reconciliation systems.

It is designed to show practical experience with:

- Data pipeline orchestration
- Batch processing
- Financial transaction reconciliation
- SQL-heavy data engineering
- PostgreSQL schema design
- Airflow task dependencies
- Auditability and operational controls

## Possible Future Enhancements

- Make pipelines date-driven using Airflow logical dates
- Add dbt as a transformation layer
- Add Great Expectations or custom validation framework
- Add email or Slack notifications
- Add processor fee reconciliation
- Add merchant-level control totals
- Add dashboard layer using Metabase, Superset, or Power BI
- Add unit tests for Python ingestion logic
- Add CI workflow with GitHub Actions
