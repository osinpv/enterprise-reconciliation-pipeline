from __future__ import annotations

import csv
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook


RECON_POSTGRES_CONN_ID = "recon_postgres"
INPUT_FILE_PATH = "/opt/airflow/data/input/bank_settlement_2026_05_05.csv"
SOURCE_SYSTEM = "BANK_SETTLEMENT"


@dag(
    dag_id="daily_bank_settlement_ingestion",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["reconciliation", "ingestion", "bank-settlement"],
)
def daily_bank_settlement_ingestion():
    @task
    def check_input_file_exists() -> str:
        file_path = Path(INPUT_FILE_PATH)

        if not file_path.exists():
            raise AirflowFailException(f"Input file not found: {INPUT_FILE_PATH}")

        if file_path.stat().st_size == 0:
            raise AirflowFailException(f"Input file is empty: {INPUT_FILE_PATH}")

        return str(file_path)

    @task
    def clear_previous_file_load(file_path: str, **context) -> None:
        dag_id = context["dag"].dag_id
        source_file_name = Path(file_path).name

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        hook.run(
            """
            DELETE FROM staging.bank_settlements_raw
            WHERE source_file_name = %s
              AND airflow_dag_id = %s;
            """,
            parameters=(source_file_name, dag_id),
        )

    @task
    def load_csv_to_staging(file_path: str, **context) -> int:
        dag_id = context["dag"].dag_id
        run_id = context["run_id"]
        source_file_name = Path(file_path).name

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        insert_sql = """
            INSERT INTO staging.bank_settlements_raw (
                settlement_id,
                transaction_id,
                merchant_id,
                settlement_date,
                settlement_amount,
                currency,
                settlement_status,
                bank_reference,
                source_system,
                source_file_name,
                airflow_dag_id,
                airflow_run_id
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
        """

        rows_loaded = 0

        with open(file_path, mode="r", encoding="utf-8-sig", newline="") as csv_file:
            reader = csv.DictReader(csv_file)

            required_columns = {
                "settlement_id",
                "transaction_id",
                "merchant_id",
                "settlement_date",
                "settlement_amount",
                "currency",
                "settlement_status",
                "bank_reference",
                "source_system",
            }

            missing_columns = required_columns - set(reader.fieldnames or [])
            if missing_columns:
                raise AirflowFailException(
                    f"Missing required columns in {source_file_name}: {sorted(missing_columns)}"
                )

            for row in reader:
                hook.run(
                    insert_sql,
                    parameters=(
                        row["settlement_id"],
                        row["transaction_id"],
                        row["merchant_id"],
                        row["settlement_date"],
                        row["settlement_amount"],
                        row["currency"],
                        row["settlement_status"],
                        row["bank_reference"],
                        row["source_system"],
                        source_file_name,
                        dag_id,
                        run_id,
                    ),
                )
                rows_loaded += 1

        hook.run(
            """
            INSERT INTO audit.file_load_log (
                dag_id,
                run_id,
                file_name,
                source_system,
                rows_loaded,
                status,
                message
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s);
            """,
            parameters=(
                dag_id,
                run_id,
                source_file_name,
                SOURCE_SYSTEM,
                rows_loaded,
                "SUCCESS",
                "File loaded successfully into staging.bank_settlements_raw.",
            ),
        )

        return rows_loaded

    @task
    def validate_staging_data(rows_loaded: int, **context) -> None:
        dag_id = context["dag"].dag_id
        run_id = context["run_id"]

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        checks = [
            (
                "rows_loaded_greater_than_zero",
                "SELECT CASE WHEN %s > 0 THEN 0 ELSE 1 END;",
                (rows_loaded,),
                "No rows were loaded from the input file.",
            ),
            (
                "settlement_id_not_null",
                """
                SELECT COUNT(*)
                FROM staging.bank_settlements_raw
                WHERE airflow_run_id = %s
                  AND NULLIF(TRIM(settlement_id), '') IS NULL;
                """,
                (run_id,),
                "Some records have missing settlement_id.",
            ),
            (
                "transaction_id_not_null",
                """
                SELECT COUNT(*)
                FROM staging.bank_settlements_raw
                WHERE airflow_run_id = %s
                  AND NULLIF(TRIM(transaction_id), '') IS NULL;
                """,
                (run_id,),
                "Some records have missing transaction_id.",
            ),
            (
                "settlement_amount_positive",
                """
                SELECT COUNT(*)
                FROM staging.bank_settlements_raw
                WHERE airflow_run_id = %s
                  AND settlement_amount <= 0;
                """,
                (run_id,),
                "Some records have non-positive settlement_amount.",
            ),
            (
                "duplicate_settlement_id",
                """
                SELECT COUNT(*)
                FROM (
                    SELECT settlement_id
                    FROM staging.bank_settlements_raw
                    WHERE airflow_run_id = %s
                    GROUP BY settlement_id
                    HAVING COUNT(*) > 1
                ) duplicates;
                """,
                (run_id,),
                "Duplicate settlement_id values were found.",
            ),
        ]

        failed_checks = []

        for check_name, failed_count_sql, parameters, failure_message in checks:
            failed_count = hook.get_first(failed_count_sql, parameters=parameters)[0]
            status = "SUCCESS" if failed_count == 0 else "FAILED"
            message = "Check passed." if failed_count == 0 else failure_message

            hook.run(
                """
                INSERT INTO audit.data_quality_check (
                    dag_id,
                    run_id,
                    check_name,
                    status,
                    failed_count,
                    message
                )
                VALUES (%s, %s, %s, %s, %s, %s);
                """,
                parameters=(dag_id, run_id, check_name, status, failed_count, message),
            )

            if failed_count > 0:
                failed_checks.append(f"{check_name} failed_count={failed_count}")

        if failed_checks:
            raise AirflowFailException(
                "Data quality validation failed: " + "; ".join(failed_checks)
            )

    @task
    def upsert_core_bank_settlements(**context) -> int:
        dag_id = context["dag"].dag_id
        run_id = context["run_id"]

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        hook.run(
            """
            INSERT INTO core.bank_settlements (
                settlement_id,
                transaction_id,
                merchant_id,
                settlement_date,
                settlement_amount,
                currency,
                settlement_status,
                bank_reference,
                source_system,
                last_airflow_run_id
            )
            SELECT
                settlement_id,
                transaction_id,
                merchant_id,
                settlement_date,
                settlement_amount,
                currency,
                settlement_status,
                bank_reference,
                source_system,
                airflow_run_id
            FROM staging.bank_settlements_raw
            WHERE airflow_run_id = %s
            ON CONFLICT (settlement_id)
            DO UPDATE SET
                transaction_id = EXCLUDED.transaction_id,
                merchant_id = EXCLUDED.merchant_id,
                settlement_date = EXCLUDED.settlement_date,
                settlement_amount = EXCLUDED.settlement_amount,
                currency = EXCLUDED.currency,
                settlement_status = EXCLUDED.settlement_status,
                bank_reference = EXCLUDED.bank_reference,
                source_system = EXCLUDED.source_system,
                last_updated_at = CURRENT_TIMESTAMP,
                last_airflow_run_id = EXCLUDED.last_airflow_run_id;
            """,
            parameters=(run_id,),
        )

        rows_upserted = hook.get_first(
            """
            SELECT COUNT(*)
            FROM staging.bank_settlements_raw
            WHERE airflow_run_id = %s;
            """,
            parameters=(run_id,),
        )[0]

        hook.run(
            """
            INSERT INTO audit.pipeline_run_log (
                dag_id,
                task_id,
                run_id,
                status,
                message
            )
            VALUES (%s, %s, %s, %s, %s);
            """,
            parameters=(
                dag_id,
                "upsert_core_bank_settlements",
                run_id,
                "SUCCESS",
                f"Upserted {rows_upserted} records into core.bank_settlements.",
            ),
        )

        return rows_upserted

    file_path = check_input_file_exists()
    clear_previous_file_load(file_path)
    rows_loaded = load_csv_to_staging(file_path)
    validation = validate_staging_data(rows_loaded)
    upserted_rows = upsert_core_bank_settlements()

    validation >> upserted_rows


daily_bank_settlement_ingestion()