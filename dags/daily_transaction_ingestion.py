from __future__ import annotations

import csv
from datetime import datetime
from pathlib import Path

from airflow.decorators import dag, task
from airflow.exceptions import AirflowFailException
from airflow.providers.postgres.hooks.postgres import PostgresHook


RECON_POSTGRES_CONN_ID = "recon_postgres"

INPUT_FILE_PATH = "/opt/airflow/data/input/internal_transactions_2026_05_05.csv"
SOURCE_SYSTEM = "INTERNAL_CORE"


@dag(
    dag_id="daily_transaction_ingestion",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["reconciliation", "ingestion", "transactions"],
)
def daily_transaction_ingestion():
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
            DELETE FROM staging.internal_transactions_raw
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
            INSERT INTO staging.internal_transactions_raw (
                transaction_id,
                merchant_id,
                customer_id,
                transaction_date,
                amount,
                currency,
                status,
                payment_method,
                source_system,
                source_file_name,
                airflow_dag_id,
                airflow_run_id
            )
            VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            );
        """

        rows_loaded = 0

        with open(file_path, mode="r", encoding="utf-8-sig", newline="") as csv_file:
            reader = csv.DictReader(csv_file)

            required_columns = {
                "transaction_id",
                "merchant_id",
                "customer_id",
                "transaction_date",
                "amount",
                "currency",
                "status",
                "payment_method",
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
                        row["transaction_id"],
                        row["merchant_id"],
                        row["customer_id"],
                        row["transaction_date"],
                        row["amount"],
                        row["currency"],
                        row["status"],
                        row["payment_method"],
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
                "File loaded successfully into staging.internal_transactions_raw.",
            ),
        )

        return rows_loaded

    @task
    def validate_staging_data(rows_loaded: int, **context) -> None:
        dag_id = context["dag"].dag_id
        run_id = context["run_id"]

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        checks = [
            {
                "check_name": "rows_loaded_greater_than_zero",
                "failed_count_sql": """
                    SELECT CASE WHEN %s > 0 THEN 0 ELSE 1 END;
                """,
                "parameters": (rows_loaded,),
                "failure_message": "No rows were loaded from the input file.",
            },
            {
                "check_name": "transaction_id_not_null",
                "failed_count_sql": """
                    SELECT COUNT(*)
                    FROM staging.internal_transactions_raw
                    WHERE airflow_run_id = %s
                      AND NULLIF(TRIM(transaction_id), '') IS NULL;
                """,
                "parameters": (run_id,),
                "failure_message": "Some records have missing transaction_id.",
            },
            {
                "check_name": "amount_positive",
                "failed_count_sql": """
                    SELECT COUNT(*)
                    FROM staging.internal_transactions_raw
                    WHERE airflow_run_id = %s
                      AND amount <= 0;
                """,
                "parameters": (run_id,),
                "failure_message": "Some records have non-positive amount.",
            },
            {
                "check_name": "currency_not_null",
                "failed_count_sql": """
                    SELECT COUNT(*)
                    FROM staging.internal_transactions_raw
                    WHERE airflow_run_id = %s
                      AND NULLIF(TRIM(currency), '') IS NULL;
                """,
                "parameters": (run_id,),
                "failure_message": "Some records have missing currency.",
            },
            {
                "check_name": "duplicate_transaction_id",
                "failed_count_sql": """
                    SELECT COUNT(*)
                    FROM (
                        SELECT transaction_id
                        FROM staging.internal_transactions_raw
                        WHERE airflow_run_id = %s
                        GROUP BY transaction_id
                        HAVING COUNT(*) > 1
                    ) duplicates;
                """,
                "parameters": (run_id,),
                "failure_message": "Duplicate transaction_id values were found.",
            },
        ]

        failed_checks = []

        for check in checks:
            failed_count = hook.get_first(
                check["failed_count_sql"],
                parameters=check["parameters"],
            )[0]

            status = "SUCCESS" if failed_count == 0 else "FAILED"
            message = "Check passed." if failed_count == 0 else check["failure_message"]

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
                parameters=(
                    dag_id,
                    run_id,
                    check["check_name"],
                    status,
                    failed_count,
                    message,
                ),
            )

            if failed_count > 0:
                failed_checks.append(
                    f"{check['check_name']} failed_count={failed_count}"
                )

        if failed_checks:
            raise AirflowFailException(
                "Data quality validation failed: " + "; ".join(failed_checks)
            )

    @task
    def upsert_core_internal_transactions(**context) -> int:
        run_id = context["run_id"]

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        sql = """
            INSERT INTO core.internal_transactions (
                transaction_id,
                merchant_id,
                customer_id,
                transaction_date,
                amount,
                currency,
                status,
                payment_method,
                source_system,
                last_airflow_run_id
            )
            SELECT
                transaction_id,
                merchant_id,
                customer_id,
                transaction_date,
                amount,
                currency,
                status,
                payment_method,
                source_system,
                airflow_run_id
            FROM staging.internal_transactions_raw
            WHERE airflow_run_id = %s
            ON CONFLICT (transaction_id)
            DO UPDATE SET
                merchant_id = EXCLUDED.merchant_id,
                customer_id = EXCLUDED.customer_id,
                transaction_date = EXCLUDED.transaction_date,
                amount = EXCLUDED.amount,
                currency = EXCLUDED.currency,
                status = EXCLUDED.status,
                payment_method = EXCLUDED.payment_method,
                source_system = EXCLUDED.source_system,
                last_updated_at = CURRENT_TIMESTAMP,
                last_airflow_run_id = EXCLUDED.last_airflow_run_id;
        """

        hook.run(sql, parameters=(run_id,))

        rows_in_run = hook.get_first(
            """
            SELECT COUNT(*)
            FROM staging.internal_transactions_raw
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
                context["dag"].dag_id,
                "upsert_core_internal_transactions",
                run_id,
                "SUCCESS",
                f"Upserted {rows_in_run} records into core.internal_transactions.",
            ),
        )

        return rows_in_run


    file_path = check_input_file_exists()
    clear_previous_file_load(file_path)
    rows_loaded = load_csv_to_staging(file_path)
    validation = validate_staging_data(rows_loaded)
    upserted_rows = upsert_core_internal_transactions()

    validation >> upserted_rows

daily_transaction_ingestion()