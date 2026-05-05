from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


RECON_POSTGRES_CONN_ID = "recon_postgres"
RECONCILIATION_DATE = "2026-05-05"


@dag(
    dag_id="daily_transaction_reconciliation",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["reconciliation", "matching", "transactions"],
)
def daily_transaction_reconciliation():
    @task
    def clear_previous_reconciliation_results(**context) -> None:
        run_id = context["run_id"]
        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        hook.run(
            """
            DELETE FROM recon.transaction_match_result
            WHERE reconciliation_date = %s;
            """,
            parameters=(RECONCILIATION_DATE,),
        )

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
                "clear_previous_reconciliation_results",
                run_id,
                "SUCCESS",
                f"Cleared reconciliation results for {RECONCILIATION_DATE}.",
            ),
        )

    @task
    def run_transaction_matching(**context) -> int:
        run_id = context["run_id"]
        dag_id = context["dag"].dag_id

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        reconciliation_sql = """
            INSERT INTO recon.transaction_match_result (
                reconciliation_date,
                transaction_id,
                settlement_id,
                merchant_id,
                internal_amount,
                settlement_amount,
                internal_currency,
                settlement_currency,
                internal_status,
                settlement_status,
                match_status,
                exception_reason,
                airflow_run_id
            )
            SELECT
                %s::date AS reconciliation_date,
                COALESCE(i.transaction_id, b.transaction_id) AS transaction_id,
                b.settlement_id,
                COALESCE(i.merchant_id, b.merchant_id) AS merchant_id,
                i.amount AS internal_amount,
                b.settlement_amount,
                i.currency AS internal_currency,
                b.currency AS settlement_currency,
                i.status AS internal_status,
                b.settlement_status,
                CASE
                    WHEN i.transaction_id IS NULL
                        THEN 'BANK_ONLY'
                    WHEN b.transaction_id IS NULL
                        THEN 'INTERNAL_ONLY'
                    WHEN i.amount <> b.settlement_amount
                        THEN 'AMOUNT_MISMATCH'
                    WHEN i.currency <> b.currency
                        THEN 'CURRENCY_MISMATCH'
                    ELSE 'MATCHED'
                END AS match_status,
                CASE
                    WHEN i.transaction_id IS NULL
                        THEN 'Settlement exists in bank file, but internal transaction is missing.'
                    WHEN b.transaction_id IS NULL
                        THEN 'Internal transaction exists, but bank settlement is missing.'
                    WHEN i.amount <> b.settlement_amount
                        THEN 'Internal amount does not match bank settlement amount.'
                    WHEN i.currency <> b.currency
                        THEN 'Internal currency does not match bank settlement currency.'
                    ELSE NULL
                END AS exception_reason,
                %s AS airflow_run_id
            FROM core.internal_transactions i
            FULL OUTER JOIN core.bank_settlements b
                ON b.transaction_id = i.transaction_id
            WHERE
                i.transaction_date = %s::date
                OR b.settlement_date = (%s::date + INTERVAL '1 day');
        """

        hook.run(
            reconciliation_sql,
            parameters=(
                RECONCILIATION_DATE,
                run_id,
                RECONCILIATION_DATE,
                RECONCILIATION_DATE,
            ),
        )

        result_count = hook.get_first(
            """
            SELECT COUNT(*)
            FROM recon.transaction_match_result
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
                "run_transaction_matching",
                run_id,
                "SUCCESS",
                f"Created {result_count} reconciliation result records.",
            ),
        )

        return result_count

    @task
    def summarize_reconciliation_results(result_count: int, **context) -> None:
        run_id = context["run_id"]
        dag_id = context["dag"].dag_id

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        summary_rows = hook.get_records(
            """
            SELECT
                match_status,
                COUNT(*) AS record_count
            FROM recon.transaction_match_result
            WHERE airflow_run_id = %s
            GROUP BY match_status
            ORDER BY match_status;
            """,
            parameters=(run_id,),
        )

        summary_text = "; ".join(
            f"{match_status}={record_count}"
            for match_status, record_count in summary_rows
        )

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
                "summarize_reconciliation_results",
                run_id,
                "SUCCESS",
                f"Reconciliation completed. Total={result_count}. {summary_text}",
            ),
        )

    @task
    def build_reconciliation_marts(**context) -> None:
        run_id = context["run_id"]
        dag_id = context["dag"].dag_id

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        hook.run(
            """
            DELETE FROM mart.reconciliation_exceptions_report
            WHERE reconciliation_date = %s::date;
            """,
            parameters=(RECONCILIATION_DATE,),
        )

        hook.run(
            """
            INSERT INTO mart.daily_reconciliation_summary (
                summary_date,
                match_status,
                record_count,
                total_internal_amount,
                total_settlement_amount,
                last_updated_at
            )
            SELECT
                reconciliation_date AS summary_date,
                match_status,
                COUNT(*) AS record_count,
                COALESCE(SUM(internal_amount), 0) AS total_internal_amount,
                COALESCE(SUM(settlement_amount), 0) AS total_settlement_amount,
                CURRENT_TIMESTAMP AS last_updated_at
            FROM recon.transaction_match_result
            WHERE reconciliation_date = %s::date
            GROUP BY reconciliation_date, match_status
            ON CONFLICT (summary_date, match_status)
            DO UPDATE SET
                record_count = EXCLUDED.record_count,
                total_internal_amount = EXCLUDED.total_internal_amount,
                total_settlement_amount = EXCLUDED.total_settlement_amount,
                last_updated_at = CURRENT_TIMESTAMP;
            """,
            parameters=(RECONCILIATION_DATE,),
        )

        hook.run(
            """
            INSERT INTO mart.reconciliation_exceptions_report (
                reconciliation_date,
                transaction_id,
                settlement_id,
                merchant_id,
                internal_amount,
                settlement_amount,
                internal_currency,
                settlement_currency,
                match_status,
                exception_reason
            )
            SELECT
                reconciliation_date,
                transaction_id,
                settlement_id,
                merchant_id,
                internal_amount,
                settlement_amount,
                internal_currency,
                settlement_currency,
                match_status,
                exception_reason
            FROM recon.transaction_match_result
            WHERE reconciliation_date = %s::date
              AND match_status <> 'MATCHED';
            """,
            parameters=(RECONCILIATION_DATE,),
        )

        exception_count = hook.get_first(
            """
            SELECT COUNT(*)
            FROM mart.reconciliation_exceptions_report
            WHERE reconciliation_date = %s::date;
            """,
            parameters=(RECONCILIATION_DATE,),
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
                "build_reconciliation_marts",
                run_id,
                "SUCCESS",
                f"Built reconciliation marts. Exception records={exception_count}.",
            ),
        )


    clear_task = clear_previous_reconciliation_results()
    match_count = run_transaction_matching()
    summary = summarize_reconciliation_results(match_count)
    marts = build_reconciliation_marts()

    clear_task >> match_count >> summary >> marts
    

daily_transaction_reconciliation()