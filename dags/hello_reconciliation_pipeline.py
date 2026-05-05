from __future__ import annotations

from datetime import datetime

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


RECON_POSTGRES_CONN_ID = "recon_postgres"


@dag(
    dag_id="hello_reconciliation_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["reconciliation", "demo", "audit"],
)
def hello_reconciliation_pipeline():
    @task
    def write_start_audit_log(**context):
        dag_id = context["dag"].dag_id
        run_id = context["run_id"]

        hook = PostgresHook(postgres_conn_id=RECON_POSTGRES_CONN_ID)

        sql = """
            INSERT INTO audit.pipeline_run_log (
                dag_id,
                task_id,
                run_id,
                status,
                message
            )
            VALUES (
                %s,
                %s,
                %s,
                %s,
                %s
            );
        """

        hook.run(
            sql,
            parameters=(
                dag_id,
                "write_start_audit_log",
                run_id,
                "SUCCESS",
                "Hello from enterprise reconciliation pipeline.",
            ),
        )

    write_start_audit_log()


hello_reconciliation_pipeline()