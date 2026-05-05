from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator


with DAG(
    dag_id="daily_enterprise_reconciliation_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["reconciliation", "master", "enterprise-pipeline"],
) as dag:
    start = EmptyOperator(task_id="start")

    trigger_internal_transactions_ingestion = TriggerDagRunOperator(
        task_id="trigger_internal_transactions_ingestion",
        trigger_dag_id="daily_transaction_ingestion",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,
    )

    trigger_bank_settlement_ingestion = TriggerDagRunOperator(
        task_id="trigger_bank_settlement_ingestion",
        trigger_dag_id="daily_bank_settlement_ingestion",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,
    )

    trigger_transaction_reconciliation = TriggerDagRunOperator(
        task_id="trigger_transaction_reconciliation",
        trigger_dag_id="daily_transaction_reconciliation",
        wait_for_completion=True,
        poke_interval=10,
        allowed_states=["success"],
        failed_states=["failed"],
        reset_dag_run=True,
    )

    end = EmptyOperator(task_id="end")

    (
        start
        >> trigger_internal_transactions_ingestion
        >> trigger_bank_settlement_ingestion
        >> trigger_transaction_reconciliation
        >> end
    )