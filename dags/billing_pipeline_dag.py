"""
Apache Airflow DAG – AI Inference Billing Data Warehouse
=========================================================
This DAG orchestrates the full Medallion Architecture pipeline
on a daily schedule.

Tools demonstrated:
  - DAG definition with schedule and default_args
  - PythonOperator  – for Python-based ETL steps
  - BashOperator    – for dbt model runs
  - TaskGroup       – to visually group Bronze / Silver / Gold tasks
  - XComs           – to pass row counts between tasks for logging
  - Data quality gate – pipeline stops if quality checks fail

Pipeline execution order:
  [generate_data]
       |
   ┌───┴──────────────────────────────────────────────┐
   │                  BRONZE LAYER                    │
   │  ingest_users  ingest_api_keys  ingest_models    │
   │  ingest_subscription_changes  ingest_request_logs│
   └───┬──────────────────────────────────────────────┘
       |
   ┌───┴──────────────────────────────────────────────┐
   │                  SILVER LAYER                    │
   │       deduplicate_events    build_scd2           │
   └───┬──────────────────────────────────────────────┘
       |
   ┌───┴──────────────────────────────────────────────┐
   │                   GOLD LAYER                     │
   │  daily_billing  monthly_invoice  model_report    │
   │                 platform_kpis                    │
   └───┬──────────────────────────────────────────────┘
       |
  [data_quality_gate]  ← fails DAG if any check fails
       |
  [notify_success]     ← send Slack alert (prod) / log message (dev)
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.task_group import TaskGroup

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src.utils.spark_session import get_config
from src.utils.db_session import get_connection
from src.generators.data_generator import AIInferenceDataGenerator
from src.bronze.ingest import BronzeIngestion
from src.silver.transform import SilverTransform
from src.gold.aggregate import GoldAggregate
from src.utils.data_quality import DataQualityChecker


# ── Default arguments applied to every task ──────────────────────────
default_args = {
    "owner":            "data-engineering-team",
    "depends_on_past":  False,
    "email":            ["data-alerts@yourcompany.com"],
    "email_on_failure": True,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}


# ── DAG definition ────────────────────────────────────────────────────
with DAG(
    dag_id="ai_inference_billing_pipeline",
    description="Daily ETL pipeline: Raw logs → Bronze → Silver → Gold",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule="0 2 * * *",   # Run every day at 2:00 AM UTC
    catchup=False,
    tags=["medallion", "billing", "duckdb", "dbt"],
) as dag:

    # ── Task callables ────────────────────────────────────────────────

    def _generate_data(**ctx):
        config = get_config()
        gen = AIInferenceDataGenerator(config)
        paths = gen.generate_all()
        # Push file paths to XCom so downstream tasks can reference them
        ctx["ti"].xcom_push(key="raw_paths", value=paths)

    def _bronze_ingest(**ctx):
        config = get_config()
        con = get_connection(config)
        bronze = BronzeIngestion(con, config)
        counts = bronze.ingest_all()
        con.close()
        ctx["ti"].xcom_push(key="bronze_counts", value=counts)

    def _silver_request_events(**ctx):
        config = get_config()
        con = get_connection(config)
        silver = SilverTransform(con, config)
        n = silver.transform_request_events()
        con.close()
        return n

    def _silver_scd2(**ctx):
        config = get_config()
        con = get_connection(config)
        silver = SilverTransform(con, config)
        n = silver.build_user_subscription_scd2()
        con.close()
        return n

    def _gold_daily_billing(**ctx):
        config = get_config()
        con = get_connection(config)
        n = GoldAggregate(con, config).build_daily_billing()
        con.close()
        return n

    def _gold_monthly_invoice(**ctx):
        config = get_config()
        con = get_connection(config)
        n = GoldAggregate(con, config).build_monthly_invoice()
        con.close()
        return n

    def _gold_model_report(**ctx):
        config = get_config()
        con = get_connection(config)
        n = GoldAggregate(con, config).build_model_usage_report()
        con.close()
        return n

    def _gold_platform_kpis(**ctx):
        config = get_config()
        con = get_connection(config)
        n = GoldAggregate(con, config).build_platform_kpis()
        con.close()
        return n

    def _data_quality_gate(**ctx):
        """Fail the DAG if any quality check does not pass."""
        config = get_config()
        con = get_connection(config)
        checker = DataQualityChecker(con, config)
        results = checker.run_all()
        con.close()
        failures = [r for r in results if r["status"] == "FAIL"]
        if failures:
            raise ValueError(
                f"Data quality gate FAILED: {len(failures)} checks failed → {failures}"
            )
        print(f"Quality gate PASSED: {len(results)}/{len(results)} checks OK")

    def _notify_success(**ctx):
        dag_run = ctx.get("dag_run")
        run_id  = dag_run.run_id if dag_run else "manual"
        print(f"[NOTIFY] Pipeline succeeded. Run ID: {run_id}")
        # In production: send Slack/PagerDuty/email notification here

    # ── Task definitions ──────────────────────────────────────────────

    generate_data = PythonOperator(
        task_id="generate_data",
        python_callable=_generate_data,
    )

    with TaskGroup("bronze_layer") as bronze_group:
        ingest_bronze = PythonOperator(
            task_id="ingest_all_sources",
            python_callable=_bronze_ingest,
        )

    with TaskGroup("silver_layer") as silver_group:
        deduplicate_events = PythonOperator(
            task_id="deduplicate_and_enrich_events",
            python_callable=_silver_request_events,
        )
        build_scd2 = PythonOperator(
            task_id="build_user_subscription_scd2",
            python_callable=_silver_scd2,
        )
        # Both Silver tasks can run in parallel
        [deduplicate_events, build_scd2]

    with TaskGroup("gold_layer") as gold_group:
        daily_billing = PythonOperator(
            task_id="daily_billing_summary",
            python_callable=_gold_daily_billing,
        )
        monthly_invoice = PythonOperator(
            task_id="monthly_invoice",
            python_callable=_gold_monthly_invoice,
        )
        model_report = PythonOperator(
            task_id="model_usage_report",
            python_callable=_gold_model_report,
        )
        platform_kpis = PythonOperator(
            task_id="platform_kpis",
            python_callable=_gold_platform_kpis,
        )
        # All four Gold tasks can run in parallel after Silver
        [daily_billing, monthly_invoice, model_report, platform_kpis]

    # Optional: run dbt tests on the Gold layer
    dbt_test = BashOperator(
        task_id="dbt_test_gold_models",
        bash_command="cd dbt_project && dbt test --select tag:gold",
    )

    quality_gate = PythonOperator(
        task_id="data_quality_gate",
        python_callable=_data_quality_gate,
    )

    notify = PythonOperator(
        task_id="notify_success",
        python_callable=_notify_success,
    )

    # ── Task dependencies (the pipeline flow) ─────────────────────────
    generate_data >> bronze_group >> silver_group >> gold_group >> dbt_test >> quality_gate >> notify
