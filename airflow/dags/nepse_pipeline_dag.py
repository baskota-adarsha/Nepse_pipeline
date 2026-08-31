import os
import sys
from datetime import datetime,timedelta
from airflow import  DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
PROJECT_ROOT = "/mnt/c/Users/AdarshaB/Desktop/nepse pipeline"
INGESTION_DIR=f"{PROJECT_ROOT}/ingestion"
DBT_DIR=f"{PROJECT_ROOT}/dbt_project"

sys.path.append(INGESTION_DIR)
default_args={
    "owner":"adarsha",
    "depends_on_past":False,
    "retries":2,
    "retry_delay":timedelta(minutes=5),

}

with DAG(
dag_id="nepse_daily_pipeline",
default_args=default_args,
description="Ingest NEPSE daily prices, transform with dbt, run data quality tests",
schedule_interval="0 16 * * 1,2,3,4,5",
start_date=datetime(2026,1,1),
catchup=False,
 tags=["nepse"],
) as dag:

    def _run_ingestion(**context):

        from fetch_nepse_data import execute_pipeline
        execute_pipeline(business_date=None)

    ingest_task=PythonOperator(
     task_id="ingest_raw_prices",
     python_callable=_run_ingestion

    )

    dbt_env = f"export DBT_PROFILES_DIR='{DBT_DIR}' &&"

    dbt_run_task=BashOperator(
    task_id="dbt_run",
    bash_command=f"{dbt_env} cd '{DBT_DIR}' && dbt run"
    )

    dbt_test_task = BashOperator(
        task_id="dbt_test",
        bash_command=f"{dbt_env} cd '{DBT_DIR}' && dbt test",
    )
    ingest_task >> dbt_run_task >> dbt_test_task