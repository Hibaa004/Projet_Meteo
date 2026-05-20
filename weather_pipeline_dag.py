from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from datetime import datetime, timedelta

from silver_transform import run_silver_pipeline
from gold_transform import run_gold_pipeline
from quality_checks import run_quality_checks

default_args = {
    "owner": "emsi",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}

with DAG(
    dag_id="weather_pipeline",
    description="Pipeline météo : Bronze → Silver → Gold → QC",
    schedule="0 6 * * *",
    start_date=datetime(2026, 4, 1),
    catchup=False,
    default_args=default_args,
    tags=["emsi", "meteo", "etl"],
) as dag:

    t1 = PythonOperator(
        task_id="silver_transformation",
        python_callable=run_silver_pipeline,
    )

    t2 = PythonOperator(
        task_id="gold_enrichissement",
        python_callable=run_gold_pipeline,
    )

    t3 = PythonOperator(
        task_id="quality_checks",
        python_callable=run_quality_checks,
    )

    t1 >> t2 >> t3
