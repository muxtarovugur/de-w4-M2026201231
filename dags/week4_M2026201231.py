# dags/week4_M2026201231.py
from datetime import datetime, timedelta
import sys
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

PROJECT_ROOT = str(Path(__file__).resolve().parent.parent)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from src.extract import extract_day
from src.transform import transform_day
from src.load import load_gold_upsert

default_args = {
    "owner": "M2026201231",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="week4_M2026201231",
    default_args=default_args,
    description="Idempotent ETL pipeline from unreliable mock API",
    schedule="@daily",
    start_date=datetime(2026, 11, 1),
    end_date=datetime(2026, 11, 7),
    catchup=False,
    tags=["week4", "M2026201231"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract",
        python_callable=extract_day,
        op_kwargs={"day": "{{ ds }}"},
    )

    t_transform = PythonOperator(
        task_id="transform",
        python_callable=transform_day,
        op_kwargs={"day": "{{ ds }}"},
    )

    t_load = PythonOperator(
        task_id="load",
        python_callable=load_gold_upsert,
        op_kwargs={"day": "{{ ds }}"},
    )

    t_extract >> t_transform >> t_load
