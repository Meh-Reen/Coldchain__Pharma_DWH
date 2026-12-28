import pathlib, sys
from datetime import datetime, timedelta

try:                                    # Airflow 3
    from airflow.sdk import DAG
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:                     # Airflow 2.x
    from airflow import DAG
    from airflow.operators.bash import BashOperator

PROJECT = pathlib.Path.home() / "phase3"

with DAG("sdi_traceability_pipeline", start_date=datetime(2026, 1, 1), schedule=timedelta(minutes=5),
         catchup=False, max_active_runs=1, dagrun_timeout=timedelta(minutes=20),
         default_args={"retries": 1, "retry_delay": timedelta(seconds=30),
                       "execution_timeout": timedelta(minutes=10)}) as dag:
    load = BashOperator(task_id="load_and_validate", bash_command=f"{sys.executable} {PROJECT}/pipeline.py load")
    publish = BashOperator(task_id="publish_to_postgres", bash_command=f"{sys.executable} {PROJECT}/pipeline.py publish")
    load >> publish
