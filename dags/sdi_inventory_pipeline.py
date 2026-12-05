"""
sdi_inventory_pipeline.py - Airflow DAG for the Phase 2 Inventory, Expiry & Replenishment mart.

Airflow runs inside WSL (Ubuntu); every task calls the project's Windows Python, where
Postgres and DuckDB live, so the scripts run unchanged (same pattern as the Phase 1 DAG).

    generate_inventory_data -> ingest_manufacturing -> ingest_delivery -> ingest_warehouse
                            -> build_inventory_mart -> run_inventory_queries
                            -> publish_to_postgres -> load_monitoring
    generate_inventory_data -> stream_simulation   (keeps the Grafana streaming dashboard moving)

Trigger with config {"refresh": 1} (Jan-Mar 2026) or {"refresh": 2} (Apr-Jun 2026), then {"refresh": 3}.
Run each refresh once: it adds new batches, shipment lines and warehouse lots, and the
dashboards change. Requires PG_PASSWORD to be exported where Airflow was started.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PROJECT = "/mnt/c/Users/23amy/pharma-dwh"
PYTHON = "/mnt/c/Users/23amy/AppData/Local/Python/pythoncore-3.15-64/python.exe"
CMD = 'export WSLENV="PG_PASSWORD:$WSLENV"; cd {proj} && "{py}" scripts/{script}'
REFRESH = "{{ params.refresh }}"


def cmd(script):
    return CMD.format(proj=PROJECT, py=PYTHON, script=script)


default_args = {"owner": "sdi_team", "retries": 1, "retry_delay": timedelta(minutes=1)}

with DAG(
    dag_id="sdi_inventory_pipeline",
    description="Phase 2: generate refresh -> staging -> inventory star schema -> summaries -> Power BI",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    params={"refresh": Param(1, type="integer", minimum=1, maximum=3,
                             description="1 = Jan-Mar 2026, 2 = Apr-Jun 2026, 3 = Jul-Sep 2026")},
    tags=["sdi", "phase2", "inventory"],
) as dag:

    generate = BashOperator(task_id="generate_inventory_data",
                            bash_command=cmd("inventory_generator.py " + REFRESH))

    ingest_man = BashOperator(
        task_id="ingest_manufacturing",
        bash_command=cmd("ingest.py data/incoming/02_manufacturing_data_refresh" + REFRESH + ".csv"))
    ingest_del = BashOperator(
        task_id="ingest_delivery",
        bash_command=cmd("ingest.py data/incoming/03_manufacturer_delivery_data_refresh" + REFRESH + ".csv"))
    ingest_wh = BashOperator(
        task_id="ingest_warehouse",
        bash_command=cmd("ingest.py data/incoming/04_warehouse_data_refresh" + REFRESH + ".csv"))

    stream = BashOperator(task_id="stream_simulation",
                          bash_command=cmd("stream_simulator.py --seconds 30 --rate 40"))

    build = BashOperator(task_id="build_inventory_mart", bash_command=cmd("build_inventory_mart.py"))
    queries = BashOperator(task_id="run_inventory_queries", bash_command=cmd("query_layer_inventory.py"))
    publish = BashOperator(task_id="publish_to_postgres", bash_command=cmd("publish_to_postgres.py"))
    monitor = BashOperator(task_id="load_monitoring", bash_command=cmd("load_monitoring.py"))

    generate >> ingest_man >> ingest_del >> ingest_wh >> build >> queries >> publish >> monitor
    generate >> stream
