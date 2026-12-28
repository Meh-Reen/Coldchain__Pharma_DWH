# Phase 3: End-to-End Traceability & Cold Chain Performance

Course: Data Analytics & Warehousing (CSE 609), Dr Tariq Mahmood
Group: Mehreen Faisal, Areesha Zubair

## Deliverables
| Item | File |
|---|---|
| Report | docs/Phase.3.Report.pdf |
| DWH Excel | excel/Phase.3.DWH.Excel.xlsx |
| BI Excel | excel/Phase.3.BI.Excel.xlsx |
| Power BI file | bi/ (add the .pbix) |
| Star schema | docs/phase3_star_schema.png |
| Code | code/ (generator.py, pipeline.py, dags/traceability_dag.py) |
| Demo video | https://drive.google.com/file/d/1Vw121Zcy4KXlpsRGUxlExEnnnFTXLONR/view?usp=sharing |

## What it does
generator.py replays the IoT file as a live stream (files dropped into landing/). The Airflow DAG sdi_traceability_pipeline runs every 5 minutes: load_and_validate (pipeline.py load: range validation against the medicine limits, hourly thermal exposure, lot traceability) then publish_to_postgres. Power BI reads PostgreSQL; Grafana reads monitor_batch.

## Run guide
Set the database password first in every Ubuntu window (it is not stored in the repo):

    export PG_PASSWORD='your-postgres-password'

Then follow the steps below (the password in the ALTER USER line must be the same value).



## Once
    mkdir -p ~/phase3 && cd ~/phase3
    sudo apt install -y unzip && unzip /mnt/c/Users/<windows-user>/Downloads/phase3_pipeline.zip -d ~/phase3
    cp /mnt/c/Users/<windows-user>/Downloads/0[12347]_*.csv data/
    source ~/airflow-venv/bin/activate
    pip install duckdb psycopg2-binary
    sudo systemctl start postgresql
    sudo -u postgres psql -c "ALTER USER postgres PASSWORD '$PG_PASSWORD';" -c "CREATE DATABASE pharma;"

## First load (most of the history)
    python generator.py 270000
    python pipeline.py load
    python pipeline.py publish

## Airflow
    mkdir -p ~/airflow/dags && cp dags/traceability_dag.py ~/airflow/dags/
    airflow standalone   # started from a window where PG_PASSWORD is exported
Open http://localhost:8080 and switch on sdi_traceability_pipeline.

## The 2 refreshes (second Ubuntu window)
    cd ~/phase3 && source ~/airflow-venv/bin/activate
    python generator.py 10000      # wait for the DAG run, then Refresh in Power BI
    python generator.py 999999     # wait again, then Refresh again

## Start over
    rm -f warehouse.duckdb generator.offset landing/* processed/*
    sudo -u postgres psql -c "DROP DATABASE pharma;" -c "CREATE DATABASE pharma;"

## Grafana (PostgreSQL data source: localhost:5432, database pharma, TLS disabled)
Rows per micro-batch (bar chart):
    SELECT loadedat AS time, rowsloaded, latearrivals, mismatches FROM monitor_batch ORDER BY 1;
Average latency (seconds):
    SELECT loadedat AS time, avglatencysec FROM monitor_batch ORDER BY 1;
Set the dashboard time range to the last 24 hours.
