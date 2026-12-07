# Phase 2: Inventory, Expiry & Replenishment Data Mart

Course: Data Analytics & Warehousing (CSE 609), Dr Tariq Mahmood

**Group members:** Mehreen Faisal (36221), Areesha Zubair (36231)

**Demo video, Phase 2 (two refreshes):** https://drive.google.com/file/d/1Z-C72bD6SLdG9grCDOgGzFTSSaOW3Y5v/view?usp=sharing

## What is in this folder

| Folder | Content |
|---|---|
| `excel/` | `Phase.2.DWH.Excel.xlsx`, `Phase.2.BI.Excel.xlsx` |
| `bi/` | Power BI file `Phase2_Inventory_BI_v2.pbix` (3 pages: Stockout vs Overstock Monitor, Near Expiry Risk Matrix, FEFO Compliance) |
| `docs/` | `Phase.2.Report.pdf`, `phase2_star_schema.png` |
| `code/` | Read-only copy of the Phase 2 scripts and DAG (working versions are in `scripts/` and `dags/`) |
| `video/` | Demo video link (Google Drive, see above) |
| `screenshots/` | Grafana and Power BI screenshots used in the report |

Code is shared with Phase 1 and lives in the repo root because the scripts resolve paths relative to `scripts/`:

| File | Purpose |
|---|---|
| `scripts/inventory_generator.py <1\|2\|3>` | Writes refresh CSVs to `data/incoming` (refresh 1 = Jan-Mar 2026, 2 = Apr-Jun, 3 = Jul-Sep) |
| `scripts/ingest.py` | Loads manufacturing, delivery and warehouse CSVs into Postgres `stg` (incremental, rejects logged) |
| `scripts/build_inventory_mart.py` | Builds the three facts in DuckDB (`data/warehouse.duckdb`), logs each step to `etl_dwh_log` |
| `scripts/query_layer_inventory.py` | Indexes, summary tables, query timings (baseline vs optimised), Parquet export partitioned by year/month |
| `scripts/publish_to_postgres.py` | Publishes the `dwh` schema to Postgres for Power BI |
| `scripts/load_monitoring.py` | Loads ETL and query logs into `monitor.*` for Grafana |
| `dags/sdi_inventory_pipeline.py` | Airflow DAG running all of the above |

## How to run

1. Set the Postgres password: `$env:PG_PASSWORD = Read-Host` (PowerShell) or `export PG_PASSWORD=...` (WSL).
2. Start Airflow in WSL: `source ~/airflow-venv/bin/activate`, then `airflow standalone`, open http://localhost:8080.
3. Trigger `sdi_inventory_pipeline` with config `refresh` = 1, then again with `refresh` = 2.
4. Refresh Power BI (Home > Refresh) and open Grafana (http://localhost:3000, dashboards Batch Ingestion, Streaming, Storage, Query Execution).

To run without Airflow: `python scripts/inventory_generator.py 1`, then `ingest.py` for each of the three files, `build_inventory_mart.py`, `query_layer_inventory.py`, `publish_to_postgres.py`, `load_monitoring.py`.

## Assumptions

- Data is synthetic. Three quarterly refreshes are generated on top of about 36 months of history.
- "Real-time" means one refresh per Airflow run. The streaming dashboard is driven by a simulator.
- FEFO compliance uses the flag from the warehouse source file.
- DuckDB has no table partitions, so "partition by SnapshotDate" is implemented as clustering by date key plus a Parquet export partitioned by year/month.

## Demo videos for all phases

| Video | Link |
|---|---|
| Phase 1 demo video | https://drive.google.com/file/d/1Q38kpiDYqMACs55ssaEwmwAFxXikdaOT/view?usp=drive_link |
| Phase 1 BI demo video (Power BI) | https://drive.google.com/file/d/1J6iDlI_Ag48E0e0qDpDweVbM4LpNUhh9/view?usp=drive_link |
| Phase 2 demo video (two refreshes) | https://drive.google.com/file/d/1Z-C72bD6SLdG9grCDOgGzFTSSaOW3Y5v/view?usp=sharing |
