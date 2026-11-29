"""
publish_to_postgres.py - copies the DuckDB star schema into Postgres (schema dwh)
so that BI tools (Power BI) can read it and refresh after every pipeline run.

Usage:
    $env:PG_PASSWORD = "your_password"
    python scripts\publish_to_postgres.py
"""
import time

import duckdb
from sqlalchemy import create_engine, text

import ingest  # database settings (DB_URL)

DUCKDB_FILE = "data/warehouse.duckdb"
TARGET_SCHEMA = "dwh"
SKIP = {"etl_dwh_log", "query_log"}   # these go to schema monitor via load_monitoring.py


def main():
    engine = create_engine(ingest.DB_URL)
    with engine.begin() as con:
        con.execute(text(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}"))

    src = duckdb.connect(DUCKDB_FILE, read_only=True)
    tables = [r[0] for r in src.execute(
        "SELECT table_name FROM information_schema.tables "
        "WHERE table_schema = 'main' AND table_type = 'BASE TABLE' ORDER BY table_name").fetchall()]
    tables = [t for t in tables if t not in SKIP]

    total = 0
    t_start = time.time()
    for name in tables:
        t0 = time.time()
        df = src.execute(f'SELECT * FROM "{name}"').df()
        df.to_sql(name, engine, schema=TARGET_SCHEMA, if_exists="replace",
                  index=False, chunksize=50000)
        total += len(df)
        print(f"[publish] {name}: {len(df):,} rows in {time.time() - t0:.1f}s")
    src.close()
    print(f"[SUCCESS] published {len(tables)} tables, {total:,} rows to schema "
          f"{TARGET_SCHEMA} in {time.time() - t_start:.1f}s")


if __name__ == "__main__":
    main()
