"""
query_layer_inventory.py - query layer of the Phase 2 inventory mart (same pattern as query_layer.py).

1. Indexes on the join / filter columns of the three facts.
2. Three summary tables (rebuilt on every run, so every Airflow refresh changes them):
     summary_stock_cover       month-end x warehouse x product  (stockout vs overstock)
     summary_expiry_risk       month-end x warehouse x product x expiry band (30/60/90 matrix, USD at risk)
     summary_fefo_compliance   month x warehouse x product (FEFO %, expired value)
3. Baseline (recomputed from the facts) vs optimized (read from the summary) timing of Q7-Q9,
   RUNS repetitions each, written to query_log (same columns as Phase 1, so the Grafana
   query-execution dashboard picks them up).
4. CSV exports to data/export, a Parquet export of the snapshot fact partitioned by year/month,
   and a key-integrity check (rows that fell back to the Unknown member -1).

Run:  python scripts/query_layer_inventory.py
"""
import os
import time
from datetime import datetime

import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DWH_PATH = os.path.join(ROOT, "data", "warehouse.duckdb")
EXPORT = os.path.join(ROOT, "data", "export")
RUNS = 3

INDEXES = [
    ("ix_inv_datekey", "fact_inventory_snapshot", "datekey"),
    ("ix_inv_warehouse", "fact_inventory_snapshot", "invwarehousekey"),
    ("ix_inv_product", "fact_inventory_snapshot", "productkey"),
    ("ix_inv_lot", "fact_inventory_snapshot", "lotkey"),
    ("ix_del_datekey", "fact_manufacturer_delivery", "datekey"),
    ("ix_del_product", "fact_manufacturer_delivery", "productkey"),
    ("ix_del_warehouse", "fact_manufacturer_delivery", "invwarehousekey"),
    ("ix_man_datekey", "fact_manufacturing", "datekey"),
    ("ix_man_plant", "fact_manufacturing", "plantkey"),
]

# ------------------------------------------------------------------ summary definitions
STOCK_COVER_SQL = """
WITH me AS (                                   -- last snapshot day of every month
    SELECT datekey // 100 AS monthkey, MAX(datekey) AS monthenddatekey
    FROM fact_inventory_snapshot GROUP BY 1),
md AS (                                        -- number of snapshot days in the month
    SELECT datekey // 100 AS monthkey, COUNT(DISTINCT datekey) AS ndays
    FROM fact_inventory_snapshot GROUP BY 1),
sh AS (                                        -- outflow of the month per warehouse and product
    SELECT datekey // 100 AS monthkey, invwarehousekey, productkey, SUM(shippedqty) AS shippedqty
    FROM fact_inventory_snapshot GROUP BY 1, 2, 3),
en AS (                                        -- stock position on the month-end snapshot
    SELECT me.monthkey, me.monthenddatekey, f.invwarehousekey, f.productkey,
           SUM(f.availableqty) AS availableqty, SUM(f.closingqty) AS closingqty,
           SUM(f.stockvalueusd) AS stockvalueusd
    FROM fact_inventory_snapshot f JOIN me ON f.datekey = me.monthenddatekey
    GROUP BY 1, 2, 3, 4)
SELECT en.monthenddatekey, en.monthkey, en.invwarehousekey, en.productkey,
       en.availableqty, en.closingqty, en.stockvalueusd,
       COALESCE(sh.shippedqty, 0) / md.ndays                           AS avgdailyshippedqty,
       COALESCE(rp.safetystockdays, 0)                                 AS safetystockdays,
       CASE WHEN COALESCE(sh.shippedqty, 0) > 0
            THEN en.availableqty / (sh.shippedqty / md.ndays) END      AS daysofcover,
       CASE WHEN en.availableqty <= 0 THEN 'Stockout'
            WHEN COALESCE(sh.shippedqty, 0) = 0 THEN 'Overstock'
            WHEN en.availableqty / (sh.shippedqty / md.ndays) < COALESCE(rp.safetystockdays, 0) THEN 'Stockout risk'
            WHEN en.availableqty / (sh.shippedqty / md.ndays) > 3 * COALESCE(rp.safetystockdays, 0) THEN 'Overstock'
            ELSE 'Healthy' END                                         AS stockstatus
FROM en
JOIN md ON md.monthkey = en.monthkey
LEFT JOIN sh ON sh.monthkey = en.monthkey AND sh.invwarehousekey = en.invwarehousekey
            AND sh.productkey = en.productkey
LEFT JOIN dim_product dp ON dp.productkey = en.productkey
LEFT JOIN ref_product_params rp ON rp.medicineid = dp.medicineid
"""

EXPIRY_RISK_SQL = """
WITH me AS (SELECT datekey // 100 AS monthkey, MAX(datekey) AS monthenddatekey
            FROM fact_inventory_snapshot GROUP BY 1)
SELECT me.monthenddatekey, me.monthkey, f.invwarehousekey, f.productkey, f.expirybandkey,
       COUNT(DISTINCT f.lotkey) AS lots, SUM(f.closingqty) AS closingqty,
       SUM(f.stockvalueusd) AS stockvalueusd
FROM fact_inventory_snapshot f JOIN me ON f.datekey = me.monthenddatekey
WHERE f.closingqty > 0
GROUP BY 1, 2, 3, 4, 5
"""

FEFO_SQL = """
SELECT f.datekey // 100 AS monthkey, f.invwarehousekey, f.productkey,
       SUM(f.pickedqty) AS pickedqty,
       SUM(CASE WHEN f.fefocompliantflag = 1 THEN f.pickedqty ELSE 0 END) AS compliantpickedqty,
       CASE WHEN SUM(f.pickedqty) > 0
            THEN SUM(CASE WHEN f.fefocompliantflag = 1 THEN f.pickedqty ELSE 0 END) * 1.0 / SUM(f.pickedqty)
       END AS fefocompliancepct,
       SUM(f.expiredqty) AS expiredqty,
       SUM(f.expiredqty * COALESCE(rp.unitcostusd, 0)) AS expiredvalueusd
FROM fact_inventory_snapshot f
LEFT JOIN dim_product dp ON dp.productkey = f.productkey
LEFT JOIN ref_product_params rp ON rp.medicineid = dp.medicineid
GROUP BY 1, 2, 3
"""

SUMMARIES = [("summary_stock_cover", STOCK_COVER_SQL),
             ("summary_expiry_risk", EXPIRY_RISK_SQL),
             ("summary_fefo_compliance", FEFO_SQL)]

# ------------------------------------------------------------------ Q7-Q9: baseline vs optimized
QUERIES = {
    "Q7_stock_status_by_warehouse": (
        f"""SELECT s.monthkey, w.state, w.warehousename, s.stockstatus,
                   COUNT(*) AS combinations, SUM(s.stockvalueusd) AS stockvalueusd
            FROM ({STOCK_COVER_SQL}) s JOIN dim_inv_warehouse w ON w.invwarehousekey = s.invwarehousekey
            GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4""",
        """SELECT s.monthkey, w.state, w.warehousename, s.stockstatus,
                  COUNT(*) AS combinations, SUM(s.stockvalueusd) AS stockvalueusd
           FROM summary_stock_cover s JOIN dim_inv_warehouse w ON w.invwarehousekey = s.invwarehousekey
           GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4"""),
    "Q8_expiry_matrix_warehouse_band": (
        f"""SELECT r.monthkey, w.warehousename, b.bandname, SUM(r.closingqty) AS packs,
                   SUM(r.stockvalueusd) AS valueatriskusd
            FROM ({EXPIRY_RISK_SQL}) r
            JOIN dim_inv_warehouse w ON w.invwarehousekey = r.invwarehousekey
            JOIN dim_expiry_band b ON b.expirybandkey = r.expirybandkey
            GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""",
        """SELECT r.monthkey, w.warehousename, b.bandname, SUM(r.closingqty) AS packs,
                  SUM(r.stockvalueusd) AS valueatriskusd
           FROM summary_expiry_risk r
           JOIN dim_inv_warehouse w ON w.invwarehousekey = r.invwarehousekey
           JOIN dim_expiry_band b ON b.expirybandkey = r.expirybandkey
           GROUP BY 1, 2, 3 ORDER BY 1, 2, 3"""),
    "Q9_fefo_by_warehouse_month": (
        f"""SELECT s.monthkey, w.warehousename, SUM(s.pickedqty) AS pickedqty,
                   SUM(s.compliantpickedqty) * 1.0 / NULLIF(SUM(s.pickedqty), 0) AS fefocompliancepct
            FROM ({FEFO_SQL}) s JOIN dim_inv_warehouse w ON w.invwarehousekey = s.invwarehousekey
            GROUP BY 1, 2 ORDER BY 1, 2""",
        """SELECT s.monthkey, w.warehousename, SUM(s.pickedqty) AS pickedqty,
                  SUM(s.compliantpickedqty) * 1.0 / NULLIF(SUM(s.pickedqty), 0) AS fefocompliancepct
           FROM summary_fefo_compliance s JOIN dim_inv_warehouse w ON w.invwarehousekey = s.invwarehousekey
           GROUP BY 1, 2 ORDER BY 1, 2"""),
}


def log(con, name, variant, run_no, ms, rows):
    con.execute("INSERT INTO query_log VALUES (?,?,?,?,?,?)",
                [name, variant, run_no, datetime.now(), ms, rows])


def timed(con, name, variant, sql):
    rows = 0
    for i in range(1, RUNS + 1):
        t0 = time.perf_counter()
        rows = len(con.execute(sql).fetchall())
        log(con, name, variant, i, (time.perf_counter() - t0) * 1000, rows)
    return rows


def main():
    os.makedirs(EXPORT, exist_ok=True)
    con = duckdb.connect(DWH_PATH)
    con.execute("""CREATE TABLE IF NOT EXISTS query_log
                   (query_name VARCHAR, variant VARCHAR, run_no INTEGER, run_ts TIMESTAMP,
                    exec_ms DOUBLE, rows_returned BIGINT)""")

    for name, table, col in INDEXES:
        con.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {table}({col})")
    print(f"[ok] {len(INDEXES)} indexes")

    for name, sql in SUMMARIES:
        t0 = time.perf_counter()
        con.execute(f"CREATE OR REPLACE TABLE {name} AS {sql}")
        n = con.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
        log(con, name, "summary_refresh", 1, (time.perf_counter() - t0) * 1000, n)
        print(f"[ok] {name:<26} {n:,} rows")

    for q, (base, opt) in QUERIES.items():
        nb, no = timed(con, q, "baseline", base), timed(con, q, "optimized", opt)
        print(f"[ok] {q:<34} baseline rows={nb:,} optimized rows={no:,}")
        con.execute(f"COPY ({opt}) TO '{EXPORT}/{q}.csv' (HEADER, DELIMITER ',')".replace("\\", "/"))

    for t in ("summary_stock_cover", "summary_expiry_risk", "summary_fefo_compliance"):
        con.execute(f"COPY (SELECT * FROM {t}) TO '{EXPORT}/{t}.csv' (HEADER, DELIMITER ',')".replace("\\", "/"))

    try:   # partitioned Parquet export of the snapshot fact (DuckDB has no table partitions)
        pq = os.path.join(EXPORT, "parquet_fact_inventory_snapshot").replace("\\", "/")
        con.execute(f"""COPY (SELECT *, datekey // 10000 AS year, (datekey // 100) % 100 AS month
                         FROM fact_inventory_snapshot)
                        TO '{pq}' (FORMAT PARQUET, PARTITION_BY (year, month), OVERWRITE_OR_IGNORE)""")
        print("[ok] parquet export partitioned by year/month")
    except Exception as e:
        print("[warn] parquet export skipped:", repr(e)[:200])

    print("\nKey integrity (rows that fell back to the Unknown member -1; should be 0):")
    checks = {
        "fact_inventory_snapshot": ["productkey", "invwarehousekey", "lotkey", "statuskey", "expirybandkey", "datekey"],
        "fact_manufacturer_delivery": ["productkey", "invwarehousekey", "plantkey", "batchkey", "deliveryprofilekey", "datekey"],
        "fact_manufacturing": ["productkey", "plantkey", "batchkey", "datekey"],
    }
    for t, cols in checks.items():
        res = con.execute("SELECT " + ", ".join(f"SUM(CASE WHEN {c} = -1 THEN 1 ELSE 0 END)" for c in cols)
                          + f" FROM {t}").fetchone()
        print(f"  {t:<28}", {c: int(v or 0) for c, v in zip(cols, res)})
    print("\nStock status at the latest month-end:")
    for r in con.execute("""SELECT stockstatus, COUNT(*) FROM summary_stock_cover
                            WHERE monthkey = (SELECT MAX(monthkey) FROM summary_stock_cover)
                            GROUP BY 1 ORDER BY 2 DESC""").fetchall():
        print("  ", r)
    con.close()


if __name__ == "__main__":
    main()
