"""
build_inventory_mart.py - builds / refreshes the Phase 2 Inventory, Expiry & Replenishment
data mart in DuckDB from Postgres staging (stg). It uses the same warehouse file as Phase 1,
so the two marts share the conformed dimensions dim_date (role-playing) and dim_product (SCD2).

New dimensions : dim_inv_warehouse, dim_warehouse_lot, dim_plant, dim_manufacturing_batch,
                 dim_inventory_status (junk), dim_delivery_profile (junk), dim_expiry_band,
                 ref_product_params (safety stock days and unit cost per medicine)
Facts          : fact_inventory_snapshot (periodic, one row per lot per day),
                 fact_manufacturer_delivery (transactional, one row per shipment line),
                 fact_manufacturing (accumulating snapshot, one row per production batch)

Run (from the pharma-dwh folder, after the Phase 2 files are ingested):
    $env:PG_PASSWORD = Read-Host "Postgres password"
    python scripts/build_inventory_mart.py

Safe to re-run: dimensions only add new members, facts only add new rows.
"""
import os
import sys
import time
from datetime import datetime

import duckdb
import pandas as pd
from sqlalchemy import create_engine

from ingest import DB_URL  # noqa: E402  (same Postgres connection as Phase 1)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DWH_PATH = os.path.join(ROOT, "data", "warehouse.duckdb")



class _Res:
    """Rows already fetched, so no unfinished result is left on the DuckDB connection."""
    def __init__(self, rows):
        self.rows = rows
    def fetchone(self):
        return self.rows[0] if self.rows else None
    def fetchall(self):
        return self.rows


class _Con:
    """Wraps a DuckDB connection: every execute() is fully consumed before the next one.
    Newer DuckDB versions raise ResourceInUseException if a statement's result is left unread."""
    def __init__(self, con):
        self._con = con
    def execute(self, sql, params=None):
        r = self._con.execute(sql, params) if params is not None else self._con.execute(sql)
        try:
            rows = r.fetchall()
        except Exception:
            rows = []
        return _Res(rows)
    def __getattr__(self, name):
        return getattr(self._con, name)


def table_exists(con, t):
    return con.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [t]).fetchone()[0] > 0


def count(con, t):
    return con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] if table_exists(con, t) else 0


def next_key_base(con, t, keycol):
    return con.execute(f"SELECT COALESCE(MAX({keycol}), 0) FROM {t}").fetchone()[0] if table_exists(con, t) else 0


def create_or_insert(con, t, select_sql):
    if table_exists(con, t):
        con.execute(f"INSERT INTO {t} {select_sql}")
    else:
        con.execute(f"CREATE TABLE {t} AS {select_sql}")


def ensure_unknown(con, t, keycol):
    """-1 'Unknown' member so facts never lose rows on a missing dimension match."""
    if con.execute(f"SELECT COUNT(*) FROM {t} WHERE {keycol} = -1").fetchone()[0] == 0:
        cols = con.execute("SELECT column_name, data_type FROM information_schema.columns "
                           "WHERE table_name = ? ORDER BY ordinal_position", [t]).fetchall()
        vals = []
        for c, d in cols:
            if c == keycol:
                vals.append("-1")
            elif d.upper().startswith(("VARCHAR", "TEXT")):
                vals.append("'Unknown'")
            else:
                vals.append("NULL")
        con.execute(f"INSERT INTO {t} VALUES ({', '.join(vals)})")


def merge_type1(con, table, keycol, natural, df):
    """Insert members not yet present (matched on natural key); overwrite attributes of existing ones."""
    df = df.drop_duplicates(subset=natural).reset_index(drop=True)
    con.register("src", df)
    attrs = [c for c in df.columns if c not in natural]
    if not table_exists(con, table):
        con.execute(f"CREATE TABLE {table} AS SELECT CAST(ROW_NUMBER() OVER () AS INTEGER) AS {keycol}, * FROM src")
        ensure_unknown(con, table, keycol)
        n = len(df)
    else:
        before = count(con, table)
        on = " AND ".join(f"t.{c} IS NOT DISTINCT FROM src.{c}" for c in natural)
        if attrs:
            sets = ", ".join(f"{c} = src.{c}" for c in attrs)
            con.execute(f"UPDATE {table} t SET {sets} FROM src WHERE {on}")
        base = next_key_base(con, table, keycol)
        cols = ", ".join(df.columns)
        con.execute(f"""INSERT INTO {table}
            SELECT {base} + ROW_NUMBER() OVER (), {cols} FROM src
            WHERE NOT EXISTS (SELECT 1 FROM {table} t WHERE {on})""")
        n = count(con, table) - before
    con.unregister("src")
    return n


def tidy(df, ints=(), floats=()):
    """Nullable integer / float columns, so missing values become NULL in DuckDB."""
    for c in ints:
        df[c] = pd.to_numeric(df[c], errors="coerce").round().astype("Int64")
    for c in floats:
        df[c] = pd.to_numeric(df[c], errors="coerce").astype("Float64")
    return df


# ------------------------------------------------------------------ dimensions
def load_dim_inv_warehouse(con, engine):
    df = pd.read_sql("""
        SELECT w.warehouseid, w.warehousegln, w.warehousename, d.city, d.state, w.capacity_packs
        FROM (SELECT warehouseid, MAX(warehousegln) AS warehousegln, MAX(warehousename) AS warehousename,
                     CAST(MAX(warehousetotalcapacitypacks) AS BIGINT) AS capacity_packs
              FROM stg.warehouse_snapshot GROUP BY warehouseid) w
        LEFT JOIN (SELECT destinationwarehouseid, MAX(destinationcity) AS city, MAX(destinationstate) AS state
                   FROM stg.manufacturer_delivery GROUP BY destinationwarehouseid) d
               ON d.destinationwarehouseid = w.warehouseid""", engine)
    return merge_type1(con, "dim_inv_warehouse", "invwarehousekey", ["warehouseid"], df)


def load_dim_warehouse_lot(con, engine):
    df = pd.read_sql("""
        SELECT DISTINCT ON (warehouselotid) warehouselotid, productionbatchid, inboundshipmentid,
               inboundshipmentlinenumber, storagezoneid, storagecondition,
               CAST(batchexpirydate AS DATE) AS batchexpirydate
        FROM stg.warehouse_snapshot ORDER BY warehouselotid, snapshotdate""", engine)
    return merge_type1(con, "dim_warehouse_lot", "lotkey", ["warehouselotid"], df)


def load_dim_plant(con, engine):
    df = pd.read_sql("""
        SELECT m.plantid, MAX(s.originplantname) AS plantname, MAX(s.originplantgln) AS plantgln
        FROM (SELECT DISTINCT plantid FROM stg.manufacturing_batch) m
        LEFT JOIN stg.manufacturer_delivery s ON s.originplantid = m.plantid
        GROUP BY m.plantid""", engine)
    return merge_type1(con, "dim_plant", "plantkey", ["plantid"], df)


def load_dim_manufacturing_batch(con, engine):
    df = pd.read_sql("""
        SELECT productionbatchid, manufacturingorderid, plantid, planningruntype,
               manufacturingpriority, demandsignalsource, batchstatus, qualityteststatus,
               deviationflag
        FROM stg.manufacturing_batch""", engine)
    return merge_type1(con, "dim_manufacturing_batch", "batchkey", ["productionbatchid"], df)


def load_dim_inventory_status(con, engine):
    df = pd.read_sql("""
        SELECT DISTINCT inventorystatus, warehouseactivitystatus, stockoutflag, nearexpiryflag,
               fefocomplianceflag, cyclecountperformedflag
        FROM stg.warehouse_snapshot""", engine)
    return merge_type1(con, "dim_inventory_status", "statuskey",
                       ["inventorystatus", "warehouseactivitystatus", "stockoutflag",
                        "nearexpiryflag", "fefocomplianceflag", "cyclecountperformedflag"], df)


def load_dim_delivery_profile(con, engine):
    df = pd.read_sql("""
        SELECT DISTINCT carrierid, carriername, transportmode, coldchainrequiredflag,
               temperaturemonitoringrequiredflag, shipmentstatus
        FROM stg.manufacturer_delivery""", engine)
    return merge_type1(con, "dim_delivery_profile", "deliveryprofilekey",
                       ["carrierid", "carriername", "transportmode", "coldchainrequiredflag",
                        "temperaturemonitoringrequiredflag", "shipmentstatus"], df)


BANDS = [(1, "Expired or 0 days", -100000, 0), (2, "1-30 days", 1, 30), (3, "31-60 days", 31, 60),
         (4, "61-90 days", 61, 90), (5, "91-180 days", 91, 180), (6, "Over 180 days", 181, 100000)]


def load_dim_expiry_band(con, engine):
    df = pd.DataFrame(BANDS, columns=["expirybandkey", "bandname", "mindays", "maxdays"])
    con.register("bands", df)
    con.execute("CREATE OR REPLACE TABLE dim_expiry_band AS SELECT * FROM bands")
    con.unregister("bands")
    ensure_unknown(con, "dim_expiry_band", "expirybandkey")
    return 0


def load_ref_product_params(con, engine):
    df = pd.read_sql("""
        SELECT DISTINCT ON (medicineid) medicineid,
               CAST(safetystockdays AS DOUBLE PRECISION) AS safetystockdays,
               CAST(unitmanufacturingcostusd AS DOUBLE PRECISION) AS unitcostusd
        FROM stg.medicine ORDER BY medicineid, effectivefromdate DESC""", engine)
    df = df.fillna({"safetystockdays": 0.0, "unitcostusd": 0.0})
    con.register("params", df)
    con.execute("CREATE OR REPLACE TABLE ref_product_params AS SELECT * FROM params")
    con.unregister("params")
    return 0


# ------------------------------------------------------------------ facts
SNAP_INTS = ["daystoexpiry", "openingquantitypacks", "receivedquantitypacks", "putawayquantitypacks",
             "quarantinequantitypacks", "availablequantitypacks", "reservedquantitypacks",
             "pickedquantitypacks", "shippedquantitypacks", "transferinquantitypacks",
             "transferoutquantitypacks", "damagedquantitypacks", "expiredquantitypacks",
             "adjustmentquantitypacks", "closingquantitypacks", "cyclecountvariancepacks",
             "allocatedbincapacitypacks"]
SNAP_FLOATS = ["docktostockhours", "orderpickingaccuracypct"]


def load_fact_inventory_snapshot(con, engine):
    cols = ", ".join(["inventorysnapshotid", "snapshotdate", "warehouselotid", "medicineid",
                      "warehouseid", "batchexpirydate", "inventorystatus", "warehouseactivitystatus",
                      "stockoutflag", "nearexpiryflag", "fefocomplianceflag",
                      "cyclecountperformedflag"] + SNAP_INTS + SNAP_FLOATS)
    s = tidy(pd.read_sql(f"SELECT {cols} FROM stg.warehouse_snapshot", engine), SNAP_INTS, SNAP_FLOATS)
    con.register("stg_inv", s)
    before = count(con, "fact_inventory_snapshot")
    anti = ("WHERE NOT EXISTS (SELECT 1 FROM fact_inventory_snapshot f "
            "WHERE f.inventorysnapshotid = s.inventorysnapshotid)" if before else "")
    base = next_key_base(con, "fact_inventory_snapshot", "factinvkey")
    create_or_insert(con, "fact_inventory_snapshot", f"""
        SELECT {base} + ROW_NUMBER() OVER (ORDER BY s.snapshotdate, s.inventorysnapshotid) AS factinvkey,
               s.inventorysnapshotid,
               COALESCE(CAST(strftime(s.snapshotdate, '%Y%m%d') AS INTEGER), -1)    AS datekey,
               COALESCE(CAST(strftime(s.batchexpirydate, '%Y%m%d') AS INTEGER), -1) AS expirydatekey,
               COALESCE(p.productkey, -1)  AS productkey,
               COALESCE(w.invwarehousekey, -1)            AS invwarehousekey,
               COALESCE(l.lotkey, -1)                     AS lotkey,
               COALESCE(st.statuskey, -1)                 AS statuskey,
               COALESCE(eb.expirybandkey, -1)             AS expirybandkey,
               s.daystoexpiry                             AS daystoexpiry,
               s.openingquantitypacks                     AS openingqty,
               s.receivedquantitypacks                    AS receivedqty,
               s.putawayquantitypacks                     AS putawayqty,
               s.quarantinequantitypacks                  AS quarantineqty,
               s.availablequantitypacks                   AS availableqty,
               s.reservedquantitypacks                    AS reservedqty,
               s.pickedquantitypacks                      AS pickedqty,
               s.shippedquantitypacks                     AS shippedqty,
               s.transferinquantitypacks                  AS transferinqty,
               s.transferoutquantitypacks                 AS transferoutqty,
               s.damagedquantitypacks                     AS damagedqty,
               s.expiredquantitypacks                     AS expiredqty,
               s.adjustmentquantitypacks                  AS adjustmentqty,
               s.closingquantitypacks                     AS closingqty,
               s.cyclecountvariancepacks                  AS cyclecountvariance,
               s.allocatedbincapacitypacks                AS allocatedbincapacity,
               s.docktostockhours                         AS docktostockhours,
               s.orderpickingaccuracypct                  AS orderpickingaccuracypct,
               CAST(s.closingquantitypacks * COALESCE(rp.unitcostusd, 0) AS DECIMAL(16,2)) AS stockvalueusd,
               CASE WHEN s.stockoutflag = 'Y' THEN 1 ELSE 0 END          AS stockoutflag,
               CASE WHEN s.nearexpiryflag = 'Y' THEN 1 ELSE 0 END        AS nearexpiryflag,
               CASE WHEN s.fefocomplianceflag = 'Y' THEN 1 ELSE 0 END    AS fefocompliantflag
        FROM stg_inv s
        LEFT JOIN prod_map p ON p.medicineid = s.medicineid
                LEFT JOIN dim_inv_warehouse w ON w.warehouseid = s.warehouseid
        LEFT JOIN dim_warehouse_lot l ON l.warehouselotid = s.warehouselotid
        LEFT JOIN dim_inventory_status st
               ON st.inventorystatus          IS NOT DISTINCT FROM s.inventorystatus
              AND st.warehouseactivitystatus  IS NOT DISTINCT FROM s.warehouseactivitystatus
              AND st.stockoutflag             IS NOT DISTINCT FROM s.stockoutflag
              AND st.nearexpiryflag           IS NOT DISTINCT FROM s.nearexpiryflag
              AND st.fefocomplianceflag       IS NOT DISTINCT FROM s.fefocomplianceflag
              AND st.cyclecountperformedflag  IS NOT DISTINCT FROM s.cyclecountperformedflag
        LEFT JOIN dim_expiry_band eb ON eb.expirybandkey <> -1
                                    AND s.daystoexpiry BETWEEN eb.mindays AND eb.maxdays
        LEFT JOIN ref_product_params rp ON rp.medicineid = s.medicineid
        {anti}
        ORDER BY s.snapshotdate, s.inventorysnapshotid""")
    con.unregister("stg_inv")
    return count(con, "fact_inventory_snapshot") - before


DEL_INTS = ["shippedquantitypacks", "receivedquantitypacks", "damagedquantitypacks",
            "shortquantitypacks", "distancemiles", "transithours"]
DEL_FLOATS = ["freightcostusd", "freightcostperpackusd"]


def load_fact_manufacturer_delivery(con, engine):
    cols = ", ".join(["shipmentlinekey", "shipmentid", "shipmentlinenumber", "productionbatchid",
                      "medicineid", "originplantid", "destinationwarehouseid", "carrierid",
                      "carriername", "transportmode", "coldchainrequiredflag",
                      "temperaturemonitoringrequiredflag", "shipmentstatus", "dispatchdate",
                      "promiseddeliverydate", "actualdeliverydate", "ontimedeliveryflag",
                      "infulldeliveryflag", "otifflag"] + DEL_INTS + DEL_FLOATS)
    s = tidy(pd.read_sql(f"SELECT {cols} FROM stg.manufacturer_delivery", engine), DEL_INTS, DEL_FLOATS)
    con.register("stg_del", s)
    before = count(con, "fact_manufacturer_delivery")
    anti = ("WHERE NOT EXISTS (SELECT 1 FROM fact_manufacturer_delivery f "
            "WHERE f.shipmentlinekey = s.shipmentlinekey)" if before else "")
    base = next_key_base(con, "fact_manufacturer_delivery", "factdeliverykey")
    create_or_insert(con, "fact_manufacturer_delivery", f"""
        SELECT {base} + ROW_NUMBER() OVER (ORDER BY s.dispatchdate, s.shipmentlinekey) AS factdeliverykey,
               s.shipmentlinekey, s.shipmentid, s.shipmentlinenumber,
               COALESCE(CAST(strftime(s.dispatchdate, '%Y%m%d') AS INTEGER), -1)         AS datekey,
               COALESCE(CAST(strftime(s.promiseddeliverydate, '%Y%m%d') AS INTEGER), -1) AS promiseddatekey,
               COALESCE(CAST(strftime(s.actualdeliverydate, '%Y%m%d') AS INTEGER), -1)   AS actualdatekey,
               COALESCE(p.productkey, -1)  AS productkey,
               COALESCE(w.invwarehousekey, -1)            AS invwarehousekey,
               COALESCE(pl.plantkey, -1)                  AS plantkey,
               COALESCE(b.batchkey, -1)                   AS batchkey,
               COALESCE(dp.deliveryprofilekey, -1)        AS deliveryprofilekey,
               s.shippedquantitypacks   AS shippedqty,
               s.receivedquantitypacks  AS receivedqty,
               s.damagedquantitypacks   AS damagedqty,
               s.shortquantitypacks     AS shortqty,
               s.distancemiles          AS distancemiles,
               s.transithours           AS transithours,
               s.freightcostusd         AS freightcostusd,
               s.freightcostperpackusd  AS freightcostperpackusd,
               COALESCE(DATE_DIFF('day', CAST(s.promiseddeliverydate AS DATE),
                                         CAST(s.actualdeliverydate AS DATE)), 0) AS delaydays,
               CASE WHEN s.ontimedeliveryflag = 'Y' THEN 1 ELSE 0 END AS ontimeflag,
               CASE WHEN s.infulldeliveryflag = 'Y' THEN 1 ELSE 0 END AS infullflag,
               CASE WHEN s.otifflag = 'Y' THEN 1 ELSE 0 END           AS otifflag
        FROM stg_del s
        LEFT JOIN prod_map p ON p.medicineid = s.medicineid
                LEFT JOIN dim_inv_warehouse w ON w.warehouseid = s.destinationwarehouseid
        LEFT JOIN dim_plant pl ON pl.plantid = s.originplantid
        LEFT JOIN dim_manufacturing_batch b ON b.productionbatchid = s.productionbatchid
        LEFT JOIN dim_delivery_profile dp
               ON dp.carrierid IS NOT DISTINCT FROM s.carrierid
              AND dp.carriername IS NOT DISTINCT FROM s.carriername
              AND dp.transportmode IS NOT DISTINCT FROM s.transportmode
              AND dp.coldchainrequiredflag IS NOT DISTINCT FROM s.coldchainrequiredflag
              AND dp.temperaturemonitoringrequiredflag IS NOT DISTINCT FROM s.temperaturemonitoringrequiredflag
              AND dp.shipmentstatus IS NOT DISTINCT FROM s.shipmentstatus
        {anti}
        ORDER BY s.dispatchdate, s.shipmentlinekey""")
    con.unregister("stg_del")
    return count(con, "fact_manufacturer_delivery") - before


MAN_INTS = ["plannedquantitypacks", "actualquantitypacks", "rejectedquantitypacks",
            "releasedquantitypacks", "delaydays"]
MAN_FLOATS = ["yieldpct", "setuphours", "runhours", "downtimehours", "laborcostusd",
              "materialcostusd", "overheadcostusd", "totalmanufacturingcostusd",
              "costperreleasedpackusd"]


def load_fact_manufacturing(con, engine):
    cols = ", ".join(["productionbatchid", "manufacturingorderid", "medicineid", "plantid",
                      "orderdate", "plannedstartdate", "plannedcompletiondate", "actualstartdate",
                      "actualcompletiondate", "qualitysampledate", "batchreleasedate", "expirydate",
                      "deviationflag"] + MAN_INTS + MAN_FLOATS)
    s = tidy(pd.read_sql(f"SELECT {cols} FROM stg.manufacturing_batch", engine), MAN_INTS, MAN_FLOATS)
    con.register("stg_man", s)
    before = count(con, "fact_manufacturing")
    anti = ("WHERE NOT EXISTS (SELECT 1 FROM fact_manufacturing f "
            "WHERE f.productionbatchid = s.productionbatchid)" if before else "")
    base = next_key_base(con, "fact_manufacturing", "factmanufacturingkey")
    dk = lambda c: f"COALESCE(CAST(strftime(s.{c}, '%Y%m%d') AS INTEGER), -1)"  # noqa: E731
    create_or_insert(con, "fact_manufacturing", f"""
        SELECT {base} + ROW_NUMBER() OVER (ORDER BY s.orderdate, s.productionbatchid) AS factmanufacturingkey,
               s.productionbatchid, s.manufacturingorderid,
               {dk('orderdate')}             AS datekey,
               {dk('plannedstartdate')}      AS plannedstartdatekey,
               {dk('actualstartdate')}       AS actualstartdatekey,
               {dk('actualcompletiondate')}  AS completiondatekey,
               {dk('batchreleasedate')}      AS releasedatekey,
               {dk('expirydate')}            AS expirydatekey,
               COALESCE(p.productkey, -1) AS productkey,
               COALESCE(pl.plantkey, -1)                 AS plantkey,
               COALESCE(b.batchkey, -1)                  AS batchkey,
               s.plannedquantitypacks   AS plannedqty,
               s.actualquantitypacks    AS actualqty,
               s.rejectedquantitypacks  AS rejectedqty,
               s.releasedquantitypacks  AS releasedqty,
               s.yieldpct               AS yieldpct,
               s.setuphours             AS setuphours,
               s.runhours               AS runhours,
               s.downtimehours          AS downtimehours,
               s.delaydays              AS delaydays,
               s.laborcostusd           AS laborcostusd,
               s.materialcostusd        AS materialcostusd,
               s.overheadcostusd        AS overheadcostusd,
               s.totalmanufacturingcostusd AS totalmanufacturingcostusd,
               s.costperreleasedpackusd AS costperreleasedpackusd,
               CASE WHEN s.deviationflag = 'Y' THEN 1 ELSE 0 END AS deviationflag
        FROM stg_man s
        LEFT JOIN prod_map p ON p.medicineid = s.medicineid
                LEFT JOIN dim_plant pl ON pl.plantid = s.plantid
        LEFT JOIN dim_manufacturing_batch b ON b.productionbatchid = s.productionbatchid
        {anti}
        ORDER BY s.orderdate, s.productionbatchid""")
    con.unregister("stg_man")
    return count(con, "fact_manufacturing") - before


# ------------------------------------------------------------------ runner
STEPS = [
    ("dim_inv_warehouse", load_dim_inv_warehouse),
    ("dim_warehouse_lot", load_dim_warehouse_lot),
    ("dim_plant", load_dim_plant),
    ("dim_manufacturing_batch", load_dim_manufacturing_batch),
    ("dim_inventory_status", load_dim_inventory_status),
    ("dim_delivery_profile", load_dim_delivery_profile),
    ("dim_expiry_band", load_dim_expiry_band),
    ("ref_product_params", load_ref_product_params),
    ("fact_inventory_snapshot", load_fact_inventory_snapshot),
    ("fact_manufacturer_delivery", load_fact_manufacturer_delivery),
    ("fact_manufacturing", load_fact_manufacturing),
]


def main():
    con = _Con(duckdb.connect(DWH_PATH))
    engine = create_engine(DB_URL)
    con.execute("""CREATE TABLE IF NOT EXISTS etl_dwh_log
                   (step VARCHAR, run_ts TIMESTAMP, duration_sec DOUBLE, rows_added BIGINT,
                    status VARCHAR, error_message VARCHAR)""")
    con.execute("""CREATE OR REPLACE TEMP TABLE prod_map AS
                   SELECT medicineid, MAX(productkey) AS productkey FROM dim_product
                   WHERE productkey <> -1 GROUP BY medicineid""")
    failed = False
    for name, fn in STEPS:
        t0, ts = time.time(), datetime.now()
        try:
            rows, status, err = fn(con, engine), "SUCCESS", None
        except Exception as e:  # visible in the log, not silent
            rows, status, err = 0, "FAILED", repr(e)[:500]
        dur = time.time() - t0
        con.execute("INSERT INTO etl_dwh_log VALUES (?,?,?,?,?,?)", [name, ts, dur, rows, status, err])
        print(f"[{status}] {name:<28} +{rows:,} rows  {dur:.1f}s" + (f"  {err}" if err else ""))
        if status == "FAILED":
            failed = True
            break  # facts depend on dimensions, so stop here
    con.close()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
