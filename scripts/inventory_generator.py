"""
inventory_generator.py - data oversampling for the Phase 2 Inventory, Expiry & Replenishment mart.

Creates NEW records for the three Phase 2 source files and writes them as separate CSV files
into data/incoming/. The original files are never modified, so the warehouse keeps its history
and each refresh is appended.

Usage (from the project folder):
    python scripts/inventory_generator.py 1      # refresh 1: Jan-Mar 2026
    python scripts/inventory_generator.py 2      # refresh 2: Apr-Jun 2026
    python scripts/inventory_generator.py 3      # refresh 3: Jul-Sep 2026 (optional)

Method (chain oversampling): the three files are linked as  batch (02) -> shipment line (03)
-> warehouse lot (04, one row per day). To keep these links valid, the generator samples a
real warehouse lot with its shipment line and its production batch, and copies the whole
chain with new primary keys. The whole chain is moved in time by one shift so that the first
warehouse snapshot of the lot falls inside the refresh period (dates such as order date,
dispatch date, snapshot date and expiry date move together, so shelf life and DaysToExpiry
stay correct). Snapshots after the end of the period are cut, because they belong to the next
refresh. Volume matches the historical monthly rate of the original files (36 months).
"""
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd

from generator import next_ids, parse, shift   # helpers of the Phase 1 generator (same folder)

SRC = Path("data/source")
OUT = Path("data/incoming")
LOG = Path("data/export/generation_log.csv")
F02, F03, F04 = (SRC / "02_manufacturing_data.csv", SRC / "03_manufacturer_delivery_data.csv",
                 SRC / "04_warehouse_data.csv")
PERIODS = {1: ("2026-01-01", "2026-03-31"), 2: ("2026-04-01", "2026-06-30"),
           3: ("2026-07-01", "2026-09-30")}
BASE_MONTHS = 36                      # the original files cover 2023-2025

DATE_02 = ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
           "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate",
           "RecordCreatedTimestampUTC"]
DATE_03 = ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]
DATE_04 = ["SnapshotDate", "BatchExpiryDate"]


def new_batch_ids(nb, existing_orders, existing_batches, offset):
    """MO-YYYY-NNNNN and B<yy>-<plant>-NNNNNN, unique against the existing IDs."""
    year = parse(nb["OrderDate"])[0].dt.year
    orders, batches = [], []
    taken_o, taken_b = set(existing_orders), set(existing_batches)
    seq = 50000 + offset               # high sequence numbers: never collide with the history
    for i in range(len(nb)):
        while True:
            seq += 1
            o = f"MO-{int(year.iloc[i])}-{seq:05d}"
            b = f"B{int(year.iloc[i]) % 100:02d}-{nb['PlantID'].iloc[i]}-{seq:06d}"
            if o not in taken_o and b not in taken_b:
                break
        taken_o.add(o)
        taken_b.add(b)
        orders.append(o)
        batches.append(b)
    return orders, batches


def main():
    if len(sys.argv) != 2 or not sys.argv[1].isdigit() or int(sys.argv[1]) not in PERIODS:
        sys.exit("Usage: python scripts/inventory_generator.py <1|2|3>")
    refresh = int(sys.argv[1])
    rng = np.random.default_rng(refresh * 1000 + 11)
    start, end = (pd.Timestamp(d) for d in PERIODS[refresh])
    months = (end.year - start.year) * 12 + end.month - start.month + 1
    offset = (refresh - 1) * 1_000_000
    OUT.mkdir(parents=True, exist_ok=True)
    LOG.parent.mkdir(parents=True, exist_ok=True)

    b02 = pd.read_csv(F02, low_memory=False)
    s03 = pd.read_csv(F03, low_memory=False)
    w04 = pd.read_csv(F04, low_memory=False)
    w04["_d"] = parse(w04["SnapshotDate"])[0]

    # ---- candidate chains: lot -> shipment line -> batch (all links must exist) ----------
    first = w04.sort_values("_d").groupby("WarehouseLotID", as_index=False).head(1)
    first = first[["WarehouseLotID", "InboundShipmentID", "InboundShipmentLineNumber",
                   "ProductionBatchID", "_d"]].rename(columns={"_d": "first_day"})
    s03 = s03.reset_index(drop=True)
    s03["_ship_idx"] = s03.index
    b02 = b02.reset_index(drop=True)
    b02["_batch_idx"] = b02.index
    cand = (first
            .merge(s03[["ShipmentID", "ShipmentLineNumber", "_ship_idx"]],
                   left_on=["InboundShipmentID", "InboundShipmentLineNumber"],
                   right_on=["ShipmentID", "ShipmentLineNumber"])
            .merge(b02[["ProductionBatchID", "_batch_idx"]], on="ProductionBatchID"))
    print(f"[info] candidate chains (lot-shipment-batch fully linked): {len(cand):,} "
          f"of {first.shape[0]:,} lots")

    n = int(round(len(first) / BASE_MONTHS * months))      # historical lots per month x months
    pick = cand.iloc[rng.integers(0, len(cand), n)].reset_index(drop=True)
    span = (end - start).days - 6
    target = start + pd.to_timedelta(rng.integers(0, span, n), unit="D")
    delta = pd.Series(target) - pick["first_day"]
    pick["chain"] = np.arange(n)

    # ---- 02 manufacturing: one new batch per chain ----------------------------------------
    nb = b02.loc[pick["_batch_idx"]].reset_index(drop=True)
    for c in DATE_02:
        if c in nb.columns:
            nb[c] = shift(nb[c], delta)
    orders, batches = new_batch_ids(nb, b02["ManufacturingOrderID"], b02["ProductionBatchID"],
                                    (refresh - 1) * 1000)
    nb["ManufacturingOrderID"], nb["ProductionBatchID"] = orders, batches
    out02 = nb[[c for c in b02.columns if not c.startswith("_")]]

    # ---- 03 delivery: one new shipment line per chain -------------------------------------
    ns = s03.loc[pick["_ship_idx"]].reset_index(drop=True)
    for c in DATE_03:
        ns[c] = shift(ns[c], delta)
    ns["ManufacturingOrderID"], ns["ProductionBatchID"] = orders, batches
    ns["ShipmentID"] = next_ids(s03["ShipmentID"], n, offset)
    ns["ShipmentLineNumber"] = 1
    ns["SSCC18"] = s03["SSCC18"].max() + 1 + offset + np.arange(n)
    ns["SealNumber"] = next_ids(s03["SealNumber"], n, offset)
    out03 = ns[[c for c in s03.columns if not c.startswith("_")]]

    # ---- 04 warehouse: copy the daily snapshots of each sampled lot -----------------------
    new_lot = next_ids(w04["WarehouseLotID"], n, offset)
    m = pick[["chain", "WarehouseLotID"]].assign(_delta=delta).merge(w04, on="WarehouseLotID")
    for c in DATE_04:
        m[c] = shift(m[c], m["_delta"])
    m = m[parse(m["SnapshotDate"])[0] <= end]                  # later days belong to next refresh
    m = m.assign(WarehouseLotID=m["chain"].map(dict(enumerate(new_lot))),
                 InboundShipmentID=m["chain"].map(dict(enumerate(ns["ShipmentID"]))),
                 InboundShipmentLineNumber=1,
                 ProductionBatchID=m["chain"].map(dict(enumerate(batches))))
    m = m.sort_values(["SnapshotDate", "WarehouseLotID"]).reset_index(drop=True)
    m["InventorySnapshotID"] = next_ids(w04["InventorySnapshotID"], len(m), offset)
    out04 = m[[c for c in w04.columns if not c.startswith("_")]]

    # ---- integrity checks ------------------------------------------------------------------
    assert out02["ProductionBatchID"].is_unique and out03["ShipmentID"].is_unique
    assert out04["InventorySnapshotID"].is_unique
    assert not set(out02["ProductionBatchID"]) & set(pd.read_csv(F02)["ProductionBatchID"])
    assert set(out04["InboundShipmentID"]) <= set(out03["ShipmentID"])
    assert set(out03["ProductionBatchID"]) <= set(out02["ProductionBatchID"])
    assert set(out04["ProductionBatchID"]) <= set(out02["ProductionBatchID"])

    log = []
    for name, df, col in [("02_manufacturing_data", out02, "OrderDate"),
                          ("03_manufacturer_delivery_data", out03, "DispatchDate"),
                          ("04_warehouse_data", out04, "SnapshotDate")]:
        path = OUT / f"{name}_refresh{refresh}.csv"
        df.to_csv(path, index=False)
        dates = parse(df[col])[0]
        print(f"[SUCCESS] {path.name}: {len(df):,} rows, {dates.min().date()} to {dates.max().date()}")
        log.append({"refresh": refresh, "file": path.name, "rows": len(df),
                    "period_start": PERIODS[refresh][0], "period_end": PERIODS[refresh][1],
                    "min_date": dates.min().date(), "max_date": dates.max().date(),
                    "generated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S")})
    pd.DataFrame(log).to_csv(LOG, mode="a", index=False, header=not LOG.exists())


if __name__ == "__main__":
    main()
