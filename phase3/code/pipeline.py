"""Phase 3 pipeline.  python pipeline.py load  |  python pipeline.py publish"""
import os, sys, pathlib, tempfile, duckdb, psycopg2

ROOT = pathlib.Path(__file__).parent
DATA, LANDING, DONE = ROOT / "data", ROOT / "landing", ROOT / "processed"
DSN = os.getenv("PG_DSN") or f"host=localhost dbname=pharma user=postgres password={os.environ['PG_PASSWORD']}"


def csv(name):
    return f"read_csv('{DATA / name}', all_varchar=true)"


def build_dimensions(db):
    """Run once: conformed dimensions and the delivery fact (rebuilt from the Phase 1/2 source files)."""
    db.execute(f"""
    CREATE VIEW med AS SELECT * FROM {csv('01_master_data.csv')};
    CREATE VIEW dlv AS SELECT * FROM {csv('03_manufacturer_delivery_data.csv')};
    CREATE TEMP TABLE wh AS SELECT * FROM {csv('04_warehouse_data.csv')};
    CREATE TEMP TABLE iot AS SELECT * FROM {csv('07_iot_streaming_data.csv')};

    CREATE TABLE dim_date AS
      SELECT CAST(strftime(d,'%Y%m%d') AS INT) datekey, CAST(d AS DATE) date, year(d) "year",
             'Q'||quarter(d) "quarter", month(d) monthno, monthname(d) monthname, day(d) "day"
      FROM range(DATE '2022-01-01', DATE '2029-01-01', INTERVAL 1 DAY) t(d);
    CREATE TABLE dim_hour AS
      SELECT CAST(h AS INT) hourkey, printf('%02d:00', h) hourlabel,
             CASE WHEN h<6 THEN 'Night' WHEN h<12 THEN 'Morning' WHEN h<18 THEN 'Afternoon' ELSE 'Evening' END daypart
      FROM range(24) t(h);

    CREATE TABLE dim_inv_warehouse AS
      SELECT CAST(row_number() OVER (ORDER BY WarehouseID) AS INT) invwarehousekey, WarehouseID warehouseid,
             any_value(WarehouseName) warehousename FROM wh GROUP BY WarehouseID;
    INSERT INTO dim_inv_warehouse VALUES (-1,'Unknown','Unknown');

    CREATE TABLE dim_storage_zone AS
      SELECT CAST(row_number() OVER (ORDER BY z) AS INT) storagezonekey, z storagezoneid,
             split_part(z,'-',1) warehouseid, split_part(z,'-',2) zonetype
      FROM (SELECT StorageZoneID z FROM wh UNION SELECT StorageZoneID FROM iot WHERE StorageZoneID IS NOT NULL);
    INSERT INTO dim_storage_zone VALUES (-1,'Unknown','Unknown','Unknown');

    CREATE TABLE dim_vehicle AS
      SELECT CAST(row_number() OVER (ORDER BY ShipmentID) AS INT) vehiclekey, ShipmentID shipmentid,
             any_value(SSCC18) sscc18, any_value(CarrierName) carriername, any_value(TransportMode) transportmode
      FROM dlv GROUP BY ShipmentID;
    INSERT INTO dim_vehicle VALUES (-1,'Unknown','Unknown','Unknown','Unknown');

    CREATE TABLE dim_device AS
      SELECT CAST(row_number() OVER (ORDER BY DeviceID) AS INT) devicekey, DeviceID deviceid,
             any_value(DeviceType) devicetype, any_value(AssetType) assettype FROM iot GROUP BY DeviceID;

    CREATE TABLE dim_reading_status AS
      SELECT CAST(row_number() OVER (ORDER BY alertseverity, readingquality, latearrivalflag, dooropenflag) AS INT) readingstatuskey, * FROM (
        SELECT DISTINCT AlertSeverity alertseverity, ReadingQuality readingquality,
               LateArrivalFlag latearrivalflag, DoorOpenFlag dooropenflag FROM iot);

    -- Allowed range of a shipment = strictest range of the medicines on board
    CREATE TABLE shipment_limits AS
      SELECT d.ShipmentID shipmentid, max(CAST(m.StorageMinTempC AS DOUBLE)) tmin,
             min(CAST(m.StorageMaxTempC AS DOUBLE)) tmax, min(CAST(m.MaxHumidityPct AS DOUBLE)) hmax
      FROM dlv d JOIN med m USING (MedicineID) GROUP BY 1;

    CREATE TABLE dim_manufacturing_batch AS
      SELECT CAST(row_number() OVER (ORDER BY ProductionBatchID) AS INT) batchkey, ProductionBatchID productionbatchid
      FROM {csv('02_manufacturing_data.csv')};
    CREATE TABLE dim_delivery_profile AS
      SELECT CAST(row_number() OVER (ORDER BY carriername, transportmode, shipmentstatus) AS INT) deliveryprofilekey, * FROM (
        SELECT DISTINCT CarrierName carriername, TransportMode transportmode, ShipmentStatus shipmentstatus FROM dlv);

    CREATE TABLE fact_manufacturer_delivery AS
      SELECT ShipmentID shipmentid, CAST(ShipmentLineNumber AS INT) shipmentlinenumber,
             CAST(strftime(CAST(DispatchDate AS DATE),'%Y%m%d') AS INT) datekey,
             w.invwarehousekey, b.batchkey, p.deliveryprofilekey,
             CAST(ShippedQuantityPacks AS INT) shippedqty, CAST(ReceivedQuantityPacks AS INT) receivedqty,
             CAST(FreightCostUSD AS DOUBLE) freightcostusd, CAST(DistanceMiles AS INT) distancemiles,
             CAST(TransitHours AS INT) transithours,
             CAST(OnTimeDeliveryFlag='Y' AS INT) ontimeflag, CAST(InFullDeliveryFlag='Y' AS INT) infullflag,
             CAST(OTIFFlag='Y' AS INT) otifflag
      FROM dlv
      LEFT JOIN dim_inv_warehouse w ON w.warehouseid = dlv.DestinationWarehouseID
      LEFT JOIN dim_manufacturing_batch b ON b.productionbatchid = dlv.ProductionBatchID
      LEFT JOIN dim_delivery_profile p ON p.carriername=dlv.CarrierName AND p.transportmode=dlv.TransportMode
           AND p.shipmentstatus=dlv.ShipmentStatus;

    CREATE TABLE lot AS
      SELECT WarehouseLotID warehouselotid, StorageZoneID storagezoneid, any_value(InboundShipmentID) inboundshipmentid,
             any_value(ProductionBatchID) productionbatchid, min(CAST(SnapshotDate AS DATE)) storedfrom,
             max(CAST(SnapshotDate AS DATE)) FILTER (WHERE CAST(ClosingQuantityPacks AS INT)>0) storedto
      FROM wh GROUP BY 1,2;

    CREATE TABLE fact_sensor_reading (
      factsensorkey BIGINT, sensorreadingid VARCHAR, eventsequencenumber INT, datekey INT, hourkey INT,
      devicekey INT, invwarehousekey INT, storagezonekey INT, vehiclekey INT, readingstatuskey INT,
      eventtimestamp TIMESTAMP, temperaturec DOUBLE, relativehumiditypct DOUBLE, shockg DOUBLE,
      latitude DOUBLE, longitude DOUBLE, batterylevelpct DOUBLE, tempdeviationc DOUBLE,
      tempbreachflag INT, humiditybreachflag INT, thresholdbreachflag INT, sourcebreachflag INT,
      datalatencyseconds INT);
    CREATE TABLE monitor_batch (loadedat TIMESTAMP, filename VARCHAR, rowsloaded BIGINT, breaches BIGINT,
      mismatches BIGINT, latearrivals BIGINT, avglatencysec DOUBLE);
    DROP VIEW med; DROP VIEW dlv;
    """)


def load():
    db = duckdb.connect(str(ROOT / "warehouse.duckdb"))
    db.execute("SET memory_limit='1GB'")
    if not db.execute("SELECT 1 FROM information_schema.tables WHERE table_name='monitor_batch'").fetchone():
        db.execute("BEGIN"); build_dimensions(db); db.execute("COMMIT")
    DONE.mkdir(exist_ok=True)
    files = sorted(LANDING.glob("*.csv"))
    have_tables = db.execute("SELECT 1 FROM information_schema.tables WHERE table_name='fact_thermal_exposure_hourly'").fetchone()
    if not files and have_tables:
        print("no new files, nothing to do"); db.close(); return
    for f in files:
        db.execute("BEGIN")
        db.execute(f"""
        CREATE OR REPLACE TEMP TABLE new AS
        WITH r AS (
          SELECT * FROM read_csv('{f}', all_varchar=true)
          WHERE SensorReadingID NOT IN (SELECT sensorreadingid FROM fact_sensor_reading)),
        x AS (
          SELECT r.*, CAST(r.EventTimestampUTC[1:19] AS TIMESTAMP) ts,
                 CAST(TemperatureC AS DOUBLE) t, CAST(RelativeHumidityPct AS DOUBLE) h,
                 coalesce(l.tmin, CAST(StorageMinTempC AS DOUBLE)) lo,
                 coalesce(l.tmax, CAST(StorageMaxTempC AS DOUBLE)) hi,
                 coalesce(l.hmax, CAST(r.MaxHumidityPct AS DOUBLE)) hm
          FROM r LEFT JOIN shipment_limits l ON l.shipmentid = r.ShipmentID)
        SELECT (SELECT coalesce(max(factsensorkey),0) FROM fact_sensor_reading)
                 + row_number() OVER (ORDER BY ts, SensorReadingID) factsensorkey,
          SensorReadingID sensorreadingid, CAST(EventSequenceNumber AS INT) eventsequencenumber,
          CAST(strftime(ts,'%Y%m%d') AS INT) datekey, CAST(hour(ts) AS INT) hourkey, d.devicekey,
          coalesce(w.invwarehousekey,-1) invwarehousekey, coalesce(z.storagezonekey,-1) storagezonekey,
          coalesce(v.vehiclekey,-1) vehiclekey, s.readingstatuskey, ts eventtimestamp,
          t temperaturec, h relativehumiditypct, CAST(ShockG AS DOUBLE) shockg,
          CAST(Latitude AS DOUBLE) latitude, CAST(Longitude AS DOUBLE) longitude,
          CAST(BatteryLevelPct AS DOUBLE) batterylevelpct,
          round(greatest(t-hi, lo-t, 0), 2) tempdeviationc,
          CAST(t<lo OR t>hi AS INT) tempbreachflag, CAST(h>hm AS INT) humiditybreachflag,
          CAST(t<lo OR t>hi OR h>hm AS INT) thresholdbreachflag,
          CAST(ThresholdBreachFlag='Y' AS INT) sourcebreachflag,
          CAST(DataLatencySeconds AS INT) datalatencyseconds
        FROM x
        JOIN dim_device d ON d.deviceid = x.DeviceID
        JOIN dim_reading_status s ON s.alertseverity=x.AlertSeverity AND s.readingquality=x.ReadingQuality
             AND s.latearrivalflag=x.LateArrivalFlag AND s.dooropenflag=x.DoorOpenFlag
        LEFT JOIN dim_inv_warehouse w ON w.warehouseid = x.WarehouseID
        LEFT JOIN dim_storage_zone z ON z.storagezoneid = x.StorageZoneID
        LEFT JOIN dim_vehicle v ON v.shipmentid = x.ShipmentID
        """)
        db.execute("INSERT INTO fact_sensor_reading SELECT * FROM new")
        db.execute("""INSERT INTO monitor_batch SELECT now(), ?, count(*), sum(thresholdbreachflag),
            count(*) FILTER (WHERE thresholdbreachflag<>sourcebreachflag),
            count(*) FILTER (WHERE latearrivalflag='Y'), avg(datalatencyseconds)
            FROM new JOIN dim_reading_status USING (readingstatuskey)""", [f.name])
        db.execute("COMMIT")
        print(f.name, db.execute("SELECT count(*) FROM new").fetchone()[0], "new rows")
        f.rename(DONE / f.name)

    # Hourly thermal exposure. Suspect readings are counted but never create exposure.
    db.execute("""
    CREATE OR REPLACE TABLE fact_thermal_exposure_hourly AS
    SELECT datekey, hourkey, devicekey, invwarehousekey, storagezonekey, vehiclekey,
      count(*) readingcount,
      count(*) FILTER (WHERE ok) validreadingcount,
      avg(temperaturec) avgtempc, min(temperaturec) mintempc, max(temperaturec) maxtempc,
      count(*) FILTER (WHERE ok AND tempbreachflag=1) tempbreachreadings,
      count(*) FILTER (WHERE ok AND tempbreachflag=1) * iv exposurehours,
      coalesce(sum(tempdeviationc) FILTER (WHERE ok),0) * iv degreehoursoutside,
      coalesce(max(tempdeviationc) FILTER (WHERE ok),0) maxtempdeviationc,
      CAST(count(*) FILTER (WHERE ok AND tempbreachflag=1) > 0 AS INT) excursionflag
    FROM (SELECT f.*, s.readingquality='Valid' ok, CASE WHEN vehiclekey=-1 THEN 3 ELSE 1 END iv
          FROM fact_sensor_reading f JOIN dim_reading_status s USING (readingstatuskey))
    GROUP BY datekey, hourkey, devicekey, invwarehousekey, storagezonekey, vehiclekey, iv;

    -- Lot traceability: exposure of the zone while the lot was stored there (NULL = zone has no logger)
    CREATE OR REPLACE TABLE dim_warehouse_lot AS
    WITH e AS (SELECT z.storagezoneid, d.date, sum(exposurehours) h
               FROM fact_thermal_exposure_hourly f JOIN dim_storage_zone z USING (storagezonekey)
               JOIN dim_date d USING (datekey) WHERE storagezonekey<>-1 GROUP BY 1,2)
    SELECT l.warehouselotid, l.storagezoneid, l.inboundshipmentid, b.batchkey, l.storedfrom, l.storedto,
           sum(e.h) zonehoursoutside
    FROM lot l LEFT JOIN dim_manufacturing_batch b USING (productionbatchid)
    LEFT JOIN e ON e.storagezoneid=l.storagezoneid AND e.date BETWEEN l.storedfrom AND coalesce(l.storedto,l.storedfrom)
    GROUP BY ALL;
    """)
    db.close()


TABLES = ["dim_date", "dim_hour", "dim_inv_warehouse", "dim_storage_zone", "dim_vehicle", "dim_device",
          "dim_reading_status", "dim_delivery_profile", "dim_manufacturing_batch", "dim_warehouse_lot",
          "fact_manufacturer_delivery", "fact_thermal_exposure_hourly", "monitor_batch", "fact_sensor_reading"]
TYPES = {"BIGINT": "bigint", "HUGEINT": "numeric", "INTEGER": "integer", "DOUBLE": "double precision",
         "DATE": "date", "TIMESTAMP": "timestamp", "VARCHAR": "text", "TIMESTAMP WITH TIME ZONE": "timestamptz"}


def publish():
    db = duckdb.connect(str(ROOT / "warehouse.duckdb"), read_only=True)
    with psycopg2.connect(DSN) as pg, pg.cursor() as cur, tempfile.TemporaryDirectory() as tmp:
        for t in TABLES:
            cols = ", ".join(f'"{c[0]}" {TYPES[c[1]]}' for c in db.execute(f"DESCRIBE {t}").fetchall())
            cur.execute(f"CREATE TABLE IF NOT EXISTS {t} ({cols})")
            query = f"SELECT * FROM {t}"
            if t == "fact_sensor_reading":          # append only the new readings
                cur.execute(f"SELECT coalesce(max(factsensorkey),0) FROM {t}")
                query += f" WHERE factsensorkey > {cur.fetchone()[0]}"
            else:                                   # small tables: replace
                cur.execute(f"TRUNCATE {t}")
            path = f"{tmp}/{t}.csv"
            db.execute(f"COPY ({query}) TO '{path}' (HEADER)")
            with open(path) as fh:
                cur.copy_expert(f"COPY {t} FROM STDIN WITH (FORMAT csv, HEADER)", fh)
    print("published to PostgreSQL")


{"load": load, "publish": publish}[sys.argv[1]]()
