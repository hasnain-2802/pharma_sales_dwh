"""Phase 3: End-to-End Traceability & Cold Chain Performance data mart (DuckDB).

Builds on the conformed Phase 1/2 objects (dim_medicine SCD2, dim_date, dim_warehouse,
dim_carrier, fact_shipment, fact_inventory_snapshot) and adds:

  dimensions : dim_device, dim_zone, dim_vehicle, dim_alert_profile (junk), dim_hour,
               ref_medicine_limits (storage envelope per medicine)
  facts      : fact_sensor_reading            (transaction, 1 row = 1 sensor reading)
               fact_thermal_exposure_hourly   (aggregate/periodic, 1 row = 1 device x hour)
               fact_shipment_traceability     (accumulating snapshot, 1 row = 1 shipment)

Every function opens its own DuckDB connection so each can be one Airflow task.
"""
import os
import time
from contextlib import contextmanager

import duckdb
import pandas as pd

from src.transform.dwh import DB_PATH, DATA_DIR, u, dk, _extract, pg_engine

# ----------------------------------------------------------------- parameters
SHOCK_LIMIT_G = 2.5          # transit shock threshold (the source flags every reading >= 2.5 g)
SEVERE_EXCURSION_C = 3.0     # >= 3 C outside the envelope (or >= 3.5 g shock) = Critical
SEVERE_SHOCK_G = 3.5
DEFAULT_INTERVAL_MIN = 180   # minutes a reading represents when the device has no earlier reading
MAX_INTERVAL_MIN = 360       # cap so a long silent gap is not counted as exposure time

IOT_COLS = [
    "sensorreadingid", "deviceid", "devicetype", "assettype", "shipmentid", "sscc18",
    "warehouseid", "storagezoneid", "eventtimestamputc", "ingestiontimestamputc",
    "eventsequencenumber", "temperaturec", "relativehumiditypct", "latitude", "longitude",
    "dooropenflag", "shockg", "batterylevelpct", "signalstrengthdbm", "storagemintempc",
    "storagemaxtempc", "maxhumiditypct", "temperaturebreachflag", "humiditybreachflag",
    "thresholdbreachflag", "alertseverity", "readingquality", "datalatencyseconds",
    "latearrivalflag", "sourcestream",
]
DSHIP_COLS = [
    "shipmentid", "sscc18", "sealnumber", "originplantid", "destinationwarehouseid",
    "carrierid", "carriername", "transportmode", "coldchainrequiredflag",
    "temperaturemonitoringrequiredflag",
]


@contextmanager
def connect(retries=12, wait=5):
    """DuckDB allows one writer process. The micro-batch DAG and a refresh DAG can overlap,
    so wait and retry on a lock instead of failing the task."""
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = None
    for attempt in range(retries):
        try:
            con = duckdb.connect(str(DB_PATH))
            break
        except duckdb.IOException:
            if attempt == retries - 1:
                raise
            time.sleep(wait)
    try:
        yield con
    finally:
        con.close()


DDL = """
CREATE SEQUENCE IF NOT EXISTS seq_device START 1;
CREATE SEQUENCE IF NOT EXISTS seq_zone START 1;
CREATE SEQUENCE IF NOT EXISTS seq_vehicle START 1;
CREATE SEQUENCE IF NOT EXISTS seq_alert_profile START 1;

CREATE TABLE IF NOT EXISTS ref_medicine_limits (
    med_id VARCHAR, cold_chain_flag VARCHAR,
    storage_min_c DOUBLE, storage_max_c DOUBLE, max_humidity_pct DOUBLE
);
CREATE TABLE IF NOT EXISTS dim_hour (
    hour_key INTEGER, hour_label VARCHAR, day_part VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_device (
    device_key INTEGER DEFAULT nextval('seq_device'), device_id VARCHAR,
    device_type VARCHAR, asset_type VARCHAR, first_seen_date DATE
);
CREATE TABLE IF NOT EXISTS dim_zone (
    zone_key INTEGER DEFAULT nextval('seq_zone'), zone_id VARCHAR, wh_id VARCHAR,
    zone_type VARCHAR, limit_min_c DOUBLE, limit_max_c DOUBLE,
    limit_max_humidity_pct DOUBLE, has_sensor BOOLEAN DEFAULT FALSE
);
CREATE TABLE IF NOT EXISTS dim_vehicle (
    vehicle_key INTEGER DEFAULT nextval('seq_vehicle'), shipment_id VARCHAR,
    vehicle_label VARCHAR, sscc18 VARCHAR, seal_number VARCHAR, device_id VARCHAR,
    carrier_id VARCHAR, carrier_name VARCHAR, transport_mode VARCHAR,
    origin_plant_id VARCHAR, dest_wh_id VARCHAR, cold_chain_required VARCHAR,
    monitoring_required VARCHAR
);
CREATE TABLE IF NOT EXISTS dim_alert_profile (
    alert_profile_key INTEGER DEFAULT nextval('seq_alert_profile'),
    alert_severity VARCHAR, temp_breach VARCHAR, humidity_breach VARCHAR, shock_breach VARCHAR,
    reading_quality VARCHAR, late_arrival VARCHAR, door_open VARCHAR, range_check VARCHAR
);

CREATE TABLE IF NOT EXISTS fact_sensor_reading (
    sensor_reading_id VARCHAR, reading_date_key INTEGER, hour_key INTEGER, reading_ts TIMESTAMP,
    device_key INTEGER, vehicle_key INTEGER, zone_key INTEGER, wh_key INTEGER,
    med_key INTEGER, carrier_key INTEGER, alert_profile_key INTEGER,
    shipment_id VARCHAR, event_seq BIGINT,
    temperature_c DOUBLE, humidity_pct DOUBLE, shock_g DOUBLE, battery_pct DOUBLE,
    signal_dbm INTEGER, latency_sec INTEGER, latitude DOUBLE, longitude DOUBLE,
    limit_min_c DOUBLE, limit_max_c DOUBLE, limit_max_humidity_pct DOUBLE,
    temp_excursion_c DOUBLE, margin_c DOUBLE, interval_min INTEGER,
    breach_temp INTEGER, breach_humidity INTEGER, breach_shock INTEGER,
    breach_file INTEGER, flag_mismatch INTEGER,
    door_open INTEGER, is_suspect INTEGER, is_late INTEGER,
    batch_id VARCHAR, loaded_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS fact_thermal_exposure_hourly (
    reading_date_key INTEGER, hour_key INTEGER, device_key INTEGER,
    zone_key INTEGER, vehicle_key INTEGER, wh_key INTEGER, med_key INTEGER, carrier_key INTEGER,
    reading_count INTEGER, avg_temp_c DOUBLE, min_temp_c DOUBLE, max_temp_c DOUBLE,
    avg_humidity_pct DOUBLE, max_humidity_pct DOUBLE,
    temp_breach_count INTEGER, humidity_breach_count INTEGER, shock_event_count INTEGER,
    excursion_minutes DOUBLE, max_excursion_c DOUBLE, degree_minutes DOUBLE,
    min_margin_c DOUBLE, door_open_count INTEGER, suspect_count INTEGER, late_count INTEGER,
    avg_latency_sec DOUBLE, loaded_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS fact_shipment_traceability (
    shipment_id VARCHAR, dispatch_date_key INTEGER, promised_date_key INTEGER,
    actual_date_key INTEGER, wh_key INTEGER, carrier_key INTEGER, vehicle_key INTEGER,
    med_key INTEGER, ship_profile_key INTEGER,
    sscc18 VARCHAR, production_batch_id VARCHAR, manufacturing_order_id VARCHAR,
    line_count INTEGER, shipped_qty BIGINT, received_qty BIGINT, damaged_qty BIGINT,
    short_qty BIGINT, freight_cost_usd DOUBLE, distance_miles DOUBLE, transit_hours DOUBLE,
    on_time INTEGER, in_full INTEGER, otif INTEGER, lots_received INTEGER,
    reading_count INTEGER, temp_breach_count INTEGER, humidity_breach_count INTEGER,
    shock_event_count INTEGER, max_excursion_c DOUBLE, max_shock_g DOUBLE,
    min_temp_c DOUBLE, max_temp_c DOUBLE, avg_temp_c DOUBLE,
    excursion_minutes DOUBLE, degree_minutes DOUBLE,
    first_reading_ts TIMESTAMP, last_reading_ts TIMESTAMP,
    cold_chain_status VARCHAR, value_at_risk_usd DOUBLE, refreshed_at TIMESTAMP DEFAULT now()
);
"""


def _read_master_limits():
    """Storage envelope per medicine from the staged master file (01_master_data)."""
    q = ("SELECT medicineid AS med_id, coldchainflag AS cold_chain_flag, "
         "storagemintempc AS storage_min_c, storagemaxtempc AS storage_max_c, "
         "maxhumiditypct AS max_humidity_pct FROM stg.master_data")
    df = pd.read_sql(q, pg_engine())
    for c in ("storage_min_c", "storage_max_c", "max_humidity_pct"):
        df[c] = pd.to_numeric(df[c], errors="coerce")
    return df.drop_duplicates("med_id", keep="last")


def init_trace_schema():
    limits = _read_master_limits()
    with connect() as con:
        for stmt in DDL.split(";"):
            if stmt.strip():
                con.execute(stmt)
        # default (unknown) members so facts never carry NULL foreign keys
        con.execute("""INSERT INTO dim_device (device_key, device_id, device_type, asset_type)
                       SELECT -1, 'UNKNOWN', 'Unknown', 'Unknown'
                       WHERE NOT EXISTS (SELECT 1 FROM dim_device WHERE device_key = -1)""")
        con.execute("""INSERT INTO dim_zone (zone_key, zone_id, wh_id, zone_type)
                       SELECT -1, 'UNKNOWN', 'UNKNOWN', 'Unknown'
                       WHERE NOT EXISTS (SELECT 1 FROM dim_zone WHERE zone_key = -1)""")
        con.execute("""INSERT INTO dim_vehicle (vehicle_key, shipment_id, vehicle_label, carrier_id,
                           carrier_name, transport_mode)
                       SELECT -1, 'UNKNOWN', 'No vehicle (warehouse reading)', 'UNKNOWN', 'Unknown', 'Unknown'
                       WHERE NOT EXISTS (SELECT 1 FROM dim_vehicle WHERE vehicle_key = -1)""")
        con.execute("""INSERT INTO dim_alert_profile (alert_profile_key, alert_severity)
                       SELECT -1, 'Unknown'
                       WHERE NOT EXISTS (SELECT 1 FROM dim_alert_profile WHERE alert_profile_key = -1)""")
        if con.execute("SELECT count(*) FROM dim_hour").fetchone()[0] == 0:
            con.execute("""INSERT INTO dim_hour
                SELECT h, lpad(CAST(h AS VARCHAR), 2, '0') || ':00',
                       CASE WHEN h < 6 THEN 'Night' WHEN h < 12 THEN 'Morning'
                            WHEN h < 18 THEN 'Afternoon' ELSE 'Evening' END
                FROM range(0, 24) t(h)""")
        con.execute("DELETE FROM ref_medicine_limits")
        con.execute("INSERT INTO ref_medicine_limits SELECT * FROM limits")
        # more role-playing views over the one physical dim_date
        for role in ("reading", "exposure"):
            con.execute(f"""
                CREATE OR REPLACE VIEW dim_{role}_date AS
                SELECT date_key AS {role}_date_key, full_date AS {role}_date,
                       cal_year AS {role}_year, cal_quarter AS {role}_quarter,
                       cal_month AS {role}_month, month_name AS {role}_month_name,
                       year_month AS {role}_year_month
                FROM dim_date""")
    return "trace schema ready"


def extract_trace():
    with connect() as con:
        return {
            "iot": _extract(con, "iot", "stg.iot_streaming_data", IOT_COLS),
            "dship": _extract(con, "dship", "stg.manufacturer_delivery_data", DSHIP_COLS),
        }


def _views(con):
    """v_iot: cleaned + enriched readings of the batches in raw_iot.
    Applies the dynamic range validation: the allowed envelope comes from the medicine
    on the shipment (ref_medicine_limits via fact_shipment), falling back to the limits
    carried on the reading itself (warehouse zones)."""
    con.execute(f"""
    CREATE OR REPLACE TEMP VIEW v_iot AS
    WITH b AS (
        SELECT sensorreadingid AS sensor_reading_id,
               TRY_CAST(replace(replace(eventtimestamputc, 'T', ' '), 'Z', '') AS TIMESTAMP) AS reading_ts,
               {u('deviceid', 'UNKNOWN')} AS device_id, {u('devicetype')} AS device_type,
               CASE WHEN assettype IN ('Shipment', 'ShipmentContainer') THEN 'Shipment'
                    WHEN assettype = 'WarehouseZone' THEN 'WarehouseZone' ELSE 'Unknown' END AS asset_type,
               NULLIF(TRIM(shipmentid), '') AS shipment_id,
               NULLIF(TRIM(storagezoneid), '') AS zone_id,
               NULLIF(TRIM(warehouseid), '') AS wh_id_raw,
               TRY_CAST(TRY_CAST(eventsequencenumber AS DOUBLE) AS BIGINT) AS event_seq,
               TRY_CAST(temperaturec AS DOUBLE) AS temperature_c,
               TRY_CAST(relativehumiditypct AS DOUBLE) AS humidity_pct,
               TRY_CAST(latitude AS DOUBLE) AS latitude, TRY_CAST(longitude AS DOUBLE) AS longitude,
               COALESCE(TRY_CAST(shockg AS DOUBLE), 0) AS shock_g,
               TRY_CAST(batterylevelpct AS DOUBLE) AS battery_pct,
               TRY_CAST(TRY_CAST(signalstrengthdbm AS DOUBLE) AS INTEGER) AS signal_dbm,
               TRY_CAST(TRY_CAST(datalatencyseconds AS DOUBLE) AS INTEGER) AS latency_sec,
               TRY_CAST(storagemintempc AS DOUBLE) AS row_min_c,
               TRY_CAST(storagemaxtempc AS DOUBLE) AS row_max_c,
               TRY_CAST(maxhumiditypct AS DOUBLE) AS row_hum_c,
               CASE WHEN thresholdbreachflag = 'Y' OR temperaturebreachflag = 'Y'
                         OR humiditybreachflag = 'Y' THEN 1 ELSE 0 END AS breach_file,
               {u('alertseverity')} AS alert_severity, {u('readingquality')} AS reading_quality,
               CASE WHEN latearrivalflag = 'Y' THEN 1 ELSE 0 END AS is_late,
               CASE WHEN dooropenflag = 'Y' THEN 1 ELSE 0 END AS door_open,
               _batch_id AS batch_id
        FROM raw_iot
        WHERE sensorreadingid IS NOT NULL AND TRIM(sensorreadingid) <> ''
        QUALIFY row_number() OVER (PARTITION BY sensorreadingid ORDER BY _batch_id) = 1
    ), ship_med AS (
        SELECT shipment_id, min(med_key) AS med_key FROM fact_shipment
        WHERE med_key <> -1 GROUP BY shipment_id
    ), prior AS (
        SELECT d.device_id, max(f.reading_ts) AS last_ts
        FROM fact_sensor_reading f JOIN dim_device d ON d.device_key = f.device_key
        GROUP BY d.device_id
    ), c AS (
        SELECT b.*, COALESCE(sm.med_key, -1) AS med_key,
               COALESCE(ml.storage_min_c, b.row_min_c) AS limit_min_c,
               COALESCE(ml.storage_max_c, b.row_max_c) AS limit_max_c,
               COALESCE(ml.max_humidity_pct, b.row_hum_c) AS limit_hum_c,
               COALESCE(lag(b.reading_ts) OVER (PARTITION BY b.device_id ORDER BY b.reading_ts),
                        p.last_ts) AS prev_ts
        FROM b
        LEFT JOIN ship_med sm ON sm.shipment_id = b.shipment_id
        LEFT JOIN dim_medicine dm ON dm.med_key = sm.med_key
        LEFT JOIN ref_medicine_limits ml ON ml.med_id = dm.med_id
        LEFT JOIN prior p ON p.device_id = b.device_id
        WHERE b.reading_ts IS NOT NULL AND b.temperature_c IS NOT NULL
    ), e AS (
        SELECT c.*,
               CASE WHEN limit_min_c IS NULL OR limit_max_c IS NULL THEN 0.0
                    ELSE greatest(limit_min_c - temperature_c, temperature_c - limit_max_c, 0.0) END AS temp_excursion_c,
               CASE WHEN limit_min_c IS NULL OR limit_max_c IS NULL THEN NULL
                    ELSE least(temperature_c - limit_min_c, limit_max_c - temperature_c) END AS margin_c,
               CASE WHEN prev_ts IS NULL THEN {DEFAULT_INTERVAL_MIN}
                    ELSE least(greatest(date_diff('minute', prev_ts, reading_ts), 1), {MAX_INTERVAL_MIN})
               END AS interval_min
        FROM c
    )
    SELECT e.*,
           CASE WHEN temp_excursion_c > 0 THEN 1 ELSE 0 END AS breach_temp,
           CASE WHEN limit_hum_c IS NOT NULL AND humidity_pct > limit_hum_c THEN 1 ELSE 0 END AS breach_humidity,
           CASE WHEN shock_g >= {SHOCK_LIMIT_G} THEN 1 ELSE 0 END AS breach_shock,
           CASE WHEN (temp_excursion_c > 0 OR (limit_hum_c IS NOT NULL AND humidity_pct > limit_hum_c)
                      OR shock_g >= {SHOCK_LIMIT_G}) <> (breach_file = 1) THEN 1 ELSE 0 END AS flag_mismatch,
           CASE WHEN reading_quality = 'Suspect' THEN 1 ELSE 0 END AS is_suspect
    FROM e
    """)


def _range_check_sql(alias="v"):
    return (f"CASE WHEN {alias}.flag_mismatch = 1 THEN 'FLAG_MISMATCH' "
            f"WHEN {alias}.breach_temp + {alias}.breach_humidity + {alias}.breach_shock > 0 "
            f"THEN 'OUT_OF_RANGE' ELSE 'IN_RANGE' END")


def _yn(col):
    return f"CASE WHEN {col} = 1 THEN 'Y' ELSE 'N' END"


def load_trace_dims():
    with connect() as con:
        _views(con)
        # --- devices (SCD 1)
        con.execute("""
            INSERT INTO dim_device (device_id, device_type, asset_type, first_seen_date)
            SELECT device_id, any_value(device_type), any_value(asset_type), min(reading_ts)::DATE
            FROM v_iot v
            WHERE NOT EXISTS (SELECT 1 FROM dim_device d WHERE d.device_id = v.device_id)
            GROUP BY device_id""")
        # --- zones: those with sensors, then zones only known from inventory
        zt = ("CASE WHEN {z} LIKE '%-COLD-%' THEN 'COLD' WHEN {z} LIKE '%-AMB-%' THEN 'AMBIENT' "
              "ELSE 'OTHER' END")
        con.execute(f"""
            INSERT INTO dim_zone (zone_id, wh_id, zone_type, limit_min_c, limit_max_c,
                                  limit_max_humidity_pct, has_sensor)
            SELECT zone_id, COALESCE(any_value(wh_id_raw), left(zone_id, 5)), {zt.format(z='zone_id')},
                   mode(row_min_c), mode(row_max_c), mode(row_hum_c), TRUE
            FROM v_iot v WHERE zone_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM dim_zone z WHERE z.zone_id = v.zone_id)
            GROUP BY zone_id""")
        con.execute("""UPDATE dim_zone SET has_sensor = TRUE
                       WHERE zone_key <> -1 AND zone_id IN (SELECT DISTINCT zone_id FROM v_iot WHERE zone_id IS NOT NULL)""")
        con.execute(f"""
            INSERT INTO dim_zone (zone_id, wh_id, zone_type, limit_min_c, limit_max_c,
                                  limit_max_humidity_pct, has_sensor)
            SELECT s.zone_id, left(s.zone_id, 5), {zt.format(z='s.zone_id')},
                   CASE WHEN s.zone_id LIKE '%-COLD-%' THEN 2.0 ELSE 15.0 END,
                   CASE WHEN s.zone_id LIKE '%-COLD-%' THEN 8.0 ELSE 25.0 END,
                   CASE WHEN s.zone_id LIKE '%-COLD-%' THEN 75.0 ELSE 65.0 END, FALSE
            FROM (SELECT DISTINCT storage_zone_id AS zone_id FROM fact_inventory_snapshot
                  WHERE storage_zone_id IS NOT NULL) s
            WHERE NOT EXISTS (SELECT 1 FROM dim_zone z WHERE z.zone_id = s.zone_id)""")
        # --- vehicles: one transport unit (trailer logger) per shipment
        con.execute("""
            INSERT INTO dim_vehicle (shipment_id, vehicle_label, sscc18, seal_number, carrier_id,
                carrier_name, transport_mode, origin_plant_id, dest_wh_id,
                cold_chain_required, monitoring_required)
            SELECT s.shipmentid,
                   COALESCE(any_value(s.carrierid), 'UNKNOWN') || '/' ||
                       COALESCE(any_value(s.transportmode), 'n/a') || '/' || right(s.shipmentid, 7),
                   any_value(s.sscc18), any_value(s.sealnumber),
                   COALESCE(NULLIF(TRIM(any_value(s.carrierid)), ''), 'UNKNOWN'),
                   COALESCE(NULLIF(TRIM(any_value(s.carriername)), ''), 'Unknown'),
                   COALESCE(NULLIF(TRIM(any_value(s.transportmode)), ''), 'Unknown'),
                   any_value(s.originplantid), any_value(s.destinationwarehouseid),
                   any_value(s.coldchainrequiredflag), any_value(s.temperaturemonitoringrequiredflag)
            FROM raw_dship s
            WHERE s.shipmentid IS NOT NULL AND TRIM(s.shipmentid) <> ''
              AND NOT EXISTS (SELECT 1 FROM dim_vehicle d WHERE d.shipment_id = s.shipmentid)
            GROUP BY s.shipmentid""")
        # shipments seen only on the IoT stream (not yet in the delivery file)
        con.execute("""
            INSERT INTO dim_vehicle (shipment_id, vehicle_label, carrier_id, carrier_name, transport_mode)
            SELECT DISTINCT v.shipment_id, 'UNKNOWN/n/a/' || right(v.shipment_id, 7), 'UNKNOWN', 'Unknown', 'Unknown'
            FROM v_iot v WHERE v.shipment_id IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM dim_vehicle d WHERE d.shipment_id = v.shipment_id)""")
        con.execute("""
            UPDATE dim_vehicle d SET device_id = s.device_id
            FROM (SELECT shipment_id, any_value(device_id) AS device_id FROM v_iot
                  WHERE asset_type = 'Shipment' AND shipment_id IS NOT NULL GROUP BY 1) s
            WHERE d.shipment_id = s.shipment_id AND d.device_id IS NULL""")
        # --- junk dimension: alert / quality / validation flags
        con.execute(f"""
            INSERT INTO dim_alert_profile (alert_severity, temp_breach, humidity_breach, shock_breach,
                reading_quality, late_arrival, door_open, range_check)
            SELECT DISTINCT v.alert_severity, {_yn('v.breach_temp')}, {_yn('v.breach_humidity')},
                   {_yn('v.breach_shock')}, v.reading_quality, {_yn('v.is_late')}, {_yn('v.door_open')},
                   {_range_check_sql()}
            FROM v_iot v
            WHERE NOT EXISTS (SELECT 1 FROM dim_alert_profile p
                WHERE p.alert_severity = v.alert_severity AND p.temp_breach = {_yn('v.breach_temp')}
                  AND p.humidity_breach = {_yn('v.breach_humidity')}
                  AND p.shock_breach = {_yn('v.breach_shock')}
                  AND p.reading_quality = v.reading_quality AND p.late_arrival = {_yn('v.is_late')}
                  AND p.door_open = {_yn('v.door_open')} AND p.range_check = {_range_check_sql()})""")
        return {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0]
                for t in ("dim_device", "dim_zone", "dim_vehicle", "dim_alert_profile")}


def load_fact_sensor_reading():
    with connect() as con:
        _views(con)
        con.execute(f"""
        INSERT INTO fact_sensor_reading
            (sensor_reading_id, reading_date_key, hour_key, reading_ts, device_key, vehicle_key,
             zone_key, wh_key, med_key, carrier_key, alert_profile_key, shipment_id, event_seq,
             temperature_c, humidity_pct, shock_g, battery_pct, signal_dbm, latency_sec,
             latitude, longitude, limit_min_c, limit_max_c, limit_max_humidity_pct,
             temp_excursion_c, margin_c, interval_min, breach_temp, breach_humidity, breach_shock,
             breach_file, flag_mismatch, door_open, is_suspect, is_late, batch_id)
        SELECT v.sensor_reading_id, {dk('v.reading_ts')}, hour(v.reading_ts), v.reading_ts,
               COALESCE(d.device_key, -1), COALESCE(vh.vehicle_key, -1), COALESCE(z.zone_key, -1),
               COALESCE(w.wh_key, -1), v.med_key, COALESCE(c.carrier_key, -1),
               COALESCE(p.alert_profile_key, -1), v.shipment_id, v.event_seq,
               v.temperature_c, v.humidity_pct, v.shock_g, v.battery_pct, v.signal_dbm, v.latency_sec,
               v.latitude, v.longitude, v.limit_min_c, v.limit_max_c, v.limit_hum_c,
               v.temp_excursion_c, v.margin_c, v.interval_min, v.breach_temp, v.breach_humidity,
               v.breach_shock, v.breach_file, v.flag_mismatch, v.door_open, v.is_suspect, v.is_late,
               v.batch_id
        FROM v_iot v
        LEFT JOIN dim_device d ON d.device_id = v.device_id
        LEFT JOIN dim_vehicle vh ON vh.shipment_id = v.shipment_id
        LEFT JOIN dim_zone z ON z.zone_id = v.zone_id
        LEFT JOIN dim_warehouse w ON w.wh_id = COALESCE(v.wh_id_raw, vh.dest_wh_id, z.wh_id)
        LEFT JOIN dim_carrier c ON c.carrier_id = vh.carrier_id
        LEFT JOIN dim_alert_profile p ON p.alert_severity = v.alert_severity
             AND p.temp_breach = {_yn('v.breach_temp')} AND p.humidity_breach = {_yn('v.breach_humidity')}
             AND p.shock_breach = {_yn('v.breach_shock')} AND p.reading_quality = v.reading_quality
             AND p.late_arrival = {_yn('v.is_late')} AND p.door_open = {_yn('v.door_open')}
             AND p.range_check = {_range_check_sql()}
        WHERE NOT EXISTS (SELECT 1 FROM fact_sensor_reading f
                          WHERE f.sensor_reading_id = v.sensor_reading_id)
        ORDER BY v.reading_ts""")
        return con.execute("SELECT count(*) FROM fact_sensor_reading").fetchone()[0]


def build_hourly_exposure():
    """Aggregate telemetry into the hourly thermal exposure fact. Only the device-hours that
    received new readings are rebuilt, so a 1-5 minute micro-batch stays cheap."""
    with connect() as con:
        con.execute("""
            CREATE OR REPLACE TEMP TABLE touched AS
            SELECT DISTINCT device_key, reading_date_key, hour_key FROM fact_sensor_reading
            WHERE batch_id IN (SELECT DISTINCT _batch_id FROM raw_iot)""")
        con.execute("""
            DELETE FROM fact_thermal_exposure_hourly t
            WHERE EXISTS (SELECT 1 FROM touched x WHERE x.device_key = t.device_key
                          AND x.reading_date_key = t.reading_date_key AND x.hour_key = t.hour_key)""")
        con.execute("""
            INSERT INTO fact_thermal_exposure_hourly
                (reading_date_key, hour_key, device_key, zone_key, vehicle_key, wh_key, med_key,
                 carrier_key, reading_count, avg_temp_c, min_temp_c, max_temp_c, avg_humidity_pct,
                 max_humidity_pct, temp_breach_count, humidity_breach_count, shock_event_count,
                 excursion_minutes, max_excursion_c, degree_minutes, min_margin_c, door_open_count,
                 suspect_count, late_count, avg_latency_sec)
            SELECT f.reading_date_key, f.hour_key, f.device_key,
                   any_value(f.zone_key), any_value(f.vehicle_key), any_value(f.wh_key),
                   any_value(f.med_key), any_value(f.carrier_key),
                   count(*), round(avg(f.temperature_c), 3), min(f.temperature_c), max(f.temperature_c),
                   round(avg(f.humidity_pct), 2), max(f.humidity_pct),
                   sum(f.breach_temp), sum(f.breach_humidity), sum(f.breach_shock),
                   sum(CASE WHEN f.breach_temp = 1 THEN f.interval_min ELSE 0 END),
                   max(f.temp_excursion_c), round(sum(f.temp_excursion_c * f.interval_min), 2),
                   min(f.margin_c), sum(f.door_open), sum(f.is_suspect), sum(f.is_late),
                   round(avg(f.latency_sec), 1)
            FROM fact_sensor_reading f
            JOIN touched t ON t.device_key = f.device_key AND t.reading_date_key = f.reading_date_key
                          AND t.hour_key = f.hour_key
            GROUP BY f.reading_date_key, f.hour_key, f.device_key""")
        return con.execute("SELECT count(*) FROM fact_thermal_exposure_hourly").fetchone()[0]


def build_shipment_traceability():
    """Accumulating snapshot: one row per shipment joining the delivery lines (OTIF, freight),
    the manufacturing batch, the received warehouse lots and the in-transit telemetry."""
    with connect() as con:
        con.execute("DELETE FROM fact_shipment_traceability")
        con.execute(f"""
        INSERT INTO fact_shipment_traceability
            (shipment_id, dispatch_date_key, promised_date_key, actual_date_key, wh_key, carrier_key,
             vehicle_key, med_key, ship_profile_key, sscc18, production_batch_id,
             manufacturing_order_id, line_count, shipped_qty, received_qty, damaged_qty, short_qty,
             freight_cost_usd, distance_miles, transit_hours, on_time, in_full, otif, lots_received,
             reading_count, temp_breach_count, humidity_breach_count, shock_event_count,
             max_excursion_c, max_shock_g, min_temp_c, max_temp_c, avg_temp_c, excursion_minutes,
             degree_minutes, first_reading_ts, last_reading_ts, cold_chain_status, value_at_risk_usd)
        WITH ship AS (
            SELECT s.shipment_id, min(s.dispatch_date_key) AS dispatch_date_key,
                   min(s.promised_date_key) AS promised_date_key, max(s.actual_date_key) AS actual_date_key,
                   any_value(s.wh_key) AS wh_key, any_value(s.carrier_key) AS carrier_key,
                   min(CASE WHEN s.med_key <> -1 THEN s.med_key END) AS med_key,
                   any_value(s.ship_profile_key) AS ship_profile_key, any_value(s.sscc18) AS sscc18,
                   any_value(s.production_batch_id) AS production_batch_id,
                   any_value(s.manufacturing_order_id) AS manufacturing_order_id,
                   count(*) AS line_count, sum(s.shipped_qty) AS shipped_qty,
                   sum(s.received_qty) AS received_qty, sum(s.damaged_qty) AS damaged_qty,
                   sum(s.short_qty) AS short_qty, sum(s.freight_cost_usd) AS freight_cost_usd,
                   max(s.distance_miles) AS distance_miles, max(s.transit_hours) AS transit_hours,
                   min(s.on_time) AS on_time, min(s.in_full) AS in_full, min(s.otif) AS otif,
                   sum(s.received_qty * COALESCE(m.wholesale_price_usd, 0)) AS received_value_usd
            FROM fact_shipment s LEFT JOIN dim_medicine m ON m.med_key = s.med_key
            GROUP BY s.shipment_id
        ), tele AS (
            SELECT shipment_id, any_value(vehicle_key) AS vehicle_key, count(*) AS reading_count,
                   sum(breach_temp) AS temp_breach_count, sum(breach_humidity) AS humidity_breach_count,
                   sum(breach_shock) AS shock_event_count, max(temp_excursion_c) AS max_excursion_c,
                   max(shock_g) AS max_shock_g, min(temperature_c) AS min_temp_c,
                   max(temperature_c) AS max_temp_c, round(avg(temperature_c), 2) AS avg_temp_c,
                   sum(CASE WHEN breach_temp = 1 THEN interval_min ELSE 0 END) AS excursion_minutes,
                   round(sum(temp_excursion_c * interval_min), 2) AS degree_minutes,
                   min(reading_ts) AS first_ts, max(reading_ts) AS last_ts
            FROM fact_sensor_reading WHERE shipment_id IS NOT NULL GROUP BY shipment_id
        ), lots AS (
            SELECT inbound_shipment_id AS shipment_id, count(DISTINCT warehouse_lot_id) AS lots_received
            FROM fact_inventory_snapshot GROUP BY inbound_shipment_id
        )
        SELECT s.shipment_id, s.dispatch_date_key, s.promised_date_key, s.actual_date_key, s.wh_key,
               s.carrier_key, COALESCE(t.vehicle_key, v.vehicle_key, -1), COALESCE(s.med_key, -1),
               s.ship_profile_key, s.sscc18, s.production_batch_id, s.manufacturing_order_id,
               s.line_count, s.shipped_qty, s.received_qty, s.damaged_qty, s.short_qty,
               s.freight_cost_usd, s.distance_miles, s.transit_hours, s.on_time, s.in_full, s.otif,
               COALESCE(l.lots_received, 0), COALESCE(t.reading_count, 0),
               COALESCE(t.temp_breach_count, 0), COALESCE(t.humidity_breach_count, 0),
               COALESCE(t.shock_event_count, 0), COALESCE(t.max_excursion_c, 0), t.max_shock_g,
               t.min_temp_c, t.max_temp_c, t.avg_temp_c, COALESCE(t.excursion_minutes, 0),
               COALESCE(t.degree_minutes, 0), t.first_ts, t.last_ts,
               CASE WHEN t.reading_count IS NULL THEN 'Unmonitored'
                    WHEN t.temp_breach_count = 0 AND t.humidity_breach_count = 0 THEN 'Compliant'
                    WHEN t.max_excursion_c < {SEVERE_EXCURSION_C} THEN 'Minor excursion'
                    ELSE 'Major excursion' END,
               CASE WHEN COALESCE(t.temp_breach_count, 0) > 0 THEN round(s.received_value_usd, 2) ELSE 0 END
        FROM ship s
        LEFT JOIN tele t ON t.shipment_id = s.shipment_id
        LEFT JOIN dim_vehicle v ON v.shipment_id = s.shipment_id
        LEFT JOIN lots l ON l.shipment_id = s.shipment_id""")
        return con.execute("SELECT count(*) FROM fact_shipment_traceability").fetchone()[0]


def commit_trace_batches():
    with connect() as con:
        for src in ("iot", "dship"):
            con.execute(f"""INSERT INTO etl_loaded_batches (source, batch_id)
                            SELECT DISTINCT '{src}', _batch_id FROM raw_{src}""")
    return "trace batches committed"


def export_trace_parquet():
    """Hive-partitioned parquet copy of the hourly exposure fact (partition by year_month)."""
    out = DATA_DIR / "parquet" / "fact_thermal_exposure_hourly"
    out.mkdir(parents=True, exist_ok=True)
    with connect() as con:
        con.execute(f"""
        COPY (SELECT f.*, d.year_month FROM fact_thermal_exposure_hourly f
              JOIN dim_date d ON d.date_key = f.reading_date_key ORDER BY d.year_month)
        TO '{out}' (FORMAT PARQUET, PARTITION_BY (year_month), OVERWRITE_OR_IGNORE)""")
    return str(out)


def validate_trace():
    with connect() as con:
        q = lambda s: con.execute(s).fetchone()[0]
        out = {
            "dim_device": q("SELECT count(*) FROM dim_device"),
            "dim_zone": q("SELECT count(*) FROM dim_zone"),
            "dim_vehicle": q("SELECT count(*) FROM dim_vehicle"),
            "dim_alert_profile": q("SELECT count(*) FROM dim_alert_profile"),
            "fact_sensor_reading": q("SELECT count(*) FROM fact_sensor_reading"),
            "fact_thermal_exposure_hourly": q("SELECT count(*) FROM fact_thermal_exposure_hourly"),
            "fact_shipment_traceability": q("SELECT count(*) FROM fact_shipment_traceability"),
            "reading_dupes": q("SELECT count(*) - count(DISTINCT sensor_reading_id) FROM fact_sensor_reading"),
            "hourly_dupes": q("""SELECT count(*) - count(DISTINCT (device_key, reading_date_key, hour_key))
                                 FROM fact_thermal_exposure_hourly"""),
            "trace_dupes": q("SELECT count(*) - count(DISTINCT shipment_id) FROM fact_shipment_traceability"),
            "reading_unknown_device": q("SELECT count(*) FROM fact_sensor_reading WHERE device_key = -1"),
            "transit_unknown_vehicle": q("""SELECT count(*) FROM fact_sensor_reading
                                            WHERE shipment_id IS NOT NULL AND vehicle_key = -1"""),
            "zone_unknown_zone": q("""SELECT count(*) FROM fact_sensor_reading
                                      WHERE shipment_id IS NULL AND zone_key = -1"""),
            "reading_unknown_wh": q("SELECT count(*) FROM fact_sensor_reading WHERE wh_key = -1"),
            "transit_unknown_med": q("""SELECT count(*) FROM fact_sensor_reading
                                        WHERE shipment_id IS NOT NULL AND med_key = -1"""),
            "flag_mismatch_rows": q("SELECT coalesce(sum(flag_mismatch), 0) FROM fact_sensor_reading"),
            "shipments_unmonitored": q("""SELECT count(*) FROM fact_shipment_traceability
                                          WHERE cold_chain_status = 'Unmonitored'"""),
            "hourly_vs_fact_readings": q("""SELECT (SELECT sum(reading_count) FROM fact_thermal_exposure_hourly)
                                                  - (SELECT count(*) FROM fact_sensor_reading)"""),
        }
        print(out)
        if out["reading_dupes"] or out["hourly_dupes"] or out["trace_dupes"]:
            raise ValueError(f"duplicate keys in Phase 3 facts: {out}")
        if out["hourly_vs_fact_readings"] != 0:
            raise ValueError(f"hourly exposure does not reconcile with readings: {out}")
        return out


def run_incremental():
    """Everything the micro-batch DAG needs after a slice of new telemetry is staged."""
    res = {"extract": extract_trace()}
    if res["extract"]["iot"] == 0 and res["extract"]["dship"] == 0:
        return {**res, "skipped": "no new staged rows"}
    res["dims"] = load_trace_dims()
    res["readings"] = load_fact_sensor_reading()
    res["hourly"] = build_hourly_exposure()
    res["shipments"] = build_shipment_traceability()
    commit_trace_batches()
    return res
