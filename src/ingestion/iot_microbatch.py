"""IoT micro-batch streaming ingestion (Phase 3).

A scheduled Airflow DAG (every 2 min) calls run_microbatches(): it takes the next slices of the
sensor feed, validates every reading, loads valid rows into stg.iot_streaming_data and records
metrics (ops.batch_ingestion_log, ops.iot_validation_log) and excursion alerts (ops.iot_alerts).

Validation per reading:
  structural : id / device / timestamp present and parseable, numeric temperature in the sensor's
               physical range, humidity 0-100, an asset key (shipment id or storage zone),
               no duplicate SensorReadingID (inside the slice or already staged)
  dynamic range : the allowed envelope is looked up from the medicine on the shipment
               (delivery line -> master data); for warehouse zones the limits on the reading are used.
               Temperature / humidity / shock breaches are recomputed (not trusted from the flag),
               compared with the device's own flag, and breaches raise an alert.
"""
import io
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
FEED = DATA_DIR / "stream_feed"
SOURCE = "07_iot_streaming_data"
# The Phase 1 dashboards separate batch from streaming on file_name: 'api_stream' = streaming
# (Streaming Ingestion dashboard), anything else = a batch file load (Batch Ingestion dashboard).
# Micro-batches are streaming, so they are logged as 'api_stream'.
LOG_FILE = "api_stream"

SENSOR_MIN_C, SENSOR_MAX_C = -40.0, 90.0       # physical range of the loggers
SHOCK_LIMIT_G, SEVERE_C, SEVERE_G = 2.5, 3.0, 3.5

HEADER = [
    "SensorReadingID", "DeviceID", "DeviceType", "AssetType", "ShipmentID", "SSCC18", "WarehouseID",
    "StorageZoneID", "EventTimestampUTC", "IngestionTimestampUTC", "EventSequenceNumber",
    "TemperatureC", "RelativeHumidityPct", "Latitude", "Longitude", "DoorOpenFlag", "ShockG",
    "BatteryLevelPct", "SignalStrengthDbm", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
    "TemperatureBreachFlag", "HumidityBreachFlag", "ThresholdBreachFlag", "AlertSeverity",
    "ReadingQuality", "DataLatencySeconds", "LateArrivalFlag", "SourceStream",
]

OPS_DDL = """
CREATE TABLE IF NOT EXISTS ops.iot_stream_state (
    feed_file TEXT PRIMARY KEY, rows_total BIGINT, rows_sent BIGINT DEFAULT 0,
    status TEXT DEFAULT 'PENDING', registered_at TIMESTAMP DEFAULT now(), updated_at TIMESTAMP DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.iot_validation_log (
    batch_id TEXT PRIMARY KEY, processed_at TIMESTAMP DEFAULT now(), feed_file TEXT, offset_start BIGINT,
    rows_read INT, rows_loaded INT, rows_rejected INT, temp_breaches INT, humidity_breaches INT,
    shock_events INT, flag_mismatches INT, suspect_rows INT, late_rows INT, alerts_raised INT,
    avg_latency_sec NUMERIC(12,2), max_event_ts TIMESTAMP
);
CREATE TABLE IF NOT EXISTS ops.iot_alerts (
    alert_id BIGSERIAL PRIMARY KEY, raised_at TIMESTAMP DEFAULT now(), batch_id TEXT,
    sensor_reading_id TEXT, device_id TEXT, asset_type TEXT, shipment_id TEXT, zone_id TEXT, wh_id TEXT,
    event_ts TIMESTAMP, breach_type TEXT, temperature_c NUMERIC, humidity_pct NUMERIC, shock_g NUMERIC,
    limit_min_c NUMERIC, limit_max_c NUMERIC, excursion_c NUMERIC, severity TEXT, status TEXT DEFAULT 'OPEN'
);
"""


def _engine():
    return create_engine(os.environ["STAGING_DB_URL"])


def init_ops():
    eng = _engine()
    with eng.begin() as c:
        for stmt in OPS_DDL.split(";"):
            if stmt.strip():
                c.execute(text(stmt))
        # the Phase 1 API created these two columns with a typo; align them with the file loader
        has = {r[0] for r in c.execute(text(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='stg' AND table_name='iot_streaming_data'"))}
        if has:
            if "storageminttempc" in has and "storagemintempc" not in has:
                c.execute(text("ALTER TABLE stg.iot_streaming_data RENAME COLUMN storageminttempc TO storagemintempc"))
            if "storagemaxttempc" in has and "storagemaxtempc" not in has:
                c.execute(text("ALTER TABLE stg.iot_streaming_data RENAME COLUMN storagemaxttempc TO storagemaxtempc"))
            c.execute(text("CREATE INDEX IF NOT EXISTS ix_iot_sensorreadingid "
                           "ON stg.iot_streaming_data (sensorreadingid)"))
    return "ops tables ready"


def register_feeds():
    """Register new feed files (written by the generator) so the micro-batch can consume them."""
    FEED.mkdir(parents=True, exist_ok=True)
    eng = _engine()
    added = []
    with eng.begin() as c:
        known = {r[0] for r in c.execute(text("SELECT feed_file FROM ops.iot_stream_state"))}
        for p in sorted(FEED.glob("*.csv")):
            if p.name in known:
                continue
            with open(p, "rb") as fh:
                total = sum(1 for _ in fh) - 1
            c.execute(text("INSERT INTO ops.iot_stream_state (feed_file, rows_total) VALUES (:f, :n)"),
                      {"f": p.name, "n": max(total, 0)})
            added.append(p.name)
    return added


def pending_rows():
    with _engine().connect() as c:
        return c.execute(text("SELECT coalesce(sum(rows_total - rows_sent), 0) FROM ops.iot_stream_state "
                              "WHERE status <> 'DONE'")).scalar()


def _limits(eng):
    """shipment id -> (min C, max C, max humidity %) from the medicine on the delivery line."""
    q = text("""SELECT d.shipmentid, m.storagemintempc, m.storagemaxtempc, m.maxhumiditypct
                FROM stg.manufacturer_delivery_data d JOIN stg.master_data m ON m.medicineid = d.medicineid""")
    out = {}
    with eng.connect() as c:
        for sid, lo, hi, hm in c.execute(q):
            try:
                out.setdefault(sid, (float(lo), float(hi), float(hm)))
            except (TypeError, ValueError):
                continue
    return out


def validate_batch(df, limits, existing_ids=frozenset()):
    """Returns (good, rejects, alerts, stats). `df` has the original CamelCase header as strings."""
    d = df.copy()
    d["_reason"] = ""

    def mark(mask, reason):
        d.loc[mask & (d["_reason"] == ""), "_reason"] = reason

    blank = lambda col: d[col].astype(str).str.strip() == ""
    mark(blank("SensorReadingID"), "missing_sensor_reading_id")
    mark(blank("DeviceID"), "missing_device_id")
    ts = pd.to_datetime(d["EventTimestampUTC"].str.replace("T", " ").str.replace("Z", ""), errors="coerce")
    mark(ts.isna(), "invalid_event_timestamp")
    temp = pd.to_numeric(d["TemperatureC"], errors="coerce")
    mark(temp.isna(), "invalid_temperature")
    mark((temp < SENSOR_MIN_C) | (temp > SENSOR_MAX_C), "temperature_out_of_sensor_range")
    hum = pd.to_numeric(d["RelativeHumidityPct"], errors="coerce")
    mark(hum.notna() & ((hum < 0) | (hum > 100)), "humidity_out_of_range")
    ship = d["AssetType"].isin(["Shipment", "ShipmentContainer"])
    zone = d["AssetType"] == "WarehouseZone"
    mark(~(ship | zone), "unknown_asset_type")
    mark(ship & blank("ShipmentID"), "missing_shipment_id")
    mark(zone & blank("StorageZoneID"), "missing_storage_zone_id")
    mark(d["SensorReadingID"].duplicated(keep="first") & (d["_reason"] == ""), "duplicate_in_batch")
    mark(d["SensorReadingID"].isin(existing_ids), "duplicate_already_staged")

    bad = d["_reason"] != ""
    good, rejects = d[~bad].copy(), d[bad].copy()

    # ---- dynamic range validation on the good rows
    g = good
    t = pd.to_numeric(g["TemperatureC"], errors="coerce")
    h = pd.to_numeric(g["RelativeHumidityPct"], errors="coerce")
    sh = pd.to_numeric(g["ShockG"], errors="coerce").fillna(0)
    row_lim = lambda col: pd.to_numeric(g[col], errors="coerce")
    lo, hi, hm = row_lim("StorageMinTempC"), row_lim("StorageMaxTempC"), row_lim("MaxHumidityPct")
    for i, sid in g["ShipmentID"].items():
        if sid in limits:
            lo.at[i], hi.at[i], hm.at[i] = limits[sid]
    exc = (lo - t).clip(lower=0).combine((t - hi).clip(lower=0), max).fillna(0)
    b_t, b_h, b_s = exc > 0, (h > hm).fillna(False), sh >= SHOCK_LIMIT_G
    file_flag = (g["ThresholdBreachFlag"] == "Y") | (g["TemperatureBreachFlag"] == "Y") | (g["HumidityBreachFlag"] == "Y")
    mismatch = (b_t | b_h | b_s) != file_flag

    alerts = g[b_t | b_h | b_s].copy()
    if len(alerts):
        a_exc, a_sh = exc[alerts.index], sh[alerts.index]
        alerts["_breach"] = ["+".join(x for x, f in (("TEMPERATURE", bt), ("HUMIDITY", bh), ("SHOCK", bs)) if f)
                             for bt, bh, bs in zip(b_t[alerts.index], b_h[alerts.index], b_s[alerts.index])]
        alerts["_exc"] = a_exc
        alerts["_sev"] = ["Critical" if (e >= SEVERE_C or s >= SEVERE_G) else "Warning" for e, s in zip(a_exc, a_sh)]
        alerts["_lo"], alerts["_hi"] = lo[alerts.index], hi[alerts.index]

    lat = pd.to_numeric(g["DataLatencySeconds"], errors="coerce")
    stats = {
        "rows_read": len(d), "rows_loaded": len(good), "rows_rejected": len(rejects),
        "temp_breaches": int(b_t.sum()), "humidity_breaches": int(b_h.sum()), "shock_events": int(b_s.sum()),
        "flag_mismatches": int(mismatch.sum()), "suspect_rows": int((g["ReadingQuality"] == "Suspect").sum()),
        "late_rows": int((g["LateArrivalFlag"] == "Y").sum()), "alerts_raised": len(alerts),
        "avg_latency_sec": round(float(lat.mean()), 2) if lat.notna().any() else None,
        "max_event_ts": ts[~bad].max() if (~bad).any() else None,
    }
    return good, rejects, alerts, stats


def _copy_rows(eng, good, batch_id, feed_name):
    cols = [c.lower() for c in HEADER]
    out = good[HEADER].copy()
    out["AssetType"] = out["AssetType"].replace({"ShipmentContainer": "Shipment"})
    out["_batch_id"], out["_source_file"] = batch_id, feed_name
    buf = io.StringIO()
    out.to_csv(buf, index=False, header=False)
    buf.seek(0)
    collist = ", ".join(f'"{c}"' for c in cols) + ', "_batch_id", "_source_file"'
    raw = eng.raw_connection()
    try:
        with raw.cursor() as cur:
            cur.copy_expert(f'COPY stg."iot_streaming_data" ({collist}) FROM STDIN WITH (FORMAT csv)', buf)
        raw.commit()
    except Exception:
        raw.rollback()
        raise
    finally:
        raw.close()


def _ensure_staging(eng):
    """Create the staging table (same shape as the file loader) if the baseline was never loaded."""
    cols = ", ".join(f'"{c.lower()}" TEXT' for c in HEADER)
    with eng.begin() as c:
        c.execute(text(f'CREATE TABLE IF NOT EXISTS stg."iot_streaming_data" ({cols}, "_batch_id" TEXT, '
                       '"_source_file" TEXT, "_ingested_at" TIMESTAMP DEFAULT now())'))


def process_slice(eng, feed_file, offset, n, limits):
    """Validate + load one slice. Returns (rows_consumed, stats)."""
    t0 = datetime.now()
    path = FEED / feed_file
    df = pd.read_csv(path, dtype=str, keep_default_na=False, skiprows=range(1, offset + 1), nrows=n)
    if df.empty:
        return 0, None
    batch_id = f"IOTMB-{t0:%Y%m%d%H%M%S}-{uuid.uuid4().hex[:6]}"
    ids = df["SensorReadingID"].tolist()
    with eng.connect() as c:
        existing = {r[0] for r in c.execute(
            text("SELECT sensorreadingid FROM stg.iot_streaming_data WHERE sensorreadingid = ANY(:ids)"),
            {"ids": ids})}
    good, rejects, alerts, stats = validate_batch(df, limits, existing)
    status, err = "SUCCESS", None
    try:
        if len(good):
            _copy_rows(eng, good, batch_id, feed_file)
    except Exception as exc:                                    # keep the stream alive, log the failure
        status, err = "FAILED", str(exc)[:500]
        stats["rows_loaded"], stats["rows_rejected"] = 0, len(df)
    t1 = datetime.now()
    with eng.begin() as c:
        if status == "SUCCESS":
            if len(rejects):
                rj = [{"b": batch_id, "s": SOURCE, "f": LOG_FILE, "r": row["_reason"],
                       "d": "|".join(str(row[h]) for h in HEADER)} for _, row in rejects.iterrows()]
                c.execute(text("INSERT INTO stg.rejected_records (batch_id, source_name, file_name, reject_reason, row_data) "
                               "VALUES (:b, :s, :f, :r, :d)"), rj)
            if len(alerts):
                al = [{
                    "b": batch_id, "rid": r["SensorReadingID"], "dev": r["DeviceID"],
                    "asset": "Shipment" if r["AssetType"] in ("Shipment", "ShipmentContainer") else r["AssetType"],
                    "ship": r["ShipmentID"] or None, "zone": r["StorageZoneID"] or None, "wh": r["WarehouseID"] or None,
                    "ts": r["EventTimestampUTC"].replace("T", " ").replace("Z", ""), "bt": r["_breach"],
                    "t": r["TemperatureC"], "h": r["RelativeHumidityPct"] or None, "s": r["ShockG"] or None,
                    "lo": None if pd.isna(r["_lo"]) else float(r["_lo"]),
                    "hi": None if pd.isna(r["_hi"]) else float(r["_hi"]),
                    "e": round(float(r["_exc"]), 2), "sev": r["_sev"],
                } for _, r in alerts.iterrows()]
                c.execute(text(
                    "INSERT INTO ops.iot_alerts (batch_id, sensor_reading_id, device_id, asset_type, shipment_id, zone_id, "
                    "wh_id, event_ts, breach_type, temperature_c, humidity_pct, shock_g, limit_min_c, limit_max_c, "
                    "excursion_c, severity) VALUES (:b, :rid, :dev, :asset, :ship, :zone, :wh, CAST(:ts AS timestamp), "
                    ":bt, CAST(:t AS numeric), CAST(:h AS numeric), CAST(:s AS numeric), :lo, :hi, :e, :sev)"), al)
            c.execute(text(
                "INSERT INTO ops.iot_validation_log (batch_id, feed_file, offset_start, rows_read, rows_loaded, "
                "rows_rejected, temp_breaches, humidity_breaches, shock_events, flag_mismatches, suspect_rows, "
                "late_rows, alerts_raised, avg_latency_sec, max_event_ts) VALUES (:b, :f, :o, :rr, :rl, :rj, :tb, :hb, "
                ":se, :fm, :sr, :lr, :ar, :al, :mx)"),
                {"b": batch_id, "f": feed_file, "o": offset, "rr": stats["rows_read"], "rl": stats["rows_loaded"],
                 "rj": stats["rows_rejected"], "tb": stats["temp_breaches"], "hb": stats["humidity_breaches"],
                 "se": stats["shock_events"], "fm": stats["flag_mismatches"], "sr": stats["suspect_rows"],
                 "lr": stats["late_rows"], "ar": stats["alerts_raised"], "al": stats["avg_latency_sec"],
                 "mx": None if stats["max_event_ts"] is None or pd.isna(stats["max_event_ts"]) else stats["max_event_ts"].to_pydatetime()})
        c.execute(text(
            "INSERT INTO ops.batch_ingestion_log (batch_id, source_name, file_name, start_ts, end_ts, duration_sec, "
            "rows_read, rows_loaded, rows_rejected, status, error_msg) VALUES (:b, :s, :f, :t0, :t1, :d, :rr, :rl, "
            ":rj, :st, :er)"),
            {"b": batch_id, "s": SOURCE, "f": LOG_FILE, "t0": t0, "t1": t1,
             "d": round((t1 - t0).total_seconds(), 2), "rr": stats["rows_read"], "rl": stats["rows_loaded"],
             "rj": stats["rows_rejected"], "st": status, "er": err})
    if status == "FAILED":
        raise RuntimeError(f"micro-batch {batch_id} failed: {err}")
    return len(df), stats


def run_microbatches(slices=6, slice_rows=1000, pause=0.0):
    """Process up to `slices` slices of the oldest unfinished feed. Returns a summary."""
    init_ops()
    _ensure_staging(_engine())
    register_feeds()
    eng = _engine()
    limits = _limits(eng)
    summary = {"slices": 0, "rows_read": 0, "rows_loaded": 0, "rows_rejected": 0, "alerts": 0, "feed": None}
    for _ in range(slices):
        with eng.connect() as c:
            row = c.execute(text("SELECT feed_file, rows_total, rows_sent FROM ops.iot_stream_state "
                                 "WHERE status <> 'DONE' ORDER BY registered_at, feed_file LIMIT 1")).fetchone()
        if row is None:
            break
        feed, total, sent = row
        consumed, st = process_slice(eng, feed, sent, slice_rows, limits)
        done = consumed == 0 or sent + consumed >= total
        with eng.begin() as c:
            c.execute(text("UPDATE ops.iot_stream_state SET rows_sent = :n, status = :s, updated_at = now() "
                           "WHERE feed_file = :f"),
                      {"n": sent + consumed, "s": "DONE" if done else "RUNNING", "f": feed})
        summary["feed"] = feed
        if st:
            summary["slices"] += 1
            for k_sum, k_st in (("rows_read", "rows_read"), ("rows_loaded", "rows_loaded"),
                                ("rows_rejected", "rows_rejected"), ("alerts", "alerts_raised")):
                summary[k_sum] += st[k_st]
        if pause:
            time.sleep(pause)
    summary["pending_rows"] = int(pending_rows())
    return summary


def drain(slice_rows=2000):
    """Consume every pending feed (used by the refresh DAG for a repeatable, non-live run)."""
    total = {"slices": 0, "rows_read": 0, "rows_loaded": 0, "rows_rejected": 0, "alerts": 0}
    while True:
        s = run_microbatches(slices=25, slice_rows=slice_rows)
        for k in total:
            total[k] += s[k]
        if s["pending_rows"] == 0 or s["slices"] == 0:
            return {**total, "pending_rows": s["pending_rows"]}
