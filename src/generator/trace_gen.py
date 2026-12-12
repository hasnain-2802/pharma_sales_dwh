"""Phase 3 oversampling generator (files 03, 04, 07).

Per refresh it produces:
  * 03  new shipments (linked to the most recent manufacturing batches)
  * 04  warehouse lot snapshots for those shipments (re-uses the Phase 2 lot walk)
  * 07  IoT telemetry: transit loggers for the new shipments AND for any earlier shipment that
        has no telemetry yet, plus warehouse-zone loggers continuing from the last staged reading

03/04 are written to  oversampled/p3_pending/   and picked up by the batch file ingestion.
07    is written to  stream_feed/               and consumed by the IoT micro-batch (streaming) path.

Assumptions (documented, because the baseline has no in-transit temperature excursions):
  * refresh 1  : light random excursions (a few zone episodes, ~5% of cold shipments)
  * refresh 2  : failure scenario - one cold-room compressor failure (P3_FAIL_ZONE) and a
                 refrigerated-carrier degradation (P3_FAIL_CARRIER); both show up on the dashboards
"""
import math
import os
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from src.generator import inv_gen
from src.generator.inv_gen import DATA_DIR, _tmpl, _max_ids, _walk, _month_end

OUT = DATA_DIR / "oversampled" / "p3_pending"
FEED = DATA_DIR / "stream_feed"

N_SHIP = 100                 # new shipments per refresh
WINDOW = 30                  # days of new activity per refresh
ZONE_STEP_MIN = 60           # warehouse-zone logger cadence inside the window
ZONE_GAP_STEP_MIN = 180      # cadence used to bridge the gap since the last staged reading (baseline cadence)
TRANSIT_STEP_MIN = 30        # in-transit logger cadence
P_ON_TIME, P_IN_FULL = inv_gen.P_ON_TIME, inv_gen.P_IN_FULL

SCENARIO_REFRESH = int(os.environ.get("P3_SCENARIO_REFRESH", "2"))
FAIL_ZONE = os.environ.get("P3_FAIL_ZONE", "WH004-COLD-01")
FAIL_CARRIER = os.environ.get("P3_FAIL_CARRIER", "CAR04")     # SecureCold Transport (refrigerated road)

IOT_HEADER = [
    "SensorReadingID", "DeviceID", "DeviceType", "AssetType", "ShipmentID", "SSCC18", "WarehouseID",
    "StorageZoneID", "EventTimestampUTC", "IngestionTimestampUTC", "EventSequenceNumber",
    "TemperatureC", "RelativeHumidityPct", "Latitude", "Longitude", "DoorOpenFlag", "ShockG",
    "BatteryLevelPct", "SignalStrengthDbm", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
    "TemperatureBreachFlag", "HumidityBreachFlag", "ThresholdBreachFlag", "AlertSeverity",
    "ReadingQuality", "DataLatencySeconds", "LateArrivalFlag", "SourceStream",
]
ZONE_DEVICE_TYPE = "Temperature-humidity logger"
TRANSIT_DEVICE_TYPE = "Multi-sensor GPS logger"
ZONE_STREAM = "mqtt/pharma/warehouse/environment"
TRANSIT_STREAM = "mqtt/pharma/transport/telemetry"
SHOCK_LIMIT_G = 2.5


# --------------------------------------------------------------------------- context (Postgres)
def _refresh_no():
    f = OUT.parent / "p3_refresh_counter.txt"
    try:
        return int(f.read_text().strip()) + 1
    except (OSError, ValueError):
        return 1


def _save_refresh_no(n):
    OUT.parent.mkdir(parents=True, exist_ok=True)
    (OUT.parent / "p3_refresh_counter.txt").write_text(str(n))


def _load_ctx():
    """Everything the pure generator needs from staging."""
    eng = create_engine(os.environ["STAGING_DB_URL"])
    ids = _max_ids()
    q = lambda sql, **p: pd.read_sql(text(sql), eng, params=p)
    with eng.connect() as c:
        s = lambda sql: c.execute(text(sql)).scalar()
        ids["sensor"] = s("""SELECT coalesce(max(substring(sensorreadingid from '[0-9]+$')::bigint), 0)
                             FROM stg.iot_streaming_data WHERE sensorreadingid ~ '^IOTR-[0-9]+$'""")
        last_zone = s("""SELECT max(replace(replace(eventtimestamputc, 'T', ' '), 'Z', '')::timestamp)
                         FROM stg.iot_streaming_data WHERE assettype = 'WarehouseZone'""")
    mfg = q("""SELECT manufacturingorderid, productionbatchid, medicineid, gtin14, plantid
               FROM stg.manufacturing_data
               ORDER BY actualcompletiondate DESC, manufacturingorderid DESC LIMIT 400""")
    med = q("""SELECT medicineid, coldchainflag, storagemintempc, storagemaxtempc, maxhumiditypct
               FROM stg.master_data""")
    orphans = q("""SELECT shipmentid, sscc18, dispatchdate, actualdeliverydate, transithours,
                          destinationwarehouseid, originplantid, medicineid
                   FROM stg.manufacturer_delivery_data d
                   WHERE NOT EXISTS (SELECT 1 FROM stg.iot_streaming_data i WHERE i.shipmentid = d.shipmentid)""")
    zones = q("""SELECT DISTINCT storagezoneid, warehouseid, deviceid, storagemintempc, storagemaxtempc, maxhumiditypct
                 FROM stg.iot_streaming_data WHERE assettype = 'WarehouseZone'""")
    seq = q("""SELECT deviceid, max(eventsequencenumber::bigint) AS seq FROM stg.iot_streaming_data
               WHERE eventsequencenumber ~ '^[0-9]+$' GROUP BY 1""")
    wh_xy = q("""SELECT warehouseid, avg(latitude::float) AS lat, avg(longitude::float) AS lon
                 FROM stg.iot_streaming_data WHERE assettype = 'WarehouseZone' GROUP BY 1""")
    plant_xy = q("""SELECT d.originplantid AS plantid, avg(i.latitude::float) AS lat, avg(i.longitude::float) AS lon
                    FROM stg.iot_streaming_data i JOIN stg.manufacturer_delivery_data d USING (shipmentid)
                    WHERE i.assettype = 'Shipment' AND i.eventsequencenumber = '1' GROUP BY 1""")
    return {
        "t03": _tmpl("03_manufacturer_delivery_data.csv", "DestinationWarehouseID"),
        "t04": _tmpl("04_warehouse_data.csv", "WarehouseID"),
        "ids": ids, "last_zone": last_zone, "mfg": mfg, "med": med, "orphans": orphans,
        "zones": zones, "seq": dict(zip(seq["deviceid"], seq["seq"])),
        "wh_xy": {r.warehouseid: (r.lat, r.lon) for r in wh_xy.itertuples()},
        "plant_xy": {r.plantid: (r.lat, r.lon) for r in plant_xy.itertuples()},
    }


# --------------------------------------------------------------------------- generator (pure)
def _iso(d):
    return d.strftime("%Y-%m-%d")


def _ts(t):
    return t.strftime("%Y-%m-%dT%H:%M:%SZ")


def _episodes(rng, start, end, p, dur_h, amp):
    """Random excursion episodes inside [start, end]: list of (t0, t1, amplitude_c)."""
    if rng.random() >= p or end <= start:
        return []
    span = (end - start).total_seconds() / 3600
    d = min(rng.uniform(*dur_h), max(span - 0.5, 0.5))
    t0 = start + timedelta(hours=rng.uniform(0, max(span - d, 0)))
    return [(t0, t0 + timedelta(hours=d), rng.uniform(*amp))]


def _in_episode(t, eps):
    for t0, t1, amp in eps:
        if t0 <= t <= t1:
            p = (t - t0).total_seconds() / max((t1 - t0).total_seconds(), 1)
            return amp * math.sin(math.pi * p) ** 0.5, math.sin(math.pi * p)
    return None


def _reading(rng, *, device, dtype, asset, stream, t, shipment="", sscc="", wh="", zone="",
             temp, hum, lat, lon, shock, door, battery, signal, lo, hi, hmax):
    temp, hum, shock = round(temp, 2), round(hum, 2), round(shock, 3)   # flags must agree with the stored values
    quality = "Suspect" if rng.random() < 0.007 else "Valid"
    late = rng.random() < 0.016
    latency = rng.randint(301, 3600) if late else rng.randint(1, 120)
    exc = max(lo - temp, temp - hi, 0.0)
    tb, hb = exc > 0, hum > hmax
    sb = shock >= SHOCK_LIMIT_G
    if tb:
        sev = "Critical" if exc >= 3.0 else "Warning"
    elif sb:
        sev = "Critical" if shock >= 3.5 else "Warning"
    elif hb:
        sev = "Warning"
    else:
        sev = "Normal"
    return {
        "DeviceID": device, "DeviceType": dtype, "AssetType": asset, "ShipmentID": shipment,
        "SSCC18": sscc, "WarehouseID": wh, "StorageZoneID": zone, "_t": t,
        "EventTimestampUTC": _ts(t), "IngestionTimestampUTC": _ts(t + timedelta(seconds=latency)),
        "TemperatureC": round(temp, 2), "RelativeHumidityPct": round(hum, 2),
        "Latitude": round(lat, 6) if lat is not None else "", "Longitude": round(lon, 6) if lon is not None else "",
        "DoorOpenFlag": "Y" if door else "N", "ShockG": round(shock, 3),
        "BatteryLevelPct": round(battery, 1), "SignalStrengthDbm": signal,
        "StorageMinTempC": lo, "StorageMaxTempC": hi, "MaxHumidityPct": hmax,
        "TemperatureBreachFlag": "Y" if tb else "N", "HumidityBreachFlag": "Y" if hb else "N",
        "ThresholdBreachFlag": "Y" if (tb or hb or sb) else "N", "AlertSeverity": sev,
        "ReadingQuality": quality, "DataLatencySeconds": latency,
        "LateArrivalFlag": "Y" if late else "N", "SourceStream": stream,
    }


def _zone_rows(rng, ctx, start, end, step_min, refresh_no, fail_window=None):
    rows = []
    for z in ctx["zones"].itertuples():
        lo, hi, hmax = float(z.storagemintempc), float(z.storagemaxtempc), float(z.maxhumiditypct)
        cold = "-COLD-" in z.storagezoneid
        mid = 4.8 if cold else 21.0
        sd = 0.85 if cold else 1.5
        hum_mu = 60.0 if cold else 52.0
        lat, lon = ctx["wh_xy"].get(z.warehouseid, (None, None))
        eps = _episodes(rng, start, end, 0.10 if refresh_no > 0 else 0.0, (2, 6), (1.0, 4.5))
        if fail_window and z.storagezoneid == FAIL_ZONE:
            eps = [(*fail_window, 8.0)]
        t = start
        while t <= end:
            temp = rng.gauss(mid, sd)
            temp = min(max(temp, lo + 0.3), hi - 0.3) if rng.random() < 0.995 else temp
            hum = min(rng.gauss(hum_mu, 4.0), hmax - 0.5)   # baseline: humidity breaches only occur with excursions
            door = rng.random() < 0.017
            ep = _in_episode(t, eps)
            if ep:
                temp = hi + ep[0] * 1.0 + rng.uniform(-0.15, 0.15)
                hum += 14 * ep[1]
            if door:
                temp += rng.uniform(0.2, 0.8)
            rows.append(_reading(
                rng, device=z.deviceid, dtype=ZONE_DEVICE_TYPE, asset="WarehouseZone", stream=ZONE_STREAM,
                t=t, wh=z.warehouseid, zone=z.storagezoneid, temp=temp, hum=hum, lat=lat, lon=lon,
                shock=abs(rng.gauss(0.06, 0.02)), door=door, battery=rng.uniform(94, 100),
                signal=rng.randint(-88, -48), lo=lo, hi=hi, hmax=hmax))
            t += timedelta(minutes=step_min)
    return rows


def _transit_rows(rng, ctx, ship, refresh_no, fail_carrier_active, excursion_out):
    """Telemetry of one shipment. `ship` carries id/sscc/dates/hours/wh/plant/medicine/carrier."""
    med = ctx["med"].get(ship["medicine"], {})
    cold = med.get("cold") == "Y"
    lo, hi, hmax = (med.get("lo"), med.get("hi"), med.get("hum"))
    if lo is None:
        lo, hi, hmax = (2.0, 8.0, 75.0) if cold else (15.0, 25.0, 65.0)
    mid, sd = ((lo + hi) / 2 - 0.1, 0.7) if cold else ((lo + hi) / 2 + 0.8, 1.5)
    t0 = datetime.combine(ship["dispatch"], datetime.min.time())
    hours = max(float(ship["transit_hours"] or 24), 12.0)
    t1 = t0 + timedelta(hours=hours)
    p_exc = 0.10 if cold else 0.04
    if fail_carrier_active and ship["carrier"] == FAIL_CARRIER:
        p_exc = 0.35
    eps = _episodes(rng, t0 + timedelta(hours=2), t1 - timedelta(hours=1), p_exc, (3, 9), (2.0, 7.0))
    if eps:
        excursion_out.add(ship["id"])
    a = ctx["plant_xy"].get(ship["plant"], (39.5, -98.3))
    b = ctx["wh_xy"].get(ship["wh"], (39.5, -98.3))
    rows, t, n = [], t0, 0
    total = max(int(hours * 60 / TRANSIT_STEP_MIN), 1)
    while t <= t1:
        frac = min(n / total, 1.0)
        temp = min(max(rng.gauss(mid, sd), lo + 0.3), hi - 0.3)   # baseline: no in-transit excursions without an episode
        hum = min(rng.gauss(50.3, 4.0), hmax - 0.5)
        ep = _in_episode(t, eps)
        if ep:
            temp = hi + ep[0] + rng.uniform(-0.15, 0.15)
            hum += 12 * ep[1]
        shock = rng.uniform(2.5, 4.6) if rng.random() < 0.0035 else min(abs(rng.gauss(0.12, 0.06)), 2.3)
        rows.append(_reading(
            rng, device=f"IOT-TRN-{ship['id'][-7:]}", dtype=TRANSIT_DEVICE_TYPE, asset="Shipment",
            stream=TRANSIT_STREAM, t=t, shipment=ship["id"], sscc=ship["sscc"],
            temp=temp, hum=hum, lat=a[0] + (b[0] - a[0]) * frac + rng.gauss(0, 0.04),
            lon=a[1] + (b[1] - a[1]) * frac + rng.gauss(0, 0.04), shock=shock,
            door=rng.random() < 0.001, battery=max(84.0, 95 - 11 * frac + rng.gauss(0, 0.4)),
            signal=rng.randint(-96, -50), lo=lo, hi=hi, hmax=hmax))
        t += timedelta(minutes=TRANSIT_STEP_MIN)
        n += 1
    return rows


def build_refresh(ctx, rng, refresh_no):
    ids = ctx["ids"]
    t03, t04 = ctx["t03"], ctx["t04"]
    med = {r.medicineid: {"cold": r.coldchainflag, "lo": _f(r.storagemintempc),
                          "hi": _f(r.storagemaxtempc), "hum": _f(r.maxhumiditypct)}
           for r in ctx["med"].itertuples()}
    ctx = {**ctx, "med": med}
    wh_ids = sorted(t04["WarehouseID"].unique())
    carriers = t03[["CarrierID", "CarrierName", "TransportMode"]].drop_duplicates().to_dict("records")
    start = max(ids["last_snap"], ids["last_disp"]) + timedelta(days=1)
    end = _month_end(start + timedelta(days=WINDOW - 1))
    scenario = refresh_no == SCENARIO_REFRESH
    ship_n, lot_n, inv_n = ids["ship"], ids["lot"], ids["inv"]
    mfg_pool = ctx["mfg"].to_dict("records")
    ship_rows, snap_rows, tele_ships = [], [], []

    # ---- 1) new shipments (03) and their warehouse lots (04)
    plant_fields = (t03.drop_duplicates("OriginPlantID")
                    .set_index("OriginPlantID")[["OriginPlantGLN", "OriginPlantName"]].to_dict("index"))
    for _ in range(N_SHIP):
        wh = rng.choice(wh_ids)
        car = rng.choice(carriers)
        mo = rng.choice(mfg_pool)
        pool = t03[(t03["DestinationWarehouseID"] == wh) & (t03["CarrierID"] == car["CarrierID"])]
        if pool.empty:
            pool = t03[t03["DestinationWarehouseID"] == wh]
        s = pool.sample(1, random_state=rng.randint(0, 10**9)).iloc[0].to_dict()
        w = t04[t04["WarehouseID"] == wh].sample(1, random_state=rng.randint(0, 10**9)).iloc[0].to_dict()
        ship_n += 1
        lot_n += 1
        disp = start + timedelta(days=rng.randint(0, WINDOW - 1))
        transit_h = float(s.get("TransitHours") or 48) * rng.uniform(0.9, 1.1)
        promised = disp + timedelta(days=max(2, math.ceil(transit_h / 24)))
        on_time = "Y" if rng.random() < P_ON_TIME else "N"
        actual = promised + timedelta(days=0 if on_time == "Y" else rng.choice([1, 2]))
        qty = int(min(15000, max(200, float(s.get("ShippedQuantityPacks") or 0) * rng.uniform(0.8, 1.2)))) \
            or rng.randint(500, 4000)
        if rng.random() < P_IN_FULL:
            damaged = short = 0
        else:
            damaged, short = rng.randint(0, 60), rng.randint(1, 200)
        received = qty - damaged - short
        in_full = "Y" if damaged + short == 0 else "N"
        per_pack = float(s.get("FreightCostPerPackUSD") or 0.2) * rng.uniform(0.9, 1.1)
        freight = round(qty * per_pack, 2)
        m_ = med.get(mo["medicineid"], {})
        sid = f"MFG-SHP-{ship_n:07d}"
        s.update({
            "ShipmentID": sid, "ShipmentLineNumber": "1", "SSCC18": f"95060010{ship_n:09d}",
            "ManufacturingOrderID": mo["manufacturingorderid"], "ProductionBatchID": mo["productionbatchid"],
            "MedicineID": mo["medicineid"], "GTIN14": mo["gtin14"], "OriginPlantID": mo["plantid"],
            "CarrierID": car["CarrierID"], "CarrierName": car["CarrierName"], "TransportMode": car["TransportMode"],
            "ColdChainRequiredFlag": m_.get("cold", "N"), "TemperatureMonitoringRequiredFlag": "Y",
            "SealNumber": f"SEAL-{ship_n:08d}", "DispatchDate": _iso(disp), "PromisedDeliveryDate": _iso(promised),
            "ActualDeliveryDate": _iso(actual), "ShipmentStatus": "Delivered",
            "ShippedQuantityPacks": str(qty), "ReceivedQuantityPacks": str(received),
            "DamagedQuantityPacks": str(damaged), "ShortQuantityPacks": str(short),
            "TransitHours": str(round(transit_h)), "OnTimeDeliveryFlag": on_time, "InFullDeliveryFlag": in_full,
            "OTIFFlag": "Y" if on_time == "Y" and in_full == "Y" else "N",
            "FreightCostUSD": str(freight), "FreightCostPerPackUSD": str(round(freight / qty, 4)),
            "TemperatureExcursionFlag": "N",
            "DeliveryExceptionReason": "" if on_time == "Y" and in_full == "Y" else s.get("DeliveryExceptionReason", ""),
        })
        s.update(plant_fields.get(mo["plantid"], {}))
        ship_rows.append(s)
        tele_ships.append({"id": sid, "sscc": s["SSCC18"], "dispatch": disp, "transit_hours": transit_h,
                           "wh": wh, "plant": mo["plantid"], "medicine": mo["medicineid"], "carrier": car["CarrierID"]})
        base = dict(w)
        base.update({"InboundShipmentID": sid, "InboundShipmentLineNumber": "1",
                     "ProductionBatchID": s["ProductionBatchID"], "MedicineID": s["MedicineID"], "GTIN14": s["GTIN14"]})
        expiry = actual + timedelta(days=rng.randint(540, 720))
        inv_n = _walk(rng, base, f"WHLOT-{lot_n:07d}", wh, expiry, actual, end, 0, True,
                      received, damaged, inv_n, snap_rows)

    # ---- 2) earlier shipments that have no telemetry yet (backfill)
    for o in ctx["orphans"].itertuples():
        try:
            d = datetime.strptime(str(o.dispatchdate)[:10], "%Y-%m-%d").date()
        except ValueError:
            continue
        tele_ships.append({"id": o.shipmentid, "sscc": o.sscc18, "dispatch": d,
                           "transit_hours": _f(o.transithours) or 48, "wh": o.destinationwarehouseid,
                           "plant": o.originplantid, "medicine": o.medicineid, "carrier": ""})

    # ---- 3) telemetry (07)
    flagged = set()
    iot = []
    for sh in tele_ships:
        iot += _transit_rows(rng, ctx, sh, refresh_no, scenario, flagged)
    # warehouse zones: bridge the gap since the last staged reading, then the new window
    last = ctx["last_zone"] or datetime.combine(start, datetime.min.time())
    win_start = datetime.combine(start, datetime.min.time())
    fail_window = None
    if scenario:
        f0 = datetime.combine(end - timedelta(days=12), datetime.min.time()) + timedelta(hours=6)
        fail_window = (f0, f0 + timedelta(hours=40))
    if last + timedelta(minutes=ZONE_GAP_STEP_MIN) < win_start:
        iot += _zone_rows(rng, ctx, last + timedelta(minutes=ZONE_GAP_STEP_MIN), win_start - timedelta(minutes=ZONE_STEP_MIN),
                          ZONE_GAP_STEP_MIN, refresh_no)
    iot += _zone_rows(rng, ctx, max(win_start, last + timedelta(minutes=ZONE_STEP_MIN)),
                      datetime.combine(end, datetime.min.time()) + timedelta(hours=23),
                      ZONE_STEP_MIN, refresh_no, fail_window)
    iot.sort(key=lambda r: (r["_t"], r["DeviceID"]))
    sensor_n, seq = ids["sensor"], dict(ctx["seq"])
    for r in iot:
        sensor_n += 1
        seq[r["DeviceID"]] = seq.get(r["DeviceID"], 0) + 1
        r["SensorReadingID"] = f"IOTR-{sensor_n:010d}"
        r["EventSequenceNumber"] = seq[r["DeviceID"]]
    df07 = pd.DataFrame(iot)[IOT_HEADER]

    # shipments whose telemetry carries a temperature excursion: the carrier would report it in 03
    ex_flag = {r["ShipmentID"] for r in ship_rows} & flagged
    for r in ship_rows:
        if r["ShipmentID"] in ex_flag:
            r["TemperatureExcursionFlag"] = "Y"
    df03 = pd.DataFrame(ship_rows)[list(t03.columns)]
    df04 = pd.DataFrame(snap_rows)[list(t04.columns)]
    info = {"refresh_no": refresh_no, "window": f"{start} to {end}", "scenario": bool(scenario),
            "new_shipments": len(df03), "backfilled_shipments": len(ctx["orphans"]),
            "snapshot_rows": len(df04), "iot_rows": len(df07),
            "excursion_shipments": len(flagged),
            "fail_zone": f"{FAIL_ZONE} {fail_window[0]}..{fail_window[1]}" if fail_window else None,
            "fail_carrier": FAIL_CARRIER if scenario else None}
    return df03, df04, df07, info


def _f(v):
    try:
        x = float(v)
        return None if x != x else x
    except (TypeError, ValueError):
        return None


def generate_refresh(seed=None):
    ctx = _load_ctx()
    rng = random.Random(seed or int(datetime.now().timestamp()))
    refresh_no = _refresh_no()
    df03, df04, df07, info = build_refresh(ctx, rng, refresh_no)
    OUT.mkdir(parents=True, exist_ok=True)
    FEED.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    f3, f4 = OUT / f"03_manufacturer_delivery_data_p3_{ts}.csv", OUT / f"04_warehouse_data_p3_{ts}.csv"
    f7 = FEED / f"07_iot_streaming_data_p3_{ts}.csv"
    df03.to_csv(f3, index=False)
    df04.to_csv(f4, index=False)
    df07.to_csv(f7, index=False)
    _save_refresh_no(refresh_no)
    info["files"] = [f3.name, f4.name, f7.name]
    return info


def ingest_pending():
    """Batch ingestion of the 03/04 files (the IoT feed goes through the micro-batch path)."""
    from src.ingestion.loader import ingest_file
    res = [ingest_file(p) for p in sorted(OUT.glob("*.csv"))]
    bad = [r for r in res if r["status"] == "FAILED"]
    if bad:
        raise RuntimeError(str(bad))
    return res
