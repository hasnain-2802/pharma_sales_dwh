"""Phase 4: 24/7 real-time operations simulator (multi-threaded).

One process, one shared simulated world, one thread per operational source:

  manufacturing  batch releases                     -> landing/02_manufacturing_data_rt_*.csv
  shipments      plant -> warehouse deliveries      -> landing/03_manufacturer_delivery_data_rt_*.csv
  warehouse      end-of-day lot snapshots           -> landing/04_warehouse_data_rt_*.csv
  sales          pharmacy transactions (+ monthly   -> landing/05_pharmacy_sales_data_rt_*.csv
                 hospital demand at month rollover) -> landing/06_hospital_demand_data_rt_*.csv
  iot            transit + cold-room telemetry      -> stream_feed/07_iot_streaming_data_rt_*.csv
  scenarios      demand surges, cold-room failures, carrier degradation (operational events)
  supervisor     heartbeats to ops.sim_heartbeat, restarts a crashed stream thread

The streams are linked the way the real operation is: manufacturing releases the batches that the
shipments carry; a delivered shipment becomes a warehouse lot; pharmacy sales are picked from those
lots (FEFO, so a medicine with no stock loses sales); the IoT thread follows every shipment in transit
and the warehouse cold rooms. Manufacturing watches network days-of-cover and favours medicines that
are running short (demand-driven replenishment).

Time runs on a simulated clock that starts the day after the last warehouse snapshot already staged and
advances SIM_DAY_SECONDS real seconds per simulated day (default 300 s = one day every 5 minutes).
Files are written atomically (.part -> .csv) and picked up by the existing ingestion paths:
dag_02_ingestion (landing, every 5 min) and dag_10_iot_microbatch (stream_feed, every 2 min).

Run:   python -m src.generator.realtime_sim            (docker compose --profile sim up -d simulator)
Stop:  Ctrl+C / docker compose stop simulator  (buffers are flushed on shutdown)
"""
import logging
import math
import os
import random
import signal
import threading
import time
import uuid
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

from src.common import ops
from src.generator import trace_gen

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
SOURCE = DATA_DIR / "source"
# SIM_DRY_RUN=1: write the files under SIM_OUT_DIR (default /tmp/sim_dry_run) instead of the ingestion folders and
# keep ops.* untouched - used to test the generator without adding data to the warehouse
DRY_RUN = os.environ.get("SIM_DRY_RUN", "0") == "1"
_OUT = Path(os.environ.get("SIM_OUT_DIR", "/tmp/sim_dry_run")) if DRY_RUN else DATA_DIR
LANDING = _OUT / "landing"
FEED = _OUT / "stream_feed"

SIM_DAY_SECONDS = float(os.environ.get("SIM_DAY_SECONDS", "300"))   # real seconds per simulated day
FLUSH_SEC = float(os.environ.get("SIM_FLUSH_SEC", "60"))             # real seconds between file flushes
TICK_SEC = float(os.environ.get("SIM_TICK_SEC", "2"))
SEED = int(os.environ.get("SIM_SEED", "0")) or None

SALES_PER_DAY = float(os.environ.get("SIM_SALES_PER_DAY", "550"))
MFG_PER_DAY = float(os.environ.get("SIM_MFG_PER_DAY", "0.6"))
SHIP_PER_DAY = float(os.environ.get("SIM_SHIP_PER_DAY", "4"))
BASE_PICK = (0.006, 0.018)        # daily share of a lot picked for hospital / other channels besides pharmacy sales
FEFO_P = {"WH001": .95, "WH002": .93, "WH003": .94, "WH004": .90, "WH005": .92, "WH006": .85}
MALFORMED_IOT = 0.002             # share of telemetry rows corrupted on purpose (exercises stream validation)
SCENARIO_EVERY_DAYS = float(os.environ.get("SIM_SCENARIO_EVERY_DAYS", "6"))
ID_GAP = {"sale": 50_000, "inv": 50_000, "iot": 200_000, "ship": 500, "lot": 500, "mfg": 200, "dem": 5_000}

log = logging.getLogger("realtime_sim")


# ============================================================================ helpers
def _engine():
    return create_engine(os.environ["STAGING_DB_URL"], pool_pre_ping=True, pool_size=8, max_overflow=4)


def _header(stem):
    p = SOURCE / f"{stem}.csv"
    return [c.strip().lstrip("﻿") for c in pd.read_csv(p, nrows=0, encoding="utf-8-sig").columns]


def _template(eng, stem, table, where="", limit=20000):
    """Template rows sampled from staging, renamed back to the source file's CamelCase header."""
    hdr = _header(stem)
    canon = {h.lower(): h for h in hdr}
    sql = f'SELECT * FROM stg."{table}" {where} ORDER BY random() LIMIT {int(limit)}'
    df = pd.read_sql(text(sql), eng)
    df = df[[c for c in df.columns if c in canon]].fillna("").astype(str)
    df.columns = [canon[c] for c in df.columns]
    for h in hdr:
        if h not in df.columns:
            df[h] = ""
    return df[hdr], hdr


def _iso(d):
    return d.strftime("%Y-%m-%d")


def _num(v, default=0.0):
    try:
        x = float(v)
        return default if x != x else x
    except (TypeError, ValueError):
        return default


def _write_atomic(df, folder, stem):
    folder.mkdir(parents=True, exist_ok=True)
    name = f"{stem}_rt_{datetime.now():%Y%m%d%H%M%S}_{uuid.uuid4().hex[:6]}"
    part, final = folder / f"{name}.part", folder / f"{name}.csv"
    df.to_csv(part, index=False)
    os.replace(part, final)
    return final.name


def _poisson(rng, lam):
    if lam <= 0:
        return 0
    if lam > 30:
        return max(0, int(round(rng.gauss(lam, math.sqrt(lam)))))
    l, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= l:
            return k
        k += 1


# ============================================================================ clock + world
class SimClock:
    def __init__(self, start):
        self.start = start
        self.t0 = time.time()
        self.speed = 86400.0 / SIM_DAY_SECONDS

    def now(self):
        return self.start + timedelta(seconds=(time.time() - self.t0) * self.speed)


class World:
    """Shared state of the simulated operation. Every mutation happens under `lock`."""

    def __init__(self, eng, rng):
        self.lock = threading.RLock()
        self.eng = eng
        self.rng = rng
        self.lots = {}                 # lot id -> state
        self.released = []             # manufacturing batches with packs still to ship
        self.arrivals = []             # shipments that become lots on their delivery date
        self.in_transit = []           # shipments the IoT thread is following
        self.progress = {}             # stream -> sim time processed up to
        self.surge = {}                # medicine -> (until, factor)
        self.zone_fail = {}            # zone -> (t0, t1, amplitude C)
        self.carrier_fail = {}         # carrier id -> until
        self.stats = defaultdict(lambda: {"events": 0, "rows": 0, "files": 0, "errors": 0,
                                          "last_error": None, "last_beat": None})
        self.lost_sales = 0
        self._load()

    # ---------------------------------------------------------------- bootstrap from staging
    def _load(self):
        eng = self.eng
        with eng.connect() as c:
            s = lambda q: c.execute(text(q)).scalar()
            mx = lambda col, tbl, w="": s(f"SELECT coalesce(max(CASE WHEN {col} ~ '[0-9]+$' THEN "
                                          f"substring({col} from '[0-9]+$')::bigint END), 0) FROM stg.{tbl} {w}")
            self.ids = {
                "sale": mx("salestransactionid", "pharmacy_sales_data") + ID_GAP["sale"],
                "dem": mx("hospitaldemandrecordid", "hospital_demand_data") + ID_GAP["dem"],
                "mfg": mx("manufacturingorderid", "manufacturing_data") + ID_GAP["mfg"],
                "ship": mx("shipmentid", "manufacturer_delivery_data", "WHERE shipmentid LIKE 'MFG-SHP-%'") + ID_GAP["ship"],
                "lot": mx("warehouselotid", "warehouse_data") + ID_GAP["lot"],
                "inv": mx("inventorysnapshotid", "warehouse_data") + ID_GAP["inv"],
                "iot": s("""SELECT coalesce(max(substring(sensorreadingid from '[0-9]+$')::bigint), 0)
                            FROM stg.iot_streaming_data WHERE sensorreadingid ~ '^IOTR-[0-9]+$'""") + ID_GAP["iot"],
            }
            self.last_snap = s("SELECT max(left(snapshotdate, 10))::date FROM stg.warehouse_data")
            self.last_demand_month = s("SELECT max(left(demandmonth, 10))::date FROM stg.hospital_demand_data")

        med = pd.read_sql(text("""SELECT DISTINCT ON (medicineid) medicineid, gtin14, coldchainflag,
                                         storagemintempc, storagemaxtempc, maxhumiditypct
                                  FROM stg.master_data ORDER BY medicineid, _ingested_at DESC"""), eng)
        self.med = {r.medicineid: {"gtin": r.gtin14, "cold": r.coldchainflag == "Y",
                                   "lo": _num(r.storagemintempc, None), "hi": _num(r.storagemaxtempc, None),
                                   "hum": _num(r.maxhumiditypct, None)} for r in med.itertuples()}
        # demand weights: packs sold per medicine over the last 90 days of sales
        w = pd.read_sql(text("""SELECT medicineid, sum(CASE WHEN quantitysoldpacks ~ '^[0-9.]+$'
                                       THEN quantitysoldpacks::numeric ELSE 0 END) AS q
                                FROM stg.pharmacy_sales_data
                                WHERE left(salesdate, 10)::date > (SELECT max(left(salesdate, 10))::date - 90
                                                                   FROM stg.pharmacy_sales_data)
                                GROUP BY 1"""), eng)
        self.demand_w = {r.medicineid: float(r.q) for r in w.itertuples() if r.medicineid in self.med and r.q > 0}

        # templates (source CamelCase headers, rows sampled from staging)
        self.t02, self.h02 = _template(eng, "02_manufacturing_data", "manufacturing_data", limit=2000)
        self.t03, self.h03 = _template(eng, "03_manufacturer_delivery_data", "manufacturer_delivery_data", limit=3000)
        self.t04, self.h04 = _template(eng, "04_warehouse_data", "warehouse_data", limit=20000)
        self.t05, self.h05 = _template(eng, "05_pharmacy_sales_data", "pharmacy_sales_data",
                                       "WHERE quantitysoldpacks ~ '^[1-9][0-9]*$' AND unitretailpriceusd ~ '^[0-9.]+$'",
                                       limit=40000)
        self.t06, self.h06 = _template(eng, "06_hospital_demand_data", "hospital_demand_data",
                                       "WHERE left(demandmonth, 10) = (SELECT max(left(demandmonth, 10)) "
                                       "FROM stg.hospital_demand_data)", limit=5000)
        self.sales_by_med = {m: g.to_dict("records") for m, g in self.t05.groupby("MedicineID")}
        self.wh_ids = sorted(self.t04["WarehouseID"].unique())
        self.lot_tmpl = {}
        for wh, g in self.t04.groupby("WarehouseID"):
            cold = g[g["StorageZoneID"].str.contains("COLD")]
            amb = g[~g["StorageZoneID"].str.contains("COLD")]
            self.lot_tmpl[wh] = {True: (cold if len(cold) else g).to_dict("records"),
                                 False: (amb if len(amb) else g).to_dict("records")}
        car = self.t03.groupby(["CarrierID", "CarrierName", "TransportMode"]).size().reset_index(name="n")
        self.carriers = car.to_dict("records")
        self.plant_fields = (self.t03.drop_duplicates("OriginPlantID")
                             .set_index("OriginPlantID")[["OriginPlantGLN", "OriginPlantName"]].to_dict("index"))

        # active lots: everything still holding stock on the last staged snapshot day
        lots = pd.read_sql(text("""
            SELECT * FROM stg.warehouse_data
            WHERE left(snapshotdate, 10) = :d
              AND CASE WHEN closingquantitypacks ~ '^[0-9]+([.][0-9]+)?$' THEN closingquantitypacks::numeric ELSE 0 END > 0
              AND left(batchexpirydate, 10) ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}$'"""), eng, params={"d": str(self.last_snap)})
        canon = {h.lower(): h for h in self.h04}
        lots = lots[[c for c in lots.columns if c in canon]].fillna("").astype(str).rename(columns=canon)
        for r in lots.to_dict("records"):
            self.lots[r["WarehouseLotID"]] = {
                "base": r, "wh": r["WarehouseID"], "med": r["MedicineID"],
                "expiry": datetime.strptime(r["BatchExpiryDate"][:10], "%Y-%m-%d").date(),
                "stock": int(_num(r["ClosingQuantityPacks"])), "first": False, "received": 0, "damaged": 0,
                "reserved": 0, "batch": r["ProductionBatchID"],
                "avg_pick": _num(r.get("PickedQuantityPacks"))}

        # shipments already staged but not yet delivered on the clock start -> future arrivals
        pend = pd.read_sql(text("""SELECT * FROM stg.manufacturer_delivery_data
                                   WHERE left(actualdeliverydate, 10) ~ '^[0-9]{4}-' AND left(actualdeliverydate, 10)::date > :d"""),
                           eng, params={"d": str(self.last_snap)})
        canon3 = {h.lower(): h for h in self.h03}
        pend = pend[[c for c in pend.columns if c in canon3]].fillna("").astype(str).rename(columns=canon3)
        for s_ in pend.to_dict("records"):
            if s_.get("DestinationWarehouseID") in self.lot_tmpl and s_.get("MedicineID") in self.med:
                self.arrivals.append({"row": s_, "actual": datetime.strptime(s_["ActualDeliveryDate"][:10], "%Y-%m-%d").date()})

        # recent manufacturing batches = initial supply pool for the shipment thread
        mfg = pd.read_sql(text("""SELECT manufacturingorderid, productionbatchid, medicineid, gtin14, plantid, expirydate
                                  FROM stg.manufacturing_data ORDER BY actualcompletiondate DESC LIMIT 60"""), eng)
        for r in mfg.itertuples():
            if r.medicineid in self.med:
                self.released.append({"mo": r.manufacturingorderid, "batch": r.productionbatchid, "med": r.medicineid,
                                      "gtin": r.gtin14, "plant": r.plantid, "remaining": 1500,
                                      "expiry": str(r.expirydate)[:10]})

        # IoT context: device sequence numbers, coordinates, cold-room loggers and the last staged reading per zone
        seq = pd.read_sql(text("""SELECT deviceid, max(eventsequencenumber::bigint) AS seq FROM stg.iot_streaming_data
                                  WHERE eventsequencenumber ~ '^[0-9]+$' GROUP BY 1"""), eng)
        self.seq = dict(zip(seq["deviceid"], seq["seq"]))
        wh_xy = pd.read_sql(text("""SELECT warehouseid, avg(latitude::float) AS lat, avg(longitude::float) AS lon
                                    FROM stg.iot_streaming_data WHERE assettype = 'WarehouseZone'
                                      AND latitude ~ '^-?[0-9.]+$' GROUP BY 1"""), eng)
        self.wh_xy = {r.warehouseid: (r.lat, r.lon) for r in wh_xy.itertuples()}
        pl_xy = pd.read_sql(text("""SELECT d.originplantid AS plantid, avg(i.latitude::float) AS lat, avg(i.longitude::float) AS lon
                                    FROM stg.iot_streaming_data i JOIN stg.manufacturer_delivery_data d USING (shipmentid)
                                    WHERE i.assettype = 'Shipment' AND i.eventsequencenumber = '1'
                                      AND i.latitude ~ '^-?[0-9.]+$' GROUP BY 1"""), eng)
        self.plant_xy = {r.plantid: (r.lat, r.lon) for r in pl_xy.itertuples()}
        zones = pd.read_sql(text("""
            SELECT storagezoneid, warehouseid, deviceid, min(storagemintempc) AS lo, min(storagemaxtempc) AS hi,
                   min(maxhumiditypct) AS hum,
                   max(replace(replace(eventtimestamputc, 'T', ' '), 'Z', '')::timestamp) AS last_ts
            FROM stg.iot_streaming_data
            WHERE assettype = 'WarehouseZone' AND storagezoneid ~ '^WH[0-9]{3}-(COLD|AMB)-[0-9]+$'
              AND eventtimestamputc ~ '^[0-9]{4}-'
            GROUP BY 1, 2, 3"""), eng)
        self.zones = [{"zone": r.storagezoneid, "wh": r.warehouseid, "device": r.deviceid,
                       "lo": _num(r.lo, 2.0), "hi": _num(r.hi, 8.0), "hum": _num(r.hum, 75.0),
                       "last": pd.Timestamp(r.last_ts).to_pydatetime()} for r in zones.itertuples()]

    # ---------------------------------------------------------------- shared operations
    def next_id(self, kind):
        with self.lock:
            self.ids[kind] += 1
            return self.ids[kind]

    def network_cover(self):
        """days of cover per medicine = stock / (recent daily pick); used to steer manufacturing."""
        with self.lock:
            stock, pick = defaultdict(int), defaultdict(float)
            for l in self.lots.values():
                stock[l["med"]] += l["stock"]
                pick[l["med"]] += l.get("avg_pick", 0.0)
            return {m: (stock[m] / pick[m] if pick[m] > 0 else (999 if stock[m] else 0)) for m in self.med}

    def pick_medicine(self, rng, cover=None, weight_low_cover=False):
        meds = list(self.demand_w) or list(self.med)
        w = []
        for m in meds:
            x = self.demand_w.get(m, 1.0)
            until = self.surge.get(m)
            if until and until[0] > self.progress.get("sales", datetime.min):
                x *= until[1]
            if weight_low_cover and cover is not None:
                c = cover.get(m, 999)
                x *= 4.0 if c < 21 else (2.0 if c < 45 else (0.3 if c > 150 else 1.0))
            w.append(x)
        return rng.choices(meds, weights=w, k=1)[0]

    def reserve(self, med, qty):
        """FEFO allocation of a pharmacy sale to the lot of `med` that expires first."""
        with self.lock:
            cands = [(l["expiry"], lid, l) for lid, l in self.lots.items()
                     if l["med"] == med and not l["first"] and l["stock"] - l["reserved"] > 0 and l["expiry"] > date.min]
            if not cands:
                return None, 0
            cands.sort(key=lambda x: (x[0], x[1]))
            _, lid, l = cands[0]
            take = min(qty, l["stock"] - l["reserved"])
            l["reserved"] += take
            return lid, take

    def beat(self, stream, events=0, rows=0, files=0):
        s = self.stats[stream]
        s["events"] += events
        s["rows"] += rows
        s["files"] += files
        s["last_beat"] = datetime.now()

    def error(self, stream, exc):
        s = self.stats[stream]
        s["errors"] += 1
        s["last_error"] = f"{type(exc).__name__}: {exc}"[:400]


# ============================================================================ stream threads
class Stream(threading.Thread):
    stream = "base"
    folder = LANDING
    stem = ""

    def __init__(self, world, clock, stop, seed):
        super().__init__(name=self.stream, daemon=True)
        self.w, self.clock, self.stop = world, clock, stop
        self.rng = random.Random(seed)
        self.buf = []
        self.cursor = clock.start
        self.last_flush = time.time()
        world.progress[self.stream] = self.cursor

    def run(self):
        log.info("%s started at sim %s", self.stream, self.cursor)
        while not self.stop.is_set():
            try:
                self.step(self.clock.now())
                if time.time() - self.last_flush >= FLUSH_SEC:
                    self.flush()
                self.w.beat(self.stream)
            except Exception as exc:                       # keep the stream alive, report the error
                log.exception("%s failed", self.stream)
                self.w.error(self.stream, exc)
                self.stop.wait(5)
            self.stop.wait(TICK_SEC)
        try:
            self.flush()
        except Exception as exc:
            self.w.error(self.stream, exc)

    def step(self, now):
        raise NotImplementedError

    def emit(self, row):
        self.buf.append(row)

    def flush(self):
        self.last_flush = time.time()
        if not self.buf:
            return None
        rows, self.buf = self.buf, []
        name = _write_atomic(pd.DataFrame(rows)[self.header()], self.folder, self.stem)
        self.w.beat(self.stream, rows=len(rows), files=1)
        ops.sim_event(self.w.eng, self.stream, "file", len(rows), name, self.w.progress.get(self.stream))
        return name

    def header(self):
        raise NotImplementedError

    def hours(self, now):
        """Whole simulated hours between the cursor and `now` (the cursor advances)."""
        while self.cursor + timedelta(hours=1) <= now and not self.stop.is_set():
            h = self.cursor
            self.cursor += timedelta(hours=1)
            yield h
            self.w.progress[self.stream] = self.cursor


class Manufacturing(Stream):
    stream, stem = "manufacturing", "02_manufacturing_data"

    def header(self):
        return self.w.h02

    def step(self, now):
        for h in self.hours(now):
            if self.rng.random() >= MFG_PER_DAY / 24:
                continue
            w, rng = self.w, self.rng
            cover = w.network_cover()
            med = w.pick_medicine(rng, cover, weight_low_cover=True)
            m = dict(rng.choice(w.t02.to_dict("records")))
            n = w.next_id("mfg")
            planned = rng.choice([6000, 8000, 10000, 15000, 20000])
            delay = rng.choice([0, 0, 0, 0, 1, 2, 3])
            lead = rng.randint(14, 30)
            a_end = h.date()
            p_end = a_end - timedelta(days=delay)
            rejected = int(planned * rng.uniform(0.01, 0.05))
            released = planned - rejected
            labor, material, overhead = (round(rng.uniform(500, 1500), 2), round(rng.uniform(3000, 10000), 2),
                                         round(rng.uniform(1000, 3000), 2))
            total = round(labor + material + overhead, 2)
            expiry = a_end + timedelta(days=rng.randint(540, 720))
            m.update({
                "ManufacturingOrderID": f"MO-2026-{n:05d}", "ProductionBatchID": f"B26-{m['PlantID']}-{n:06d}",
                "MedicineID": med, "GTIN14": w.med[med]["gtin"],
                "OrderDate": _iso(p_end - timedelta(days=lead + 5)),
                "PlannedStartDate": _iso(p_end - timedelta(days=lead)), "PlannedCompletionDate": _iso(p_end),
                "ActualStartDate": _iso(p_end - timedelta(days=lead)), "ActualCompletionDate": _iso(a_end),
                "PlannedQuantityPacks": str(planned), "StandardBatchSizePacks": str(planned),
                "ActualQuantityPacks": str(planned), "RejectedQuantityPacks": str(rejected),
                "ReleasedQuantityPacks": str(released), "YieldPct": str(round(100 * released / planned, 2)),
                "BatchStatus": "Released", "QualityTestStatus": rng.choice(["Passed"] * 5 + ["Conditional"]),
                "BatchReleaseDate": _iso(a_end), "ExpiryDate": _iso(expiry),
                "ManufacturingLeadTimeDays": str(lead), "DelayDays": str(delay),
                "LaborCostUSD": str(labor), "MaterialCostUSD": str(material), "OverheadCostUSD": str(overhead),
                "TotalManufacturingCostUSD": str(total), "CostPerReleasedPackUSD": str(round(total / released, 4)),
                "DeviationFlag": rng.choice(["N", "N", "N", "N", "Y"]),
                "ManufacturingPriority": "High" if cover.get(med, 999) < 21 else m.get("ManufacturingPriority", "Normal"),
            })
            self.emit(m)
            with w.lock:
                w.released.append({"mo": m["ManufacturingOrderID"], "batch": m["ProductionBatchID"], "med": med,
                                   "gtin": m["GTIN14"], "plant": m["PlantID"], "remaining": released,
                                   "expiry": _iso(expiry)})
            w.beat(self.stream, events=1)


class Shipments(Stream):
    stream, stem = "shipments", "03_manufacturer_delivery_data"

    def header(self):
        return self.w.h03

    def step(self, now):
        for h in self.hours(now):
            for _ in range(_poisson(self.rng, SHIP_PER_DAY / 24)):
                self.dispatch(h + timedelta(minutes=self.rng.randint(0, 59)))

    def dispatch(self, t):
        w, rng = self.w, self.rng
        with w.lock:
            pool = [b for b in w.released if b["remaining"] > 0]
            if not pool:
                return
            b = pool[0] if rng.random() < 0.7 else rng.choice(pool)       # mostly FIFO
            qty = int(min(b["remaining"], rng.randint(1500, 5000)))
            b["remaining"] -= qty
            if b["remaining"] < 500:
                b["remaining"] = 0
            w.released = [x for x in w.released if x["remaining"] > 0]
        # destination: the warehouse with the least stock of this medicine
        with w.lock:
            stock = {wh: 0 for wh in w.wh_ids}
            for l in w.lots.values():
                if l["med"] == b["med"]:
                    stock[l["wh"]] = stock.get(l["wh"], 0) + l["stock"]
        wh = min(w.wh_ids, key=lambda x: (stock.get(x, 0), rng.random())) if rng.random() < 0.75 else rng.choice(w.wh_ids)
        car = rng.choices(w.carriers, weights=[c["n"] for c in w.carriers], k=1)[0]
        pool = w.t03[(w.t03["DestinationWarehouseID"] == wh) & (w.t03["CarrierID"] == car["CarrierID"])]
        if pool.empty:
            pool = w.t03[w.t03["DestinationWarehouseID"] == wh]
        if pool.empty:
            pool = w.t03
        s = pool.sample(1, random_state=rng.randint(0, 10**9)).iloc[0].to_dict()
        n = w.next_id("ship")
        transit_h = max(12.0, _num(s.get("TransitHours"), 48) * rng.uniform(0.9, 1.1))
        disp = t.date()
        promised = disp + timedelta(days=max(1, math.ceil(transit_h / 24)))
        degraded = w.carrier_fail.get(car["CarrierID"], datetime.min) > t
        on_time = "Y" if rng.random() < (0.80 if degraded else 0.95) else "N"
        actual = promised + timedelta(days=0 if on_time == "Y" else rng.choice([1, 2]))
        if rng.random() < (0.88 if degraded else 0.94):
            damaged = short = 0
        else:
            damaged, short = rng.randint(0, 60), rng.randint(1, 150)
        received = max(qty - damaged - short, 0)
        in_full = "Y" if damaged + short == 0 else "N"
        per_pack = _num(s.get("FreightCostPerPackUSD"), 0.2) * rng.uniform(0.9, 1.1)
        freight = round(qty * per_pack, 2)
        sid = f"MFG-SHP-{n:07d}"
        s.update({
            "ShipmentID": sid, "ShipmentLineNumber": "1", "SSCC18": f"95060010{n:09d}",
            "ManufacturingOrderID": b["mo"], "ProductionBatchID": b["batch"], "MedicineID": b["med"],
            "GTIN14": b["gtin"], "OriginPlantID": b["plant"], "DestinationWarehouseID": wh,
            "CarrierID": car["CarrierID"], "CarrierName": car["CarrierName"], "TransportMode": car["TransportMode"],
            "ColdChainRequiredFlag": "Y" if w.med[b["med"]]["cold"] else "N", "TemperatureMonitoringRequiredFlag": "Y",
            "SealNumber": f"SEAL-{n:08d}", "DispatchDate": _iso(disp), "PromisedDeliveryDate": _iso(promised),
            "ActualDeliveryDate": _iso(actual), "ShipmentStatus": "Delivered",
            "ShippedQuantityPacks": str(qty), "ReceivedQuantityPacks": str(received),
            "DamagedQuantityPacks": str(damaged), "ShortQuantityPacks": str(short),
            "TransitHours": str(round(transit_h)), "OnTimeDeliveryFlag": on_time, "InFullDeliveryFlag": in_full,
            "OTIFFlag": "Y" if on_time == "Y" and in_full == "Y" else "N",
            "FreightCostUSD": str(freight), "FreightCostPerPackUSD": str(round(freight / max(qty, 1), 4)),
            "TemperatureExcursionFlag": "N",
            "DeliveryExceptionReason": "" if on_time == "Y" and in_full == "Y" else s.get("DeliveryExceptionReason", ""),
        })
        s.update(w.plant_fields.get(b["plant"], {}))
        # telemetry plan: excursion episodes are decided now so the delivery line can report them
        m = w.med[b["med"]]
        lo, hi, hmax = m["lo"], m["hi"], m["hum"]
        if lo is None or hi is None:
            lo, hi, hmax = (2.0, 8.0, 75.0) if m["cold"] else (15.0, 25.0, 65.0)
        p_exc = (0.35 if degraded else (0.06 if m["cold"] else 0.02))
        t0 = datetime.combine(disp, datetime.min.time()) + timedelta(hours=t.hour, minutes=t.minute)
        t1 = t0 + timedelta(hours=transit_h)
        eps = trace_gen._episodes(rng, t0 + timedelta(hours=2), t1 - timedelta(hours=1), p_exc, (3, 9), (2.0, 7.0))
        if eps:
            s["TemperatureExcursionFlag"] = "Y"
        self.emit(s)
        with w.lock:
            w.arrivals.append({"row": s, "actual": actual, "expiry": b["expiry"]})
            w.in_transit.append({"id": sid, "sscc": s["SSCC18"], "t0": t0, "t1": t1, "next": t0, "n": 0,
                                 "total": max(int(transit_h * 60 / trace_gen.TRANSIT_STEP_MIN), 1),
                                 "wh": wh, "plant": b["plant"], "lo": lo, "hi": hi, "hmax": hmax,
                                 "cold": m["cold"], "eps": eps, "staged": False})
        w.beat(self.stream, events=1)


class Warehouse(Stream):
    """End-of-day lot snapshots. Day D is closed once sales and shipments have passed D."""
    stream, stem = "warehouse", "04_warehouse_data"

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.day = self.clock.start.date()

    def header(self):
        return self.w.h04

    def _ready(self, upto):
        for dep in ("sales", "shipments"):
            th = self.w.threads.get(dep)
            if th is not None and th.is_alive() and self.w.progress.get(dep, datetime.min) < upto:
                return False
        return True

    def step(self, now):
        while not self.stop.is_set():
            end = datetime.combine(self.day + timedelta(days=1), datetime.min.time())
            if now < end or not self._ready(end):
                return
            self.close_day(self.day)
            self.day += timedelta(days=1)
            self.w.progress[self.stream] = end
            self.flush()                                  # one snapshot file per simulated day

    def close_day(self, day):
        w, rng = self.w, self.rng
        rows = []
        with w.lock:
            due = [a for a in w.arrivals if a["actual"] <= day]
            w.arrivals = [a for a in w.arrivals if a["actual"] > day]
            for a in due:                                  # receipts become quarantined lots
                s = a["row"]
                wh, med = s["DestinationWarehouseID"], s["MedicineID"]
                tmpl = w.lot_tmpl.get(wh) or next(iter(w.lot_tmpl.values()))
                base = dict(rng.choice(tmpl[bool(w.med.get(med, {}).get("cold"))]))
                base.update({"InboundShipmentID": s["ShipmentID"], "InboundShipmentLineNumber": "1",
                             "ProductionBatchID": s["ProductionBatchID"], "MedicineID": med, "GTIN14": s["GTIN14"],
                             "WarehouseID": wh})
                lot = f"WHLOT-{w.next_id('lot'):07d}"
                try:
                    expiry = datetime.strptime(str(a.get("expiry"))[:10], "%Y-%m-%d").date()
                except ValueError:
                    expiry = day + timedelta(days=rng.randint(540, 720))
                if expiry <= day + timedelta(days=30):
                    expiry = day + timedelta(days=rng.randint(540, 720))
                w.lots[lot] = {"base": base, "wh": wh, "med": med, "expiry": expiry, "stock": 0, "first": True,
                               "received": int(_num(s["ReceivedQuantityPacks"])),
                               "damaged": int(_num(s["DamagedQuantityPacks"])), "reserved": 0,
                               "batch": s["ProductionBatchID"]}
            done = []
            for lid, l in w.lots.items():
                rows.append(self._snapshot(lid, l, day))
                if l.get("closed"):
                    done.append(lid)
            for lid in done:
                del w.lots[lid]
        for r in rows:
            self.emit(r)
        w.beat(self.stream, events=len(rows))

    def _snapshot(self, lid, l, day):
        rng = self.rng
        days = (l["expiry"] - day).days
        first = l["first"]
        stock = l["stock"]
        opening = 0 if first else stock
        rec = l["received"] if first else 0
        if first:
            picked = exp_q = 0
        elif days < 0:
            picked, exp_q = 0, stock
        else:
            base = int(stock * rng.uniform(*BASE_PICK))
            picked = min(stock, l["reserved"] + base)
            exp_q = 0
        closing = opening + rec - picked - exp_q
        status = ("Quarantined" if first else "Expired" if days < 0 else "Depleted" if closing == 0
                  else "Near expiry" if days <= 90 else "Available")
        row = dict(l["base"])
        row.update({
            "InventorySnapshotID": f"INV-{self.w.next_id('inv'):09d}", "SnapshotDate": _iso(day),
            "WarehouseLotID": lid, "BatchExpiryDate": _iso(l["expiry"]), "DaysToExpiry": str(days),
            "InventoryStatus": status,
            "OpeningQuantityPacks": str(opening), "ReceivedQuantityPacks": str(rec),
            "PutawayQuantityPacks": str(rec), "QuarantineQuantityPacks": str(rec),
            "AvailableQuantityPacks": "0" if (first or days < 0) else str(closing),
            "ReservedQuantityPacks": "0", "PickedQuantityPacks": str(picked),
            "ShippedQuantityPacks": str(picked), "TransferInQuantityPacks": "0", "TransferOutQuantityPacks": "0",
            "DamagedQuantityPacks": str(l["damaged"]) if first else "0",
            "ExpiredQuantityPacks": str(exp_q), "AdjustmentQuantityPacks": "0",
            "ClosingQuantityPacks": str(closing),
            "StockoutFlag": "Y" if (closing == 0 and not first) else "N",
            "NearExpiryFlag": "Y" if (0 <= days <= 90 and closing > 0) else "N",
            "FEFOComplianceFlag": "Y" if rng.random() < FEFO_P.get(l["wh"], .92) else "N",
        })
        l["avg_pick"] = 0.8 * l.get("avg_pick", picked) + 0.2 * picked
        l["stock"], l["first"], l["reserved"] = closing, False, 0
        l["closed"] = (not first) and (closing == 0 or days < 0)
        return row


class Sales(Stream):
    stream, stem = "sales", "05_pharmacy_sales_data"
    HOUR_PROFILE = [0.2] * 7 + [0.8, 1.3, 1.5, 1.5, 1.6, 1.6, 1.5, 1.4, 1.4, 1.5, 1.6, 1.5, 1.2, 0.8, 0.5, 0.3, 0.2]

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.demand_buf = []
        last = self.w.last_demand_month or self.clock.start.date().replace(day=1)
        self.next_month = (last.replace(day=28) + timedelta(days=4)).replace(day=1)

    def header(self):
        return self.w.h05

    def flush(self):
        name = super().flush()
        if self.demand_buf:
            rows, self.demand_buf = self.demand_buf, []
            f = _write_atomic(pd.DataFrame(rows)[self.w.h06], LANDING, "06_hospital_demand_data")
            self.w.beat("hospital_demand", rows=len(rows), files=1)
            ops.sim_event(self.w.eng, "hospital_demand", "file", len(rows), f, self.w.progress.get(self.stream))
        return name

    def step(self, now):
        norm = sum(self.HOUR_PROFILE)
        for h in self.hours(now):
            if h.date() >= self.next_month:
                self.hospital_month(self.next_month)
                self.next_month = (self.next_month.replace(day=28) + timedelta(days=4)).replace(day=1)
            weekday = 0.75 if h.weekday() >= 5 else 1.05
            lam = SALES_PER_DAY * self.HOUR_PROFILE[h.hour] / norm * weekday
            for _ in range(_poisson(self.rng, lam)):
                self.sale(h + timedelta(seconds=self.rng.randint(0, 3599)))

    def sale(self, t):
        w, rng = self.w, self.rng
        med = w.pick_medicine(rng)
        tmpls = w.sales_by_med.get(med)
        if not tmpls:
            return
        rec = dict(rng.choice(tmpls))
        want = max(1, int(_num(rec["QuantitySoldPacks"], 1)))
        lot_id, got = w.reserve(med, want)
        if not lot_id:
            with w.lock:
                w.lost_sales += 1
            w.beat("lost_sales", events=1)
            return
        k = got / want
        if k < 1:
            for c in ("GrossSalesAmountUSD", "DiscountAmountUSD", "NetSalesAmountUSD", "SalesTaxUSD",
                      "CostOfGoodsSoldUSD", "GrossMarginUSD"):
                rec[c] = str(round(_num(rec.get(c)) * k, 2))
        lot = w.lots.get(lot_id, {})
        n = w.next_id("sale")
        d = t.date()
        rec.update({
            "SalesTransactionID": f"SALE-{n:09d}", "SalesDate": _iso(d), "SalesTimestampUTC": t.strftime("%Y-%m-%d %H:%M:%S"),
            "PharmacyOrderID": f"PHO-{n:07d}", "PharmacyDeliveryID": f"PHD-{n:07d}",
            "PharmacyDeliveryDate": _iso(d - timedelta(days=rng.randint(1, 6))),
            "WarehouseLotID": lot_id, "SourceWarehouseID": lot.get("wh", rec.get("SourceWarehouseID", "")),
            "ProductionBatchID": lot.get("batch", rec.get("ProductionBatchID", "")),
            "BatchExpiryDate": _iso(lot["expiry"]) if lot else rec.get("BatchExpiryDate", ""),
            "DaysToExpiryAtSale": str((lot["expiry"] - d).days) if lot else rec.get("DaysToExpiryAtSale", ""),
            "QuantitySoldPacks": str(got), "ReturnFlag": "N", "ReturnedQuantityPacks": "0",
        })
        if rec.get("PrescriptionID"):
            rec["PrescriptionID"] = f"RX-{n:09d}"
        self.emit(rec)
        w.beat(self.stream, events=1)

    def hospital_month(self, month):
        w, rng = self.w, self.rng
        nums = ["EstimatedDiseaseCases", "DiseaseRelatedAdmissions", "OutpatientEncounters", "ForecastDemandPacks",
                "RequestedQuantityPacks", "ApprovedQuantityPacks", "ReceivedQuantityPacks",
                "EmergencyRequestQuantityPacks", "OpeningStockPacks", "DispensedQuantityPacks",
                "ConsumedQuantityPacks", "WastageQuantityPacks", "ClosingStockPacks", "UnfulfilledDemandPacks"]
        for rec in w.t06.to_dict("records"):
            rec = dict(rec)
            k = rng.uniform(0.88, 1.12)
            s = w.surge.get(rec.get("MedicineID"))
            if s and s[0] > datetime.combine(month, datetime.min.time()):
                k *= s[1]
            for c in nums:
                if c in rec and rec[c] != "":
                    rec[c] = str(max(0, int(round(_num(rec[c]) * k))))
            rec["HospitalDemandRecordID"] = f"HDEM-{w.next_id('dem'):08d}"
            rec["DemandMonth"] = _iso(month)
            self.demand_buf.append(rec)
        w.beat("hospital_demand", events=len(w.t06))
        log.info("hospital demand for %s generated (%d rows)", month, len(w.t06))


class IoT(Stream):
    stream, stem, folder = "iot", "07_iot_streaming_data", FEED

    def __init__(self, *a, **k):
        super().__init__(*a, **k)
        self.cursor = self.clock.start
        self.step_min = trace_gen.TRANSIT_STEP_MIN

    def header(self):
        return trace_gen.IOT_HEADER

    def flush(self):
        self.mark_staged()
        return super().flush()

    def mark_staged(self):
        """Telemetry of a shipment is released only once its delivery line is in staging, so the
        trace transform always sees the vehicle (carrier, mode, destination) before its readings."""
        w = self.w
        with w.lock:
            wait = [s["id"] for s in w.in_transit if not s["staged"]]
        if not wait:
            return
        if DRY_RUN:
            ok = set(wait)
            with w.lock:
                for s in w.in_transit:
                    s["staged"] = True
            return
        with w.eng.connect() as c:
            ok = {r[0] for r in c.execute(text("SELECT shipmentid FROM stg.manufacturer_delivery_data "
                                               "WHERE shipmentid = ANY(:ids)"), {"ids": wait})}
        with w.lock:
            for s in w.in_transit:
                if s["id"] in ok:
                    s["staged"] = True

    def step(self, now):
        w, rng = self.w, self.rng
        while self.cursor + timedelta(minutes=self.step_min) <= now and not self.stop.is_set():
            t = self.cursor
            self.cursor += timedelta(minutes=self.step_min)
            n = 0
            with w.lock:
                live = [s for s in w.in_transit if s["staged"]]
            for s in live:                                   # in-transit telemetry
                while s["next"] <= min(t, s["t1"]):
                    self.emit_reading(self.transit(s, s["next"]))
                    s["next"] += timedelta(minutes=self.step_min)
                    s["n"] += 1
                    n += 1
            with w.lock:
                w.in_transit = [s for s in w.in_transit if s["next"] <= s["t1"]]
            if t.minute == 0:                                # cold-room / ambient loggers, hourly
                for z in w.zones:
                    if t > z["last"]:
                        self.emit_reading(self.zone(z, t))
                        n += 1
            w.progress[self.stream] = self.cursor
            w.beat(self.stream, events=n)

    def emit_reading(self, r):
        w = self.w
        r["SensorReadingID"] = f"IOTR-{w.next_id('iot'):010d}"
        with w.lock:
            w.seq[r["DeviceID"]] = w.seq.get(r["DeviceID"], 0) + 1
            r["EventSequenceNumber"] = w.seq[r["DeviceID"]]
        if self.rng.random() < MALFORMED_IOT:                # corrupted reading: rejected by stream validation
            r[self.rng.choice(["TemperatureC", "DeviceID", "EventTimestampUTC"])] = self.rng.choice(["", "ERR", "-999"])
        r.pop("_t", None)
        self.emit(r)

    def transit(self, s, t):
        rng, w = self.rng, self.w
        frac = min(s["n"] / s["total"], 1.0)
        lo, hi, hmax = s["lo"], s["hi"], s["hmax"]
        mid, sd = ((lo + hi) / 2 - 0.1, 0.7) if s["cold"] else ((lo + hi) / 2 + 0.8, 1.5)
        temp = min(max(rng.gauss(mid, sd), lo + 0.3), hi - 0.3)
        hum = min(rng.gauss(50.3, 4.0), hmax - 0.5)
        ep = trace_gen._in_episode(t, s["eps"])
        if ep:
            temp = hi + ep[0] + rng.uniform(-0.15, 0.15)
            hum += 12 * ep[1]
        shock = rng.uniform(2.5, 4.6) if rng.random() < 0.0035 else min(abs(rng.gauss(0.12, 0.06)), 2.3)
        a = w.plant_xy.get(s["plant"], (39.5, -98.3))
        b = w.wh_xy.get(s["wh"], (39.5, -98.3))
        return trace_gen._reading(
            rng, device=f"IOT-TRN-{s['id'][-7:]}", dtype=trace_gen.TRANSIT_DEVICE_TYPE, asset="Shipment",
            stream=trace_gen.TRANSIT_STREAM, t=t, shipment=s["id"], sscc=s["sscc"], temp=temp, hum=hum,
            lat=a[0] + (b[0] - a[0]) * frac + rng.gauss(0, 0.04), lon=a[1] + (b[1] - a[1]) * frac + rng.gauss(0, 0.04),
            shock=shock, door=rng.random() < 0.001, battery=max(84.0, 95 - 11 * frac + rng.gauss(0, 0.4)),
            signal=rng.randint(-96, -50), lo=lo, hi=hi, hmax=hmax)

    def zone(self, z, t):
        rng, w = self.rng, self.w
        cold = "-COLD-" in z["zone"]
        mid, sd, hum_mu = (4.8, 0.85, 60.0) if cold else (21.0, 1.5, 52.0)
        lo, hi, hmax = z["lo"], z["hi"], z["hum"]
        temp = rng.gauss(mid, sd)
        temp = min(max(temp, lo + 0.3), hi - 0.3) if rng.random() < 0.995 else temp
        hum = min(rng.gauss(hum_mu, 4.0), hmax - 0.5)
        door = rng.random() < 0.017
        fail = w.zone_fail.get(z["zone"])
        ep = trace_gen._in_episode(t, [fail]) if fail else None
        if ep:
            temp = hi + ep[0] + rng.uniform(-0.15, 0.15)
            hum += 14 * ep[1]
        if door:
            temp += rng.uniform(0.2, 0.8)
        lat, lon = w.wh_xy.get(z["wh"], (None, None))
        return trace_gen._reading(
            rng, device=z["device"], dtype=trace_gen.ZONE_DEVICE_TYPE, asset="WarehouseZone",
            stream=trace_gen.ZONE_STREAM, t=t, wh=z["wh"], zone=z["zone"], temp=temp, hum=hum, lat=lat, lon=lon,
            shock=abs(rng.gauss(0.06, 0.02)), door=door, battery=rng.uniform(94, 100),
            signal=rng.randint(-88, -48), lo=lo, hi=hi, hmax=hmax)


class Scenarios(Stream):
    """Operational events that the dashboards should catch: demand surge, cold-room failure,
    refrigerated-carrier degradation. Roughly one every SIM_SCENARIO_EVERY_DAYS simulated days."""
    stream = "scenarios"

    def header(self):
        return []

    def flush(self):
        self.last_flush = time.time()

    def step(self, now):
        w, rng = self.w, self.rng
        for h in self.hours(now):
            if rng.random() >= 1.0 / (SCENARIO_EVERY_DAYS * 24):
                continue
            kind = rng.choice(["demand_surge", "cold_room_failure", "carrier_degradation"])
            with w.lock:
                if kind == "demand_surge":
                    med = w.pick_medicine(rng)
                    w.surge[med] = (h + timedelta(days=rng.randint(7, 14)), rng.uniform(2.5, 4.0))
                    detail = f"{med} x{w.surge[med][1]:.1f} until {w.surge[med][0]:%Y-%m-%d}"
                elif kind == "cold_room_failure" and w.zones:
                    cold = [z for z in w.zones if "-COLD-" in z["zone"] and h > z["last"]] or w.zones
                    z = rng.choice(cold)
                    t0 = h + timedelta(hours=rng.randint(1, 12))
                    w.zone_fail[z["zone"]] = (t0, t0 + timedelta(hours=rng.uniform(6, 30)), rng.uniform(3.0, 8.0))
                    detail = f"{z['zone']} {t0:%Y-%m-%d %H:%M} for {(w.zone_fail[z['zone']][1] - t0).total_seconds() / 3600:.0f}h"
                else:
                    car = rng.choice(w.carriers)["CarrierID"]
                    w.carrier_fail[car] = h + timedelta(days=rng.randint(5, 10))
                    detail = f"{car} until {w.carrier_fail[car]:%Y-%m-%d}"
            log.info("scenario %s: %s", kind, detail)
            ops.sim_event(w.eng, "scenarios", kind, 0, detail, h)
            w.beat(self.stream, events=1)


STREAMS = [Manufacturing, Shipments, Sales, Warehouse, IoT, Scenarios]


# ============================================================================ supervisor
def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(threadName)-14s %(levelname)s %(message)s")
    eng = _engine()
    if DRY_RUN:                                       # no telemetry rows in ops.* during a dry run
        ops.sim_event = lambda *a, **k: None
        ops.sim_heartbeat = lambda *a, **k: None
        log.info("DRY RUN: files go to %s", _OUT)
    else:
        ops.init_ops(eng)
    rng = random.Random(SEED)
    world = World(eng, rng)
    clock = SimClock(datetime.combine(world.last_snap + timedelta(days=1), datetime.min.time()))
    log.info("sim clock starts %s, %.0f real seconds per simulated day, %d active lots, %d zones",
             clock.start, SIM_DAY_SECONDS, len(world.lots), len(world.zones))
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    world.threads = {}

    def start(cls):
        th = cls(world, clock, stop, rng.randint(0, 10**9))
        world.threads[cls.stream] = th
        th.start()
        return th

    for cls in STREAMS:
        start(cls)
    ops.sim_event(eng, "supervisor", "start", 0, f"clock {clock.start:%Y-%m-%d} speed {clock.speed:.0f}x", clock.start)
    while not stop.is_set():
        for cls in STREAMS:                                # restart a crashed stream from where it stopped
            th = world.threads[cls.stream]
            if not th.is_alive() and not stop.is_set():
                log.warning("%s died - restarting", cls.stream)
                cursor = world.progress.get(cls.stream)
                nth = start(cls)
                if cursor:
                    nth.cursor = cursor
                world.stats[cls.stream]["errors"] += 1
        try:
            ops.sim_heartbeat(eng, world, clock)
        except Exception:
            log.exception("heartbeat failed")
        stop.wait(15)
    log.info("stopping: flushing buffers")
    for th in world.threads.values():
        th.join(timeout=30)
    ops.sim_heartbeat(eng, world, clock, stopping=True)
    ops.sim_event(eng, "supervisor", "stop", 0, "clean shutdown", clock.now())


if __name__ == "__main__":
    main()
