import os
import re
import random
from datetime import datetime, timedelta
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine, text

DATA_DIR = Path(os.environ.get("DATA_DIR", "/opt/airflow/data"))
OUT = DATA_DIR / "oversampled" / "p2_pending"
N_MFG = 50              # new manufacturing batches per refresh (feed the new shipments)
N_SHIP = 150            # new shipment lines per refresh
CARRY_LOTS = 300        # existing active lots that keep receiving daily snapshots
WINDOW = 45             # days of snapshots per refresh
SHORT_DATED_SHARE = 0.03   # share of new lots received with 20-100 days of shelf life left (baseline has very few)

# Calibration to the baseline (assumptions documented in the report):
P_ON_TIME = 0.95           # baseline carrier on-time rate ~95%
P_IN_FULL = 0.94           # baseline in-full rate ~94%  -> OTIF ~ 89% like the baseline
PICK_RATE = (0.006, 0.024) # daily share of stock picked (mean 1.5% -> ~65-70 days of cover, as in the baseline)

# Demand-surge scenario: in this refresh one warehouse is drawn down fast so that the
# "Stockout risk" status is demonstrated. Override with env vars if needed.
SURGE_REFRESH = int(os.environ.get("P2_SURGE_REFRESH", "2"))
SURGE_WH = os.environ.get("P2_SURGE_WH", "")        # empty = third warehouse in sorted order
SURGE_DAYS = 21
SURGE_RATE = (0.35, 0.70)
FEFO_P = {"WH001": .95, "WH002": .93, "WH003": .94, "WH004": .90, "WH005": .92, "WH006": .82}


TEMPLATE_SOURCES = {   # file stem -> (staging table, generate.py function, next function)
    "02_manufacturing_data": ("manufacturing_data", "_gen_manufacturing", "_gen_delivery"),
    "03_manufacturer_delivery_data": ("manufacturer_delivery_data", "_gen_delivery", "_gen_warehouse"),
    "04_warehouse_data": ("warehouse_data", "_gen_warehouse", "_gen_sales"),
}


def _tmpl_from_staging(stem, required):
    """Rebuild a template from the rows already loaded into staging. Staging columns are
    lower-case; the original CamelCase names come from the column keys in generate.py."""
    table, fn, nxt = TEMPLATE_SOURCES[stem]
    code = Path(__file__).with_name("generate.py").read_text()
    block = code[code.index("def " + fn):code.index("def " + nxt)]
    canon = {k.lower(): k for k in re.findall(r'"([A-Za-z0-9]+)"\s*:', block)}
    eng = create_engine(os.environ["STAGING_DB_URL"])
    with eng.connect() as c:
        df = pd.read_sql(text(f'SELECT * FROM stg."{table}" ORDER BY random() LIMIT 5000'), c)
    df = df.drop(columns=[c for c in df.columns if str(c).startswith("_")]).fillna("").astype(str)
    df.columns = [canon.get(str(c).lower(), c) for c in df.columns]
    if required not in df.columns or df.empty:
        raise ValueError(f"staging.{table} has no usable template (need {required!r}, got {list(df.columns)[:6]})")
    return df


def _tmpl(name, required):
    """Template CSV: real files first (archive, source, ...), skipping LFS pointers or files
    without the required column; otherwise rebuilt from staging."""
    stem = name.rsplit(".", 1)[0]
    seen = []
    for d in ("archive", "oversampled", "source", "landing"):
        folder = DATA_DIR / d
        if not folder.exists():
            continue
        for p in sorted(folder.glob(stem + "*.csv")):
            if p.stat().st_size < 1000:      # LFS pointer / empty file
                seen.append(f"{p} ({p.stat().st_size} bytes)")
                continue
            df = pd.read_csv(p, dtype=str, keep_default_na=False, encoding="utf-8-sig")
            df.columns = [str(c).strip().lstrip("\ufeff") for c in df.columns]
            if required in df.columns:
                return df
            seen.append(f"{p} columns={list(df.columns)[:6]}")
    print(f"INFO template files unusable for {name} ({seen or 'none found'}); using staging rows")
    return _tmpl_from_staging(stem, required)


def _max_ids():
    eng = create_engine(os.environ["STAGING_DB_URL"])
    with eng.connect() as c:
        s = lambda q: c.execute(text(q)).scalar()
        return {
            "ship": s("SELECT coalesce(max(substring(shipmentid from '[0-9]+$')::bigint),0) FROM stg.manufacturer_delivery_data WHERE shipmentid LIKE 'MFG-SHP-%'"),
            "lot": s("SELECT coalesce(max(substring(warehouselotid from '[0-9]+$')::bigint),0) FROM stg.warehouse_data"),
            "inv": s("SELECT coalesce(max(substring(inventorysnapshotid from '[0-9]+$')::bigint),0) FROM stg.warehouse_data"),
            "last_snap": s("SELECT max(snapshotdate::date) FROM stg.warehouse_data"),
            "last_disp": s("SELECT max(dispatchdate::date) FROM stg.manufacturer_delivery_data"),
            "mfg": s("SELECT coalesce(max(CASE WHEN manufacturingorderid ~ '[0-9]+$' THEN substring(manufacturingorderid from '[0-9]+$')::bigint END),0) FROM stg.manufacturing_data"),
        }


def _carry_lots(t04, last_snap):
    """Latest snapshot of lots that are still holding stock on the last loaded day, so
    existing lots keep ageing (days to expiry, near-expiry, expiry) across refreshes.
    Casts are guarded with CASE so a malformed staging value cannot break the query."""
    eng = create_engine(os.environ["STAGING_DB_URL"])
    q = text("""
        SELECT * FROM stg.warehouse_data
        WHERE left(snapshotdate, 10) = :d
          AND CASE WHEN closingquantitypacks ~ '^[0-9]+([.][0-9]+)?$'
                   THEN closingquantitypacks::numeric ELSE 0 END > 0
          AND CASE WHEN batchexpirydate ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}'
                   THEN left(batchexpirydate, 10)::date END >= CAST(:d AS date)
        ORDER BY random() LIMIT :n""")
    with eng.connect() as c:
        df = pd.read_sql(q, c, params={"d": str(last_snap), "n": CARRY_LOTS})
    ren = {c.lower(): c for c in t04.columns}
    df = df.rename(columns=ren)
    return df.to_dict("records")


def _month_end(d):
    return (d.replace(day=28) + timedelta(days=4)).replace(day=1) - timedelta(days=1)


def _refresh_no():
    f = OUT.parent / "p2_refresh_counter.txt"
    try:
        return int(f.read_text().strip()) + 1
    except (OSError, ValueError):
        return 1


def _save_refresh_no(n):
    (OUT.parent / "p2_refresh_counter.txt").write_text(str(n))


def _walk(rng, base, lot, wh, expiry, day, end, stock, first, received, damaged, inv_n, out, surge_from=None):
    """Daily snapshot walk for one lot from `day` to `end`; appends rows to `out`."""
    iso = lambda d: d.strftime("%Y-%m-%d")
    while day <= end:
        inv_n += 1
        days = (expiry - day).days
        opening = 0 if first else stock
        rec = received if first else 0
        if first:
            picked = exp_q = 0
        elif days < 0:
            picked, exp_q = 0, stock
        else:
            if surge_from is not None and day >= surge_from:
                picked = min(stock, max(1, int(stock * rng.uniform(*SURGE_RATE))))
            else:
                picked = min(stock, int(stock * rng.uniform(*PICK_RATE)))
            exp_q = 0
        closing = opening + rec - picked - exp_q
        if first:
            status = "Quarantined"
        elif days < 0:
            status = "Expired"
        elif closing == 0:
            status = "Depleted"
        elif days <= 90:
            status = "Near expiry"
        else:
            status = "Available"
        row = dict(base)
        row.update({
            "InventorySnapshotID": f"INV-{inv_n:09d}", "SnapshotDate": iso(day),
            "WarehouseLotID": lot, "BatchExpiryDate": iso(expiry), "DaysToExpiry": str(days),
            "InventoryStatus": status,
            "OpeningQuantityPacks": str(opening), "ReceivedQuantityPacks": str(rec),
            "PutawayQuantityPacks": str(rec), "QuarantineQuantityPacks": str(rec),
            "AvailableQuantityPacks": "0" if (first or days < 0) else str(closing),
            "ReservedQuantityPacks": "0", "PickedQuantityPacks": str(picked),
            "ShippedQuantityPacks": str(picked), "TransferInQuantityPacks": "0",
            "TransferOutQuantityPacks": "0",
            "DamagedQuantityPacks": str(damaged) if first else "0",
            "ExpiredQuantityPacks": str(exp_q), "AdjustmentQuantityPacks": "0",
            "ClosingQuantityPacks": str(closing),
            "StockoutFlag": "Y" if (closing == 0 and not first) else "N",
            "NearExpiryFlag": "Y" if (0 <= days <= 90 and closing > 0) else "N",
            "FEFOComplianceFlag": "Y" if rng.random() < FEFO_P.get(wh, .92) else "N",
        })
        out.append(row)
        stock, day, first = closing, day + timedelta(days=1), False
    return inv_n


def generate_refresh(seed=None):
    ids = _max_ids()
    rng = random.Random(seed or int(datetime.now().timestamp()))
    t02 = _tmpl("02_manufacturing_data.csv", "ManufacturingOrderID")
    t03 = _tmpl("03_manufacturer_delivery_data.csv", "DestinationWarehouseID")
    t04 = _tmpl("04_warehouse_data.csv", "WarehouseID")
    wh_ids = sorted(t04["WarehouseID"].unique())
    start = max(ids["last_snap"], ids["last_disp"]) + timedelta(days=1)
    end = _month_end(start + timedelta(days=WINDOW - 1))   # whole calendar months: no partial latest month
    refresh_no = _refresh_no()
    surge_wh = SURGE_WH or wh_ids[min(2, len(wh_ids) - 1)]
    surge_from = end - timedelta(days=SURGE_DAYS - 1) if refresh_no == SURGE_REFRESH else None
    ship_n, lot_n, inv_n, mo_n = ids["ship"], ids["lot"], ids["inv"], ids["mfg"]
    mfg_rows, ship_rows, snap_rows = [], [], []
    iso = lambda d: d.strftime("%Y-%m-%d")

    # 1) manufacturing batches finished just before the window (replenishment supply)
    for _ in range(N_MFG):
        m = t02.sample(1, random_state=rng.randint(0, 10**9)).iloc[0].to_dict()
        mo_n += 1
        planned = rng.choice([5000, 10000, 15000, 20000])
        delay = rng.choice([0, 0, 0, 1, 2, 3])
        lead = rng.randint(14, 30)
        p_end = start - timedelta(days=rng.randint(3, 20))
        a_end = p_end + timedelta(days=delay)
        rejected = int(planned * rng.uniform(0.01, 0.05))
        released = planned - rejected
        labor, material, overhead = (round(rng.uniform(500, 1500), 2), round(rng.uniform(3000, 10000), 2),
                                     round(rng.uniform(1000, 3000), 2))
        total = round(labor + material + overhead, 2)
        m.update({
            "ManufacturingOrderID": f"MO-2026-{mo_n:05d}",
            "ProductionBatchID": f"B26-{m['PlantID']}-{mo_n:06d}",
            "OrderDate": iso(p_end - timedelta(days=lead + 5)),
            "PlannedStartDate": iso(p_end - timedelta(days=lead)), "PlannedCompletionDate": iso(p_end),
            "ActualStartDate": iso(p_end - timedelta(days=lead)), "ActualCompletionDate": iso(a_end),
            "PlannedQuantityPacks": str(planned), "StandardBatchSizePacks": str(planned),
            "ActualQuantityPacks": str(planned), "RejectedQuantityPacks": str(rejected),
            "ReleasedQuantityPacks": str(released), "YieldPct": str(round(100 * released / planned, 2)),
            "BatchStatus": "Released", "QualityTestStatus": rng.choice(["Passed", "Passed", "Passed", "Conditional"]),
            "BatchReleaseDate": iso(a_end + timedelta(days=rng.randint(1, 2))),
            "ExpiryDate": iso(a_end + timedelta(days=rng.randint(540, 720))),
            "ManufacturingLeadTimeDays": str(lead), "DelayDays": str(delay),
            "LaborCostUSD": str(labor), "MaterialCostUSD": str(material),
            "OverheadCostUSD": str(overhead), "TotalManufacturingCostUSD": str(total),
            "CostPerReleasedPackUSD": str(round(total / released, 4)),
            "DeviationFlag": rng.choice(["N", "N", "N", "Y"]),
        })
        mfg_rows.append(m)

    # 2) shipments: each carries one of the new batches to a warehouse; lot walk until window end
    for _ in range(N_SHIP):
        wh = rng.choice(wh_ids)
        mo = rng.choice(mfg_rows)
        pool = t03[t03["DestinationWarehouseID"] == wh]
        s = pool.sample(1, random_state=rng.randint(0, 10**9)).iloc[0].to_dict()
        w = t04[t04["WarehouseID"] == wh].sample(1, random_state=rng.randint(0, 10**9)).iloc[0].to_dict()
        ship_n += 1
        lot_n += 1
        disp = start + timedelta(days=rng.randint(0, 29))
        promised = disp + timedelta(days=rng.randint(2, 5))
        try:
            base_q = float(s.get("ShippedQuantityPacks") or 0)
        except (TypeError, ValueError):
            base_q = 0
        qty = int(min(15000, max(200, base_q * rng.uniform(0.8, 1.2)))) if base_q > 0 else rng.randint(500, 4000)
        on_time = "Y" if rng.random() < P_ON_TIME else "N"
        actual = promised + timedelta(days=0 if on_time == "Y" else rng.choice([1, 2]))
        if rng.random() < P_IN_FULL:
            damaged = short = 0
        else:
            damaged, short = rng.randint(0, 60), rng.randint(0, 200)
            if damaged + short == 0:
                short = rng.randint(1, 200)
        received = qty - damaged - short
        in_full = "Y" if (damaged == 0 and short == 0) else "N"
        freight = round(qty * rng.uniform(0.12, 0.30), 2)
        s.update({
            "ShipmentID": f"MFG-SHP-{ship_n:07d}", "ShipmentLineNumber": "1",
            "ManufacturingOrderID": mo["ManufacturingOrderID"], "ProductionBatchID": mo["ProductionBatchID"],
            "MedicineID": mo["MedicineID"], "GTIN14": mo["GTIN14"],
            "SSCC18": f"95060010{ship_n:09d}", "SealNumber": f"SEAL-{ship_n:08d}",
            "DispatchDate": iso(disp), "PromisedDeliveryDate": iso(promised),
            "ActualDeliveryDate": iso(actual), "ShipmentStatus": "Delivered",
            "ShippedQuantityPacks": str(qty), "ReceivedQuantityPacks": str(received),
            "DamagedQuantityPacks": str(damaged), "ShortQuantityPacks": str(short),
            "TransitHours": str((actual - disp).days * 24),
            "OnTimeDeliveryFlag": on_time, "InFullDeliveryFlag": in_full,
            "OTIFFlag": "Y" if on_time == "Y" and in_full == "Y" else "N",
            "FreightCostUSD": str(freight), "FreightCostPerPackUSD": str(round(freight / qty, 4)),
        })
        ship_rows.append(s)
        short_dated = rng.random() < SHORT_DATED_SHARE
        expiry = actual + timedelta(days=rng.randint(20, 100) if short_dated else rng.randint(540, 720))
        base = dict(w)
        base.update({"InboundShipmentID": s["ShipmentID"], "InboundShipmentLineNumber": "1",
                     "ProductionBatchID": s["ProductionBatchID"], "MedicineID": s["MedicineID"],
                     "GTIN14": s["GTIN14"]})
        inv_n = _walk(rng, base, f"WHLOT-{lot_n:07d}", wh, expiry, actual, end, 0, True,
                      received, damaged, inv_n, snap_rows,
                      surge_from if wh == surge_wh else None)

    # 3) existing lots keep ageing: continue their daily snapshots through the new window
    carried = 0
    try:
        carry_src = _carry_lots(t04, ids["last_snap"])
    except Exception as exc:  # carry-forward is an enhancement: log and continue without it
        print(f"WARNING carry-forward skipped: {exc}")
        carry_src = []
    for row in carry_src:
        try:
            expiry = datetime.strptime(str(row["BatchExpiryDate"])[:10], "%Y-%m-%d").date()
            stock = int(float(row["ClosingQuantityPacks"]))
            lot, wh = row["WarehouseLotID"], row["WarehouseID"]
        except (KeyError, ValueError, TypeError):
            continue
        inv_n = _walk(rng, row, lot, wh, expiry, start, end, stock, False, 0, 0, inv_n, snap_rows,
                      surge_from if wh == surge_wh else None)
        carried += 1

    OUT.mkdir(parents=True, exist_ok=True)
    ts = datetime.now().strftime("%Y%m%d%H%M%S")
    f2 = OUT / f"02_manufacturing_data_p2_{ts}.csv"
    f3, f4 = OUT / f"03_manufacturer_delivery_data_p2_{ts}.csv", OUT / f"04_warehouse_data_p2_{ts}.csv"
    pd.DataFrame(mfg_rows)[list(t02.columns)].to_csv(f2, index=False)
    pd.DataFrame(ship_rows)[list(t03.columns)].to_csv(f3, index=False)
    pd.DataFrame(snap_rows)[list(t04.columns)].to_csv(f4, index=False)
    _save_refresh_no(refresh_no)
    return {"refresh_no": refresh_no, "surge": f"{surge_wh} from {surge_from}" if surge_from else None, "mfg_rows": len(mfg_rows), "ship_rows": len(ship_rows), "snapshot_rows": len(snap_rows),
            "carried_lots": carried, "window": f"{start} to {end}", "files": [f2.name, f3.name, f4.name]}


def ingest_pending():
    from src.ingestion.loader import ingest_file
    res = [ingest_file(p) for p in sorted(OUT.glob("*.csv"))]
    bad = [r for r in res if r["status"] == "FAILED"]
    if bad:
        raise RuntimeError(str(bad))
    return res