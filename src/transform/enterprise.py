"""Phase 4: Enterprise Fact Constellation.

The three marts share conformed dimensions (dim_medicine, dim_date, dim_warehouse, dim_carrier), so
their eight facts form one constellation:

  P1 SDI   fact_pharmacy_sale, fact_hospital_demand                     demand
  P2 IER   fact_manufacturing, fact_shipment, fact_inventory_snapshot   supply, inbound, stock
  P3 TRACE fact_sensor_reading, fact_thermal_exposure_hourly,           cold-chain risk
           fact_shipment_traceability

Multi-fact queries use drill-across: each fact is first aggregated to the conformed grain
(medicine x warehouse x day) in its own ent_f_* table, and only those small aggregates are joined.
Joining the raw facts directly would fan out (every sale x every snapshot of its lot x every reading
of its shipment), so it would be slow and give wrong totals. The base-vs-optimised benchmark (E1-E4)
shows the difference, and validate_constellation() reconciles the totals back to the facts.

Published to Postgres `mart`:
  ent_kpi            one row: network position as of the latest snapshot day (+ previous 30 days)
  ent_net_day        day x medicine, last 180 days: supply, inbound, stock, outbound, demand, cold-chain risk
  ent_wh_day         day x warehouse, last 180 days: stock, utilisation, flows, expiry, cold-room breaches
  ent_med_month      month x medicine, full history: the supply / demand / stock balance
  ent_position       warehouse x medicine now: cover, in-transit, expiry, excursions, risk + action
  ent_refresh_status one row per publish: fact row counts, as-of date
"""
import os
import time

import duckdb
import pandas as pd
from sqlalchemy import create_engine, text

from src.transform.dwh import DB_PATH
from src.transform.trace import connect

WINDOW_DAYS = 180
COVER_STOCKOUT_DAYS = 14      # (stock + in transit) below 14 days of outbound -> stockout risk
COVER_OVERSTOCK_DAYS = 120    # more than 120 days of cover -> overstock
EXPIRY_SHARE = 0.25           # 25%+ of the stock within 90 days of expiry -> expiry risk

ASOF = "(SELECT as_of FROM ent_asof)"

# ------------------------------------------------------------------ conformed bridges
LOT_BRIDGE = """
        SELECT warehouse_lot_id, inbound_shipment_id, wh_key, med_key
        FROM fact_inventory_snapshot
        QUALIFY row_number() OVER (PARTITION BY warehouse_lot_id
                                   ORDER BY snapshot_date_key, inbound_shipment_id, wh_key, med_key) = 1"""

BRIDGES = [
    ("ent_dim_medicine", """
        SELECT m.med_key, m.med_id, coalesce(c.med_name, m.med_name, 'Unknown') AS med_name,
               coalesce(c.therapeutic_class, m.therapeutic_class, 'Unknown') AS therapeutic_class,
               coalesce(c.cold_chain_flag, m.cold_chain_flag, 'N') AS cold_chain_flag,
               coalesce(c.wholesale_price_usd, m.wholesale_price_usd, 0) AS unit_value_usd
        FROM dim_medicine m LEFT JOIN dim_medicine c ON c.med_id = m.med_id AND c.is_current AND c.med_key <> -1"""),
    ("ent_med_attr", """
        SELECT med_id, any_value(med_name) AS med_name, any_value(therapeutic_class) AS therapeutic_class,
               any_value(cold_chain_flag) AS cold_chain_flag, any_value(unit_value_usd) AS unit_value_usd
        FROM ent_dim_medicine WHERE med_id <> 'UNKNOWN' GROUP BY med_id"""),
    # Earlier synthetic cycles re-used lot ids across warehouses / shipments, so a lot is pinned to its
    # first receipt (earliest snapshot, then lowest shipment id): deterministic, one row per lot.
    ("ent_lot_bridge", LOT_BRIDGE),
    ("ent_asof", """
        SELECT max(d.full_date) AS as_of FROM fact_inventory_snapshot f
        JOIN dim_date d ON d.date_key = f.snapshot_date_key"""),
]

# ------------------------------------------------------------------ one aggregate per fact (drill-across inputs)
F = {
    "supply": f"""
        SELECT d.full_date AS dt, b.med_id, count(*) AS batches, sum(f.released_qty) AS released_packs,
               sum(f.rejected_qty) AS rejected_packs
        FROM fact_manufacturing f JOIN dim_date d ON d.date_key = f.release_date_key
        JOIN ent_dim_medicine b ON b.med_key = f.med_key
        WHERE d.full_date <= {ASOF} GROUP BY ALL""",
    "inbound": f"""
        SELECT d.full_date AS dt, f.wh_key, b.med_id, count(*) AS shipments, sum(f.shipped_qty) AS shipped_packs,
               sum(f.received_qty) AS received_packs, sum(f.otif) AS otif_shipments,
               sum(f.freight_cost_usd) AS freight_usd
        FROM fact_shipment f JOIN dim_date d ON d.date_key = f.actual_date_key
        JOIN ent_dim_medicine b ON b.med_key = f.med_key
        WHERE d.full_date <= {ASOF} GROUP BY ALL""",
    "stock": """
        SELECT d.full_date AS dt, f.wh_key, b.med_id, count(*) AS lots,
               sum(f.closing_qty) AS stock_packs, sum(f.shipped_qty) AS outbound_packs,
               sum(f.expired_qty) AS expired_packs,
               sum(CASE WHEN f.days_to_expiry BETWEEN 0 AND 90 THEN f.closing_qty ELSE 0 END) AS near_expiry_packs,
               sum(f.closing_qty * b.unit_value_usd) AS stock_value_usd,
               sum(CASE WHEN f.days_to_expiry BETWEEN 0 AND 90 THEN f.closing_qty * b.unit_value_usd ELSE 0 END)
                   AS near_expiry_value_usd,
               sum(CASE WHEN f.closing_qty = 0 THEN 1 ELSE 0 END) AS depleted_lots,
               any_value(w.total_capacity_packs) AS capacity_packs
        FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key
        JOIN ent_dim_medicine b ON b.med_key = f.med_key
        LEFT JOIN dim_warehouse w ON w.wh_key = f.wh_key
        GROUP BY ALL""",
    "sales": f"""
        SELECT d.full_date AS dt, coalesce(l.wh_key, -1) AS wh_key, b.med_id, count(*) AS txns,
               sum(f.quantity_sold_packs) AS sold_packs, sum(f.net_sales_amount_usd) AS net_sales_usd
        FROM fact_pharmacy_sale f JOIN dim_date d ON d.date_key = f.sales_date_key
        JOIN ent_dim_medicine b ON b.med_key = f.med_key
        LEFT JOIN ent_lot_bridge l ON l.warehouse_lot_id = f.warehouse_lot_id
        WHERE d.full_date <= {ASOF} GROUP BY ALL""",
    "hospital": f"""
        SELECT d.full_date AS month_start, b.med_id, sum(f.forecast_demand_packs) AS forecast_packs,
               sum(f.requested_quantity_packs) AS requested_packs, sum(f.consumed_quantity_packs) AS consumed_packs,
               sum(f.unfulfilled_demand_packs) AS unfulfilled_packs, sum(f.stockout_days) AS stockout_days
        FROM fact_hospital_demand f JOIN dim_date d ON d.date_key = f.demand_month_key
        JOIN ent_dim_medicine b ON b.med_key = f.med_key
        WHERE d.full_date <= {ASOF} GROUP BY ALL""",
    "coldchain": f"""
        SELECT d.full_date AS dt, t.wh_key, b.med_id, count(*) AS shipments,
               sum(CASE WHEN t.cold_chain_status <> 'Unmonitored' THEN 1 ELSE 0 END) AS monitored,
               sum(CASE WHEN t.temp_breach_count > 0 THEN 1 ELSE 0 END) AS excursion_shipments,
               sum(t.value_at_risk_usd) AS value_at_risk_usd, sum(t.otif) AS otif_shipments
        FROM fact_shipment_traceability t
        JOIN dim_date d ON d.date_key = CASE WHEN t.actual_date_key > 0 THEN t.actual_date_key ELSE t.dispatch_date_key END
        JOIN ent_dim_medicine b ON b.med_key = t.med_key
        WHERE d.full_date <= {ASOF} GROUP BY ALL""",
    "zone": f"""
        SELECT d.full_date AS dt, h.wh_key, sum(h.reading_count) AS zone_readings,
               sum(h.temp_breach_count) AS zone_breaches, sum(h.excursion_minutes) AS zone_excursion_min
        FROM fact_thermal_exposure_hourly h JOIN dim_date d ON d.date_key = h.reading_date_key
        WHERE h.zone_key <> -1 AND d.full_date <= {ASOF} GROUP BY ALL""",
}

# ------------------------------------------------------------------ constellation tables (drill-across)
MED_MONTH = """
WITH k AS (
    SELECT date_trunc('month', dt)::DATE AS m, med_id FROM {supply}
    UNION SELECT date_trunc('month', dt)::DATE, med_id FROM {inbound}
    UNION SELECT date_trunc('month', dt)::DATE, med_id FROM {stock}
    UNION SELECT date_trunc('month', dt)::DATE, med_id FROM {sales}
    UNION SELECT month_start, med_id FROM {hospital}
), s AS (SELECT date_trunc('month', dt)::DATE AS m, med_id, sum(released_packs) AS released, sum(batches) AS batches
         FROM {supply} GROUP BY 1, 2
), i AS (SELECT date_trunc('month', dt)::DATE AS m, med_id, sum(received_packs) AS received, sum(shipments) AS shipments
         FROM {inbound} GROUP BY 1, 2
), sd AS (SELECT dt, med_id, sum(stock_packs) AS stock, sum(outbound_packs) AS outb, sum(expired_packs) AS expd,
                 sum(near_expiry_packs) AS ne FROM {stock} GROUP BY 1, 2
), st AS (SELECT date_trunc('month', dt)::DATE AS m, med_id, avg(stock) AS avg_stock, arg_max(stock, dt) AS eom_stock,
                 arg_max(ne, dt) AS eom_ne, sum(outb) AS outbound, sum(expd) AS expired, count(*) AS days
          FROM sd GROUP BY 1, 2
), sa AS (SELECT date_trunc('month', dt)::DATE AS m, med_id, sum(sold_packs) AS sold, sum(net_sales_usd) AS net_sales
          FROM {sales} GROUP BY 1, 2
), cc AS (SELECT date_trunc('month', dt)::DATE AS m, med_id, sum(excursion_shipments) AS exc, sum(monitored) AS mon,
                 sum(value_at_risk_usd) AS var FROM {coldchain} GROUP BY 1, 2
)
SELECT k.m AS month_start, strftime(k.m, '%Y-%m') AS year_month, k.med_id, a.med_name, a.therapeutic_class,
       a.cold_chain_flag,
       coalesce(s.released, 0) AS supply_released_packs, coalesce(s.batches, 0) AS batches_released,
       coalesce(i.received, 0) AS inbound_received_packs, coalesce(i.shipments, 0) AS inbound_shipments,
       coalesce(st.eom_stock, 0) AS stock_eom_packs, round(coalesce(st.avg_stock, 0)) AS stock_avg_packs,
       coalesce(st.outbound, 0) AS outbound_packs, coalesce(st.expired, 0) AS expired_packs,
       coalesce(st.eom_ne, 0) AS near_expiry_packs,
       coalesce(sa.sold, 0) AS pharmacy_sold_packs, round(coalesce(sa.net_sales, 0), 2) AS net_sales_usd,
       coalesce(h.consumed_packs, 0) AS hospital_consumed_packs, coalesce(h.requested_packs, 0) AS hospital_requested_packs,
       coalesce(h.unfulfilled_packs, 0) AS hospital_unfulfilled_packs, coalesce(h.forecast_packs, 0) AS hospital_forecast_packs,
       coalesce(sa.sold, 0) + coalesce(h.consumed_packs, 0) AS total_demand_packs,
       round(coalesce(s.released, 0) / nullif(coalesce(sa.sold, 0) + coalesce(h.consumed_packs, 0), 0), 3) AS supply_to_demand,
       round(st.eom_stock / nullif(st.outbound / st.days, 0), 1) AS days_of_cover,
       coalesce(cc.exc, 0) AS excursion_shipments, coalesce(cc.mon, 0) AS monitored_shipments,
       round(coalesce(cc.var, 0), 2) AS value_at_risk_usd
FROM k JOIN ent_med_attr a ON a.med_id = k.med_id
LEFT JOIN s ON s.m = k.m AND s.med_id = k.med_id
LEFT JOIN i ON i.m = k.m AND i.med_id = k.med_id
LEFT JOIN st ON st.m = k.m AND st.med_id = k.med_id
LEFT JOIN sa ON sa.m = k.m AND sa.med_id = k.med_id
LEFT JOIN {hospital} h ON h.month_start = k.m AND h.med_id = k.med_id
LEFT JOIN cc ON cc.m = k.m AND cc.med_id = k.med_id"""

NET_DAY = """
WITH dates AS (
    SELECT full_date AS dt FROM dim_date
    WHERE date_key > 0 AND full_date BETWEEN {asof} - INTERVAL {win} DAY AND {asof}
), spine AS (SELECT d.dt, a.med_id FROM dates d CROSS JOIN ent_med_attr a
), s AS (SELECT dt, med_id, sum(released_packs) AS v FROM {supply} GROUP BY 1, 2
), i AS (SELECT dt, med_id, sum(received_packs) AS v FROM {inbound} GROUP BY 1, 2
), st AS (SELECT dt, med_id, sum(stock_packs) AS stock, sum(outbound_packs) AS outb, sum(near_expiry_packs) AS ne,
                 sum(expired_packs) AS expd FROM {stock} GROUP BY 1, 2
), sa AS (SELECT dt, med_id, sum(sold_packs) AS v FROM {sales} GROUP BY 1, 2
), cc AS (SELECT dt, med_id, sum(excursion_shipments) AS exc, sum(value_at_risk_usd) AS var FROM {coldchain} GROUP BY 1, 2
)
SELECT sp.dt AS day, sp.med_id, a.med_name, a.therapeutic_class, a.cold_chain_flag,
       coalesce(s.v, 0) AS supply_released_packs, coalesce(i.v, 0) AS inbound_received_packs,
       coalesce(st.stock, 0) AS stock_packs, coalesce(st.outb, 0) AS outbound_packs,
       coalesce(st.ne, 0) AS near_expiry_packs, coalesce(st.expd, 0) AS expired_packs,
       coalesce(sa.v, 0) AS pharmacy_sold_packs,
       round(coalesce(h.consumed_packs, 0) / day(last_day(sp.dt)), 1) AS hospital_consumed_packs,
       coalesce(sa.v, 0) + round(coalesce(h.consumed_packs, 0) / day(last_day(sp.dt)), 1) AS total_demand_packs,
       coalesce(cc.exc, 0) AS excursion_shipments, round(coalesce(cc.var, 0), 2) AS value_at_risk_usd
FROM spine sp JOIN ent_med_attr a ON a.med_id = sp.med_id
LEFT JOIN s ON s.dt = sp.dt AND s.med_id = sp.med_id
LEFT JOIN i ON i.dt = sp.dt AND i.med_id = sp.med_id
LEFT JOIN st ON st.dt = sp.dt AND st.med_id = sp.med_id
LEFT JOIN sa ON sa.dt = sp.dt AND sa.med_id = sp.med_id
LEFT JOIN {hospital} h ON h.month_start = date_trunc('month', sp.dt)::DATE AND h.med_id = sp.med_id
LEFT JOIN cc ON cc.dt = sp.dt AND cc.med_id = sp.med_id"""

WH_DAY = """
WITH dates AS (
    SELECT full_date AS dt FROM dim_date
    WHERE date_key > 0 AND full_date BETWEEN {asof} - INTERVAL {win} DAY AND {asof}
), spine AS (SELECT d.dt, w.wh_key, w.wh_id, w.wh_name, w.total_capacity_packs
             FROM dates d CROSS JOIN dim_warehouse w WHERE w.wh_key <> -1
), st AS (SELECT dt, wh_key, sum(stock_packs) AS stock, sum(outbound_packs) AS outb, sum(near_expiry_value_usd) AS nev,
                 sum(near_expiry_packs) AS ne, sum(expired_packs) AS expd, sum(stock_value_usd) AS sv,
                 sum(depleted_lots) AS depl, sum(lots) AS lots FROM {stock} GROUP BY 1, 2
), i AS (SELECT dt, wh_key, sum(received_packs) AS v, sum(shipments) AS n, sum(otif_shipments) AS otif
         FROM {inbound} GROUP BY 1, 2
), sa AS (SELECT dt, wh_key, sum(sold_packs) AS v FROM {sales} GROUP BY 1, 2
), cc AS (SELECT dt, wh_key, sum(excursion_shipments) AS exc, sum(monitored) AS mon, sum(value_at_risk_usd) AS var
          FROM {coldchain} GROUP BY 1, 2
)
SELECT sp.dt AS day, sp.wh_id, sp.wh_name, sp.total_capacity_packs AS capacity_packs,
       coalesce(st.stock, 0) AS stock_packs, round(100.0 * coalesce(st.stock, 0) / nullif(sp.total_capacity_packs, 0), 2) AS utilisation_pct,
       round(coalesce(st.sv, 0), 2) AS stock_value_usd, coalesce(st.lots, 0) AS lots, coalesce(st.depl, 0) AS depleted_lots,
       coalesce(i.v, 0) AS inbound_received_packs, coalesce(i.n, 0) AS inbound_shipments, coalesce(i.otif, 0) AS inbound_otif,
       coalesce(st.outb, 0) AS outbound_packs, coalesce(sa.v, 0) AS pharmacy_sold_packs,
       coalesce(st.ne, 0) AS near_expiry_packs, round(coalesce(st.nev, 0), 2) AS near_expiry_value_usd,
       coalesce(st.expd, 0) AS expired_packs,
       coalesce(z.zone_readings, 0) AS zone_readings, coalesce(z.zone_breaches, 0) AS zone_breaches,
       round(100.0 * z.zone_breaches / nullif(z.zone_readings, 0), 3) AS zone_breach_pct,
       coalesce(cc.exc, 0) AS excursion_shipments, coalesce(cc.mon, 0) AS monitored_shipments,
       round(coalesce(cc.var, 0), 2) AS value_at_risk_usd
FROM spine sp
LEFT JOIN st ON st.dt = sp.dt AND st.wh_key = sp.wh_key
LEFT JOIN i ON i.dt = sp.dt AND i.wh_key = sp.wh_key
LEFT JOIN sa ON sa.dt = sp.dt AND sa.wh_key = sp.wh_key
LEFT JOIN cc ON cc.dt = sp.dt AND cc.wh_key = sp.wh_key
LEFT JOIN {zone} z ON z.dt = sp.dt AND z.wh_key = sp.wh_key"""

POSITION = f"""
WITH now_st AS (SELECT wh_key, med_id, stock_packs, lots, near_expiry_packs, near_expiry_value_usd, stock_value_usd
                FROM {{stock}} WHERE dt = {{asof}}
), out30 AS (SELECT wh_key, med_id, sum(outbound_packs) / 30.0 AS avg_out FROM {{stock}}
             WHERE dt > {{asof}} - INTERVAL 30 DAY GROUP BY 1, 2
), sales30 AS (SELECT wh_key, med_id, sum(sold_packs) AS sold FROM {{sales}}
               WHERE dt > {{asof}} - INTERVAL 30 DAY GROUP BY 1, 2
), transit AS (SELECT f.wh_key, b.med_id, sum(f.shipped_qty) AS packs
               FROM fact_shipment f JOIN dim_date dd ON dd.date_key = f.dispatch_date_key
               JOIN dim_date ad ON ad.date_key = f.actual_date_key
               JOIN ent_dim_medicine b ON b.med_key = f.med_key
               WHERE dd.full_date <= {{asof}} AND ad.full_date > {{asof}} GROUP BY 1, 2
), cc30 AS (SELECT wh_key, med_id, sum(excursion_shipments) AS exc, sum(value_at_risk_usd) AS var FROM {{coldchain}}
            WHERE dt > {{asof}} - INTERVAL 30 DAY GROUP BY 1, 2
), k AS (SELECT wh_key, med_id FROM now_st UNION SELECT wh_key, med_id FROM out30 WHERE avg_out > 0
         UNION SELECT wh_key, med_id FROM transit
), p AS (
    SELECT w.wh_id, w.wh_name, k.med_id, a.med_name, a.therapeutic_class, a.cold_chain_flag,
           coalesce(n.stock_packs, 0) AS stock_packs, coalesce(n.lots, 0) AS lots,
           round(coalesce(o.avg_out, 0), 1) AS avg_daily_outbound, coalesce(s.sold, 0) AS pharmacy_sold_30d,
           coalesce(t.packs, 0) AS in_transit_packs,
           round(coalesce(n.stock_packs, 0) / nullif(o.avg_out, 0), 1) AS days_of_cover,
           round((coalesce(n.stock_packs, 0) + coalesce(t.packs, 0)) / nullif(o.avg_out, 0), 1) AS days_of_cover_incl_transit,
           coalesce(n.near_expiry_packs, 0) AS near_expiry_packs, round(coalesce(n.near_expiry_value_usd, 0), 2) AS near_expiry_value_usd,
           round(coalesce(n.stock_value_usd, 0), 2) AS stock_value_usd,
           coalesce(c.exc, 0) AS excursion_shipments_30d, round(coalesce(c.var, 0), 2) AS value_at_risk_30d_usd
    FROM k JOIN dim_warehouse w ON w.wh_key = k.wh_key
    JOIN ent_med_attr a ON a.med_id = k.med_id
    LEFT JOIN now_st n ON n.wh_key = k.wh_key AND n.med_id = k.med_id
    LEFT JOIN out30 o ON o.wh_key = k.wh_key AND o.med_id = k.med_id
    LEFT JOIN sales30 s ON s.wh_key = k.wh_key AND s.med_id = k.med_id
    LEFT JOIN transit t ON t.wh_key = k.wh_key AND t.med_id = k.med_id
    LEFT JOIN cc30 c ON c.wh_key = k.wh_key AND c.med_id = k.med_id
    WHERE k.wh_key <> -1
)
SELECT p.*,
       CASE WHEN excursion_shipments_30d > 0 AND value_at_risk_30d_usd > 0 THEN 'Cold-chain hold'
            WHEN avg_daily_outbound > 0 AND coalesce(days_of_cover_incl_transit, 0) < {COVER_STOCKOUT_DAYS} THEN 'Stockout risk'
            WHEN stock_packs > 0 AND near_expiry_packs >= {EXPIRY_SHARE} * stock_packs THEN 'Expiry risk'
            WHEN avg_daily_outbound > 0 AND days_of_cover > {COVER_OVERSTOCK_DAYS} THEN 'Overstock'
            WHEN avg_daily_outbound = 0 AND stock_packs > 0 THEN 'No movement'
            ELSE 'Healthy' END AS risk_status,
       CASE WHEN excursion_shipments_30d > 0 AND value_at_risk_30d_usd > 0 THEN 'Quarantine lots from excursion shipments; QA disposition'
            WHEN avg_daily_outbound > 0 AND coalesce(days_of_cover_incl_transit, 0) < {COVER_STOCKOUT_DAYS} THEN 'Expedite replenishment or transfer from an overstocked DC'
            WHEN stock_packs > 0 AND near_expiry_packs >= {EXPIRY_SHARE} * stock_packs THEN 'FEFO push: promote or transfer before expiry'
            WHEN avg_daily_outbound > 0 AND days_of_cover > {COVER_OVERSTOCK_DAYS} THEN 'Pause replenishment; rebalance to short DCs'
            WHEN avg_daily_outbound = 0 AND stock_packs > 0 THEN 'Review listing; transfer to a DC with demand'
            ELSE 'No action' END AS recommended_action,
       CASE WHEN excursion_shipments_30d > 0 AND value_at_risk_30d_usd > 0 THEN 1
            WHEN avg_daily_outbound > 0 AND coalesce(days_of_cover_incl_transit, 0) < {COVER_STOCKOUT_DAYS} THEN 2
            WHEN stock_packs > 0 AND near_expiry_packs >= {EXPIRY_SHARE} * stock_packs THEN 3
            WHEN avg_daily_outbound > 0 AND days_of_cover > {COVER_OVERSTOCK_DAYS} THEN 4
            WHEN avg_daily_outbound = 0 AND stock_packs > 0 THEN 5 ELSE 9 END AS priority
FROM p"""

# packs sold to patients from lots whose inbound shipment had a temperature excursion
EXCURSION_SALES = """
SELECT b.med_id, coalesce(l.wh_key, -1) AS wh_key, d.full_date AS dt, sum(s.quantity_sold_packs) AS packs
FROM fact_pharmacy_sale s
JOIN {lots} l ON l.warehouse_lot_id = s.warehouse_lot_id
JOIN {excursions} t ON t.shipment_id = l.inbound_shipment_id
JOIN dim_date d ON d.date_key = s.sales_date_key
JOIN ent_dim_medicine b ON b.med_key = s.med_key
GROUP BY ALL"""
LOTS_RAW = f"({LOT_BRIDGE})"
EXC_RAW = "(SELECT shipment_id FROM fact_shipment_traceability WHERE temp_breach_count > 0)"

KPI = f"""
WITH a AS (SELECT as_of FROM ent_asof),
st AS (SELECT dt, sum(stock_packs) AS stock, sum(outbound_packs) AS outb, sum(near_expiry_value_usd) AS nev,
              sum(stock_value_usd) AS sv, sum(expired_packs) AS expd FROM ent_f_stock GROUP BY dt),
nd AS (SELECT * FROM ent_net_day),
w30 AS (SELECT
    sum(supply_released_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS supply_30d,
    sum(supply_released_packs) FILTER (WHERE day <= (SELECT as_of FROM a) - INTERVAL 30 DAY AND day > (SELECT as_of FROM a) - INTERVAL 60 DAY) AS supply_prev_30d,
    sum(inbound_received_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS inbound_30d,
    sum(pharmacy_sold_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS pharmacy_sold_30d,
    sum(hospital_consumed_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS hospital_consumed_30d,
    sum(total_demand_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS demand_30d,
    sum(total_demand_packs) FILTER (WHERE day <= (SELECT as_of FROM a) - INTERVAL 30 DAY AND day > (SELECT as_of FROM a) - INTERVAL 60 DAY) AS demand_prev_30d,
    sum(outbound_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS outbound_30d,
    sum(expired_packs) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS expired_30d,
    sum(excursion_shipments) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS excursion_shipments_30d,
    sum(value_at_risk_usd) FILTER (WHERE day > (SELECT as_of FROM a) - INTERVAL 30 DAY) AS value_at_risk_30d,
    sum(value_at_risk_usd) FILTER (WHERE day <= (SELECT as_of FROM a) - INTERVAL 30 DAY AND day > (SELECT as_of FROM a) - INTERVAL 60 DAY) AS value_at_risk_prev_30d
  FROM nd),
cc AS (SELECT sum(monitored) AS mon, sum(shipments) AS sh, sum(otif_shipments) AS otif FROM ent_f_coldchain
       WHERE dt > (SELECT as_of FROM a) - INTERVAL 30 DAY),
z AS (SELECT 100.0 * sum(zone_breaches) / nullif(sum(zone_readings), 0) AS zb FROM ent_f_zone
      WHERE dt > (SELECT as_of FROM a) - INTERVAL 30 DAY),
pos AS (SELECT count(*) AS total, count(*) FILTER (WHERE risk_status = 'Stockout risk') AS stockout,
               count(*) FILTER (WHERE risk_status = 'Cold-chain hold') AS coldchain,
               count(*) FILTER (WHERE risk_status = 'Expiry risk') AS expiry,
               count(*) FILTER (WHERE risk_status IN ('Overstock', 'No movement')) AS overstock
        FROM ent_position),
xs AS (SELECT sum(packs) AS packs FROM ent_excursion_sales WHERE dt > (SELECT as_of FROM a) - INTERVAL 30 DAY)
SELECT (SELECT as_of FROM a) AS as_of,
       (SELECT stock FROM st WHERE dt = (SELECT as_of FROM a)) AS stock_packs,
       (SELECT stock FROM st WHERE dt = (SELECT as_of FROM a) - INTERVAL 30 DAY) AS stock_prev_30d,
       round((SELECT sv FROM st WHERE dt = (SELECT as_of FROM a)), 2) AS stock_value_usd,
       round((SELECT nev FROM st WHERE dt = (SELECT as_of FROM a)), 2) AS near_expiry_value_usd,
       round((SELECT stock FROM st WHERE dt = (SELECT as_of FROM a)) / nullif(w30.outbound_30d / 30.0, 0), 1) AS days_of_cover,
       w30.supply_30d, w30.supply_prev_30d, w30.inbound_30d, w30.pharmacy_sold_30d, round(w30.hospital_consumed_30d) AS hospital_consumed_30d,
       round(w30.demand_30d) AS demand_30d, round(w30.demand_prev_30d) AS demand_prev_30d, w30.outbound_30d, w30.expired_30d,
       round(w30.supply_30d / nullif(w30.demand_30d, 0), 3) AS supply_to_demand_30d,
       w30.excursion_shipments_30d, round(w30.value_at_risk_30d, 2) AS value_at_risk_30d_usd,
       round(w30.value_at_risk_prev_30d, 2) AS value_at_risk_prev_30d_usd,
       round(100.0 * w30.excursion_shipments_30d / nullif(cc.mon, 0), 2) AS excursion_rate_30d_pct,
       round(100.0 * cc.otif / nullif(cc.sh, 0), 2) AS otif_30d_pct, round(z.zb, 3) AS zone_breach_30d_pct,
       pos.total AS positions_total, pos.stockout AS positions_stockout, pos.coldchain AS positions_coldchain,
       pos.expiry AS positions_expiry, pos.overstock AS positions_overstock,
       coalesce(xs.packs, 0) AS sold_from_excursion_lots_30d
FROM w30, cc, z, pos, xs"""


def _fill(sql, src):
    return sql.format(asof=ASOF, win=WINDOW_DAYS - 1, **src)


AGG_SRC = {k: f"ent_f_{k}" for k in F}                     # optimised: read the per-fact aggregates
RAW_SRC = {k: f"({v})" for k, v in F.items()}              # base: aggregate the raw facts inside the query


def _build(con):
    for name, sql in BRIDGES:
        con.execute(f"CREATE OR REPLACE TABLE {name} AS {sql}")
    for k, sql in F.items():
        con.execute(f"CREATE OR REPLACE TABLE ent_f_{k} AS {sql}")
    con.execute(f"CREATE OR REPLACE TABLE ent_med_month AS {_fill(MED_MONTH, AGG_SRC)}")
    con.execute(f"CREATE OR REPLACE TABLE ent_net_day AS {_fill(NET_DAY, AGG_SRC)}")
    con.execute(f"CREATE OR REPLACE TABLE ent_wh_day AS {_fill(WH_DAY, AGG_SRC)}")
    con.execute(f"CREATE OR REPLACE TABLE ent_position AS {_fill(POSITION, AGG_SRC)}")
    con.execute(f"""CREATE OR REPLACE TABLE ent_excursion_sales AS {EXCURSION_SALES.format(
        lots='ent_lot_bridge', excursions=EXC_RAW)}""")
    con.execute(f"CREATE OR REPLACE TABLE ent_kpi AS {KPI}")


ENT_TABLES = ["ent_dim_medicine", "ent_med_attr", "ent_lot_bridge", "ent_asof", *[f"ent_f_{k}" for k in F],
              "ent_med_month", "ent_net_day", "ent_wh_day", "ent_position", "ent_excursion_sales", "ent_kpi"]
MART_TABLES = {"ent_kpi": "ent_kpi", "ent_net_day": "ent_net_day", "ent_wh_day": "ent_wh_day",
               "ent_med_month": "ent_med_month", "ent_position": "ent_position"}
FACTS = ["fact_pharmacy_sale", "fact_hospital_demand", "fact_manufacturing", "fact_shipment",
         "fact_inventory_snapshot", "fact_sensor_reading", "fact_thermal_exposure_hourly", "fact_shipment_traceability"]


# ------------------------------------------------------------------ pipeline steps
def repair_late_links():
    """Early-arriving facts: telemetry can be loaded by the 2-minute stream before the batch path has
    loaded the shipment's delivery line into fact_shipment. Those readings carry med_key -1 and a
    placeholder vehicle. Once the shipment is known, link them to the conformed dimensions."""
    with connect() as con:
        q = lambda s: con.execute(s).fetchone()[0]
        before = q("SELECT count(*) FROM fact_sensor_reading WHERE shipment_id IS NOT NULL AND med_key = -1")
        con.execute("""
            UPDATE dim_vehicle v SET carrier_id = c.carrier_id, carrier_name = c.carrier_name,
                   transport_mode = sp.transport_mode, dest_wh_id = w.wh_id,
                   vehicle_label = c.carrier_id || '/' || sp.transport_mode || '/' || right(v.shipment_id, 7)
            FROM (SELECT shipment_id, any_value(carrier_key) AS carrier_key, any_value(ship_profile_key) AS sp_key,
                         any_value(wh_key) AS wh_key FROM fact_shipment GROUP BY 1) s
            JOIN dim_carrier c ON c.carrier_key = s.carrier_key
            JOIN dim_shipment_profile sp ON sp.ship_profile_key = s.sp_key
            JOIN dim_warehouse w ON w.wh_key = s.wh_key
            WHERE v.shipment_id = s.shipment_id AND v.carrier_id = 'UNKNOWN'""")
        con.execute("""
            UPDATE fact_sensor_reading f SET med_key = s.med_key
            FROM (SELECT shipment_id, min(med_key) AS med_key FROM fact_shipment WHERE med_key <> -1 GROUP BY 1) s
            WHERE f.med_key = -1 AND f.shipment_id = s.shipment_id""")
        con.execute("""
            UPDATE fact_sensor_reading f SET carrier_key = c.carrier_key
            FROM dim_vehicle v JOIN dim_carrier c ON c.carrier_id = v.carrier_id
            WHERE f.carrier_key = -1 AND f.vehicle_key = v.vehicle_key AND v.carrier_id <> 'UNKNOWN'""")
        con.execute("""
            UPDATE fact_thermal_exposure_hourly h SET med_key = s.med_key, carrier_key = s.carrier_key
            FROM (SELECT device_key, reading_date_key, hour_key, any_value(med_key) AS med_key,
                         any_value(carrier_key) AS carrier_key
                  FROM fact_sensor_reading WHERE shipment_id IS NOT NULL GROUP BY 1, 2, 3) s
            WHERE (h.med_key = -1 OR h.carrier_key = -1) AND h.device_key = s.device_key
              AND h.reading_date_key = s.reading_date_key AND h.hour_key = s.hour_key
              AND (s.med_key <> -1 OR s.carrier_key <> -1)""")
        after = q("SELECT count(*) FROM fact_sensor_reading WHERE shipment_id IS NOT NULL AND med_key = -1")
    return {"unlinked_readings_before": before, "unlinked_readings_after": after, "linked": before - after}


def build_constellation():
    t0 = time.perf_counter()
    with connect() as con:
        _build(con)
        out = {t: con.execute(f"SELECT count(*) FROM {t}").fetchone()[0] for t in ENT_TABLES}
    out["seconds"] = round(time.perf_counter() - t0, 2)
    return out


def validate_constellation():
    """Drill-across must reconcile with the facts (no fan-out, nothing dropped)."""
    with connect() as con:
        q = lambda s: con.execute(s).fetchone()[0]
        asof = q("SELECT as_of FROM ent_asof")
        k = lambda s: con.execute(s, [asof]).fetchone()[0]
        checks = {
            "sales_packs": (q("SELECT sum(pharmacy_sold_packs) FROM ent_med_month"),
                            k("""SELECT sum(f.quantity_sold_packs) FROM fact_pharmacy_sale f JOIN dim_date d
                                 ON d.date_key = f.sales_date_key JOIN ent_dim_medicine b ON b.med_key = f.med_key
                                 WHERE d.full_date <= ? AND b.med_id <> 'UNKNOWN'""")),
            "released_packs": (q("SELECT sum(supply_released_packs) FROM ent_med_month"),
                               k("""SELECT sum(f.released_qty) FROM fact_manufacturing f JOIN dim_date d
                                    ON d.date_key = f.release_date_key JOIN ent_dim_medicine b ON b.med_key = f.med_key
                                    WHERE d.full_date <= ? AND b.med_id <> 'UNKNOWN'""")),
            "stock_now": (q("SELECT stock_packs FROM ent_kpi"),
                          k("""SELECT sum(f.closing_qty) FROM fact_inventory_snapshot f JOIN dim_date d
                               ON d.date_key = f.snapshot_date_key WHERE d.full_date = ?""")),
            "position_stock": (q("SELECT sum(stock_packs) FROM ent_position"),
                               k("""SELECT sum(f.closing_qty) FROM fact_inventory_snapshot f JOIN dim_date d
                                    ON d.date_key = f.snapshot_date_key JOIN ent_dim_medicine b ON b.med_key = f.med_key
                                    WHERE d.full_date = ? AND f.wh_key <> -1 AND b.med_id <> 'UNKNOWN'""")),
        }
        # base (raw facts) and optimised (aggregates) variants of E1 must return the same rows and totals
        tot = ("SELECT count(*), sum(supply_released_packs), sum(inbound_received_packs), sum(stock_eom_packs), "
               "sum(pharmacy_sold_packs), sum(hospital_consumed_packs), sum(excursion_shipments) FROM {}")
        base = con.execute(tot.format(f"({_fill(MED_MONTH, RAW_SRC)})")).fetchone()
        opt = con.execute(tot.format("ent_med_month")).fetchone()
    bad = {n: v for n, v in checks.items() if (v[0] or 0) != (v[1] or 0)}
    out = {n: {"constellation": float(v[0] or 0), "facts": float(v[1] or 0)} for n, v in checks.items()}
    out["as_of"] = str(asof)
    out["e1_base_equals_opt"] = base == opt
    print(out)
    if bad or base != opt:
        raise ValueError(f"constellation does not reconcile: {bad}, base==opt: {base == opt}")
    return out


def publish_enterprise():
    from src.common import ops
    eng = create_engine(os.environ["STAGING_DB_URL"])
    with eng.begin() as c:
        c.execute(text("CREATE SCHEMA IF NOT EXISTS mart"))
    out = {}
    with connect() as con:
        frames = {pg: con.execute(f"SELECT * FROM {dd}").df() for pg, dd in MART_TABLES.items()}
        counts = con.execute(" UNION ALL ".join(
            f"SELECT '{t}' AS table_name, count(*) AS row_count FROM {t}" for t in FACTS)).df()
        asof = con.execute("SELECT as_of FROM ent_asof").fetchone()[0]
    with eng.begin() as c:                   # all mart tables swap in one transaction
        for pg, df in frames.items():
            df.to_sql(pg, c, schema="mart", if_exists="replace", index=False, method="multi", chunksize=2000)
            out[pg] = len(df)
    counts["as_of"] = asof
    counts["published_at"] = pd.Timestamp.now()
    counts.to_sql("ent_refresh_status", eng, schema="mart", if_exists="append", index=False)
    ops.init_ops(eng)                        # refresh the freshness view now that ent_refresh_status exists
    return {**out, "as_of": str(asof)}


# ------------------------------------------------------------------ multi-fact query benchmark
ENT_QUERIES = [
    ("E1_supply_demand_stock_by_med_month", _fill(MED_MONTH, RAW_SRC) + " ORDER BY 1, 3",
     "SELECT * FROM ent_med_month ORDER BY 1, 3"),
    ("E2_warehouse_medicine_position", _fill(POSITION, RAW_SRC) + " ORDER BY priority, wh_id, med_id",
     "SELECT * FROM ent_position ORDER BY priority, wh_id, med_id"),
    ("E3_warehouse_stock_vs_coldchain_daily", _fill(WH_DAY, RAW_SRC) + " ORDER BY 1, 2",
     "SELECT * FROM ent_wh_day ORDER BY 1, 2"),
    ("E4_sales_from_excursion_lots", EXCURSION_SALES.format(lots=LOTS_RAW, excursions=EXC_RAW) + " ORDER BY 1, 2, 3",
     "SELECT * FROM ent_excursion_sales ORDER BY 1, 2, 3"),
]


def run_enterprise_queries(repeats=2):
    from src.query.logger import init_log, run_logged
    init_log()
    con = None
    for _ in range(12):
        try:
            con = duckdb.connect(str(DB_PATH), read_only=True)
            break
        except duckdb.IOException:
            time.sleep(5)
    if con is None:
        raise RuntimeError("DuckDB is locked by another writer")
    ok = failed = 0
    try:
        for name, base, opt in ENT_QUERIES:
            for variant, sql in (("base", base), ("opt", opt)):
                for _ in range(repeats):
                    if run_logged(con, name, variant, sql) is None:
                        failed += 1
                    else:
                        ok += 1
    finally:
        con.close()
    if failed:
        raise RuntimeError(f"{failed} enterprise benchmark queries failed (see ops.query_log)")
    return {"succeeded": ok, "failed": failed}
