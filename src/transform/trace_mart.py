"""Phase 3 serving layer: pre-aggregated DuckDB tables, published to Postgres schema `mart`
(p3_* tables) for the Grafana BI dashboards, plus the base-vs-optimised benchmark queries."""
import os

import duckdb
import pandas as pd
from sqlalchemy import create_engine, text

from src.transform.dwh import DB_PATH
from src.transform.trace import connect

MONTH_START = "CAST(d.year_month || '-01' AS DATE)"

ZONE_MONTH_SEL = f"""
SELECT {MONTH_START} AS month_start, d.year_month, z.zone_id, z.wh_id, z.zone_type,
       count(*) AS readings, sum(f.breach_temp) AS temp_breaches,
       sum(f.breach_humidity) AS humidity_breaches, sum(f.door_open) AS door_open_readings,
       round(100.0 * sum(f.breach_temp) / count(*), 3) AS breach_pct,
       round(avg(f.temperature_c), 2) AS avg_temp_c, round(max(f.temperature_c), 2) AS max_temp_c,
       round(min(f.temperature_c), 2) AS min_temp_c, round(avg(f.humidity_pct), 1) AS avg_humidity_pct,
       round(sum(CASE WHEN f.breach_temp = 1 THEN f.interval_min ELSE 0 END) / 60.0, 1) AS excursion_hours,
       round(max(f.temp_excursion_c), 2) AS max_excursion_c
FROM fact_sensor_reading f
JOIN dim_zone z ON z.zone_key = f.zone_key
JOIN dim_date d ON d.date_key = f.reading_date_key
WHERE f.zone_key <> -1
GROUP BY ALL"""

ZONE_HOUR_SEL = """
SELECT z.zone_id, z.wh_id, z.zone_type, f.hour_key AS hour_of_day,
       sum(f.reading_count) AS readings, sum(f.temp_breach_count) AS temp_breaches,
       round(100.0 * sum(f.temp_breach_count) / sum(f.reading_count), 3) AS breach_pct,
       round(avg(f.avg_temp_c), 2) AS avg_temp_c, round(max(f.max_temp_c), 2) AS max_temp_c,
       round(sum(f.excursion_minutes) / 60.0, 1) AS excursion_hours
FROM fact_thermal_exposure_hourly f
JOIN dim_zone z ON z.zone_key = f.zone_key
WHERE f.zone_key <> -1
GROUP BY ALL"""

VEHICLE_MONTH_SEL = f"""
SELECT {MONTH_START} AS month_start, d.year_month, v.carrier_name, v.transport_mode,
       v.carrier_name || ' / ' || v.transport_mode AS vehicle_group,
       count(*) AS readings, count(DISTINCT f.shipment_id) AS shipments_monitored,
       count(DISTINCT CASE WHEN f.breach_temp + f.breach_humidity > 0 THEN f.shipment_id END) AS shipments_with_excursion,
       count(DISTINCT CASE WHEN f.breach_shock > 0 THEN f.shipment_id END) AS shipments_with_shock,
       sum(f.breach_temp) AS temp_breaches, sum(f.breach_humidity) AS humidity_breaches,
       sum(f.breach_shock) AS shock_events,
       sum(CASE WHEN f.breach_temp + f.breach_humidity + f.breach_shock > 0 THEN 1 ELSE 0 END) AS event_readings,
       round(100.0 * sum(f.breach_temp) / count(*), 3) AS breach_pct,
       round(100.0 * sum(CASE WHEN f.breach_temp + f.breach_humidity + f.breach_shock > 0 THEN 1 ELSE 0 END) / count(*), 3) AS event_pct,
       round(avg(f.temperature_c), 2) AS avg_temp_c, round(max(f.temp_excursion_c), 2) AS max_excursion_c,
       round(min(f.margin_c), 2) AS min_margin_c, round(avg(f.margin_c), 2) AS avg_margin_c,
       round(sum(CASE WHEN f.breach_temp = 1 THEN f.interval_min ELSE 0 END) / 60.0, 1) AS excursion_hours
FROM fact_sensor_reading f
JOIN dim_vehicle v ON v.vehicle_key = f.vehicle_key
JOIN dim_date d ON d.date_key = f.reading_date_key
WHERE f.vehicle_key <> -1
GROUP BY ALL"""

EXCURSION_SEL = """
SELECT t.shipment_id, dd.full_date AS dispatch_date, c.carrier_name, v.transport_mode,
       w.wh_name, m.med_name AS medicine, t.production_batch_id, t.reading_count,
       t.temp_breach_count, t.humidity_breach_count, t.shock_event_count,
       round(t.max_excursion_c, 2) AS max_excursion_c, round(t.max_shock_g, 2) AS max_shock_g,
       round(t.excursion_minutes / 60.0, 1) AS excursion_hours, t.cold_chain_status,
       t.otif, t.value_at_risk_usd
FROM fact_shipment_traceability t
JOIN dim_carrier c ON c.carrier_key = t.carrier_key
JOIN dim_vehicle v ON v.vehicle_key = t.vehicle_key
JOIN dim_warehouse w ON w.wh_key = t.wh_key
JOIN dim_date dd ON dd.date_key = t.dispatch_date_key
LEFT JOIN dim_medicine m ON m.med_key = t.med_key
WHERE t.temp_breach_count > 0 OR t.shock_event_count > 0
QUALIFY row_number() OVER (ORDER BY t.max_excursion_c DESC, t.shock_event_count DESC,
                                    t.shipment_id) <= 300"""

CARRIER_MONTH_SEL = f"""
SELECT CAST(d.year_month || '-01' AS DATE) AS month_start, d.year_month, c.carrier_name, v.transport_mode,
       count(*) AS shipments, sum(t.shipped_qty) AS shipped_qty, sum(t.received_qty) AS received_qty,
       sum(t.otif) AS otif_shipments, sum(t.on_time) AS on_time_shipments, sum(t.in_full) AS in_full_shipments,
       round(100.0 * avg(t.otif), 2) AS otif_pct, round(100.0 * avg(t.on_time), 2) AS on_time_pct,
       round(100.0 * avg(t.in_full), 2) AS in_full_pct,
       round(sum(t.freight_cost_usd), 2) AS freight_cost_usd, sum(t.distance_miles) AS distance_miles,
       sum(CASE WHEN t.otif = 1 THEN t.received_qty END) AS otif_received_qty,
       round(sum(t.freight_cost_usd) / nullif(sum(t.shipped_qty), 0), 4) AS freight_per_pack,
       round(sum(t.freight_cost_usd) / nullif(sum(t.distance_miles), 0), 4) AS freight_per_mile,
       round(sum(t.freight_cost_usd) / nullif(sum(CASE WHEN t.otif = 1 THEN t.received_qty END), 0), 4) AS freight_per_otif_pack,
       round(avg(t.transit_hours), 1) AS avg_transit_hours,
       sum(CASE WHEN t.cold_chain_status <> 'Unmonitored' THEN 1 ELSE 0 END) AS monitored_shipments,
       sum(CASE WHEN t.temp_breach_count > 0 THEN 1 ELSE 0 END) AS excursion_shipments,
       sum(CASE WHEN t.otif = 1 AND t.temp_breach_count = 0 THEN 1 ELSE 0 END) AS perfect_orders,
       round(100.0 * sum(CASE WHEN t.otif = 1 AND t.temp_breach_count = 0 THEN 1 ELSE 0 END) / count(*), 2) AS perfect_order_pct,
       round(sum(t.value_at_risk_usd), 2) AS value_at_risk_usd
FROM fact_shipment_traceability t
JOIN dim_carrier c ON c.carrier_key = t.carrier_key
JOIN dim_vehicle v ON v.vehicle_key = t.vehicle_key
JOIN dim_date d ON d.date_key = t.dispatch_date_key
GROUP BY ALL"""

BATCH_TRACE_SEL = """
SELECT t.production_batch_id, t.manufacturing_order_id, p.plant_id, m.med_name AS medicine,
       t.shipment_id, c.carrier_name, v.transport_mode, w.wh_name,
       dd.full_date AS dispatch_date, ad.full_date AS delivery_date, t.lots_received,
       t.reading_count, t.temp_breach_count, t.shock_event_count,
       round(t.max_excursion_c, 2) AS max_excursion_c, t.cold_chain_status, t.otif
FROM fact_shipment_traceability t
JOIN dim_carrier c ON c.carrier_key = t.carrier_key
JOIN dim_vehicle v ON v.vehicle_key = t.vehicle_key
JOIN dim_warehouse w ON w.wh_key = t.wh_key
JOIN dim_date dd ON dd.date_key = t.dispatch_date_key
LEFT JOIN dim_date ad ON ad.date_key = t.actual_date_key
LEFT JOIN dim_medicine m ON m.med_key = t.med_key
LEFT JOIN (SELECT manufacturing_order_id, any_value(plant_key) AS plant_key
           FROM fact_manufacturing GROUP BY 1) fm ON fm.manufacturing_order_id = t.manufacturing_order_id
LEFT JOIN dim_plant p ON p.plant_key = fm.plant_key"""

AGGS = [
    ("agg_zone_month", ZONE_MONTH_SEL),
    ("agg_zone_hour", ZONE_HOUR_SEL),
    ("agg_vehicle_month", VEHICLE_MONTH_SEL),
    ("agg_excursions", EXCURSION_SEL),
    ("agg_carrier_month", CARRIER_MONTH_SEL),
    ("agg_batch_trace", BATCH_TRACE_SEL),
]
MART_TABLES = {
    "p3_zone_month": "agg_zone_month", "p3_zone_hour": "agg_zone_hour",
    "p3_vehicle_month": "agg_vehicle_month", "p3_excursions": "agg_excursions",
    "p3_carrier_month": "agg_carrier_month", "p3_batch_trace": "agg_batch_trace",
}

# (name, base SQL on facts, optimised SQL on the aggregates)
P3_QUERIES = [
    ("Q9_zone_breach_by_warehouse",
     """SELECT z.wh_id, z.zone_type, round(100.0 * sum(f.breach_temp) / count(*), 3)
        FROM fact_sensor_reading f JOIN dim_zone z ON z.zone_key = f.zone_key
        WHERE f.zone_key <> -1 GROUP BY 1, 2 ORDER BY 3 DESC""",
     """SELECT wh_id, zone_type, round(100.0 * sum(temp_breaches) / sum(readings), 3)
        FROM agg_zone_month GROUP BY 1, 2 ORDER BY 3 DESC"""),
    ("Q10_hourly_exposure_profile",
     """SELECT f.hour_key, z.zone_type, round(sum(f.excursion_minutes) / 60.0, 1)
        FROM fact_thermal_exposure_hourly f JOIN dim_zone z ON z.zone_key = f.zone_key
        WHERE f.zone_key <> -1 GROUP BY 1, 2 ORDER BY 1, 2""",
     """SELECT hour_of_day, zone_type, round(sum(excursion_hours), 1)
        FROM agg_zone_hour GROUP BY 1, 2 ORDER BY 1, 2"""),
    ("Q11_vehicle_events_by_carrier",
     """SELECT v.carrier_name, v.transport_mode,
               round(100.0 * sum(f.breach_temp + f.breach_humidity + f.breach_shock) / count(*), 3)
        FROM fact_sensor_reading f JOIN dim_vehicle v ON v.vehicle_key = f.vehicle_key
        WHERE f.vehicle_key <> -1 GROUP BY 1, 2 ORDER BY 3 DESC""",
     """SELECT carrier_name, transport_mode,
               round(100.0 * sum(event_readings) / sum(readings), 3)
        FROM agg_vehicle_month GROUP BY 1, 2 ORDER BY 3 DESC"""),
    ("Q12_carrier_otif_freight_monitoring",
     """SELECT c.carrier_name, round(100.0 * avg(t.otif), 2),
               round(sum(t.freight_cost_usd) / nullif(sum(t.shipped_qty), 0), 4),
               sum(CASE WHEN t.temp_breach_count > 0 THEN 1 ELSE 0 END)
        FROM fact_shipment_traceability t JOIN dim_carrier c ON c.carrier_key = t.carrier_key
        GROUP BY 1 ORDER BY 2 DESC""",
     """SELECT carrier_name, round(100.0 * sum(otif_shipments) / sum(shipments), 2),
               round(sum(freight_cost_usd) / nullif(sum(shipped_qty), 0), 4), sum(excursion_shipments)
        FROM agg_carrier_month GROUP BY 1 ORDER BY 2 DESC"""),
    ("Q13_batch_trace_with_excursion",
     """SELECT t.production_batch_id, t.shipment_id, t.cold_chain_status, t.lots_received
        FROM fact_shipment_traceability t
        JOIN fact_manufacturing m ON m.manufacturing_order_id = t.manufacturing_order_id
        WHERE t.temp_breach_count > 0 ORDER BY 1, 2""",
     """SELECT production_batch_id, shipment_id, cold_chain_status, lots_received
        FROM agg_batch_trace WHERE temp_breach_count > 0 ORDER BY 1, 2"""),
]


def build_trace_aggregates():
    with connect() as con:
        for name, sel in AGGS:
            con.execute(f"CREATE OR REPLACE TABLE {name} AS {sel}")
        return {n: con.execute(f"SELECT count(*) FROM {n}").fetchone()[0] for n, _ in AGGS}


def publish_trace_mart(append_status=True):
    """Publish p3_* tables to Postgres. `append_status=False` is used by the micro-batch DAG so
    live updates change the dashboards without counting as a new demo refresh."""
    eng = create_engine(os.environ["STAGING_DB_URL"])
    if eng.dialect.name == "postgresql":
        with eng.begin() as c:
            c.execute(text("CREATE SCHEMA IF NOT EXISTS mart"))
    out = {}
    with connect() as con:
        for pg, dd in MART_TABLES.items():
            df = con.execute(f"SELECT * FROM {dd}").df()
            df.to_sql(pg, eng, schema="mart", if_exists="replace", index=False)
            out[pg] = len(df)
        st = con.execute("""
            SELECT 'fact_sensor_reading' AS table_name, count(*) AS row_count,
                   max(loaded_at) AS last_loaded, max(reading_date_key) AS max_date_key
            FROM fact_sensor_reading
            UNION ALL
            SELECT 'fact_thermal_exposure_hourly', count(*), max(loaded_at), max(reading_date_key)
            FROM fact_thermal_exposure_hourly
            UNION ALL
            SELECT 'fact_shipment_traceability', count(*), max(refreshed_at), max(dispatch_date_key)
            FROM fact_shipment_traceability""").df()
    st["published_at"] = pd.Timestamp.now()
    if append_status:
        st.to_sql("p3_refresh_status", eng, schema="mart", if_exists="append", index=False)
    else:
        # Rewrite rows in place: ops.v_mart_freshness / v_component_health depend on this table, so it
        # must never be dropped (to_sql if_exists="replace" would DROP it and fail).
        from sqlalchemy import inspect
        if inspect(eng).has_table("p3_live_status", schema="mart"):
            with eng.begin() as c:
                c.execute(text("DELETE FROM mart.p3_live_status"))
                st.to_sql("p3_live_status", c, schema="mart", if_exists="append", index=False)
        else:
            st.to_sql("p3_live_status", eng, schema="mart", if_exists="append", index=False)
    return out


def refresh_live():
    """Micro-batch path: rebuild aggregates and republish without logging a refresh."""
    a = build_trace_aggregates()
    return {"aggregates": a, "published": publish_trace_mart(append_status=False)}


def run_trace_queries(repeats=3):
    from src.query.logger import init_log, run_logged
    init_log()
    con = duckdb.connect(str(DB_PATH), read_only=True)
    ok = failed = 0
    try:
        for name, base, opt in P3_QUERIES:
            for variant, sql in (("base", base), ("opt", opt)):
                for _ in range(repeats):
                    if run_logged(con, name, variant, sql) is None:
                        failed += 1
                    else:
                        ok += 1
    finally:
        con.close()
    return {"succeeded": ok, "failed": failed}
