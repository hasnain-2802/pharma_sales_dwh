"""Phase 4 operations / observability layer (Postgres schema `ops`).

Tables
  ops.pipeline_task_log   one row per task attempt of the master DAG (success / failure / retry), with the
                          task SLA and whether it was breached        <- Airflow task callbacks
  ops.pipeline_run_log    one row per master DAG run: duration vs run SLA, failed / retried tasks,
                          data freshness lag after the run            <- record_run task
  ops.sla_miss_log        Airflow SLA misses                          <- sla_miss_callback
  ops.sim_heartbeat       one row per simulator thread (status, sim clock, throughput, last error)
  ops.sim_event_log       simulator files written and scenario events
Views
  ops.v_mart_freshness    last publish of every mart vs the newest staged data it depends on
  ops.v_component_health  OK / WARN / DOWN per pipeline component (drives the DE dashboard)
"""
import os
from datetime import datetime

from sqlalchemy import create_engine, text

DDL = [
    "CREATE SCHEMA IF NOT EXISTS ops",
    """CREATE TABLE IF NOT EXISTS ops.pipeline_task_log (
        log_id BIGSERIAL PRIMARY KEY, logged_at TIMESTAMP DEFAULT now(), dag_id TEXT, task_id TEXT,
        run_id TEXT, try_number INT, state TEXT, start_ts TIMESTAMP, end_ts TIMESTAMP,
        duration_sec NUMERIC(12,2), sla_sec NUMERIC(12,2), sla_breached BOOLEAN, error_msg TEXT)""",
    """CREATE TABLE IF NOT EXISTS ops.pipeline_run_log (
        dag_id TEXT, run_id TEXT, start_ts TIMESTAMP, end_ts TIMESTAMP, duration_sec NUMERIC(12,2),
        state TEXT, sla_sec NUMERIC(12,2), sla_met BOOLEAN, tasks_total INT, tasks_failed INT,
        tasks_skipped INT, tasks_retried INT, freshness_lag_min NUMERIC(12,2), notes TEXT,
        logged_at TIMESTAMP DEFAULT now(), PRIMARY KEY (dag_id, run_id))""",
    """CREATE TABLE IF NOT EXISTS ops.sla_miss_log (
        log_id BIGSERIAL PRIMARY KEY, logged_at TIMESTAMP DEFAULT now(), dag_id TEXT, task_id TEXT,
        execution_date TIMESTAMP, sla_sec NUMERIC(12,2), blocking_tasks TEXT)""",
    """CREATE TABLE IF NOT EXISTS ops.sim_heartbeat (
        stream TEXT PRIMARY KEY, status TEXT, sim_clock TIMESTAMP, sim_progress TIMESTAMP,
        last_beat TIMESTAMP, events_total BIGINT, rows_total BIGINT, files_total BIGINT, errors INT,
        last_error TEXT, speed_x NUMERIC(10,1), updated_at TIMESTAMP DEFAULT now())""",
    """CREATE TABLE IF NOT EXISTS ops.sim_event_log (
        event_id BIGSERIAL PRIMARY KEY, logged_at TIMESTAMP DEFAULT now(), stream TEXT, kind TEXT,
        rows_n INT, detail TEXT, sim_ts TIMESTAMP)""",
    "CREATE INDEX IF NOT EXISTS ix_sim_event_log_at ON ops.sim_event_log (logged_at)",
    "CREATE INDEX IF NOT EXISTS ix_task_log_at ON ops.pipeline_task_log (logged_at)",
]

# mart -> (status tables, staging sources it is built from)
MARTS = {
    "P1 Sales & Demand (SDI)": (["mart.p1_refresh_status"],
                                ["01_master_data", "05_pharmacy_sales_data", "06_hospital_demand_data"]),
    "P2 Inventory & Expiry (IER)": (["mart.refresh_status"],
                                    ["02_manufacturing_data", "03_manufacturer_delivery_data", "04_warehouse_data"]),
    "P3 Traceability & Cold Chain": (["mart.p3_refresh_status", "mart.p3_live_status"],
                                     ["03_manufacturer_delivery_data", "07_iot_streaming_data"]),
    "P4 Enterprise Constellation": (["mart.ent_refresh_status"],
                                    ["01_master_data", "02_manufacturing_data", "03_manufacturer_delivery_data",
                                     "04_warehouse_data", "05_pharmacy_sales_data", "06_hospital_demand_data",
                                     "07_iot_streaming_data"]),
}


def engine():
    return create_engine(os.environ["STAGING_DB_URL"], pool_pre_ping=True)


def _exists(c, qualified):
    return c.execute(text("SELECT to_regclass(:t) IS NOT NULL"), {"t": qualified}).scalar()


def staged_watermark(c, sources):
    """Newest successful staging load (file or micro-batch) for the given sources."""
    return c.execute(text("""SELECT max(end_ts) FROM ops.batch_ingestion_log
                             WHERE status = 'SUCCESS' AND rows_loaded > 0 AND source_name = ANY(:s)"""),
                     {"s": list(sources)}).scalar()


def mart_published(c, mart):
    tabs = [t for t in MARTS[mart][0] if _exists(c, t)]
    if not tabs:
        return None
    sql = " UNION ALL ".join(f"SELECT max(published_at) AS p FROM {t}" for t in tabs)
    return c.execute(text(f"SELECT max(p) FROM ({sql}) x")).scalar()


def _freshness_view(c):
    parts = []
    for mart, (tabs, sources) in MARTS.items():
        tabs = [t for t in tabs if _exists(c, t)]
        pub = ("(SELECT max(p) FROM (" + " UNION ALL ".join(f"SELECT max(published_at) AS p FROM {t}" for t in tabs)
               + ") x)") if tabs else "NULL::timestamp"
        src = ", ".join(f"'{s}'" for s in sources)
        parts.append(f"""
            SELECT '{mart}'::text AS mart, {pub} AS last_published,
                   (SELECT max(end_ts) FROM ops.batch_ingestion_log
                    WHERE status = 'SUCCESS' AND rows_loaded > 0 AND source_name IN ({src})) AS newest_staged""")
    c.execute(text("CREATE OR REPLACE VIEW ops.v_mart_freshness AS SELECT mart, last_published, newest_staged, "
                   "round(extract(epoch FROM now() - last_published)::numeric / 60, 1) AS age_min, "
                   "round(greatest(extract(epoch FROM newest_staged - last_published), 0)::numeric / 60, 1) AS behind_min "
                   "FROM (" + " UNION ALL ".join(parts) + ") m"))


HEALTH_VIEW = """
CREATE OR REPLACE VIEW ops.v_component_health AS
WITH sim AS (
    SELECT 1 AS ord, 'Generator' AS layer, 'Simulator · ' || stream AS component,
           CASE WHEN status = 'STOPPED' THEN 'STOPPED'
                WHEN last_beat < now() - interval '2 minutes' THEN 'DOWN'
                WHEN last_error IS NOT NULL AND updated_at > now() - interval '5 minutes' AND errors > 0 THEN 'WARN'
                ELSE 'OK' END AS status,
           last_beat AS last_activity,
           coalesce(rows_total, 0)::text || ' rows · ' || coalesce(files_total, 0) || ' files' ||
             CASE WHEN errors > 0 THEN ' · ' || errors || ' errors' ELSE '' END AS detail
    FROM ops.sim_heartbeat WHERE stream NOT IN ('lost_sales', 'hospital_demand', 'clock')
), batch AS (
    SELECT 2, 'Ingestion', 'Batch file ingestion (dag_02)',
           CASE WHEN count(*) FILTER (WHERE status = 'FAILED' AND end_ts > now() - interval '1 hour') > 0 THEN 'WARN'
                WHEN max(end_ts) IS NULL THEN 'IDLE' ELSE 'OK' END,
           max(end_ts),
           count(*) FILTER (WHERE end_ts > now() - interval '1 hour')::text || ' files / 1h · ' ||
           coalesce(sum(rows_loaded) FILTER (WHERE end_ts > now() - interval '1 hour'), 0) || ' rows · ' ||
           count(*) FILTER (WHERE status = 'FAILED' AND end_ts > now() - interval '1 hour') || ' failed'
    FROM ops.batch_ingestion_log WHERE file_name <> 'api_stream'
), stream AS (
    SELECT 3, 'Ingestion', 'IoT stream micro-batch (dag_10)',
           CASE WHEN max(processed_at) IS NULL THEN 'IDLE'
                WHEN coalesce(sum(rows_rejected) FILTER (WHERE processed_at > now() - interval '1 hour'), 0)
                     > 0.02 * greatest(sum(rows_read) FILTER (WHERE processed_at > now() - interval '1 hour'), 1) THEN 'WARN'
                ELSE 'OK' END,
           max(processed_at),
           coalesce(sum(rows_loaded) FILTER (WHERE processed_at > now() - interval '1 hour'), 0)::text || ' rows / 1h · ' ||
           coalesce(sum(rows_rejected) FILTER (WHERE processed_at > now() - interval '1 hour'), 0) || ' rejected · ' ||
           coalesce(sum(alerts_raised) FILTER (WHERE processed_at > now() - interval '1 hour'), 0) || ' alerts'
    FROM ops.iot_validation_log
), feed AS (
    SELECT 4, 'Ingestion', 'IoT feed backlog',
           CASE WHEN coalesce(sum(rows_total - rows_sent), 0) > 20000 THEN 'WARN' ELSE 'OK' END,
           max(updated_at), coalesce(sum(rows_total - rows_sent), 0)::text || ' readings waiting'
    FROM ops.iot_stream_state WHERE status <> 'DONE'
), marts AS (
    SELECT 5, 'Warehouse', mart,
           CASE WHEN last_published IS NULL THEN 'DOWN'
                WHEN behind_min > 30 THEN 'DOWN' WHEN behind_min > 15 THEN 'WARN' ELSE 'OK' END,
           last_published,
           'published ' || coalesce(age_min::text, '?') || ' min ago · ' || coalesce(behind_min::text, '?') || ' min behind staging'
    FROM ops.v_mart_freshness
), master AS (
    SELECT 6, 'Orchestration', 'Master DAG (dag_11)',
           CASE WHEN r.state IS NULL THEN 'IDLE' WHEN r.state <> 'success' THEN 'DOWN'
                WHEN NOT r.sla_met THEN 'WARN' ELSE 'OK' END,
           r.end_ts,
           coalesce(r.state, 'no run yet') || ' · ' || coalesce(round(r.duration_sec)::text, '?') || ' s (SLA ' ||
           coalesce(round(r.sla_sec)::text, '?') || ' s) · ' || coalesce(r.tasks_retried, 0) || ' retries'
    FROM (SELECT 1) one LEFT JOIN LATERAL (
        SELECT * FROM ops.pipeline_run_log WHERE dag_id = 'dag_11_enterprise_master' ORDER BY end_ts DESC NULLS LAST LIMIT 1) r ON TRUE
), alerts AS (
    SELECT 7, 'Data quality', 'Cold-chain alerts (24h)',
           CASE WHEN count(*) FILTER (WHERE severity = 'Critical') > 0 THEN 'WARN' ELSE 'OK' END,
           max(raised_at),
           count(*)::text || ' alerts · ' || count(*) FILTER (WHERE severity = 'Critical') || ' critical'
    FROM ops.iot_alerts WHERE raised_at > now() - interval '24 hours'
)
SELECT * FROM sim UNION ALL SELECT * FROM batch UNION ALL SELECT * FROM stream UNION ALL SELECT * FROM feed
UNION ALL SELECT * FROM marts UNION ALL SELECT * FROM master UNION ALL SELECT * FROM alerts
"""


def init_ops(eng=None):
    eng = eng or engine()
    with eng.begin() as c:
        for stmt in DDL:
            c.execute(text(stmt))
        # tables the health view reads, created by earlier phases on first use
        c.execute(text("""CREATE TABLE IF NOT EXISTS ops.batch_ingestion_log (
            log_id BIGSERIAL PRIMARY KEY, batch_id TEXT, source_name TEXT, file_name TEXT, start_ts TIMESTAMP,
            end_ts TIMESTAMP, duration_sec NUMERIC(10,2), rows_read BIGINT, rows_loaded BIGINT,
            rows_rejected BIGINT, status TEXT, error_msg TEXT)"""))
    from src.ingestion import iot_microbatch
    iot_microbatch.init_ops()
    with eng.begin() as c:
        _freshness_view(c)
        c.execute(text(HEALTH_VIEW))
    return "ops ready"


# ------------------------------------------------------------------ simulator telemetry
def sim_event(eng, stream, kind, rows, detail, sim_ts=None):
    try:
        with eng.begin() as c:
            c.execute(text("INSERT INTO ops.sim_event_log (stream, kind, rows_n, detail, sim_ts) "
                           "VALUES (:s, :k, :r, :d, :t)"),
                      {"s": stream, "k": kind, "r": int(rows or 0), "d": str(detail)[:500], "t": sim_ts})
    except Exception as exc:                       # telemetry must never stop the simulator
        print(f"sim_event failed: {exc}")


def sim_heartbeat(eng, world, clock, stopping=False):
    now = clock.now()
    rows = []
    for stream, s in list(world.stats.items()):
        th = getattr(world, "threads", {}).get(stream)
        status = "STOPPED" if stopping else ("RUNNING" if th is None or th.is_alive() else "DOWN")
        rows.append({"s": stream, "st": status, "clk": now, "pr": world.progress.get(stream), "lb": s["last_beat"],
                     "ev": s["events"], "rw": s["rows"], "fl": s["files"], "er": s["errors"],
                     "le": s["last_error"], "sp": round(clock.speed, 1)})
    rows.append({"s": "clock", "st": "STOPPED" if stopping else "RUNNING", "clk": now, "pr": now,
                 "lb": datetime.now(), "ev": world.lost_sales, "rw": len(world.lots), "fl": len(world.in_transit),
                 "er": 0, "le": None, "sp": round(clock.speed, 1)})
    with eng.begin() as c:
        c.execute(text("""
            INSERT INTO ops.sim_heartbeat (stream, status, sim_clock, sim_progress, last_beat, events_total, rows_total,
                                           files_total, errors, last_error, speed_x, updated_at)
            VALUES (:s, :st, :clk, :pr, :lb, :ev, :rw, :fl, :er, :le, :sp, now())
            ON CONFLICT (stream) DO UPDATE SET status = EXCLUDED.status, sim_clock = EXCLUDED.sim_clock,
                sim_progress = EXCLUDED.sim_progress, last_beat = EXCLUDED.last_beat,
                events_total = EXCLUDED.events_total, rows_total = EXCLUDED.rows_total,
                files_total = EXCLUDED.files_total, errors = EXCLUDED.errors, last_error = EXCLUDED.last_error,
                speed_x = EXCLUDED.speed_x, updated_at = now()"""), rows)


# ------------------------------------------------------------------ Airflow callbacks (SLA, retries)
TASK_BUDGET_SEC = float(os.environ.get("ENT_TASK_BUDGET_SEC", "120"))   # per-task duration SLA (sensors excluded)


def _log_task(context, state):
    try:
        from airflow.sensors.base import BaseSensorOperator
        ti = context["task_instance"]
        task = context.get("task") or getattr(ti, "task", None)
        sla_s = None if isinstance(task, BaseSensorOperator) or ti.task_id == "record_run_sla" else TASK_BUDGET_SEC
        start = ti.start_date
        end = ti.end_date or datetime.now(tz=start.tzinfo if start else None)
        dur = ti.duration if ti.duration is not None else ((end - start).total_seconds() if start else None)
        exc = context.get("exception")
        with engine().begin() as c:
            c.execute(text("""
                INSERT INTO ops.pipeline_task_log (dag_id, task_id, run_id, try_number, state, start_ts, end_ts,
                                                   duration_sec, sla_sec, sla_breached, error_msg)
                VALUES (:d, :t, :r, :n, :s, :st, :et, :du, :sla, :br, :e)"""),
                {"d": ti.dag_id, "t": ti.task_id, "r": ti.run_id, "n": ti.try_number, "s": state,
                 "st": start.replace(tzinfo=None) if start else None, "et": end.replace(tzinfo=None) if end else None,
                 "du": round(dur, 2) if dur is not None else None, "sla": sla_s,
                 "br": bool(sla_s and dur and dur > sla_s), "e": str(exc)[:500] if exc else None})
    except Exception as e:                                  # never let monitoring fail the task
        print(f"ops task log failed: {e}")


def on_task_success(context):
    _log_task(context, "success")


def on_task_failure(context):
    _log_task(context, "failed")


def on_task_retry(context):
    _log_task(context, "up_for_retry")


def on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    try:
        with engine().begin() as c:
            for s in slas:
                task = dag.get_task(s.task_id) if dag.has_task(s.task_id) else None
                c.execute(text("INSERT INTO ops.sla_miss_log (dag_id, task_id, execution_date, sla_sec, blocking_tasks) "
                               "VALUES (:d, :t, :e, :s, :b)"),
                          {"d": s.dag_id, "t": s.task_id, "e": s.execution_date.replace(tzinfo=None),
                           "s": task.sla.total_seconds() if task is not None and task.sla else None,
                           "b": str(blocking_task_list)[:500]})
    except Exception as e:
        print(f"sla miss log failed: {e}")


def record_run(dag_run, sla_sec, notes=""):
    """End-of-run summary: duration vs the run SLA, failures, retries and enterprise freshness."""
    tis = dag_run.get_task_instances()
    me = "record_run_sla"
    others = [t for t in tis if t.task_id != me]
    failed = [t for t in others if t.state in ("failed", "upstream_failed")]
    skipped = [t for t in others if t.state == "skipped"]
    retried = [t for t in others if (t.try_number or 1) > 1]
    start = dag_run.start_date
    end = datetime.now(tz=start.tzinfo)
    dur = (end - start).total_seconds()
    state = "failed" if failed else "success"
    eng = engine()
    with eng.begin() as c:
        lag = c.execute(text("SELECT behind_min FROM ops.v_mart_freshness WHERE mart = 'P4 Enterprise Constellation'")).scalar()
        c.execute(text("""
            INSERT INTO ops.pipeline_run_log (dag_id, run_id, start_ts, end_ts, duration_sec, state, sla_sec, sla_met,
                tasks_total, tasks_failed, tasks_skipped, tasks_retried, freshness_lag_min, notes)
            VALUES (:d, :r, :s, :e, :du, :st, :sla, :met, :tt, :tf, :ts, :tr, :lag, :n)
            ON CONFLICT (dag_id, run_id) DO UPDATE SET end_ts = EXCLUDED.end_ts, duration_sec = EXCLUDED.duration_sec,
                state = EXCLUDED.state, sla_met = EXCLUDED.sla_met, tasks_failed = EXCLUDED.tasks_failed,
                tasks_skipped = EXCLUDED.tasks_skipped, tasks_retried = EXCLUDED.tasks_retried,
                freshness_lag_min = EXCLUDED.freshness_lag_min, notes = EXCLUDED.notes"""),
            {"d": dag_run.dag_id, "r": dag_run.run_id, "s": start.replace(tzinfo=None), "e": end.replace(tzinfo=None),
             "du": round(dur, 2), "st": state, "sla": sla_sec, "met": dur <= sla_sec and not failed,
             "tt": len(others), "tf": len(failed), "ts": len(skipped), "tr": len(retried), "lag": lag, "n": notes[:500]})
    if failed:
        raise RuntimeError(f"{len(failed)} task(s) failed: {[t.task_id for t in failed]}")
    return {"duration_sec": round(dur, 1), "sla_sec": sla_sec, "sla_met": dur <= sla_sec,
            "skipped": len(skipped), "retried": len(retried), "freshness_lag_min": lag}
