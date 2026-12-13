"""Phase 4 master workflow: one orchestrated DAG for the whole Enterprise Fact Constellation.

        capture_watermark ─┬─ wait_batch_ingestion_idle ─┐
                           └─ wait_stream_idle ───────────┤
                                                          ├─ [sdi_mart]   P1 Sales & Demand        ─┐
                                                          ├─ [ier_mart]   P2 Inventory & Expiry ─┐  │
                                                          │                                      ▼  │
                                                          │          sense_p2_conformed  (P3 needs P2's fact_shipment)
                                                          │                                      ▼  │
                                                          └────────────────── [trace_mart]  P3 Cold chain
                                                                                                 ▼  ▼
                            sense_p1_ready / sense_p2_ready / sense_p3_ready  (cross-mart dependency sensors)
                                                          ▼
                    [enterprise] repair_late_links → build_constellation → validate → publish → benchmark
                                                          ▼
                                                    record_run_sla

* Consolidation: the per-mart refresh DAGs (03/05/08) are task groups here; every DuckDB writer runs in
  the single-slot pool `duckdb_writer`, shared with dag_10, so the stream and the master never collide.
* Change detection: a mart group runs only if its staging sources received data after its last publish.
* Cross-DAG sensors wait for the file watcher (dag_02) and the stream (dag_10) to be idle; cross-mart
  sensors only let the enterprise build start when every mart has published the data that was staged
  when this run began (watermarks captured at the start of the run).
* Reliability: retries with exponential back-off, per-task execution timeout and SLA, a 45-minute run
  timeout, and callbacks that log every attempt / retry / SLA breach to ops.pipeline_task_log.
"""
import importlib
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task, task_group
from airflow.operators.empty import EmptyOperator
from airflow.sensors.python import PythonSensor

from src.common import ops

POOL = "duckdb_writer"
RUN_SLA_SEC = int(os.environ.get("ENT_RUN_SLA_SEC", "480"))          # whole run should finish in 8 minutes
SCHEDULE = os.environ.get("ENT_SCHEDULE", "*/10 * * * *")

DEFAULT_ARGS = {
    "owner": "dwh",
    "retries": 3,
    "retry_delay": timedelta(seconds=20),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=15),
    # Airflow measures SLA from the logical date (= start of the data interval), and a scheduled run
    # only starts when its 10-minute interval closes. 10 + 8 min = done within 8 min of the run start.
    "sla": timedelta(minutes=18),
    "on_success_callback": ops.on_task_success,
    "on_failure_callback": ops.on_task_failure,
    "on_retry_callback": ops.on_task_retry,
}

SDI_STEPS = [
    ("init_schema", "src.transform.dwh", "init_schema"),
    ("extract_staging", "src.transform.dwh", "extract_staging"),
    ("dim_medicine_scd2", "src.transform.dwh", "load_dim_medicine"),
    ("dims_other", "src.transform.dwh", "load_dims"),
    ("fact_sale", "src.transform.dwh", "load_fact_sale"),
    ("fact_demand", "src.transform.dwh", "load_fact_demand"),
    ("commit_batches", "src.transform.dwh", "commit_batches"),
    ("validate", "src.transform.dwh", "validate"),
    ("build_aggregates", "src.query.runner", "build_aggregates"),
    ("publish_mart", "src.transform.p1_mart", "publish_p1"),
]
IER_STEPS = [
    ("init_schema", "src.transform.inventory", "init_inventory_schema"),
    ("extract_staging", "src.transform.inventory", "extract_inventory"),
    ("load_dimensions", "src.transform.inventory", "load_inventory_dims"),
    ("fact_inventory", "src.transform.inventory", "load_fact_inventory"),
    ("fact_shipment", "src.transform.inventory", "load_fact_shipment"),
    ("fact_manufacturing", "src.transform.inventory", "load_fact_manufacturing"),
    ("commit_batches", "src.transform.inventory", "commit_inventory_batches"),
    ("validate", "src.transform.inventory", "validate_inventory"),
    ("build_aggregates", "src.transform.inv_mart", "build_inv_aggregates"),
    ("publish_mart", "src.transform.inv_mart", "publish_mart"),
]
TRACE_STEPS = [
    ("init_schema", "src.transform.trace", "init_trace_schema"),
    ("extract_staging", "src.transform.trace", "extract_trace"),
    ("load_dimensions", "src.transform.trace", "load_trace_dims"),
    ("fact_sensor_reading", "src.transform.trace", "load_fact_sensor_reading"),
    ("hourly_exposure", "src.transform.trace", "build_hourly_exposure"),
    ("shipment_traceability", "src.transform.trace", "build_shipment_traceability"),
    ("commit_batches", "src.transform.trace", "commit_trace_batches"),
    ("validate", "src.transform.trace", "validate_trace"),
    ("build_aggregates", "src.transform.trace_mart", "build_trace_aggregates"),
    ("publish_mart", "src.transform.trace_mart", "publish_trace_mart"),
]
MART_OF = {"sdi": "P1 Sales & Demand (SDI)", "ier": "P2 Inventory & Expiry (IER)",
           "trace": "P3 Traceability & Cold Chain"}


def _step(task_id, module, func):
    @task(task_id=task_id, pool=POOL)
    def _run():
        return getattr(importlib.import_module(module), func)()
    return _run()


def _chain(steps):
    tasks = [_step(*s) for s in steps]
    for a, b in zip(tasks, tasks[1:]):
        a >> b
    return tasks[0], tasks[-1]


# ------------------------------------------------------------------ sensor / gate callables
def _dag_idle(dag_id):
    from airflow.models import DagRun
    from airflow.utils.state import DagRunState
    return not DagRun.find(dag_id=dag_id, state=DagRunState.RUNNING)


def _batch_idle():
    """dag_02 (file watcher) is not running and no settled file is waiting in landing/."""
    import time
    from src.ingestion.loader import LANDING
    waiting = [p for p in LANDING.glob("*.csv") if time.time() - p.stat().st_mtime > 5] if LANDING.exists() else []
    return _dag_idle("dag_02_ingestion") and not waiting


def _mart_ready(key, **context):
    """Cross-mart sensor: the mart has published everything that was staged when this run started."""
    wm = context["ti"].xcom_pull(task_ids="capture_watermark") or {}
    staged = wm.get(key)
    if staged is None:
        return True
    with ops.engine().connect() as c:
        pub = ops.mart_published(c, MART_OF[key])
    print(f"{key}: staged at run start {staged}, last published {pub}")
    return pub is not None and pub >= datetime.fromisoformat(staged)


def _changed(key):
    """True when the mart's staging sources received rows after the mart's last publish."""
    with ops.engine().connect() as c:
        _, sources = ops.MARTS[MART_OF[key]]
        staged = ops.staged_watermark(c, sources)
        pub = ops.mart_published(c, MART_OF[key])
    print(f"{key}: newest staged {staged}, last published {pub}")
    return staged is not None and (pub is None or staged > pub)


def _sensor(task_id, fn, **kw):
    return PythonSensor(task_id=task_id, python_callable=fn, mode="reschedule", poke_interval=20,
                        timeout=900, soft_fail=False, **kw)


@dag(
    dag_id="dag_11_enterprise_master",
    start_date=datetime(2026, 12, 1),
    schedule=SCHEDULE,
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=45),
    default_args=DEFAULT_ARGS,
    sla_miss_callback=ops.on_sla_miss,
    tags=["phase4", "enterprise", "master", "constellation"],
    doc_md=__doc__,
)
def enterprise_master():

    @task
    def capture_watermark():
        """Newest staged load per mart at the start of the run (the sensors' target)."""
        ops.init_ops()
        with ops.engine().connect() as c:
            out = {}
            for key, mart in MART_OF.items():
                wm = ops.staged_watermark(c, ops.MARTS[mart][1])
                out[key] = str(wm) if wm else None
        return out

    wm = capture_watermark()
    gate = EmptyOperator(task_id="ingestion_quiet")
    wm >> [_sensor("wait_batch_ingestion_idle", _batch_idle),
           _sensor("wait_stream_idle", lambda: _dag_idle("dag_10_iot_microbatch"))] >> gate

    def mart_group(key, steps):
        @task_group(group_id=f"{key}_mart")
        def grp():
            @task.short_circuit(task_id="detect_changes", ignore_downstream_trigger_rules=False)
            def detect():
                return _changed(key)
            first, _ = _chain(steps)
            detect() >> first
        return grp()

    sdi = mart_group("sdi", SDI_STEPS)
    ier = mart_group("ier", IER_STEPS)
    gate >> [sdi, ier]

    p2_conformed = _sensor("sense_p2_conformed", _mart_ready, op_kwargs={"key": "ier"},
                           trigger_rule="none_failed")
    ier >> p2_conformed
    trace = mart_group("trace", TRACE_STEPS)
    p2_conformed >> trace

    ready = [_sensor(f"sense_{k}_ready", _mart_ready, op_kwargs={"key": k}, trigger_rule="none_failed")
             for k in ("sdi", "ier", "trace")]
    sdi >> ready[0]
    ier >> ready[1]
    trace >> ready[2]

    @task_group(group_id="enterprise")
    def enterprise():
        _chain([
            ("repair_late_links", "src.transform.enterprise", "repair_late_links"),
            ("build_constellation", "src.transform.enterprise", "build_constellation"),
            ("validate_constellation", "src.transform.enterprise", "validate_constellation"),
            ("publish_enterprise", "src.transform.enterprise", "publish_enterprise"),
            ("benchmark_queries", "src.transform.enterprise", "run_enterprise_queries"),
        ])

    ent = enterprise()
    ready >> ent

    @task(task_id="record_run_sla", trigger_rule="all_done", retries=0, sla=None)
    def record_run_sla(**context):
        return ops.record_run(context["dag_run"], RUN_SLA_SEC)

    ent >> record_run_sla()


enterprise_master()
