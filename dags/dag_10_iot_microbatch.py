import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task

SLICES = int(os.environ.get("P3_SLICES_PER_RUN", "6"))
SLICE_ROWS = int(os.environ.get("P3_SLICE_ROWS", "1000"))
PAUSE_SEC = float(os.environ.get("P3_SLICE_PAUSE_SEC", "5"))


@dag(dag_id="dag_10_iot_microbatch", start_date=datetime(2026, 12, 1),
     schedule="*/2 * * * *", catchup=False, max_active_runs=1,
     dagrun_timeout=timedelta(minutes=10), tags=["phase3", "streaming", "microbatch"])
def iot_microbatch():
    """Every 2 minutes: take the next slices of the IoT feed, validate them (structural + dynamic
    range), load them to staging, raise excursion alerts, then update the traceability marts so the
    Grafana heatmaps move while the stream is running. Idle when no feed is pending."""

    @task.short_circuit
    def guard():
        from airflow.models import DagRun
        from airflow.utils.state import DagRunState
        for owner in ("dag_09_phase3_refresh", "dag_11_enterprise_master"):
            if DagRun.find(dag_id=owner, state=DagRunState.RUNNING):
                return False                               # a full refresh / the master run owns the warehouse
        from src.ingestion import iot_microbatch as mb
        mb.init_ops()
        mb.register_feeds()
        return mb.pending_rows() > 0

    @task
    def stream():
        from src.ingestion import iot_microbatch as mb
        return mb.run_microbatches(slices=SLICES, slice_rows=SLICE_ROWS, pause=PAUSE_SEC)

    @task(pool="duckdb_writer")                            # single DuckDB writer, shared with dag_11
    def transform_incremental():
        from src.transform import trace
        return trace.run_incremental()

    @task(pool="duckdb_writer")
    def publish_live():
        from src.transform import trace_mart
        return trace_mart.refresh_live()

    guard() >> stream() >> transform_incremental() >> publish_live()


iot_microbatch()
