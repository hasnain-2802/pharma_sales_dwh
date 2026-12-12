import importlib
from datetime import datetime

from airflow.decorators import dag, task


def step(task_id, module, func):
    @task(task_id=task_id)
    def _run():
        return getattr(importlib.import_module(module), func)()
    return _run()


@dag(dag_id="dag_08_trace_transform", start_date=datetime(2026, 12, 1), schedule=None,
     catchup=False, max_active_runs=1, tags=["phase3", "transform", "duckdb", "baseline"])
def trace_transform():
    """Phase 3 baseline build. Prerequisite: Phase 1/2 dimensions and fact_shipment already
    loaded (dag_03 / dag_05) and the 07 IoT baseline file ingested by dag_02."""
    steps = [
        step("init_trace_schema", "src.transform.trace", "init_trace_schema"),
        step("extract_staging", "src.transform.trace", "extract_trace"),
        step("load_dimensions", "src.transform.trace", "load_trace_dims"),
        step("load_fact_sensor_reading", "src.transform.trace", "load_fact_sensor_reading"),
        step("build_hourly_exposure", "src.transform.trace", "build_hourly_exposure"),
        step("build_shipment_traceability", "src.transform.trace", "build_shipment_traceability"),
        step("commit_batches", "src.transform.trace", "commit_trace_batches"),
        step("parquet_partitions", "src.transform.trace", "export_trace_parquet"),
        step("validate", "src.transform.trace", "validate_trace"),
        step("build_aggregates", "src.transform.trace_mart", "build_trace_aggregates"),
        step("publish_mart", "src.transform.trace_mart", "publish_trace_mart"),
        step("run_queries", "src.transform.trace_mart", "run_trace_queries"),
    ]
    for a, b in zip(steps, steps[1:]):
        a >> b


trace_transform()
