import importlib
from datetime import datetime

from airflow.decorators import dag, task


def step(task_id, module, func):
    @task(task_id=task_id)
    def _run():
        return getattr(importlib.import_module(module), func)()
    return _run()


@task(task_id="stream_iot_telemetry")
def stream_iot_telemetry(**context):
    """drain (default): push the whole generated IoT feed through the micro-batch path now.
    live: leave the feed for dag_10_iot_microbatch, which streams it every 2 minutes so the
    dashboards update progressively. Trigger with {"stream_mode": "live"} for that demo."""
    conf = (context.get("dag_run") and context["dag_run"].conf) or {}
    if conf.get("stream_mode", "drain") == "live":
        from src.ingestion import iot_microbatch
        iot_microbatch.init_ops()
        return {"mode": "live", "registered": iot_microbatch.register_feeds(),
                "pending_rows": int(iot_microbatch.pending_rows())}
    from src.ingestion import iot_microbatch
    return {"mode": "drain", **iot_microbatch.drain()}


@dag(dag_id="dag_09_phase3_refresh", start_date=datetime(2026, 12, 1), schedule=None,
     catchup=False, max_active_runs=1, tags=["phase3", "refresh", "master"])
def phase3_refresh():
    gen = step("generate_files", "src.generator.trace_gen", "generate_refresh")
    ingest = step("ingest_batch_files", "src.generator.trace_gen", "ingest_pending")
    stream = stream_iot_telemetry()
    # Phase 2 chain: keeps the conformed dims and fact_shipment / fact_inventory current
    p2 = [
        step("p2_init_schema", "src.transform.inventory", "init_inventory_schema"),
        step("p2_extract", "src.transform.inventory", "extract_inventory"),
        step("p2_dimensions", "src.transform.inventory", "load_inventory_dims"),
        step("p2_fact_inventory", "src.transform.inventory", "load_fact_inventory"),
        step("p2_fact_shipment", "src.transform.inventory", "load_fact_shipment"),
        step("p2_fact_manufacturing", "src.transform.inventory", "load_fact_manufacturing"),
        step("p2_commit", "src.transform.inventory", "commit_inventory_batches"),
    ]
    p3 = [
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
    chain = [gen, ingest, stream] + p2 + p3
    for a, b in zip(chain, chain[1:]):
        a >> b


phase3_refresh()
