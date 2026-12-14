"""Phase 4 Bonus - All Integrated (AI) Enterprise Fact Constellation Pipeline (Milestone 5).

Unifies Phase 1 (SDI), Phase 2 (IER), and Phase 3 (EET) across all 7 source streams:
  init_infrastructure -> upstream_mart_sensor -> choose_path
    choose_path --(refresh_no = 0)--> seed_historical ----------------------------------------\
                \--(refresh_no = 1,2)--> simulate_24x7_streams (ThreadPoolExecutor(7)) -------+--> wait_for_files
  wait_for_files -> ingestion[master|manufacturing|delivery|warehouse|sales|hospital|iot_stream]
                 -> validate_data -> transform_load -> query_layer[optimise -> benchmark]
                 -> storage_sla_monitor -> bi_export -> end

Trigger with config {"refresh_no": 0} (INIT), then 1 (R01), then 2 (R02).
Includes SLA tracking (ops_sla_events) and exponential-backoff retries.
"""
import json
import shutil
import time
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, get_current_context
from airflow.sensors.python import PythonSensor
from airflow.utils.dag_parsing_context import get_parsing_context
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule


def _ai():
    from ai import bi_export, config, ingestion, query_layer, simulator, transform, validation
    from ai.db import Db
    from ai.warehouse import DuckWarehouse
    return bi_export, config, ingestion, query_layer, simulator, transform, validation, Db, DuckWarehouse


if get_parsing_context().dag_id is not None:
    _ai()


def _on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis):
    try:
        _, config, ingestion, _, _, _, _, Db, _ = _ai()
        db = Db(config.STAGING_DSN)
        ingestion.ensure_ops_tables(db)
        for s in slas:
            ingestion.record_sla_event(db, "sla_callback", dag.dag_id, "SLA_MISS", str(s.task_id), 999.0, status="sla_missed")
        db.close()
    except Exception:
        pass


DEFAULT_ARGS = {
    "owner": "ai-enterprise-team",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=3),
    "sla": timedelta(minutes=5),
}


def _batch_id() -> str:
    n = int(get_current_context()["params"]["refresh_no"])
    return "INIT" if n == 0 else f"R{n:02d}"


def _log_stage(db, stage: str, status: str, detail, elapsed: float | None = None) -> None:
    from ai import ingestion
    ctx = get_current_context()
    batch = _batch_id()
    db.execute(
        "INSERT INTO ops_pipeline_runs VALUES ({ph},{ph},{ph},{ph},{ph},{ph})",
        (ctx["run_id"], int(ctx["params"]["refresh_no"]), f"ai:{stage}", status,
         json.dumps(detail, default=str)[:2000], ingestion.now()),
    )
    if elapsed is not None:
        ti = ctx.get("ti")
        retries_used = max(0, (ti.try_number - 1)) if ti else 0
        ingestion.record_sla_event(db, ctx["run_id"], "ai_phase4_pipeline", batch, stage, elapsed, status, retries_used)


@dag(
    dag_id="ai_phase4_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    sla_miss_callback=_on_sla_miss,
    max_active_runs=1,
    tags=["phase4", "bonus", "ai", "enterprise", "idata"],
    params={"refresh_no": Param(0, type="integer", minimum=0, maximum=2,
                                description="0 = initial historical load (INIT), 1/2 = 24/7 multi-threaded refresh")},
)
def ai_phase4_pipeline():

    @task
    def init_infrastructure():
        t0 = time.perf_counter()
        _, config, ingestion, _, _, _, _, Db, DuckWarehouse = _ai()
        db = Db(config.STAGING_DSN)
        ingestion.ensure_ops_tables(db)
        db.script((config.SQL_DIR / "ops_views.sql").read_text(encoding="utf-8"))
        wh = DuckWarehouse(config.DUCKDB_PATH)
        wh.ensure_schema()
        wh.close()
        for d in (config.INCOMING_DIR, config.ARCHIVE_DIR, config.PARQUET_DIR, config.BI_DIR):
            d.mkdir(parents=True, exist_ok=True)
        _log_stage(db, "init_infrastructure", "success", {"duckdb": config.DUCKDB_PATH}, time.perf_counter() - t0)
        db.close()

    @task
    def upstream_mart_sensor():
        """Cross-mart dependency check verifying Phase 1 (SDI), Phase 2 (IER), and Phase 3 (EET) marts & raw feeds."""
        t0 = time.perf_counter()
        _, config, _, _, _, _, _, Db, _ = _ai()
        status = {k: Path(v).exists() for k, v in config.UPSTREAM_DUCKDBS.items()}
        raw_ok = {stem: (config.RAW_DIR / f"{stem}.csv").exists() for stem in config.SOURCES}
        if not all(raw_ok.values()):
            missing = [k for k, v in raw_ok.items() if not v]
            raise FileNotFoundError(f"Missing required source CSVs: {missing}")
        db = Db(config.STAGING_DSN)
        _log_stage(db, "upstream_mart_sensor", "success", {"upstream_marts": status, "raw_sources": len(raw_ok)}, time.perf_counter() - t0)
        db.close()
        return status

    def _choose(**ctx):
        if int(ctx["params"]["refresh_no"]) == 0:
            return "seed_historical"
        return "simulate_24x7_streams"

    choose_path = BranchPythonOperator(task_id="choose_path", python_callable=_choose)

    @task
    def seed_historical():
        t0 = time.perf_counter()
        _, config, _, _, _, _, _, Db, _ = _ai()
        copied = {}
        for stem in config.SOURCES:
            shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")
            copied[stem] = True
        db = Db(config.STAGING_DSN)
        _log_stage(db, "seed_historical", "success", copied, time.perf_counter() - t0)
        db.close()

    @task
    def simulate_24x7_streams():
        t0 = time.perf_counter()
        _, config, _, _, simulator, _, _, Db, _ = _ai()
        n = int(get_current_context()["params"]["refresh_no"])
        stats = simulator.simulate_all_streams(config.RAW_DIR, config.INCOMING_DIR, n, config.ARCHIVE_DIR, max_workers=7)
        db = Db(config.STAGING_DSN)
        try:
            _log_stage(db, "simulate_24x7_streams", "success", stats.get("_summary", {}), time.perf_counter() - t0)
        finally:
            db.close()
        return stats

    def _files_ready() -> bool:
        _, config, ingestion, _, _, _, _, _, _ = _ai()
        return ingestion.expected_files_present(config.INCOMING_DIR, _batch_id(), settle_seconds=2.0)

    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=_files_ready,
        poke_interval=2,
        timeout=180,
        mode="poke",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    def _ingest_source(stem: str):
        _, config, ingestion, _, _, _, _, Db, _ = _ai()
        batch = _batch_id()
        path = config.INCOMING_DIR / f"{stem}__{batch}.csv"
        db = Db(config.STAGING_DSN)
        try:
            if not path.exists():
                return {"file": path.name, "skipped_already_archived": True}
            if stem == config.STREAM_SOURCE:
                return ingestion.ingest_iot_microbatches(db, path, batch, config.ARCHIVE_DIR)
            return ingestion.ingest_one(db, path, batch, config.ARCHIVE_DIR)
        finally:
            db.close()

    with TaskGroup("ingestion") as ingestion_group:
        @task
        def ingest_master():
            return _ingest_source("01_master_data")

        @task
        def ingest_manufacturing():
            return _ingest_source("02_manufacturing_data")

        @task
        def ingest_delivery():
            return _ingest_source("03_manufacturer_delivery_data")

        @task
        def ingest_warehouse():
            return _ingest_source("04_warehouse_data")

        @task
        def ingest_pharmacy_sales():
            return _ingest_source("05_pharmacy_sales_data")

        @task
        def ingest_hospital_demand():
            return _ingest_source("06_hospital_demand_data")

        @task
        def stream_iot_microbatch():
            return _ingest_source("07_iot_streaming_data")

        ingest_master()
        ingest_manufacturing()
        ingest_delivery()
        ingest_warehouse()
        ingest_pharmacy_sales()
        ingest_hospital_demand()
        stream_iot_microbatch()

    @task
    def validate_data():
        t0 = time.perf_counter()
        _, config, _, _, _, _, validation, Db, _ = _ai()
        db = Db(config.STAGING_DSN)
        try:
            report = validation.validate_batch(db, _batch_id())
            _log_stage(db, "validate_data", "success", report, time.perf_counter() - t0)
            return report
        finally:
            db.close()

    @task
    def transform_load():
        t0 = time.perf_counter()
        _, config, _, _, _, transform, _, Db, DuckWarehouse = _ai()
        db = Db(config.STAGING_DSN)
        wh = DuckWarehouse(config.DUCKDB_PATH)
        try:
            stats = transform.run_transform(db, wh, _batch_id())
            _log_stage(db, "transform_load", "success", stats, time.perf_counter() - t0)
            return stats
        finally:
            wh.close()
            db.close()

    with TaskGroup("query_layer") as query_group:
        @task
        def optimise():
            t0 = time.perf_counter()
            _, config, _, query_layer, _, _, _, Db, DuckWarehouse = _ai()
            wh = DuckWarehouse(config.DUCKDB_PATH)
            db = Db(config.STAGING_DSN)
            try:
                res = query_layer.optimise(wh, config.PARQUET_DIR)
                _log_stage(db, "query_layer", "success", res, time.perf_counter() - t0)
                return res
            finally:
                wh.close()
                db.close()

        @task
        def benchmark():
            _, config, _, query_layer, _, _, _, Db, DuckWarehouse = _ai()
            wh = DuckWarehouse(config.DUCKDB_PATH)
            db = Db(config.STAGING_DSN)
            try:
                res = query_layer.run_benchmark(wh, db, f"ai_{get_current_context()['run_id']}", repeats=3)
                if res["mismatches"]:
                    raise AssertionError(f"Base vs Opt query mismatch: {res['mismatches']}")
                _log_stage(db, "benchmark", "success", res["avg_ms"])
                return res
            finally:
                wh.close()
                db.close()

        optimise() >> benchmark()

    @task
    def storage_sla_monitor():
        t0 = time.perf_counter()
        _, config, _, query_layer, _, _, _, Db, DuckWarehouse = _ai()
        wh = DuckWarehouse(config.DUCKDB_PATH)
        db = Db(config.STAGING_DSN)
        try:
            rows = query_layer.collect_storage_metrics(db, wh, config.STAGING_DSN, config.DUCKDB_PATH)
            _log_stage(db, "storage_sla_monitor", "success", {"objects": len(rows)}, time.perf_counter() - t0)
            return rows
        finally:
            wh.close()
            db.close()

    @task
    def bi_export():
        t0 = time.perf_counter()
        bi_mod, config, _, _, _, _, _, Db, DuckWarehouse = _ai()
        wh = DuckWarehouse(config.DUCKDB_PATH)
        db = Db(config.STAGING_DSN)
        try:
            batch = _batch_id()
            info = bi_mod.export(wh, config.BI_DIR)
            ops = bi_mod.export_ops(db, config.BI_DIR, batch)
            info["ops_tables"] = ops
            _log_stage(db, "bi_export", "success", info, time.perf_counter() - t0)
            return info
        finally:
            wh.close()
            db.close()

    end = EmptyOperator(task_id="end")

    infra = init_infrastructure()
    sensor = upstream_mart_sensor()
    infra >> sensor >> choose_path
    choose_path >> [seed_historical(), simulate_24x7_streams()] >> wait_for_files
    wait_for_files >> ingestion_group >> validate_data() >> transform_load() >> query_group >> storage_sla_monitor() >> bi_export() >> end


ai_phase4_pipeline()
