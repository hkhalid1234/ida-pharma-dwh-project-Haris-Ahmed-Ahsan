"""Phase 3 - End-to-End Traceability & Cold Chain Performance (EET) Data Mart (Milestone 4).

  choose_path --(refresh_no = 0)--> seed_historical ----------------------------------------\
              \--(refresh_no = 1,2)--> oversampling[master|delivery|warehouse|iot_stream] -+--> wait_for_files
  wait_for_files -> ingestion[master|delivery|warehouse|stream_iot_microbatch] -> validate_data -> transform_load
                 -> query_layer[optimise -> benchmark] -> storage_metrics -> bi_export -> end

Trigger with config {"refresh_no": 0} (initial load INIT), then 1 (R01), then 2 (R02).
"""
import json
import shutil
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, get_current_context
from airflow.sensors.python import PythonSensor
from airflow.utils.dag_parsing_context import get_parsing_context
from airflow.utils.task_group import TaskGroup
from airflow.utils.trigger_rule import TriggerRule


def _eet():
    from eet import bi_export, config, generator, ingestion, query_layer, transform, validation
    from eet.db import Db
    from eet.warehouse import DuckWarehouse
    return bi_export, config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse


if get_parsing_context().dag_id is not None:
    _eet()

DEFAULT_ARGS = {"owner": "eet-team", "retries": 2, "retry_delay": timedelta(seconds=30)}


def _batch_id() -> str:
    n = int(get_current_context()["params"]["refresh_no"])
    return "INIT" if n == 0 else f"R{n:02d}"


def _log_stage(db, stage: str, status: str, detail) -> None:
    from eet import ingestion
    ctx = get_current_context()
    db.execute(
        "INSERT INTO ops_pipeline_runs VALUES ({ph},{ph},{ph},{ph},{ph},{ph})",
        (ctx["run_id"], int(ctx["params"]["refresh_no"]), f"eet:{stage}", status,
         json.dumps(detail, default=str)[:2000], ingestion.now()),
    )


@dag(
    dag_id="eet_phase3_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["phase3", "eet", "iot", "idata"],
    params={"refresh_no": Param(0, type="integer", minimum=0, maximum=2,
                                description="0 = initial historical load, 1/2 = oversampled refresh")},
)
def eet_phase3_pipeline():

    @task
    def init_infrastructure():
        _, config, _, ingestion, _, _, _, Db, DuckWarehouse = _eet()
        db = Db(config.STAGING_DSN)
        ingestion.ensure_ops_tables(db)
        db.script((config.SQL_DIR / "ops_views.sql").read_text(encoding="utf-8"))
        wh = DuckWarehouse(config.DUCKDB_PATH)
        wh.ensure_schema()
        wh.close()
        for d in (config.INCOMING_DIR, config.ARCHIVE_DIR, config.PARQUET_DIR, config.BI_DIR):
            d.mkdir(parents=True, exist_ok=True)
        db.close()

    def _choose(**ctx):
        if int(ctx["params"]["refresh_no"]) == 0:
            return "seed_historical"
        return "oversampling.generate_coordinated_refresh"

    choose_path = BranchPythonOperator(task_id="choose_path", python_callable=_choose)

    @task
    def seed_historical():
        _, config, _, _, _, _, _, _, _ = _eet()
        for stem in config.SOURCES:
            shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")

    with TaskGroup("oversampling") as oversampling:
        @task
        def generate_coordinated_refresh():
            _, config, generator, _, _, _, _, Db, _ = _eet()
            n = int(get_current_context()["params"]["refresh_no"])
            stats = generator.generate_all(config.RAW_DIR, config.INCOMING_DIR, n, config.ARCHIVE_DIR)
            db = Db(config.STAGING_DSN)
            try:
                for stem, st in stats.items():
                    _log_stage(db, f"generate:{stem}", "success", st)
            finally:
                db.close()
            return stats

        generate_coordinated_refresh()

    def _files_ready() -> bool:
        _, config, _, ingestion, _, _, _, Db, _ = _eet()
        batch = _batch_id()
        db = Db(config.STAGING_DSN)
        try:
            return ingestion.batch_already_ingested(db, batch) or ingestion.expected_files_present(config.INCOMING_DIR, batch)
        finally:
            db.close()

    wait_for_files = PythonSensor(
        task_id="wait_for_files",
        python_callable=_files_ready,
        poke_interval=5,
        timeout=600,
        mode="reschedule",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    with TaskGroup("ingestion") as ingestion_group:
        def _ingest(stem):
            _, config, _, ingestion, _, _, _, Db, _ = _eet()
            db = Db(config.STAGING_DSN)
            try:
                res = ingestion.ingest_pending(db, config.INCOMING_DIR, _batch_id(), config.ARCHIVE_DIR, stem=stem)
                _log_stage(db, f"ingest:{stem}", "success", res)
                return res
            finally:
                db.close()

        @task
        def ingest_master():
            return _ingest("01_master_data")

        @task
        def ingest_delivery():
            return _ingest("03_manufacturer_delivery_data")

        @task
        def ingest_warehouse():
            return _ingest("04_warehouse_data")

        @task
        def stream_iot_microbatch():
            return _ingest("07_iot_streaming_data")

        [ingest_master(), ingest_delivery(), ingest_warehouse(), stream_iot_microbatch()]

    @task
    def validate_data():
        _, config, _, _, _, _, validation, Db, _ = _eet()
        db = Db(config.STAGING_DSN)
        try:
            summary = validation.validate_batch(db, _batch_id())
            _log_stage(db, "validate", "success", summary)
            return summary
        finally:
            db.close()

    @task
    def transform_load():
        _, config, _, _, _, transform, _, Db, DuckWarehouse = _eet()
        db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
        try:
            res = transform.run_transform(db, wh, _batch_id())
            _log_stage(db, "transform_load", "success", res)
            return res
        finally:
            wh.close()
            db.close()

    with TaskGroup("query_layer") as query_group:
        @task
        def optimise():
            _, config, _, _, query_layer, _, _, _, DuckWarehouse = _eet()
            wh = DuckWarehouse(config.DUCKDB_PATH)
            try:
                return query_layer.optimise(wh, config.PARQUET_DIR)
            finally:
                wh.close()

        @task
        def benchmark():
            _, config, _, _, query_layer, _, _, Db, DuckWarehouse = _eet()
            db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
            try:
                res = query_layer.run_benchmark(wh, db, f"eet_{get_current_context()['run_id']}")
                _log_stage(db, "benchmark", "success", res)
                if res["mismatches"]:
                    raise ValueError(f"base and optimised queries disagree: {res['mismatches']}")
                return res
            finally:
                wh.close()
                db.close()

        optimise() >> benchmark()

    @task
    def storage_metrics():
        _, config, _, _, query_layer, _, _, Db, DuckWarehouse = _eet()
        db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
        try:
            return query_layer.collect_storage_metrics(db, wh, config.DUCKDB_PATH, config.PARQUET_DIR)
        finally:
            wh.close()
            db.close()

    @task
    def bi_export_task():
        bi_export, config, _, _, _, _, _, Db, DuckWarehouse = _eet()
        db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
        try:
            res = bi_export.export(wh, config.BI_DIR)
            res["pipeline_monitoring"] = bi_export.export_ops(db, config.BI_DIR, res["latest_batch"])
            _log_stage(db, "bi_export", "success", res)
            return res
        finally:
            wh.close()
            db.close()

    end = EmptyOperator(task_id="end")

    seed = seed_historical()
    init_infrastructure() >> choose_path >> [seed, oversampling]
    [seed, oversampling] >> wait_for_files >> ingestion_group >> validate_data() >> transform_load() \
        >> query_group >> storage_metrics() >> bi_export_task() >> end


eet_phase3_pipeline()
