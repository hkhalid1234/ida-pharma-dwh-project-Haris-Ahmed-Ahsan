"""Phase 2 - Inventory, Expiry & Replenishment (IER) data mart (Milestone 3).

  choose_path --(refresh_no = 0)--> seed_historical ----------------------------------------\\
              \\--(refresh_no = 1,2)--> oversampling[mfg|delivery|warehouse|master] ---------+--> wait_for_files
  wait_for_files -> ingestion[master|mfg|delivery|warehouse] -> validate -> transform_load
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


def _ier():
    from ier import config, generator, ingestion, query_layer, transform, validation
    from ier.db import Db
    from ier.warehouse import DuckWarehouse
    return config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse


if get_parsing_context().dag_id is not None:
    _ier()

DEFAULT_ARGS = {"owner": "ier-team", "retries": 2, "retry_delay": timedelta(seconds=30)}


def _batch_id() -> str:
    n = int(get_current_context()["params"]["refresh_no"])
    return "INIT" if n == 0 else f"R{n:02d}"


def _log_stage(db, stage: str, status: str, detail) -> None:
    from ier import ingestion
    ctx = get_current_context()
    db.execute(
        "INSERT INTO ops_pipeline_runs VALUES ({ph},{ph},{ph},{ph},{ph},{ph})",
        (ctx["run_id"], int(ctx["params"]["refresh_no"]), f"ier:{stage}", status,
         json.dumps(detail, default=str)[:2000], ingestion.now()),
    )


@dag(
    dag_id="ier_phase2_pipeline",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    default_args=DEFAULT_ARGS,
    max_active_runs=1,
    tags=["phase2", "ier", "idata"],
    params={"refresh_no": Param(0, type="integer", minimum=0, maximum=2,
                                description="0 = initial historical load, 1/2 = oversampled refresh")},
)
def ier_phase2_pipeline():

    @task
    def init_infrastructure():
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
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
        return [
            "oversampling.generate_manufacturing",
            "oversampling.generate_delivery",
            "oversampling.generate_warehouse",
            "oversampling.generate_master",
        ]

    choose_path = BranchPythonOperator(task_id="choose_path", python_callable=_choose)

    @task
    def seed_historical():
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
        for stem in config.SOURCES:
            shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")

    with TaskGroup("oversampling") as oversampling:
        def _gen(stem):
            config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
            n = int(get_current_context()["params"]["refresh_no"])
            st = generator.generate_one(stem, config.RAW_DIR, config.INCOMING_DIR, n)
            db = Db(config.STAGING_DSN)
            _log_stage(db, f"generate:{stem}", "success", st)
            db.close()
            return st

        @task
        def generate_manufacturing():
            return _gen("02_manufacturing_data")

        @task
        def generate_delivery():
            return _gen("03_manufacturer_delivery_data")

        @task
        def generate_warehouse():
            return _gen("04_warehouse_data")

        @task
        def generate_master():
            return _gen("01_master_data")

        [generate_manufacturing(), generate_delivery(), generate_warehouse(), generate_master()]

    def _files_ready() -> bool:
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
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
            config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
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
        def ingest_manufacturing():
            return _ingest("02_manufacturing_data")

        @task
        def ingest_delivery():
            return _ingest("03_manufacturer_delivery_data")

        @task
        def ingest_warehouse():
            return _ingest("04_warehouse_data")

        [ingest_master(), ingest_manufacturing(), ingest_delivery(), ingest_warehouse()]

    @task
    def validate_data():
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
        db = Db(config.STAGING_DSN)
        try:
            summary = validation.validate_batch(db, _batch_id())
            _log_stage(db, "validate", "success", summary)
            return summary
        finally:
            db.close()

    @task
    def transform_load():
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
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
            config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
            wh = DuckWarehouse(config.DUCKDB_PATH)
            try:
                return query_layer.optimise(wh, config.PARQUET_DIR)
            finally:
                wh.close()

        @task
        def benchmark():
            config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
            db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
            try:
                res = query_layer.run_benchmark(wh, db, f"ier_{get_current_context()['run_id']}")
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
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
        db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
        try:
            return query_layer.collect_storage_metrics(db, wh, config.DUCKDB_PATH, config.PARQUET_DIR)
        finally:
            wh.close()
            db.close()

    @task
    def bi_export():
        config, generator, ingestion, query_layer, transform, validation, Db, DuckWarehouse = _ier()
        from ier import bi_export as bi
        db, wh = Db(config.STAGING_DSN), DuckWarehouse(config.DUCKDB_PATH)
        try:
            res = bi.export(wh, config.BI_DIR)
            res["pipeline_monitoring"] = bi.export_ops(db, config.BI_DIR, res["latest_batch"])
            _log_stage(db, "bi_export", "success", res)
            return res
        finally:
            wh.close()
            db.close()

    end = EmptyOperator(task_id="end")

    seed = seed_historical()
    init_infrastructure() >> choose_path >> [seed, oversampling]
    [seed, oversampling] >> wait_for_files >> ingestion_group >> validate_data() >> transform_load() \
        >> query_group >> storage_metrics() >> bi_export() >> end


ier_phase2_pipeline()
