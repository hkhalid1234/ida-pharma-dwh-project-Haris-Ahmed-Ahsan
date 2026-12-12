"""Native Windows pipeline runner for Phase 3 (EET): executes the full DAG stages end-to-end.

Usage:
  python scripts/run_eet_windows.py --reset
  python scripts/run_eet_windows.py --refresh 0
  python scripts/run_eet_windows.py --refresh 1
  python scripts/run_eet_windows.py --refresh 2
  python scripts/run_eet_windows.py --all        # resets and runs 0 -> 1 -> 2
"""
import argparse
import json
import os
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
os.environ.setdefault("EET_ALLOW_SQLITE_FALLBACK", "1")  # no Postgres on a plain Windows install
sys.path.insert(0, str(ROOT / "include"))

from eet import bi_export, config, generator, ingestion, query_layer, transform, validation  # noqa: E402
from eet.db import Db  # noqa: E402
from eet.warehouse import DuckWarehouse  # noqa: E402


def _log_stage(db: Db, run_id: str, refresh_no: int, stage: str, status: str, detail) -> None:
    db.execute(
        "INSERT INTO ops_pipeline_runs VALUES ({ph},{ph},{ph},{ph},{ph},{ph})",
        (run_id, refresh_no, f"eet:{stage}", status, json.dumps(detail, default=str)[:2000], ingestion.now()),
    )


def reset_pipeline() -> None:
    print("[EET] Resetting staging, warehouse, parquet, incoming, archive, and BI output...")
    for d in (config.INCOMING_DIR, config.ARCHIVE_DIR, config.PARQUET_DIR, config.BI_DIR):
        if d.exists():
            shutil.rmtree(d)
        d.mkdir(parents=True, exist_ok=True)
    for f in (Path(config.DUCKDB_PATH), Path(config.DUCKDB_PATH + ".wal"), config.DATA_DIR / "eet_staging.db"):
        if f.exists():
            f.unlink()
    print("[EET] Reset complete.")


def run_refresh(refresh_no: int) -> dict:
    batch = "INIT" if refresh_no == 0 else f"R{refresh_no:02d}"
    run_id = f"win_eet_{refresh_no}_{datetime.now().strftime('%H%M%S')}"
    print(f"\n=== EET Pipeline Run: refresh_no={refresh_no} (batch={batch}, run_id={run_id}) ===")

    # 1. Init infrastructure
    db = Db(config.STAGING_DSN)
    ingestion.ensure_ops_tables(db)
    db.script((config.SQL_DIR / "ops_views.sql").read_text(encoding="utf-8"))
    wh = DuckWarehouse(config.DUCKDB_PATH)
    wh.ensure_schema()
    for d in (config.INCOMING_DIR, config.ARCHIVE_DIR, config.PARQUET_DIR, config.BI_DIR):
        d.mkdir(parents=True, exist_ok=True)

    try:
        # 2. Seed or Oversample
        if refresh_no == 0:
            for stem in config.SOURCES:
                shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")
            print("[1/7] Seeded historical baseline CSVs into eet_incoming/")
        else:
            gen_stats = generator.generate_all(config.RAW_DIR, config.INCOMING_DIR, refresh_no, config.ARCHIVE_DIR)
            for stem, st in gen_stats.items():
                _log_stage(db, run_id, refresh_no, f"generate:{stem}", "success", st)
            print("[1/7] Oversampled refresh files:", {k: v["rows"] for k, v in gen_stats.items()})

        # 3. File-watcher settle + Ingestion (batch + micro-batch streaming)
        time.sleep(2.1)
        assert ingestion.expected_files_present(config.INCOMING_DIR, batch), f"Missing files for {batch}"
        ing_res = ingestion.ingest_pending(db, config.INCOMING_DIR, batch, config.ARCHIVE_DIR)
        _log_stage(db, run_id, refresh_no, "ingest", "success", ing_res)
        print("[2/7] Ingestion complete:", ing_res)

        # 4. Validation
        val_res = validation.validate_batch(db, batch)
        _log_stage(db, run_id, refresh_no, "validate", "success", val_res)
        print("[3/7] Validation complete:", {k: f"{v['rows']} rows, {v['rejected']} rejected" for k, v in val_res.items()})

        # 5. Dimensional Transform & Load
        tr_res = transform.run_transform(db, wh, batch)
        _log_stage(db, run_id, refresh_no, "transform_load", "success", tr_res)
        print("[4/7] Transform & Load complete:", tr_res)

        # 6. Query Layer (Pre-Aggregations + Indexes + Partitioned Parquet + Benchmarks)
        opt_res = query_layer.optimise(wh, config.PARQUET_DIR)
        bench_res = query_layer.run_benchmark(wh, db, f"eet_{run_id}")
        _log_stage(db, run_id, refresh_no, "benchmark", "success", bench_res)
        if bench_res["mismatches"]:
            raise RuntimeError(f"Base and optimised queries disagreed: {bench_res['mismatches']}")
        print("[5/7] Query layer & benchmarks complete (0 mismatches):", bench_res["avg_ms"])

        # 7. Storage Metrics + BI Export
        st_res = query_layer.collect_storage_metrics(db, wh, config.DUCKDB_PATH, config.PARQUET_DIR)
        bi_res = bi_export.export(wh, config.BI_DIR)
        bi_res["pipeline_monitoring"] = bi_export.export_ops(db, config.BI_DIR, bi_res["latest_batch"])
        _log_stage(db, run_id, refresh_no, "bi_export", "success", bi_res)
        print("[6/7] Storage metrics logged:", st_res)
        print("[7/7] BI export complete ->", config.BI_DIR, bi_res["rows"])

        return {"batch": batch, "ingestion": ing_res, "validation": val_res, "transform": tr_res, "bi": bi_res}
    finally:
        wh.close()
        db.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="Reset EET staging, warehouse, parquet, and BI directories")
    ap.add_argument("--refresh", type=int, choices=[0, 1, 2], help="Run single refresh (0=INIT, 1=R01, 2=R02)")
    ap.add_argument("--all", action="store_true", help="Reset and execute INIT -> R01 -> R02")
    args = ap.parse_args()

    if args.all:
        reset_pipeline()
        for r in (0, 1, 2):
            run_refresh(r)
        return
    if args.reset:
        reset_pipeline()
    if args.refresh is not None:
        run_refresh(args.refresh)


if __name__ == "__main__":
    main()
