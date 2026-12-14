"""End-to-end verification test for Phase 4 Bonus (All Integrated / AI) Enterprise pipeline.

Runs full INIT -> R01 -> R02 on real/subset CSVs across all 7 feeds using multi-threaded simulator,
bulk batch + IoT micro-batch streaming ingestion, validation, conformed SCD-2 dimensional modeling,
6-fact constellation loading, Base vs Opt query equivalence checks, SLA telemetry, and BI export.
"""
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))
tmp = Path(tempfile.mkdtemp())
os.environ["AI_DATA_DIR"] = str(tmp)

import pandas as pd
from ai import bi_export, config, ingestion, query_layer, simulator, transform, validation
from ai.db import Db
from ai.warehouse import SqliteWarehouse


def seed_subset(raw_src: Path, raw_dst: Path):
    raw_dst.mkdir(parents=True, exist_ok=True)
    for stem in ("01_master_data", "02_manufacturing_data", "03_manufacturer_delivery_data", "06_hospital_demand_data"):
        shutil.copy(raw_src / f"{stem}.csv", raw_dst / f"{stem}.csv")
    wh = pd.read_csv(raw_src / "04_warehouse_data.csv", dtype=str)
    wh[wh["SnapshotDate"] >= "2025-11-01"].to_csv(raw_dst / "04_warehouse_data.csv", index=False)
    sls = pd.read_csv(raw_src / "05_pharmacy_sales_data.csv", dtype=str)
    sls[sls["SalesDate"] >= "2025-11-01"].to_csv(raw_dst / "05_pharmacy_sales_data.csv", index=False)
    iot = pd.read_csv(raw_src / "07_iot_streaming_data.csv", dtype=str)
    iot[iot["EventTimestampUTC"] >= "2025-11-01"].to_csv(raw_dst / "07_iot_streaming_data.csv", index=False)


def run_batch(db, wh, batch, refresh_no):
    t0 = time.perf_counter()
    ing = ingestion.ingest_pending(db, config.INCOMING_DIR, batch, config.ARCHIVE_DIR)
    ingestion.record_sla_event(db, f"test_{refresh_no}", "ai_phase4_pipeline", batch, "ingestion", time.perf_counter() - t0)
    val = validation.validate_batch(db, batch)
    tr = transform.run_transform(db, wh, batch)
    opt = query_layer.optimise(wh)
    query_layer.run_benchmark(wh, db, f"ai_test_{refresh_no}", repeats=2)
    query_layer.collect_storage_metrics(db, wh, None, None)
    return ing, val, tr, opt


def main():
    repo_raw = Path(__file__).resolve().parents[1] / "data" / "raw"
    seed_subset(repo_raw, config.RAW_DIR)
    config.INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    db = Db(f"sqlite:///{tmp / 'ai_staging.db'}")
    ingestion.ensure_ops_tables(db)
    db.script((config.SQL_DIR / "ops_views.sql").read_text(encoding="utf-8"))
    wh = SqliteWarehouse(str(tmp / "ai_mart.db"))

    for stem in config.SOURCES:
        shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")
    assert not ingestion.expected_files_present(config.INCOMING_DIR, "INIT", settle_seconds=99)
    time.sleep(2.1)
    assert ingestion.expected_files_present(config.INCOMING_DIR, "INIT", settle_seconds=2.0)

    _, _, tr0, _ = run_batch(db, wh, "INIT", 0)
    print("INIT:", tr0)
    assert tr0["total_orphans"] == 0, tr0
    assert int(wh.query("SELECT COUNT(*) n FROM DimMedicine")["n"][0]) == 63
    assert int(wh.query("SELECT COUNT(*) n FROM DimWarehouse")["n"][0]) == 6
    assert int(wh.query("SELECT COUNT(*) n FROM DimPharmacy")["n"][0]) > 0
    assert int(wh.query("SELECT COUNT(*) n FROM DimHospital")["n"][0]) > 0
    assert transform.run_transform(db, wh, "INIT").get("skipped")

    prev_iot = int(wh.query("SELECT COUNT(*) n FROM FactIoTTelemetry")["n"][0])
    prev_sls = int(wh.query("SELECT COUNT(*) n FROM FactPharmacySales")["n"][0])
    for r in (1, 2):
        stats = simulator.simulate_all_streams(config.RAW_DIR, config.INCOMING_DIR, r, config.ARCHIVE_DIR, max_workers=7)
        print(f"R{r} simulated across 7 streams in {stats['_summary']['total_wall_seconds']}s:",
              {k: v["rows"] for k, v in stats.items() if k != "_summary"})
        time.sleep(2.1)
        _, val, tr, _ = run_batch(db, wh, f"R{r:02d}", r)
        print(f"R{r:02d} transform:", tr)
        assert tr["total_orphans"] == 0, tr
        assert int(wh.query("SELECT COUNT(*) n FROM FactIoTTelemetry")["n"][0]) == prev_iot + tr["iot_loaded"] > prev_iot
        assert int(wh.query("SELECT COUNT(*) n FROM FactPharmacySales")["n"][0]) == prev_sls + tr["sales_loaded"] > prev_sls
        assert val["stg_ai_iot_telemetry"]["rejected"] > 0
        assert val["stg_ai_warehouse"]["rejected"] > 0
        prev_iot += tr["iot_loaded"]
        prev_sls += tr["sales_loaded"]

    # SCD2 verified on DimMedicine after R02
    v = wh.query("SELECT MedicineID, COUNT(*) c FROM DimMedicine GROUP BY MedicineID HAVING COUNT(*) > 1")
    assert len(v) == 3, v

    # Enterprise benchmark equivalence (Base vs Opt across all 6 queries)
    bench = query_layer.run_benchmark(wh, db, "ai_verify", repeats=2)
    print("Benchmark avg ms:", bench["avg_ms"])
    assert bench["mismatches"] == [], bench["mismatches"]

    # BI & Ops export verification
    bi = bi_export.export(wh, tmp / "ai_bi")
    ops = bi_export.export_ops(db, tmp / "ai_bi", "R02")
    print("BI export:", bi)
    print("Ops export:", ops)

    sku_df = pd.read_csv(tmp / "ai_bi" / "Dashboard1_SKU_Action_Plan.csv")
    assert len(sku_df) == 63
    assert set(sku_df["RecommendedAction"]).issubset({
        "URGENT_REORDER", "COLD_CHAIN_QA_HOLD", "EXPIRY_REBALANCE_FEFO", "OVERSTOCK_THROTTLE", "OPTIMAL"
    })
    rl = pd.read_csv(tmp / "ai_bi" / "Refresh_Log.csv")
    assert list(rl["BatchID"]) == ["INIT", "R01", "R02"], rl
    sla = pd.read_csv(tmp / "ai_bi" / "DE_Pipeline_SLA_Summary.csv")
    assert len(sla) >= 3 and (sla["MetSLA"] == 1).all()
    assert ops["DE_Storage_And_SLA"] >= 8

    wh.close()
    db.close()
    shutil.rmtree(tmp, ignore_errors=True)
    print("ALL AI UNIT TESTS PASSED")


if __name__ == "__main__":
    main()
