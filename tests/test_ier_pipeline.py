"""End-to-end verification test for Phase 2 IER pipeline on real/subset CSVs:
initial load (INIT) + two oversampled refreshes (R01, R02) through ingestion, validation,
SCD-2 dimensional modeling, query optimisation, and BI export.
"""
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))
tmp = Path(tempfile.mkdtemp())
os.environ["IER_DATA_DIR"] = str(tmp)

import pandas as pd
from ier import bi_export, config, generator, ingestion, query_layer, transform, validation
from ier.db import Db
from ier.warehouse import SqliteWarehouse


def seed_subset(raw_src: Path, raw_dst: Path):
    raw_dst.mkdir(parents=True, exist_ok=True)
    for stem in ("01_master_data", "02_manufacturing_data", "03_manufacturer_delivery_data"):
        shutil.copy(raw_src / f"{stem}.csv", raw_dst / f"{stem}.csv")
    # Subsample 04_warehouse_data cleanly (last 60 days ~ 7k rows) so SQLite test runs fast
    wh = pd.read_csv(raw_src / "04_warehouse_data.csv", dtype=str)
    wh[wh["SnapshotDate"] >= "2025-11-01"].to_csv(raw_dst / "04_warehouse_data.csv", index=False)


def run_batch(db, wh, batch):
    ing = ingestion.ingest_pending(db, config.INCOMING_DIR, batch, config.ARCHIVE_DIR)
    val = validation.validate_batch(db, batch)
    tr = transform.run_transform(db, wh, batch)
    opt = query_layer.optimise(wh)
    return ing, val, tr, opt


def main():
    repo_raw = Path(__file__).resolve().parents[1] / "data" / "raw"
    seed_subset(repo_raw, config.RAW_DIR)
    config.INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    db = Db(f"sqlite:///{tmp / 'ier_staging.db'}")
    ingestion.ensure_ops_tables(db)
    wh = SqliteWarehouse(str(tmp / "ier_mart.db"))

    for stem in config.SOURCES:
        shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")
    time.sleep(2.1)
    _, _, tr0, _ = run_batch(db, wh, "INIT")
    print("INIT:", tr0)
    assert tr0["warehouse_orphans"] == 0 and tr0["mfg_orphans"] == 0 and tr0["delivery_orphans"] == 0
    assert int(wh.query("SELECT COUNT(*) n FROM DimMedicine")["n"][0]) == 63
    assert int(wh.query("SELECT COUNT(*) n FROM DimWarehouse")["n"][0]) == 6
    assert int(wh.query("SELECT COUNT(*) n FROM DimPlant")["n"][0]) == 4
    assert transform.run_transform(db, wh, "INIT").get("skipped")

    prev_wh = int(wh.query("SELECT COUNT(*) n FROM FactWarehouseInventory")["n"][0])
    for r in (1, 2):
        stats = generator.generate_all(config.RAW_DIR, config.INCOMING_DIR, r)
        print(f"R{r} generated:", {k: v["rows"] for k, v in stats.items()})
        time.sleep(2.1)
        _, val, tr, _ = run_batch(db, wh, f"R{r:02d}")
        print(f"R{r:02d} transform:", tr)
        total_wh = int(wh.query("SELECT COUNT(*) n FROM FactWarehouseInventory")["n"][0])
        assert total_wh == prev_wh + tr["warehouse_loaded"] > prev_wh
        assert val["stg_warehouse_inventory"]["rejected"] > 0
        assert tr["warehouse_loaded"] + val["stg_warehouse_inventory"]["rejected"] == stats["04_warehouse_data"]["rows"]
        prev_wh = total_wh

    # Verify SCD2 on DimMedicine after R02
    v = wh.query("SELECT MedicineID, COUNT(*) c FROM DimMedicine GROUP BY MedicineID HAVING COUNT(*) > 1")
    assert len(v) == 3, v

    # Verify SnapshotDate extended past Dec 2025 into Feb 2026
    cov = wh.query("SELECT MAX(d.FullDate) hi FROM FactWarehouseInventory f JOIN DimDate d ON d.DateKey = f.SnapshotDateKey")["hi"][0]
    assert cov.startswith("2026-02"), cov

    # Verify base == opt analytical queries (note SQLite lacks MAKE_DATE so benchmark SQL is tested here)
    bench = query_layer.run_benchmark(wh, db, "ier_testrun", repeats=2)
    print("Benchmark avg ms:", bench["avg_ms"])
    assert bench["mismatches"] == [], bench["mismatches"]

    # Pipeline monitoring export (ops_* logs -> CSVs for the Power BI data engineering page)
    db.execute("INSERT INTO ops_pipeline_runs VALUES ({ph},{ph},{ph},{ph},{ph},{ph})",
               ("testrun", 2, "ier:benchmark", "success", "{}", ingestion.now()))
    query_layer.collect_storage_metrics(db, wh, None, None)
    ops = bi_export.export_ops(db, tmp / "ier_bi", "R02")
    print("Pipeline monitoring export:", ops)
    ing_df = pd.read_csv(tmp / "ier_bi" / "DE_Batch_Ingestion.csv")
    assert set(ing_df["BatchID"]) == {"INIT", "R01", "R02"} and (ing_df["Status"] == "success").all()
    assert ops["DE_Query_Performance"] == 12
    print("ALL IER UNIT TESTS PASSED")


if __name__ == "__main__":
    main()
