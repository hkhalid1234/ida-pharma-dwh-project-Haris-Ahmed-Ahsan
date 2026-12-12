"""End-to-end verification test for Phase 3 EET pipeline on real/subset CSVs:
initial load (INIT) + two oversampled refreshes (R01, R02) through ingestion (batch + streaming),
validation, SCD-2 dimensional modeling, hourly thermal exposure optimization, and BI export.
"""
import os
import shutil
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))
tmp = Path(tempfile.mkdtemp())
os.environ["EET_DATA_DIR"] = str(tmp)

import pandas as pd
from eet import bi_export, config, generator, ingestion, query_layer, transform, validation
from eet.db import Db
from eet.warehouse import SqliteWarehouse


def seed_subset(raw_src: Path, raw_dst: Path):
    raw_dst.mkdir(parents=True, exist_ok=True)
    for stem in ("01_master_data", "03_manufacturer_delivery_data"):
        shutil.copy(raw_src / f"{stem}.csv", raw_dst / f"{stem}.csv")
    wh = pd.read_csv(raw_src / "04_warehouse_data.csv", dtype=str)
    wh[wh["SnapshotDate"] >= "2025-11-01"].to_csv(raw_dst / "04_warehouse_data.csv", index=False)
    iot = pd.read_csv(raw_src / "07_iot_streaming_data.csv", dtype=str)
    iot[iot["EventTimestampUTC"] >= "2025-11-01"].to_csv(raw_dst / "07_iot_streaming_data.csv", index=False)


def run_batch(db, wh, batch, refresh_no):
    ing = ingestion.ingest_pending(db, config.INCOMING_DIR, batch, config.ARCHIVE_DIR)
    val = validation.validate_batch(db, batch)
    tr = transform.run_transform(db, wh, batch)
    opt = query_layer.optimise(wh)
    db.execute(
        "INSERT INTO ops_pipeline_runs VALUES ({ph},{ph},{ph},{ph},{ph},{ph})",
        (f"testrun_{refresh_no}", refresh_no, "eet:benchmark", "success", "{}", ingestion.now()),
    )
    query_layer.run_benchmark(wh, db, f"eet_testrun_{refresh_no}", repeats=2)
    query_layer.collect_storage_metrics(db, wh, None, None)
    return ing, val, tr, opt


def main():
    repo_raw = Path(__file__).resolve().parents[1] / "data" / "raw"
    seed_subset(repo_raw, config.RAW_DIR)
    config.INCOMING_DIR.mkdir(parents=True, exist_ok=True)
    db = Db(f"sqlite:///{tmp / 'eet_staging.db'}")
    ingestion.ensure_ops_tables(db)
    wh = SqliteWarehouse(str(tmp / "eet_mart.db"))

    for stem in config.SOURCES:
        shutil.copy(config.RAW_DIR / f"{stem}.csv", config.INCOMING_DIR / f"{stem}__INIT.csv")
    time.sleep(2.1)
    _, _, tr0, _ = run_batch(db, wh, "INIT", 0)
    print("INIT:", tr0)
    assert tr0["delivery_orphans"] == 0 and tr0["warehouse_orphans"] == 0 and tr0["iot_orphans"] == 0
    assert int(wh.query("SELECT COUNT(*) n FROM DimMedicine")["n"][0]) == 63
    assert int(wh.query("SELECT COUNT(*) n FROM DimWarehouse")["n"][0]) == 6
    assert int(wh.query("SELECT COUNT(*) n FROM DimVehicle")["n"][0]) > 0
    assert int(wh.query("SELECT COUNT(*) n FROM DimDevice")["n"][0]) > 24
    assert transform.run_transform(db, wh, "INIT").get("skipped")

    prev_iot = int(wh.query("SELECT COUNT(*) n FROM FactIoTTelemetry")["n"][0])
    for r in (1, 2):
        stats = generator.generate_all(config.RAW_DIR, config.INCOMING_DIR, r, config.ARCHIVE_DIR)
        print(f"R{r} generated:", {k: v["rows"] for k, v in stats.items()})
        time.sleep(2.1)
        _, val, tr, _ = run_batch(db, wh, f"R{r:02d}", r)
        print(f"R{r:02d} transform:", tr)
        total_iot = int(wh.query("SELECT COUNT(*) n FROM FactIoTTelemetry")["n"][0])
        assert total_iot == prev_iot + tr["iot_loaded"] > prev_iot
        assert val["stg_iot_telemetry"]["rejected"] > 0
        assert val["stg_eet_warehouse"]["rejected"] > 0
        assert tr["iot_loaded"] + val["stg_iot_telemetry"]["rejected"] == stats["07_iot_streaming_data"]["rows"]
        prev_iot = total_iot

    # Verify SCD2 on DimMedicine after R02
    v = wh.query("SELECT MedicineID, COUNT(*) c FROM DimMedicine GROUP BY MedicineID HAVING COUNT(*) > 1")
    assert len(v) == 3, v

    # Verify IoT EventDate extended into Feb 2026
    cov = wh.query("SELECT MAX(d.FullDate) hi FROM FactIoTTelemetry f JOIN DimDate d ON d.DateKey = f.EventDateKey")["hi"][0]
    assert cov.startswith("2026-02"), cov

    # Verify base == opt analytical queries
    bench = query_layer.run_benchmark(wh, db, "eet_verify", repeats=2)
    print("Benchmark avg ms:", bench["avg_ms"])
    assert bench["mismatches"] == [], bench["mismatches"]

    # Export ops CSVs
    ops = bi_export.export_ops(db, tmp / "eet_bi", "R02")
    print("Pipeline monitoring export:", ops)
    ing_df = pd.read_csv(tmp / "eet_bi" / "DE_Batch_Ingestion.csv")
    strm_df = pd.read_csv(tmp / "eet_bi" / "DE_Streaming_Ingestion.csv")
    assert set(ing_df["BatchID"]) == {"INIT", "R01", "R02"} and (ing_df["Status"] == "success").all()
    assert len(strm_df) >= 6 and strm_df["EventsDropped"].sum() > 0
    assert ops["DE_Query_Performance"] >= 12
    assert ops["DE_Storage"] > 0
    print("ALL EET UNIT TESTS PASSED")


if __name__ == "__main__":
    main()
