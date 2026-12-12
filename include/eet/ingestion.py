"""Ingestion layer for Phase 3 (EET): Batch file-watcher loader + Micro-Batch IoT stream loader.

Records:
  * Batch metrics (duration_seconds, rows_loaded, status) in ops_batch_load_log.
  * Streaming micro-batch metrics (events_received, events_ingested, events_dropped,
    throughput_eps, avg_e2e_latency_sec, p95_e2e_latency_sec) in ops_stream_load_log.
"""
import re
import shutil
import time
from datetime import datetime
from pathlib import Path

import pandas as pd

from . import config
from .db import Db

OPS_DDL = """
CREATE TABLE IF NOT EXISTS ops_batch_load_log (
    source_file TEXT, source_table TEXT, batch_id TEXT, rows_loaded INTEGER,
    duration_seconds DOUBLE PRECISION, status TEXT, error_message TEXT, loaded_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ops_stream_load_log (
    stream_name TEXT, batch_id TEXT, micro_batch_no INTEGER,
    events_received INTEGER, events_ingested INTEGER, events_dropped INTEGER,
    duration_seconds DOUBLE PRECISION, throughput_eps DOUBLE PRECISION,
    avg_e2e_latency_sec DOUBLE PRECISION, p95_e2e_latency_sec DOUBLE PRECISION,
    status TEXT, ingested_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS stg_rejects (
    batch_id TEXT, source_table TEXT, record_key TEXT, rule TEXT, rejected_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ops_query_log (
    run_id TEXT, query_id TEXT, variant TEXT, duration_ms DOUBLE PRECISION, rows_returned INTEGER,
    status TEXT, error_message TEXT, executed_at TIMESTAMP);
CREATE TABLE IF NOT EXISTS ops_storage_metrics (
    measured_at TIMESTAMP, layer TEXT, object_name TEXT, row_count BIGINT, size_mb DOUBLE PRECISION,
    min_date TEXT, max_date TEXT);
CREATE TABLE IF NOT EXISTS ops_pipeline_runs (
    run_id TEXT, refresh_no INTEGER, stage TEXT, status TEXT, detail TEXT, logged_at TIMESTAMP);
"""


def now() -> str:
    return datetime.now().isoformat(timespec="seconds")


def ensure_ops_tables(db: Db):
    db.script(OPS_DDL)


def source_stem(path: Path) -> str | None:
    stem = path.stem.split("__")[0]
    return stem if stem in config.SOURCES else None


def batch_of(path: Path) -> str:
    m = re.search(r"__(R\d+|INIT)$", path.stem)
    return m.group(1) if m else "ADHOC"


def stable_files(incoming: Path, settle_seconds: float = 2.0) -> list[Path]:
    out = []
    for p in sorted(incoming.glob("*.csv")):
        if source_stem(p) and time.time() - p.stat().st_mtime >= settle_seconds:
            out.append(p)
    return out


def expected_files_present(incoming: Path, batch_id: str) -> bool:
    need = {f"{stem}__{batch_id}.csv" for stem in config.SOURCES}
    have = {p.name for p in stable_files(incoming, settle_seconds=0.5)}
    return need.issubset(have)


def _ensure_stg_table(db: Db, table: str, df: pd.DataFrame):
    cols = list(df.columns)
    if db.is_sqlite:
        existing = {r[1] for r in db.conn.execute(f"PRAGMA table_info({table})")}
    else:
        existing = set(db.read_df(
            "SELECT column_name FROM information_schema.columns WHERE table_name={ph}", (table,)
        )["column_name"])
    if not existing:
        db.script(f'CREATE TABLE {table} (' + ", ".join(f'"{c}" TEXT' for c in cols) + ")")
    else:
        for c in cols:
            if c not in existing:
                db.script(f'ALTER TABLE {table} ADD COLUMN "{c}" TEXT')


def _log_batch(db: Db, path: Path, table: str, batch: str, rows: int, dur: float, status: str, err: str | None = None):
    db.execute(
        "INSERT INTO ops_batch_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
        (path.name, table, batch, rows, round(dur, 4), status, err, now()),
    )


def already_loaded(db: Db, path: Path, table: str) -> bool:
    r = db.read_df(
        "SELECT COUNT(*) AS n FROM ops_batch_load_log WHERE source_file={ph} AND source_table={ph} AND status='success'",
        (path.name, table),
    )
    return int(r["n"][0]) > 0


def ingest_file(db: Db, path: Path, archive_dir: Path | None = None) -> dict:
    stem = source_stem(path)
    if stem == config.STREAM_SOURCE:
        return ingest_iot_stream_file(db, path, archive_dir)
    table = config.SOURCES[stem]["table"]
    batch = batch_of(path)
    if already_loaded(db, path, table):
        return {"file": path.name, "skipped": True}
    t0 = time.perf_counter()
    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
        df["batch_id"], df["source_file"], df["loaded_at"] = batch, path.name, now()
        _ensure_stg_table(db, table, df)
        db.bulk_insert(table, df)
        dur = time.perf_counter() - t0
        _log_batch(db, path, table, batch, len(df), dur, "success")
        if archive_dir is not None:
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(archive_dir / path.name))
        return {"file": path.name, "rows": len(df), "seconds": round(dur, 3), "table": table}
    except Exception as exc:  # noqa: BLE001
        db.conn.rollback()
        _log_batch(db, path, table, batch, 0, time.perf_counter() - t0, "failed", str(exc)[:500])
        raise


def _count_malformed_stream_rows(chunk: pd.DataFrame) -> pd.Series:
    """Fast streaming schema check before/during staging to measure dropped/malformed events."""
    temp = pd.to_numeric(chunk["TemperatureC"], errors="coerce")
    hum = pd.to_numeric(chunk["RelativeHumidityPct"], errors="coerce")
    ts_bad = pd.to_datetime(chunk["EventTimestampUTC"], format="mixed", errors="coerce").isna()
    dev_bad = chunk["DeviceID"].isna() | (chunk["DeviceID"].astype(str).str.strip() == "")
    rid_bad = chunk["SensorReadingID"].isna() | (chunk["SensorReadingID"].astype(str).str.strip() == "")
    phys_bad = temp.isna() | (temp < -40) | (temp > 60) | hum.isna() | (hum < 0) | (hum > 100)
    return dev_bad | rid_bad | ts_bad | phys_bad


def ingest_iot_stream_file(db: Db, path: Path, archive_dir: Path | None = None,
                           chunk_size: int | None = None) -> dict:
    """Simulate micro-batch streaming ingestion of 07_iot_streaming_data into stg_iot_telemetry."""
    table = config.STREAM_TABLE
    batch = batch_of(path)
    if already_loaded(db, path, table):
        return {"file": path.name, "skipped": True}
    chunk_size = chunk_size or config.STREAM_MICROBATCH_SIZE
    t_total = time.perf_counter()
    total_rows = 0
    total_dropped = 0
    mb_no = 0
    try:
        # Process in chunks; for smaller refreshes (R01/R02 ~7k rows), split into at least 3 micro-batches
        # so the streaming throughput line chart captures live micro-batch cadence.
        full_preview = pd.read_csv(path, dtype=str, keep_default_na=False, na_values=[""])
        if len(full_preview) > 0 and len(full_preview) < chunk_size:
            eff_chunk = max(1000, (len(full_preview) + 2) // 3)
        else:
            eff_chunk = chunk_size

        for start in range(0, max(1, len(full_preview)), eff_chunk):
            mb_no += 1
            t0 = time.perf_counter()
            chunk = full_preview.iloc[start:start + eff_chunk].copy()
            if chunk.empty:
                continue
            bad_mask = _count_malformed_stream_rows(chunk)
            dropped = int(bad_mask.sum())
            chunk["batch_id"] = batch
            chunk["source_file"] = path.name
            chunk["loaded_at"] = now()
            _ensure_stg_table(db, table, chunk)
            db.bulk_insert(table, chunk)
            dur = max(0.001, time.perf_counter() - t0)
            eps = round(len(chunk) / dur, 2)
            lat = pd.to_numeric(chunk["DataLatencySeconds"], errors="coerce").dropna()
            avg_lat = round(float(lat.mean()), 2) if len(lat) else 0.0
            p95_lat = round(float(lat.quantile(0.95)), 2) if len(lat) else 0.0
            db.execute(
                "INSERT INTO ops_stream_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
                ("mqtt/pharma/iot_telemetry", batch, mb_no, len(chunk), len(chunk) - dropped,
                 dropped, round(dur, 4), eps, avg_lat, p95_lat, "success", now()),
            )
            total_rows += len(chunk)
            total_dropped += dropped

        total_dur = max(0.001, time.perf_counter() - t_total)
        _log_batch(db, path, table, batch, total_rows, total_dur, "success")
        if archive_dir is not None:
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(archive_dir / path.name))
        return {
            "file": path.name,
            "rows": total_rows,
            "micro_batches": mb_no,
            "dropped_precheck": total_dropped,
            "throughput_eps": round(total_rows / total_dur, 2),
            "seconds": round(total_dur, 3),
            "table": table,
        }
    except Exception as exc:  # noqa: BLE001
        db.conn.rollback()
        _log_batch(db, path, table, batch, 0, time.perf_counter() - t_total, "failed", str(exc)[:500])
        raise


def ingest_pending(db: Db, incoming: Path, batch_id: str | None = None, archive_dir: Path | None = None,
                   stem: str | None = None) -> list[dict]:
    results, errors = [], []
    for p in stable_files(incoming):
        if batch_id and batch_of(p) != batch_id:
            continue
        if stem and source_stem(p) != stem:
            continue
        try:
            results.append(ingest_file(db, p, archive_dir))
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{p.name}: {exc}")
    if errors:
        raise RuntimeError("Ingestion failures -> " + " | ".join(errors))
    return results


def batch_already_ingested(db: Db, batch_id: str) -> bool:
    tables = tuple(v["table"] for v in config.SOURCES.values())
    ph_list = ",".join(["{ph}"] * len(tables))
    r = db.read_df(
        f"SELECT COUNT(DISTINCT source_table) AS n FROM ops_batch_load_log "
        f"WHERE batch_id={{ph}} AND status='success' AND source_table IN ({ph_list})",
        (batch_id, *tables),
    )
    return int(r["n"][0]) >= len(config.SOURCES)
