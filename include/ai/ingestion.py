"""Ingestion layer for Phase 4 Bonus (All Integrated / AI):
  * High-speed bulk COPY loader for all 6 batch CSV sources
  * Micro-batch IoT streaming ingestion with throughput & latency logging
  * SLA compliance and pipeline event telemetry in Postgres / SQLite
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
CREATE TABLE IF NOT EXISTS ops_sla_events (
    run_id TEXT, pipeline_name TEXT, batch_id TEXT, stage_name TEXT,
    duration_seconds DOUBLE PRECISION, sla_target_seconds DOUBLE PRECISION,
    met_sla INTEGER, retries_used INTEGER, status TEXT, logged_at TIMESTAMP);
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


def expected_files_present(incoming: Path, batch_id: str, settle_seconds: float = 2.0) -> bool:
    need = {f"{stem}__{batch_id}.csv" for stem in config.SOURCES}
    have = {p.name for p in stable_files(incoming, settle_seconds=settle_seconds)}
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
        defs = ", ".join(f'"{c}" TEXT' for c in cols)
        db.execute(f'CREATE TABLE IF NOT EXISTS {table} ({defs}, "batch_id" TEXT, "loaded_at" TIMESTAMP)')
    else:
        for c in cols:
            if c not in existing:
                db.execute(f'ALTER TABLE {table} ADD COLUMN "{c}" TEXT')


def _already_loaded(db: Db, filename: str, table: str) -> bool:
    q = "SELECT 1 FROM ops_batch_load_log WHERE source_file={ph} AND source_table={ph} AND status='success' LIMIT 1"
    return not db.read_df(q, (filename, table)).empty


def record_sla_event(db: Db, run_id: str, pipeline_name: str, batch_id: str, stage_name: str,
                     duration_seconds: float, status: str = "success", retries_used: int = 0) -> None:
    target = float(config.SLA_TARGETS_SEC.get(stage_name, 180))
    met = 1 if (status == "success" and duration_seconds <= target) else 0
    db.execute(
        "INSERT INTO ops_sla_events VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
        (run_id, pipeline_name, batch_id, stage_name, round(float(duration_seconds), 3),
         target, met, int(retries_used), status, now()),
    )


def ingest_one(db: Db, path: Path, batch_id: str | None = None, archive_dir: Path | None = None) -> dict:
    stem = source_stem(path)
    if not stem:
        raise ValueError(f"Unrecognized AI source file: {path.name}")
    table = config.SOURCES[stem]
    batch = batch_id or batch_of(path)
    if _already_loaded(db, path.name, table):
        if archive_dir:
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(archive_dir / path.name))
        return {"file": path.name, "table": table, "batch": batch, "rows": 0, "skipped": True}

    t0 = time.perf_counter()
    df = pd.read_csv(path, dtype=str, keep_default_na=False).replace({"": None})
    try:
        _ensure_stg_table(db, table, df)
        df["batch_id"] = batch
        df["loaded_at"] = now()
        db.bulk_insert(table, df)
        secs = round(time.perf_counter() - t0, 3)
        db.execute(
            "INSERT INTO ops_batch_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
            (path.name, table, batch, len(df), secs, "success", None, now()),
        )
        if archive_dir:
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(archive_dir / path.name))
        return {"file": path.name, "table": table, "batch": batch, "rows": len(df), "seconds": secs}
    except Exception as exc:
        secs = round(time.perf_counter() - t0, 3)
        db.execute(
            "INSERT INTO ops_batch_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
            (path.name, table, batch, 0, secs, "failed", str(exc)[:500], now()),
        )
        raise


def ingest_iot_microbatches(db: Db, path: Path, batch_id: str | None = None,
                            archive_dir: Path | None = None,
                            chunk_size: int | None = None) -> dict:
    """Ingest IoT telemetry as ordered micro-batches, logging throughput & latency per micro-batch."""
    table = config.SOURCES[config.STREAM_SOURCE]
    batch = batch_id or batch_of(path)
    csize = chunk_size or config.STREAM_MICRO_BATCH_SIZE
    if _already_loaded(db, path.name, table):
        if archive_dir:
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(archive_dir / path.name))
        return {"file": path.name, "table": table, "batch": batch, "rows": 0, "micro_batches": 0, "skipped": True}

    t_all = time.perf_counter()
    df = pd.read_csv(path, dtype=str, keep_default_na=False).replace({"": None})
    _ensure_stg_table(db, table, df)

    total_rows = len(df)
    total_ingested = 0
    total_dropped = 0
    mb_no = 0
    n_chunks = max(1, (total_rows + csize - 1) // csize)
    max_log_batches = 24
    effective_csize = csize if n_chunks <= max_log_batches else max(csize, (total_rows + max_log_batches - 1) // max_log_batches)

    try:
        for start in range(0, max(1, total_rows), effective_csize):
            mb_no += 1
            t_mb = time.perf_counter()
            chunk = df.iloc[start:start + effective_csize].copy()
            ev_dt = pd.to_datetime(chunk["EventTimestampUTC"], format="mixed", errors="coerce")
            temp = pd.to_numeric(chunk["TemperatureC"], errors="coerce")
            hum = pd.to_numeric(chunk["RelativeHumidityPct"], errors="coerce")
            malformed = (
                chunk["SensorReadingID"].isna()
                | chunk["DeviceID"].isna()
                | ev_dt.isna()
                | temp.isna()
                | (temp < -50) | (temp > 60)
                | hum.isna()
                | (hum < 0) | (hum > 100)
            )
            dropped = int(malformed.sum())
            ingested = len(chunk) - dropped

            chunk["batch_id"] = batch
            chunk["loaded_at"] = now()
            db.bulk_insert(table, chunk)

            mb_secs = max(0.001, time.perf_counter() - t_mb)
            eps = round(len(chunk) / mb_secs, 2)
            lat = pd.to_numeric(chunk["DataLatencySeconds"], errors="coerce").dropna()
            avg_lat = round(float(lat.mean()), 2) if len(lat) else 0.0
            p95_lat = round(float(lat.quantile(0.95)), 2) if len(lat) else 0.0

            db.execute(
                "INSERT INTO ops_stream_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
                ("ai_iot_telemetry_stream", batch, mb_no, len(chunk), ingested, dropped,
                 round(mb_secs, 4), eps, avg_lat, p95_lat, "success", now()),
            )
            total_ingested += ingested
            total_dropped += dropped

        total_secs = round(time.perf_counter() - t_all, 3)
        db.execute(
            "INSERT INTO ops_batch_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
            (path.name, table, batch, total_rows, total_secs, "success", None, now()),
        )
        if archive_dir:
            archive_dir.mkdir(parents=True, exist_ok=True)
            shutil.move(str(path), str(archive_dir / path.name))
        return {
            "file": path.name, "table": table, "batch": batch,
            "rows": total_rows, "micro_batches": mb_no,
            "ingested": total_ingested, "dropped": total_dropped,
            "seconds": total_secs,
        }
    except Exception as exc:
        total_secs = round(time.perf_counter() - t_all, 3)
        db.execute(
            "INSERT INTO ops_batch_load_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
            (path.name, table, batch, 0, total_secs, "failed", str(exc)[:500], now()),
        )
        raise


def ingest_pending(db: Db, incoming: Path, batch_id: str | None = None, archive_dir: Path | None = None) -> list[dict]:
    results = []
    for p in stable_files(incoming):
        if source_stem(p) == config.STREAM_SOURCE:
            results.append(ingest_iot_microbatches(db, p, batch_id, archive_dir))
        else:
            results.append(ingest_one(db, p, batch_id, archive_dir))
    return results
