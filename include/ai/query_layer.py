"""OLAP optimisation, Hive-partitioned Parquet archive, multi-fact benchmarking, and storage telemetry."""
import re
import shutil
import time
from pathlib import Path

import pandas as pd

from . import config
from .ingestion import now
from .warehouse import _statements

AGG_SQL = config.SQL_DIR / "aggregates.sql"
IDX_SQL = config.SQL_DIR / "indexes.sql"
QRY_SQL = config.SQL_DIR / "queries.sql"


def _parse_queries() -> dict[tuple[str, str], str]:
    out, cur, buf = {}, None, []
    for line in QRY_SQL.read_text(encoding="utf-8").splitlines():
        m = re.match(r"--\s*name:\s*(\S+)\s*\|\s*(\S+)", line)
        if m:
            if cur:
                out[cur] = "\n".join(buf).strip()
            cur, buf = (m.group(1), m.group(2)), []
        elif cur and not line.strip().startswith("--"):
            buf.append(line)
    if cur:
        out[cur] = "\n".join(buf).strip()
    return out


def optimise(wh, parquet_dir: Path | None = None) -> dict:
    for stmt in _statements(AGG_SQL.read_text(encoding="utf-8")):
        wh.execute(stmt)
    for stmt in _statements(IDX_SQL.read_text(encoding="utf-8")):
        wh.execute(stmt)
    pstats = {}
    if parquet_dir and hasattr(wh, "con") and wh.__class__.__name__ == "DuckWarehouse":
        partitions = [
            ("FactWarehouseInventory", "Year", "SnapshotDateKey"),
            ("FactIoTTelemetry", "Year", "EventDateKey"),
            ("FactPharmacySales", "Year", "SalesDateKey"),
        ]
        for fact, pcol, dk in partitions:
            sub = parquet_dir / fact
            if sub.exists():
                shutil.rmtree(sub)
            sub.mkdir(parents=True, exist_ok=True)
            wh.execute(
                f"COPY (SELECT f.*, d.{pcol} AS {pcol} FROM {fact} f "
                f"JOIN DimDate d ON d.DateKey = f.{dk}) "
                f"TO '{sub.as_posix()}' (FORMAT PARQUET, PARTITION_BY ({pcol}))"
            )
            pstats[fact] = sum(1 for _ in sub.rglob("*.parquet"))
    return {"agg_sku360": int(wh.query("SELECT COUNT(*) AS n FROM AggEnterpriseSku360Monthly")["n"][0]),
            "agg_loc_bal": int(wh.query("SELECT COUNT(*) AS n FROM AggEnterpriseLocationBalance")["n"][0]),
            "agg_trace": int(wh.query("SELECT COUNT(*) AS n FROM AggEnterpriseTraceability")["n"][0]),
            "parquet_files": pstats}


def _norm(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    for c in df.columns:
        if pd.api.types.is_numeric_dtype(df[c]):
            df[c] = df[c].astype(float).round(2)
    return df.reset_index(drop=True)


def run_benchmark(wh, db, run_id: str, repeats: int = 3) -> dict:
    queries = _parse_queries()
    names = sorted({q for q, _ in queries})
    avg_ms, mismatches = {}, []
    for qname in names:
        results = {}
        for var in ("base", "opt"):
            sql = queries[(qname, var)]
            times = []
            for _ in range(repeats):
                t0 = time.perf_counter()
                df = wh.query(sql)
                times.append((time.perf_counter() - t0) * 1000.0)
            ms = round(sum(times) / len(times), 3)
            avg_ms[f"{qname}|{var}"] = ms
            results[var] = df
            db.execute(
                "INSERT INTO ops_query_log VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph},{ph})",
                (run_id, qname, var, ms, len(df), "success", None, now()),
            )
        try:
            pd.testing.assert_frame_equal(_norm(results["base"]), _norm(results["opt"]), check_dtype=False, rtol=1e-2)
        except AssertionError as e:
            mismatches.append((qname, str(e)[:300]))
    return {"avg_ms": avg_ms, "mismatches": mismatches}


def collect_storage_metrics(db, wh, pg_dsn: str | None = None, duckdb_path: str | None = None) -> list[dict]:
    ts = now()
    rows = []

    def add(layer, obj, rc, mb, mn=None, mx=None):
        rows.append({"layer": layer, "object": obj, "rows": int(rc), "mb": round(float(mb), 4), "min": mn, "max": mx})
        db.execute(
            "INSERT INTO ops_storage_metrics VALUES ({ph},{ph},{ph},{ph},{ph},{ph},{ph})",
            (ts, layer, obj, int(rc), round(float(mb), 4), mn, mx),
        )

    for tbl in config.SOURCES.values():
        try:
            rc = int(db.read_df(f"SELECT COUNT(*) AS n FROM {tbl}")["n"][0])
            mb = 0.0
            if not db.is_sqlite and pg_dsn:
                sz = db.read_df("SELECT pg_total_relation_size({ph}) / 1048576.0 AS mb", (tbl,))
                mb = float(sz["mb"][0])
            add("staging", tbl, rc, mb)
        except Exception:
            pass

    fact_dates = [
        ("FactManufacturing", "OrderDateKey"),
        ("FactManufacturerDelivery", "ActualDeliveryDateKey"),
        ("FactWarehouseInventory", "SnapshotDateKey"),
        ("FactIoTTelemetry", "EventDateKey"),
        ("FactPharmacySales", "SalesDateKey"),
        ("FactHospitalDemand", "MonthDateKey"),
    ]
    for tbl, dk in fact_dates:
        df = wh.query(
            f"SELECT COUNT(*) AS n, MIN(d.FullDate) AS mn, MAX(d.FullDate) AS mx "
            f"FROM {tbl} f LEFT JOIN DimDate d ON d.DateKey = f.{dk}"
        )
        rc = int(df["n"][0])
        add("warehouse", tbl, rc, rc * 0.00025, str(df["mn"][0])[:10], str(df["mx"][0])[:10])

    for tbl in ("DimMedicine", "DimWarehouse", "DimDevice", "DimPharmacy", "DimHospital",
                "AggEnterpriseSku360Monthly", "AggEnterpriseLocationBalance", "AggEnterpriseTraceability"):
        try:
            rc = int(wh.query(f"SELECT COUNT(*) AS n FROM {tbl}")["n"][0])
            add("warehouse", tbl, rc, rc * 0.00015)
        except Exception:
            pass

    if duckdb_path and Path(duckdb_path).exists():
        add("warehouse_file", "ai_mart.duckdb", 0, Path(duckdb_path).stat().st_size / 1048576.0)
    return rows
