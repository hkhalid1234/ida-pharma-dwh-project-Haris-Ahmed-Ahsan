"""Multi-threaded 24/7 real-time & scheduled stream simulator for Phase 4 Bonus (All Integrated / AI).

Uses ThreadPoolExecutor(max_workers=7) across all 7 pharmaceutical cold supply chain feeds:
  Wave 1 (parallel): 01_master_data, 02_manufacturing_data, 03_manufacturer_delivery_data, 06_hospital_demand_data
  Wave 2 (parallel, coordinated with R01/R02 new deliveries): 04_warehouse_data, 05_pharmacy_sales_data, 07_iot_streaming_data

Zero duplicated generator bugs: wraps the validated Phase 1 (SDI), Phase 2 (IER), and Phase 3 (EET)
generators with coordinated archive discovery and per-thread telemetry.
"""
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pandas as pd

from eet import generator as eet_gen
from ier import generator as ier_gen
from sdi import generator as sdi_gen


def _read_history(raw_dir: Path, stem: str, archive_dir: Path | None) -> pd.DataFrame:
    parts = [pd.read_csv(raw_dir / f"{stem}.csv", dtype=str)]
    if archive_dir and archive_dir.exists():
        for p in sorted(archive_dir.glob(f"{stem}__R*.csv")):
            parts.append(pd.read_csv(p, dtype=str))
    return pd.concat(parts, ignore_index=True)


def _run_stream(stem: str, raw_dir: Path, out_dir: Path, refresh_no: int, archive_dir: Path | None, fn) -> tuple[str, dict, pd.DataFrame]:
    t0 = time.perf_counter()
    hist = _read_history(raw_dir, stem, archive_dir)
    df, st = fn(hist)
    path = out_dir / f"{stem}__R{refresh_no:02d}.csv"
    df.to_csv(path, index=False)
    st.update({
        "source": stem,
        "file": path.name,
        "historical_rows": len(hist),
        "elapsed_seconds": round(time.perf_counter() - t0, 3),
        "pct_of_history": round(100.0 * len(df) / max(len(hist), 1), 2),
    })
    return stem, st, df


def simulate_all_streams(raw_dir: Path, out_dir: Path, refresh_no: int,
                         archive_dir: Path | None = None, max_workers: int = 7) -> dict:
    """Generate coordinated monthly + IoT micro-stream delta CSVs concurrently across 7 threads."""
    out_dir.mkdir(parents=True, exist_ok=True)
    stats: dict[str, dict] = {}
    t_start = time.perf_counter()

    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="ai-stream") as pool:
        f_master = pool.submit(_run_stream, "01_master_data", raw_dir, out_dir, refresh_no, archive_dir,
                               lambda h: eet_gen.generate_master_changes(h, refresh_no))
        f_mfg = pool.submit(_run_stream, "02_manufacturing_data", raw_dir, out_dir, refresh_no, archive_dir,
                            lambda h: ier_gen.generate_manufacturing(h, refresh_no))
        f_deliv = pool.submit(_run_stream, "03_manufacturer_delivery_data", raw_dir, out_dir, refresh_no, archive_dir,
                              lambda h: eet_gen.generate_delivery(h, refresh_no))
        f_hosp = pool.submit(_run_stream, "06_hospital_demand_data", raw_dir, out_dir, refresh_no, archive_dir,
                             lambda h: sdi_gen.generate_hospital(h, refresh_no))

        _, st_m, _ = f_master.result()
        _, st_mfg, _ = f_mfg.result()
        _, st_d, df_d = f_deliv.result()
        _, st_h, _ = f_hosp.result()
        stats["01_master_data"] = st_m
        stats["02_manufacturing_data"] = st_mfg
        stats["03_manufacturer_delivery_data"] = st_d
        stats["06_hospital_demand_data"] = st_h

        f_wh = pool.submit(_run_stream, "04_warehouse_data", raw_dir, out_dir, refresh_no, archive_dir,
                           lambda h: eet_gen.generate_warehouse(h, refresh_no, new_deliveries=df_d))
        f_sales = pool.submit(_run_stream, "05_pharmacy_sales_data", raw_dir, out_dir, refresh_no, archive_dir,
                              lambda h: sdi_gen.generate_sales(h, refresh_no))
        f_iot = pool.submit(_run_stream, "07_iot_streaming_data", raw_dir, out_dir, refresh_no, archive_dir,
                            lambda h: eet_gen.generate_iot_stream(h, refresh_no, new_deliveries=df_d))

        for fut in (f_wh, f_sales, f_iot):
            stem, st, _ = fut.result()
            stats[stem] = st

    stats["_summary"] = {
        "max_workers": max_workers,
        "total_wall_seconds": round(time.perf_counter() - t_start, 3),
        "total_rows": sum(v["rows"] for k, v in stats.items() if k != "_summary"),
    }
    return stats
