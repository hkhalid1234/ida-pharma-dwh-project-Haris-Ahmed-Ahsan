"""Oversampling layer for Phase 2 (IER): synthesises incremental monthly batches for all 4 IER sources.

Design rules:
  * Refresh 1 (R01) simulates January 2026; Refresh 2 (R02) simulates February 2026.
  * Manufacturing & Inbound Delivery preserve seasonality, lead-time lags, and cost structures.
  * Warehouse Daily Snapshots advance active non-expired lots day by day through the target month,
    recomputing exact DaysToExpiry, NearExpiryFlag, StockoutFlag, FEFO compliance, and adding newly
    replenished warehouse lots so closing balances, expiry risk buckets, and stockouts evolve realistically.
  * ~0.5% of rows (or 1 record in small tables) are deliberately corrupted to verify the staging quality gate.
"""
import re
from pathlib import Path

import numpy as np
import pandas as pd

from . import config

DATE_FMT = "%Y-%m-%d"


def _parse(s):
    return pd.to_datetime(s, format="mixed", errors="coerce")


def _fmt_date(s: pd.Series) -> pd.Series:
    return s.dt.strftime(DATE_FMT)


def _max_suffix(existing: pd.Series, pattern: str = r"(\d+)$") -> tuple[str, int, int]:
    vals = existing.dropna().astype(str)
    last = vals.iloc[-1]
    m = re.match(r"^(.*?)(\d+)$", last)
    if not m:
        return last + "_", len(vals), 4
    prefix, digits = m.group(1), m.group(2)
    top = max(
        (int(re.search(pattern, v).group(1)) for v in vals if re.search(pattern, v)),
        default=len(vals),
    )
    return prefix, top, len(digits)


def generate_manufacturing(hist: pd.DataFrame, refresh_no: int, seed: int | None = None):
    plan = config.REFRESH_PLAN[refresh_no]
    rng = np.random.default_rng(seed if seed is not None else 4100 + refresh_no)
    month = pd.Timestamp(plan["month"])
    d = hist.copy()
    d["_od"] = _parse(d["OrderDate"])
    d = d[d["_od"].notna() & d["MedicineID"].notna() & (pd.to_numeric(d["PlannedQuantityPacks"], errors="coerce") > 0)]

    monthly_avg = d.groupby(d["_od"].dt.to_period("M")).size().mean()
    same_mo = d[d["_od"].dt.month == month.month]
    season = (same_mo.groupby(same_mo["_od"].dt.to_period("M")).size().mean() / monthly_avg) if len(same_mo) else 1.0
    n = max(4, int(round(monthly_avg * plan["mfg_growth"] * season)))
    pool = same_mo if len(same_mo) >= n else d
    s = pool.sample(n=n, replace=True, random_state=int(rng.integers(1e9))).copy().reset_index(drop=True)

    days_in_mo = month.days_in_month
    new_od = month + pd.to_timedelta(rng.integers(0, days_in_mo, n), unit="D")
    orig_od = _parse(s["OrderDate"])
    shift = new_od - orig_od.values
    for col in ["OrderDate", "PlannedStartDate", "PlannedCompletionDate", "ActualStartDate",
                "ActualCompletionDate", "QualitySampleDate", "BatchReleaseDate", "ExpiryDate"]:
        if col in s.columns:
            dt = _parse(s[col])
            s[col] = _fmt_date(dt + shift)

    # Sequential ManufacturingOrderID and ProductionBatchID
    _, top_mo, w_mo = _max_suffix(hist["ManufacturingOrderID"])
    yr = month.year
    yr2 = yr % 100
    s["ManufacturingOrderID"] = [f"MO-{yr}-{top_mo + 1 + i:0{w_mo}d}" for i in range(n)]
    s["ProductionBatchID"] = [
        f"B{yr2:02d}-{str(pid).strip()}-{top_mo + 1 + i:06d}" for i, pid in enumerate(s["PlantID"])
    ]

    planned = pd.to_numeric(s["PlannedQuantityPacks"], errors="coerce").fillna(10000).clip(lower=100)
    actual = np.maximum(50, np.round(planned * rng.normal(0.985, 0.02, n))).astype(int)
    rejected = np.minimum(actual - 1, np.maximum(0, np.round(actual * rng.uniform(0.005, 0.035, n))).astype(int))
    released = actual - rejected
    s["PlannedQuantityPacks"] = planned.astype(int)
    s["ActualQuantityPacks"] = actual
    s["RejectedQuantityPacks"] = rejected
    s["ReleasedQuantityPacks"] = released
    s["YieldPct"] = np.round(100.0 * released / planned, 2)
    scale = actual / planned
    for col in ["LaborCostUSD", "MaterialCostUSD", "OverheadCostUSD"]:
        if col in s.columns:
            s[col] = np.round(pd.to_numeric(s[col], errors="coerce").fillna(500) * scale, 2)
    s["TotalManufacturingCostUSD"] = np.round(
        s["LaborCostUSD"] + s["MaterialCostUSD"] + s["OverheadCostUSD"], 2
    )
    s["CostPerReleasedPackUSD"] = np.round(s["TotalManufacturingCostUSD"] / np.maximum(1, released), 4)
    s["RecordCreatedTimestampUTC"] = pd.Series(new_od).dt.strftime("%Y-%m-%dT06:00:00Z").values
    s = s.drop(columns=["_od"]).reset_index(drop=True)

    # Deliberate quality defect in 1 row if enough rows
    if len(s) >= 6:
        bad_idx = int(rng.integers(0, len(s)))
        s.loc[bad_idx, "PlannedQuantityPacks"] = -5
    return s, {"rows": len(s), "month": plan["month"], "season_factor": round(float(season), 3)}


def generate_delivery(hist: pd.DataFrame, refresh_no: int, seed: int | None = None):
    plan = config.REFRESH_PLAN[refresh_no]
    rng = np.random.default_rng(seed if seed is not None else 4200 + refresh_no)
    month = pd.Timestamp(plan["month"])
    d = hist.copy()
    d["_dd"] = _parse(d["ActualDeliveryDate"])
    d = d[d["_dd"].notna() & d["MedicineID"].notna() & (pd.to_numeric(d["ShippedQuantityPacks"], errors="coerce") > 0)]

    monthly_avg = d.groupby(d["_dd"].dt.to_period("M")).size().mean()
    same_mo = d[d["_dd"].dt.month == month.month]
    season = (same_mo.groupby(same_mo["_dd"].dt.to_period("M")).size().mean() / monthly_avg) if len(same_mo) else 1.0
    n = max(5, int(round(monthly_avg * plan["mfg_growth"] * season)))
    pool = same_mo if len(same_mo) >= n else d
    s = pool.sample(n=n, replace=True, random_state=int(rng.integers(1e9))).copy().reset_index(drop=True)

    days_in_mo = month.days_in_month
    new_disp = month + pd.to_timedelta(rng.integers(0, max(1, days_in_mo - 3), n), unit="D")
    orig_disp = _parse(s["DispatchDate"]).fillna(_parse(s["ActualDeliveryDate"]))
    shift = new_disp - orig_disp.values
    for col in ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]:
        if col in s.columns:
            s[col] = _fmt_date(_parse(s[col]) + shift)

    prefix_shp, top_shp, w_shp = _max_suffix(hist["ShipmentID"])
    _, top_sscc, w_sscc = _max_suffix(hist["SSCC18"])
    _, top_seal, w_seal = _max_suffix(hist["SealNumber"])
    s["ShipmentID"] = [f"{prefix_shp}{top_shp + 1 + i:0{w_shp}d}" for i in range(n)]
    s["ShipmentLineNumber"] = 1
    s["SSCC18"] = [f"{top_sscc + 1 + i:0{w_sscc}d}" for i in range(n)]
    s["SealNumber"] = [f"SEAL-{top_seal + 1 + i:0{w_seal}d}" for i in range(n)]

    shipped = pd.to_numeric(s["ShippedQuantityPacks"], errors="coerce").fillna(5000).clip(lower=100)
    new_ship = np.maximum(100, np.round(shipped * rng.normal(1.0, 0.10, n))).astype(int)
    dmg = np.where(rng.random(n) < 0.05, rng.integers(5, 60, n), 0)
    short = np.where(rng.random(n) < 0.04, rng.integers(5, 40, n), 0)
    recv = np.maximum(0, new_ship - dmg - short)
    s["ShippedQuantityPacks"] = new_ship
    s["DamagedQuantityPacks"] = dmg
    s["ShortQuantityPacks"] = short
    s["ReceivedQuantityPacks"] = recv
    s["InFullDeliveryFlag"] = np.where((dmg + short) == 0, "Y", "N")
    s["OTIFFlag"] = np.where((s["OnTimeDeliveryFlag"] == "Y") & (s["InFullDeliveryFlag"] == "Y"), "Y", "N")
    s["FreightCostUSD"] = np.round(pd.to_numeric(s["FreightCostUSD"], errors="coerce").fillna(1200) * (new_ship / shipped), 2)
    s["FreightCostPerPackUSD"] = np.round(s["FreightCostUSD"] / np.maximum(1, new_ship), 4)
    s = s.drop(columns=["_dd"]).reset_index(drop=True)

    if len(s) >= 6:
        bad_idx = int(rng.integers(0, len(s)))
        s.loc[bad_idx, "ShippedQuantityPacks"] = -1
    return s, {"rows": len(s), "month": plan["month"], "season_factor": round(float(season), 3)}


def generate_warehouse(hist: pd.DataFrame, refresh_no: int, seed: int | None = None):
    plan = config.REFRESH_PLAN[refresh_no]
    rng = np.random.default_rng(seed if seed is not None else 4300 + refresh_no)
    month = pd.Timestamp(plan["month"])
    days_in_mo = month.days_in_month

    d = hist.copy()
    d["_sd"] = _parse(d["SnapshotDate"])
    d = d[d["_sd"].notna() & d["MedicineID"].notna() & (pd.to_numeric(d["ClosingQuantityPacks"], errors="coerce") >= 0)]

    # Start from the latest snapshot day of active lots (ClosingQuantityPacks > 0 and DaysToExpiry > 0)
    last_sd = d["_sd"].max()
    latest = d[d["_sd"] == last_sd].copy()
    latest["_cl"] = pd.to_numeric(latest["ClosingQuantityPacks"], errors="coerce").fillna(0).astype(int)
    active = latest[(latest["_cl"] > 0) & (latest["InventoryStatus"] != "Expired")].copy()
    if active.empty:
        active = latest.copy()

    # Add replenished lots per month (~24-28 lots matching monthly inbound delivery cadence)
    n_new_lots = min(26, len(latest))
    if n_new_lots > 0:
        repl = latest.sample(n=n_new_lots, replace=True, random_state=int(rng.integers(1e9))).copy()
        prefix_lot, top_lot, w_lot = _max_suffix(hist["WarehouseLotID"])
        repl["WarehouseLotID"] = [f"{prefix_lot}{top_lot + 1 + i:0{w_lot}d}" for i in range(n_new_lots)]
        # Mix normal fresh lots (420-720d) with a few shorter-dated restocks (110-200d)
        exp_days = np.where(rng.random(n_new_lots) < 0.25, rng.integers(110, 200, n_new_lots), rng.integers(420, 720, n_new_lots))
        repl["BatchExpiryDate"] = [
            (month + pd.Timedelta(days=int(ed))).strftime(DATE_FMT) for ed in exp_days
        ]
        repl["ClosingQuantityPacks"] = rng.integers(4200, 7800, n_new_lots)
        repl["AvailableQuantityPacks"] = repl["ClosingQuantityPacks"]
        repl["QuarantineQuantityPacks"] = 0
        repl["InventoryStatus"] = "Available"
        repl["_cl"] = repl["ClosingQuantityPacks"]
        active = pd.concat([active, repl], ignore_index=True)

    # Simulate daily progression across every day of the target month
    lot_closing = active["_cl"].values.astype(int).copy()
    lot_bin_cap = pd.to_numeric(active["AllocatedBinCapacityPacks"], errors="coerce").fillna(8000).values.astype(int)
    lot_exp_dt = _parse(active["BatchExpiryDate"])
    lot_storage = active["StorageCondition"].astype(str).values

    daily_frames = []
    for day_offset in range(days_in_mo):
        cur_dt = month + pd.Timedelta(days=day_offset)
        day_df = active.drop(columns=["_sd", "_cl"]).copy().reset_index(drop=True)
        day_df["SnapshotDate"] = cur_dt.strftime(DATE_FMT)

        # Days remaining to expiry updates chronologically!
        dte = (lot_exp_dt.reset_index(drop=True) - cur_dt).dt.days.fillna(365).clip(lower=0).astype(int)
        day_df["DaysToExpiry"] = dte

        opening = lot_closing.copy()
        recv = np.zeros(len(day_df), dtype=int)
        if day_offset == 0 and n_new_lots > 0:
            recv[-n_new_lots:] = rng.integers(800, 2200, n_new_lots)

        # Cold chain and near-expiry lots draw down more gently; ambient active lots pick at normal velocity
        daily_draw_max = np.where(lot_storage == "2-8 C", 45, np.where(dte <= 180, 55, 115))
        picked = np.minimum(opening + recv, rng.integers(0, daily_draw_max, len(day_df)))
        shipped = picked
        expired_now = np.where((dte == 0) & ((opening + recv - picked) > 0), opening + recv - picked, 0)
        closing = np.maximum(0, opening + recv - picked - expired_now)
        lot_closing = closing

        day_df["OpeningQuantityPacks"] = opening
        day_df["ReceivedQuantityPacks"] = recv
        day_df["PutawayQuantityPacks"] = recv
        day_df["PickedQuantityPacks"] = picked
        day_df["ShippedQuantityPacks"] = shipped
        day_df["ExpiredQuantityPacks"] = expired_now
        day_df["DamagedQuantityPacks"] = np.where(rng.random(len(day_df)) < 0.004, rng.integers(1, 15, len(day_df)), 0)
        day_df["ClosingQuantityPacks"] = closing
        day_df["QuarantineQuantityPacks"] = np.where(day_df["InventoryStatus"] == "Quarantined", closing, 0)
        day_df["AvailableQuantityPacks"] = np.maximum(0, closing - day_df["QuarantineQuantityPacks"].astype(int))
        # same rule as the source file: a lot is only a stockout when nothing is left (closing = 0)
        day_df["StockoutFlag"] = np.where(closing == 0, "Y", "N")
        day_df["NearExpiryFlag"] = np.where((dte > 0) & (dte <= 180), "Y", "N")
        day_df["InventoryStatus"] = np.where(
            dte == 0, "Expired",
            np.where(closing == 0, "Depleted",
                     np.where(dte <= 180, "Near expiry",
                              np.where(day_df["QuarantineQuantityPacks"].astype(int) > 0, "Quarantined", "Available")))
        )
        day_df["FEFOComplianceFlag"] = np.where(rng.random(len(day_df)) < 0.036, "N", "Y")
        day_df["AllocatedBinCapacityPacks"] = lot_bin_cap
        # like the source file, a lot that was already empty before today is no longer snapshotted
        daily_frames.append(day_df[(opening + recv) > 0])

    out = pd.concat(daily_frames, ignore_index=True)
    prefix_inv, top_inv, w_inv = _max_suffix(hist["InventorySnapshotID"])
    out["InventorySnapshotID"] = [f"{prefix_inv}{top_inv + 1 + i:0{w_inv}d}" for i in range(len(out))]
    out = _corrupt_warehouse(out, rng)
    return out, {"rows": len(out), "month": plan["month"], "days": days_in_mo}


def _corrupt_warehouse(df: pd.DataFrame, rng):
    k = max(1, int(len(df) * config.DIRTY_RATE))
    idx = rng.choice(len(df), size=k, replace=False)
    third = max(1, k // 3)
    df = df.copy()
    df.loc[idx[:third], "ClosingQuantityPacks"] = -10
    df.loc[idx[third:2 * third], "MedicineID"] = None
    df.loc[idx[2 * third:], "SnapshotDate"] = "13/45/2026"
    return df


def generate_master_changes(hist: pd.DataFrame, refresh_no: int, seed: int | None = None):
    """Refresh 2 updates 3 medicines (SafetyStockDays & PackSize) to trigger SCD Type 2 versioning."""
    plan = config.REFRESH_PLAN[refresh_no]
    if refresh_no != 2:
        return hist.iloc[0:0].copy(), {"rows": 0, "month": plan["month"]}
    rng = np.random.default_rng(seed if seed is not None else 4400)
    ch = hist.sample(n=min(3, len(hist)), random_state=int(rng.integers(1e9))).copy()
    ch["PackSize"] = ch["PackSize"].astype(int).apply(lambda x: x * 2 if x < 100 else x)
    ch["SafetyStockDays"] = pd.to_numeric(ch["SafetyStockDays"], errors="coerce").fillna(30).astype(int) + 7
    ch["EffectiveFromDate"] = pd.Timestamp(plan["month"]).strftime(DATE_FMT)
    return ch.reset_index(drop=True), {"rows": len(ch), "month": plan["month"]}


GENERATORS = {
    "02_manufacturing_data": generate_manufacturing,
    "03_manufacturer_delivery_data": generate_delivery,
    "04_warehouse_data": generate_warehouse,
    "01_master_data": generate_master_changes,
}


def generate_one(stem: str, raw_dir: Path, out_dir: Path, refresh_no: int) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    hist = _read_history(raw_dir, stem)
    df, st = GENERATORS[stem](hist, refresh_no)
    path = out_dir / f"{stem}__R{refresh_no:02d}.csv"
    df.to_csv(path, index=False)
    st.update({
        "source": stem,
        "file": path.name,
        "historical_rows": len(hist),
        "pct_of_history": round(100 * len(df) / max(len(hist), 1), 2),
    })
    return st


def generate_all(raw_dir: Path, out_dir: Path, refresh_no: int) -> dict:
    return {stem: generate_one(stem, raw_dir, out_dir, refresh_no) for stem in GENERATORS}


def _read_history(raw_dir: Path, stem: str) -> pd.DataFrame:
    parts = [pd.read_csv(raw_dir / f"{stem}.csv", dtype=str)]
    arch = raw_dir.parent / "ier_archive"
    if arch.exists():
        parts += [pd.read_csv(p, dtype=str) for p in sorted(arch.glob(f"{stem}__R*.csv"))]
    return pd.concat(parts, ignore_index=True)
