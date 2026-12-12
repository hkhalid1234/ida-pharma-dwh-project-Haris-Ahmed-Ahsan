"""Oversampling layer for Phase 3 (EET): synthesises incremental monthly batches and IoT streams.

Design rules:
  * Refresh 1 (R01) simulates January 2026; Refresh 2 (R02) simulates February 2026.
  * 03_manufacturer_delivery_data: generates seasonal inbound shipments with sequential ShipmentIDs/SSCC18.
  * 04_warehouse_data: advances active lots chronologically day-by-day and adds newly replenished lots
    linked to the newly generated InboundShipmentIDs so end-to-end lineage holds across refreshes.
  * 07_iot_streaming_data: generates 3-hourly warehouse-zone telemetry across all 24 zones PLUS
    hourly in-transit GPS/temperature/humidity/shock telemetry for every new delivery in R01/R02.
  * ~0.5% dirty/malformed records are deliberately injected in batch and stream files to exercise
    both batch validation and streaming malformed-record drop counters.
"""
import re
from pathlib import Path

import numpy as np
import pandas as pd

from . import config

DATE_FMT = "%Y-%m-%d"
TS_FMT = "%Y-%m-%dT%H:%M:%SZ"


def _parse(s):
    return pd.to_datetime(s, format="mixed", errors="coerce")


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


def _read_history(raw_dir: Path, stem: str, archive_dir: Path | None = None) -> pd.DataFrame:
    parts = [pd.read_csv(raw_dir / f"{stem}.csv", dtype=str)]
    arch = archive_dir or (raw_dir.parent / "eet_archive")
    if arch.exists():
        parts += [pd.read_csv(p, dtype=str) for p in sorted(arch.glob(f"{stem}__R*.csv"))]
    return pd.concat(parts, ignore_index=True)


def generate_master_changes(hist: pd.DataFrame, refresh_no: int, seed: int | None = None):
    """Refresh 2 updates 3 medicines (SafetyStockDays & PackSize) to trigger SCD Type 2 versioning."""
    plan = config.REFRESH_PLAN[refresh_no]
    if refresh_no != 2:
        return hist.iloc[0:0].copy(), {"rows": 0, "month": plan["month"]}
    rng = np.random.default_rng(seed if seed is not None else 5100)
    ch = hist.sample(n=min(3, len(hist)), random_state=int(rng.integers(1e9))).copy()
    ch["PackSize"] = pd.to_numeric(ch["PackSize"], errors="coerce").fillna(30).astype(int).apply(
        lambda x: x * 2 if x < 100 else x
    )
    ch["SafetyStockDays"] = pd.to_numeric(ch["SafetyStockDays"], errors="coerce").fillna(30).astype(int) + 7
    ch["EffectiveFromDate"] = pd.Timestamp(plan["month"]).strftime(DATE_FMT)
    return ch.reset_index(drop=True), {"rows": len(ch), "month": plan["month"]}


def generate_delivery(hist: pd.DataFrame, refresh_no: int, seed: int | None = None):
    plan = config.REFRESH_PLAN[refresh_no]
    rng = np.random.default_rng(seed if seed is not None else 5200 + refresh_no)
    month = pd.Timestamp(plan["month"])
    d = hist.copy()
    d["_dd"] = _parse(d["ActualDeliveryDate"])
    d = d[d["_dd"].notna() & d["MedicineID"].notna() & (pd.to_numeric(d["ShippedQuantityPacks"], errors="coerce") > 0)]

    monthly_avg = d.groupby(d["_dd"].dt.to_period("M")).size().mean()
    same_mo = d[d["_dd"].dt.month == month.month]
    season = (same_mo.groupby(same_mo["_dd"].dt.to_period("M")).size().mean() / monthly_avg) if len(same_mo) else 1.0
    n = max(8, int(round(monthly_avg * plan["delivery_growth"] * season)))
    pool = same_mo if len(same_mo) >= n else d
    s = pool.sample(n=n, replace=True, random_state=int(rng.integers(1e9))).copy().reset_index(drop=True)

    days_in_mo = month.days_in_month
    new_disp = month + pd.to_timedelta(rng.integers(0, max(1, days_in_mo - 4), n), unit="D")
    orig_disp = _parse(s["DispatchDate"]).fillna(_parse(s["ActualDeliveryDate"]))
    shift = new_disp - orig_disp.values
    for col in ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]:
        if col in s.columns:
            s[col] = (_parse(s[col]) + shift).dt.strftime(DATE_FMT)

    prefix_shp, top_shp, w_shp = _max_suffix(hist["ShipmentID"])
    _, top_sscc, w_sscc = _max_suffix(hist["SSCC18"].astype(str))
    _, top_seal, w_seal = _max_suffix(hist["SealNumber"])
    s["ShipmentID"] = [f"{prefix_shp}{top_shp + 1 + i:0{w_shp}d}" for i in range(n)]
    s["ShipmentLineNumber"] = 1
    s["SSCC18"] = [f"{top_sscc + 1 + i:0{w_sscc}d}" for i in range(n)]
    s["SealNumber"] = [f"SEAL-{top_seal + 1 + i:0{w_seal}d}" for i in range(n)]

    shipped = pd.to_numeric(s["ShippedQuantityPacks"], errors="coerce").fillna(5000).clip(lower=100)
    new_ship = np.maximum(100, np.round(shipped * rng.normal(1.0, 0.10, n))).astype(int)
    dmg = np.where(rng.random(n) < 0.08, rng.integers(5, 60, n), 0)
    short = np.where(rng.random(n) < 0.05, rng.integers(5, 40, n), 0)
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

    # Inject 1 malformed row to verify staging quality gate
    if len(s) >= 6:
        bad_idx = int(rng.integers(0, len(s)))
        s.loc[bad_idx, "ShippedQuantityPacks"] = -1
    return s, {"rows": len(s), "month": plan["month"], "season_factor": round(float(season), 3)}


def generate_warehouse(hist: pd.DataFrame, refresh_no: int, new_deliveries: pd.DataFrame | None = None,
                       seed: int | None = None):
    plan = config.REFRESH_PLAN[refresh_no]
    rng = np.random.default_rng(seed if seed is not None else 5300 + refresh_no)
    month = pd.Timestamp(plan["month"])
    days_in_mo = month.days_in_month

    d = hist.copy()
    d["_sd"] = _parse(d["SnapshotDate"])
    d = d[d["_sd"].notna() & d["MedicineID"].notna() & (pd.to_numeric(d["ClosingQuantityPacks"], errors="coerce") >= 0)]

    last_sd = d["_sd"].max()
    latest = d[d["_sd"] == last_sd].copy()
    latest["_cl"] = pd.to_numeric(latest["ClosingQuantityPacks"], errors="coerce").fillna(0).astype(int)
    active = latest[(latest["_cl"] > 0) & (latest["InventoryStatus"] != "Expired")].copy()
    if active.empty:
        active = latest.copy()

    # Create replenished lots tied directly to the newly generated inbound deliveries (if supplied)
    if new_deliveries is not None and len(new_deliveries):
        valid_deliv = new_deliveries[pd.to_numeric(new_deliveries["ShippedQuantityPacks"], errors="coerce") > 0].copy()
        n_new = min(len(valid_deliv), 24)
        deliv_sample = valid_deliv.head(n_new).reset_index(drop=True)
        repl = latest.sample(n=n_new, replace=True, random_state=int(rng.integers(1e9))).copy().reset_index(drop=True)
        prefix_lot, top_lot, w_lot = _max_suffix(hist["WarehouseLotID"])
        repl["WarehouseLotID"] = [f"{prefix_lot}{top_lot + 1 + i:0{w_lot}d}" for i in range(n_new)]
        repl["InboundShipmentID"] = deliv_sample["ShipmentID"].values
        repl["InboundShipmentLineNumber"] = deliv_sample["ShipmentLineNumber"].astype(str).values
        repl["ProductionBatchID"] = deliv_sample["ProductionBatchID"].values
        repl["MedicineID"] = deliv_sample["MedicineID"].values
        repl["GTIN14"] = deliv_sample["GTIN14"].values
        repl["WarehouseID"] = deliv_sample["DestinationWarehouseID"].values
        repl["WarehouseName"] = deliv_sample["DestinationWarehouseName"].values
        is_cold = deliv_sample["ColdChainRequiredFlag"].astype(str).str.upper() == "Y"
        repl["StorageCondition"] = np.where(is_cold, "2-8 C", "15-25 C")
        repl["StorageZoneID"] = [
            f"{wid}-{'COLD' if c else 'AMB'}-{int(rng.integers(1, 3)):02d}"
            for wid, c in zip(repl["WarehouseID"], is_cold)
        ]
        exp_days = rng.integers(360, 720, n_new)
        repl["BatchExpiryDate"] = [(month + pd.Timedelta(days=int(ed))).strftime(DATE_FMT) for ed in exp_days]
        repl["ClosingQuantityPacks"] = pd.to_numeric(deliv_sample["ReceivedQuantityPacks"], errors="coerce").fillna(4000).astype(int)
        repl["AvailableQuantityPacks"] = repl["ClosingQuantityPacks"]
        repl["QuarantineQuantityPacks"] = 0
        repl["InventoryStatus"] = "Available"
        repl["_cl"] = repl["ClosingQuantityPacks"]
        active = pd.concat([active, repl], ignore_index=True)

    lot_closing = active["_cl"].values.astype(int).copy()
    lot_bin_cap = pd.to_numeric(active["AllocatedBinCapacityPacks"], errors="coerce").fillna(8000).values.astype(int)
    lot_exp_dt = _parse(active["BatchExpiryDate"])
    lot_storage = active["StorageCondition"].astype(str).values

    daily_frames = []
    for day_offset in range(days_in_mo):
        cur_dt = month + pd.Timedelta(days=day_offset)
        day_df = active.drop(columns=["_sd", "_cl"]).copy().reset_index(drop=True)
        day_df["SnapshotDate"] = cur_dt.strftime(DATE_FMT)
        dte = (lot_exp_dt.reset_index(drop=True) - cur_dt).dt.days.fillna(365).clip(lower=0).astype(int)
        day_df["DaysToExpiry"] = dte

        opening = lot_closing.copy()
        recv = np.zeros(len(day_df), dtype=int)
        daily_draw_max = np.where(lot_storage == "2-8 C", 40, np.where(dte <= 180, 50, 110))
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
        day_df["DamagedQuantityPacks"] = np.where(rng.random(len(day_df)) < 0.004, rng.integers(1, 12, len(day_df)), 0)
        day_df["ClosingQuantityPacks"] = closing
        day_df["QuarantineQuantityPacks"] = np.where(day_df["InventoryStatus"] == "Quarantined", closing, 0)
        day_df["AvailableQuantityPacks"] = np.maximum(0, closing - day_df["QuarantineQuantityPacks"].astype(int))
        day_df["StockoutFlag"] = np.where(closing == 0, "Y", "N")
        day_df["NearExpiryFlag"] = np.where((dte > 0) & (dte <= 180), "Y", "N")
        day_df["InventoryStatus"] = np.where(
            dte == 0, "Expired",
            np.where(closing == 0, "Depleted",
                     np.where(dte <= 180, "Near expiry",
                              np.where(day_df["QuarantineQuantityPacks"].astype(int) > 0, "Quarantined", "Available")))
        )
        day_df["FEFOComplianceFlag"] = np.where(rng.random(len(day_df)) < 0.035, "N", "Y")
        day_df["AllocatedBinCapacityPacks"] = lot_bin_cap
        daily_frames.append(day_df[(opening + recv) > 0])

    out = pd.concat(daily_frames, ignore_index=True)
    prefix_inv, top_inv, w_inv = _max_suffix(hist["InventorySnapshotID"])
    out["InventorySnapshotID"] = [f"{prefix_inv}{top_inv + 1 + i:0{w_inv}d}" for i in range(len(out))]

    # Inject ~0.5% dirty rows
    k = max(1, int(len(out) * config.DIRTY_RATE))
    idx = rng.choice(len(out), size=k, replace=False)
    third = max(1, k // 3)
    out.loc[idx[:third], "ClosingQuantityPacks"] = -10
    out.loc[idx[third:2 * third], "MedicineID"] = None
    out.loc[idx[2 * third:], "SnapshotDate"] = "13/45/2026"
    return out, {"rows": len(out), "month": plan["month"], "days": days_in_mo}


READING_COLS = ["TemperatureC", "RelativeHumidityPct", "ShockG", "DataLatencySeconds", "DoorOpenFlag",
                "TemperatureBreachFlag", "HumidityBreachFlag", "ThresholdBreachFlag", "AlertSeverity", "ReadingQuality"]


def _reading_pool(hist: pd.DataFrame) -> pd.DataFrame:
    """Clean past readings to resample from (drops the dirty rows we injected in earlier refreshes)."""
    p = hist.copy()
    t = pd.to_numeric(p["TemperatureC"], errors="coerce")
    h = pd.to_numeric(p["RelativeHumidityPct"], errors="coerce")
    ok = t.between(-40, 60) & h.between(0, 100) & _parse(p["EventTimestampUTC"]).notna()
    ok &= pd.to_numeric(p["DataLatencySeconds"], errors="coerce").notna() & pd.to_numeric(p["ShockG"], errors="coerce").notna()
    p = p[ok].copy()
    p["_tmax"] = pd.to_numeric(p["StorageMaxTempC"], errors="coerce")
    return p


def _sample_readings(src: pd.DataFrame, n: int, rng) -> pd.DataFrame:
    s = src.iloc[rng.integers(0, len(src), n)][READING_COLS].reset_index(drop=True)
    for c in ("TemperatureC", "RelativeHumidityPct", "ShockG"):
        s[c] = pd.to_numeric(s[c]).round(3 if c == "ShockG" else 2)
    s["DataLatencySeconds"] = pd.to_numeric(s["DataLatencySeconds"]).astype(int)
    return s


def generate_iot_stream(hist: pd.DataFrame, refresh_no: int, new_deliveries: pd.DataFrame | None = None,
                        seed: int | None = None):
    """Generate both WarehouseZone (3-hourly across 24 zones) and Shipment (hourly in-transit) IoT events."""
    plan = config.REFRESH_PLAN[refresh_no]
    rng = np.random.default_rng(seed if seed is not None else 5400 + refresh_no)
    month = pd.Timestamp(plan["month"])
    days_in_mo = month.days_in_month
    interval_h = plan.get("iot_interval_hours", 3)

    # 1. Warehouse zone loggers (24 fixed zones; exclude prior corrupted rows)
    hist_valid = hist[hist["DeviceID"].notna() & (hist["DeviceID"].astype(str).str.strip() != "")].copy()
    wh_zones = (
        hist_valid[hist_valid["AssetType"] == "WarehouseZone"][
            ["DeviceID", "DeviceType", "AssetType", "WarehouseID", "StorageZoneID",
             "Latitude", "Longitude", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct", "SourceStream"]
        ]
        .drop_duplicates("DeviceID")
        .reset_index(drop=True)
    )
    pool = _reading_pool(hist_valid)
    seq_max = pd.to_numeric(hist_valid.groupby("DeviceID")["EventSequenceNumber"].max(), errors="coerce").fillna(1000).to_dict()

    wh_rows = []
    zone_timestamps = pd.date_range(month, month + pd.Timedelta(days=days_in_mo) - pd.Timedelta(hours=interval_h), freq=f"{interval_h}h")
    n_ts = len(zone_timestamps)
    for _, z in wh_zones.iterrows():
        did = z["DeviceID"]
        base_seq = int(seq_max.get(did, 1000))
        tmin = float(z["StorageMinTempC"])
        tmax = float(z["StorageMaxTempC"])
        hmax = float(z["MaxHumidityPct"])
        # readings are resampled from this logger's own history, so the share of temperature and
        # humidity breaches in a new month stays the same as in 2023-2025 (about 0.3-0.5% of readings)
        r = _sample_readings(pool[(pool["AssetType"] == "WarehouseZone") & (pool["DeviceID"] == did)], n_ts, rng)
        temps, hums, shock, door = r["TemperatureC"].values, r["RelativeHumidityPct"].values, r["ShockG"].values, r["DoorOpenFlag"].values
        lat_sec = r["DataLatencySeconds"].values
        late_flag = np.where(lat_sec > 90, "Y", "N")
        ing_ts = zone_timestamps + pd.to_timedelta(lat_sec, unit="s")
        batt = np.round(np.clip(97.0 - refresh_no * 1.1 - rng.uniform(0, 3.0, n_ts), 80.0, 100.0), 1)
        sig = rng.integers(-88, -45, n_ts)

        wh_rows.append(pd.DataFrame({
            "DeviceID": did,
            "DeviceType": z["DeviceType"],
            "AssetType": "WarehouseZone",
            "ShipmentID": "",
            "SSCC18": "",
            "WarehouseID": z["WarehouseID"],
            "StorageZoneID": z["StorageZoneID"],
            "EventTimestampUTC": zone_timestamps.strftime(TS_FMT),
            "IngestionTimestampUTC": ing_ts.strftime(TS_FMT),
            "EventSequenceNumber": np.arange(base_seq + 1, base_seq + 1 + n_ts),
            "TemperatureC": temps,
            "RelativeHumidityPct": hums,
            "Latitude": z["Latitude"],
            "Longitude": z["Longitude"],
            "DoorOpenFlag": door,
            "ShockG": shock,
            "BatteryLevelPct": batt,
            "SignalStrengthDbm": sig,
            "StorageMinTempC": int(tmin),
            "StorageMaxTempC": int(tmax),
            "MaxHumidityPct": int(hmax),
            "TemperatureBreachFlag": r["TemperatureBreachFlag"].values,
            "HumidityBreachFlag": r["HumidityBreachFlag"].values,
            "ThresholdBreachFlag": r["ThresholdBreachFlag"].values,
            "AlertSeverity": r["AlertSeverity"].values,
            "ReadingQuality": r["ReadingQuality"].values,
            "DataLatencySeconds": lat_sec,
            "LateArrivalFlag": late_flag,
            "SourceStream": z["SourceStream"],
        }))

    # 2. In-transit shipment GPS + cold-chain loggers for newly generated deliveries
    trn_rows = []
    if new_deliveries is not None and len(new_deliveries):
        valid_deliv = new_deliveries[pd.to_numeric(new_deliveries["ShippedQuantityPacks"], errors="coerce") > 0].copy()
        trn_prefix, trn_top, trn_w = _max_suffix(hist_valid.loc[hist_valid["AssetType"] == "Shipment", "DeviceID"])
        wh_coords = (
            wh_zones.groupby("WarehouseID")[["Latitude", "Longitude"]].first().to_dict("index")
        )
        for i, row in enumerate(valid_deliv.itertuples(index=False)):
            did = f"{trn_prefix}{trn_top + 1 + i:0{trn_w}d}"
            disp_dt = pd.Timestamp(row.DispatchDate)
            hrs = int(max(12, min(144, int(float(row.TransitHours)))))
            step_h = 2 if hrs > 48 else 1
            ev_ts = pd.date_range(disp_dt, disp_dt + pd.Timedelta(hours=hrs), freq=f"{step_h}h")
            m = len(ev_ts)
            is_cold = str(row.ColdChainRequiredFlag).upper() == "Y"
            tmin, tmax, hmax = (2, 8, 75) if is_cold else (15, 25, 65)
            # same idea for trucks and flights: resample past in-transit readings of the same thermal band
            band = pool[(pool["AssetType"] == "Shipment") & (pool["_tmax"] == tmax)]
            r = _sample_readings(band if len(band) else pool[pool["AssetType"] == "Shipment"], m, rng)
            temps, hums, shock = r["TemperatureC"].values, r["RelativeHumidityPct"].values, r["ShockG"].values
            lat_sec = r["DataLatencySeconds"].values
            ing_ts = ev_ts + pd.to_timedelta(lat_sec, unit="s")
            dest_xy = wh_coords.get(row.DestinationWarehouseID, {"Latitude": "40.6023", "Longitude": "-75.4714"})
            trn_rows.append(pd.DataFrame({
                "DeviceID": did,
                "DeviceType": "Multi-sensor GPS logger",
                "AssetType": "Shipment",
                "ShipmentID": row.ShipmentID,
                "SSCC18": str(row.SSCC18),
                "WarehouseID": "",
                "StorageZoneID": "",
                "EventTimestampUTC": ev_ts.strftime(TS_FMT),
                "IngestionTimestampUTC": ing_ts.strftime(TS_FMT),
                "EventSequenceNumber": np.arange(1, m + 1),
                "TemperatureC": temps,
                "RelativeHumidityPct": hums,
                "Latitude": dest_xy["Latitude"],
                "Longitude": dest_xy["Longitude"],
                "DoorOpenFlag": r["DoorOpenFlag"].values,
                "ShockG": shock,
                "BatteryLevelPct": np.round(np.linspace(99.5, 91.0, m), 1),
                "SignalStrengthDbm": rng.integers(-92, -52, m),
                "StorageMinTempC": tmin,
                "StorageMaxTempC": tmax,
                "MaxHumidityPct": hmax,
                "TemperatureBreachFlag": r["TemperatureBreachFlag"].values,
                "HumidityBreachFlag": r["HumidityBreachFlag"].values,
                "ThresholdBreachFlag": r["ThresholdBreachFlag"].values,
                "AlertSeverity": r["AlertSeverity"].values,
                "ReadingQuality": r["ReadingQuality"].values,
                "DataLatencySeconds": lat_sec,
                "LateArrivalFlag": np.where(lat_sec > 90, "Y", "N"),
                "SourceStream": "mqtt/pharma/transport/telemetry",
            }))

    out = pd.concat(wh_rows + trn_rows, ignore_index=True)
    prefix_id, top_id, w_id = _max_suffix(hist["SensorReadingID"])
    out.insert(0, "SensorReadingID", [f"{prefix_id}{top_id + 1 + i:0{w_id}d}" for i in range(len(out))])

    # Inject ~0.5% malformed stream records to exercise streaming quality gate
    k = max(2, int(len(out) * config.DIRTY_RATE))
    idx = rng.choice(len(out), size=k, replace=False)
    third = max(1, k // 3)
    out.loc[idx[:third], "DeviceID"] = None
    out.loc[idx[third:2 * third], "TemperatureC"] = 999.0
    out.loc[idx[2 * third:], "EventTimestampUTC"] = "BAD-TIMESTAMP"

    return out, {
        "rows": len(out),
        "warehouse_zone_rows": sum(len(x) for x in wh_rows),
        "shipment_rows": sum(len(x) for x in trn_rows),
        "month": plan["month"],
    }


def generate_all(raw_dir: Path, out_dir: Path, refresh_no: int, archive_dir: Path | None = None) -> dict:
    """Generate coordinated R01/R02 files so delivery -> warehouse -> IoT lineage matches across sources."""
    out_dir.mkdir(parents=True, exist_ok=True)
    stats = {}

    # 1. Master data
    h_master = _read_history(raw_dir, "01_master_data", archive_dir)
    df_m, st_m = generate_master_changes(h_master, refresh_no)
    p_m = out_dir / f"01_master_data__R{refresh_no:02d}.csv"
    df_m.to_csv(p_m, index=False)
    st_m.update({"source": "01_master_data", "file": p_m.name, "historical_rows": len(h_master)})
    stats["01_master_data"] = st_m

    # 2. Manufacturer delivery
    h_deliv = _read_history(raw_dir, "03_manufacturer_delivery_data", archive_dir)
    df_d, st_d = generate_delivery(h_deliv, refresh_no)
    p_d = out_dir / f"03_manufacturer_delivery_data__R{refresh_no:02d}.csv"
    df_d.to_csv(p_d, index=False)
    st_d.update({"source": "03_manufacturer_delivery_data", "file": p_d.name, "historical_rows": len(h_deliv)})
    stats["03_manufacturer_delivery_data"] = st_d

    # 3. Warehouse snapshots (linked to new deliveries)
    h_wh = _read_history(raw_dir, "04_warehouse_data", archive_dir)
    df_w, st_w = generate_warehouse(h_wh, refresh_no, new_deliveries=df_d)
    p_w = out_dir / f"04_warehouse_data__R{refresh_no:02d}.csv"
    df_w.to_csv(p_w, index=False)
    st_w.update({"source": "04_warehouse_data", "file": p_w.name, "historical_rows": len(h_wh)})
    stats["04_warehouse_data"] = st_w

    # 4. IoT telemetry stream (warehouse zones + new in-transit shipments)
    h_iot = _read_history(raw_dir, "07_iot_streaming_data", archive_dir)
    df_i, st_i = generate_iot_stream(h_iot, refresh_no, new_deliveries=df_d)
    p_i = out_dir / f"07_iot_streaming_data__R{refresh_no:02d}.csv"
    df_i.to_csv(p_i, index=False)
    st_i.update({"source": "07_iot_streaming_data", "file": p_i.name, "historical_rows": len(h_iot)})
    stats["07_iot_streaming_data"] = st_i

    return stats
