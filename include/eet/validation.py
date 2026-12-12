"""Data-quality gate between staging and the EET warehouse (batch + IoT telemetry stream).
Rejected rows are recorded in stg_rejects with explicit rule codes and excluded from transformations.
"""
import pandas as pd

from .db import Db
from .ingestion import now

REQUIRED = {
    "stg_eet_master_data": ["MedicineID", "PackSize"],
    "stg_eet_delivery": [
        "ShipmentID", "ShipmentLineNumber", "MedicineID", "OriginPlantID",
        "DestinationWarehouseID", "CarrierID", "DispatchDate", "ActualDeliveryDate",
        "ShippedQuantityPacks", "ReceivedQuantityPacks",
    ],
    "stg_eet_warehouse": [
        "InventorySnapshotID", "SnapshotDate", "WarehouseLotID", "MedicineID",
        "WarehouseID", "ClosingQuantityPacks", "DaysToExpiry",
    ],
    "stg_iot_telemetry": [
        "SensorReadingID", "DeviceID", "DeviceType", "AssetType",
        "EventTimestampUTC", "TemperatureC", "RelativeHumidityPct",
        "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
    ],
}

PK = {
    "stg_eet_master_data": ["MedicineID"],
    "stg_eet_delivery": ["ShipmentID", "ShipmentLineNumber"],
    "stg_eet_warehouse": ["InventorySnapshotID"],
    "stg_iot_telemetry": ["SensorReadingID"],
}


def _blank(s: pd.Series) -> pd.Series:
    return s.isna() | (s.astype(str).str.strip() == "")


def _bad_date(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, format="mixed", errors="coerce").isna()


def rules_for(table: str, df: pd.DataFrame) -> dict[str, pd.Series]:
    num = lambda c: pd.to_numeric(df[c], errors="coerce")
    if table == "stg_iot_telemetry":
        temp = num("TemperatureC")
        hum = num("RelativeHumidityPct")
        return {
            "reading_id_not_null": _blank(df["SensorReadingID"]),
            "device_not_null": _blank(df["DeviceID"]),
            "valid_event_timestamp": _bad_date(df["EventTimestampUTC"]),
            "temperature_physical_range": temp.isna() | (temp < -40) | (temp > 60),
            "humidity_physical_range": hum.isna() | (hum < 0) | (hum > 100),
            "duplicate_in_batch": df.duplicated("SensorReadingID", keep="first"),
        }
    if table == "stg_eet_warehouse":
        return {
            "sku_not_null": _blank(df["MedicineID"]),
            "warehouse_not_null": _blank(df["WarehouseID"]),
            "valid_snapshot_date": _bad_date(df["SnapshotDate"]),
            "closing_non_negative": ~(num("ClosingQuantityPacks") >= 0),
            "days_to_expiry_non_negative": ~(num("DaysToExpiry") >= 0),
            "duplicate_in_batch": df.duplicated("InventorySnapshotID", keep="first"),
        }
    if table == "stg_eet_delivery":
        return {
            "sku_not_null": _blank(df["MedicineID"]),
            "warehouse_not_null": _blank(df["DestinationWarehouseID"]),
            "valid_delivery_date": _bad_date(df["ActualDeliveryDate"]),
            "shipped_positive": ~(num("ShippedQuantityPacks") > 0),
            "received_non_negative": ~(num("ReceivedQuantityPacks") >= 0),
            "duplicate_in_batch": df.duplicated(["ShipmentID", "ShipmentLineNumber"], keep="first"),
        }
    return {
        "sku_not_null": _blank(df["MedicineID"]),
        "pack_size_positive": ~(num("PackSize") > 0),
        "duplicate_in_batch": df.duplicated("MedicineID", keep="first"),
    }


def _record_keys(df: pd.DataFrame, pk_cols: list[str]) -> pd.Series:
    if len(pk_cols) == 1:
        return df[pk_cols[0]].astype(str)
    return df[pk_cols].astype(str).agg("|".join, axis=1)


def validate_batch(db: Db, batch_id: str) -> dict:
    summary = {}
    for table, pk_cols in PK.items():
        df = db.read_df(f"SELECT * FROM {table} WHERE batch_id={{ph}}", (batch_id,))
        if df.empty:
            summary[table] = {"rows": 0, "rejected": 0, "by_rule": {}}
            continue
        missing = [c for c in REQUIRED[table] if c not in df.columns]
        if missing:
            raise ValueError(f"{table}: required columns missing from source: {missing}")
        db.execute("DELETE FROM stg_rejects WHERE batch_id={ph} AND source_table={ph}", (batch_id, table))
        rejected, by_rule = pd.Series(False, index=df.index), {}
        keys = _record_keys(df, pk_cols)
        for rule, mask in rules_for(table, df).items():
            first_hit = mask & ~rejected
            if first_hit.any():
                by_rule[rule] = int(first_hit.sum())
                out = pd.DataFrame({
                    "batch_id": batch_id,
                    "source_table": table,
                    "record_key": keys.loc[first_hit].values,
                    "rule": rule,
                    "rejected_at": now(),
                })
                db.bulk_insert("stg_rejects", out)
            rejected |= mask
        summary[table] = {"rows": len(df), "rejected": int(rejected.sum()), "by_rule": by_rule}
    return summary


def clean_batch(db: Db, table: str, batch_id: str) -> pd.DataFrame:
    df = db.read_df(f"SELECT * FROM {table} WHERE batch_id={{ph}}", (batch_id,))
    if df.empty:
        return df
    bad = pd.Series(False, index=df.index)
    for mask in rules_for(table, df).values():
        bad |= mask
    return df[~bad].reset_index(drop=True)
