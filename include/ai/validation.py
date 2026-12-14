"""Unified staging validation & QA rejection logging across all 7 AI sources."""
import pandas as pd

from . import config
from .db import Db
from .ingestion import now

DATE_COLS = {
    "stg_ai_manufacturing": "OrderDate",
    "stg_ai_delivery": "ActualDeliveryDate",
    "stg_ai_warehouse": "SnapshotDate",
    "stg_ai_pharmacy_sales": "SalesDate",
    "stg_ai_hospital_demand": "DemandMonth",
    "stg_ai_iot_telemetry": "EventTimestampUTC",
}


def _reject_mask(table: str, df: pd.DataFrame) -> pd.Series:
    bad = pd.Series(False, index=df.index)
    if table in DATE_COLS:
        bad |= pd.to_datetime(df[DATE_COLS[table]], format="mixed", errors="coerce").isna()

    if table == "stg_ai_master_data":
        bad |= df["MedicineID"].isna() | df["GTIN14"].isna() | df["GenericName"].isna()
        bad |= pd.to_numeric(df["PackSize"], errors="coerce").fillna(-1) <= 0
    elif table == "stg_ai_manufacturing":
        bad |= df["ManufacturingOrderID"].isna() | df["ProductionBatchID"].isna() | df["MedicineID"].isna() | df["PlantID"].isna()
        bad |= pd.to_numeric(df["PlannedQuantityPacks"], errors="coerce").fillna(-1) <= 0
        bad |= pd.to_numeric(df["ActualQuantityPacks"], errors="coerce").fillna(-1) < 0
    elif table == "stg_ai_delivery":
        bad |= df["ShipmentID"].isna() | df["MedicineID"].isna() | df["OriginPlantID"].isna() | df["DestinationWarehouseID"].isna()
        bad |= pd.to_numeric(df["ShippedQuantityPacks"], errors="coerce").fillna(-1) <= 0
    elif table == "stg_ai_warehouse":
        bad |= df["InventorySnapshotID"].isna() | df["MedicineID"].isna() | df["WarehouseID"].isna()
        bad |= pd.to_numeric(df["ClosingQuantityPacks"], errors="coerce").fillna(-1) < 0
        bad |= pd.to_numeric(df["DaysToExpiry"], errors="coerce").isna()
    elif table == "stg_ai_pharmacy_sales":
        bad |= df["SalesTransactionID"].isna() | df["MedicineID"].isna() | df["PharmacyID"].isna()
        bad |= pd.to_numeric(df["QuantitySoldPacks"], errors="coerce").fillna(-1) <= 0
        bad |= pd.to_numeric(df["NetSalesAmountUSD"], errors="coerce").fillna(-1) < 0
    elif table == "stg_ai_hospital_demand":
        bad |= df["HospitalDemandRecordID"].isna() | df["MedicineID"].isna() | df["HospitalID"].isna()
        bad |= pd.to_numeric(df["ForecastDemandPacks"], errors="coerce").fillna(-1) < 0
        bad |= pd.to_numeric(df["RequestedQuantityPacks"], errors="coerce").fillna(-1) < 0
    elif table == "stg_ai_iot_telemetry":
        temp = pd.to_numeric(df["TemperatureC"], errors="coerce")
        hum = pd.to_numeric(df["RelativeHumidityPct"], errors="coerce")
        bad |= df["SensorReadingID"].isna() | df["DeviceID"].isna()
        bad |= temp.isna() | (temp < -50) | (temp > 60)
        bad |= hum.isna() | (hum < 0) | (hum > 100)
    return bad


def _key_col(table: str) -> str:
    return {
        "stg_ai_master_data": "MedicineID",
        "stg_ai_manufacturing": "ManufacturingOrderID",
        "stg_ai_delivery": "ShipmentID",
        "stg_ai_warehouse": "InventorySnapshotID",
        "stg_ai_pharmacy_sales": "SalesTransactionID",
        "stg_ai_hospital_demand": "HospitalDemandRecordID",
        "stg_ai_iot_telemetry": "SensorReadingID",
    }[table]


def validate_batch(db: Db, batch_id: str) -> dict:
    db.execute("DELETE FROM stg_rejects WHERE batch_id={ph} AND source_table LIKE {ph}", (batch_id, "stg_ai_%"))
    report = {}
    for table in config.SOURCES.values():
        df = db.read_df(f"SELECT * FROM {table} WHERE batch_id={{ph}}", (batch_id,))
        if df.empty:
            report[table] = {"total": 0, "rejected": 0, "clean": 0}
            continue
        bad = _reject_mask(table, df)
        kcol = _key_col(table)
        rej = pd.DataFrame({
            "batch_id": batch_id,
            "source_table": table,
            "record_key": df.loc[bad, kcol].fillna("NULL").astype(str),
            "rule": "schema_or_domain_invalid",
            "rejected_at": now(),
        })
        if not rej.empty:
            db.bulk_insert("stg_rejects", rej)
        n_bad = int(bad.sum())
        report[table] = {"total": len(df), "rejected": n_bad, "clean": len(df) - n_bad}
    return report


def clean_batch(db: Db, table: str, batch_id: str) -> pd.DataFrame:
    df = db.read_df(f"SELECT * FROM {table} WHERE batch_id={{ph}}", (batch_id,))
    if df.empty:
        return df
    return df[~_reject_mask(table, df)].copy().reset_index(drop=True)
