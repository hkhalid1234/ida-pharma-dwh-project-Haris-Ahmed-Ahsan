"""Central configuration for Phase 3: End-to-End Traceability & Cold Chain Performance (EET) Data Mart.
Overridable via environment variables so the same code runs in Airflow, on Windows, and in unit tests.
"""
import os
from pathlib import Path

SQL_DIR = Path(__file__).parent / "sql"
DATA_DIR = Path(os.getenv("EET_DATA_DIR", os.getenv("SDI_DATA_DIR", str(Path(__file__).resolve().parents[2] / "data"))))
RAW_DIR = DATA_DIR / "raw"
INCOMING_DIR = DATA_DIR / "eet_incoming"
ARCHIVE_DIR = DATA_DIR / "eet_archive"
PARQUET_DIR = DATA_DIR / "eet_parquet"
BI_DIR = DATA_DIR / "eet_bi"
DUCKDB_PATH = os.getenv("EET_DUCKDB_PATH", str(DATA_DIR / "warehouse" / "eet_mart.duckdb"))

# Staging area / ODS (PostgreSQL when available; falls back to local SQLite on Windows)
STAGING_DSN = os.getenv("EET_STAGING_DSN", os.getenv("SDI_STAGING_DSN", "postgresql://sdi:sdi@localhost:5432/staging"))

# Phase-3 EET batch source files -> staging table, business key(s)
BATCH_SOURCES = {
    "01_master_data":                {"table": "stg_eet_master_data",       "pk": ["MedicineID"]},
    "03_manufacturer_delivery_data": {"table": "stg_eet_delivery",          "pk": ["ShipmentID", "ShipmentLineNumber"]},
    "04_warehouse_data":             {"table": "stg_eet_warehouse",         "pk": ["InventorySnapshotID"]},
}

# Phase-3 EET streaming source -> staging table, natural key
STREAM_SOURCE = "07_iot_streaming_data"
STREAM_TABLE = "stg_iot_telemetry"
STREAM_PK = ["SensorReadingID"]
STREAM_MICROBATCH_SIZE = int(os.getenv("EET_STREAM_MICROBATCH_SIZE", "50000"))

SOURCES = {
    **BATCH_SOURCES,
    STREAM_SOURCE: {"table": STREAM_TABLE, "pk": STREAM_PK},
}

# Oversampling plan: each refresh appends one chronological month after Dec 2025
REFRESH_PLAN = {
    1: {"month": "2026-01-01", "delivery_growth": 1.05, "iot_interval_hours": 3},
    2: {"month": "2026-02-01", "delivery_growth": 1.04, "iot_interval_hours": 3},
}
DIRTY_RATE = float(os.getenv("EET_DIRTY_RATE", "0.005"))
DATE_DIM_START, DATE_DIM_END = "2023-01-01", "2029-12-31"
