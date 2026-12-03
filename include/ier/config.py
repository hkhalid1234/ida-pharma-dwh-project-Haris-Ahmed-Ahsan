"""Central configuration for Phase 2: Inventory, Expiry & Replenishment (IER) Data Mart.
Overridable through environment variables so the same code runs in Airflow, on Windows/WSL, and in unit tests.
"""
import os
from pathlib import Path

SQL_DIR = Path(__file__).parent / "sql"
DATA_DIR = Path(os.getenv("IER_DATA_DIR", os.getenv("SDI_DATA_DIR", str(Path(__file__).resolve().parents[2] / "data"))))
RAW_DIR = DATA_DIR / "raw"
INCOMING_DIR = DATA_DIR / "ier_incoming"
ARCHIVE_DIR = DATA_DIR / "ier_archive"
PARQUET_DIR = DATA_DIR / "ier_parquet"
BI_DIR = DATA_DIR / "ier_bi"
DUCKDB_PATH = os.getenv("IER_DUCKDB_PATH", str(DATA_DIR / "warehouse" / "ier_mart.duckdb"))

# Staging area / ODS (PostgreSQL, shared ops_* observability tables)
STAGING_DSN = os.getenv("IER_STAGING_DSN", os.getenv("SDI_STAGING_DSN", "postgresql://sdi:sdi@localhost:5432/staging"))

# Phase-2 IER source files -> staging table, business key(s)
SOURCES = {
    "01_master_data":                {"table": "stg_ier_master_data",       "pk": ["MedicineID"]},
    "02_manufacturing_data":         {"table": "stg_manufacturing",           "pk": ["ManufacturingOrderID"]},
    "03_manufacturer_delivery_data": {"table": "stg_manufacturer_delivery", "pk": ["ShipmentID", "ShipmentLineNumber"]},
    "04_warehouse_data":             {"table": "stg_warehouse_inventory",   "pk": ["InventorySnapshotID"]},
}

# Oversampling plan: each refresh appends one new calendar month after Dec 2025.
REFRESH_PLAN = {
    1: {"month": "2026-01-01", "mfg_growth": 1.05, "wh_noise": 0.08},
    2: {"month": "2026-02-01", "mfg_growth": 1.04, "wh_noise": 0.08},
}
DIRTY_RATE = float(os.getenv("IER_DIRTY_RATE", "0.005"))
DATE_DIM_START, DATE_DIM_END = "2023-01-01", "2029-12-31"
