"""Configuration for Phase 4 Bonus (All Integrated / AI Enterprise Data Mart)."""
import os
from pathlib import Path

ROOT = Path(os.getenv("AI_PROJECT_ROOT", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.getenv("AI_DATA_DIR", ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"
INCOMING_DIR = DATA_DIR / "ai_incoming"
ARCHIVE_DIR = DATA_DIR / "ai_archive"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
PARQUET_DIR = DATA_DIR / "ai_parquet"
BI_DIR = DATA_DIR / "ai_bi"

DUCKDB_PATH = str(WAREHOUSE_DIR / "ai_mart.duckdb")
UPSTREAM_DUCKDBS = {
    "sdi": str(WAREHOUSE_DIR / "sdi_mart.duckdb"),
    "ier": str(WAREHOUSE_DIR / "ier_mart.duckdb"),
    "eet": str(WAREHOUSE_DIR / "eet_mart.duckdb"),
}

STAGING_DSN = os.getenv("AI_STAGING_DSN") or os.getenv("SDI_STAGING_DSN", "postgresql://sdi:sdi@localhost:5432/staging")
AIRFLOW_DSN = os.getenv("AI_AIRFLOW_DSN", "postgresql://airflow:airflow@localhost:5432/airflow")
SQL_DIR = Path(__file__).parent / "sql"

DATE_DIM_START = "2020-01-01"
DATE_DIM_END = "2026-12-31"
OPEN_END = "9999-12-31"

# Map each CSV stem to its Postgres staging table name.
SOURCES = {
    "01_master_data": "stg_ai_master_data",
    "02_manufacturing_data": "stg_ai_manufacturing",
    "03_manufacturer_delivery_data": "stg_ai_delivery",
    "04_warehouse_data": "stg_ai_warehouse",
    "05_pharmacy_sales_data": "stg_ai_pharmacy_sales",
    "06_hospital_demand_data": "stg_ai_hospital_demand",
    "07_iot_streaming_data": "stg_ai_iot_telemetry",
}

BATCH_SOURCES = [
    "01_master_data",
    "02_manufacturing_data",
    "03_manufacturer_delivery_data",
    "04_warehouse_data",
    "05_pharmacy_sales_data",
    "06_hospital_demand_data",
]
STREAM_SOURCE = "07_iot_streaming_data"

STREAM_MICRO_BATCH_SIZE = int(os.getenv("AI_STREAM_BATCH_SIZE", "5000"))

REFRESH_PLAN = {
    0: {"month": "2025-12-01", "label": "INIT"},
    1: {"month": "2026-01-01", "label": "R01"},
    2: {"month": "2026-02-01", "label": "R02"},
}

DIRTY_RATE = 0.005

# SLA targets (seconds) monitored across all pipeline stages for Phase 4 Observability
SLA_TARGETS_SEC = {
    "init_infrastructure": 30,
    "seed_historical": 60,
    "simulate_24x7_streams": 120,
    "wait_for_files": 90,
    "ingestion": 180,
    "validate_data": 90,
    "transform_load": 240,
    "query_layer": 120,
    "storage_sla_monitor": 60,
    "bi_export": 60,
}

BI_HOST = "0.0.0.0"
BI_PORT = int(os.getenv("AI_BI_PORT", "8768"))
