"""BI layer feed for Phase 2 (IER): exports summary tables behind the IER Power BI dashboards from DuckDB.

Executed automatically as the final task (bi_export) of every Airflow DAG run so the Power BI
project (powerbi/IER_BI) updates with a single click on Refresh.
"""
import shutil
from pathlib import Path

import pandas as pd


QUERIES = {
    # Dashboard 1: Regional warehouse stockout vs overstock threshold monitoring (monthly grain)
    "Dashboard1_Warehouse_Stockout_Overstock": """
        SELECT MAKE_DATE(CAST(a.Year AS INTEGER), CAST(a.MonthNumber AS INTEGER), 1) AS Month,
               w.WarehouseID, w.WarehouseName, l.City, l.StateCode, l.Region,
               CASE WHEN m.ColdStorageFlag = 'Keep cold' THEN 'Cold chain (2 to 8 C)' ELSE 'Room temperature' END AS StorageSLA,
               MAX(w.WarehouseTotalCapacityPacks) AS WarehouseCapacityPacks,
               SUM(a.MonthEndClosingPacks) AS MonthEndClosingPacks,
               SUM(a.MonthEndAvailablePacks) AS MonthEndAvailablePacks,
               SUM(a.MonthEndQuarantinePacks) AS MonthEndQuarantinePacks,
               SUM(a.MonthEndAllocatedBinPacks) AS MonthEndAllocatedBinPacks,
               SUM(a.MonthEndClosingPacks * m.UnitManufacturingCostUSD) AS MonthEndInventoryValueUSD,
               SUM(a.SnapshotLotDays) AS SnapshotLotDays,
               SUM(a.StockoutEvents) AS StockoutEvents,
               SUM(a.NearExpiryLotDays) AS NearExpiryLotDays,
               SUM(a.FEFOCompliantDays) AS FEFOCompliantDays,
               SUM(a.TotalPickedPacks) AS PickedPacks,
               SUM(a.TotalShippedPacks) AS ShippedPacks,
               SUM(a.TotalExpiredPacks) AS ExpiredPacks
        FROM AggWarehouseMonthly a
        JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
        JOIN DimLocation l ON l.LocationKey = w.LocationKey
        JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
        GROUP BY 1, 2, 3, 4, 5, 6, 7
        ORDER BY 1, 2, 7""",

    # Dashboard 2: Near-expiry risk matrix (latest snapshot date, lot grain)
    "Dashboard2_Near_Expiry_Risk_Matrix": """
        WITH latest AS (SELECT MAX(SnapshotDateKey) AS max_dk FROM FactWarehouseInventory)
        SELECT CAST(d.FullDate AS DATE) AS SnapshotDate,
               f.WarehouseLotID,
               w.WarehouseID, w.WarehouseName,
               m.MedicineID AS SKU, m.MedName AS MedicineName, m.DiseaseCategory,
               CASE WHEN m.ColdStorageFlag = 'Keep cold' THEN 'Cold chain (2 to 8 C)' ELSE 'Room temperature' END AS StorageSLA,
               j.InventoryStatus,
               CASE WHEN f.DaysToExpiry <= 30 THEN '0-30 Days'
                    WHEN f.DaysToExpiry <= 60 THEN '31-60 Days'
                    WHEN f.DaysToExpiry <= 90 THEN '61-90 Days'
                    WHEN f.DaysToExpiry <= 180 THEN '91-180 Days'
                    ELSE 'Over 180 Days' END AS ExpiryBucket,
               CASE WHEN f.DaysToExpiry <= 30 THEN 1
                    WHEN f.DaysToExpiry <= 60 THEN 2
                    WHEN f.DaysToExpiry <= 90 THEN 3
                    WHEN f.DaysToExpiry <= 180 THEN 4
                    ELSE 5 END AS BucketOrder,
               f.DaysToExpiry,
               f.ClosingQuantityPacks AS ClosingPacks,
               ROUND(m.UnitManufacturingCostUSD, 2) AS UnitCostUSD,
               ROUND(f.ClosingQuantityPacks * m.UnitManufacturingCostUSD, 2) AS AtRiskValueUSD,
               f.ExpiredQuantityPacks AS ExpiredPacks,
               f.DamagedQuantityPacks AS DamagedPacks,
               f.QuarantineQuantityPacks AS QuarantinePacks
        FROM FactWarehouseInventory f
        JOIN latest ON f.SnapshotDateKey = latest.max_dk
        JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
        JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
        JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
        JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
        ORDER BY f.DaysToExpiry ASC, AtRiskValueUSD DESC""",

    # Dashboard 3A: FEFO compliance & inbound replenishment OTIF per warehouse and month
    "Dashboard3_FEFO_Compliance_Replenishment": """
        WITH wh_mo AS (
            SELECT MAKE_DATE(CAST(a.Year AS INTEGER), CAST(a.MonthNumber AS INTEGER), 1) AS Month,
                   w.WarehouseID, w.WarehouseName,
                   SUM(a.SnapshotLotDays) AS SnapshotLotDays,
                   SUM(a.FEFOCompliantDays) AS FEFOCompliantDays,
                   SUM(a.StockoutEvents) AS StockoutEvents,
                   SUM(a.TotalDamagedPacks) AS WhDamagedPacks,
                   SUM(a.TotalExpiredPacks) AS WhExpiredPacks
            FROM AggWarehouseMonthly a
            JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
            GROUP BY 1, 2, 3
        ),
        deliv_mo AS (
            SELECT MAKE_DATE(CAST(r.Year AS INTEGER), CAST(r.MonthNumber AS INTEGER), 1) AS Month,
                   w.WarehouseID,
                   SUM(r.ShipmentLines) AS ShipmentLines,
                   SUM(r.OTIFLines) AS OTIFLines,
                   SUM(r.OnTimeLines) AS OnTimeLines,
                   SUM(r.InFullLines) AS InFullLines,
                   SUM(r.ShippedPacks) AS InboundShippedPacks,
                   SUM(r.ReceivedPacks) AS InboundReceivedPacks,
                   SUM(r.DamagedPacks) AS InboundDamagedPacks,
                   SUM(r.ShortPacks) AS InboundShortPacks,
                   ROUND(SUM(r.FreightCostUSD), 2) AS FreightCostUSD,
                   SUM(r.TotalTransitHours) AS TotalTransitHours
            FROM AggReplenishmentMonthly r
            JOIN DimWarehouse w ON w.WarehouseKey = r.WarehouseKey
            GROUP BY 1, 2
        )
        SELECT wh_mo.Month, wh_mo.WarehouseID, wh_mo.WarehouseName,
               wh_mo.SnapshotLotDays, wh_mo.FEFOCompliantDays, wh_mo.StockoutEvents,
               wh_mo.WhDamagedPacks, wh_mo.WhExpiredPacks,
               COALESCE(deliv_mo.ShipmentLines, 0) AS ShipmentLines,
               COALESCE(deliv_mo.OTIFLines, 0) AS OTIFLines,
               COALESCE(deliv_mo.OnTimeLines, 0) AS OnTimeLines,
               COALESCE(deliv_mo.InFullLines, 0) AS InFullLines,
               COALESCE(deliv_mo.InboundShippedPacks, 0) AS InboundShippedPacks,
               COALESCE(deliv_mo.InboundReceivedPacks, 0) AS InboundReceivedPacks,
               COALESCE(deliv_mo.InboundDamagedPacks, 0) AS InboundDamagedPacks,
               COALESCE(deliv_mo.InboundShortPacks, 0) AS InboundShortPacks,
               COALESCE(deliv_mo.FreightCostUSD, 0.0) AS FreightCostUSD,
               COALESCE(deliv_mo.TotalTransitHours, 0) AS TotalTransitHours
        FROM wh_mo
        LEFT JOIN deliv_mo ON deliv_mo.Month = wh_mo.Month AND deliv_mo.WarehouseID = wh_mo.WarehouseID
        ORDER BY 1, 2""",

    # Dashboard 3B: Manufacturing plant yield, delays, and replenishment triggers
    "Dashboard3_Manufacturing_Yield_Summary": """
        SELECT MAKE_DATE(CAST(d.Year AS INTEGER), CAST(d.MonthNumber AS INTEGER), 1) AS Month,
               p.PlantID, p.PlantName, p.PlantRegion,
               COUNT(*) AS BatchesProduced,
               SUM(f.PlannedQuantityPacks) AS PlannedPacks,
               SUM(f.ActualQuantityPacks) AS ActualPacks,
               SUM(f.ReleasedQuantityPacks) AS ReleasedPacks,
               SUM(f.RejectedQuantityPacks) AS RejectedPacks,
               SUM(f.DelayDays) AS TotalDelayDays,
               ROUND(SUM(f.TotalManufacturingCostUSD), 2) AS TotalMfgCostUSD
        FROM FactManufacturing f
        JOIN DimDate d ON d.DateKey = f.OrderDateKey
        JOIN DimPlant p ON p.PlantKey = f.PlantKey
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 2""",

    # Batch refresh log (grows 1 -> 2 -> 3 rows across INIT, R01, R02)
    "Refresh_Log": """
        SELECT b.BatchID, b.LoadedAt, b.MfgRowsLoaded, b.DeliveryRowsLoaded, b.WarehouseRowsLoaded,
               b.MedicineVersionsAdded,
               SUM(b.MfgRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalMfgRows,
               SUM(b.DeliveryRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalDeliveryRows,
               SUM(b.WarehouseRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalWarehouseRows,
               (SELECT MAX(CAST(d.FullDate AS DATE))
                  FROM FactWarehouseInventory f
                  JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
                 WHERE f.BatchID = b.BatchID) AS LatestSnapshotDate
        FROM EtlBatchLog b
        ORDER BY b.LoadedAt""",
}


def export(wh, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, sql in QUERIES.items():
        df: pd.DataFrame = wh.query(sql)
        for col in df.select_dtypes("number").columns:
            if df[col].notna().all() and (df[col] % 1 == 0).all():
                df[col] = df[col].astype("int64")
        df.to_csv(out_dir / f"{name}.csv", index=False)
        counts[name] = len(df)
    log = pd.read_csv(out_dir / "Refresh_Log.csv")
    batch = str(log["BatchID"].iloc[-1]) if len(log) else "EMPTY"
    hist = out_dir / "history" / batch
    hist.mkdir(parents=True, exist_ok=True)
    for name in QUERIES:
        shutil.copy(out_dir / f"{name}.csv", hist / f"{name}.csv")
    return {"latest_batch": batch, "rows": counts, "folder": str(out_dir)}


# ------------------------------------------------------------------ data engineering (pipeline monitoring) page
STAGING_TABLES = {
    "stg_ier_master_data": "01 Master data",
    "stg_manufacturing": "02 Manufacturing",
    "stg_manufacturer_delivery": "03 Manufacturer delivery",
    "stg_warehouse_inventory": "04 Warehouse snapshots",
}
QUERY_NAMES = {
    "Q1_warehouse_stockout_utilization": "Q1 Stockouts & utilization",
    "Q2_monthly_closing_balance_by_warehouse": "Q2 Month-end closing stock",
    "Q3_fefo_compliance_by_warehouse_category": "Q3 FEFO compliance",
    "K4_carrier_otif_and_freight": "K4 Carrier OTIF & freight",
    "K5_cold_chain_near_expiry_summary": "K5 Cold chain near expiry",
    "K6_warehouse_inbound_damage_shortage": "K6 Inbound damage & shortage",
}
VARIANTS = {"base": "Base (raw fact tables)", "opt": "Optimised (summary tables + indexes)"}


def _batch_label(n) -> str:
    n = int(n)
    return "INIT" if n == 0 else f"R{n:02d}"


def export_ops(db, out_dir: Path, batch: str | None = None) -> dict:
    """Export the Airflow observability logs (PostgreSQL ops_* tables) for the Pipeline Monitoring page:
    batch ingestion per file, query execution times (base vs optimised) and storage growth per refresh."""
    out_dir.mkdir(parents=True, exist_ok=True)
    tables = ", ".join(f"'{t}'" for t in STAGING_TABLES)

    ing = db.read_df(f"""
        SELECT l.batch_id AS "BatchID", l.source_table AS "StagingTable", l.source_file AS "SourceFileName",
               l.rows_loaded AS "RowsLoaded", l.duration_seconds AS "LoadSeconds", l.status AS "Status",
               CAST(l.loaded_at AS VARCHAR(30)) AS "LoadedAt"
        FROM ops_batch_load_log l WHERE l.source_table IN ({tables}) ORDER BY l.loaded_at""")
    rej = db.read_df(f"""SELECT batch_id AS "BatchID", source_table AS "StagingTable", COUNT(*) AS "RowsRejected"
                         FROM stg_rejects WHERE source_table IN ({tables}) GROUP BY batch_id, source_table""")
    ing = ing.merge(rej, on=["BatchID", "StagingTable"], how="left")
    ing["RowsRejected"] = ing["RowsRejected"].fillna(0).astype("int64")
    ing["SourceFile"] = ing["StagingTable"].map(STAGING_TABLES)
    ing["LoadSeconds"] = pd.to_numeric(ing["LoadSeconds"]).round(3)
    ing = ing[["BatchID", "SourceFile", "SourceFileName", "StagingTable", "RowsLoaded", "RowsRejected",
               "LoadSeconds", "Status", "LoadedAt"]]

    runs = db.read_df("""SELECT run_id, MAX(refresh_no) AS refresh_no, MAX(logged_at) AS logged_at
                         FROM ops_pipeline_runs WHERE stage = 'ier:benchmark' GROUP BY run_id""")
    q = db.read_df("SELECT run_id, query_id, variant, duration_ms, rows_returned, status FROM ops_query_log")
    q = q[q["run_id"].astype(str).str.startswith("ier_")]
    q = q.merge(runs.assign(run_id="ier_" + runs["run_id"].astype(str)), on="run_id", how="inner")
    if len(q):
        q["failed"] = (q["status"] != "success").astype(int)
        qp = (q.groupby(["refresh_no", "query_id", "variant"])
               .agg(Executions=("duration_ms", "size"), TotalMs=("duration_ms", "sum"),
                    FailedQueries=("failed", "sum"), RowsReturned=("rows_returned", "max")).reset_index())
        qp["BatchID"] = qp["refresh_no"].map(_batch_label)
        qp["QueryName"] = qp["query_id"].map(QUERY_NAMES).fillna(qp["query_id"])
        qp["Variant"] = qp["variant"].map(VARIANTS).fillna(qp["variant"])
        qp["TotalMs"] = qp["TotalMs"].round(3)
        qp = qp.rename(columns={"query_id": "QueryID"})[
            ["BatchID", "QueryID", "QueryName", "Variant", "Executions", "TotalMs", "FailedQueries", "RowsReturned"]]
    else:
        qp = pd.DataFrame(columns=["BatchID", "QueryID", "QueryName", "Variant", "Executions", "TotalMs",
                                   "FailedQueries", "RowsReturned"])

    # storage: every IER storage measurement belongs to the pipeline run whose benchmark finished just before it
    st = db.read_df("""SELECT m.measured_at, m.layer, m.object_name, m.row_count, m.size_mb
                       FROM ops_storage_metrics m
                       WHERE m.layer IN ('staging', 'warehouse')
                         AND m.object_name NOT IN ('stg_rejects', 'postgres_database_total')  -- shared with the SDI mart
                         AND m.measured_at IN
                             (SELECT measured_at FROM ops_storage_metrics WHERE object_name = 'ier_duckdb_file')""")
    cols = ["Layer", "ObjectName", "RowsINIT", "RowsR01", "RowsR02", "LatestSizeMB"]
    storage = pd.DataFrame(columns=cols)
    if len(st) and len(runs):
        st["measured_at"] = pd.to_datetime(st["measured_at"])
        r = runs.assign(logged_at=pd.to_datetime(runs["logged_at"])).sort_values("logged_at")
        st = pd.merge_asof(st.sort_values("measured_at"), r[["logged_at", "refresh_no"]],
                           left_on="measured_at", right_on="logged_at", direction="backward").dropna(subset=["refresh_no"])
        st = st.sort_values("measured_at").drop_duplicates(["refresh_no", "object_name"], keep="last")
        st["BatchID"] = st["refresh_no"].map(_batch_label)
        piv = st.groupby(["layer", "object_name", "BatchID"])["row_count"].max().unstack("BatchID")
        last = st.sort_values("measured_at").groupby("object_name")["size_mb"].last()
        storage = piv.reindex(columns=["INIT", "R01", "R02"]).reset_index()
        storage.columns = ["Layer", "ObjectName", "RowsINIT", "RowsR01", "RowsR02"]
        for c in ("RowsINIT", "RowsR01", "RowsR02"):
            storage[c] = pd.to_numeric(storage[c]).round().astype("Int64")
        storage["LatestSizeMB"] = storage["ObjectName"].map(last).astype(float).round(2)
        storage["ObjectName"] = storage["ObjectName"].replace({"ier_duckdb_file": "DuckDB file (whole IER mart)",
                                                               "ier_parquet_partitions": "Parquet partitions (all facts)"})
        storage["Layer"] = storage["Layer"].map({"staging": "Staging (PostgreSQL)", "warehouse": "Warehouse (DuckDB)"})
        storage = storage.sort_values(["Layer", "ObjectName"])

    outs = {"DE_Batch_Ingestion": ing, "DE_Query_Performance": qp, "DE_Storage": storage}
    for name, df in outs.items():
        df.to_csv(out_dir / f"{name}.csv", index=False)
        if batch:
            hist = out_dir / "history" / batch
            hist.mkdir(parents=True, exist_ok=True)
            df.to_csv(hist / f"{name}.csv", index=False)
    return {name: len(df) for name, df in outs.items()}
