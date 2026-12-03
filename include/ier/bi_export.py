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
