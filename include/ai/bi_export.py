"""BI & Unified Technical Observability export for Phase 4 Bonus (All Integrated / AI)."""
import shutil
from pathlib import Path

import pandas as pd

QUERIES = {
    # 1. Executive KPI card values across all 6 enterprise facts + inventory problem-solving impact
    "Dashboard1_Enterprise_KPIs": """
        WITH inv_latest AS (
            SELECT MAX(SnapshotDateKey) AS MaxSnap FROM FactWarehouseInventory
        ),
        inv_cur AS (
            SELECT f.WarehouseKey, f.MedicineKey, f.DaysToExpiry, f.ClosingQuantityPacks,
                   m.UnitManufacturingCostUSD, m.WholesalePriceUSD
            FROM FactWarehouseInventory f
            JOIN inv_latest il ON f.SnapshotDateKey = il.MaxSnap
            JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
        ),
        sls AS (
            SELECT SUM(QuantitySoldPacks) AS SoldPacks,
                   ROUND(SUM(NetSalesAmount), 2) AS NetSalesUSD
            FROM FactPharmacySales
        ),
        hsp AS (
            SELECT SUM(RequestedQuantityPacks) AS ReqPacks,
                   SUM(UnfulfilledDemandPacks) AS UnfPacks
            FROM FactHospitalDemand
        ),
        dlv AS (
            SELECT COUNT(*) AS DlvLines,
                   SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines
            FROM FactManufacturerDelivery f
            JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
        ),
        iot AS (
            SELECT COUNT(*) AS IoTReadings,
                   SUM(CASE WHEN ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS IoTExcursions
            FROM FactIoTTelemetry
        ),
        inv_all AS (
            SELECT COUNT(*) AS LotDays,
                   SUM(CASE WHEN j.StockoutFlag = 'Stockout' THEN 1 ELSE 0 END) AS Stockouts,
                   SUM(CASE WHEN j.FEFOComplianceFlag = 'FEFO compliant' THEN 1 ELSE 0 END) AS FEFO
            FROM FactWarehouseInventory f
            JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
        ),
        mfg AS (
            SELECT SUM(ActualQuantityPacks) AS ProducedPacks,
                   SUM(ReleasedQuantityPacks) AS ReleasedPacks
            FROM FactManufacturing
        ),
        latest AS (
            SELECT b.BatchID AS LatestBatch,
                   (SELECT MAX(CAST(d.FullDate AS DATE))
                    FROM FactWarehouseInventory f JOIN DimDate d ON d.DateKey = f.SnapshotDateKey) AS DataUpTo
            FROM EtlBatchLog b ORDER BY b.LoadedAt DESC LIMIT 1
        )
        SELECT COALESCE(SUM(c.ClosingQuantityPacks), 0) AS ClosingStockPacks,
               ROUND(COALESCE(SUM(c.ClosingQuantityPacks * c.UnitManufacturingCostUSD), 0.0), 2) AS InventoryValueUSD,
               ROUND(COALESCE(SUM(CASE WHEN c.DaysToExpiry <= 90 THEN c.ClosingQuantityPacks * c.UnitManufacturingCostUSD ELSE 0 END), 0.0), 2) AS ExpiryAtRisk90dUSD,
               ROUND(COALESCE(SUM(CASE WHEN c.DaysToExpiry <= 180 THEN c.ClosingQuantityPacks * c.UnitManufacturingCostUSD ELSE 0 END), 0.0), 2) AS ExpiryAtRisk180dUSD,
               ROUND(COALESCE(ia.Stockouts * 100.0 / NULLIF(ia.LotDays, 0), 0.0), 2) AS StockoutRatePct,
               ROUND(COALESCE(ia.FEFO * 100.0 / NULLIF(ia.LotDays, 0), 0.0), 2) AS FEFOCompliancePct,
               ROUND(COALESCE((iot.IoTReadings - iot.IoTExcursions) * 100.0 / NULLIF(iot.IoTReadings, 0), 100.0), 2) AS ColdChainCompliancePct,
               ROUND(COALESCE(dlv.OTIFLines * 100.0 / NULLIF(dlv.DlvLines, 0), 0.0), 2) AS CarrierOTIFPct,
               ROUND(COALESCE(mfg.ReleasedPacks * 100.0 / NULLIF(mfg.ProducedPacks, 0), 0.0), 2) AS MfgYieldPct,
               COALESCE(sls.SoldPacks, 0) AS PharmacySoldPacks,
               COALESCE(sls.NetSalesUSD, 0.0) AS PharmacyNetSalesUSD,
               COALESCE(hsp.ReqPacks, 0) AS HospitalRequestedPacks,
               COALESCE(hsp.UnfPacks, 0) AS HospitalUnfulfilledPacks,
               ROUND(COALESCE((hsp.ReqPacks - hsp.UnfPacks) * 100.0 / NULLIF(hsp.ReqPacks, 0), 100.0), 2) AS HospitalServiceLevelPct,
               COALESCE(iot.IoTReadings, 0) AS TotalIoTReadings,
               COALESCE(iot.IoTExcursions, 0) AS TotalIoTExcursions,
               l.LatestBatch,
               CAST(l.DataUpTo AS VARCHAR(20)) AS DataUpTo
        FROM inv_cur c
        CROSS JOIN sls CROSS JOIN hsp CROSS JOIN dlv CROSS JOIN iot CROSS JOIN inv_all ia CROSS JOIN mfg CROSS JOIN latest l
        GROUP BY ia.Stockouts, ia.LotDays, ia.FEFO, iot.IoTReadings, iot.IoTExcursions,
                 dlv.OTIFLines, dlv.DlvLines, mfg.ReleasedPacks, mfg.ProducedPacks,
                 sls.SoldPacks, sls.NetSalesUSD, hsp.ReqPacks, hsp.UnfPacks, l.LatestBatch, l.DataUpTo""",

    # 2. Cross-Mart SKU Inventory Intelligence & Problem Solver (all 63 medicines)
    "Dashboard1_SKU_Action_Plan": """
        WITH latest_snap AS (
            SELECT MAX(SnapshotDateKey) AS MaxSnap FROM FactWarehouseInventory
        ),
        cur_inv AS (
            SELECT m.MedicineID,
                   SUM(f.ClosingQuantityPacks) AS CurrentClosingPacks,
                   SUM(CASE WHEN f.DaysToExpiry <= 90 THEN f.ClosingQuantityPacks ELSE 0 END) AS Expiry90dPacks,
                   SUM(CASE WHEN f.DaysToExpiry <= 180 THEN f.ClosingQuantityPacks ELSE 0 END) AS Expiry180dPacks
            FROM FactWarehouseInventory f
            JOIN latest_snap ls ON f.SnapshotDateKey = ls.MaxSnap
            JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
            GROUP BY m.MedicineID
        ),
        iot_sku AS (
            SELECT m.MedicineID,
                   SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS IoTExcursions
            FROM FactIoTTelemetry f
            JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
            GROUP BY m.MedicineID
        ),
        roll AS (
            SELECT a.MedicineID,
                   COUNT(DISTINCT a.YearMonth) AS ActiveMonths,
                   SUM(a.MfgProducedPacks) AS MfgProducedPacks,
                   SUM(a.DeliveredPacks) AS DeliveredPacks,
                   SUM(a.ShipmentLines) AS ShipmentLines,
                   SUM(a.OTIFLines) AS OTIFLines,
                   SUM(a.StockoutLotDays) AS StockoutEvents,
                   SUM(a.ExpiredPacks) AS ExpiredPacks,
                   SUM(a.PharmacySoldPacks) AS PharmacySoldPacks,
                   ROUND(SUM(a.PharmacyNetSalesUSD), 2) AS PharmacyNetSalesUSD,
                   SUM(a.HospitalRequestedPacks) AS HospitalRequestedPacks,
                   SUM(a.HospitalUnfulfilledPacks) AS HospitalUnfulfilledPacks
            FROM AggEnterpriseSku360Monthly a
            GROUP BY a.MedicineID
        ),
        enriched AS (
            SELECT m.MedicineID, m.MedName, m.BrandName, m.DiseaseCategory, m.ColdStorageFlag,
                   m.SafetyStockDays, m.ReorderReviewCycleDays, m.ManufacturingLeadTimeDays,
                   m.UnitManufacturingCostUSD, m.WholesalePriceUSD,
                   r.MfgProducedPacks, r.DeliveredPacks,
                   ROUND(COALESCE(r.OTIFLines * 100.0 / NULLIF(r.ShipmentLines, 0), 100.0), 2) AS CarrierOTIFPct,
                   COALESCE(ci.CurrentClosingPacks, 0) AS CurrentClosingPacks,
                   COALESCE(ci.Expiry90dPacks, 0) AS Expiry90dPacks,
                   COALESCE(ci.Expiry180dPacks, 0) AS Expiry180dPacks,
                   ROUND(COALESCE(ci.Expiry180dPacks, 0) * m.UnitManufacturingCostUSD, 2) AS ExpiryRiskUSD,
                   r.StockoutEvents,
                   COALESCE(isq.IoTExcursions, 0) AS IoTExcursions,
                   r.PharmacySoldPacks, r.PharmacyNetSalesUSD,
                   r.HospitalRequestedPacks, r.HospitalUnfulfilledPacks,
                   ROUND(COALESCE(r.HospitalUnfulfilledPacks * 100.0 / NULLIF(r.HospitalRequestedPacks, 0), 0.0), 2) AS HospitalUnfulfilledPct,
                   ROUND((r.PharmacySoldPacks + r.HospitalRequestedPacks) * 1.0 / (CASE WHEN r.ActiveMonths > 1 THEN r.ActiveMonths ELSE 1 END), 1) AS AvgMonthlyDemandPacks
            FROM roll r
            JOIN DimMedicine m ON m.MedicineID = r.MedicineID AND m.IsCurrent = 'Y'
            LEFT JOIN cur_inv ci ON ci.MedicineID = m.MedicineID
            LEFT JOIN iot_sku isq ON isq.MedicineID = m.MedicineID
        )
        SELECT MedicineID, MedName, BrandName, DiseaseCategory, ColdStorageFlag,
               SafetyStockDays, ManufacturingLeadTimeDays, UnitManufacturingCostUSD, WholesalePriceUSD,
               MfgProducedPacks, DeliveredPacks, CarrierOTIFPct,
               CurrentClosingPacks, Expiry90dPacks, Expiry180dPacks, ExpiryRiskUSD,
               StockoutEvents, IoTExcursions, PharmacySoldPacks, PharmacyNetSalesUSD,
               HospitalRequestedPacks, HospitalUnfulfilledPacks, HospitalUnfulfilledPct,
               AvgMonthlyDemandPacks,
               ROUND(CurrentClosingPacks * 1.0 / (CASE WHEN AvgMonthlyDemandPacks > 1.0 THEN AvgMonthlyDemandPacks ELSE 1.0 END), 2) AS MonthsOfSupply,
               CASE WHEN IoTExcursions > 0 AND ColdStorageFlag = 'Keep cold' THEN 'COLD_CHAIN_QA_HOLD'
                    WHEN (CurrentClosingPacks * 1.0 / (CASE WHEN AvgMonthlyDemandPacks > 1.0 THEN AvgMonthlyDemandPacks ELSE 1.0 END)) < 2.2
                         OR HospitalUnfulfilledPct >= 5.0 OR StockoutEvents >= 12 THEN 'URGENT_REORDER'
                    WHEN Expiry180dPacks > 0 THEN 'EXPIRY_REBALANCE_FEFO'
                    WHEN (CurrentClosingPacks * 1.0 / (CASE WHEN AvgMonthlyDemandPacks > 1.0 THEN AvgMonthlyDemandPacks ELSE 1.0 END)) > 6.0 THEN 'OVERSTOCK_THROTTLE'
                    ELSE 'OPTIMAL' END AS RecommendedAction,
               ROUND((HospitalUnfulfilledPacks * WholesalePriceUSD) + (Expiry180dPacks * UnitManufacturingCostUSD * 0.5), 2) AS ProtectedValueUSD
        FROM enriched
        ORDER BY ProtectedValueUSD DESC, MedicineID""",

    # 3. Integrated Monthly Supply-Inventory-Demand-IoT Trend
    "Dashboard1_Monthly_Value_Chain": """
        WITH iot_m AS (
            SELECT YearMonth, SUM(ReadingsCount) AS IoTReadings, SUM(ExcursionCount) AS IoTExcursions
            FROM AggEnterpriseHourlyThermal GROUP BY YearMonth
        ),
        sku_m AS (
            SELECT a.Year, a.Quarter, a.MonthNumber, a.YearMonth,
                   SUM(a.MfgProducedPacks) AS MfgProducedPacks,
                   SUM(a.DeliveredPacks) AS DeliveredPacks,
                   SUM(a.MonthEndClosingPacks) AS MonthEndClosingPacks,
                   SUM(a.StockoutLotDays) AS StockoutEvents,
                   SUM(a.FEFOCompliantDays) AS FEFOCompliantDays,
                   SUM(a.SnapshotLotDays) AS SnapshotLotDays,
                   SUM(a.PharmacySoldPacks) AS PharmacySoldPacks,
                   ROUND(SUM(a.PharmacyNetSalesUSD), 2) AS PharmacyNetSalesUSD,
                   SUM(a.HospitalRequestedPacks) AS HospitalRequestedPacks,
                   SUM(a.HospitalUnfulfilledPacks) AS HospitalUnfulfilledPacks
            FROM AggEnterpriseSku360Monthly a
            GROUP BY 1, 2, 3, 4
        )
        SELECT s.YearMonth,
               CAST(s.Year AS VARCHAR(4)) || '-' || CASE WHEN s.MonthNumber < 10 THEN '0' || CAST(s.MonthNumber AS VARCHAR(2)) ELSE CAST(s.MonthNumber AS VARCHAR(2)) END AS MonthLabel,
               s.Year, s.MonthNumber,
               s.MfgProducedPacks, s.DeliveredPacks, s.MonthEndClosingPacks,
               s.PharmacySoldPacks, s.PharmacyNetSalesUSD,
               s.HospitalRequestedPacks, s.HospitalUnfulfilledPacks,
               ROUND(COALESCE((s.HospitalRequestedPacks - s.HospitalUnfulfilledPacks) * 100.0 / NULLIF(s.HospitalRequestedPacks, 0), 100.0), 2) AS HospitalServiceLevelPct,
               ROUND(COALESCE(s.FEFOCompliantDays * 100.0 / NULLIF(s.SnapshotLotDays, 0), 100.0), 2) AS FEFOCompliancePct,
               s.StockoutEvents,
               COALESCE(i.IoTReadings, 0) AS IoTReadings,
               COALESCE(i.IoTExcursions, 0) AS IoTExcursions
        FROM sku_m s
        LEFT JOIN iot_m i ON i.YearMonth = s.YearMonth
        ORDER BY s.YearMonth""",

    # 4. Warehouse Location Capacity, Stockouts, FEFO & Zone Thermal Balance
    "Dashboard2_Warehouse_Balance": """
        WITH latest_snap AS (
            SELECT MAX(SnapshotDateKey) AS MaxSnap FROM FactWarehouseInventory
        ),
        cur_w AS (
            SELECT w.WarehouseID,
                   SUM(f.ClosingQuantityPacks) AS LatestClosingPacks,
                   SUM(CASE WHEN f.DaysToExpiry <= 180 THEN f.ClosingQuantityPacks * m.UnitManufacturingCostUSD ELSE 0 END) AS Expiry180dValueUSD
            FROM FactWarehouseInventory f
            JOIN latest_snap ls ON f.SnapshotDateKey = ls.MaxSnap
            JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
            JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
            GROUP BY w.WarehouseID
        ),
        wh_hist AS (
            SELECT w.WarehouseID,
                   SUM(a.SnapshotLotDays) AS SnapshotLotDays,
                   SUM(a.StockoutEvents) AS StockoutEvents,
                   SUM(a.FEFOCompliantDays) AS FEFOCompliantDays,
                   SUM(a.TotalExpiredPacks) AS TotalExpiredPacks
            FROM AggEnterpriseLocationBalance a
            JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
            GROUP BY w.WarehouseID
        ),
        dlv_w AS (
            SELECT w.WarehouseID, COUNT(*) AS InboundLines,
                   SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines
            FROM FactManufacturerDelivery f
            JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
            JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
            GROUP BY w.WarehouseID
        ),
        iot_w AS (
            SELECT w.WarehouseID, SUM(a.ReadingsCount) AS ZoneReadings, SUM(a.ExcursionCount) AS ZoneExcursions
            FROM AggEnterpriseHourlyThermal a
            JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
            WHERE a.AssetType = 'WarehouseZone'
            GROUP BY w.WarehouseID
        )
        SELECT w.WarehouseID, w.WarehouseName, l.City, l.StateCode, l.Region,
               w.WarehouseTotalCapacityPacks AS CapacityPacks,
               COALESCE(cw.LatestClosingPacks, 0) AS LatestClosingPacks,
               ROUND(COALESCE(cw.LatestClosingPacks * 100.0 / NULLIF(w.WarehouseTotalCapacityPacks, 0), 0.0), 2) AS CapacityUtilizationPct,
               ROUND(COALESCE(cw.Expiry180dValueUSD, 0.0), 2) AS Expiry180dValueUSD,
               COALESCE(wh.StockoutEvents, 0) AS StockoutEvents,
               ROUND(COALESCE(wh.FEFOCompliantDays * 100.0 / NULLIF(wh.SnapshotLotDays, 0), 100.0), 2) AS FEFOCompliancePct,
               COALESCE(wh.TotalExpiredPacks, 0) AS TotalExpiredPacks,
               ROUND(COALESCE(dw.OTIFLines * 100.0 / NULLIF(dw.InboundLines, 0), 100.0), 2) AS InboundOTIFPct,
               COALESCE(iw.ZoneReadings, 0) AS ZoneReadings,
               COALESCE(iw.ZoneExcursions, 0) AS ZoneExcursions
        FROM DimWarehouse w
        JOIN DimLocation l ON l.LocationKey = w.LocationKey
        LEFT JOIN cur_w cw ON cw.WarehouseID = w.WarehouseID
        LEFT JOIN wh_hist wh ON wh.WarehouseID = w.WarehouseID
        LEFT JOIN dlv_w dw ON dw.WarehouseID = w.WarehouseID
        LEFT JOIN iot_w iw ON iw.WarehouseID = w.WarehouseID
        WHERE w.IsCurrent = 'Y'
        ORDER BY w.WarehouseID""",

    # 5. Carrier OTIF, Freight Cost & Cold-Chain Performance
    "Dashboard2_Carrier_Performance": """
        WITH trn AS (
            SELECT v.CarrierID, v.TransportMode,
                   SUM(a.ReadingsCount) AS TransitReadings,
                   SUM(a.ExcursionCount) AS TransitExcursions,
                   MAX(a.MaxShockG) AS MaxShockG
            FROM AggEnterpriseHourlyThermal a
            JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
            WHERE a.AssetType = 'Shipment'
            GROUP BY v.CarrierID, v.TransportMode
        )
        SELECT v.CarrierID, v.CarrierName, v.TransportMode, v.ColdChainCapableFlag,
               COUNT(*) AS ShipmentLines,
               SUM(CASE WHEN a.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
               ROUND(SUM(CASE WHEN a.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS OTIFPct,
               SUM(a.ShippedQuantityPacks) AS ShippedPacks,
               SUM(a.DamagedQuantityPacks) AS DamagedPacks,
               ROUND(SUM(a.FreightCostUSD), 2) AS FreightCostUSD,
               ROUND(SUM(a.FreightCostUSD) * 1.0 / (CASE WHEN SUM(a.ShippedQuantityPacks) > 1 THEN SUM(a.ShippedQuantityPacks) ELSE 1 END), 3) AS FreightPerPackUSD,
               COALESCE(t.TransitReadings, 0) AS TransitReadings,
               COALESCE(t.TransitExcursions, 0) AS TransitExcursions,
               ROUND(COALESCE(t.MaxShockG, 0.0), 3) AS MaxShockG
        FROM AggEnterpriseTraceability a
        JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
        LEFT JOIN trn t ON t.CarrierID = v.CarrierID AND t.TransportMode = v.TransportMode
        GROUP BY v.CarrierID, v.CarrierName, v.TransportMode, v.ColdChainCapableFlag,
                 t.TransitReadings, t.TransitExcursions, t.MaxShockG
        ORDER BY OTIFPct DESC, v.CarrierID""",

    # 6. End-to-End Batch -> Shipment -> Warehouse Lot -> Downstream Sales Lineage
    "Dashboard3_Enterprise_Traceability": """
        SELECT a.ShipmentID, a.ShipmentLineNumber, a.ProductionBatchID,
               m.MedicineID, m.MedName, m.ColdStorageFlag,
               v.CarrierName, v.TransportMode, w.WarehouseID,
               CAST(d.FullDate AS VARCHAR(10)) AS DeliveryDate,
               a.OTIFFlag, a.ShippedQuantityPacks, a.DamagedQuantityPacks,
               a.TransitReadings, a.TransitExcursions, a.MaxTransitShockG,
               a.WarehouseLotID, a.LatestClosingPacks, a.MinDaysToExpiry,
               a.DownstreamSoldPacks, a.DownstreamNetSalesUSD,
               CASE WHEN a.TransitExcursions > 0 OR a.DamagedQuantityPacks > 0 THEN 'Excursion / Damage Alert'
                    WHEN a.OTIFFlag = 'Not OTIF' THEN 'OTIF Exception'
                    ELSE 'Compliant' END AS ComplianceStatus
        FROM AggEnterpriseTraceability a
        JOIN DimDate d ON d.DateKey = a.ActualDeliveryDateKey
        JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
        JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
        JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
        ORDER BY DeliveryDate DESC, a.TransitExcursions DESC, a.ShipmentID""",

    # 7. Exact Near-Expiry Lots Requiring FEFO Movement
    "Dashboard3_Near_Expiry_Lots": """
        WITH ls AS (SELECT MAX(SnapshotDateKey) AS MaxSnap FROM FactWarehouseInventory)
        SELECT f.WarehouseLotID, f.ProductionBatchID, w.WarehouseID, m.MedicineID, m.MedName,
               m.ColdStorageFlag, j.StorageZoneID,
               CAST(ed.FullDate AS VARCHAR(10)) AS BatchExpiryDate,
               f.DaysToExpiry, f.ClosingQuantityPacks AS LatestClosingPacks,
               ROUND(f.ClosingQuantityPacks * m.UnitManufacturingCostUSD, 2) AS ValueUSD,
               CASE WHEN f.DaysToExpiry <= 90 THEN 'Immediate <=90d'
                    WHEN f.DaysToExpiry <= 180 THEN 'Priority 91-180d'
                    ELSE 'Normal >180d' END AS ExpiryWindow
        FROM FactWarehouseInventory f
        JOIN ls ON f.SnapshotDateKey = ls.MaxSnap
        JOIN DimDate ed ON ed.DateKey = f.BatchExpiryDateKey
        JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
        JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
        JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
        WHERE f.ClosingQuantityPacks > 0 AND f.DaysToExpiry <= 270
        ORDER BY f.DaysToExpiry ASC, ValueUSD DESC
        LIMIT 250""",

    # 8. Refresh History Log (INIT -> R01 -> R02)
    "Refresh_Log": """
        SELECT b.BatchID, b.LoadedAt,
               b.MfgRowsLoaded, b.DeliveryRowsLoaded, b.WarehouseRowsLoaded,
               b.SalesRowsLoaded, b.DemandRowsLoaded, b.IoTRowsLoaded,
               b.MedicineVersionsAdded, b.DeviceVersionsAdded,
               (SUM(b.MfgRowsLoaded + b.DeliveryRowsLoaded + b.WarehouseRowsLoaded +
                    b.SalesRowsLoaded + b.DemandRowsLoaded + b.IoTRowsLoaded)
                OVER (ORDER BY b.LoadedAt)) AS CumulativeFactRows,
               (SELECT MAX(CAST(d.FullDate AS VARCHAR(10)))
                  FROM FactWarehouseInventory f JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
                 WHERE f.BatchID = b.BatchID) AS LatestInventoryDate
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


QUERY_NAMES = {
    "Q1_enterprise_supply_vs_demand_gap": "Q1 Supply vs Demand gap",
    "Q2_warehouse_inventory_risk_and_fefo": "Q2 Warehouse risk & FEFO",
    "Q3_cold_chain_thermal_exposure_by_asset": "Q3 Cold chain exposure",
    "K4_enterprise_batch_e2e_value_chain": "K4 E2E batch value chain",
    "K5_top_unfulfilled_medicines": "K5 Unfulfilled hospital meds",
    "K6_cold_storage_carrier_otif_matrix": "K6 Carrier OTIF matrix",
}
VARIANTS = {"base": "Base (raw 6 fact tables)", "opt": "Optimised (AggEnterprise + indexes)"}


def _mart_of(staging_table: str) -> str:
    if staging_table.startswith("stg_ai_"):
        return "Phase 4 AI (Unified)"
    if staging_table.startswith("stg_iot_") or staging_table.startswith("stg_eet_"):
        return "Phase 3 EET"
    if staging_table.startswith("stg_ier_"):
        return "Phase 2 IER"
    return "Phase 1 SDI"


def export_ops(db, out_dir: Path, batch: str | None = None) -> dict:
    """Export Unified Data Engineering Observability CSVs across all pipeline marts (SDI/IER/EET/AI)."""
    out_dir.mkdir(parents=True, exist_ok=True)

    # 1. Batch Ingestion across ALL phases (focusing cleanly on stg_ai_*, stg_eet_*, stg_ier_*, stg_*)
    ing = db.read_df("""
        SELECT l.batch_id AS "BatchID", l.source_table AS "StagingTable", l.source_file AS "SourceFileName",
               l.rows_loaded AS "RowsLoaded", l.duration_seconds AS "LoadSeconds", l.status AS "Status",
               CAST(l.loaded_at AS VARCHAR(30)) AS "LoadedAt"
        FROM ops_batch_load_log l
        ORDER BY l.loaded_at""")
    rej = db.read_df("""SELECT batch_id AS "BatchID", source_table AS "StagingTable", COUNT(*) AS "RowsRejected"
                         FROM stg_rejects GROUP BY batch_id, source_table""")
    if len(ing):
        ing = ing.merge(rej, on=["BatchID", "StagingTable"], how="left")
        ing["RowsRejected"] = ing["RowsRejected"].fillna(0).astype(int)
        ing["PhaseMart"] = ing["StagingTable"].map(_mart_of)
        ing["ThroughputRowsPerSec"] = (ing["RowsLoaded"] / ing["LoadSeconds"].clip(lower=0.01)).round(1)
        # Keep only AI rows if > 0 else keep all; actually expose AI rows specifically + PhaseMart summary
        ai_ing = ing[ing["StagingTable"].str.startswith("stg_ai_")].copy()
        (ai_ing if len(ai_ing) else ing).to_csv(out_dir / "DE_Batch_Ingestion.csv", index=False)
        ing.to_csv(out_dir / "DE_All_Marts_Ingestion.csv", index=False)
    else:
        pd.DataFrame(columns=["BatchID", "StagingTable", "SourceFileName", "RowsLoaded", "LoadSeconds", "Status", "LoadedAt", "RowsRejected", "PhaseMart", "ThroughputRowsPerSec"]).to_csv(out_dir / "DE_Batch_Ingestion.csv", index=False)
        pd.DataFrame().to_csv(out_dir / "DE_All_Marts_Ingestion.csv", index=False)

    # 2. Streaming Telemetry Ingestion
    strm = db.read_df("""
        SELECT stream_name AS "StreamName", batch_id AS "BatchID", micro_batch_no AS "MicroBatchNo",
               events_received AS "EventsReceived", events_ingested AS "EventsIngested", events_dropped AS "EventsDropped",
               duration_seconds AS "DurationSeconds", throughput_eps AS "ThroughputEPS",
               avg_e2e_latency_sec AS "AvgLatencySec", p95_e2e_latency_sec AS "P95LatencySec",
               status AS "Status", CAST(ingested_at AS VARCHAR(30)) AS "IngestedAt"
        FROM ops_stream_load_log
        WHERE stream_name = 'ai_iot_telemetry_stream'
        ORDER BY ingested_at, micro_batch_no""")
    strm.to_csv(out_dir / "DE_Streaming_Ingestion.csv", index=False)

    # 3. Query Performance (Base vs Optimised for latest AI run)
    qry = db.read_df("""
        SELECT query_id AS "QueryKey", variant AS "VariantKey",
               AVG(duration_ms) AS "AvgMs",
               MIN(duration_ms) AS "MinMs",
               MAX(duration_ms) AS "MaxMs",
               MAX(rows_returned) AS "RowsReturned"
        FROM ops_query_log
        WHERE run_id LIKE {ph}
        GROUP BY query_id, variant
        ORDER BY query_id, variant""", ("ai_%",))
    if len(qry):
        for col in ("AvgMs", "MinMs", "MaxMs"):
            qry[col] = pd.to_numeric(qry[col], errors="coerce").round(2)
        qry["QueryLabel"] = qry["QueryKey"].map(lambda k: QUERY_NAMES.get(k, k))
        qry["VariantLabel"] = qry["VariantKey"].map(lambda k: VARIANTS.get(k, k))
        piv = qry.pivot(index="QueryKey", columns="VariantKey", values="AvgMs")
        if "base" in piv.columns and "opt" in piv.columns:
            sp = (piv["base"] / piv["opt"].clip(lower=0.01)).round(2).to_dict()
            qry["SpeedupX"] = qry["QueryKey"].map(sp)
        else:
            qry["SpeedupX"] = 1.0
    else:
        qry["QueryLabel"] = qry.get("QueryKey", "")
        qry["VariantLabel"] = qry.get("VariantKey", "")
        qry["SpeedupX"] = 1.0
    qry.to_csv(out_dir / "DE_Query_Performance.csv", index=False)

    # 4. Storage Metrics
    stor = db.read_df("""
        SELECT CAST(measured_at AS VARCHAR(30)) AS "MeasuredAt", layer AS "Layer",
               object_name AS "ObjectName", row_count AS "RowCount", size_mb AS "SizeMB",
               min_date AS "MinDate", max_date AS "MaxDate"
        FROM ops_storage_metrics
        WHERE measured_at = (
            SELECT MAX(measured_at) FROM ops_storage_metrics
            WHERE object_name IN ('ai_mart.duckdb', 'FactPharmacySales')
        )
        ORDER BY layer, row_count DESC""")
    stor.to_csv(out_dir / "DE_Storage_And_SLA.csv", index=False)

    # 5. SLA Compliance & Retry Events (Phase 4 Bonus requirement)
    sla = db.read_df("""
        SELECT pipeline_name AS "PipelineName", batch_id AS "BatchID", stage_name AS "StageName",
               duration_seconds AS "DurationSeconds", sla_target_seconds AS "SLATargetSeconds",
               met_sla AS "MetSLA", retries_used AS "RetriesUsed", status AS "Status",
               CAST(logged_at AS VARCHAR(30)) AS "LoggedAt"
        FROM ops_sla_events
        ORDER BY logged_at""")
    sla.to_csv(out_dir / "DE_Pipeline_SLA_Summary.csv", index=False)

    return {
        "DE_Batch_Ingestion": len(ing),
        "DE_Streaming_Ingestion": len(strm),
        "DE_Query_Performance": len(qry),
        "DE_Storage_And_SLA": len(stor),
        "DE_Pipeline_SLA_Summary": len(sla),
        "latest_batch": batch or "R02",
    }
