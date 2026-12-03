-- Analytical query catalogue for IER (Phase 2 / Milestone 3).
-- Both variants (base over raw facts vs opt over pre-aggregated summaries) return identical answers.

-- name: Q1_warehouse_stockout_utilization | base
SELECT w.WarehouseID, w.WarehouseName, d.Year, d.MonthNumber,
       COUNT(*) AS SnapshotLotDays,
       SUM(CASE WHEN j.StockoutFlag = 'Stockout' THEN 1 ELSE 0 END) AS StockoutEvents,
       SUM(f.ShippedQuantityPacks) AS ShippedPacks,
       SUM(f.ExpiredQuantityPacks) AS ExpiredPacks
FROM FactWarehouseInventory f
JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
WHERE d.Year = 2025
GROUP BY w.WarehouseID, w.WarehouseName, d.Year, d.MonthNumber
ORDER BY w.WarehouseID, d.Year, d.MonthNumber;

-- name: Q1_warehouse_stockout_utilization | opt
SELECT w.WarehouseID, w.WarehouseName, a.Year, a.MonthNumber,
       SUM(a.SnapshotLotDays) AS SnapshotLotDays,
       SUM(a.StockoutEvents) AS StockoutEvents,
       SUM(a.TotalShippedPacks) AS ShippedPacks,
       SUM(a.TotalExpiredPacks) AS ExpiredPacks
FROM AggWarehouseMonthly a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
WHERE a.Year = 2025
GROUP BY w.WarehouseID, w.WarehouseName, a.Year, a.MonthNumber
ORDER BY w.WarehouseID, a.Year, a.MonthNumber;

-- name: Q2_monthly_closing_balance_by_warehouse | base
WITH lot_last AS (
    SELECT f.WarehouseKey, f.MedicineKey, f.WarehouseLotID, d.Year, d.MonthNumber,
           MAX(f.SnapshotDateKey) AS MaxSnap
    FROM FactWarehouseInventory f
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    WHERE d.Year >= 2024
    GROUP BY f.WarehouseKey, f.MedicineKey, f.WarehouseLotID, d.Year, d.MonthNumber
)
SELECT w.WarehouseID, w.WarehouseName, l.Year, l.MonthNumber,
       SUM(f.ClosingQuantityPacks) AS MonthEndClosingPacks,
       SUM(f.AllocatedBinCapacityPacks) AS MonthEndAllocatedBinPacks
FROM lot_last l
JOIN FactWarehouseInventory f
  ON f.WarehouseKey = l.WarehouseKey
 AND f.MedicineKey = l.MedicineKey
 AND f.WarehouseLotID = l.WarehouseLotID
 AND f.SnapshotDateKey = l.MaxSnap
JOIN DimWarehouse w ON w.WarehouseKey = l.WarehouseKey
GROUP BY w.WarehouseID, w.WarehouseName, l.Year, l.MonthNumber
ORDER BY w.WarehouseID, l.Year, l.MonthNumber;

-- name: Q2_monthly_closing_balance_by_warehouse | opt
SELECT w.WarehouseID, w.WarehouseName, a.Year, a.MonthNumber,
       SUM(a.MonthEndClosingPacks) AS MonthEndClosingPacks,
       SUM(a.MonthEndAllocatedBinPacks) AS MonthEndAllocatedBinPacks
FROM AggWarehouseMonthly a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
WHERE a.Year >= 2024
GROUP BY w.WarehouseID, w.WarehouseName, a.Year, a.MonthNumber
ORDER BY w.WarehouseID, a.Year, a.MonthNumber;

-- name: Q3_fefo_compliance_by_warehouse_category | base
SELECT w.WarehouseID, w.WarehouseName, m.ColdStorageFlag,
       COUNT(*) AS TotalLotDays,
       SUM(CASE WHEN j.FEFOComplianceFlag = 'Compliant' THEN 1 ELSE 0 END) AS FEFOCompliantDays,
       (SUM(CASE WHEN j.FEFOComplianceFlag = 'Compliant' THEN 1 ELSE 0 END) * 100.0) / COUNT(*) AS FEFOCompliancePct
FROM FactWarehouseInventory f
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
GROUP BY w.WarehouseID, w.WarehouseName, m.ColdStorageFlag
ORDER BY FEFOCompliancePct ASC, w.WarehouseID, m.ColdStorageFlag;

-- name: Q3_fefo_compliance_by_warehouse_category | opt
SELECT w.WarehouseID, w.WarehouseName, m.ColdStorageFlag,
       SUM(a.SnapshotLotDays) AS TotalLotDays,
       SUM(a.FEFOCompliantDays) AS FEFOCompliantDays,
       (SUM(a.FEFOCompliantDays) * 100.0) / SUM(a.SnapshotLotDays) AS FEFOCompliancePct
FROM AggWarehouseMonthly a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
GROUP BY w.WarehouseID, w.WarehouseName, m.ColdStorageFlag
ORDER BY FEFOCompliancePct ASC, w.WarehouseID, m.ColdStorageFlag;

-- name: K4_carrier_otif_and_freight | base
SELECT c.CarrierID, c.CarrierName, c.TransportMode,
       COUNT(*) AS ShipmentLines,
       SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
       (SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) * 100.0) / COUNT(*) AS OTIFPct,
       SUM(f.FreightCostUSD) AS TotalFreightUSD
FROM FactManufacturerDelivery f
JOIN DimCarrier c ON c.CarrierKey = f.CarrierKey
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
GROUP BY c.CarrierID, c.CarrierName, c.TransportMode
ORDER BY OTIFPct DESC, c.CarrierID;

-- name: K4_carrier_otif_and_freight | opt
SELECT c.CarrierID, c.CarrierName, c.TransportMode,
       SUM(a.ShipmentLines) AS ShipmentLines,
       SUM(a.OTIFLines) AS OTIFLines,
       (SUM(a.OTIFLines) * 100.0) / SUM(a.ShipmentLines) AS OTIFPct,
       SUM(a.FreightCostUSD) AS TotalFreightUSD
FROM AggReplenishmentMonthly a
JOIN DimCarrier c ON c.CarrierKey = a.CarrierKey
GROUP BY c.CarrierID, c.CarrierName, c.TransportMode
ORDER BY OTIFPct DESC, c.CarrierID;

-- name: K5_cold_chain_near_expiry_summary | base
SELECT m.ColdStorageFlag, d.Year,
       SUM(CASE WHEN j.NearExpiryFlag = 'Near expiry' THEN 1 ELSE 0 END) AS NearExpiryLotDays,
       SUM(f.DamagedQuantityPacks) AS DamagedPacks,
       SUM(f.ExpiredQuantityPacks) AS ExpiredPacks
FROM FactWarehouseInventory f
JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
GROUP BY m.ColdStorageFlag, d.Year
ORDER BY m.ColdStorageFlag, d.Year;

-- name: K5_cold_chain_near_expiry_summary | opt
SELECT m.ColdStorageFlag, a.Year,
       SUM(a.NearExpiryLotDays) AS NearExpiryLotDays,
       SUM(a.TotalDamagedPacks) AS DamagedPacks,
       SUM(a.TotalExpiredPacks) AS ExpiredPacks
FROM AggWarehouseMonthly a
JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
GROUP BY m.ColdStorageFlag, a.Year
ORDER BY m.ColdStorageFlag, a.Year;

-- name: K6_warehouse_inbound_damage_shortage | base
SELECT w.WarehouseID, w.WarehouseName,
       SUM(f.ShippedQuantityPacks) AS ShippedPacks,
       SUM(f.ReceivedQuantityPacks) AS ReceivedPacks,
       SUM(f.DamagedQuantityPacks) AS DamagedPacks,
       SUM(f.ShortQuantityPacks) AS ShortPacks
FROM FactManufacturerDelivery f
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
GROUP BY w.WarehouseID, w.WarehouseName
ORDER BY w.WarehouseID;

-- name: K6_warehouse_inbound_damage_shortage | opt
SELECT w.WarehouseID, w.WarehouseName,
       SUM(a.ShippedPacks) AS ShippedPacks,
       SUM(a.ReceivedPacks) AS ReceivedPacks,
       SUM(a.DamagedPacks) AS DamagedPacks,
       SUM(a.ShortPacks) AS ShortPacks
FROM AggReplenishmentMonthly a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
GROUP BY w.WarehouseID, w.WarehouseName
ORDER BY w.WarehouseID;
