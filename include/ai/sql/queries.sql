-- Enterprise multi-fact benchmark queries (Base over 6 Fact tables vs Opt over AggEnterprise summaries).
-- Both variants must return mathematically identical result sets.

-- name: Q1_enterprise_supply_vs_demand_gap | base
WITH mfg AS (
    SELECT m.DiseaseCategory, SUM(f.ActualQuantityPacks) AS ProducedPacks
    FROM FactManufacturing f
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1
),
sls AS (
    SELECT m.DiseaseCategory, SUM(f.QuantitySoldPacks) AS PharmacySoldPacks,
           ROUND(SUM(f.NetSalesAmount), 2) AS PharmacyNetSalesUSD
    FROM FactPharmacySales f
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1
),
hsp AS (
    SELECT m.DiseaseCategory, SUM(f.RequestedQuantityPacks) AS HospitalRequestedPacks,
           SUM(f.UnfulfilledDemandPacks) AS HospitalUnfulfilledPacks
    FROM FactHospitalDemand f
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1
),
cats AS (
    SELECT DISTINCT DiseaseCategory FROM DimMedicine WHERE IsCurrent = 'Y'
)
SELECT c.DiseaseCategory,
       COALESCE(mfg.ProducedPacks, 0) AS ProducedPacks,
       COALESCE(sls.PharmacySoldPacks, 0) AS PharmacySoldPacks,
       COALESCE(sls.PharmacyNetSalesUSD, 0.0) AS PharmacyNetSalesUSD,
       COALESCE(hsp.HospitalRequestedPacks, 0) AS HospitalRequestedPacks,
       COALESCE(hsp.HospitalUnfulfilledPacks, 0) AS HospitalUnfulfilledPacks
FROM cats c
LEFT JOIN mfg ON mfg.DiseaseCategory = c.DiseaseCategory
LEFT JOIN sls ON sls.DiseaseCategory = c.DiseaseCategory
LEFT JOIN hsp ON hsp.DiseaseCategory = c.DiseaseCategory
ORDER BY c.DiseaseCategory;

-- name: Q1_enterprise_supply_vs_demand_gap | opt
SELECT m.DiseaseCategory,
       SUM(a.MfgProducedPacks) AS ProducedPacks,
       SUM(a.PharmacySoldPacks) AS PharmacySoldPacks,
       ROUND(SUM(a.PharmacyNetSalesUSD), 2) AS PharmacyNetSalesUSD,
       SUM(a.HospitalRequestedPacks) AS HospitalRequestedPacks,
       SUM(a.HospitalUnfulfilledPacks) AS HospitalUnfulfilledPacks
FROM AggEnterpriseSku360Monthly a
JOIN DimMedicine m ON m.MedicineID = a.MedicineID AND m.IsCurrent = 'Y'
GROUP BY m.DiseaseCategory
ORDER BY m.DiseaseCategory;

-- name: Q2_warehouse_inventory_risk_and_fefo | base
SELECT w.WarehouseID, w.WarehouseName, d.Year, d.MonthNumber,
       COUNT(*) AS SnapshotLotDays,
       SUM(CASE WHEN j.StockoutFlag = 'Stockout' THEN 1 ELSE 0 END) AS StockoutEvents,
       SUM(CASE WHEN j.NearExpiryFlag = 'Near expiry' THEN 1 ELSE 0 END) AS NearExpiryLotDays,
       SUM(CASE WHEN j.FEFOComplianceFlag = 'FEFO compliant' THEN 1 ELSE 0 END) AS FEFOCompliantDays,
       SUM(f.ExpiredQuantityPacks) AS TotalExpiredPacks
FROM FactWarehouseInventory f
JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
GROUP BY 1, 2, 3, 4
ORDER BY 1, 3, 4;

-- name: Q2_warehouse_inventory_risk_and_fefo | opt
SELECT w.WarehouseID, w.WarehouseName, a.Year, a.MonthNumber,
       SUM(a.SnapshotLotDays) AS SnapshotLotDays,
       SUM(a.StockoutEvents) AS StockoutEvents,
       SUM(a.NearExpiryLotDays) AS NearExpiryLotDays,
       SUM(a.FEFOCompliantDays) AS FEFOCompliantDays,
       SUM(a.TotalExpiredPacks) AS TotalExpiredPacks
FROM AggEnterpriseLocationBalance a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
GROUP BY 1, 2, 3, 4
ORDER BY 1, 3, 4;

-- name: Q3_cold_chain_thermal_exposure_by_asset | base
SELECT dv.AssetType, d.Year, d.MonthNumber,
       COUNT(*) AS ReadingsCount,
       SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionCount,
       SUM(CASE WHEN j.DoorOpenFlag = 'Door open' THEN 1 ELSE 0 END) AS DoorOpenCount,
       ROUND(AVG(f.TemperatureC), 3) AS AvgTempC,
       MAX(f.ShockG) AS MaxShockG
FROM FactIoTTelemetry f
JOIN DimDate d ON d.DateKey = f.EventDateKey
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;

-- name: Q3_cold_chain_thermal_exposure_by_asset | opt
SELECT a.AssetType, a.Year, a.MonthNumber,
       SUM(a.ReadingsCount) AS ReadingsCount,
       SUM(a.ExcursionCount) AS ExcursionCount,
       SUM(a.DoorOpenCount) AS DoorOpenCount,
       ROUND(SUM(a.SumTempC) * 1.0 / SUM(a.ReadingsCount), 3) AS AvgTempC,
       MAX(a.MaxShockG) AS MaxShockG
FROM AggEnterpriseHourlyThermal a
GROUP BY 1, 2, 3
ORDER BY 1, 2, 3;

-- name: K4_enterprise_batch_e2e_value_chain | base
WITH iot_s AS (
    SELECT ShipmentID, SUM(CASE WHEN ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS TransitExcursions
    FROM FactIoTTelemetry WHERE ShipmentID IS NOT NULL AND ShipmentID <> ''
    GROUP BY ShipmentID
),
sls_b AS (
    SELECT ProductionBatchID, SUM(QuantitySoldPacks) AS SoldPacks
    FROM FactPharmacySales WHERE ProductionBatchID IS NOT NULL AND ProductionBatchID <> ''
    GROUP BY ProductionBatchID
),
dlv_b AS (
    SELECT DISTINCT m.DiseaseCategory, dlv.ProductionBatchID
    FROM FactManufacturerDelivery dlv
    JOIN DimMedicine m ON m.MedicineKey = dlv.MedicineKey
),
by_cat AS (
    SELECT db.DiseaseCategory, COALESCE(SUM(sb.SoldPacks), 0) AS LinkedBatchSoldPacks
    FROM dlv_b db
    LEFT JOIN sls_b sb ON sb.ProductionBatchID = db.ProductionBatchID
    GROUP BY db.DiseaseCategory
)
SELECT m.DiseaseCategory,
       COUNT(DISTINCT dlv.ShipmentID) AS TotalShipments,
       SUM(dlv.ShippedQuantityPacks) AS ShippedPacks,
       COALESCE(SUM(iot_s.TransitExcursions), 0) AS TransitExcursions,
       COALESCE(c.LinkedBatchSoldPacks, 0) AS LinkedBatchSoldPacks
FROM FactManufacturerDelivery dlv
JOIN DimMedicine m ON m.MedicineKey = dlv.MedicineKey
LEFT JOIN iot_s ON iot_s.ShipmentID = dlv.ShipmentID
LEFT JOIN by_cat c ON c.DiseaseCategory = m.DiseaseCategory
GROUP BY m.DiseaseCategory, c.LinkedBatchSoldPacks
ORDER BY m.DiseaseCategory;

-- name: K4_enterprise_batch_e2e_value_chain | opt
WITH by_batch AS (
    SELECT MedicineKey, ProductionBatchID, MAX(DownstreamSoldPacks) AS BatchSoldPacks
    FROM AggEnterpriseTraceability
    GROUP BY MedicineKey, ProductionBatchID
),
by_cat AS (
    SELECT m.DiseaseCategory, SUM(b.BatchSoldPacks) AS LinkedBatchSoldPacks
    FROM by_batch b
    JOIN DimMedicine m ON m.MedicineKey = b.MedicineKey
    GROUP BY m.DiseaseCategory
)
SELECT m.DiseaseCategory,
       COUNT(DISTINCT a.ShipmentID) AS TotalShipments,
       SUM(a.ShippedQuantityPacks) AS ShippedPacks,
       SUM(a.TransitExcursions) AS TransitExcursions,
       COALESCE(c.LinkedBatchSoldPacks, 0) AS LinkedBatchSoldPacks
FROM AggEnterpriseTraceability a
JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
LEFT JOIN by_cat c ON c.DiseaseCategory = m.DiseaseCategory
GROUP BY m.DiseaseCategory, c.LinkedBatchSoldPacks
ORDER BY m.DiseaseCategory;

-- name: K5_top_unfulfilled_medicines | base
SELECT m.MedicineID, m.MedName,
       SUM(f.RequestedQuantityPacks) AS RequestedPacks,
       SUM(f.UnfulfilledDemandPacks) AS UnfulfilledPacks,
       SUM(f.StockoutDays) AS HospitalStockoutDays
FROM FactHospitalDemand f
JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
GROUP BY m.MedicineID, m.MedName
ORDER BY UnfulfilledPacks DESC, m.MedicineID
LIMIT 15;

-- name: K5_top_unfulfilled_medicines | opt
SELECT a.MedicineID, m.MedName,
       SUM(a.HospitalRequestedPacks) AS RequestedPacks,
       SUM(a.HospitalUnfulfilledPacks) AS UnfulfilledPacks,
       SUM(a.HospitalStockoutDays) AS HospitalStockoutDays
FROM AggEnterpriseSku360Monthly a
JOIN DimMedicine m ON m.MedicineID = a.MedicineID AND m.IsCurrent = 'Y'
GROUP BY a.MedicineID, m.MedName
ORDER BY UnfulfilledPacks DESC, a.MedicineID
LIMIT 15;

-- name: K6_cold_storage_carrier_otif_matrix | base
SELECT v.CarrierID, v.CarrierName, v.TransportMode,
       COUNT(*) AS ShipmentLines,
       SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
       ROUND(SUM(f.FreightCostUSD), 2) AS TotalFreightUSD
FROM FactManufacturerDelivery f
JOIN DimVehicle v ON v.VehicleKey = f.VehicleKey
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
GROUP BY 1, 2, 3
ORDER BY 1, 3;

-- name: K6_cold_storage_carrier_otif_matrix | opt
SELECT v.CarrierID, v.CarrierName, v.TransportMode,
       COUNT(*) AS ShipmentLines,
       SUM(CASE WHEN a.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
       ROUND(SUM(a.FreightCostUSD), 2) AS TotalFreightUSD
FROM AggEnterpriseTraceability a
JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
GROUP BY 1, 2, 3
ORDER BY 1, 3;
