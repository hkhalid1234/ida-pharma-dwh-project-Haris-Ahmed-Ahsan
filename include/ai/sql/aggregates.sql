-- Enterprise pre-aggregated summary tables for the All Integrated (AI) Data Mart.
-- Rebuilt cleanly after each load so query performance and cross-mart BI match 100%.

DROP TABLE IF EXISTS AggEnterpriseSku360Monthly;
CREATE TABLE AggEnterpriseSku360Monthly AS
WITH mfg AS (
    SELECT d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
           m.MedicineID,
           SUM(f.ActualQuantityPacks) AS MfgProducedPacks,
           SUM(f.RejectedQuantityPacks) AS MfgRejectedPacks,
           SUM(f.TotalManufacturingCostUSD) AS MfgCostUSD
    FROM FactManufacturing f
    JOIN DimDate d ON d.DateKey = f.OrderDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1, 2, 3, 4, 5
),
dlv AS (
    SELECT d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
           m.MedicineID,
           COUNT(*) AS ShipmentLines,
           SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
           SUM(f.ShippedQuantityPacks) AS ShippedPacks,
           SUM(f.ReceivedQuantityPacks) AS DeliveredPacks,
           SUM(f.DamagedQuantityPacks) AS DeliveryDamagedPacks,
           SUM(f.FreightCostUSD) AS FreightCostUSD
    FROM FactManufacturerDelivery f
    JOIN DimDate d ON d.DateKey = f.ActualDeliveryDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
    GROUP BY 1, 2, 3, 4, 5
),
wh_max_dt AS (
    SELECT d.Year, d.MonthNumber, f.WarehouseKey, f.MedicineKey, f.WarehouseLotID,
           MAX(f.SnapshotDateKey) AS MaxSnapKey
    FROM FactWarehouseInventory f
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    GROUP BY 1, 2, 3, 4, 5
),
wh_eom AS (
    SELECT d.Year, d.MonthNumber, m.MedicineID,
           SUM(f.ClosingQuantityPacks) AS MonthEndClosingPacks,
           SUM(CASE WHEN f.DaysToExpiry <= 90 THEN f.ClosingQuantityPacks ELSE 0 END) AS Expiry90dPacks,
           SUM(CASE WHEN f.DaysToExpiry <= 180 THEN f.ClosingQuantityPacks ELSE 0 END) AS Expiry180dPacks
    FROM FactWarehouseInventory f
    JOIN wh_max_dt mx ON f.SnapshotDateKey = mx.MaxSnapKey
        AND f.WarehouseKey = mx.WarehouseKey AND f.MedicineKey = mx.MedicineKey AND f.WarehouseLotID = mx.WarehouseLotID
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1, 2, 3
),
inv AS (
    SELECT d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
           m.MedicineID,
           COUNT(*) AS SnapshotLotDays,
           SUM(CASE WHEN j.StockoutFlag = 'Stockout' THEN 1 ELSE 0 END) AS StockoutLotDays,
           SUM(CASE WHEN j.NearExpiryFlag = 'Near expiry' THEN 1 ELSE 0 END) AS NearExpiryLotDays,
           SUM(CASE WHEN j.FEFOComplianceFlag = 'FEFO compliant' THEN 1 ELSE 0 END) AS FEFOCompliantDays,
           SUM(f.ExpiredQuantityPacks) AS ExpiredPacks,
           SUM(f.DamagedQuantityPacks) AS WhDamagedPacks,
           MAX(f.AllocatedBinCapacityPacks) AS PeakAllocatedBinPacks
    FROM FactWarehouseInventory f
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
    GROUP BY 1, 2, 3, 4, 5
),
sls AS (
    SELECT d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
           m.MedicineID,
           COUNT(*) AS SalesTxns,
           SUM(f.QuantitySoldPacks) AS PharmacySoldPacks,
           SUM(f.NetSalesAmount) AS PharmacyNetSalesUSD,
           SUM(f.CostOfGoodsSold) AS PharmacyCogsUSD,
           SUM(f.ReturnedQuantityPacks) AS PharmacyReturnedPacks
    FROM FactPharmacySales f
    JOIN DimDate d ON d.DateKey = f.SalesDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1, 2, 3, 4, 5
),
hsp AS (
    SELECT d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
           m.MedicineID,
           SUM(f.ForecastDemandPacks) AS HospitalForecastPacks,
           SUM(f.RequestedQuantityPacks) AS HospitalRequestedPacks,
           SUM(f.ConsumedQuantityPacks) AS HospitalConsumedPacks,
           SUM(f.UnfulfilledDemandPacks) AS HospitalUnfulfilledPacks,
           SUM(f.ClosingStockPacks) AS HospitalClosingPacks,
           SUM(f.StockoutDays) AS HospitalStockoutDays
    FROM FactHospitalDemand f
    JOIN DimDate d ON d.DateKey = f.MonthDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1, 2, 3, 4, 5
),
all_keys AS (
    SELECT Year, Quarter, MonthNumber, YearMonth, MedicineID FROM mfg
    UNION
    SELECT Year, Quarter, MonthNumber, YearMonth, MedicineID FROM dlv
    UNION
    SELECT Year, Quarter, MonthNumber, YearMonth, MedicineID FROM inv
    UNION
    SELECT Year, Quarter, MonthNumber, YearMonth, MedicineID FROM sls
    UNION
    SELECT Year, Quarter, MonthNumber, YearMonth, MedicineID FROM hsp
)
SELECT k.Year, k.Quarter, k.MonthNumber, k.YearMonth, k.MedicineID,
       COALESCE(mfg.MfgProducedPacks, 0) AS MfgProducedPacks,
       COALESCE(mfg.MfgRejectedPacks, 0) AS MfgRejectedPacks,
       ROUND(COALESCE(mfg.MfgCostUSD, 0.0), 2) AS MfgCostUSD,
       COALESCE(dlv.ShipmentLines, 0) AS ShipmentLines,
       COALESCE(dlv.OTIFLines, 0) AS OTIFLines,
       COALESCE(dlv.DeliveredPacks, 0) AS DeliveredPacks,
       ROUND(COALESCE(dlv.FreightCostUSD, 0.0), 2) AS FreightCostUSD,
       COALESCE(eom.MonthEndClosingPacks, 0) AS MonthEndClosingPacks,
       COALESCE(eom.Expiry90dPacks, 0) AS Expiry90dPacks,
       COALESCE(eom.Expiry180dPacks, 0) AS Expiry180dPacks,
       COALESCE(inv.SnapshotLotDays, 0) AS SnapshotLotDays,
       COALESCE(inv.StockoutLotDays, 0) AS StockoutLotDays,
       COALESCE(inv.NearExpiryLotDays, 0) AS NearExpiryLotDays,
       COALESCE(inv.FEFOCompliantDays, 0) AS FEFOCompliantDays,
       COALESCE(inv.ExpiredPacks, 0) AS ExpiredPacks,
       COALESCE(sls.SalesTxns, 0) AS SalesTxns,
       COALESCE(sls.PharmacySoldPacks, 0) AS PharmacySoldPacks,
       ROUND(COALESCE(sls.PharmacyNetSalesUSD, 0.0), 2) AS PharmacyNetSalesUSD,
       ROUND(COALESCE(sls.PharmacyCogsUSD, 0.0), 2) AS PharmacyCogsUSD,
       COALESCE(sls.PharmacyReturnedPacks, 0) AS PharmacyReturnedPacks,
       COALESCE(hsp.HospitalForecastPacks, 0) AS HospitalForecastPacks,
       COALESCE(hsp.HospitalRequestedPacks, 0) AS HospitalRequestedPacks,
       COALESCE(hsp.HospitalConsumedPacks, 0) AS HospitalConsumedPacks,
       COALESCE(hsp.HospitalUnfulfilledPacks, 0) AS HospitalUnfulfilledPacks,
       COALESCE(hsp.HospitalClosingPacks, 0) AS HospitalClosingPacks,
       COALESCE(hsp.HospitalStockoutDays, 0) AS HospitalStockoutDays
FROM all_keys k
LEFT JOIN mfg ON mfg.YearMonth = k.YearMonth AND mfg.MedicineID = k.MedicineID
LEFT JOIN dlv ON dlv.YearMonth = k.YearMonth AND dlv.MedicineID = k.MedicineID
LEFT JOIN inv ON inv.YearMonth = k.YearMonth AND inv.MedicineID = k.MedicineID
LEFT JOIN wh_eom eom ON eom.Year = k.Year AND eom.MonthNumber = k.MonthNumber AND eom.MedicineID = k.MedicineID
LEFT JOIN sls ON sls.YearMonth = k.YearMonth AND sls.MedicineID = k.MedicineID
LEFT JOIN hsp ON hsp.YearMonth = k.YearMonth AND hsp.MedicineID = k.MedicineID;

DROP TABLE IF EXISTS AggEnterpriseLocationBalance;
CREATE TABLE AggEnterpriseLocationBalance AS
WITH max_dt AS (
    SELECT d.Year, d.MonthNumber, f.WarehouseKey, m.MedicineID, f.WarehouseLotID,
           MAX(f.SnapshotDateKey) AS MaxSnapKey
    FROM FactWarehouseInventory f
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1, 2, 3, 4, 5
),
eom AS (
    SELECT d.Year, d.MonthNumber, f.WarehouseKey, m.MedicineID,
           SUM(f.ClosingQuantityPacks) AS MonthEndClosingPacks,
           SUM(f.AvailableQuantityPacks) AS MonthEndAvailablePacks,
           SUM(f.QuarantineQuantityPacks) AS MonthEndQuarantinePacks,
           SUM(f.AllocatedBinCapacityPacks) AS MonthEndAllocatedBinPacks
    FROM FactWarehouseInventory f
    JOIN max_dt mx ON f.SnapshotDateKey = mx.MaxSnapKey
        AND f.WarehouseKey = mx.WarehouseKey AND f.WarehouseLotID = mx.WarehouseLotID
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
    GROUP BY 1, 2, 3, 4
)
SELECT d.Year, d.Quarter, d.MonthNumber,
       (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
       f.WarehouseKey, m.MedicineID,
       COALESCE(eom.MonthEndClosingPacks, 0) AS MonthEndClosingPacks,
       COALESCE(eom.MonthEndAvailablePacks, 0) AS MonthEndAvailablePacks,
       COALESCE(eom.MonthEndQuarantinePacks, 0) AS MonthEndQuarantinePacks,
       COALESCE(eom.MonthEndAllocatedBinPacks, 0) AS MonthEndAllocatedBinPacks,
       COUNT(*) AS SnapshotLotDays,
       SUM(CASE WHEN j.StockoutFlag = 'Stockout' THEN 1 ELSE 0 END) AS StockoutEvents,
       SUM(CASE WHEN j.NearExpiryFlag = 'Near expiry' THEN 1 ELSE 0 END) AS NearExpiryLotDays,
       SUM(CASE WHEN j.FEFOComplianceFlag = 'FEFO compliant' THEN 1 ELSE 0 END) AS FEFOCompliantDays,
       SUM(f.ReceivedQuantityPacks) AS TotalReceivedPacks,
       SUM(f.ShippedQuantityPacks) AS TotalShippedPacks,
       SUM(f.DamagedQuantityPacks) AS TotalDamagedPacks,
       SUM(f.ExpiredQuantityPacks) AS TotalExpiredPacks
FROM FactWarehouseInventory f
JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
LEFT JOIN eom ON eom.Year = d.Year AND eom.MonthNumber = d.MonthNumber
    AND eom.WarehouseKey = f.WarehouseKey AND eom.MedicineID = m.MedicineID
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9, 10;

DROP TABLE IF EXISTS AggEnterpriseHourlyThermal;
CREATE TABLE AggEnterpriseHourlyThermal AS
SELECT d.Year, d.Quarter, d.MonthNumber,
       (CAST(d.Year AS INT) * 100 + CAST(d.MonthNumber AS INT)) AS YearMonth,
       dv.AssetType,
       f.WarehouseKey,
       f.StorageZoneID,
       f.VehicleKey,
       COUNT(*) AS ReadingsCount,
       SUM(CASE WHEN j.TemperatureBreachFlag = 'Temp breach' THEN 1 ELSE 0 END) AS TempBreachCount,
       SUM(CASE WHEN j.HumidityBreachFlag = 'Humidity breach' THEN 1 ELSE 0 END) AS HumidityBreachCount,
       SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionCount,
       SUM(CASE WHEN j.DoorOpenFlag = 'Door open' THEN 1 ELSE 0 END) AS DoorOpenCount,
       SUM(f.TemperatureC) AS SumTempC,
       MAX(f.TemperatureC) AS MaxTempC,
       MAX(f.ShockG) AS MaxShockG,
       SUM(f.DataLatencySeconds) AS SumLatencySec
FROM FactIoTTelemetry f
JOIN DimDate d ON d.DateKey = f.EventDateKey
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8;

DROP TABLE IF EXISTS AggEnterpriseTraceability;
CREATE TABLE AggEnterpriseTraceability AS
WITH iot_shp AS (
    SELECT ShipmentID,
           COUNT(*) AS TransitReadings,
           SUM(CASE WHEN ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS TransitExcursions,
           MAX(ShockG) AS MaxTransitShockG
    FROM FactIoTTelemetry
    WHERE ShipmentID IS NOT NULL AND ShipmentID <> ''
    GROUP BY ShipmentID
),
wh_latest AS (
    SELECT InboundShipmentID, InboundShipmentLineNumber, WarehouseLotID,
           MAX(SnapshotDateKey) AS LatestSnapshotDateKey,
           MIN(DaysToExpiry) AS MinDaysToExpiry
    FROM FactWarehouseInventory
    WHERE InboundShipmentID IS NOT NULL AND InboundShipmentID <> ''
    GROUP BY 1, 2, 3
),
wh_qty AS (
    SELECT w.InboundShipmentID, w.InboundShipmentLineNumber, w.WarehouseLotID,
           w.LatestSnapshotDateKey, w.MinDaysToExpiry,
           SUM(f.ClosingQuantityPacks) AS LatestClosingPacks
    FROM wh_latest w
    JOIN FactWarehouseInventory f ON f.InboundShipmentID = w.InboundShipmentID
        AND f.InboundShipmentLineNumber = w.InboundShipmentLineNumber
        AND f.WarehouseLotID = w.WarehouseLotID
        AND f.SnapshotDateKey = w.LatestSnapshotDateKey
    GROUP BY 1, 2, 3, 4, 5
),
sls_lot AS (
    SELECT ProductionBatchID,
           SUM(QuantitySoldPacks) AS DownstreamSoldPacks,
           ROUND(SUM(NetSalesAmount), 2) AS DownstreamNetSalesUSD
    FROM FactPharmacySales
    WHERE ProductionBatchID IS NOT NULL AND ProductionBatchID <> ''
    GROUP BY 1
)
SELECT dlv.ShipmentID, dlv.ShipmentLineNumber, dlv.ProductionBatchID,
       dlv.MedicineKey, dlv.WarehouseKey, dlv.VehicleKey,
       dlv.ActualDeliveryDateKey, j.OTIFFlag,
       dlv.ShippedQuantityPacks, dlv.ReceivedQuantityPacks,
       dlv.DamagedQuantityPacks, dlv.ShortQuantityPacks, dlv.FreightCostUSD,
       COALESCE(iot.TransitReadings, 0) AS TransitReadings,
       COALESCE(iot.TransitExcursions, 0) AS TransitExcursions,
       ROUND(COALESCE(iot.MaxTransitShockG, 0.0), 3) AS MaxTransitShockG,
       wq.WarehouseLotID, wq.LatestSnapshotDateKey,
       COALESCE(wq.LatestClosingPacks, 0) AS LatestClosingPacks,
       wq.MinDaysToExpiry,
       COALESCE(sl.DownstreamSoldPacks, 0) AS DownstreamSoldPacks,
       COALESCE(sl.DownstreamNetSalesUSD, 0.0) AS DownstreamNetSalesUSD
FROM FactManufacturerDelivery dlv
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = dlv.DeliveryJunkKey
LEFT JOIN iot_shp iot ON iot.ShipmentID = dlv.ShipmentID
LEFT JOIN wh_qty wq ON wq.InboundShipmentID = dlv.ShipmentID AND wq.InboundShipmentLineNumber = dlv.ShipmentLineNumber
LEFT JOIN sls_lot sl ON sl.ProductionBatchID = dlv.ProductionBatchID;
