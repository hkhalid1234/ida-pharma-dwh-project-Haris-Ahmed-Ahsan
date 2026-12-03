-- Pre-aggregated summary tables for IER (rebuilt after every load).
-- Note: CAST(d.Year AS INTEGER) avoids DuckDB SMALLINT * 100 overflow.

DROP TABLE IF EXISTS AggWarehouseMonthly;
CREATE TABLE AggWarehouseMonthly AS
WITH lot_month_end AS (
    SELECT f.WarehouseKey, f.MedicineKey, f.WarehouseLotID,
           d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INTEGER) * 100 + d.MonthNumber) AS YearMonth,
           MAX(f.SnapshotDateKey) AS LastSnapshotDateKey
    FROM FactWarehouseInventory f
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    GROUP BY f.WarehouseKey, f.MedicineKey, f.WarehouseLotID, d.Year, d.Quarter, d.MonthNumber
),
end_bal AS (
    SELECT lme.Year, lme.Quarter, lme.MonthNumber, lme.YearMonth,
           lme.WarehouseKey, lme.MedicineKey,
           SUM(f.ClosingQuantityPacks) AS MonthEndClosingPacks,
           SUM(f.AvailableQuantityPacks) AS MonthEndAvailablePacks,
           SUM(f.QuarantineQuantityPacks) AS MonthEndQuarantinePacks,
           SUM(f.AllocatedBinCapacityPacks) AS MonthEndAllocatedBinPacks
    FROM lot_month_end lme
    JOIN FactWarehouseInventory f
      ON f.WarehouseKey = lme.WarehouseKey
     AND f.MedicineKey = lme.MedicineKey
     AND f.WarehouseLotID = lme.WarehouseLotID
     AND f.SnapshotDateKey = lme.LastSnapshotDateKey
    GROUP BY lme.Year, lme.Quarter, lme.MonthNumber, lme.YearMonth, lme.WarehouseKey, lme.MedicineKey
),
activity AS (
    SELECT d.Year, d.Quarter, d.MonthNumber,
           (CAST(d.Year AS INTEGER) * 100 + d.MonthNumber) AS YearMonth,
           f.WarehouseKey, f.MedicineKey,
           COUNT(*) AS SnapshotLotDays,
           SUM(CASE WHEN j.StockoutFlag = 'Stockout' THEN 1 ELSE 0 END) AS StockoutEvents,
           SUM(CASE WHEN j.NearExpiryFlag = 'Near expiry' THEN 1 ELSE 0 END) AS NearExpiryLotDays,
           SUM(CASE WHEN j.FEFOComplianceFlag = 'Compliant' THEN 1 ELSE 0 END) AS FEFOCompliantDays,
           SUM(f.ReceivedQuantityPacks) AS TotalReceivedPacks,
           SUM(f.PickedQuantityPacks) AS TotalPickedPacks,
           SUM(f.ShippedQuantityPacks) AS TotalShippedPacks,
           SUM(f.DamagedQuantityPacks) AS TotalDamagedPacks,
           SUM(f.ExpiredQuantityPacks) AS TotalExpiredPacks
    FROM FactWarehouseInventory f
    JOIN DimDate d ON d.DateKey = f.SnapshotDateKey
    JOIN DimWarehouseJunk j ON j.WarehouseJunkKey = f.WarehouseJunkKey
    GROUP BY d.Year, d.Quarter, d.MonthNumber, f.WarehouseKey, f.MedicineKey
)
SELECT a.Year, a.Quarter, a.MonthNumber, a.YearMonth, a.WarehouseKey, a.MedicineKey,
       e.MonthEndClosingPacks, e.MonthEndAvailablePacks, e.MonthEndQuarantinePacks, e.MonthEndAllocatedBinPacks,
       a.SnapshotLotDays, a.StockoutEvents, a.NearExpiryLotDays, a.FEFOCompliantDays,
       a.TotalReceivedPacks, a.TotalPickedPacks, a.TotalShippedPacks, a.TotalDamagedPacks, a.TotalExpiredPacks
FROM activity a
JOIN end_bal e
  ON e.YearMonth = a.YearMonth AND e.WarehouseKey = a.WarehouseKey AND e.MedicineKey = a.MedicineKey;

DROP TABLE IF EXISTS AggReplenishmentMonthly;
CREATE TABLE AggReplenishmentMonthly AS
SELECT d.Year, d.Quarter, d.MonthNumber,
       (CAST(d.Year AS INTEGER) * 100 + d.MonthNumber) AS YearMonth,
       f.WarehouseKey, f.CarrierKey, f.PlantKey, f.MedicineKey,
       COUNT(*) AS ShipmentLines,
       SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
       SUM(CASE WHEN j.OnTimeDeliveryFlag = 'On time' THEN 1 ELSE 0 END) AS OnTimeLines,
       SUM(CASE WHEN j.InFullDeliveryFlag = 'In full' THEN 1 ELSE 0 END) AS InFullLines,
       SUM(CASE WHEN j.TemperatureExcursionFlag = 'Excursion' THEN 1 ELSE 0 END) AS ExcursionLines,
       SUM(f.ShippedQuantityPacks) AS ShippedPacks,
       SUM(f.ReceivedQuantityPacks) AS ReceivedPacks,
       SUM(f.DamagedQuantityPacks) AS DamagedPacks,
       SUM(f.ShortQuantityPacks) AS ShortPacks,
       SUM(f.FreightCostUSD) AS FreightCostUSD,
       SUM(f.TransitHours) AS TotalTransitHours
FROM FactManufacturerDelivery f
JOIN DimDate d ON d.DateKey = f.ActualDeliveryDateKey
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
GROUP BY d.Year, d.Quarter, d.MonthNumber, f.WarehouseKey, f.CarrierKey, f.PlantKey, f.MedicineKey;
