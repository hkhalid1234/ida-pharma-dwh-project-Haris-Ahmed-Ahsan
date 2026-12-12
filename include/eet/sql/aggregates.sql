-- Pre-aggregated summary tables for EET (rebuilt after every incremental load).
-- Note: CAST(d.Year AS INTEGER) avoids DuckDB SMALLINT * 100 overflow.

DROP TABLE IF EXISTS AggHourlyThermalExposure;
CREATE TABLE AggHourlyThermalExposure AS
SELECT f.EventDateKey,
       d.Year,
       d.Quarter,
       d.MonthNumber,
       (CAST(d.Year AS INTEGER) * 100 + d.MonthNumber) AS YearMonth,
       f.EventHour,
       dv.AssetType,
       dv.DeviceType,
       CASE WHEN f.StorageMaxTempC <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END AS ThermalBand,
       f.WarehouseKey,
       f.StorageZoneID,
       f.VehicleKey,
       COUNT(*) AS ReadingsCount,
       SUM(CASE WHEN j.TemperatureBreachFlag = 'Temp breach' THEN 1 ELSE 0 END) AS TempBreachCount,
       SUM(CASE WHEN j.HumidityBreachFlag = 'Humidity breach' THEN 1 ELSE 0 END) AS HumidityBreachCount,
       SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionCount,
       SUM(CASE WHEN j.DoorOpenFlag = 'Door open' THEN 1 ELSE 0 END) AS DoorOpenCount,
       SUM(CASE WHEN j.ReadingQuality = 'Suspect' THEN 1 ELSE 0 END) AS SuspectCount,
       SUM(CASE WHEN j.LateArrivalFlag = 'Late' THEN 1 ELSE 0 END) AS LateCount,
       SUM(f.TemperatureC) AS SumTempC,
       MIN(f.TemperatureC) AS MinTempC,
       MAX(f.TemperatureC) AS MaxTempC,
       SUM(f.RelativeHumidityPct) AS SumHumidityPct,
       MAX(f.RelativeHumidityPct) AS MaxHumidityPct,
       SUM(ABS(f.TempDeviationC)) AS SumAbsTempDeviationC,
       MAX(f.ShockG) AS MaxShockG,
       SUM(f.BatteryLevelPct) AS SumBatteryPct,
       SUM(f.SignalStrengthDbm) AS SumSignalDbm,
       SUM(f.DataLatencySeconds) AS SumLatencySec
FROM FactIoTTelemetry f
JOIN DimDate d ON d.DateKey = f.EventDateKey
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
GROUP BY f.EventDateKey, d.Year, d.Quarter, d.MonthNumber, f.EventHour,
         dv.AssetType, dv.DeviceType,
         CASE WHEN f.StorageMaxTempC <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END,
         f.WarehouseKey, f.StorageZoneID, f.VehicleKey;

DROP TABLE IF EXISTS AggMonthlyThermalExposure;
CREATE TABLE AggMonthlyThermalExposure AS
SELECT Year, Quarter, MonthNumber, YearMonth, AssetType, DeviceType, ThermalBand,
       WarehouseKey, StorageZoneID, VehicleKey,
       SUM(ReadingsCount) AS ReadingsCount,
       SUM(TempBreachCount) AS TempBreachCount,
       SUM(HumidityBreachCount) AS HumidityBreachCount,
       SUM(ExcursionCount) AS ExcursionCount,
       SUM(DoorOpenCount) AS DoorOpenCount,
       SUM(SuspectCount) AS SuspectCount,
       SUM(LateCount) AS LateCount,
       SUM(SumTempC) AS SumTempC,
       MIN(MinTempC) AS MinTempC,
       MAX(MaxTempC) AS MaxTempC,
       SUM(SumHumidityPct) AS SumHumidityPct,
       MAX(MaxHumidityPct) AS MaxHumidityPct,
       SUM(SumAbsTempDeviationC) AS SumAbsTempDeviationC,
       MAX(MaxShockG) AS MaxShockG,
       SUM(SumBatteryPct) AS SumBatteryPct,
       SUM(SumSignalDbm) AS SumSignalDbm,
       SUM(SumLatencySec) AS SumLatencySec
FROM AggHourlyThermalExposure
GROUP BY Year, Quarter, MonthNumber, YearMonth, AssetType, DeviceType, ThermalBand,
         WarehouseKey, StorageZoneID, VehicleKey;

DROP TABLE IF EXISTS AggCarrierOTIFMonthly;
CREATE TABLE AggCarrierOTIFMonthly AS
WITH shp_iot AS (
    SELECT f.ShipmentID,
           COUNT(*) AS TransitReadings,
           SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS TransitExcursions,
           MAX(f.ShockG) AS MaxTransitShockG
    FROM FactIoTTelemetry f
    WHERE f.ShipmentID IS NOT NULL AND f.ShipmentID <> ''
    GROUP BY f.ShipmentID
)
SELECT d.Year,
       d.Quarter,
       d.MonthNumber,
       (CAST(d.Year AS INTEGER) * 100 + d.MonthNumber) AS YearMonth,
       f.WarehouseKey,
       f.VehicleKey,
       f.MedicineKey,
       COUNT(*) AS ShipmentLines,
       SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
       SUM(CASE WHEN j.OnTimeDeliveryFlag = 'On time' THEN 1 ELSE 0 END) AS OnTimeLines,
       SUM(CASE WHEN j.InFullDeliveryFlag = 'In full' THEN 1 ELSE 0 END) AS InFullLines,
       SUM(CASE WHEN j.ColdChainRequiredFlag = 'Cold chain' THEN 1 ELSE 0 END) AS ColdChainLines,
       SUM(f.ShippedQuantityPacks) AS ShippedPacks,
       SUM(f.ReceivedQuantityPacks) AS ReceivedPacks,
       SUM(f.DamagedQuantityPacks) AS DamagedPacks,
       SUM(f.ShortQuantityPacks) AS ShortPacks,
       SUM(f.FreightCostUSD) AS FreightCostUSD,
       SUM(f.TransitHours) AS TotalTransitHours,
       SUM(COALESCE(si.TransitReadings, 0)) AS TransitIoTReadings,
       SUM(COALESCE(si.TransitExcursions, 0)) AS TransitIoTExcursions,
       MAX(COALESCE(si.MaxTransitShockG, 0.0)) AS MaxTransitShockG
FROM FactColdChainDelivery f
JOIN DimDate d ON d.DateKey = f.ActualDeliveryDateKey
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
LEFT JOIN shp_iot si ON si.ShipmentID = f.ShipmentID
GROUP BY d.Year, d.Quarter, d.MonthNumber, f.WarehouseKey, f.VehicleKey, f.MedicineKey;

DROP TABLE IF EXISTS AggTraceabilityLineage;
CREATE TABLE AggTraceabilityLineage AS
WITH shp_iot AS (
    SELECT f.ShipmentID,
           COUNT(*) AS TransitReadings,
           SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS TransitExcursions,
           MAX(f.ShockG) AS MaxTransitShockG
    FROM FactIoTTelemetry f
    WHERE f.ShipmentID IS NOT NULL AND f.ShipmentID <> ''
    GROUP BY f.ShipmentID
),
lot_latest AS (
    SELECT InboundShipmentID, InboundShipmentLineNumber, WarehouseLotID,
           MAX(SnapshotDateKey) AS MaxSnapDateKey
    FROM FactLotTraceability
    GROUP BY InboundShipmentID, InboundShipmentLineNumber, WarehouseLotID
),
lot_end AS (
    SELECT l.InboundShipmentID,
           l.InboundShipmentLineNumber,
           MAX(l.WarehouseLotID) AS WarehouseLotID,
           MAX(l.MaxSnapDateKey) AS LatestSnapshotDateKey,
           SUM(f.ClosingQuantityPacks) AS LatestClosingPacks,
           MIN(f.DaysToExpiry) AS MinDaysToExpiry
    FROM lot_latest l
    JOIN FactLotTraceability f
      ON f.InboundShipmentID = l.InboundShipmentID
     AND f.InboundShipmentLineNumber = l.InboundShipmentLineNumber
     AND f.WarehouseLotID = l.WarehouseLotID
     AND f.SnapshotDateKey = l.MaxSnapDateKey
    GROUP BY l.InboundShipmentID, l.InboundShipmentLineNumber
)
SELECT f.ShipmentID,
       f.ShipmentLineNumber,
       f.ProductionBatchID,
       f.MedicineKey,
       f.WarehouseKey,
       f.VehicleKey,
       f.ActualDeliveryDateKey,
       j.OTIFFlag,
       f.ShippedQuantityPacks,
       f.ReceivedQuantityPacks,
       f.DamagedQuantityPacks,
       f.ShortQuantityPacks,
       f.FreightCostUSD,
       COALESCE(si.TransitReadings, 0) AS TransitReadings,
       COALESCE(si.TransitExcursions, 0) AS TransitExcursions,
       COALESCE(si.MaxTransitShockG, 0.0) AS MaxTransitShockG,
       le.WarehouseLotID,
       le.LatestSnapshotDateKey,
       COALESCE(le.LatestClosingPacks, 0) AS LatestClosingPacks,
       COALESCE(le.MinDaysToExpiry, -1) AS MinDaysToExpiry
FROM FactColdChainDelivery f
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
LEFT JOIN shp_iot si ON si.ShipmentID = f.ShipmentID
LEFT JOIN lot_end le ON le.InboundShipmentID = f.ShipmentID AND le.InboundShipmentLineNumber = f.ShipmentLineNumber;
