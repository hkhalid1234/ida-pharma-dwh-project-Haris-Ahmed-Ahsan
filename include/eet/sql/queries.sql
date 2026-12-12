-- Analytical query catalogue for EET (Phase 3 / Milestone 4).
-- Both variants (base over raw facts vs opt over pre-aggregated summaries) return identical answers.

-- name: Q1_hourly_thermal_exposure_by_zone | base
SELECT w.WarehouseID, w.WarehouseName, f.StorageZoneID, d.Year, d.MonthNumber,
       COUNT(*) AS ReadingsCount,
       SUM(CASE WHEN j.TemperatureBreachFlag = 'Temp breach' THEN 1 ELSE 0 END) AS TempBreachCount,
       SUM(CASE WHEN j.HumidityBreachFlag = 'Humidity breach' THEN 1 ELSE 0 END) AS HumidityBreachCount,
       SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionCount,
       ROUND(AVG(f.TemperatureC), 3) AS AvgTempC,
       MAX(f.TemperatureC) AS MaxTempC,
       MAX(f.ShockG) AS MaxShockG
FROM FactIoTTelemetry f
JOIN DimDate d ON d.DateKey = f.EventDateKey
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
WHERE dv.AssetType = 'WarehouseZone'
GROUP BY w.WarehouseID, w.WarehouseName, f.StorageZoneID, d.Year, d.MonthNumber
ORDER BY w.WarehouseID, f.StorageZoneID, d.Year, d.MonthNumber;

-- name: Q1_hourly_thermal_exposure_by_zone | opt
SELECT w.WarehouseID, w.WarehouseName, a.StorageZoneID, a.Year, a.MonthNumber,
       SUM(a.ReadingsCount) AS ReadingsCount,
       SUM(a.TempBreachCount) AS TempBreachCount,
       SUM(a.HumidityBreachCount) AS HumidityBreachCount,
       SUM(a.ExcursionCount) AS ExcursionCount,
       ROUND(SUM(a.SumTempC) * 1.0 / SUM(a.ReadingsCount), 3) AS AvgTempC,
       MAX(a.MaxTempC) AS MaxTempC,
       MAX(a.MaxShockG) AS MaxShockG
FROM AggMonthlyThermalExposure a
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
WHERE a.AssetType = 'WarehouseZone'
GROUP BY w.WarehouseID, w.WarehouseName, a.StorageZoneID, a.Year, a.MonthNumber
ORDER BY w.WarehouseID, a.StorageZoneID, a.Year, a.MonthNumber;

-- name: Q2_in_transit_excursion_and_shock | base
SELECT v.CarrierID, v.CarrierName, v.TransportMode, d.Year,
       COUNT(*) AS ReadingsCount,
       SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionCount,
       SUM(CASE WHEN j.DoorOpenFlag = 'Door open' THEN 1 ELSE 0 END) AS DoorOpenCount,
       MAX(f.ShockG) AS MaxShockG,
       ROUND(AVG(f.DataLatencySeconds), 2) AS AvgLatencySec
FROM FactIoTTelemetry f
JOIN DimDate d ON d.DateKey = f.EventDateKey
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
JOIN DimVehicle v ON v.VehicleKey = f.VehicleKey
JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
WHERE dv.AssetType = 'Shipment'
GROUP BY v.CarrierID, v.CarrierName, v.TransportMode, d.Year
ORDER BY v.CarrierID, v.TransportMode, d.Year;

-- name: Q2_in_transit_excursion_and_shock | opt
SELECT v.CarrierID, v.CarrierName, v.TransportMode, a.Year,
       SUM(a.ReadingsCount) AS ReadingsCount,
       SUM(a.ExcursionCount) AS ExcursionCount,
       SUM(a.DoorOpenCount) AS DoorOpenCount,
       MAX(a.MaxShockG) AS MaxShockG,
       ROUND(SUM(a.SumLatencySec) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgLatencySec
FROM AggMonthlyThermalExposure a
JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
WHERE a.AssetType = 'Shipment'
GROUP BY v.CarrierID, v.CarrierName, v.TransportMode, a.Year
ORDER BY v.CarrierID, v.TransportMode, a.Year;

-- name: Q3_carrier_otif_and_freight_efficiency | base
SELECT v.CarrierID, v.CarrierName, v.TransportMode, d.Year,
       COUNT(*) AS ShipmentLines,
       SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) AS OTIFLines,
       ROUND((SUM(CASE WHEN j.OTIFFlag = 'OTIF' THEN 1 ELSE 0 END) * 100.0) / COUNT(*), 2) AS OTIFPct,
       SUM(f.ShippedQuantityPacks) AS ShippedPacks,
       ROUND(SUM(f.FreightCostUSD), 2) AS FreightCostUSD,
       SUM(f.TransitHours) AS TotalTransitHours
FROM FactColdChainDelivery f
JOIN DimDate d ON d.DateKey = f.ActualDeliveryDateKey
JOIN DimVehicle v ON v.VehicleKey = f.VehicleKey
JOIN DimDeliveryJunk j ON j.DeliveryJunkKey = f.DeliveryJunkKey
GROUP BY v.CarrierID, v.CarrierName, v.TransportMode, d.Year
ORDER BY v.CarrierID, v.TransportMode, d.Year;

-- name: Q3_carrier_otif_and_freight_efficiency | opt
SELECT v.CarrierID, v.CarrierName, v.TransportMode, a.Year,
       SUM(a.ShipmentLines) AS ShipmentLines,
       SUM(a.OTIFLines) AS OTIFLines,
       ROUND((SUM(a.OTIFLines) * 100.0) / SUM(a.ShipmentLines), 2) AS OTIFPct,
       SUM(a.ShippedPacks) AS ShippedPacks,
       ROUND(SUM(a.FreightCostUSD), 2) AS FreightCostUSD,
       SUM(a.TotalTransitHours) AS TotalTransitHours
FROM AggCarrierOTIFMonthly a
JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
GROUP BY v.CarrierID, v.CarrierName, v.TransportMode, a.Year
ORDER BY v.CarrierID, v.TransportMode, a.Year;

-- name: K4_batch_end_to_end_lineage_risk | base
WITH shp_iot AS (
    SELECT f.ShipmentID,
           COUNT(*) AS TransitReadings,
           SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS TransitExcursions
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
    SELECT l.InboundShipmentID, l.InboundShipmentLineNumber,
           SUM(f.ClosingQuantityPacks) AS LatestClosingPacks
    FROM lot_latest l
    JOIN FactLotTraceability f
      ON f.InboundShipmentID = l.InboundShipmentID
     AND f.InboundShipmentLineNumber = l.InboundShipmentLineNumber
     AND f.WarehouseLotID = l.WarehouseLotID
     AND f.SnapshotDateKey = l.MaxSnapDateKey
    GROUP BY l.InboundShipmentID, l.InboundShipmentLineNumber
)
SELECT m.ColdStorageFlag, w.WarehouseID, w.WarehouseName,
       COUNT(*) AS ShipmentLines,
       SUM(f.ShippedQuantityPacks) AS ShippedPacks,
       SUM(f.DamagedQuantityPacks) AS DamagedPacks,
       SUM(COALESCE(si.TransitExcursions, 0)) AS TransitExcursions,
       SUM(COALESCE(le.LatestClosingPacks, 0)) AS LatestLotClosingPacks
FROM FactColdChainDelivery f
JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
JOIN DimWarehouse w ON w.WarehouseKey = f.WarehouseKey
LEFT JOIN shp_iot si ON si.ShipmentID = f.ShipmentID
LEFT JOIN lot_end le ON le.InboundShipmentID = f.ShipmentID AND le.InboundShipmentLineNumber = f.ShipmentLineNumber
GROUP BY m.ColdStorageFlag, w.WarehouseID, w.WarehouseName
ORDER BY m.ColdStorageFlag, w.WarehouseID;

-- name: K4_batch_end_to_end_lineage_risk | opt
SELECT m.ColdStorageFlag, w.WarehouseID, w.WarehouseName,
       COUNT(*) AS ShipmentLines,
       SUM(a.ShippedQuantityPacks) AS ShippedPacks,
       SUM(a.DamagedQuantityPacks) AS DamagedPacks,
       SUM(a.TransitExcursions) AS TransitExcursions,
       SUM(a.LatestClosingPacks) AS LatestLotClosingPacks
FROM AggTraceabilityLineage a
JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
GROUP BY m.ColdStorageFlag, w.WarehouseID, w.WarehouseName
ORDER BY m.ColdStorageFlag, w.WarehouseID;

-- name: K5_device_health_and_stream_latency | base
SELECT dv.AssetType, dv.DeviceType,
       COUNT(*) AS TotalReadings,
       SUM(CASE WHEN j.ReadingQuality = 'Suspect' THEN 1 ELSE 0 END) AS SuspectReadings,
       SUM(CASE WHEN j.LateArrivalFlag = 'Late' THEN 1 ELSE 0 END) AS LateReadings,
       ROUND(AVG(f.BatteryLevelPct), 2) AS AvgBatteryPct,
       ROUND(AVG(f.SignalStrengthDbm), 2) AS AvgSignalDbm,
       ROUND(AVG(f.DataLatencySeconds), 2) AS AvgLatencySec
FROM FactIoTTelemetry f
JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
GROUP BY dv.AssetType, dv.DeviceType
ORDER BY dv.AssetType, dv.DeviceType;

-- name: K5_device_health_and_stream_latency | opt
SELECT a.AssetType, a.DeviceType,
       SUM(a.ReadingsCount) AS TotalReadings,
       SUM(a.SuspectCount) AS SuspectReadings,
       SUM(a.LateCount) AS LateReadings,
       ROUND(SUM(a.SumBatteryPct) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgBatteryPct,
       ROUND(SUM(a.SumSignalDbm) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgSignalDbm,
       ROUND(SUM(a.SumLatencySec) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgLatencySec
FROM AggMonthlyThermalExposure a
GROUP BY a.AssetType, a.DeviceType
ORDER BY a.AssetType, a.DeviceType;

-- name: K6_cold_vs_ambient_compliance_rate | base
SELECT CASE WHEN f.StorageMaxTempC <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END AS ThermalBand,
       d.Year,
       COUNT(*) AS ReadingsCount,
       SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionCount,
       ROUND(((COUNT(*) - SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END)) * 100.0) / COUNT(*), 3) AS CompliancePct
FROM FactIoTTelemetry f
JOIN DimDate d ON d.DateKey = f.EventDateKey
GROUP BY CASE WHEN f.StorageMaxTempC <= 8 THEN 'Cold chain (2-8 C)' ELSE 'Ambient (15-25 C)' END, d.Year
ORDER BY ThermalBand, d.Year;

-- name: K6_cold_vs_ambient_compliance_rate | opt
SELECT a.ThermalBand, a.Year,
       SUM(a.ReadingsCount) AS ReadingsCount,
       SUM(a.ExcursionCount) AS ExcursionCount,
       ROUND(((SUM(a.ReadingsCount) - SUM(a.ExcursionCount)) * 100.0) / SUM(a.ReadingsCount), 3) AS CompliancePct
FROM AggMonthlyThermalExposure a
GROUP BY a.ThermalBand, a.Year
ORDER BY a.ThermalBand, a.Year;
