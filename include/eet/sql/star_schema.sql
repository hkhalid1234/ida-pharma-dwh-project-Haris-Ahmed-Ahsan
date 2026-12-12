-- EET Data Mart (Fact Constellation, Phase 3 / Milestone 4).
-- Portable SQL: runs on DuckDB (production) and SQLite (unit tests).

CREATE TABLE IF NOT EXISTS DimDate (
  DateKey INT, FullDate DATE, Year SMALLINT, Quarter CHAR(2), MonthNumber TINYINT, MonthName VARCHAR(10),
  Day TINYINT, DayName VARCHAR(10), IsWeekend CHAR(1), Season VARCHAR(6));

CREATE TABLE IF NOT EXISTS DimLocation (
  LocationKey INT, City VARCHAR(40), StateCode CHAR(2), StateName VARCHAR(30), Region VARCHAR(15), Country VARCHAR(20));

CREATE TABLE IF NOT EXISTS DimMedicine (
  MedicineKey INT, MedicineID VARCHAR(10), InternalSKU VARCHAR(15), GTIN14 CHAR(14), MedName VARCHAR(60),
  BrandName VARCHAR(60), DiseaseCategory VARCHAR(50), ICD10Category CHAR(3), TherapeuticClass VARCHAR(50),
  DoseFormStrength VARCHAR(40), Route VARCHAR(20), PackSize SMALLINT, PrescriptionClass VARCHAR(20),
  ControlledFlag VARCHAR(15), ColdStorageFlag VARCHAR(15), StorageMinTempC SMALLINT, StorageMaxTempC SMALLINT,
  MaxHumidityPct SMALLINT, ShelfLifeMonths SMALLINT, MinimumRemainingShelfLifeDays SMALLINT,
  SafetyStockDays SMALLINT, UnitManufacturingCostUSD DECIMAL(10,2), ProductStatus VARCHAR(15),
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimPlant (
  PlantKey INT, PlantID VARCHAR(10), PlantGLN CHAR(13), PlantName VARCHAR(60), PlantRegion VARCHAR(20),
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimWarehouse (
  WarehouseKey INT, WarehouseID VARCHAR(10), WarehouseGLN CHAR(13), WarehouseName VARCHAR(60),
  WarehouseTotalCapacityPacks INT, LocationKey INT,
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimVehicle (
  VehicleKey INT, VehicleID VARCHAR(20), CarrierID VARCHAR(10), CarrierName VARCHAR(60),
  TransportMode VARCHAR(25), ColdChainCapableFlag VARCHAR(15), TelemetryEnabledFlag VARCHAR(15));

CREATE TABLE IF NOT EXISTS DimDevice (
  DeviceKey INT, DeviceID VARCHAR(30), DeviceType VARCHAR(40), AssetType VARCHAR(20),
  SourceStream VARCHAR(45), WarehouseID VARCHAR(10), StorageZoneID VARCHAR(20),
  StorageMinTempC SMALLINT, StorageMaxTempC SMALLINT, MaxHumidityPct SMALLINT,
  Latitude DECIMAL(9,4), Longitude DECIMAL(9,4),
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimTelemetryJunk (
  TelemetryJunkKey INT, TemperatureBreachFlag VARCHAR(15), HumidityBreachFlag VARCHAR(15),
  ThresholdBreachFlag VARCHAR(15), DoorOpenFlag VARCHAR(15), AlertSeverity VARCHAR(15),
  ReadingQuality VARCHAR(15), LateArrivalFlag VARCHAR(15));

CREATE TABLE IF NOT EXISTS DimDeliveryJunk (
  DeliveryJunkKey INT, ShipmentStatus VARCHAR(20), ColdChainRequiredFlag VARCHAR(15),
  OnTimeDeliveryFlag VARCHAR(15), InFullDeliveryFlag VARCHAR(15), OTIFFlag VARCHAR(15),
  TemperatureExcursionFlag VARCHAR(15), DeliveryExceptionReason VARCHAR(40));

CREATE TABLE IF NOT EXISTS DimTraceabilityJunk (
  TraceabilityJunkKey INT, StorageZoneID VARCHAR(20), StorageCondition VARCHAR(15),
  InventoryStatus VARCHAR(20), StockoutFlag VARCHAR(15), NearExpiryFlag VARCHAR(15),
  FEFOComplianceFlag VARCHAR(15));

CREATE TABLE IF NOT EXISTS FactIoTTelemetry (
  TelemetryKey BIGINT, EventDateKey INT, EventHour TINYINT,
  DeviceKey INT, WarehouseKey INT, VehicleKey INT, MedicineKey INT, TelemetryJunkKey INT,
  SensorReadingID VARCHAR(25), ShipmentID VARCHAR(25), SSCC18 VARCHAR(25), StorageZoneID VARCHAR(20),
  EventTimestampUTC VARCHAR(30), IngestionTimestampUTC VARCHAR(30), EventSequenceNumber BIGINT,
  TemperatureC DECIMAL(6,2), RelativeHumidityPct DECIMAL(6,2),
  StorageMinTempC SMALLINT, StorageMaxTempC SMALLINT, MaxHumidityPct SMALLINT,
  TempDeviationC DECIMAL(6,2), ShockG DECIMAL(6,3), BatteryLevelPct DECIMAL(5,2),
  SignalStrengthDbm INT, DataLatencySeconds INT, ExcursionFlag CHAR(1), BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactColdChainDelivery (
  DeliveryKey BIGINT, DispatchDateKey INT, PromisedDeliveryDateKey INT, ActualDeliveryDateKey INT,
  MedicineKey INT, PlantKey INT, WarehouseKey INT, VehicleKey INT, DeliveryJunkKey INT,
  ShipmentID VARCHAR(25), ShipmentLineNumber INT, SSCC18 VARCHAR(25),
  ManufacturingOrderID VARCHAR(25), ProductionBatchID VARCHAR(25), SealNumber VARCHAR(25),
  ShippedQuantityPacks INT, ReceivedQuantityPacks INT, DamagedQuantityPacks INT, ShortQuantityPacks INT,
  DistanceMiles INT, TransitHours INT, FreightCostUSD DECIMAL(12,2), FreightCostPerPackUSD DECIMAL(10,4),
  BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactLotTraceability (
  TraceabilityKey BIGINT, SnapshotDateKey INT, BatchExpiryDateKey INT,
  MedicineKey INT, WarehouseKey INT, TraceabilityJunkKey INT,
  InventorySnapshotID VARCHAR(25), WarehouseLotID VARCHAR(20), InboundShipmentID VARCHAR(25),
  InboundShipmentLineNumber INT, ProductionBatchID VARCHAR(25),
  DaysToExpiry INT, OpeningQuantityPacks INT, ReceivedQuantityPacks INT, AvailableQuantityPacks INT,
  QuarantineQuantityPacks INT, PickedQuantityPacks INT, ShippedQuantityPacks INT,
  DamagedQuantityPacks INT, ExpiredQuantityPacks INT, ClosingQuantityPacks INT,
  BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS EtlBatchLog (
  BatchID VARCHAR(10), LoadedAt VARCHAR(25), DeliveryRowsLoaded INT, WarehouseRowsLoaded INT,
  IoTRowsLoaded INT, MedicineVersionsAdded INT, DeviceVersionsAdded INT,
  DeliveryOrphans INT, WarehouseOrphans INT, IoTOrphans INT);
