-- Enterprise Fact Constellation (Phase 4 Bonus / Milestone 5: All Integrated Data Mart).
-- Unifies SDI (Phase 1), IER (Phase 2), and EET (Phase 3) into conformed dimensions + 6 facts.
-- Portable SQL: runs identically on DuckDB (production) and SQLite (unit tests).

CREATE TABLE IF NOT EXISTS DimDate (
  DateKey INT, FullDate DATE, Year INT, Quarter CHAR(2), MonthNumber INT, MonthName VARCHAR(10),
  Day INT, DayName VARCHAR(10), IsWeekend CHAR(1), Season VARCHAR(6));

CREATE TABLE IF NOT EXISTS DimLocation (
  LocationKey INT, City VARCHAR(40), StateCode CHAR(2), StateName VARCHAR(30), Region VARCHAR(15), Country VARCHAR(20));

CREATE TABLE IF NOT EXISTS DimMedicine (
  MedicineKey INT, MedicineID VARCHAR(10), InternalSKU VARCHAR(15), GTIN14 CHAR(14), MedName VARCHAR(60),
  BrandName VARCHAR(60), DiseaseCategory VARCHAR(50), ICD10Category CHAR(3), TherapeuticClass VARCHAR(50),
  DoseFormStrength VARCHAR(40), Route VARCHAR(20), PackSize SMALLINT, PrescriptionClass VARCHAR(20),
  ControlledFlag VARCHAR(15), ColdStorageFlag VARCHAR(15), StorageMinTempC INT, StorageMaxTempC INT,
  MaxHumidityPct INT, ShelfLifeMonths SMALLINT, MinimumRemainingShelfLifeDays SMALLINT,
  SafetyStockDays SMALLINT, ReorderReviewCycleDays SMALLINT, ManufacturingLeadTimeDays SMALLINT,
  StandardBatchSizePacks INT, UnitManufacturingCostUSD DOUBLE, WholesalePriceUSD DOUBLE,
  RecommendedRetailPriceUSD DOUBLE, ProductStatus VARCHAR(15),
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimPlant (
  PlantKey INT, PlantID VARCHAR(10), PlantGLN CHAR(13), PlantName VARCHAR(60), PlantRegion VARCHAR(20),
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimWarehouse (
  WarehouseKey INT, WarehouseID VARCHAR(10), WarehouseGLN CHAR(13), WarehouseName VARCHAR(60),
  WarehouseTotalCapacityPacks INT, LocationKey INT,
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimVehicle (
  VehicleKey INT, VehicleID VARCHAR(15), CarrierID VARCHAR(10), CarrierName VARCHAR(60),
  TransportMode VARCHAR(25), ColdChainCapableFlag VARCHAR(15), TelemetryEnabledFlag VARCHAR(15));

CREATE TABLE IF NOT EXISTS DimDevice (
  DeviceKey INT, DeviceID VARCHAR(25), DeviceType VARCHAR(40), AssetType VARCHAR(20),
  SourceStream VARCHAR(60), WarehouseID VARCHAR(15), StorageZoneID VARCHAR(20),
  StorageMinTempC INT, StorageMaxTempC INT, MaxHumidityPct INT,
  Latitude DOUBLE, Longitude DOUBLE,
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimPharmacy (
  PharmacyKey INT, PharmacyID VARCHAR(10), PharmacyGLN CHAR(13), PharmacyName VARCHAR(60),
  PharmacyType VARCHAR(30), HospitalID VARCHAR(10), LocationKey INT,
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimHospital (
  HospitalKey INT, HospitalID VARCHAR(10), HospitalGLN CHAR(13), HospitalName VARCHAR(60),
  HospitalType VARCHAR(35), HospitalPharmacyID VARCHAR(10), TraumaLevel VARCHAR(10),
  LicensedBeds INT, BedSizeBand VARCHAR(20), ICUBeds INT, OccupancyPct DOUBLE,
  CatchmentPopulation INT, LocationKey INT,
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimMfgJunk (
  MfgJunkKey INT, DemandSignalSource VARCHAR(40), PlanningRunType VARCHAR(25),
  ManufacturingPriority VARCHAR(15), BatchStatus VARCHAR(15), QualityTestStatus VARCHAR(25),
  DelayReason VARCHAR(40), DeviationFlag VARCHAR(15), DeviationCategory VARCHAR(35));

CREATE TABLE IF NOT EXISTS DimDeliveryJunk (
  DeliveryJunkKey INT, ShipmentStatus VARCHAR(20), ColdChainRequiredFlag VARCHAR(15),
  OnTimeDeliveryFlag VARCHAR(15), InFullDeliveryFlag VARCHAR(15), OTIFFlag VARCHAR(15),
  TemperatureExcursionFlag VARCHAR(15), DeliveryExceptionReason VARCHAR(40));

CREATE TABLE IF NOT EXISTS DimWarehouseJunk (
  WarehouseJunkKey INT, StorageZoneID VARCHAR(20), StorageCondition VARCHAR(15),
  InventoryStatus VARCHAR(20), StockoutFlag VARCHAR(15), NearExpiryFlag VARCHAR(15),
  FEFOComplianceFlag VARCHAR(15), CycleCountPerformedFlag VARCHAR(15), WarehouseActivityStatus VARCHAR(35));

CREATE TABLE IF NOT EXISTS DimTelemetryJunk (
  TelemetryJunkKey INT, TemperatureBreachFlag VARCHAR(25), HumidityBreachFlag VARCHAR(25),
  ThresholdBreachFlag VARCHAR(25), DoorOpenFlag VARCHAR(15), AlertSeverity VARCHAR(15),
  ReadingQuality VARCHAR(15), LateArrivalFlag VARCHAR(15));

CREATE TABLE IF NOT EXISTS DimSalesJunk (
  SalesJunkKey INT, SalesChannel VARCHAR(25), CustomerSegment VARCHAR(25), PayerType VARCHAR(25),
  PaymentMethod VARCHAR(25), PromotionCode VARCHAR(20), RxRequired VARCHAR(15),
  ReturnFlag VARCHAR(15), SaleStatus VARCHAR(20), OnlineDeliveryStatus VARCHAR(30), ExpiryBand VARCHAR(25));

CREATE TABLE IF NOT EXISTS DimDemandJunk (
  DemandJunkKey INT, RequestStatus VARCHAR(25), ListStatus VARCHAR(20));

CREATE TABLE IF NOT EXISTS FactManufacturing (
  MfgKey BIGINT, OrderDateKey INT, ActualCompletionDateKey INT, BatchReleaseDateKey INT, ExpiryDateKey INT,
  MedicineKey INT, PlantKey INT, MfgJunkKey INT,
  ManufacturingOrderID VARCHAR(25), ProductionBatchID VARCHAR(25),
  PlannedQuantityPacks INT, ActualQuantityPacks INT, RejectedQuantityPacks INT, ReleasedQuantityPacks INT,
  YieldPct DOUBLE, ManufacturingLeadTimeDays INT, SetupHours DOUBLE, RunHours DOUBLE,
  DowntimeHours DOUBLE, DelayDays INT, LaborCostUSD DOUBLE, MaterialCostUSD DOUBLE,
  OverheadCostUSD DOUBLE, TotalManufacturingCostUSD DOUBLE, CostPerReleasedPackUSD DOUBLE,
  BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactManufacturerDelivery (
  DeliveryKey BIGINT, DispatchDateKey INT, PromisedDeliveryDateKey INT, ActualDeliveryDateKey INT,
  MedicineKey INT, PlantKey INT, WarehouseKey INT, VehicleKey INT, DeliveryJunkKey INT,
  ShipmentID VARCHAR(25), ShipmentLineNumber INT, SSCC18 VARCHAR(25),
  ManufacturingOrderID VARCHAR(25), ProductionBatchID VARCHAR(25), SealNumber VARCHAR(25),
  ShippedQuantityPacks INT, ReceivedQuantityPacks INT, DamagedQuantityPacks INT, ShortQuantityPacks INT,
  DistanceMiles INT, TransitHours INT, FreightCostUSD DOUBLE, FreightCostPerPackUSD DOUBLE,
  BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactWarehouseInventory (
  InventoryKey BIGINT, SnapshotDateKey INT, BatchExpiryDateKey INT,
  MedicineKey INT, WarehouseKey INT, WarehouseJunkKey INT,
  InventorySnapshotID VARCHAR(25), WarehouseLotID VARCHAR(20), InboundShipmentID VARCHAR(25),
  InboundShipmentLineNumber INT, ProductionBatchID VARCHAR(25),
  DaysToExpiry INT, OpeningQuantityPacks INT, ReceivedQuantityPacks INT, PutawayQuantityPacks INT,
  QuarantineQuantityPacks INT, AvailableQuantityPacks INT, ReservedQuantityPacks INT, PickedQuantityPacks INT,
  ShippedQuantityPacks INT, TransferInQuantityPacks INT, TransferOutQuantityPacks INT,
  DamagedQuantityPacks INT, ExpiredQuantityPacks INT, AdjustmentQuantityPacks INT,
  ClosingQuantityPacks INT, CycleCountVariancePacks INT, DockToStockHours DOUBLE,
  OrderPickingAccuracyPct DOUBLE, AllocatedBinCapacityPacks INT, BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactIoTTelemetry (
  TelemetryKey BIGINT, EventDateKey INT, EventHour INT,
  DeviceKey INT, WarehouseKey INT, VehicleKey INT, MedicineKey INT, TelemetryJunkKey INT,
  SensorReadingID VARCHAR(25), ShipmentID VARCHAR(25), SSCC18 VARCHAR(25), StorageZoneID VARCHAR(20),
  EventTimestampUTC VARCHAR(30), IngestionTimestampUTC VARCHAR(30), EventSequenceNumber BIGINT,
  TemperatureC DOUBLE, RelativeHumidityPct DOUBLE, StorageMinTempC INT, StorageMaxTempC INT, MaxHumidityPct INT,
  TempDeviationC DOUBLE, ShockG DOUBLE, BatteryLevelPct DOUBLE, SignalStrengthDbm INT,
  DataLatencySeconds INT, ExcursionFlag CHAR(1), BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactPharmacySales (
  SalesKey BIGINT, SalesDateKey INT, DeliveryDateKey INT,
  MedicineKey INT, PharmacyKey INT, SalesJunkKey INT,
  SalesTransactionID VARCHAR(25), PharmacyOrderID VARCHAR(25), PharmacyDeliveryID VARCHAR(25),
  PrescriptionID VARCHAR(25), WarehouseLotID VARCHAR(25), ProductionBatchID VARCHAR(25),
  QuantitySoldPacks INT, NetSalesAmount DOUBLE, DiscountAmount DOUBLE, CostOfGoodsSold DOUBLE,
  ReturnedQuantityPacks INT, BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactHospitalDemand (
  DemandKey BIGINT, MonthDateKey INT, HospitalKey INT, MedicineKey INT, DemandJunkKey INT,
  HospitalDemandRecordID VARCHAR(25),
  ForecastDemandPacks INT, RequestedQuantityPacks INT, ConsumedQuantityPacks INT,
  UnfulfilledDemandPacks INT, ClosingStockPacks INT, StockoutDays INT, ServiceLevelPct DOUBLE,
  BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS EtlBatchLog (
  BatchID VARCHAR(10), LoadedAt VARCHAR(25),
  MfgRowsLoaded INT, DeliveryRowsLoaded INT, WarehouseRowsLoaded INT,
  SalesRowsLoaded INT, DemandRowsLoaded INT, IoTRowsLoaded INT,
  MedicineVersionsAdded INT, DeviceVersionsAdded INT, TotalOrphans INT);
