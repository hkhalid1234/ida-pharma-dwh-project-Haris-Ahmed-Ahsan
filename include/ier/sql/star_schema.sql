-- IER data mart (Fact Constellation, Phase 2 / Milestone 3).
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
  ControlledFlag VARCHAR(15), ColdStorageFlag VARCHAR(15), ShelfLifeMonths SMALLINT,
  MinimumRemainingShelfLifeDays SMALLINT, SafetyStockDays SMALLINT, UnitManufacturingCostUSD DECIMAL(10,2),
  ProductStatus VARCHAR(15), EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimPlant (
  PlantKey INT, PlantID VARCHAR(10), PlantGLN CHAR(13), PlantName VARCHAR(60), PlantRegion VARCHAR(20),
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimWarehouse (
  WarehouseKey INT, WarehouseID VARCHAR(10), WarehouseGLN CHAR(13), WarehouseName VARCHAR(60),
  WarehouseTotalCapacityPacks INT, LocationKey INT,
  EffectiveFromDate DATE, EffectiveToDate DATE, IsCurrent CHAR(1));

CREATE TABLE IF NOT EXISTS DimCarrier (
  CarrierKey INT, CarrierID VARCHAR(10), CarrierName VARCHAR(60), TransportMode VARCHAR(25),
  ColdChainCapableFlag VARCHAR(15));

CREATE TABLE IF NOT EXISTS DimMfgJunk (
  MfgJunkKey INT, DemandSignalSource VARCHAR(40), PlanningRunType VARCHAR(25), ManufacturingPriority VARCHAR(15),
  BatchStatus VARCHAR(15), QualityTestStatus VARCHAR(25), DelayReason VARCHAR(40),
  DeviationFlag VARCHAR(15), DeviationCategory VARCHAR(35));

CREATE TABLE IF NOT EXISTS DimDeliveryJunk (
  DeliveryJunkKey INT, ShipmentStatus VARCHAR(20), ColdChainRequiredFlag VARCHAR(15),
  OnTimeDeliveryFlag VARCHAR(15), InFullDeliveryFlag VARCHAR(15), OTIFFlag VARCHAR(15),
  TemperatureExcursionFlag VARCHAR(15), DeliveryExceptionReason VARCHAR(40));

CREATE TABLE IF NOT EXISTS DimWarehouseJunk (
  WarehouseJunkKey INT, StorageZoneID VARCHAR(20), StorageCondition VARCHAR(15), InventoryStatus VARCHAR(20),
  StockoutFlag VARCHAR(15), NearExpiryFlag VARCHAR(15), FEFOComplianceFlag VARCHAR(15),
  CycleCountPerformedFlag VARCHAR(15), WarehouseActivityStatus VARCHAR(35));

CREATE TABLE IF NOT EXISTS FactManufacturing (
  MfgKey BIGINT, OrderDateKey INT, ActualCompletionDateKey INT, BatchReleaseDateKey INT, ExpiryDateKey INT,
  MedicineKey INT, PlantKey INT, MfgJunkKey INT,
  ManufacturingOrderID VARCHAR(25), ProductionBatchID VARCHAR(25),
  PlannedQuantityPacks INT, ActualQuantityPacks INT, RejectedQuantityPacks INT, ReleasedQuantityPacks INT,
  YieldPct DECIMAL(6,2), ManufacturingLeadTimeDays INT, SetupHours DECIMAL(8,2), RunHours DECIMAL(8,2),
  DowntimeHours DECIMAL(8,2), DelayDays INT, LaborCostUSD DECIMAL(12,2), MaterialCostUSD DECIMAL(12,2),
  OverheadCostUSD DECIMAL(12,2), TotalManufacturingCostUSD DECIMAL(12,2), CostPerReleasedPackUSD DECIMAL(10,4),
  BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS FactManufacturerDelivery (
  DeliveryKey BIGINT, DispatchDateKey INT, PromisedDeliveryDateKey INT, ActualDeliveryDateKey INT,
  MedicineKey INT, PlantKey INT, WarehouseKey INT, CarrierKey INT, DeliveryJunkKey INT,
  ShipmentID VARCHAR(25), ShipmentLineNumber INT, SSCC18 VARCHAR(25),
  ManufacturingOrderID VARCHAR(25), ProductionBatchID VARCHAR(25), SealNumber VARCHAR(25),
  ShippedQuantityPacks INT, ReceivedQuantityPacks INT, DamagedQuantityPacks INT, ShortQuantityPacks INT,
  DistanceMiles INT, TransitHours INT, FreightCostUSD DECIMAL(12,2), FreightCostPerPackUSD DECIMAL(10,4),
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
  ClosingQuantityPacks INT, CycleCountVariancePacks INT, DockToStockHours DECIMAL(8,2),
  OrderPickingAccuracyPct DECIMAL(6,2), AllocatedBinCapacityPacks INT, BatchID VARCHAR(10));

CREATE TABLE IF NOT EXISTS EtlBatchLog (
  BatchID VARCHAR(10), LoadedAt VARCHAR(25), MfgRowsLoaded INT, DeliveryRowsLoaded INT,
  WarehouseRowsLoaded INT, MedicineVersionsAdded INT,
  MfgOrphans INT, DeliveryOrphans INT, WarehouseOrphans INT);
