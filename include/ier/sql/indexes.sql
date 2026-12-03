-- OLAP indexing strategy for IER data mart. Rebuilt after every incremental load.
CREATE INDEX IF NOT EXISTS ix_fm_orderdate   ON FactManufacturing (OrderDateKey);
CREATE INDEX IF NOT EXISTS ix_fm_med         ON FactManufacturing (MedicineKey);
CREATE INDEX IF NOT EXISTS ix_fm_plant       ON FactManufacturing (PlantKey);
CREATE INDEX IF NOT EXISTS ix_fm_moid        ON FactManufacturing (ManufacturingOrderID);
CREATE INDEX IF NOT EXISTS ix_fmd_delivdate  ON FactManufacturerDelivery (ActualDeliveryDateKey);
CREATE INDEX IF NOT EXISTS ix_fmd_wh         ON FactManufacturerDelivery (WarehouseKey);
CREATE INDEX IF NOT EXISTS ix_fmd_carrier    ON FactManufacturerDelivery (CarrierKey);
CREATE INDEX IF NOT EXISTS ix_fmd_med        ON FactManufacturerDelivery (MedicineKey);
CREATE INDEX IF NOT EXISTS ix_fwi_snapdate   ON FactWarehouseInventory (SnapshotDateKey, WarehouseKey, MedicineKey);
CREATE INDEX IF NOT EXISTS ix_fwi_wh         ON FactWarehouseInventory (WarehouseKey);
CREATE INDEX IF NOT EXISTS ix_fwi_med        ON FactWarehouseInventory (MedicineKey);
CREATE INDEX IF NOT EXISTS ix_fwi_junk       ON FactWarehouseInventory (WarehouseJunkKey);
CREATE INDEX IF NOT EXISTS ix_fwi_snapid     ON FactWarehouseInventory (InventorySnapshotID);
CREATE INDEX IF NOT EXISTS ix_dd_year        ON DimDate (Year, Quarter, MonthNumber);
CREATE INDEX IF NOT EXISTS ix_aggw_ym        ON AggWarehouseMonthly (YearMonth, WarehouseKey);
CREATE INDEX IF NOT EXISTS ix_aggr_ym        ON AggReplenishmentMonthly (YearMonth, WarehouseKey, CarrierKey);
