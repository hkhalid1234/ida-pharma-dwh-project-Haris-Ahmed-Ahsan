-- Indexes on AI Enterprise Fact Constellation tables for multi-fact OLAP performance.
CREATE INDEX IF NOT EXISTS idx_ai_mfg_med_dt ON FactManufacturing (MedicineKey, OrderDateKey);
CREATE INDEX IF NOT EXISTS idx_ai_dlv_dt_veh ON FactManufacturerDelivery (ActualDeliveryDateKey, VehicleKey, WarehouseKey);
CREATE INDEX IF NOT EXISTS idx_ai_dlv_med_batch ON FactManufacturerDelivery (MedicineKey, ProductionBatchID, ShipmentID);
CREATE INDEX IF NOT EXISTS idx_ai_inv_dt_wh_med ON FactWarehouseInventory (SnapshotDateKey, WarehouseKey, MedicineKey);
CREATE INDEX IF NOT EXISTS idx_ai_inv_shp_lot ON FactWarehouseInventory (InboundShipmentID, InboundShipmentLineNumber, WarehouseLotID);
CREATE INDEX IF NOT EXISTS idx_ai_iot_dt_dev ON FactIoTTelemetry (EventDateKey, DeviceKey, ExcursionFlag);
CREATE INDEX IF NOT EXISTS idx_ai_iot_shp ON FactIoTTelemetry (ShipmentID);
CREATE INDEX IF NOT EXISTS idx_ai_sls_dt_med ON FactPharmacySales (SalesDateKey, MedicineKey);
CREATE INDEX IF NOT EXISTS idx_ai_sls_batch ON FactPharmacySales (ProductionBatchID);
CREATE INDEX IF NOT EXISTS idx_ai_hsp_dt_med ON FactHospitalDemand (MonthDateKey, MedicineKey, HospitalKey);
CREATE INDEX IF NOT EXISTS idx_ai_agg360_ym_med ON AggEnterpriseSku360Monthly (YearMonth, MedicineID);
