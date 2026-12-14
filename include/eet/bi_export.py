"""BI layer feed for Phase 3 (EET): exports analytical tables and DE observability logs from DuckDB/Staging.

Executed automatically as the final task (bi_export) of every pipeline run so Power BI (powerbi/EET_BI)
updates directly on Refresh without any hardcoded data.
"""
import shutil
from pathlib import Path

import pandas as pd


QUERIES = {
    # Dashboard 1: Cold-chain & ambient thermal excursion heatmap (Warehouse x Zone x Month)
    "Dashboard1_Zone_Thermal_Heatmap": """
        SELECT MAKE_DATE(CAST(a.Year AS INTEGER), CAST(a.MonthNumber AS INTEGER), 1) AS Month,
               w.WarehouseID,
               w.WarehouseName,
               l.Region,
               a.StorageZoneID,
               a.ThermalBand,
               SUM(a.ReadingsCount) AS ReadingsCount,
               SUM(a.TempBreachCount) AS TempBreachCount,
               SUM(a.HumidityBreachCount) AS HumidityBreachCount,
               SUM(a.ExcursionCount) AS ExcursionCount,
               SUM(a.DoorOpenCount) AS DoorOpenCount,
               ROUND(SUM(a.SumTempC) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgTempC,
               ROUND(MIN(a.MinTempC), 2) AS MinTempC,
               ROUND(MAX(a.MaxTempC), 2) AS MaxTempC,
               ROUND(SUM(a.SumHumidityPct) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgHumidityPct,
               ROUND(MAX(a.MaxShockG), 3) AS MaxShockG,
               ROUND(SUM(a.SumAbsTempDeviationC), 2) AS CumulativeTempDeviationC
        FROM AggHourlyThermalExposure a
        JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
        JOIN DimLocation l ON l.LocationKey = w.LocationKey
        WHERE a.AssetType = 'WarehouseZone'
        GROUP BY 1, 2, 3, 4, 5, 6
        ORDER BY 1, 2, 5""",

    # Dashboard 1B: Hourly thermal profile (Hour 0..23 x ThermalBand x AlertSeverity)
    "Dashboard1_Hourly_Exposure_Profile": """
        SELECT a.EventHour,
               a.AssetType,
               a.ThermalBand,
               SUM(a.ReadingsCount) AS ReadingsCount,
               SUM(a.TempBreachCount) AS TempBreachCount,
               SUM(a.HumidityBreachCount) AS HumidityBreachCount,
               SUM(a.ExcursionCount) AS ExcursionCount,
               ROUND(SUM(a.SumTempC) * 1.0 / SUM(a.ReadingsCount), 2) AS AvgTempC,
               ROUND(MAX(a.MaxTempC), 2) AS MaxTempC,
               ROUND(MAX(a.MaxShockG), 3) AS MaxShockG
        FROM AggHourlyThermalExposure a
        GROUP BY 1, 2, 3
        ORDER BY 1, 2, 3""",

    # Dashboard 2: Carrier OTIF & Freight Cost Efficiency + Linked In-Transit IoT Excursions
    "Dashboard2_Carrier_OTIF_Performance": """
        SELECT MAKE_DATE(CAST(a.Year AS INTEGER), CAST(a.MonthNumber AS INTEGER), 1) AS Month,
               v.CarrierID,
               v.CarrierName,
               v.TransportMode,
               v.ColdChainCapableFlag,
               w.WarehouseID,
               w.WarehouseName,
               SUM(a.ShipmentLines) AS ShipmentLines,
               SUM(a.OTIFLines) AS OTIFLines,
               SUM(a.OnTimeLines) AS OnTimeLines,
               SUM(a.InFullLines) AS InFullLines,
               SUM(a.ColdChainLines) AS ColdChainLines,
               SUM(a.ShippedPacks) AS ShippedPacks,
               SUM(a.ReceivedPacks) AS ReceivedPacks,
               SUM(a.DamagedPacks) AS DamagedPacks,
               SUM(a.ShortPacks) AS ShortPacks,
               ROUND(SUM(a.FreightCostUSD), 2) AS FreightCostUSD,
               SUM(a.TotalTransitHours) AS TotalTransitHours,
               SUM(a.TransitIoTReadings) AS TransitIoTReadings,
               SUM(a.TransitIoTExcursions) AS TransitIoTExcursions,
               ROUND(MAX(a.MaxTransitShockG), 3) AS MaxTransitShockG
        FROM AggCarrierOTIFMonthly a
        JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
        JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
        GROUP BY 1, 2, 3, 4, 5, 6, 7
        ORDER BY 1, 2, 4, 6""",

    # Dashboard 3A: End-to-End Batch -> Shipment -> Warehouse Lot Traceability & Excursion Drilldown
    "Dashboard3_Batch_Traceability": """
        SELECT a.ProductionBatchID,
               a.ShipmentID,
               CAST(d.FullDate AS DATE) AS DeliveryDate,
               m.MedicineID AS SKU,
               m.MedName AS MedicineName,
               m.ColdStorageFlag,
               v.CarrierName,
               v.TransportMode,
               w.WarehouseID,
               w.WarehouseName,
               COALESCE(a.WarehouseLotID, 'Unassigned') AS WarehouseLotID,
               a.OTIFFlag,
               a.ShippedQuantityPacks AS ShippedPacks,
               a.DamagedQuantityPacks AS DamagedPacks,
               ROUND(a.FreightCostUSD, 2) AS FreightCostUSD,
               a.TransitReadings,
               a.TransitExcursions,
               ROUND(a.MaxTransitShockG, 3) AS MaxTransitShockG,
               a.LatestClosingPacks,
               a.MinDaysToExpiry,
               CASE WHEN a.TransitExcursions > 0 OR a.DamagedQuantityPacks > 0 THEN 'Excursion / Damage Alert'
                    WHEN a.OTIFFlag = 'Not OTIF' THEN 'OTIF Exception'
                    ELSE 'Compliant' END AS ComplianceStatus
        FROM AggTraceabilityLineage a
        JOIN DimDate d ON d.DateKey = a.ActualDeliveryDateKey
        JOIN DimMedicine m ON m.MedicineKey = a.MedicineKey
        JOIN DimVehicle v ON v.VehicleKey = a.VehicleKey
        JOIN DimWarehouse w ON w.WarehouseKey = a.WarehouseKey
        ORDER BY DeliveryDate DESC, a.TransitExcursions DESC, a.ShipmentID""",

    # Dashboard 3B: IoT Device Health & Telemetry Quality Summary
    "Dashboard3_Device_Health": """
        SELECT dv.AssetType,
               dv.DeviceType,
               CASE WHEN dv.WarehouseID = 'IN-TRANSIT' THEN 'In-Transit Fleet' ELSE dv.WarehouseID END AS LocationScope,
               dv.StorageZoneID,
               COUNT(DISTINCT dv.DeviceID) AS ActiveDevices,
               COUNT(*) AS TotalReadings,
               SUM(CASE WHEN f.ExcursionFlag = 'Y' THEN 1 ELSE 0 END) AS ExcursionReadings,
               SUM(CASE WHEN j.ReadingQuality = 'Suspect' THEN 1 ELSE 0 END) AS SuspectReadings,
               SUM(CASE WHEN j.LateArrivalFlag = 'Late' THEN 1 ELSE 0 END) AS LateReadings,
               ROUND(AVG(f.BatteryLevelPct), 2) AS AvgBatteryPct,
               ROUND(AVG(f.SignalStrengthDbm), 2) AS AvgSignalDbm,
               ROUND(AVG(f.DataLatencySeconds), 2) AS AvgLatencySec,
               ROUND(MAX(f.ShockG), 3) AS MaxShockG
        FROM FactIoTTelemetry f
        JOIN DimDevice dv ON dv.DeviceKey = f.DeviceKey
        JOIN DimTelemetryJunk j ON j.TelemetryJunkKey = f.TelemetryJunkKey
        GROUP BY 1, 2, 3, 4
        ORDER BY 1, 3, 4""",

    # Refresh Log (grows 1 -> 2 -> 3 rows across INIT, R01, R02)
    "Refresh_Log": """
        SELECT b.BatchID,
               b.LoadedAt,
               b.DeliveryRowsLoaded,
               b.WarehouseRowsLoaded,
               b.IoTRowsLoaded,
               b.MedicineVersionsAdded,
               b.DeviceVersionsAdded,
               SUM(b.DeliveryRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalDeliveryRows,
               SUM(b.WarehouseRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalWarehouseRows,
               SUM(b.IoTRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalIoTRows,
               (SELECT MAX(CAST(d.FullDate AS DATE))
                  FROM FactIoTTelemetry f
                  JOIN DimDate d ON d.DateKey = f.EventDateKey
                 WHERE f.BatchID = b.BatchID) AS LatestTelemetryDate
        FROM EtlBatchLog b
        ORDER BY b.LoadedAt""",
}


def export(wh, out_dir: Path) -> dict:
    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, sql in QUERIES.items():
        df: pd.DataFrame = wh.query(sql)
        for col in df.select_dtypes("number").columns:
            if df[col].notna().all() and (df[col] % 1 == 0).all():
                df[col] = df[col].astype("int64")
        df.to_csv(out_dir / f"{name}.csv", index=False)
        counts[name] = len(df)
    log = pd.read_csv(out_dir / "Refresh_Log.csv")
    batch = str(log["BatchID"].iloc[-1]) if len(log) else "EMPTY"
    hist = out_dir / "history" / batch
    hist.mkdir(parents=True, exist_ok=True)
    for name in QUERIES:
        shutil.copy(out_dir / f"{name}.csv", hist / f"{name}.csv")
    return {"latest_batch": batch, "rows": counts, "folder": str(out_dir)}


STAGING_TABLES = {
    "stg_eet_master_data": "01 Master data",
    "stg_eet_delivery": "03 Manufacturer delivery",
    "stg_eet_warehouse": "04 Warehouse snapshots",
    "stg_iot_telemetry": "07 IoT streaming telemetry",
}
QUERY_NAMES = {
    "Q1_hourly_thermal_exposure_by_zone": "Q1 Hourly thermal exposure",
    "Q2_in_transit_excursion_and_shock": "Q2 In-transit shock & excursions",
    "Q3_carrier_otif_and_freight_efficiency": "Q3 Carrier OTIF & freight",
    "K4_batch_end_to_end_lineage_risk": "K4 Batch E2E lineage risk",
    "K5_device_health_and_stream_latency": "K5 Device health & latency",
    "K6_cold_vs_ambient_compliance_rate": "K6 Cold vs ambient compliance",
}
VARIANTS = {"base": "Base (raw fact tables)", "opt": "Optimised (summary tables + indexes)"}


def _batch_label(n) -> str:
    n = int(n)
    return "INIT" if n == 0 else f"R{n:02d}"


def export_ops(db, out_dir: Path, batch: str | None = None) -> dict:
    """Export EET observability logs (Batch, Streaming, Query Performance, Storage) to CSVs."""
    out_dir.mkdir(parents=True, exist_ok=True)
    tables = ", ".join(f"'{t}'" for t in STAGING_TABLES)

    ing = db.read_df(f"""
        SELECT l.batch_id AS "BatchID", l.source_table AS "StagingTable", l.source_file AS "SourceFileName",
               l.rows_loaded AS "RowsLoaded", l.duration_seconds AS "LoadSeconds", l.status AS "Status",
               CAST(l.loaded_at AS VARCHAR(30)) AS "LoadedAt"
        FROM ops_batch_load_log l WHERE l.source_table IN ({tables}) ORDER BY l.loaded_at""")
    rej = db.read_df(f"""SELECT batch_id AS "BatchID", source_table AS "StagingTable", COUNT(*) AS "RowsRejected"
                         FROM stg_rejects WHERE source_table IN ({tables}) GROUP BY batch_id, source_table""")
    ing = ing.merge(rej, on=["BatchID", "StagingTable"], how="left")
    ing["RowsRejected"] = ing["RowsRejected"].fillna(0).astype("int64")
    ing["SourceFile"] = ing["StagingTable"].map(STAGING_TABLES)
    ing["LoadSeconds"] = pd.to_numeric(ing["LoadSeconds"]).round(3)
    ing = ing[["BatchID", "SourceFile", "SourceFileName", "StagingTable", "RowsLoaded", "RowsRejected",
               "LoadSeconds", "Status", "LoadedAt"]]

    # Streaming micro-batch telemetry log
    strm = db.read_df("""
        SELECT stream_name AS "StreamName", batch_id AS "BatchID", micro_batch_no AS "MicroBatchNo",
               events_received AS "EventsReceived", events_ingested AS "EventsIngested",
               events_dropped AS "EventsDropped", duration_seconds AS "DurationSeconds",
               throughput_eps AS "ThroughputEventsPerSec", avg_e2e_latency_sec AS "AvgLatencySec",
               p95_e2e_latency_sec AS "P95LatencySec", status AS "Status",
               CAST(ingested_at AS VARCHAR(30)) AS "IngestedAt"
        FROM ops_stream_load_log
        WHERE stream_name = 'mqtt/pharma/iot_telemetry'   -- the log is shared with the Phase 4 (AI) stream
        ORDER BY ingested_at, micro_batch_no""")
    if len(strm):
        strm["WindowLabel"] = strm["BatchID"].astype(str) + "-MB" + strm["MicroBatchNo"].astype(str).str.zfill(2)
        strm["WindowSeq"] = range(1, len(strm) + 1)
    else:
        strm["WindowLabel"] = pd.Series(dtype=str)
        strm["WindowSeq"] = pd.Series(dtype="int64")

    runs = db.read_df("""SELECT run_id, MAX(refresh_no) AS refresh_no, MAX(logged_at) AS logged_at
                         FROM ops_pipeline_runs WHERE stage = 'eet:benchmark' GROUP BY run_id""")
    q = db.read_df("SELECT run_id, query_id, variant, duration_ms, rows_returned, status FROM ops_query_log")
    q = q[q["run_id"].astype(str).str.startswith("eet_")]
    q = q.merge(runs.assign(run_id="eet_" + runs["run_id"].astype(str)), on="run_id", how="inner")
    if len(q):
        q["failed"] = (q["status"] != "success").astype(int)
        qp = (q.groupby(["refresh_no", "query_id", "variant"])
               .agg(Executions=("duration_ms", "size"), TotalMs=("duration_ms", "sum"),
                    FailedQueries=("failed", "sum"), RowsReturned=("rows_returned", "max")).reset_index())
        qp["BatchID"] = qp["refresh_no"].map(_batch_label)
        qp["QueryName"] = qp["query_id"].map(QUERY_NAMES).fillna(qp["query_id"])
        qp["Variant"] = qp["variant"].map(VARIANTS).fillna(qp["variant"])
        qp["TotalMs"] = qp["TotalMs"].round(3)
        qp = qp.rename(columns={"query_id": "QueryID"})[
            ["BatchID", "QueryID", "QueryName", "Variant", "Executions", "TotalMs", "FailedQueries", "RowsReturned"]]
    else:
        qp = pd.DataFrame(columns=["BatchID", "QueryID", "QueryName", "Variant", "Executions", "TotalMs",
                                   "FailedQueries", "RowsReturned"])

    st = db.read_df("""SELECT m.measured_at, m.layer, m.object_name, m.row_count, m.size_mb
                       FROM ops_storage_metrics m
                       WHERE m.layer IN ('staging', 'warehouse')
                         AND m.object_name NOT IN ('stg_rejects', 'postgres_database_total')
                         AND m.measured_at IN
                             (SELECT measured_at FROM ops_storage_metrics WHERE object_name = 'FactLotTraceability')""")
    cols = ["Layer", "ObjectName", "RowsINIT", "RowsR01", "RowsR02", "LatestSizeMB"]
    storage = pd.DataFrame(columns=cols)
    if len(st) and len(runs):
        st["measured_at"] = pd.to_datetime(st["measured_at"])
        r = runs.assign(logged_at=pd.to_datetime(runs["logged_at"])).sort_values("logged_at")
        st = pd.merge_asof(st.sort_values("measured_at"), r[["logged_at", "refresh_no"]],
                           left_on="measured_at", right_on="logged_at", direction="backward").dropna(subset=["refresh_no"])
        st = st.sort_values("measured_at").drop_duplicates(["refresh_no", "object_name"], keep="last")
        st["BatchID"] = st["refresh_no"].map(_batch_label)
        piv = st.groupby(["layer", "object_name", "BatchID"])["row_count"].max().unstack("BatchID")
        last = st.sort_values("measured_at").groupby("object_name")["size_mb"].last()
        storage = piv.reindex(columns=["INIT", "R01", "R02"]).reset_index()
        storage.columns = ["Layer", "ObjectName", "RowsINIT", "RowsR01", "RowsR02"]
        for c in ("RowsINIT", "RowsR01", "RowsR02"):
            storage[c] = pd.to_numeric(storage[c]).round().astype("Int64")
        storage["LatestSizeMB"] = storage["ObjectName"].map(last).astype(float).round(2)
        storage["ObjectName"] = storage["ObjectName"].replace({
            "eet_duckdb_file": "DuckDB file (whole EET mart)",
            "eet_parquet_partitions": "Parquet partitions (all facts)",
        })
        storage["Layer"] = storage["Layer"].map({"staging": "Staging (ODS)", "warehouse": "Warehouse (DuckDB)"})
        storage = storage.sort_values(["Layer", "ObjectName"])

    outs = {
        "DE_Batch_Ingestion": ing,
        "DE_Streaming_Ingestion": strm,
        "DE_Query_Performance": qp,
        "DE_Storage": storage,
    }
    for name, df in outs.items():
        df.to_csv(out_dir / f"{name}.csv", index=False)
        if batch:
            hist = out_dir / "history" / batch
            hist.mkdir(parents=True, exist_ok=True)
            df.to_csv(hist / f"{name}.csv", index=False)
    return {name: len(df) for name, df in outs.items()}
