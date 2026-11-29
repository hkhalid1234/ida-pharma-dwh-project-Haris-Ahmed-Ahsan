"""BI layer feed: exports the tables behind the Power BI dashboards from the DuckDB data mart.

Runs as the last step of every Airflow DAG run, so the CSVs in data/bi/ always match the warehouse.
Power BI reads these files (see powerbi/), so clicking Refresh in Power BI after a DAG run shows the new data.
A copy of each export is also kept in data/bi/history/<batch>/ as evidence of each refresh.

Dashboards (from the project document, Phase 1):
  1. Hospital forecast vs actual consumption and unfulfilled demand
  2. Channel revenue split and gross margin (retail vs hospital vs e-commerce)
  3. Fast moving vs slow moving medicines by therapeutic class (cold chain highlighted)
"""
import shutil
from pathlib import Path

import pandas as pd

DAYS_ON_SHELF = ("date_diff('day', strptime(CAST(f.DeliveryDateKey AS VARCHAR), '%Y%m%d'), "
                 "strptime(CAST(f.SalesDateKey AS VARCHAR), '%Y%m%d'))")

QUERIES = {
    # grain: month x disease category (hospital demand snapshot)
    "Dashboard1_Hospital_Forecast_Actual": """
        SELECT CAST(d.FullDate AS DATE) AS Month, m.DiseaseCategory AS TherapeuticCategory,
               SUM(f.ForecastDemandPacks) AS ForecastPacks, SUM(f.ConsumedQuantityPacks) AS ActualConsumedPacks,
               SUM(f.RequestedQuantityPacks) AS RequestedPacks, SUM(f.UnfulfilledDemandPacks) AS UnfulfilledPacks
        FROM FactHospitalDemand f
        JOIN DimDate d ON d.DateKey = f.MonthDateKey
        JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
        GROUP BY 1, 2 ORDER BY 1, 2""",
    # grain: hospital city. Store sales in the same city are shown next to the hospital shortfall.
    "Dashboard1_Regional_Buffer_Coverage": """
        WITH hosp AS (
            SELECT l.LocationKey, l.City AS MetropolitanArea, l.StateCode, h.HospitalName,
                   SUM(f.RequestedQuantityPacks) AS HospitalRequestedPacks,
                   SUM(f.UnfulfilledDemandPacks) AS HospitalUnfulfilledPacks
            FROM FactHospitalDemand f
            JOIN DimHospital h ON h.HospitalKey = f.HospitalKey
            JOIN DimLocation l ON l.LocationKey = h.LocationKey
            GROUP BY 1, 2, 3, 4),
        retail AS (
            SELECT p.LocationKey, SUM(f.QuantitySoldPacks) AS RetailPacksSold
            FROM FactPharmacySales f
            JOIN DimPharmacy p ON p.PharmacyKey = f.PharmacyKey
            WHERE p.PharmacyType <> 'Hospital'
            GROUP BY 1)
        SELECT hosp.MetropolitanArea, hosp.StateCode, hosp.HospitalName, hosp.HospitalRequestedPacks,
               hosp.HospitalUnfulfilledPacks, COALESCE(retail.RetailPacksSold, 0) AS RetailPacksSold
        FROM hosp LEFT JOIN retail ON retail.LocationKey = hosp.LocationKey
        ORDER BY hosp.HospitalUnfulfilledPacks DESC, hosp.MetropolitanArea""",
    # grain: month x commercial channel
    "Dashboard2_Channel_Revenue_Margin": """
        SELECT CAST(date_trunc('month', CAST(d.FullDate AS DATE)) AS DATE) AS Month,
               CASE WHEN j.SalesChannel = 'Online' THEN 'E-commerce'
                    WHEN p.PharmacyType = 'Hospital' THEN 'Hospital pharmacy'
                    WHEN p.PharmacyType = 'Chain' THEN 'Retail chain'
                    ELSE 'Retail independent' END AS CommercialChannel,
               SUM(f.NetSalesAmount) AS NetSalesUSD, SUM(f.CostOfGoodsSold) AS CostOfGoodsSoldUSD,
               SUM(f.NetSalesAmount - f.CostOfGoodsSold) AS GrossMarginUSD, SUM(f.DiscountAmount) AS DiscountUSD,
               SUM(f.QuantitySoldPacks) AS PacksSold, COUNT(*) AS Transactions
        FROM FactPharmacySales f
        JOIN DimDate d ON d.DateKey = f.SalesDateKey
        JOIN DimPharmacy p ON p.PharmacyKey = f.PharmacyKey
        JOIN DimSalesJunk j ON j.SalesJunkKey = f.SalesJunkKey
        GROUP BY 1, 2 ORDER BY 1, 2""",
    # grain: medicine (current version). Velocity = rank by packs sold.
    "Dashboard3_Fast_vs_Slow_Movers": f"""
        WITH s AS (
            SELECT m.MedicineID, SUM(f.QuantitySoldPacks) AS PacksSold, SUM(f.NetSalesAmount) AS NetSalesUSD,
                   AVG({DAYS_ON_SHELF}) AS AvgShelfDays,
                   100.0 * AVG(CASE WHEN j.ExpiryBand = 'Under 180 days' THEN 1 ELSE 0 END) AS NearExpiryPct
            FROM FactPharmacySales f
            JOIN DimMedicine m ON m.MedicineKey = f.MedicineKey
            JOIN DimSalesJunk j ON j.SalesJunkKey = f.SalesJunkKey
            GROUP BY 1),
        r AS (SELECT s.*, RANK() OVER (ORDER BY PacksSold DESC) AS Rank, COUNT(*) OVER () AS N FROM s)
        SELECT r.Rank, m.MedicineID AS SKU, m.MedName AS MedicineName, m.TherapeuticClass, m.DiseaseCategory,
               CASE WHEN m.ColdStorageFlag = 'Keep cold' THEN 'Cold chain (2 to 8 C)' ELSE 'Room temperature' END AS StorageSLA,
               CASE WHEN r.Rank <= 10 THEN 'Fast mover (top 10)'
                    WHEN r.Rank > r.N - 10 THEN 'Slow mover (bottom 10)' ELSE 'Middle' END AS VelocityClass,
               r.PacksSold, ROUND(r.NetSalesUSD, 2) AS NetSalesUSD, ROUND(r.AvgShelfDays, 1) AS AvgShelfDays,
               ROUND(r.NearExpiryPct, 1) AS NearExpiryPct
        FROM r JOIN DimMedicine m ON m.MedicineID = r.MedicineID AND m.IsCurrent = 'Y'
        ORDER BY r.Rank, SKU""",
    # one row per loaded batch: shows the refreshes inside the dashboard
    "Refresh_Log": """
        SELECT b.BatchID, b.LoadedAt, b.SalesRowsLoaded, b.DemandRowsLoaded, b.MedicineVersionsAdded,
               SUM(b.SalesRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalSalesRows,
               SUM(b.DemandRowsLoaded) OVER (ORDER BY b.LoadedAt) AS TotalDemandRows,
               (SELECT MAX(CAST(d.FullDate AS DATE)) FROM FactPharmacySales f JOIN DimDate d ON d.DateKey = f.SalesDateKey
                 WHERE f.BatchID = b.BatchID) AS LatestSalesDate
        FROM EtlBatchLog b ORDER BY b.LoadedAt""",
}


def export(wh, out_dir: Path) -> dict:
    """Write every dashboard table to out_dir/<name>.csv and keep a copy under out_dir/history/<batch>/."""
    out_dir.mkdir(parents=True, exist_ok=True)
    counts = {}
    for name, sql in QUERIES.items():
        df: pd.DataFrame = wh.query(sql)
        for col in df.select_dtypes("number").columns:   # 1.0 -> 1 for count columns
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
