"""Dimensional modelling & conformed transformation layer for Phase 4 Bonus (All Integrated / AI).

Unifies all 7 source tables (01..07) into one Enterprise Fact Constellation:
  * Conformed dimensions: DimDate, DimLocation, DimMedicine (SCD2), DimPlant (SCD2),
    DimWarehouse (SCD2), DimVehicle, DimDevice (SCD2), DimPharmacy (SCD2), DimHospital (SCD2)
  * Conformed domain junk dimensions: DimMfgJunk, DimDeliveryJunk, DimWarehouseJunk,
    DimTelemetryJunk, DimSalesJunk, DimDemandJunk
  * Six integrated Facts: FactManufacturing, FactManufacturerDelivery, FactWarehouseInventory,
    FactIoTTelemetry, FactPharmacySales, FactHospitalDemand
All lookups use vectorized operations; loads are append-only incremental and idempotent.
"""
import numpy as np
import pandas as pd

from . import config
from .ingestion import now
from .validation import clean_batch

OPEN_END = "9999-12-31"

STATE_INFO = {
    "AL": ("Alabama", "South"), "AK": ("Alaska", "West"), "AZ": ("Arizona", "West"), "AR": ("Arkansas", "South"),
    "CA": ("California", "West"), "CO": ("Colorado", "West"), "CT": ("Connecticut", "Northeast"),
    "DE": ("Delaware", "South"), "DC": ("District of Columbia", "South"), "FL": ("Florida", "South"),
    "GA": ("Georgia", "South"), "HI": ("Hawaii", "West"), "ID": ("Idaho", "West"), "IL": ("Illinois", "Midwest"),
    "IN": ("Indiana", "Midwest"), "IA": ("Iowa", "Midwest"), "KS": ("Kansas", "Midwest"), "KY": ("Kentucky", "South"),
    "LA": ("Louisiana", "South"), "ME": ("Maine", "Northeast"), "MD": ("Maryland", "South"),
    "MA": ("Massachusetts", "Northeast"), "MI": ("Michigan", "Midwest"), "MN": ("Minnesota", "Midwest"),
    "MS": ("Mississippi", "South"), "MO": ("Missouri", "Midwest"), "MT": ("Montana", "West"),
    "NE": ("Nebraska", "Midwest"), "NV": ("Nevada", "West"), "NH": ("New Hampshire", "Northeast"),
    "NJ": ("New Jersey", "Northeast"), "NM": ("New Mexico", "West"), "NY": ("New York", "Northeast"),
    "NC": ("North Carolina", "South"), "ND": ("North Dakota", "Midwest"), "OH": ("Ohio", "Midwest"),
    "OK": ("Oklahoma", "South"), "OR": ("Oregon", "West"), "PA": ("Pennsylvania", "Northeast"),
    "RI": ("Rhode Island", "Northeast"), "SC": ("South Carolina", "South"), "SD": ("South Dakota", "Midwest"),
    "TN": ("Tennessee", "South"), "TX": ("Texas", "South"), "UT": ("Utah", "West"), "VT": ("Vermont", "Northeast"),
    "VA": ("Virginia", "South"), "WA": ("Washington", "West"), "WV": ("West Virginia", "South"),
    "WI": ("Wisconsin", "Midwest"), "WY": ("Wyoming", "West"),
}
DOSE_CODES = {"tablet": "TAB", "capsule": "CAP", "solution for injection": "INJ", "oral solution": "SOL"}
MODE_CODES = {"Refrigerated Truck": "RTRK", "Refrigerated Air": "RAIR", "Ambient Truck": "ATRK"}
TRUE_SET = {"Y", "YES", "TRUE", "1", "T"}


def _s(x: pd.Series) -> pd.Series:
    return x.astype("string").str.strip()


def _iso(x: pd.Series) -> pd.Series:
    return pd.to_datetime(x, format="mixed", errors="coerce").dt.strftime("%Y-%m-%d")


def _datekey(iso: pd.Series) -> pd.Series:
    return iso.str.replace("-", "", regex=False).astype("Int64")


def _truthy(x: pd.Series) -> pd.Series:
    return _s(x).str.upper().isin(TRUE_SET)


def _gln(df: pd.DataFrame, col: str) -> pd.Series:
    if col not in df:
        return pd.Series([None] * len(df), index=df.index, dtype="object")
    v = _s(df[col])
    ok = v.str.fullmatch(r"\d{12,13}").fillna(False)
    return v.str.zfill(13).where(ok, None).astype("object")


def _next_key(dim: pd.DataFrame, key: str) -> int:
    return 1 if dim.empty else int(dim[key].max()) + 1


def build_dim_date() -> pd.DataFrame:
    d = pd.DataFrame({"d": pd.date_range(config.DATE_DIM_START, config.DATE_DIM_END, freq="D")})
    season = {12: "Winter", 1: "Winter", 2: "Winter", 3: "Spring", 4: "Spring", 5: "Spring",
              6: "Summer", 7: "Summer", 8: "Summer", 9: "Fall", 10: "Fall", 11: "Fall"}
    return pd.DataFrame({
        "DateKey": d.d.dt.strftime("%Y%m%d").astype(int),
        "FullDate": d.d.dt.strftime("%Y-%m-%d"),
        "Year": d.d.dt.year,
        "Quarter": "Q" + d.d.dt.quarter.astype(str),
        "MonthNumber": d.d.dt.month,
        "MonthName": d.d.dt.month_name(),
        "Day": d.d.dt.day,
        "DayName": d.d.dt.day_name(),
        "IsWeekend": (d.d.dt.dayofweek >= 5).map({True: "Y", False: "N"}),
        "Season": d.d.dt.month.map(season),
    })


def apply_scd(dim: pd.DataFrame, incoming: pd.DataFrame, nk: str, key: str,
              type1: list[str], type2: list[str], eff_new: pd.Series | str) -> tuple[pd.DataFrame, int]:
    if incoming.empty:
        return dim, 0
    incoming = incoming.drop_duplicates(nk, keep="last").reset_index(drop=True)
    if isinstance(eff_new, str):
        eff_new = pd.Series(eff_new, index=incoming.index)
    else:
        eff_new = eff_new.reset_index(drop=True)
    dim = dim.copy()
    cur = dim[dim["IsCurrent"] == "Y"].set_index(nk)
    inc = incoming.set_index(nk)
    existing_ids = inc.index.intersection(cur.index)
    new_ids = inc.index.difference(cur.index)

    for c in type1:
        if len(existing_ids):
            newvals = inc.loc[existing_ids, c]
            dim.loc[dim[nk].isin(existing_ids), c] = dim.loc[dim[nk].isin(existing_ids), nk].map(newvals)

    changed = []
    if type2 and len(existing_ids):
        for i in existing_ids:
            a = [str(cur.loc[i, c]) for c in type2]
            b = [str(inc.loc[i, c]) for c in type2]
            if a != b:
                changed.append(i)

    eff_by_id = dict(zip(incoming[nk], eff_new))
    rows = []
    next_key = _next_key(dim, key)
    for i in changed:
        end = (pd.Timestamp(eff_by_id[i]) - pd.Timedelta(days=1)).strftime("%Y-%m-%d")
        mask = (dim[nk] == i) & (dim["IsCurrent"] == "Y")
        dim.loc[mask, ["EffectiveToDate", "IsCurrent"]] = [end, "N"]
        r = inc.loc[[i]].reset_index()
        r[key], r["EffectiveFromDate"], r["EffectiveToDate"], r["IsCurrent"] = next_key, eff_by_id[i], OPEN_END, "Y"
        rows.append(r)
        next_key += 1
    for i in new_ids:
        r = inc.loc[[i]].reset_index()
        r[key], r["EffectiveFromDate"], r["EffectiveToDate"], r["IsCurrent"] = next_key, eff_by_id[i], OPEN_END, "Y"
        rows.append(r)
        next_key += 1
    if rows:
        add = pd.concat(rows, ignore_index=True)[list(dim.columns)]
        dim = pd.concat([dim, add], ignore_index=True)
    return dim, len(rows)


def asof_lookup(fact: pd.DataFrame, dim: pd.DataFrame, nk: str, key: str, date_col: str) -> pd.Series:
    if fact.empty or dim.empty:
        return pd.Series(pd.NA, index=fact.index, dtype="Int64")
    # Fast vectorized path when every member in dim has only 1 current version
    if len(dim) == dim[nk].nunique():
        mapping = dict(zip(dim[nk].astype(str), dim[key]))
        return fact[nk].astype(str).map(mapping).astype("Int64")
    left = fact[[nk, date_col]].copy()
    left["_i"] = range(len(left))
    cand = left.merge(dim[[nk, key, "EffectiveFromDate", "EffectiveToDate"]], on=nk, how="inner")
    valid = cand[(cand[date_col] >= cand["EffectiveFromDate"]) & (cand[date_col] <= cand["EffectiveToDate"])]
    res = pd.Series(pd.NA, index=range(len(left)), dtype="Int64")
    if len(valid):
        res.loc[valid["_i"].values] = valid[key].values
    missing = cand[~cand["_i"].isin(valid["_i"])]
    if len(missing):
        first = missing.sort_values("EffectiveFromDate").drop_duplicates("_i", keep="first")
        res.loc[first["_i"].values] = first[key].values
    res.index = fact.index
    return res


def _read_dim(wh, table: str, key: str) -> pd.DataFrame:
    df = wh.query(f"SELECT * FROM {table} ORDER BY {key}")
    for c in ("EffectiveFromDate", "EffectiveToDate"):
        if c in df.columns:
            df[c] = df[c].astype("object").where(df[c].notna(), None)
            df[c] = df[c].map(lambda v: None if v is None else str(v)[:10])
    return df


def upsert_junk(dim: pd.DataFrame, key: str, frame: pd.DataFrame) -> pd.DataFrame:
    if frame.empty:
        return dim
    cols = [c for c in dim.columns if c != key]
    inc = frame[cols].fillna("Unknown").drop_duplicates().reset_index(drop=True)
    if not dim.empty:
        known = set(dim[cols].fillna("Unknown").apply(tuple, axis=1))
        inc = inc[[tuple(r) not in known for r in inc.itertuples(index=False, name=None)]].reset_index(drop=True)
    if inc.empty:
        return dim
    k0 = _next_key(dim, key)
    inc.insert(0, key, range(k0, k0 + len(inc)))
    return pd.concat([dim, inc[list(dim.columns)]], ignore_index=True)


def junk_lookup(frame: pd.DataFrame, dim: pd.DataFrame, key: str) -> pd.Series:
    cols = [c for c in dim.columns if c != key]
    mapping = dict(zip(dim[cols].fillna("Unknown").apply(tuple, axis=1), dim[key]))
    tuples = list(frame[cols].fillna("Unknown").itertuples(index=False, name=None))
    return pd.Series([mapping.get(t, pd.NA) for t in tuples], index=frame.index, dtype="Int64")


# ------------------------------------------------------------ conformed dimensions
def upsert_locations(dim: pd.DataFrame, pairs: pd.DataFrame) -> pd.DataFrame:
    p = pairs.dropna().drop_duplicates()
    p = pd.DataFrame({"City": _s(p["City"]).str.title(), "StateCode": _s(p["StateCode"]).str.upper()}).drop_duplicates()
    known = set(zip(dim["City"], dim["StateCode"])) if len(dim) else set()
    p = p[[t not in known for t in zip(p["City"], p["StateCode"])]].reset_index(drop=True)
    if p.empty:
        return dim
    k0 = _next_key(dim, "LocationKey")
    p["LocationKey"] = range(k0, k0 + len(p))
    p["StateName"] = p["StateCode"].map(lambda c: STATE_INFO.get(c, ("Unknown", "Unknown"))[0])
    p["Region"] = p["StateCode"].map(lambda c: STATE_INFO.get(c, ("Unknown", "Unknown"))[1])
    p["Country"] = "United States"
    return pd.concat([dim, p[list(dim.columns)]], ignore_index=True)


def medicine_incoming(master: pd.DataFrame) -> pd.DataFrame:
    m = master.copy()
    form = _s(m["DosageForm"]).str.lower().map(DOSE_CODES).fillna(_s(m["DosageForm"]).str.upper().str[:3])
    num = lambda c, d: pd.to_numeric(m[c], errors="coerce").fillna(d)
    out = pd.DataFrame({
        "MedicineID": _s(m["MedicineID"]),
        "InternalSKU": _s(m["InternalSKU"]),
        "GTIN14": _s(m["GTIN14"]).str.replace(r"\.0$", "", regex=True).str.zfill(14),
        "MedName": _s(m["GenericName"]).str.title(),
        "BrandName": _s(m["FictionalBrandName"]),
        "DiseaseCategory": _s(m["DiseaseCategory"]).str.title(),
        "ICD10Category": _s(m["ICD10Category"]).str.upper().str[:3],
        "TherapeuticClass": _s(m["TherapeuticClass"]).str.title(),
        "DoseFormStrength": (form.fillna("") + " " + _s(m["Strength"]).fillna("")).str.strip(),
        "Route": _s(m["RouteOfAdministration"]),
        "PackSize": num("PackSize", 30).astype("Int64"),
        "PrescriptionClass": _s(m["PrescriptionClass"]).replace({"OTC": "Over the counter"}),
        "ControlledFlag": _truthy(m["ControlledMedicineFlag"]).map({True: "Controlled", False: "Not controlled"}),
        "ColdStorageFlag": _truthy(m["ColdChainFlag"]).map({True: "Keep cold", False: "Room temp"}),
        "StorageMinTempC": num("StorageMinTempC", 15).astype("Int64"),
        "StorageMaxTempC": num("StorageMaxTempC", 25).astype("Int64"),
        "MaxHumidityPct": num("MaxHumidityPct", 65).astype("Int64"),
        "ShelfLifeMonths": num("ShelfLifeMonths", 24).astype("Int64"),
        "MinimumRemainingShelfLifeDays": num("MinimumRemainingShelfLifeDays", 180).astype("Int64"),
        "SafetyStockDays": num("SafetyStockDays", 30).astype("Int64"),
        "ReorderReviewCycleDays": num("ReorderReviewCycleDays", 14).astype("Int64"),
        "ManufacturingLeadTimeDays": num("ManufacturingLeadTimeDays", 21).astype("Int64"),
        "StandardBatchSizePacks": num("StandardBatchSizePacks", 25000).astype("Int64"),
        "UnitManufacturingCostUSD": num("UnitManufacturingCostUSD", 10.0).round(2),
        "WholesalePriceUSD": num("WholesalePriceUSD", 20.0).round(2),
        "RecommendedRetailPriceUSD": num("RecommendedRetailPriceUSD", 30.0).round(2),
        "ProductStatus": _s(m["ProductStatus"]),
    })
    out["_eff"] = _iso(m["EffectiveFromDate"]) if "EffectiveFromDate" in m else config.DATE_DIM_START
    return out


MED_T1 = ["InternalSKU", "GTIN14", "MedName", "BrandName", "ICD10Category", "DoseFormStrength",
          "Route", "ColdStorageFlag", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
          "ShelfLifeMonths", "UnitManufacturingCostUSD", "WholesalePriceUSD", "RecommendedRetailPriceUSD"]
MED_T2 = ["DiseaseCategory", "TherapeuticClass", "PackSize", "PrescriptionClass", "ControlledFlag",
          "MinimumRemainingShelfLifeDays", "SafetyStockDays", "ReorderReviewCycleDays",
          "ManufacturingLeadTimeDays", "StandardBatchSizePacks", "ProductStatus"]


def plant_incoming(deliv: pd.DataFrame, mfg: pd.DataFrame) -> pd.DataFrame:
    region_map = {"PLT01": "Northeast", "PLT02": "Midwest", "PLT03": "South", "PLT04": "West"}
    rows = []
    if len(deliv):
        p = deliv[["OriginPlantID", "OriginPlantGLN", "OriginPlantName"]].drop_duplicates("OriginPlantID", keep="last")
        rows.append(pd.DataFrame({
            "PlantID": _s(p["OriginPlantID"]),
            "PlantGLN": _gln(p, "OriginPlantGLN"),
            "PlantName": _s(p["OriginPlantName"]),
            "PlantRegion": _s(p["OriginPlantID"]).map(lambda x: region_map.get(x, "Unknown")),
        }))
    if len(mfg):
        pids = _s(mfg["PlantID"]).dropna().unique()
        known = set(rows[0]["PlantID"]) if rows else set()
        missing = [pid for pid in pids if pid not in known]
        if missing:
            rows.append(pd.DataFrame({
                "PlantID": missing,
                "PlantGLN": [None] * len(missing),
                "PlantName": [f"Plant {pid}" for pid in missing],
                "PlantRegion": [region_map.get(pid, "Unknown") for pid in missing],
            }))
    if not rows:
        return pd.DataFrame(columns=["PlantID", "PlantGLN", "PlantName", "PlantRegion"])
    return pd.concat(rows, ignore_index=True).drop_duplicates("PlantID", keep="first").reset_index(drop=True)


def warehouse_incoming(wh_df: pd.DataFrame, deliv: pd.DataFrame, loc: pd.DataFrame,
                       existing_wh: pd.DataFrame | None = None) -> pd.DataFrame:
    loc_lookup = {}
    if len(deliv):
        dl = deliv[["DestinationWarehouseID", "DestinationCity", "DestinationState"]].drop_duplicates(
            "DestinationWarehouseID", keep="last"
        )
        loc_lookup = {
            str(wid).strip(): (str(cty).strip().title(), str(st).strip().upper())
            for wid, cty, st in zip(dl["DestinationWarehouseID"], dl["DestinationCity"], dl["DestinationState"])
        }
    existing_loc = {}
    if existing_wh is not None and len(existing_wh):
        cur_w = existing_wh[existing_wh["IsCurrent"] == "Y"]
        existing_loc = dict(zip(cur_w["WarehouseID"].astype(str), cur_w["LocationKey"]))

    latest = wh_df.sort_values("SnapshotDate").drop_duplicates("WarehouseID", keep="last").copy()
    wids = _s(latest["WarehouseID"])
    out = pd.DataFrame({
        "WarehouseID": wids,
        "WarehouseGLN": _gln(latest, "WarehouseGLN"),
        "WarehouseName": _s(latest["WarehouseName"]),
        "WarehouseTotalCapacityPacks": pd.to_numeric(latest["WarehouseTotalCapacityPacks"], errors="coerce").fillna(500000).astype("Int64"),
        "_city": wids.map(lambda w: loc_lookup.get(w, (None, None))[0]),
        "_st": wids.map(lambda w: loc_lookup.get(w, (None, None))[1]),
    })
    out = out.merge(loc[["LocationKey", "City", "StateCode"]], left_on=["_city", "_st"], right_on=["City", "StateCode"], how="left")
    fallback_loc = int(loc["LocationKey"].iloc[0]) if len(loc) else 1
    out["LocationKey"] = out["LocationKey"].fillna(out["WarehouseID"].map(existing_loc)).fillna(fallback_loc).astype("Int64")
    return out.drop(columns=["_city", "_st", "City", "StateCode"])


def upsert_vehicles(dim: pd.DataFrame, deliv: pd.DataFrame) -> pd.DataFrame:
    if deliv.empty:
        return dim
    c = deliv[["CarrierID", "CarrierName", "TransportMode"]].drop_duplicates(["CarrierID", "TransportMode"]).copy()
    c["CarrierID"] = _s(c["CarrierID"])
    c["CarrierName"] = _s(c["CarrierName"])
    c["TransportMode"] = _s(c["TransportMode"])
    c["VehicleID"] = c["CarrierID"] + "-" + c["TransportMode"].map(lambda m: MODE_CODES.get(str(m), str(m)[:3].upper()))
    c["ColdChainCapableFlag"] = c["TransportMode"].map(
        lambda m: "Cold capable" if ("refrigerated" in str(m).lower() or "air" in str(m).lower()) else "Ambient only"
    )
    c["TelemetryEnabledFlag"] = "GPS + Temp"
    known = set(zip(dim["CarrierID"], dim["TransportMode"])) if len(dim) else set()
    c = c[[t not in known for t in zip(c["CarrierID"], c["TransportMode"])]].reset_index(drop=True)
    if c.empty:
        return dim
    k0 = _next_key(dim, "VehicleKey")
    c.insert(0, "VehicleKey", range(k0, k0 + len(c)))
    return pd.concat([dim, c[list(dim.columns)]], ignore_index=True)


def device_incoming(iot: pd.DataFrame) -> pd.DataFrame:
    if iot.empty:
        return pd.DataFrame()
    d = iot.sort_values("EventTimestampUTC").drop_duplicates("DeviceID", keep="last").copy()
    return pd.DataFrame({
        "DeviceID": _s(d["DeviceID"]),
        "DeviceType": _s(d["DeviceType"]),
        "AssetType": _s(d["AssetType"]),
        "SourceStream": _s(d["SourceStream"]),
        "WarehouseID": _s(d["WarehouseID"]).fillna("IN-TRANSIT"),
        "StorageZoneID": _s(d["StorageZoneID"]).fillna("IN-TRANSIT"),
        "StorageMinTempC": pd.to_numeric(d["StorageMinTempC"], errors="coerce").fillna(15).astype("Int64"),
        "StorageMaxTempC": pd.to_numeric(d["StorageMaxTempC"], errors="coerce").fillna(25).astype("Int64"),
        "MaxHumidityPct": pd.to_numeric(d["MaxHumidityPct"], errors="coerce").fillna(65).astype("Int64"),
        "Latitude": pd.to_numeric(d["Latitude"], errors="coerce").fillna(0.0).round(4),
        "Longitude": pd.to_numeric(d["Longitude"], errors="coerce").fillna(0.0).round(4),
    }).reset_index(drop=True)


def pharmacy_incoming(sales: pd.DataFrame, loc: pd.DataFrame) -> pd.DataFrame:
    p = sales.drop_duplicates("PharmacyID", keep="last").copy()
    city = _s(p["PharmacyCity"]).str.title()
    st = _s(p["PharmacyState"]).str.upper()
    lm = dict(zip(zip(loc["City"], loc["StateCode"]), loc["LocationKey"]))
    return pd.DataFrame({
        "PharmacyID": _s(p["PharmacyID"]),
        "PharmacyGLN": _gln(p, "PharmacyGLN"),
        "PharmacyName": _s(p["PharmacyName"]),
        "PharmacyType": _s(p["PharmacyType"]),
        "HospitalID": _s(p["HospitalID"]).fillna("N/A"),
        "LocationKey": pd.Series([lm.get((c, s), 1) for c, s in zip(city, st)], dtype="Int64"),
    }).reset_index(drop=True)


def hospital_incoming(hosp: pd.DataFrame, loc: pd.DataFrame) -> pd.DataFrame:
    h = hosp.drop_duplicates("HospitalID", keep="last").copy()
    city = _s(h["City"]).str.title()
    st = _s(h["State"]).str.upper()
    lm = dict(zip(zip(loc["City"], loc["StateCode"]), loc["LocationKey"]))
    beds = pd.to_numeric(h["LicensedBeds"], errors="coerce").fillna(0).astype("Int64")
    band = beds.map(lambda b: "Small (<300)" if b < 300 else ("Medium (300-699)" if b < 700 else "Large (700+)"))
    return pd.DataFrame({
        "HospitalID": _s(h["HospitalID"]),
        "HospitalGLN": _gln(h, "HospitalGLN"),
        "HospitalName": _s(h["HospitalName"]),
        "HospitalType": _s(h["HospitalType"]),
        "HospitalPharmacyID": _s(h["HospitalPharmacyID"]).fillna("N/A"),
        "TraumaLevel": _s(h["TraumaLevel"]),
        "LicensedBeds": beds,
        "BedSizeBand": band,
        "ICUBeds": pd.to_numeric(h["ICUBeds"], errors="coerce").fillna(0).astype("Int64"),
        "OccupancyPct": pd.to_numeric(h["AverageOccupancyRatePct"], errors="coerce").fillna(0.0).round(2),
        "CatchmentPopulation": pd.to_numeric(h["CatchmentPopulation"], errors="coerce").fillna(0).astype("Int64"),
        "LocationKey": pd.Series([lm.get((c, s), 1) for c, s in zip(city, st)], dtype="Int64"),
    }).reset_index(drop=True)


# ------------------------------------------------------------ junk builders
def mfg_junk_frame(mfg: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "DemandSignalSource": _s(mfg["DemandSignalSource"]).fillna("Forecast"),
        "PlanningRunType": _s(mfg["PlanningRunType"]).fillna("MRP"),
        "ManufacturingPriority": _s(mfg["ManufacturingPriority"]).fillna("Normal"),
        "BatchStatus": _s(mfg["BatchStatus"]).fillna("Released"),
        "QualityTestStatus": _s(mfg["QualityTestStatus"]).fillna("Passed"),
        "DelayReason": _s(mfg["DelayReason"]).fillna("None"),
        "DeviationFlag": _truthy(mfg["DeviationFlag"]).map({True: "Deviation", False: "No deviation"}),
        "DeviationCategory": _s(mfg["DeviationCategory"]).fillna("None"),
    })


def delivery_junk_frame(deliv: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "ShipmentStatus": _s(deliv["ShipmentStatus"]).fillna("Delivered"),
        "ColdChainRequiredFlag": _truthy(deliv["ColdChainRequiredFlag"]).map({True: "Cold required", False: "Ambient ok"}),
        "OnTimeDeliveryFlag": _truthy(deliv["OnTimeDeliveryFlag"]).map({True: "On time", False: "Late"}),
        "InFullDeliveryFlag": _truthy(deliv["InFullDeliveryFlag"]).map({True: "In full", False: "Short"}),
        "OTIFFlag": _truthy(deliv["OTIFFlag"]).map({True: "OTIF", False: "Not OTIF"}),
        "TemperatureExcursionFlag": _truthy(deliv["TemperatureExcursionFlag"]).map({True: "Excursion", False: "In range"}),
        "DeliveryExceptionReason": _s(deliv["DeliveryExceptionReason"]).fillna("None"),
    })


def warehouse_junk_frame(w: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "StorageZoneID": _s(w["StorageZoneID"]).fillna("Ambient"),
        "StorageCondition": _s(w["StorageCondition"]).fillna("Ambient"),
        "InventoryStatus": _s(w["InventoryStatus"]).fillna("Available"),
        "StockoutFlag": _truthy(w["StockoutFlag"]).map({True: "Stockout", False: "In stock"}),
        "NearExpiryFlag": _truthy(w["NearExpiryFlag"]).map({True: "Near expiry", False: "Fresh"}),
        "FEFOComplianceFlag": _truthy(w["FEFOComplianceFlag"]).map({True: "FEFO compliant", False: "Non-FEFO"}),
        "CycleCountPerformedFlag": _truthy(w["CycleCountPerformedFlag"]).map({True: "Counted", False: "Not counted"}),
        "WarehouseActivityStatus": _s(w["WarehouseActivityStatus"]).fillna("Active"),
    })


def telemetry_junk_frame(iot: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "TemperatureBreachFlag": _truthy(iot["TemperatureBreachFlag"]).map({True: "Temp breach", False: "Temp normal"}),
        "HumidityBreachFlag": _truthy(iot["HumidityBreachFlag"]).map({True: "Humidity breach", False: "Humidity normal"}),
        "ThresholdBreachFlag": _truthy(iot["ThresholdBreachFlag"]).map({True: "Breach", False: "Compliant"}),
        "DoorOpenFlag": _truthy(iot["DoorOpenFlag"]).map({True: "Door open", False: "Closed"}),
        "AlertSeverity": _s(iot["AlertSeverity"]).fillna("Normal"),
        "ReadingQuality": _s(iot["ReadingQuality"]).fillna("Valid"),
        "LateArrivalFlag": _truthy(iot["LateArrivalFlag"]).map({True: "Late", False: "On time"}),
    })


def sales_junk_frame(s: pd.DataFrame) -> pd.DataFrame:
    days = pd.to_numeric(s["DaysToExpiryAtSale"], errors="coerce").fillna(365)
    exp_band = pd.cut(days, bins=[-99999, 90, 180, 99999], labels=["<=90d", "91-180d", ">180d"]).astype(str)
    return pd.DataFrame({
        "SalesChannel": _s(s["SalesChannel"]).fillna("Retail"),
        "CustomerSegment": _s(s["CustomerSegment"]).fillna("Walk-in"),
        "PayerType": _s(s["PayerType"]).fillna("Cash"),
        "PaymentMethod": _s(s["PaymentMethod"]).fillna("Card"),
        "PromotionCode": _s(s["PromotionCode"]).fillna("NONE"),
        "RxRequired": _truthy(s["PrescriptionRequiredFlag"]).map({True: "Rx required", False: "No Rx"}),
        "ReturnFlag": _truthy(s["ReturnFlag"]).map({True: "Returned", False: "Not returned"}),
        "SaleStatus": _s(s["SaleStatus"]).fillna("Completed"),
        "OnlineDeliveryStatus": _s(s["EcommerceDeliveryStatus"]).fillna("N/A"),
        "ExpiryBand": exp_band,
    })


def demand_junk_frame(h: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "RequestStatus": _s(h["MedicationRequestStatus"]).fillna("Fulfilled"),
        "ListStatus": _s(h["FormularyStatus"]).fillna("Formulary"),
    })


# ------------------------------------------------------------ main orchestrator
def run_transform(db, wh, batch_id: str) -> dict:
    """Load one validated batch from AI staging tables into the Enterprise Fact Constellation."""
    wh.ensure_schema()
    done = wh.query("SELECT COUNT(*) AS n FROM EtlBatchLog WHERE BatchID = ?", [batch_id])
    if int(done["n"][0]) > 0:
        return {"batch": batch_id, "skipped": True}
    if hasattr(wh, "drop_indexes"):
        wh.drop_indexes()

    master = clean_batch(db, "stg_ai_master_data", batch_id)
    mfg = clean_batch(db, "stg_ai_manufacturing", batch_id)
    deliv = clean_batch(db, "stg_ai_delivery", batch_id)
    wh_df = clean_batch(db, "stg_ai_warehouse", batch_id)
    sales = clean_batch(db, "stg_ai_pharmacy_sales", batch_id)
    hosp = clean_batch(db, "stg_ai_hospital_demand", batch_id)
    iot = clean_batch(db, "stg_ai_iot_telemetry", batch_id)

    if not wh.table_exists_nonempty("DimDate"):
        wh.append("DimDate", build_dim_date())

    # Unified DimLocation
    loc = wh.query("SELECT * FROM DimLocation")
    pair_parts = []
    if len(deliv):
        pair_parts.append(deliv[["DestinationCity", "DestinationState"]].rename(
            columns={"DestinationCity": "City", "DestinationState": "StateCode"}))
    if len(sales):
        pair_parts.append(sales[["PharmacyCity", "PharmacyState"]].rename(
            columns={"PharmacyCity": "City", "PharmacyState": "StateCode"}))
    if len(hosp):
        pair_parts.append(hosp[["City", "State"]].rename(columns={"State": "StateCode"}))
    if pair_parts:
        new_loc = upsert_locations(loc, pd.concat(pair_parts, ignore_index=True))
        if len(new_loc) != len(loc):
            wh.append("DimLocation", new_loc.iloc[len(loc):])
        loc = new_loc

    # Conformed DimMedicine (SCD Type 2)
    med_added = 0
    if len(master):
        inc = medicine_incoming(master)
        eff = inc.pop("_eff")
        dim = _read_dim(wh, "DimMedicine", "MedicineKey")
        eff_col = eff if dim.empty else eff.fillna(config.DATE_DIM_START)
        upd, med_added = apply_scd(dim, inc, "MedicineID", "MedicineKey", MED_T1, MED_T2, eff_col)
        wh.replace("DimMedicine", upd)
    dim_med = _read_dim(wh, "DimMedicine", "MedicineKey")

    batch_start = config.DATE_DIM_START
    if batch_id != "INIT":
        if len(wh_df):
            batch_start = _iso(wh_df["SnapshotDate"]).min()
        elif len(deliv):
            batch_start = _iso(deliv["ActualDeliveryDate"]).min()
        elif len(sales):
            batch_start = _iso(sales["SalesDate"]).min()

    if len(deliv) or len(mfg):
        dim_pl = _read_dim(wh, "DimPlant", "PlantKey")
        upd_pl, _ = apply_scd(dim_pl, plant_incoming(deliv, mfg), "PlantID", "PlantKey",
                              ["PlantGLN", "PlantName"], ["PlantRegion"], batch_start)
        wh.replace("DimPlant", upd_pl)
    dim_plant = _read_dim(wh, "DimPlant", "PlantKey")

    if len(wh_df):
        dim_w = _read_dim(wh, "DimWarehouse", "WarehouseKey")
        w_inc = warehouse_incoming(wh_df, deliv, loc, dim_w)
        upd_w, _ = apply_scd(dim_w, w_inc, "WarehouseID", "WarehouseKey",
                             ["WarehouseGLN", "WarehouseName"], ["WarehouseTotalCapacityPacks", "LocationKey"], batch_start)
        wh.replace("DimWarehouse", upd_w)
    dim_wh = _read_dim(wh, "DimWarehouse", "WarehouseKey")

    dim_veh = wh.query("SELECT * FROM DimVehicle")
    if len(deliv):
        new_veh = upsert_vehicles(dim_veh, deliv)
        if len(new_veh) != len(dim_veh):
            wh.append("DimVehicle", new_veh.iloc[len(dim_veh):])
        dim_veh = new_veh

    dev_added = 0
    if len(iot):
        dim_dev = _read_dim(wh, "DimDevice", "DeviceKey")
        d_inc = device_incoming(iot)
        dev_eff = _iso(iot["EventTimestampUTC"]).min() if batch_id != "INIT" else config.DATE_DIM_START
        upd_dev, dev_added = apply_scd(dim_dev, d_inc, "DeviceID", "DeviceKey",
                                       ["DeviceType", "SourceStream", "Latitude", "Longitude"],
                                       ["AssetType", "WarehouseID", "StorageZoneID", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"],
                                       dev_eff)
        wh.replace("DimDevice", upd_dev)
    dim_dev = _read_dim(wh, "DimDevice", "DeviceKey")

    if len(sales):
        dim_p = _read_dim(wh, "DimPharmacy", "PharmacyKey")
        upd_p, _ = apply_scd(dim_p, pharmacy_incoming(sales, loc), "PharmacyID", "PharmacyKey",
                             ["PharmacyGLN", "PharmacyName"], ["PharmacyType", "HospitalID", "LocationKey"], batch_start)
        wh.replace("DimPharmacy", upd_p)
    dim_ph = _read_dim(wh, "DimPharmacy", "PharmacyKey")

    if len(hosp):
        dim_h = _read_dim(wh, "DimHospital", "HospitalKey")
        h_eff = config.DATE_DIM_START if batch_id == "INIT" else _iso(hosp["DemandMonth"]).min()
        upd_h, _ = apply_scd(dim_h, hospital_incoming(hosp, loc), "HospitalID", "HospitalKey",
                             ["HospitalGLN", "HospitalName", "OccupancyPct"],
                             ["HospitalType", "HospitalPharmacyID", "TraumaLevel", "LicensedBeds", "BedSizeBand", "ICUBeds", "CatchmentPopulation", "LocationKey"],
                             h_eff)
        wh.replace("DimHospital", upd_h)
    dim_ho = _read_dim(wh, "DimHospital", "HospitalKey")

    # Load all 6 facts cleanly
    lm = ld = lw = ls = lh = li = 0
    om = od = ow = os_ = oh = oi = 0

    if len(mfg):
        mj = mfg_junk_frame(mfg)
        dmj = wh.query("SELECT * FROM DimMfgJunk")
        ndmj = upsert_junk(dmj, "MfgJunkKey", mj)
        if len(ndmj) != len(dmj):
            wh.append("DimMfgJunk", ndmj.iloc[len(dmj):])
        dmj = wh.query("SELECT * FROM DimMfgJunk")
        lm, om = _load_mfg_fact(db, wh, mfg, mj, dmj, dim_med, dim_plant, batch_id)

    if len(deliv):
        dj = delivery_junk_frame(deliv)
        ddj = wh.query("SELECT * FROM DimDeliveryJunk")
        nddj = upsert_junk(ddj, "DeliveryJunkKey", dj)
        if len(nddj) != len(ddj):
            wh.append("DimDeliveryJunk", nddj.iloc[len(ddj):])
        ddj = wh.query("SELECT * FROM DimDeliveryJunk")
        ld, od = _load_deliv_fact(db, wh, deliv, dj, ddj, dim_med, dim_plant, dim_wh, dim_veh, batch_id)

    if len(wh_df):
        wj = warehouse_junk_frame(wh_df)
        dwj = wh.query("SELECT * FROM DimWarehouseJunk")
        ndwj = upsert_junk(dwj, "WarehouseJunkKey", wj)
        if len(ndwj) != len(dwj):
            wh.append("DimWarehouseJunk", ndwj.iloc[len(dwj):])
        dwj = wh.query("SELECT * FROM DimWarehouseJunk")
        lw, ow = _load_warehouse_fact(db, wh, wh_df, wj, dwj, dim_med, dim_wh, batch_id)

    if len(sales):
        sj = sales_junk_frame(sales)
        dsj = wh.query("SELECT * FROM DimSalesJunk")
        ndsj = upsert_junk(dsj, "SalesJunkKey", sj)
        if len(ndsj) != len(dsj):
            wh.append("DimSalesJunk", ndsj.iloc[len(dsj):])
        dsj = wh.query("SELECT * FROM DimSalesJunk")
        ls, os_ = _load_sales_fact(db, wh, sales, sj, dsj, dim_med, dim_ph, batch_id)

    if len(hosp):
        hj = demand_junk_frame(hosp)
        dhj = wh.query("SELECT * FROM DimDemandJunk")
        ndhj = upsert_junk(dhj, "DemandJunkKey", hj)
        if len(ndhj) != len(dhj):
            wh.append("DimDemandJunk", ndhj.iloc[len(dhj):])
        dhj = wh.query("SELECT * FROM DimDemandJunk")
        lh, oh = _load_demand_fact(db, wh, hosp, hj, dhj, dim_med, dim_ho, batch_id)

    if len(iot):
        tj = telemetry_junk_frame(iot)
        dtj = wh.query("SELECT * FROM DimTelemetryJunk")
        ndtj = upsert_junk(dtj, "TelemetryJunkKey", tj)
        if len(ndtj) != len(dtj):
            wh.append("DimTelemetryJunk", ndtj.iloc[len(dtj):])
        dtj = wh.query("SELECT * FROM DimTelemetryJunk")
        li, oi = _load_iot_fact(db, wh, iot, tj, dtj, dim_dev, dim_wh, batch_id)

    tot_orphans = om + od + ow + os_ + oh + oi
    wh.execute(
        "INSERT INTO EtlBatchLog VALUES (?,?,?,?,?,?,?,?,?,?,?)",
        [batch_id, now(), lm, ld, lw, ls, lh, li, med_added, dev_added, tot_orphans],
    )
    return {
        "batch": batch_id,
        "mfg_loaded": lm, "delivery_loaded": ld, "warehouse_loaded": lw,
        "sales_loaded": ls, "demand_loaded": lh, "iot_loaded": li,
        "medicine_versions_added": med_added, "device_versions_added": dev_added,
        "total_orphans": tot_orphans,
    }


def _record_orphans(db, batch_id: str, table: str, keys: pd.Series):
    if len(keys):
        db.bulk_insert("stg_rejects", pd.DataFrame({
            "batch_id": batch_id, "source_table": table, "record_key": keys.astype(str).values,
            "rule": "orphan_dimension_key", "rejected_at": now(),
        }))


def _load_mfg_fact(db, wh, mfg, mj, dmj, dim_med, dim_plant, batch_id):
    f = pd.DataFrame(index=mfg.index)
    f["OrdIso"] = _iso(mfg["OrderDate"])
    f["CmpIso"] = _iso(mfg["ActualCompletionDate"]).fillna(f["OrdIso"])
    f["RelIso"] = _iso(mfg["BatchReleaseDate"]).fillna(f["CmpIso"])
    f["ExpIso"] = _iso(mfg["ExpiryDate"]).fillna(f["RelIso"])
    f["MedicineID"] = _s(mfg["MedicineID"])
    f["PlantID"] = _s(mfg["PlantID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "OrdIso")
    f["PlantKey"] = asof_lookup(f, dim_plant, "PlantID", "PlantKey", "OrdIso")
    f["MfgJunkKey"] = junk_lookup(mj, dmj, "MfgJunkKey")
    f["ManufacturingOrderID"] = _s(mfg["ManufacturingOrderID"])
    existing = set(wh.query("SELECT ManufacturingOrderID FROM FactManufacturing")["ManufacturingOrderID"])
    f = f[~f["ManufacturingOrderID"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["PlantKey"].isna() | f["MfgJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_ai_manufacturing", f.loc[orphan, "ManufacturingOrderID"])
    f = f[~orphan]
    mfg = mfg.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(MfgKey),0) AS m FROM FactManufacturing")["m"][0]) + 1
    num = lambda c: pd.to_numeric(mfg[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "MfgKey": range(start, start + len(f)),
        "OrderDateKey": _datekey(f["OrdIso"]).values,
        "ActualCompletionDateKey": _datekey(f["CmpIso"]).values,
        "BatchReleaseDateKey": _datekey(f["RelIso"]).values,
        "ExpiryDateKey": _datekey(f["ExpIso"]).values,
        "MedicineKey": f["MedicineKey"].astype(int).values,
        "PlantKey": f["PlantKey"].astype(int).values,
        "MfgJunkKey": f["MfgJunkKey"].astype(int).values,
        "ManufacturingOrderID": f["ManufacturingOrderID"].values,
        "ProductionBatchID": _s(mfg["ProductionBatchID"]).values,
        "PlannedQuantityPacks": num("PlannedQuantityPacks").astype(int).values,
        "ActualQuantityPacks": num("ActualQuantityPacks").astype(int).values,
        "RejectedQuantityPacks": num("RejectedQuantityPacks").astype(int).values,
        "ReleasedQuantityPacks": num("ReleasedQuantityPacks").astype(int).values,
        "YieldPct": num("YieldPct").round(2).values,
        "ManufacturingLeadTimeDays": num("ManufacturingLeadTimeDays").astype(int).values,
        "SetupHours": num("SetupHours").round(2).values,
        "RunHours": num("RunHours").round(2).values,
        "DowntimeHours": num("DowntimeHours").round(2).values,
        "DelayDays": num("DelayDays").astype(int).values,
        "LaborCostUSD": num("LaborCostUSD").round(2).values,
        "MaterialCostUSD": num("MaterialCostUSD").round(2).values,
        "OverheadCostUSD": num("OverheadCostUSD").round(2).values,
        "TotalManufacturingCostUSD": num("TotalManufacturingCostUSD").round(2).values,
        "CostPerReleasedPackUSD": num("CostPerReleasedPackUSD").round(4).values,
        "BatchID": batch_id,
    })
    wh.append("FactManufacturing", out)
    return len(out), int(orphan.sum())


def _load_deliv_fact(db, wh, deliv, dj, ddj, dim_med, dim_plant, dim_wh, dim_veh, batch_id):
    f = pd.DataFrame(index=deliv.index)
    f["DispIso"] = _iso(deliv["DispatchDate"])
    f["PromIso"] = _iso(deliv["PromisedDeliveryDate"]).fillna(f["DispIso"])
    f["ActIso"] = _iso(deliv["ActualDeliveryDate"]).fillna(f["PromIso"])
    f["MedicineID"] = _s(deliv["MedicineID"])
    f["PlantID"] = _s(deliv["OriginPlantID"])
    f["WarehouseID"] = _s(deliv["DestinationWarehouseID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "ActIso")
    f["PlantKey"] = asof_lookup(f, dim_plant, "PlantID", "PlantKey", "ActIso")
    f["WarehouseKey"] = asof_lookup(f, dim_wh, "WarehouseID", "WarehouseKey", "ActIso")

    veh_map = dict(zip(zip(dim_veh["CarrierID"].astype(str), dim_veh["TransportMode"].astype(str)), dim_veh["VehicleKey"]))
    pairs = list(zip(_s(deliv["CarrierID"]).astype(str), _s(deliv["TransportMode"]).astype(str)))
    f["VehicleKey"] = pd.Series([veh_map.get(p, pd.NA) for p in pairs], index=f.index, dtype="Int64")
    f["DeliveryJunkKey"] = junk_lookup(dj, ddj, "DeliveryJunkKey")

    f["ShipmentID"] = _s(deliv["ShipmentID"])
    f["ShipmentLineNumber"] = pd.to_numeric(deliv["ShipmentLineNumber"], errors="coerce").fillna(1).astype(int)
    f["_pk"] = f["ShipmentID"] + "|" + f["ShipmentLineNumber"].astype(str)
    ex_df = wh.query("SELECT ShipmentID, ShipmentLineNumber FROM FactManufacturerDelivery")
    existing = set(ex_df["ShipmentID"].astype(str) + "|" + ex_df["ShipmentLineNumber"].astype(str)) if len(ex_df) else set()
    f = f[~f["_pk"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["PlantKey"].isna() | f["WarehouseKey"].isna() | f["VehicleKey"].isna() | f["DeliveryJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_ai_delivery", f.loc[orphan, "_pk"])
    f = f[~orphan]
    deliv = deliv.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(DeliveryKey),0) AS m FROM FactManufacturerDelivery")["m"][0]) + 1
    num = lambda c: pd.to_numeric(deliv[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "DeliveryKey": range(start, start + len(f)),
        "DispatchDateKey": _datekey(f["DispIso"]).values,
        "PromisedDeliveryDateKey": _datekey(f["PromIso"]).values,
        "ActualDeliveryDateKey": _datekey(f["ActIso"]).values,
        "MedicineKey": f["MedicineKey"].astype(int).values,
        "PlantKey": f["PlantKey"].astype(int).values,
        "WarehouseKey": f["WarehouseKey"].astype(int).values,
        "VehicleKey": f["VehicleKey"].astype(int).values,
        "DeliveryJunkKey": f["DeliveryJunkKey"].astype(int).values,
        "ShipmentID": f["ShipmentID"].values,
        "ShipmentLineNumber": f["ShipmentLineNumber"].values,
        "SSCC18": _s(deliv["SSCC18"]).str.replace(r"\.0$", "", regex=True).str.zfill(18).values,
        "ManufacturingOrderID": _s(deliv["ManufacturingOrderID"]).values,
        "ProductionBatchID": _s(deliv["ProductionBatchID"]).values,
        "SealNumber": _s(deliv["SealNumber"]).values,
        "ShippedQuantityPacks": num("ShippedQuantityPacks").astype(int).values,
        "ReceivedQuantityPacks": num("ReceivedQuantityPacks").astype(int).values,
        "DamagedQuantityPacks": num("DamagedQuantityPacks").astype(int).values,
        "ShortQuantityPacks": num("ShortQuantityPacks").astype(int).values,
        "DistanceMiles": num("DistanceMiles").astype(int).values,
        "TransitHours": num("TransitHours").astype(int).values,
        "FreightCostUSD": num("FreightCostUSD").round(2).values,
        "FreightCostPerPackUSD": num("FreightCostPerPackUSD").round(4).values,
        "BatchID": batch_id,
    })
    wh.append("FactManufacturerDelivery", out)
    return len(out), int(orphan.sum())


def _load_warehouse_fact(db, wh, w, wj, dwj, dim_med, dim_wh, batch_id):
    f = pd.DataFrame(index=w.index)
    f["SnapIso"] = _iso(w["SnapshotDate"])
    f["ExpIso"] = _iso(w["BatchExpiryDate"]).fillna(f["SnapIso"])
    f["MedicineID"] = _s(w["MedicineID"])
    f["WarehouseID"] = _s(w["WarehouseID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "SnapIso")
    f["WarehouseKey"] = asof_lookup(f, dim_wh, "WarehouseID", "WarehouseKey", "SnapIso")
    f["WarehouseJunkKey"] = junk_lookup(wj, dwj, "WarehouseJunkKey")
    f["InventorySnapshotID"] = _s(w["InventorySnapshotID"])
    existing = set(wh.query("SELECT InventorySnapshotID FROM FactWarehouseInventory")["InventorySnapshotID"])
    f = f[~f["InventorySnapshotID"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["WarehouseKey"].isna() | f["WarehouseJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_ai_warehouse", f.loc[orphan, "InventorySnapshotID"])
    f = f[~orphan]
    w = w.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(InventoryKey),0) AS m FROM FactWarehouseInventory")["m"][0]) + 1
    num = lambda c: pd.to_numeric(w[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "InventoryKey": range(start, start + len(f)),
        "SnapshotDateKey": _datekey(f["SnapIso"]).values,
        "BatchExpiryDateKey": _datekey(f["ExpIso"]).values,
        "MedicineKey": f["MedicineKey"].astype(int).values,
        "WarehouseKey": f["WarehouseKey"].astype(int).values,
        "WarehouseJunkKey": f["WarehouseJunkKey"].astype(int).values,
        "InventorySnapshotID": f["InventorySnapshotID"].values,
        "WarehouseLotID": _s(w["WarehouseLotID"]).values,
        "InboundShipmentID": _s(w["InboundShipmentID"]).values,
        "InboundShipmentLineNumber": num("InboundShipmentLineNumber").astype(int).values,
        "ProductionBatchID": _s(w["ProductionBatchID"]).values,
        "DaysToExpiry": num("DaysToExpiry").astype(int).values,
        "OpeningQuantityPacks": num("OpeningQuantityPacks").astype(int).values,
        "ReceivedQuantityPacks": num("ReceivedQuantityPacks").astype(int).values,
        "PutawayQuantityPacks": num("PutawayQuantityPacks").astype(int).values,
        "QuarantineQuantityPacks": num("QuarantineQuantityPacks").astype(int).values,
        "AvailableQuantityPacks": num("AvailableQuantityPacks").astype(int).values,
        "ReservedQuantityPacks": num("ReservedQuantityPacks").astype(int).values,
        "PickedQuantityPacks": num("PickedQuantityPacks").astype(int).values,
        "ShippedQuantityPacks": num("ShippedQuantityPacks").astype(int).values,
        "TransferInQuantityPacks": num("TransferInQuantityPacks").astype(int).values,
        "TransferOutQuantityPacks": num("TransferOutQuantityPacks").astype(int).values,
        "DamagedQuantityPacks": num("DamagedQuantityPacks").astype(int).values,
        "ExpiredQuantityPacks": num("ExpiredQuantityPacks").astype(int).values,
        "AdjustmentQuantityPacks": num("AdjustmentQuantityPacks").astype(int).values,
        "ClosingQuantityPacks": num("ClosingQuantityPacks").astype(int).values,
        "CycleCountVariancePacks": num("CycleCountVariancePacks").astype(int).values,
        "DockToStockHours": num("DockToStockHours").round(2).values,
        "OrderPickingAccuracyPct": num("OrderPickingAccuracyPct").round(2).values,
        "AllocatedBinCapacityPacks": num("AllocatedBinCapacityPacks").astype(int).values,
        "BatchID": batch_id,
    })
    wh.append("FactWarehouseInventory", out)
    return len(out), int(orphan.sum())


def _load_sales_fact(db, wh, s, sj, dsj, dim_med, dim_ph, batch_id):
    f = pd.DataFrame(index=s.index)
    f["SalesDateIso"] = _iso(s["SalesDate"])
    f["DeliveryDateIso"] = _iso(s["PharmacyDeliveryDate"]).fillna(f["SalesDateIso"])
    f["MedicineID"] = _s(s["MedicineID"])
    f["PharmacyID"] = _s(s["PharmacyID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "SalesDateIso")
    f["PharmacyKey"] = asof_lookup(f, dim_ph, "PharmacyID", "PharmacyKey", "SalesDateIso")
    f["SalesJunkKey"] = junk_lookup(sj, dsj, "SalesJunkKey")
    f["SalesTransactionID"] = _s(s["SalesTransactionID"])
    existing = set(wh.query("SELECT SalesTransactionID FROM FactPharmacySales")["SalesTransactionID"])
    f = f[~f["SalesTransactionID"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["PharmacyKey"].isna() | f["SalesJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_ai_pharmacy_sales", f.loc[orphan, "SalesTransactionID"])
    f = f[~orphan]
    s = s.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(SalesKey),0) AS m FROM FactPharmacySales")["m"][0]) + 1
    num = lambda c: pd.to_numeric(s[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "SalesKey": range(start, start + len(f)),
        "SalesDateKey": _datekey(f["SalesDateIso"]).values,
        "DeliveryDateKey": _datekey(f["DeliveryDateIso"]).values,
        "MedicineKey": f["MedicineKey"].astype(int).values,
        "PharmacyKey": f["PharmacyKey"].astype(int).values,
        "SalesJunkKey": f["SalesJunkKey"].astype(int).values,
        "SalesTransactionID": f["SalesTransactionID"].values,
        "PharmacyOrderID": _s(s["PharmacyOrderID"]).values,
        "PharmacyDeliveryID": _s(s["PharmacyDeliveryID"]).values,
        "PrescriptionID": _s(s["PrescriptionID"]).fillna("N/A").values,
        "WarehouseLotID": _s(s["WarehouseLotID"]).values,
        "ProductionBatchID": _s(s["ProductionBatchID"]).values,
        "QuantitySoldPacks": num("QuantitySoldPacks").astype(int).values,
        "NetSalesAmount": num("NetSalesAmountUSD").round(2).values,
        "DiscountAmount": num("DiscountAmountUSD").round(2).values,
        "CostOfGoodsSold": num("CostOfGoodsSoldUSD").round(2).values,
        "ReturnedQuantityPacks": num("ReturnedQuantityPacks").astype(int).values,
        "BatchID": batch_id,
    })
    wh.append("FactPharmacySales", out)
    return len(out), int(orphan.sum())


def _load_demand_fact(db, wh, h, hj, dhj, dim_med, dim_ho, batch_id):
    f = pd.DataFrame(index=h.index)
    first = pd.to_datetime(h["DemandMonth"], format="mixed", errors="coerce").dt.to_period("M").dt.to_timestamp()
    f["MonthIso"] = first.dt.strftime("%Y-%m-%d")
    f["MedicineID"] = _s(h["MedicineID"])
    f["HospitalID"] = _s(h["HospitalID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "MonthIso")
    f["HospitalKey"] = asof_lookup(f, dim_ho, "HospitalID", "HospitalKey", "MonthIso")
    f["DemandJunkKey"] = junk_lookup(hj, dhj, "DemandJunkKey")
    f["RecId"] = _s(h["HospitalDemandRecordID"])
    existing = set(wh.query("SELECT HospitalDemandRecordID FROM FactHospitalDemand")["HospitalDemandRecordID"])
    f = f[~f["RecId"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["HospitalKey"].isna() | f["DemandJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_ai_hospital_demand", f.loc[orphan, "RecId"])
    f = f[~orphan]
    h = h.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(DemandKey),0) AS m FROM FactHospitalDemand")["m"][0]) + 1
    num = lambda c: pd.to_numeric(h[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "DemandKey": range(start, start + len(f)),
        "MonthDateKey": _datekey(f["MonthIso"]).values,
        "HospitalKey": f["HospitalKey"].astype(int).values,
        "MedicineKey": f["MedicineKey"].astype(int).values,
        "DemandJunkKey": f["DemandJunkKey"].astype(int).values,
        "HospitalDemandRecordID": f["RecId"].values,
        "ForecastDemandPacks": num("ForecastDemandPacks").astype(int).values,
        "RequestedQuantityPacks": num("RequestedQuantityPacks").astype(int).values,
        "ConsumedQuantityPacks": num("ConsumedQuantityPacks").astype(int).values,
        "UnfulfilledDemandPacks": num("UnfulfilledDemandPacks").astype(int).values,
        "ClosingStockPacks": num("ClosingStockPacks").astype(int).values,
        "StockoutDays": num("StockoutDays").astype(int).values,
        "ServiceLevelPct": num("ServiceLevelPct").round(2).values,
        "BatchID": batch_id,
    })
    wh.append("FactHospitalDemand", out)
    return len(out), int(orphan.sum())


def _load_iot_fact(db, wh, iot, tj, dtj, dim_dev, dim_wh, batch_id):
    ts = pd.to_datetime(iot["EventTimestampUTC"], format="mixed", errors="coerce")
    f = pd.DataFrame(index=iot.index)
    f["EventIso"] = ts.dt.strftime("%Y-%m-%d")
    f["EventHour"] = ts.dt.hour.astype(int)
    f["DeviceID"] = _s(iot["DeviceID"])
    f["WarehouseID"] = _s(iot["WarehouseID"])
    f["AssetType"] = _s(iot["AssetType"])
    f["ShipmentID"] = _s(iot["ShipmentID"]).fillna("")
    f["DeviceKey"] = asof_lookup(f, dim_dev, "DeviceID", "DeviceKey", "EventIso")
    f["WarehouseKey"] = asof_lookup(f.assign(WarehouseID=f["WarehouseID"].fillna("")), dim_wh, "WarehouseID", "WarehouseKey", "EventIso")
    f["TelemetryJunkKey"] = junk_lookup(tj, dtj, "TelemetryJunkKey")

    shp_map = wh.query("SELECT ShipmentID, MIN(VehicleKey) AS VehicleKey, MIN(MedicineKey) AS MedicineKey FROM FactManufacturerDelivery GROUP BY ShipmentID")
    shp_veh = dict(zip(shp_map["ShipmentID"].astype(str), shp_map["VehicleKey"])) if len(shp_map) else {}
    shp_med = dict(zip(shp_map["ShipmentID"].astype(str), shp_map["MedicineKey"])) if len(shp_map) else {}
    f["VehicleKey"] = pd.Series([shp_veh.get(s, pd.NA) if s else pd.NA for s in f["ShipmentID"]], index=f.index, dtype="Int64")
    f["MedicineKey"] = pd.Series([shp_med.get(s, pd.NA) if s else pd.NA for s in f["ShipmentID"]], index=f.index, dtype="Int64")

    f["SensorReadingID"] = _s(iot["SensorReadingID"])
    existing = set(wh.query("SELECT SensorReadingID FROM FactIoTTelemetry")["SensorReadingID"])
    f = f[~f["SensorReadingID"].isin(existing)]
    is_wh = f["AssetType"] == "WarehouseZone"
    is_shp = f["AssetType"] == "Shipment"
    orphan = f["DeviceKey"].isna() | f["TelemetryJunkKey"].isna() | (is_wh & f["WarehouseKey"].isna()) | (is_shp & f["VehicleKey"].isna())
    _record_orphans(db, batch_id, "stg_ai_iot_telemetry", f.loc[orphan, "SensorReadingID"])
    f = f[~orphan]
    iot = iot.loc[f.index]

    start = int(wh.query("SELECT COALESCE(MAX(TelemetryKey),0) AS m FROM FactIoTTelemetry")["m"][0]) + 1
    temp = pd.to_numeric(iot["TemperatureC"], errors="coerce").fillna(20.0)
    hum = pd.to_numeric(iot["RelativeHumidityPct"], errors="coerce").fillna(50.0)
    tmin = pd.to_numeric(iot["StorageMinTempC"], errors="coerce").fillna(15).astype(int)
    tmax = pd.to_numeric(iot["StorageMaxTempC"], errors="coerce").fillna(25).astype(int)
    hmax = pd.to_numeric(iot["MaxHumidityPct"], errors="coerce").fillna(65).astype(int)
    dev_c = np.where(temp > tmax, temp - tmax, np.where(temp < tmin, temp - tmin, 0.0))
    exc_flag = np.where((temp < tmin) | (temp > tmax) | (hum > hmax) | (_truthy(iot["ThresholdBreachFlag"])), "Y", "N")
    sscc = _s(iot["SSCC18"]).fillna("").str.replace(r"\.0$", "", regex=True)
    sscc = sscc.where(sscc == "", sscc.str.zfill(18))

    out = pd.DataFrame({
        "TelemetryKey": range(start, start + len(f)),
        "EventDateKey": _datekey(f["EventIso"]).values,
        "EventHour": f["EventHour"].values,
        "DeviceKey": f["DeviceKey"].astype(int).values,
        "WarehouseKey": f["WarehouseKey"].values,
        "VehicleKey": f["VehicleKey"].values,
        "MedicineKey": f["MedicineKey"].values,
        "TelemetryJunkKey": f["TelemetryJunkKey"].astype(int).values,
        "SensorReadingID": f["SensorReadingID"].values,
        "ShipmentID": f["ShipmentID"].values,
        "SSCC18": sscc.values,
        "StorageZoneID": _s(iot["StorageZoneID"]).fillna("").values,
        "EventTimestampUTC": _s(iot["EventTimestampUTC"]).values,
        "IngestionTimestampUTC": _s(iot["IngestionTimestampUTC"]).values,
        "EventSequenceNumber": pd.to_numeric(iot["EventSequenceNumber"], errors="coerce").fillna(0).astype("int64").values,
        "TemperatureC": temp.round(2).values,
        "RelativeHumidityPct": hum.round(2).values,
        "StorageMinTempC": tmin.values,
        "StorageMaxTempC": tmax.values,
        "MaxHumidityPct": hmax.values,
        "TempDeviationC": np.round(dev_c, 2),
        "ShockG": pd.to_numeric(iot["ShockG"], errors="coerce").fillna(0.0).round(3).values,
        "BatteryLevelPct": pd.to_numeric(iot["BatteryLevelPct"], errors="coerce").fillna(95.0).round(2).values,
        "SignalStrengthDbm": pd.to_numeric(iot["SignalStrengthDbm"], errors="coerce").fillna(-70).astype(int).values,
        "DataLatencySeconds": pd.to_numeric(iot["DataLatencySeconds"], errors="coerce").fillna(30).astype(int).values,
        "ExcursionFlag": exc_flag,
        "BatchID": batch_id,
    })
    wh.append("FactIoTTelemetry", out)
    return len(out), int(orphan.sum())
