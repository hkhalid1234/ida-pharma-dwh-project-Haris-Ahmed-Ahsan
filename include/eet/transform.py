"""Transformation & dimensional modeling layer for Phase 3 (EET: End-to-End Traceability & Cold Chain).

Implements the Kimball Fact Constellation in DuckDB:
  * Conformed dimensions: DimDate (2023-2029), DimLocation, DimMedicine (SCD Type 1+2),
    DimPlant (SCD Type 1+2), DimWarehouse (SCD Type 1+2)
  * Phase-3 specific dimensions: DimVehicle (carrier + transport mode), DimDevice (891+ IoT loggers, SCD 1+2)
  * Junk dimensions: DimTelemetryJunk, DimDeliveryJunk, DimTraceabilityJunk
  * Facts: FactIoTTelemetry (sensor reading grain), FactColdChainDelivery (shipment-line grain),
    FactLotTraceability (daily lot snapshot grain with InboundShipmentID & ProductionBatchID lineage)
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
MODE_CODES = {"Road": "RD", "Air": "AIR", "Refrigerated road": "REF"}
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
    for i in existing_ids:
        a = cur.loc[i, type2].astype(str).fillna("") if type2 else []
        b = inc.loc[i, type2].astype(str).fillna("") if type2 else []
        if type2 and list(a) != list(b):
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
    left = fact[[nk, date_col]].copy()
    left["_i"] = range(len(left))
    cand = left.merge(dim[[nk, key, "EffectiveFromDate", "EffectiveToDate"]], on=nk, how="inner")
    valid = cand[(cand[date_col] >= cand["EffectiveFromDate"]) & (cand[date_col] <= cand["EffectiveToDate"])]
    res = pd.Series(pd.NA, index=range(len(left)), dtype="Int64")
    res.loc[valid["_i"].values] = valid[key].values
    missing = cand[~cand["_i"].isin(valid["_i"])]
    if len(missing):
        first = missing.sort_values("EffectiveFromDate").drop_duplicates("_i", keep="first")
        res.loc[first["_i"].values] = first[key].values
    res.index = fact.index
    return res


def medicine_incoming(master: pd.DataFrame) -> pd.DataFrame:
    m = master.copy()
    form = _s(m["DosageForm"]).str.lower().map(DOSE_CODES).fillna(_s(m["DosageForm"]).str.upper().str[:3])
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
        "PackSize": pd.to_numeric(m["PackSize"], errors="coerce").astype("Int64"),
        "PrescriptionClass": _s(m["PrescriptionClass"]).replace({"OTC": "Over the counter"}),
        "ControlledFlag": _truthy(m["ControlledMedicineFlag"]).map({True: "Controlled", False: "Not controlled"}),
        "ColdStorageFlag": _truthy(m["ColdChainFlag"]).map({True: "Keep cold", False: "Room temp"}),
        "StorageMinTempC": pd.to_numeric(m["StorageMinTempC"], errors="coerce").fillna(15).astype("Int64"),
        "StorageMaxTempC": pd.to_numeric(m["StorageMaxTempC"], errors="coerce").fillna(25).astype("Int64"),
        "MaxHumidityPct": pd.to_numeric(m["MaxHumidityPct"], errors="coerce").fillna(65).astype("Int64"),
        "ShelfLifeMonths": pd.to_numeric(m["ShelfLifeMonths"], errors="coerce").fillna(24).astype("Int64"),
        "MinimumRemainingShelfLifeDays": pd.to_numeric(m["MinimumRemainingShelfLifeDays"], errors="coerce").fillna(180).astype("Int64"),
        "SafetyStockDays": pd.to_numeric(m["SafetyStockDays"], errors="coerce").fillna(30).astype("Int64"),
        "UnitManufacturingCostUSD": pd.to_numeric(m["UnitManufacturingCostUSD"], errors="coerce").fillna(1.0).round(2),
        "ProductStatus": _s(m["ProductStatus"]),
    })
    out["_eff"] = _iso(m["EffectiveFromDate"]) if "EffectiveFromDate" in m else config.DATE_DIM_START
    return out


MED_T1 = ["InternalSKU", "GTIN14", "MedName", "BrandName", "ICD10Category", "DoseFormStrength",
          "Route", "ColdStorageFlag", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
          "ShelfLifeMonths", "UnitManufacturingCostUSD"]
MED_T2 = ["DiseaseCategory", "TherapeuticClass", "PackSize", "PrescriptionClass",
          "ControlledFlag", "MinimumRemainingShelfLifeDays", "SafetyStockDays", "ProductStatus"]


def upsert_locations(dim: pd.DataFrame, pairs: pd.DataFrame) -> pd.DataFrame:
    p = pairs.dropna().drop_duplicates()
    p = pd.DataFrame({"City": _s(p["City"]).str.title(), "StateCode": _s(p["StateCode"]).str.upper()}).drop_duplicates()
    known = set(zip(dim["City"], dim["StateCode"]))
    p = p[[t not in known for t in zip(p["City"], p["StateCode"])]].reset_index(drop=True)
    if p.empty:
        return dim
    k0 = _next_key(dim, "LocationKey")
    p["LocationKey"] = range(k0, k0 + len(p))
    p["StateName"] = p["StateCode"].map(lambda c: STATE_INFO.get(c, ("Unknown", "Unknown"))[0])
    p["Region"] = p["StateCode"].map(lambda c: STATE_INFO.get(c, ("Unknown", "Unknown"))[1])
    p["Country"] = "United States"
    return pd.concat([dim, p[list(dim.columns)]], ignore_index=True)


def plant_incoming(deliv: pd.DataFrame) -> pd.DataFrame:
    region_map = {"PLT01": "Northeast", "PLT02": "Midwest", "PLT03": "South", "PLT04": "West"}
    if deliv.empty:
        return pd.DataFrame(columns=["PlantID", "PlantGLN", "PlantName", "PlantRegion"])
    p = deliv[["OriginPlantID", "OriginPlantGLN", "OriginPlantName"]].drop_duplicates("OriginPlantID", keep="last").copy()
    return pd.DataFrame({
        "PlantID": _s(p["OriginPlantID"]),
        "PlantGLN": _gln(p, "OriginPlantGLN"),
        "PlantName": _s(p["OriginPlantName"]),
        "PlantRegion": _s(p["OriginPlantID"]).map(lambda x: region_map.get(x, "Unknown")),
    }).reset_index(drop=True)


PL_T1 = ["PlantGLN", "PlantName"]
PL_T2 = ["PlantRegion"]


def warehouse_incoming(wh_df: pd.DataFrame, deliv: pd.DataFrame, loc: pd.DataFrame,
                       existing_wh: pd.DataFrame | None = None) -> pd.DataFrame:
    loc_lookup = {}
    if len(deliv):
        dl = deliv[["DestinationWarehouseID", "DestinationCity", "DestinationState"]].drop_duplicates(
            "DestinationWarehouseID", keep="last"
        )
        for _, r in dl.iterrows():
            loc_lookup[str(r["DestinationWarehouseID"]).strip()] = (
                str(r["DestinationCity"]).strip().title(), str(r["DestinationState"]).strip().upper()
            )
    existing_loc = {}
    if existing_wh is not None and len(existing_wh):
        cur_w = existing_wh[existing_wh["IsCurrent"] == "Y"]
        existing_loc = dict(zip(cur_w["WarehouseID"].astype(str), cur_w["LocationKey"]))
    latest = wh_df.sort_values("SnapshotDate").drop_duplicates("WarehouseID", keep="last").copy()
    wids = _s(latest["WarehouseID"])
    cities = wids.map(lambda w: loc_lookup.get(w, (None, None))[0])
    states = wids.map(lambda w: loc_lookup.get(w, (None, None))[1])
    out = pd.DataFrame({
        "WarehouseID": wids,
        "WarehouseGLN": _gln(latest, "WarehouseGLN"),
        "WarehouseName": _s(latest["WarehouseName"]),
        "WarehouseTotalCapacityPacks": pd.to_numeric(latest["WarehouseTotalCapacityPacks"], errors="coerce").fillna(500000).astype("Int64"),
        "_city": cities,
        "_st": states,
    })
    out = out.merge(loc[["LocationKey", "City", "StateCode"]], left_on=["_city", "_st"], right_on=["City", "StateCode"], how="left")
    out["LocationKey"] = out["LocationKey"].fillna(out["WarehouseID"].map(existing_loc)).astype("Int64")
    return out.drop(columns=["_city", "_st", "City", "StateCode"])


WH_T1 = ["WarehouseGLN", "WarehouseName"]
WH_T2 = ["WarehouseTotalCapacityPacks", "LocationKey"]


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
    known = set(zip(dim["CarrierID"], dim["TransportMode"]))
    c = c[[t not in known for t in zip(c["CarrierID"], c["TransportMode"])]].reset_index(drop=True)
    if c.empty:
        return dim
    k0 = _next_key(dim, "VehicleKey")
    c.insert(0, "VehicleKey", range(k0, k0 + len(c)))
    return pd.concat([dim, c[list(dim.columns)]], ignore_index=True)


def device_incoming(iot: pd.DataFrame) -> pd.DataFrame:
    if iot.empty:
        return pd.DataFrame(columns=[
            "DeviceID", "DeviceType", "AssetType", "SourceStream", "WarehouseID",
            "StorageZoneID", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct",
            "Latitude", "Longitude",
        ])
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


DEV_T1 = ["DeviceType", "SourceStream", "Latitude", "Longitude"]
DEV_T2 = ["AssetType", "WarehouseID", "StorageZoneID", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"]


def telemetry_junk_frame(iot: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "TemperatureBreachFlag": _truthy(iot["TemperatureBreachFlag"]).map({True: "Temp breach", False: "Temp normal"}),
        "HumidityBreachFlag": _truthy(iot["HumidityBreachFlag"]).map({True: "Humidity breach", False: "Humidity normal"}),
        "ThresholdBreachFlag": _truthy(iot["ThresholdBreachFlag"]).map({True: "Breach", False: "Compliant"}),
        "DoorOpenFlag": _truthy(iot["DoorOpenFlag"]).map({True: "Door open", False: "Closed"}),
        "AlertSeverity": _s(iot["AlertSeverity"]).fillna("Normal"),
        "ReadingQuality": _s(iot["ReadingQuality"]).fillna("Valid"),
        "LateArrivalFlag": _truthy(iot["LateArrivalFlag"]).map({True: "Late", False: "On time"}),
    }, index=iot.index)


def delivery_junk_frame(d: pd.DataFrame) -> pd.DataFrame:
    exc = _s(d["DeliveryExceptionReason"]).fillna("None")
    exc = exc.where(~exc.str.lower().isin(["", "nan", "none"]), "No exception")
    return pd.DataFrame({
        "ShipmentStatus": _s(d["ShipmentStatus"]),
        "ColdChainRequiredFlag": _truthy(d["ColdChainRequiredFlag"]).map({True: "Cold chain", False: "Ambient"}),
        "OnTimeDeliveryFlag": _truthy(d["OnTimeDeliveryFlag"]).map({True: "On time", False: "Late"}),
        "InFullDeliveryFlag": _truthy(d["InFullDeliveryFlag"]).map({True: "In full", False: "Short"}),
        "OTIFFlag": _truthy(d["OTIFFlag"]).map({True: "OTIF", False: "Not OTIF"}),
        "TemperatureExcursionFlag": _truthy(d["TemperatureExcursionFlag"]).map({True: "Excursion", False: "Normal"}),
        "DeliveryExceptionReason": exc,
    }, index=d.index)


def traceability_junk_frame(w: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "StorageZoneID": _s(w["StorageZoneID"]),
        "StorageCondition": _s(w["StorageCondition"]),
        "InventoryStatus": _s(w["InventoryStatus"]),
        "StockoutFlag": _truthy(w["StockoutFlag"]).map({True: "Stockout", False: "In stock"}),
        "NearExpiryFlag": _truthy(w["NearExpiryFlag"]).map({True: "Near expiry", False: "Normal shelf life"}),
        "FEFOComplianceFlag": _truthy(w["FEFOComplianceFlag"]).map({True: "Compliant", False: "Non-compliant"}),
    }, index=w.index)


def upsert_junk(dim: pd.DataFrame, key: str, combos: pd.DataFrame) -> pd.DataFrame:
    cols = [c for c in dim.columns if c != key]
    combos = combos[cols].fillna("N/A").drop_duplicates()
    if dim.empty:
        new = combos
    else:
        new = combos.merge(dim[cols], on=cols, how="left", indicator=True)
        new = new[new["_merge"] == "left_only"][cols]
    if new.empty:
        return dim
    k0 = _next_key(dim, key)
    new = new.copy()
    new.insert(0, key, range(k0, k0 + len(new)))
    return pd.concat([dim, new], ignore_index=True)


def junk_lookup(frame: pd.DataFrame, dim: pd.DataFrame, key: str) -> pd.Series:
    cols = [c for c in dim.columns if c != key]
    f = frame[cols].fillna("N/A").copy()
    f["_i"] = range(len(f))
    m = f.merge(dim, on=cols, how="left").sort_values("_i")
    return pd.Series(m[key].values, index=frame.index, dtype="Int64")


def _read_dim(wh, table: str) -> pd.DataFrame:
    cols = list(wh.query(f"SELECT * FROM {table} LIMIT 0").columns)
    sel = ", ".join(f"CAST({c} AS VARCHAR) AS {c}" if c in ("EffectiveFromDate", "EffectiveToDate") else c for c in cols)
    df = wh.query(f"SELECT {sel} FROM {table}")
    for c in ("EffectiveFromDate", "EffectiveToDate"):
        if c in df.columns:
            df[c] = df[c].astype("object").where(df[c].notna(), None)
            df[c] = df[c].map(lambda v: None if v is None else str(v)[:10])
    return df


def _record_orphans(db, batch_id: str, table: str, keys: pd.Series):
    if len(keys):
        db.bulk_insert("stg_rejects", pd.DataFrame({
            "batch_id": batch_id, "source_table": table,
            "record_key": keys.astype(str).values, "rule": "orphan_dimension_key", "rejected_at": now(),
        }))


def run_transform(db, wh, batch_id: str) -> dict:
    wh.ensure_schema()
    done = wh.query("SELECT COUNT(*) AS n FROM EtlBatchLog WHERE BatchID = ?", [batch_id])
    if int(done["n"][0]) > 0:
        return {"batch": batch_id, "skipped": True}
    wh.drop_indexes()

    master = clean_batch(db, "stg_eet_master_data", batch_id)
    deliv = clean_batch(db, "stg_eet_delivery", batch_id)
    wh_df = clean_batch(db, "stg_eet_warehouse", batch_id)
    iot = clean_batch(db, "stg_iot_telemetry", batch_id)

    if not wh.table_exists_nonempty("DimDate"):
        wh.append("DimDate", build_dim_date())

    loc = wh.query("SELECT * FROM DimLocation")
    if len(deliv):
        pairs = deliv[["DestinationCity", "DestinationState"]].rename(
            columns={"DestinationCity": "City", "DestinationState": "StateCode"}
        )
        new_loc = upsert_locations(loc, pairs)
        if len(new_loc) != len(loc):
            wh.append("DimLocation", new_loc.iloc[len(loc):])
        loc = new_loc

    med_added = 0
    if len(master):
        inc = medicine_incoming(master)
        eff = inc.pop("_eff")
        dim = _read_dim(wh, "DimMedicine")
        first_load = dim.empty
        upd, med_added = apply_scd(dim, inc, "MedicineID", "MedicineKey", MED_T1, MED_T2,
                                   eff if first_load else eff.fillna(config.DATE_DIM_START))
        wh.replace("DimMedicine", upd)
    dim_med = _read_dim(wh, "DimMedicine")

    batch_start = config.DATE_DIM_START
    if len(wh_df) and batch_id != "INIT":
        batch_start = _iso(wh_df["SnapshotDate"]).min()
    elif len(deliv) and batch_id != "INIT":
        batch_start = _iso(deliv["ActualDeliveryDate"]).min()

    if len(deliv):
        dim_pl = _read_dim(wh, "DimPlant")
        p_inc = plant_incoming(deliv)
        if len(p_inc):
            upd_pl, _ = apply_scd(dim_pl, p_inc, "PlantID", "PlantKey", PL_T1, PL_T2, batch_start)
            wh.replace("DimPlant", upd_pl)
    dim_plant = _read_dim(wh, "DimPlant")

    if len(wh_df):
        dim_w = _read_dim(wh, "DimWarehouse")
        w_inc = warehouse_incoming(wh_df, deliv, loc, dim_w)
        upd_w, _ = apply_scd(dim_w, w_inc, "WarehouseID", "WarehouseKey", WH_T1, WH_T2, batch_start)
        wh.replace("DimWarehouse", upd_w)
    dim_wh = _read_dim(wh, "DimWarehouse")

    dim_veh = wh.query("SELECT * FROM DimVehicle")
    if len(deliv):
        new_veh = upsert_vehicles(dim_veh, deliv)
        if len(new_veh) != len(dim_veh):
            wh.append("DimVehicle", new_veh.iloc[len(dim_veh):])
        dim_veh = new_veh

    dev_added = 0
    if len(iot):
        dim_dev = _read_dim(wh, "DimDevice")
        d_inc = device_incoming(iot)
        dev_eff = _iso(iot["EventTimestampUTC"]).min() if batch_id != "INIT" else config.DATE_DIM_START
        upd_dev, dev_added = apply_scd(dim_dev, d_inc, "DeviceID", "DeviceKey", DEV_T1, DEV_T2, dev_eff)
        wh.replace("DimDevice", upd_dev)
    dim_dev = _read_dim(wh, "DimDevice")

    loaded_d = orphan_d = loaded_w = orphan_w = loaded_i = orphan_i = 0
    if len(deliv):
        dj = delivery_junk_frame(deliv)
        ddj = wh.query("SELECT * FROM DimDeliveryJunk")
        new_dj = upsert_junk(ddj, "DeliveryJunkKey", dj)
        if len(new_dj) != len(ddj):
            wh.append("DimDeliveryJunk", new_dj.iloc[len(ddj):])
        ddj = wh.query("SELECT * FROM DimDeliveryJunk")
        loaded_d, orphan_d = _load_delivery_fact(db, wh, deliv, dj, ddj, dim_med, dim_plant, dim_wh, dim_veh, batch_id)

    if len(wh_df):
        wj = traceability_junk_frame(wh_df)
        dwj = wh.query("SELECT * FROM DimTraceabilityJunk")
        new_wj = upsert_junk(dwj, "TraceabilityJunkKey", wj)
        if len(new_wj) != len(dwj):
            wh.append("DimTraceabilityJunk", new_wj.iloc[len(dwj):])
        dwj = wh.query("SELECT * FROM DimTraceabilityJunk")
        loaded_w, orphan_w = _load_warehouse_fact(db, wh, wh_df, wj, dwj, dim_med, dim_wh, batch_id)

    if len(iot):
        tj = telemetry_junk_frame(iot)
        dtj = wh.query("SELECT * FROM DimTelemetryJunk")
        new_tj = upsert_junk(dtj, "TelemetryJunkKey", tj)
        if len(new_tj) != len(dtj):
            wh.append("DimTelemetryJunk", new_tj.iloc[len(dtj):])
        dtj = wh.query("SELECT * FROM DimTelemetryJunk")
        loaded_i, orphan_i = _load_iot_fact(db, wh, iot, tj, dtj, dim_dev, dim_wh, batch_id)

    wh.execute(
        "INSERT INTO EtlBatchLog VALUES (?,?,?,?,?,?,?,?,?,?)",
        [batch_id, now(), loaded_d, loaded_w, loaded_i, med_added, dev_added, orphan_d, orphan_w, orphan_i],
    )
    return {
        "batch": batch_id,
        "delivery_loaded": loaded_d,
        "warehouse_loaded": loaded_w,
        "iot_loaded": loaded_i,
        "medicine_versions_added": med_added,
        "device_versions_added": dev_added,
        "delivery_orphans": orphan_d,
        "warehouse_orphans": orphan_w,
        "iot_orphans": orphan_i,
    }


def _load_delivery_fact(db, wh, deliv, dj, ddj, dim_med, dim_plant, dim_wh, dim_veh, batch_id):
    f = pd.DataFrame(index=deliv.index)
    f["DispIso"] = _iso(deliv["DispatchDate"])
    f["PromIso"] = _iso(deliv["PromisedDeliveryDate"]).fillna(f["DispIso"])
    f["ActIso"] = _iso(deliv["ActualDeliveryDate"]).fillna(f["PromIso"])
    f["MedicineID"] = _s(deliv["MedicineID"])
    f["PlantID"] = _s(deliv["OriginPlantID"])
    f["WarehouseID"] = _s(deliv["DestinationWarehouseID"])
    f["CarrierID"] = _s(deliv["CarrierID"])
    f["TransportMode"] = _s(deliv["TransportMode"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "ActIso")
    f["PlantKey"] = asof_lookup(f, dim_plant, "PlantID", "PlantKey", "ActIso")
    f["WarehouseKey"] = asof_lookup(f, dim_wh, "WarehouseID", "WarehouseKey", "ActIso")

    vm = f[["CarrierID", "TransportMode"]].copy()
    vm["_i"] = range(len(vm))
    cm = vm.merge(dim_veh[["CarrierID", "TransportMode", "VehicleKey"]], on=["CarrierID", "TransportMode"], how="left").sort_values("_i")
    f["VehicleKey"] = pd.Series(cm["VehicleKey"].values, index=f.index, dtype="Int64")
    f["DeliveryJunkKey"] = junk_lookup(dj, ddj, "DeliveryJunkKey")

    f["ShipmentID"] = _s(deliv["ShipmentID"])
    f["ShipmentLineNumber"] = pd.to_numeric(deliv["ShipmentLineNumber"], errors="coerce").fillna(1).astype(int)
    f["_pk"] = f["ShipmentID"] + "|" + f["ShipmentLineNumber"].astype(str)
    ex_df = wh.query("SELECT ShipmentID, ShipmentLineNumber FROM FactColdChainDelivery")
    existing = set(ex_df["ShipmentID"].astype(str) + "|" + ex_df["ShipmentLineNumber"].astype(str)) if len(ex_df) else set()
    f = f[~f["_pk"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["PlantKey"].isna() | f["WarehouseKey"].isna() | f["VehicleKey"].isna() | f["DeliveryJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_eet_delivery", f.loc[orphan, "_pk"])
    f = f[~orphan]
    deliv = deliv.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(DeliveryKey),0) AS m FROM FactColdChainDelivery")["m"][0]) + 1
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
    wh.append("FactColdChainDelivery", out)
    return len(out), int(orphan.sum())


def _load_warehouse_fact(db, wh, w, wj, dwj, dim_med, dim_wh, batch_id):
    f = pd.DataFrame(index=w.index)
    f["SnapIso"] = _iso(w["SnapshotDate"])
    f["ExpIso"] = _iso(w["BatchExpiryDate"]).fillna(f["SnapIso"])
    f["MedicineID"] = _s(w["MedicineID"])
    f["WarehouseID"] = _s(w["WarehouseID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "SnapIso")
    f["WarehouseKey"] = asof_lookup(f, dim_wh, "WarehouseID", "WarehouseKey", "SnapIso")
    f["TraceabilityJunkKey"] = junk_lookup(wj, dwj, "TraceabilityJunkKey")
    f["InventorySnapshotID"] = _s(w["InventorySnapshotID"])

    existing = set(wh.query("SELECT InventorySnapshotID FROM FactLotTraceability")["InventorySnapshotID"])
    f = f[~f["InventorySnapshotID"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["WarehouseKey"].isna() | f["TraceabilityJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_eet_warehouse", f.loc[orphan, "InventorySnapshotID"])
    f = f[~orphan]
    w = w.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(TraceabilityKey),0) AS m FROM FactLotTraceability")["m"][0]) + 1
    num = lambda c: pd.to_numeric(w[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "TraceabilityKey": range(start, start + len(f)),
        "SnapshotDateKey": _datekey(f["SnapIso"]).values,
        "BatchExpiryDateKey": _datekey(f["ExpIso"]).values,
        "MedicineKey": f["MedicineKey"].astype(int).values,
        "WarehouseKey": f["WarehouseKey"].astype(int).values,
        "TraceabilityJunkKey": f["TraceabilityJunkKey"].astype(int).values,
        "InventorySnapshotID": f["InventorySnapshotID"].values,
        "WarehouseLotID": _s(w["WarehouseLotID"]).values,
        "InboundShipmentID": _s(w["InboundShipmentID"]).values,
        "InboundShipmentLineNumber": num("InboundShipmentLineNumber").astype(int).values,
        "ProductionBatchID": _s(w["ProductionBatchID"]).values,
        "DaysToExpiry": num("DaysToExpiry").astype(int).values,
        "OpeningQuantityPacks": num("OpeningQuantityPacks").astype(int).values,
        "ReceivedQuantityPacks": num("ReceivedQuantityPacks").astype(int).values,
        "AvailableQuantityPacks": num("AvailableQuantityPacks").astype(int).values,
        "QuarantineQuantityPacks": num("QuarantineQuantityPacks").astype(int).values,
        "PickedQuantityPacks": num("PickedQuantityPacks").astype(int).values,
        "ShippedQuantityPacks": num("ShippedQuantityPacks").astype(int).values,
        "DamagedQuantityPacks": num("DamagedQuantityPacks").astype(int).values,
        "ExpiredQuantityPacks": num("ExpiredQuantityPacks").astype(int).values,
        "ClosingQuantityPacks": num("ClosingQuantityPacks").astype(int).values,
        "BatchID": batch_id,
    })
    wh.append("FactLotTraceability", out)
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

    # Resolve VehicleKey & MedicineKey from FactColdChainDelivery for in-transit Shipment telemetry
    shp_map = wh.query("SELECT ShipmentID, MIN(VehicleKey) AS VehicleKey, MIN(MedicineKey) AS MedicineKey FROM FactColdChainDelivery GROUP BY ShipmentID")
    if len(shp_map):
        shp_veh = dict(zip(shp_map["ShipmentID"].astype(str), shp_map["VehicleKey"]))
        shp_med = dict(zip(shp_map["ShipmentID"].astype(str), shp_map["MedicineKey"]))
    else:
        shp_veh, shp_med = {}, {}
    f["VehicleKey"] = pd.Series([shp_veh.get(s, pd.NA) if s else pd.NA for s in f["ShipmentID"]], index=f.index, dtype="Int64")
    f["MedicineKey"] = pd.Series([shp_med.get(s, pd.NA) if s else pd.NA for s in f["ShipmentID"]], index=f.index, dtype="Int64")

    f["SensorReadingID"] = _s(iot["SensorReadingID"])
    existing = set(wh.query("SELECT SensorReadingID FROM FactIoTTelemetry")["SensorReadingID"])
    f = f[~f["SensorReadingID"].isin(existing)]

    is_wh = f["AssetType"] == "WarehouseZone"
    is_shp = f["AssetType"] == "Shipment"
    orphan = (
        f["DeviceKey"].isna()
        | f["TelemetryJunkKey"].isna()
        | (is_wh & f["WarehouseKey"].isna())
        | (is_shp & f["VehicleKey"].isna())
    )
    _record_orphans(db, batch_id, "stg_iot_telemetry", f.loc[orphan, "SensorReadingID"])
    f = f[~orphan]
    iot = iot.loc[f.index]

    start = int(wh.query("SELECT COALESCE(MAX(TelemetryKey),0) AS m FROM FactIoTTelemetry")["m"][0]) + 1
    temp = pd.to_numeric(iot["TemperatureC"], errors="coerce").fillna(20.0)
    hum = pd.to_numeric(iot["RelativeHumidityPct"], errors="coerce").fillna(50.0)
    tmin = pd.to_numeric(iot["StorageMinTempC"], errors="coerce").fillna(15).astype(int)
    tmax = pd.to_numeric(iot["StorageMaxTempC"], errors="coerce").fillna(25).astype(int)
    hmax = pd.to_numeric(iot["MaxHumidityPct"], errors="coerce").fillna(65).astype(int)
    # Dynamic range validation: deviation outside medicine/zone allowed thermal limits
    dev_c = np.where(temp > tmax, temp - tmax, np.where(temp < tmin, temp - tmin, 0.0))
    exc_flag = np.where(
        (temp < tmin) | (temp > tmax) | (hum > hmax) | (_truthy(iot["ThresholdBreachFlag"])),
        "Y", "N",
    )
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
