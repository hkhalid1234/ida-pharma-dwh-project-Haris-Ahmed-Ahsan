"""Transformation & dimensional modeling layer for Phase 2 (IER: Manufacturing, Delivery & Warehouse Inventory).

Implements the Kimball Fact Constellation design:
  * DimDate (generated 2023-2029 to cover batch expiry dates, role-playing across order/delivery/snapshot/expiry)
  * DimLocation (outrigger shared by regional warehouses)
  * DimMedicine, DimPlant, DimWarehouse (SCD Type 1 + Type 2 history tracking)
  * DimCarrier (logistics carrier & transport mode)
  * DimMfgJunk, DimDeliveryJunk, DimWarehouseJunk (junk dimensions for flags & statuses)
  * FactManufacturing (batch grain), FactManufacturerDelivery (shipment-line grain),
    FactWarehouseInventory (periodic daily lot snapshot grain, semi-additive ClosingQuantityPacks)
"""
import pandas as pd

from . import config
from .ingestion import now
from .validation import clean_batch

OPEN_END = "9999-12-31"
NEVER = "N/A"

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


# ----------------------------------------------------------------- dimension builders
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
        "ShelfLifeMonths": pd.to_numeric(m["ShelfLifeMonths"], errors="coerce").fillna(24).astype("Int64"),
        "MinimumRemainingShelfLifeDays": pd.to_numeric(m["MinimumRemainingShelfLifeDays"], errors="coerce").fillna(180).astype("Int64"),
        "SafetyStockDays": pd.to_numeric(m["SafetyStockDays"], errors="coerce").fillna(30).astype("Int64"),
        "UnitManufacturingCostUSD": pd.to_numeric(m["UnitManufacturingCostUSD"], errors="coerce").fillna(1.0).round(2),
        "ProductStatus": _s(m["ProductStatus"]),
    })
    out["_eff"] = _iso(m["EffectiveFromDate"]) if "EffectiveFromDate" in m else config.DATE_DIM_START
    return out


MED_T1 = ["InternalSKU", "GTIN14", "MedName", "BrandName", "ICD10Category", "DoseFormStrength",
          "Route", "ColdStorageFlag", "ShelfLifeMonths", "UnitManufacturingCostUSD"]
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


def plant_incoming(deliv: pd.DataFrame, mfg: pd.DataFrame) -> pd.DataFrame:
    region_map = {"PLT01": "Northeast", "PLT02": "Midwest", "PLT03": "South", "PLT04": "West"}
    default_names = {
        "PLT01": "Clarity Pharma Northeast Plant",
        "PLT02": "Clarity Pharma Central Plant",
        "PLT03": "Clarity Pharma South Plant",
        "PLT04": "Clarity Pharma West Plant",
    }
    if len(deliv):
        p = deliv[["OriginPlantID", "OriginPlantGLN", "OriginPlantName"]].drop_duplicates("OriginPlantID", keep="last").copy()
        out = pd.DataFrame({
            "PlantID": _s(p["OriginPlantID"]),
            "PlantGLN": _gln(p, "OriginPlantGLN"),
            "PlantName": _s(p["OriginPlantName"]),
            "PlantRegion": _s(p["OriginPlantID"]).map(lambda x: region_map.get(x, "Unknown")),
        })
    elif len(mfg):
        pids = _s(mfg["PlantID"]).drop_duplicates()
        out = pd.DataFrame({
            "PlantID": pids,
            "PlantGLN": None,
            "PlantName": pids.map(lambda x: default_names.get(x, f"Plant {x}")),
            "PlantRegion": pids.map(lambda x: region_map.get(x, "Unknown")),
        })
    else:
        return pd.DataFrame(columns=["PlantID", "PlantGLN", "PlantName", "PlantRegion"])
    return out.reset_index(drop=True)


PL_T1 = ["PlantGLN", "PlantName"]
PL_T2 = ["PlantRegion"]


def warehouse_incoming(wh_df: pd.DataFrame, deliv: pd.DataFrame, loc: pd.DataFrame) -> pd.DataFrame:
    loc_lookup = {}
    if len(deliv):
        dl = deliv[["DestinationWarehouseID", "DestinationWarehouseGLN", "DestinationWarehouseName",
                    "DestinationCity", "DestinationState"]].drop_duplicates("DestinationWarehouseID", keep="last")
        for _, r in dl.iterrows():
            loc_lookup[str(r["DestinationWarehouseID"]).strip()] = (
                str(r["DestinationCity"]).strip().title(), str(r["DestinationState"]).strip().upper()
            )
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
    return out.drop(columns=["_city", "_st", "City", "StateCode"])


WH_T1 = ["WarehouseGLN", "WarehouseName"]
WH_T2 = ["WarehouseTotalCapacityPacks", "LocationKey"]


def upsert_carriers(dim: pd.DataFrame, deliv: pd.DataFrame) -> pd.DataFrame:
    if deliv.empty:
        return dim
    c = deliv[["CarrierID", "CarrierName", "TransportMode"]].drop_duplicates(["CarrierID", "TransportMode"]).copy()
    c["CarrierID"] = _s(c["CarrierID"])
    c["CarrierName"] = _s(c["CarrierName"])
    c["TransportMode"] = _s(c["TransportMode"])
    c["ColdChainCapableFlag"] = c["TransportMode"].map(
        lambda m: "Cold capable" if ("refrigerated" in str(m).lower() or "air" in str(m).lower()) else "Ambient only"
    )
    known = set(zip(dim["CarrierID"], dim["TransportMode"]))
    c = c[[t not in known for t in zip(c["CarrierID"], c["TransportMode"])]].reset_index(drop=True)
    if c.empty:
        return dim
    k0 = _next_key(dim, "CarrierKey")
    c.insert(0, "CarrierKey", range(k0, k0 + len(c)))
    return pd.concat([dim, c[list(dim.columns)]], ignore_index=True)


def mfg_junk_frame(m: pd.DataFrame) -> pd.DataFrame:
    delay = _s(m["DelayReason"]).fillna("None")
    delay = delay.where(~delay.str.lower().isin(["", "nan", "none"]), "No delay")
    dev_cat = _s(m["DeviationCategory"]).fillna("None")
    dev_cat = dev_cat.where(~dev_cat.str.lower().isin(["", "nan", "none"]), "No deviation")
    return pd.DataFrame({
        "DemandSignalSource": _s(m["DemandSignalSource"]),
        "PlanningRunType": _s(m["PlanningRunType"]),
        "ManufacturingPriority": _s(m["ManufacturingPriority"]),
        "BatchStatus": _s(m["BatchStatus"]),
        "QualityTestStatus": _s(m["QualityTestStatus"]),
        "DelayReason": delay,
        "DeviationFlag": _truthy(m["DeviationFlag"]).map({True: "Deviation", False: "No deviation"}),
        "DeviationCategory": dev_cat,
    }, index=m.index)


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


def warehouse_junk_frame(w: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "StorageZoneID": _s(w["StorageZoneID"]),
        "StorageCondition": _s(w["StorageCondition"]),
        "InventoryStatus": _s(w["InventoryStatus"]),
        "StockoutFlag": _truthy(w["StockoutFlag"]).map({True: "Stockout", False: "In stock"}),
        "NearExpiryFlag": _truthy(w["NearExpiryFlag"]).map({True: "Near expiry", False: "Normal shelf life"}),
        "FEFOComplianceFlag": _truthy(w["FEFOComplianceFlag"]).map({True: "Compliant", False: "Non-compliant"}),
        "CycleCountPerformedFlag": _truthy(w["CycleCountPerformedFlag"]).map({True: "Counted", False: "Not counted"}),
        "WarehouseActivityStatus": _s(w["WarehouseActivityStatus"]),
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

    master = clean_batch(db, "stg_ier_master_data", batch_id)
    mfg = clean_batch(db, "stg_manufacturing", batch_id)
    deliv = clean_batch(db, "stg_manufacturer_delivery", batch_id)
    wh_df = clean_batch(db, "stg_warehouse_inventory", batch_id)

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
    elif len(mfg) and batch_id != "INIT":
        batch_start = _iso(mfg["OrderDate"]).min()

    if len(mfg) or len(deliv):
        dim_pl = _read_dim(wh, "DimPlant")
        p_inc = plant_incoming(deliv, mfg)
        if len(p_inc):
            upd_pl, _ = apply_scd(dim_pl, p_inc, "PlantID", "PlantKey", PL_T1, PL_T2, batch_start)
            wh.replace("DimPlant", upd_pl)
    dim_plant = _read_dim(wh, "DimPlant")

    if len(wh_df):
        dim_w = _read_dim(wh, "DimWarehouse")
        w_inc = warehouse_incoming(wh_df, deliv, loc)
        upd_w, _ = apply_scd(dim_w, w_inc, "WarehouseID", "WarehouseKey", WH_T1, WH_T2, batch_start)
        wh.replace("DimWarehouse", upd_w)
    dim_wh = _read_dim(wh, "DimWarehouse")

    dim_car = wh.query("SELECT * FROM DimCarrier")
    if len(deliv):
        new_car = upsert_carriers(dim_car, deliv)
        if len(new_car) != len(dim_car):
            wh.append("DimCarrier", new_car.iloc[len(dim_car):])
        dim_car = new_car

    loaded_m = orphan_m = loaded_d = orphan_d = loaded_w = orphan_w = 0
    if len(mfg):
        mj = mfg_junk_frame(mfg)
        dmj = wh.query("SELECT * FROM DimMfgJunk")
        new_mj = upsert_junk(dmj, "MfgJunkKey", mj)
        if len(new_mj) != len(dmj):
            wh.append("DimMfgJunk", new_mj.iloc[len(dmj):])
        dmj = wh.query("SELECT * FROM DimMfgJunk")
        loaded_m, orphan_m = _load_mfg_fact(db, wh, mfg, mj, dmj, dim_med, dim_plant, batch_id)

    if len(deliv):
        dj = delivery_junk_frame(deliv)
        ddj = wh.query("SELECT * FROM DimDeliveryJunk")
        new_dj = upsert_junk(ddj, "DeliveryJunkKey", dj)
        if len(new_dj) != len(ddj):
            wh.append("DimDeliveryJunk", new_dj.iloc[len(ddj):])
        ddj = wh.query("SELECT * FROM DimDeliveryJunk")
        loaded_d, orphan_d = _load_delivery_fact(db, wh, deliv, dj, ddj, dim_med, dim_plant, dim_wh, dim_car, batch_id)

    if len(wh_df):
        wj = warehouse_junk_frame(wh_df)
        dwj = wh.query("SELECT * FROM DimWarehouseJunk")
        new_wj = upsert_junk(dwj, "WarehouseJunkKey", wj)
        if len(new_wj) != len(dwj):
            wh.append("DimWarehouseJunk", new_wj.iloc[len(dwj):])
        dwj = wh.query("SELECT * FROM DimWarehouseJunk")
        loaded_w, orphan_w = _load_warehouse_fact(db, wh, wh_df, wj, dwj, dim_med, dim_wh, batch_id)

    wh.execute("INSERT INTO EtlBatchLog VALUES (?,?,?,?,?,?,?,?,?)",
               [batch_id, now(), loaded_m, loaded_d, loaded_w, med_added, orphan_m, orphan_d, orphan_w])
    return {
        "batch": batch_id,
        "mfg_loaded": loaded_m,
        "delivery_loaded": loaded_d,
        "warehouse_loaded": loaded_w,
        "medicine_versions_added": med_added,
        "mfg_orphans": orphan_m,
        "delivery_orphans": orphan_d,
        "warehouse_orphans": orphan_w,
    }


def _load_mfg_fact(db, wh, mfg, mj, dmj, dim_med, dim_plant, batch_id):
    f = pd.DataFrame(index=mfg.index)
    f["OrderIso"] = _iso(mfg["OrderDate"])
    f["CompIso"] = _iso(mfg["ActualCompletionDate"]).fillna(f["OrderIso"])
    f["RelIso"] = _iso(mfg["BatchReleaseDate"]).fillna(f["CompIso"])
    f["ExpIso"] = _iso(mfg["ExpiryDate"]).fillna(f["RelIso"])
    f["MedicineID"] = _s(mfg["MedicineID"])
    f["PlantID"] = _s(mfg["PlantID"])
    f["MedicineKey"] = asof_lookup(f, dim_med, "MedicineID", "MedicineKey", "OrderIso")
    f["PlantKey"] = asof_lookup(f, dim_plant, "PlantID", "PlantKey", "OrderIso")
    f["MfgJunkKey"] = junk_lookup(mj, dmj, "MfgJunkKey")
    f["ManufacturingOrderID"] = _s(mfg["ManufacturingOrderID"])

    existing = set(wh.query("SELECT ManufacturingOrderID FROM FactManufacturing")["ManufacturingOrderID"])
    f = f[~f["ManufacturingOrderID"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["PlantKey"].isna() | f["MfgJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_manufacturing", f.loc[orphan, "ManufacturingOrderID"])
    f = f[~orphan]
    mfg = mfg.loc[f.index]
    start = int(wh.query("SELECT COALESCE(MAX(MfgKey),0) AS m FROM FactManufacturing")["m"][0]) + 1
    num = lambda c: pd.to_numeric(mfg[c], errors="coerce").fillna(0)
    out = pd.DataFrame({
        "MfgKey": range(start, start + len(f)),
        "OrderDateKey": _datekey(f["OrderIso"]).values,
        "ActualCompletionDateKey": _datekey(f["CompIso"]).values,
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


def _load_delivery_fact(db, wh, deliv, dj, ddj, dim_med, dim_plant, dim_wh, dim_car, batch_id):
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

    car_map = f[["CarrierID", "TransportMode"]].copy()
    car_map["_i"] = range(len(car_map))
    cm = car_map.merge(dim_car[["CarrierID", "TransportMode", "CarrierKey"]], on=["CarrierID", "TransportMode"], how="left").sort_values("_i")
    f["CarrierKey"] = pd.Series(cm["CarrierKey"].values, index=f.index, dtype="Int64")
    f["DeliveryJunkKey"] = junk_lookup(dj, ddj, "DeliveryJunkKey")

    f["ShipmentID"] = _s(deliv["ShipmentID"])
    f["ShipmentLineNumber"] = pd.to_numeric(deliv["ShipmentLineNumber"], errors="coerce").fillna(1).astype(int)
    f["_pk"] = f["ShipmentID"] + "|" + f["ShipmentLineNumber"].astype(str)
    ex_df = wh.query("SELECT ShipmentID, ShipmentLineNumber FROM FactManufacturerDelivery")
    existing = set(ex_df["ShipmentID"].astype(str) + "|" + ex_df["ShipmentLineNumber"].astype(str)) if len(ex_df) else set()
    f = f[~f["_pk"].isin(existing)]
    orphan = f["MedicineKey"].isna() | f["PlantKey"].isna() | f["WarehouseKey"].isna() | f["CarrierKey"].isna() | f["DeliveryJunkKey"].isna()
    _record_orphans(db, batch_id, "stg_manufacturer_delivery", f.loc[orphan, "_pk"])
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
        "CarrierKey": f["CarrierKey"].astype(int).values,
        "DeliveryJunkKey": f["DeliveryJunkKey"].astype(int).values,
        "ShipmentID": f["ShipmentID"].values,
        "ShipmentLineNumber": f["ShipmentLineNumber"].values,
        "SSCC18": _s(deliv["SSCC18"]).values,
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
    _record_orphans(db, batch_id, "stg_warehouse_inventory", f.loc[orphan, "InventorySnapshotID"])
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
        "DockToStockHours": pd.to_numeric(w["DockToStockHours"], errors="coerce").round(2).values,
        "OrderPickingAccuracyPct": pd.to_numeric(w["OrderPickingAccuracyPct"], errors="coerce").round(2).values,
        "AllocatedBinCapacityPacks": num("AllocatedBinCapacityPacks").astype(int).values,
        "BatchID": batch_id,
    })
    wh.append("FactWarehouseInventory", out)
    return len(out), int(orphan.sum())
