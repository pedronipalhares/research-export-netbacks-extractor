"""Lineage-backed research indicators built only from canonical local inputs."""
from __future__ import annotations

import hashlib
import json
import os
import tempfile
import unicodedata
import math
import re
import shutil
from datetime import datetime
from zoneinfo import ZoneInfo
from itertools import product
from pathlib import Path

import pandas as pd
import numpy as np

from .atomic_io import atomic_write
def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


FORMULA_VERSION = "1.0"
DEFAULT_RECIPES = Path(__file__).resolve().parent.parent / "config" / "indicator_recipes.json"


def _read(root: Path, name: str) -> tuple[pd.DataFrame, dict]:
    path = root / f"{name}.csv"
    if not path.is_file():
        raise FileNotFoundError(name)
    if not path.resolve().is_relative_to(root.resolve()):
        raise ValueError("ingredient input escapes generation")
    return pd.read_csv(path), {"dataset": name, "file": path.name, "sha256": digest(path)}


def _write_atomic(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, suffix=".csv") as handle:
        frame.to_csv(handle.name, index=False)
        temp = handle.name
    os.replace(temp, path)


def _json_atomic(value: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False, suffix=".json") as handle:
        json.dump(value, handle, indent=2, default=str)
        temp = handle.name
    os.replace(temp, path)


def _dates(frame: pd.DataFrame, column: str = "Date") -> pd.DataFrame:
    frame = frame.copy()
    frame[column] = pd.to_datetime(frame[column], errors="coerce")
    if frame[column].isna().any(): raise ValueError(f"invalid {column} values")
    cutoff = pd.Timestamp(datetime.now(ZoneInfo("America/Sao_Paulo")).date())
    if (frame[column] > cutoff).any():
        raise ValueError("future actual input observations")
    return frame


def _numeric(frame, column, *, minimum=None, nullable=True):
    values = pd.to_numeric(frame[column], errors="coerce")
    if (frame[column].notna() & values.isna()).any() or np.isinf(values.dropna()).any():
        raise ValueError(f"non-finite or invalid values in {column}")
    if not nullable and values.isna().any():
        raise ValueError(f"missing required values in {column}")
    if minimum is not None and (values < minimum).any():
        raise ValueError(f"values below minimum in {column}")
    frame[column] = values


def _publish_family(frame, lineage, output, sidecar):
    """Prepare both artifacts before replacing either; roll back on failure."""
    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix=".indicator-", dir=output.parent) as directory:
        directory = Path(directory)
        csv, metadata = directory / "new.csv", directory / "new.json"
        atomic_write(csv, lambda p: frame.to_csv(p, index=False))
        atomic_write(metadata, lambda p: p.write_text(json.dumps(lineage, indent=2, default=str, allow_nan=False)))
        backups = []
        for target in (output, sidecar):
            backup = directory / (target.name + ".previous")
            existed = target.exists()
            if existed:
                shutil.copy2(target, backup)
            backups.append((target, backup, existed))
        try:
            atomic_write(output, lambda p: shutil.copy2(csv, p))
            atomic_write(sidecar, lambda p: shutil.copy2(metadata, p))
        except BaseException:
            for target, backup, existed in backups:
                if existed:
                    atomic_write(target, lambda p, backup=backup: shutil.copy2(backup, p))
                else:
                    target.unlink(missing_ok=True)
            raise


def _lineage(family: str, generation_id: str, inputs: list[dict], recipe: dict) -> tuple[str, dict]:
    implementation = digest(Path(__file__))
    identity = hashlib.sha256(json.dumps([family, generation_id, inputs, recipe, FORMULA_VERSION, implementation], sort_keys=True).encode()).hexdigest()[:20]
    return identity, {"lineage_id": identity, "family": family, "generation_id": generation_id,
                      "formula_version": FORMULA_VERSION, "implementation_sha256": implementation, "inputs": inputs, "assumptions": recipe}


def _netback(root: Path, recipe: dict) -> tuple[pd.DataFrame, list[dict], dict]:
    exports, a = _read(root, "BR_EXPORTS_GRAINS"); fx, b = _read(root, "GLOBAL_CURNCY_BRL"); freight, c = _read(root, "BR_FREIGHT_PRICES")
    exports = _dates(exports); fx = _dates(fx, "DATE"); freight = _dates(freight)
    for frame, cols in ((exports, ["SG_UF_NCM", "PRODUCT", "KG_LIQUIDO", "VL_FOB"]), (fx, ["GLOBAL_CURNCY_BRL"]), (freight, ["Origin_State", "Destination_City", "Freight_Value_Per_Ton"])):
        missing = set(cols) - set(frame.columns)
        if missing: raise ValueError(f"missing columns {sorted(missing)}")
    exports["month"] = exports.Date.dt.to_period("M").dt.to_timestamp()
    for column in ["KG_LIQUIDO", "VL_FOB"]:
        _numeric(exports, column, minimum=0)
    _numeric(fx, "GLOBAL_CURNCY_BRL", minimum=0, nullable=False)
    if (fx.GLOBAL_CURNCY_BRL <= 0).any() or fx.DATE.duplicated().any():
        raise ValueError("invalid or duplicate FX observation")
    _numeric(freight, "Freight_Value_Per_Ton", minimum=0)
    # A value with unknown/zero mass cannot contribute to a weighted unit value.
    exports = exports[(exports.KG_LIQUIDO > 0) & exports.VL_FOB.notna()].copy()
    start_of_month = pd.Timestamp(datetime.now(ZoneInfo("America/Sao_Paulo")).date()).to_period("M").to_timestamp()
    exports = exports[exports.Date < start_of_month]
    exports["SG_UF_NCM"] = exports.SG_UF_NCM.astype(str).str.strip().str.upper()
    freight["Origin_State"] = freight.Origin_State.astype(str).str.strip().str.upper()
    e = exports.groupby(["month", "SG_UF_NCM", "PRODUCT"], as_index=False)[["KG_LIQUIDO", "VL_FOB"]].sum(min_count=1)
    e = e[e.KG_LIQUIDO > 0]; e["FOB_USD_TON"] = e.VL_FOB / e.KG_LIQUIDO * 1000
    fx["month"] = fx.DATE.dt.to_period("M").dt.to_timestamp(); x = fx.groupby("month", as_index=False).GLOBAL_CURNCY_BRL.mean()
    freight["month"] = freight.Date.dt.to_period("M").dt.to_timestamp(); ports = {p.upper() for p in recipe.get("ports", ["SANTOS", "PARANAGUA"])}
    normalized=freight.Destination_City.fillna("").str.normalize("NFKD").str.encode("ascii","ignore").str.decode("ascii").str.upper()
    ports={unicodedata.normalize("NFKD", p).encode("ascii","ignore").decode("ascii") for p in ports}
    freight = freight[normalized.map(lambda v:any(p in v for p in ports))]
    route_keys=[key for key in ["month", "Origin_State", "Origin_City", "Destination_City", "Route", "Source_Type"] if key in freight]
    f = freight.groupby(route_keys, dropna=False, as_index=False).Freight_Value_Per_Ton.mean()
    out = e.merge(x, on="month", how="inner").merge(f, left_on=["month", "SG_UF_NCM"], right_on=["month", "Origin_State"], how="inner")
    out["FOB_BRL_TON"] = out.FOB_USD_TON * out.GLOBAL_CURNCY_BRL; out["NETBACK_BRL_TON"] = out.FOB_BRL_TON - out.Freight_Value_Per_Ton
    out["SCENARIO_LABEL"] = "state-average FOB route scenario; exports are not port-specific"
    return out.rename(columns={"month": "Date", "Destination_City": "Port"}), [a,b,c], {"date_alignment": "exact calendar month", "units":{"NETBACK_BRL_TON":"BRL/t","FOB_USD_TON":"USD/t"}}


def _livestock(root: Path, recipe: dict) -> tuple[pd.DataFrame, list[dict], dict]:
    cattle, a = _read(root, "BR_CATTLE_PRICE_DAILY"); cattle = _dates(cattle)
    if cattle.Date.duplicated().any(): raise ValueError("duplicate cattle price dates")
    _numeric(cattle, "Cattle_Price", minimum=0)
    merged = cattle.copy(); inputs=[a]; ingredients=recipe.get("feed_ingredients", [])
    if not ingredients: raise ValueError("no configured feed ingredients")
    names = [i['name'] for i in ingredients]
    if len(names) != len(set(names)) or any(not re.fullmatch(r"[a-z][a-z0-9_]*", n) for n in names):
        raise ValueError("ingredient names must be unique simple identifiers")
    coefficient_sets=[]
    for ingredient in ingredients:
        dataset=ingredient["dataset"]; date_column=ingredient.get("date_column", "Date"); price_column=ingredient["price_column"]
        feed, source=_read(root,dataset); feed=_dates(feed,date_column).rename(columns={date_column:"Date"})
        if price_column not in feed or feed.Date.duplicated().any(): raise ValueError(f"invalid {ingredient['name']} feed dates or price")
        scale = float(ingredient["price_unit_kg"])
        if not math.isfinite(scale) or scale <= 0 or ingredient.get("currency", "BRL") != "BRL":
            raise ValueError("feed prices must declare BRL and a positive kg unit")
        _numeric(feed, price_column, minimum=0)
        source['units'] = {price_column: f"BRL/{scale:g}kg"}
        value=f"{ingredient['name'].upper()}_BRL_KG"; feed[value]=feed[price_column] / scale
        merged=merged.merge(feed[["Date",value]],on="Date",how="inner"); inputs.append(source)
        amounts=ingredient.get("kg_per_carcass_kg", [0]); amounts = amounts if isinstance(amounts,list) else [amounts]
        if not amounts or any(not math.isfinite(float(n)) or float(n) < 0 for n in amounts):
            raise ValueError("feed coefficients must be finite and non-negative")
        coefficient_sets.append(amounts)
    merged["Cattle_Price"]=pd.to_numeric(merged.Cattle_Price,errors="coerce"); merged=merged.dropna(); merged["CATTLE_BRL_CARCASS_KG"]=merged.Cattle_Price/15
    rows=[]
    for coefficients in product(*coefficient_sets):
        q=merged.copy(); costs=[]; labels=[]
        for ingredient, amount in zip(ingredients,coefficients):
            name=ingredient["name"].upper(); q[f"{name}_KG_PER_CARCASS_KG"]=amount; costs.append(q[f"{name}_BRL_KG"]*float(amount)); labels.append(f"{ingredient['name']}={amount}kg")
        q["FEED_COST_BRL_CARCASS_KG"]=sum(costs); q["ILLUSTRATIVE_MARGIN_BRL_CARCASS_KG"]=q.CATTLE_BRL_CARCASS_KG-q.FEED_COST_BRL_CARCASS_KG
        q["SCENARIO_LABEL"]="illustrative feed cost ("+", ".join(labels)+"); excludes feeder purchase and operating costs"; rows.append(q)
    return pd.concat(rows,ignore_index=True),inputs,{"date_alignment":"exact date; no fill or future leakage","feed_ingredients":[x["name"] for x in ingredients],"units":{"FEED_COST_BRL_CARCASS_KG":"BRL/carcass kg"}}


def _ethanol(root: Path, recipe: dict) -> tuple[pd.DataFrame, list[dict], dict]:
    fuel, a = _read(root, "BR_FUEL_PRICES_PUMP_BY_STATE"); fuel = _dates(fuel)
    required={"State","Product","RetailPrice"}; missing=required-set(fuel.columns)
    if missing: raise ValueError(f"missing columns {sorted(missing)}")
    fuel = fuel[fuel.Product.isin(["ETANOL HIDRATADO", "GASOLINA COMUM"])].copy()
    if fuel.duplicated(["Date","State","Product"]).any(): raise ValueError("duplicate state/date/product fuel observations")
    pivot=fuel.pivot(index=["Date","State"], columns="Product", values="RetailPrice").dropna().reset_index()
    for column in ["ETANOL HIDRATADO", "GASOLINA COMUM"]:
        _numeric(pivot, column, minimum=0)
    pivot=pivot.dropna()
    if (pivot["GASOLINA COMUM"]<=0).any(): raise ValueError("zero gasoline price")
    pivot["ETHANOL_GASOLINE_RATIO"] = pivot["ETANOL HIDRATADO"] / pivot["GASOLINA COMUM"]
    reference=float(recipe.get("efficiency_reference", .70))
    if not 0 < reference <= 1:
        raise ValueError("efficiency reference must be between 0 and 1")
    pivot["EFFICIENCY_REFERENCE"] = reference
    pivot["REFERENCE_RATIO_SPREAD"] = pivot.ETHANOL_GASOLINE_RATIO-reference
    pivot["REFERENCE_PRICE_SPREAD_BRL_L"] = pivot["ETANOL HIDRATADO"] - pivot["GASOLINA COMUM"] * reference
    pivot["REFERENCE_LABEL"]=f"{reference:g} is an optional relative-fuel-economy assumption, not universal efficiency"
    return pivot, [a], {"date_alignment":"exact state/date", "efficiency_reference":reference,"units":{"RetailPrice":"BRL/L"}}


def _weather(root: Path, recipe: dict) -> tuple[pd.DataFrame, list[dict], dict]:
    weather,a=_read(root,"BR_AGRI_COMPANY_CLIMATE_WEIGHTED_DAILY"); weather=_dates(weather)
    required={"company","crop_class","Temperature_C","Temp_Max_C","Precipitation_mm","ET0_mm","area_ha_in_perimeter","assets_in_perimeter","weight_basis"}; missing=required-set(weather.columns)
    if missing: raise ValueError(f"missing columns {sorted(missing)}")
    if weather.duplicated(["company","crop_class","Date"]).any(): raise ValueError("duplicate weather identities")
    for column in ["Temperature_C", "Temp_Max_C", "Precipitation_mm", "ET0_mm", "area_ha_in_perimeter", "assets_in_perimeter"]:
        _numeric(weather, column, minimum=0 if column in ["Precipitation_mm", "ET0_mm", "area_ha_in_perimeter", "assets_in_perimeter"] else None)
    # A millionth of a hectare is 0.01 m². Finer floating-point differences
    # are serialization noise at the precision of these disclosed areas.
    weather["area_ha_in_perimeter"] = weather["area_ha_in_perimeter"].round(6)
    weather["month"]=weather.Date.dt.to_period("M").dt.to_timestamp(); g=weather.groupby(["company","crop_class","month","area_ha_in_perimeter","assets_in_perimeter","weight_basis"], dropna=False)
    out=g.agg(Temperature_C_mean=("Temperature_C","mean"), Precipitation_mm_sum=("Precipitation_mm",lambda x:x.sum(min_count=1)), ET0_mm_sum=("ET0_mm",lambda x:x.sum(min_count=1)), observations=("Date","nunique"), heat_days=("Temp_Max_C",lambda x: (x>=float(recipe.get("heat_threshold_c",35))).sum() if x.notna().any() else float('nan'))).reset_index()
    out["WATER_BALANCE_PROXY_MM"]=out.Precipitation_mm_sum-out.ET0_mm_sum; out["COMPLETENESS"] = out.observations / out.month.dt.days_in_month
    out["CAVEAT"]="historical perimeter/weight basis retained; proxy is not modeled actual soil deficit"
    return out.rename(columns={"month":"Date"}),[a],{"aggregation":"monthly mean temperature; precipitation/ET0 sums min_count=1; segmented by historical perimeter","units":{"Precipitation_mm_sum":"mm","ET0_mm_sum":"mm"}}


def run_indicators(input_root: Path, output_root: Path, generation_id: str, recipes_path: Path | None = None, *, selected_families: list[str] | None = None, context: dict | None = None) -> dict:
    """Build supported indicators; each unavailable family leaves prior outputs intact."""
    recipes=json.loads(Path(recipes_path or DEFAULT_RECIPES).read_text())
    families={"export_netbacks":(_netback,"RESEARCH_EXPORT_NETBACKS.csv"),"livestock_feed_margins":(_livestock,"RESEARCH_LIVESTOCK_FEED_MARGINS.csv"),"ethanol_parity":(_ethanol,"RESEARCH_ETHANOL_PARITY.csv"),"company_weather":(_weather,"RESEARCH_COMPANY_WEATHER.csv")}
    if selected_families:
        if set(selected_families) - set(families):
            raise ValueError("unknown indicator family")
        families = {name: families[name] for name in selected_families}
    result={"generation_id":generation_id,"formula_version":FORMULA_VERSION,"families":{}}
    for name,(builder,filename) in families.items():
        recipe=recipes.get(name,{})
        try:
            frame,inputs,alignment=builder(Path(input_root),recipe)
            if frame.empty: raise ValueError("no usable aligned observations")
            health = []
            for item in inputs:
                evidence = (context or {}).get("inputs", {}).get(item["file"], {})
                if evidence.get("sha256") and evidence["sha256"] != item["sha256"]:
                    raise ValueError("ingredient hash differs from pinned input generation")
                data = pd.read_csv(Path(input_root) / item["file"])
                date_col = next((c for c in ["Date", "DATE", "date"] if c in data), None)
                dates = pd.to_datetime(data[date_col], errors="coerce", format="mixed") if date_col else pd.Series(dtype="datetime64[ns]")
                latest = dates.max() if dates.notna().any() else None
                lag = (pd.Timestamp(datetime.now(ZoneInfo("America/Sao_Paulo")).date()) - latest.normalize()).days if latest is not None else None
                state = evidence.get("source_status", "inherited_unknown")
                freshness = "refresh_failed" if state in {"failed_carried_forward", "failed_blocking", "backoff", "blocked_dependency"} else "unknown" if lag is None else "stale" if lag > evidence.get("freshness_sla_days", 65) else "observed_recently"
                item.update(evidence, sha256=item["sha256"], last_observation=str(latest.date()) if latest is not None else None, observation_lag_days=lag, freshness=freshness)
                health.append(freshness)
            lineage_id,lineage=_lineage(name,generation_id,inputs,recipe); frame["LINEAGE_ID"]=lineage_id
            frame["INPUT_FRESHNESS"] = "refresh_failed" if "refresh_failed" in health else "stale" if "stale" in health else "unknown" if "unknown" in health else "observed_recently"
            lineage.update(alignment); lineage.update({"output":filename,"availability":"available","row_count":len(frame),"date_min":str(frame.Date.min()) if "Date" in frame else None,"date_max":str(frame.Date.max()) if "Date" in frame else None})
            _publish_family(frame, lineage, Path(output_root)/filename, Path(output_root)/(filename+".lineage.json"))
            result["families"][name]={"status":"available",**lineage}
        except Exception as exc: result["families"][name]={"status":"unavailable","reason":str(exc)}
    return result
