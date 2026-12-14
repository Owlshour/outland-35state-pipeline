"""Generalized 50-state Prospect Mode ETL pipeline (100% Public-Domain / Open-Government).

Builds `{st}_geology_mining.pmtiles` (MVT vector tiles, z6-z12) and `{st}_geology_mining_search.db`
(SQLite FTS5 search + indexed spatial `geochem_assays` table) for any U.S. state, and optionally
publishes both artifacts + atomic `manifest.json` update (`"prospect"` section) to Cloudflare R2
across BOTH the 15 production state buckets and the 35 expansion states in `outland-35state-staging`.

Data Sources (0% ODbL / 0% Proprietary / Zero Fabricated Values):
  - Federal Staking & Tenure: BLM MLRS ArcGIS Hub (Active Claims, Recently Dropped Claims [12 mo],
    strictly filtered True Locatable-Mineral Withdrawals, Locatable Notices, Plans of Operations,
    Non-Energy Solid Leasables, Coal Cases) mapped by administering BLM State Office + exact state clip.
  - Spatial USGS Lab Percentages: USGS NGDB Rock (`ngdbrock-tab.zip`, strict qualifier filtering)
    + USGS NGS Stream-Sediment/Soil (`geochem.zip`, negative below-detection values rejected).
  - Historic Mines & Critical Minerals: USGS Critical Mineral Deposits v3.0 (tonnage/grade),
    USGS National Mine Waste Inventory v2.0, and USGS MRDS.
  - Bedrock & Surficial Geology: USGS State Geologic Map Compilation (`mrdata.usgs.gov/geology/state/shp/{ST}.zip`)
    for all 48 CONUS states (Montana retains its flagship MBMG 1:100k DM3 + DNRC + DEQ build),
    plus USGS Geologic Map of Alaska (Wilson et al. SIM 3340) for AK.
  - State Mineral Tenure & State Mining Claims Plugins:
      * MT: MBMG 1:100k DM3, MT DNRC State Trust + Active O&G, MT DEQ Districts & AML, MBMG Sapphires
      * UT: UT SITLA Mineral Estate (15k) + Active Metalliferous/Other Mineral Contracts
      * AZ: AZ ASLD Base Mineral Estate (19k) + Active Mineral Lease Parcels (19k)
      * AK: AK DNR Active State Mining Claims (41k) + Leaseholds + Mineral Leases + Mineral Closing Orders
      * NM: NM SLO Active State Mineral Leases
      * ID: ID IDL Endowment Trust Lands
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import datetime
import hashlib
import io
import json
import math
import os
import re
import shutil
import time
import urllib.request
import zipfile
from collections import defaultdict
from pathlib import Path
from typing import Any, Iterable

import shapely
from pyogrio import raw as pyogrio_raw
from shapely import wkb as shapely_wkb
from shapely.geometry import Point, box, shape
from shapely.prepared import prep
from shapely.strtree import STRtree

from pipeline.prospect.mt_prospect_builder import (
    AK_WEST_CLIP_BOX,
    BLM_HUB_BASE,
    SCIENCEBASE_ITEMS,
    UA,
    USGS_BULK_URLS,
    _NGDB_CHEM_TABLES,
    _NGDB_ELEM_SPEC,
    _NONE_ON_MAP_RE,
    _convert_unit,
    _download_cached,
    _safe_round_pos,
    build_assay_summary,
    build_montana_prospect,
    classify_lithology,
    clean_generalize_unit_name,
    clean_geology_age,
    clean_ut_trscombo,
    clip_geom_to_state,
    cluster_blm_claims,
    compile_prospect_pmtiles,
    compute_top_commodity_and_badge,
    decode_fgdc_geologic_code,
    enrich_polygon_with_spatial_geology,
    ensure_usgs_bulk_files,
    extract_polygonal_geometry,
    format_plss_legal,
    haversine_miles,
    infer_age_from_unit_code,
    is_true_locatable_mineral_withdrawal,
    iter_geojsonl,
    parse_ngdb_qualified_float,
    subtract_active_leases_from_trust,
    write_prospect_search_and_assay_db,
)
from pipeline.trails_rec.common_trails import (
    ALL_50_STATES,
    PROD_15_STATES,
    STATE_NAMES,
    r2_target_for_state,
    sanitize_trail_text,
    upload_to_state_r2,
)
from pipeline.core.arcgis_fast import harvest_arcgis_layer_async
from pipeline.orchestrator import r2_sync


# ---------------------------------------------------------------------------
# 50-State Registry: FIPS, Administering BLM State Office & State Agency Plugins
# ---------------------------------------------------------------------------

CENSUS_STATES_URL = "https://www2.census.gov/geo/tiger/GENZ2023/shp/cb_2023_us_state_500k.zip"
SGMC_SHP_URL_TMPL = "https://mrdata.usgs.gov/geology/state/shp/{ST}.zip"
AK_USGS_GEOL_URL = "https://services.arcgis.com/v01gqwM5QqNysAAi/arcgis/rest/services/Geologic_map_of_Alaska_FeatureLayer/FeatureServer/6"

DEFAULT_NATIONAL_DIR = Path("runs/scratch/prospect_national")
DEFAULT_STATE_ROOT = Path("runs/scratch/prospect_states")

STATE_FIPS: dict[str, str] = {
    "al": "01", "ak": "02", "az": "04", "ar": "05", "ca": "06", "co": "08",
    "ct": "09", "de": "10", "fl": "12", "ga": "13", "hi": "15", "id": "16",
    "il": "17", "in": "18", "ia": "19", "ks": "20", "ky": "21", "la": "22",
    "me": "23", "md": "24", "ma": "25", "mi": "26", "mn": "27", "ms": "28",
    "mo": "29", "mt": "30", "ne": "31", "nv": "32", "nh": "33", "nj": "34",
    "nm": "35", "ny": "36", "nc": "37", "nd": "38", "oh": "39", "ok": "40",
    "or": "41", "pa": "42", "ri": "44", "sc": "45", "sd": "46", "tn": "47",
    "tx": "48", "ut": "49", "vt": "50", "va": "51", "wa": "53", "wv": "54",
    "wi": "55", "wy": "56",
}

# Administering BLM MLRS State Office `CSE_NR` prefix for each 1872 Mining Law / public-domain state.
# Multi-state BLM offices (MT->MT/SD/ND, OR->OR/WA, WY->WY/NE, NM->NM/OK/KS/TX, ES->Eastern) are
# ALWAYS paired with exact state bbox + Census TIGER polygon clipping so zero cross-state claims leak.
BLM_OFFICE_BY_STATE: dict[str, str] = {
    "ak": "AK",
    "az": "AZ",
    "ca": "CA",
    "co": "CO",
    "id": "ID",
    "mt": "MT",
    "nd": "MT",
    "sd": "MT",
    "ne": "WY",
    "wy": "WY",
    "nm": "NM",
    "nv": "NV",
    "or": "OR",
    "wa": "OR",
    "ut": "UT",
    # Eastern public-domain Mining Law / federal mineral states (administered by BLM Eastern States)
    "ar": "ES",
    "fl": "ES",
    "la": "ES",
    "ms": "ES",
    "mn": "ES",
    "mi": "ES",
    "wi": "ES",
}

# Western 12 Mining States (all remaining Mining Law powerhouses beyond already-live Montana)
WESTERN_WAVE_1: tuple[str, ...] = ("id", "wy", "co", "ut", "nm", "sd")
WESTERN_WAVE_2: tuple[str, ...] = ("az", "or", "wa", "ca", "nv", "ak")

# Official State Mineral Trust / Active Lease / State Mining Claim ArcGIS FeatureServers
STATE_EXTRA_ARCGIS: dict[str, dict[str, dict[str, Any]]] = {
    "ut": {
        "ut_sitla_mineral_own": {
            "url": "https://gis.trustlands.utah.gov/mapping/rest/services/Ownership_Mineral/FeatureServer/0",
            "where": "otherown = 1",
            "out_fields": "objectid,oilgasown,coalown,otherown,legalown,minownacres,countylabel,trscombo",
            "concurrency": 6,
        },
        "ut_sitla_mineral_contracts": {
            "url": "https://gis.trustlands.utah.gov/mapping/rest/services/Contracts_Other_Mineral/FeatureServer/0",
            "where": "1=1",
            "out_fields": "objectid,label,leasegis,record_status,production_status,app_descr,lseacres,customer_name",
            "concurrency": 4,
        },
    },
    "az": {
        "az_asld_base_mineral": {
            "url": "https://gisdata.azland.gov/server/rest/services/ASLD/Arizona_State_Trust_Land_Base_Mineral_Parcels/FeatureServer/0",
            "where": "1=1",
            "out_fields": "objectid,township,townshipdirection,range,rangedirection,section,parcelnumber,acres,gisacres,legaldescription,openstatus",
            "concurrency": 6,
        },
        "az_asld_mineral_leases": {
            "url": "https://gisdata.azland.gov/server/rest/services/ASLD/Arizona_State_Trust_Land_Mineral_Lease_Parcels/FeatureServer/0",
            "where": "name <> '' AND name IS NOT NULL",
            "out_fields": "objectid,township,townshipdirection,range,rangedirection,section,acres,gisacres,legaldescription,name,accountname,openstatus",
            "concurrency": 6,
        },
    },
    "nm": {
        "nm_slo_active_leases": {
            "url": "https://mapservice.nmstatelands.org/arcgis/rest/services/Public/SLO_Active_Leases_t/MapServer/1",
            "where": "LEASE_TYPE NOT IN ('Salt Water Disposal', 'Water')",
            "out_fields": "OBJECTID,UNIQUEKEY,STATUS,LEASE_TYPE,SUB_TYPE,LSE_ACRG,OGRID_NAM",
            "concurrency": 4,
        },
    },
    "id": {
        "id_idl_endowment": {
            "url": "https://services2.arcgis.com/1cvrwLhZRFh3okEF/arcgis/rest/services/State_Ownership/FeatureServer/0",
            "where": "OWNERTYPE = 'Beneficiary: IDL Endowment'",
            "out_fields": "OBJECTID,PARCELID,GISACRES,L_ACRES,OWNERTYPE,SURF_ENDOWMENT_DESC",
            "concurrency": 6,
        },
    },
    "ak": {
        "ak_dnr_claims_active": {
            "url": "https://arcgis.dnr.alaska.gov/arcgis/rest/services/OpenData/NaturalResource_StateMiningClaim/FeatureServer/0",
            "where": "1=1",
            "out_fields": "OBJECTID,CASE_ID,CLAIM_NAME,CSTMRNM,CSTYPDSCRP,CSSTTSDSCR,RFRNCMTRSC,TOT_ACRES,DATE_ALF",
            "concurrency": 8,
        },
        "ak_dnr_leasehold": {
            "url": "https://arcgis.dnr.alaska.gov/arcgis/rest/services/OpenData/MineralActivity_LeaseholdLocation/FeatureServer/1",
            "where": "1=1",
            "out_fields": "OBJECTID,CASE_ID,CSTMRNM,CSTYPDSCRP,CSSTTSDSCR,LNDSTTSDSC",
            "concurrency": 4,
        },
        "ak_dnr_mineral_leases": {
            "url": "https://arcgis.dnr.alaska.gov/arcgis/rest/services/OpenData/MineralActivity_MineralPermitOrLease/FeatureServer/0",
            "where": "1=1",
            "out_fields": "OBJECTID,CASE_ID,CSTMRNM,CSTYPDSCRP,SPCLCDDSCR,CSSTTSDSCR,CTSCLABEL",
            "concurrency": 4,
        },
        "ak_dnr_mineral_orders": {
            "url": "https://arcgis.dnr.alaska.gov/arcgis/rest/services/OpenData/MineralActivity_MineralOrder/FeatureServer/1",
            "where": "1=1",
            "out_fields": "OBJECTID,CASE_ID,CSTMRNM,CSTYPDSCRP,CSSTTSDSCR,LNDSTTSDSC,LANDSTATUS,CTSCLABEL",
            "concurrency": 4,
        },
        "ak_usgs_geology": {
            "url": AK_USGS_GEOL_URL,
            "where": "1=1",
            "out_fields": "OBJECTID,STATE_LABEL,STATE_UNITNAME,AGE_RANGE,LEGEND",
            "concurrency": 10,
        },
    },
}


# ---------------------------------------------------------------------------
# State Boundary & Safe Query BBox (Handles Alaska Antimeridian Cleanly!)
# ---------------------------------------------------------------------------

def safe_query_bbox_for_state(state_code: str, geom: Any) -> tuple[float, float, float, float]:
    """Compute a clean WGS84 ArcGIS query bbox, avoiding Alaska ±180° antimeridian globe wrap."""
    st = state_code.strip().lower()
    if st == "ak":
        return (-179.5, 51.0, -129.5, 71.6)
    minx, miny, maxx, maxy = geom.bounds
    return (round(minx - 0.05, 4), round(miny - 0.05, 4), round(maxx + 0.05, 4), round(maxy + 0.05, 4))


def load_state_boundary(
    state_code: str,
    national_dir: Path,
) -> tuple[Any, Any, tuple[float, float, float, float], str, str]:
    """Return `(clip_geom, prepared_geom, query_bbox, fips_2digit, display_name)` from Census TIGER."""
    st = state_code.strip().lower()
    if st not in STATE_FIPS:
        raise ValueError(f"Unknown US state code: {state_code!r}")
    tiger_zip = _download_cached(CENSUS_STATES_URL, national_dir / "cb_2023_us_state_500k.zip")
    tiger_dir = national_dir / "cb_2023_us_state_500k"
    if not list(tiger_dir.rglob("*.shp")):
        tiger_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(tiger_zip) as zf:
            zf.extractall(tiger_dir)
    shp = next(tiger_dir.rglob("*.shp"))
    meta, _, geom_wkb, fields = pyogrio_raw.read(shp)
    fnames = list(meta["fields"])
    st_i = fnames.index("STUSPS")
    fp_i = fnames.index("STATEFP")
    nm_i = fnames.index("NAME")
    target_upper = st.upper()
    for i in range(len(fields[0])):
        if str(fields[st_i][i] or "").strip().upper() == target_upper:
            g = shapely_wkb.loads(geom_wkb[i])
            if not g.is_valid:
                g = g.buffer(0)
            # For Alaska, strictly clip to Western Hemisphere [-179.5, 51.0, -129.5, 71.6]
            if st == "ak":
                g = extract_polygonal_geometry(g.intersection(AK_WEST_CLIP_BOX))
                if g is None or g.is_empty:
                    g = AK_WEST_CLIP_BOX
            qbbox = safe_query_bbox_for_state(st, g)
            buf = g.buffer(0.002).simplify(0.001, preserve_topology=True)
            if st == "ak":
                buf = extract_polygonal_geometry(buf.intersection(AK_WEST_CLIP_BOX)) or g
            return buf, prep(buf), qbbox, str(fields[fp_i][i]).zfill(2), str(fields[nm_i][i])
    raise RuntimeError(f"State {target_upper} not found in Census TIGER shapefile")


# ---------------------------------------------------------------------------
# Generalized USGS Geochemistry Loader (All 50 States — Strict Qualifiers!)
# ---------------------------------------------------------------------------

def load_usgs_geochem_for_state(
    state_code: str,
    state_name: str,
    state_fips: str,
    state_bbox: tuple[float, float, float, float],
    state_prep: Any,
    rock_zip: Path,
    ngs_zip: Path,
) -> list[dict[str, Any]]:
    """Load all qualified positive USGS NGDB Rock + NGS Stream-Sediment/Soil assays for any U.S. state."""
    csv.field_size_limit(10_000_000)
    st_up = state_code.strip().upper()
    st_name_up = state_name.strip().upper()
    valid_states = {st_up, st_name_up, "", "NULL"}
    fips_prefixes = (f"f{state_fips}", state_fips)
    samples_by_id: dict[str, dict[str, Any]] = {}

    # 1. NGDB Rock metadata
    with zipfile.ZipFile(rock_zip) as zf:
        with zf.open("tblRockGeoData.txt") as fh:
            rdr = csv.DictReader(
                io.TextIOWrapper(fh, encoding="utf-8", errors="replace"),
                delimiter="\t",
                quoting=csv.QUOTE_NONE,
            )
            for r in rdr:
                st = (r.get("STATE") or "").strip().upper()
                if st not in valid_states:
                    continue
                try:
                    lat = float(r.get("LATITUDE") or 0)
                    lon = float(r.get("LONGITUDE") or 0)
                except Exception:
                    continue
                if not (state_bbox[1] <= lat <= state_bbox[3] and state_bbox[0] <= lon <= state_bbox[2]):
                    continue
                if not state_prep.intersects(Point(lon, lat)):
                    continue
                lid = (r.get("LAB_ID") or "").strip()
                if not lid:
                    continue
                rock_type = sanitize_trail_text(
                    r.get("SPEC_NAME") or r.get("XNDRYCLASS") or r.get("PRIMECLASS") or "Rock",
                    max_len=60,
                )
                date_raw = (r.get("DATECOLLCT") or r.get("DATE_SUB") or "").strip()
                date_str = date_raw[:4] if len(date_raw) >= 4 and date_raw[:4].isdigit() else ""
                samples_by_id[lid] = {
                    "lab_id": lid,
                    "lat": round(lat, 5),
                    "lon": round(lon, 5),
                    "medium": "Rock",
                    "rock_type": rock_type or "Rock",
                    "date_str": date_str,
                    "source": "USGS NGDB Rock",
                    "metrics": {},
                    "ree_parts": {},
                    "pge_parts": {},
                }

        # Join all 7 NGDB analytical tables for matching LAB_IDs
        col_re = re.compile(r"^([A-Z]{1,2})(PCT|PPM|PPB)_([A-Z0-9]+)$")
        for tbl_name, _suffix in _NGDB_CHEM_TABLES:
            if tbl_name not in zf.namelist():
                continue
            with zf.open(tbl_name) as fh:
                rdr = csv.DictReader(
                    io.TextIOWrapper(fh, encoding="utf-8", errors="replace"),
                    delimiter="\t",
                    quoting=csv.QUOTE_NONE,
                )
                fnames = rdr.fieldnames or []
                fset = set(fnames)
                col_plan: list[tuple[str, str, str, str, str, str]] = []
                for col in fnames:
                    m = col_re.match(col)
                    if not m:
                        continue
                    elem, src_unit, _meth = m.group(1), m.group(2), m.group(3)
                    if elem not in _NGDB_ELEM_SPEC:
                        continue
                    qcol = col + "Q"
                    dst_key, dst_unit = _NGDB_ELEM_SPEC[elem]
                    col_plan.append((col, qcol if qcol in fset else "", elem, src_unit, dst_key, dst_unit))
                if not col_plan:
                    continue
                for r in rdr:
                    lid = (r.get("LAB_ID") or "").strip()
                    rec = samples_by_id.get(lid)
                    if rec is None:
                        continue
                    metrics = rec["metrics"]
                    for col, qcol, elem, src_unit, dst_key, dst_unit in col_plan:
                        fv, _gt = parse_ngdb_qualified_float(r.get(col), r.get(qcol) if qcol else "")
                        if fv is None:
                            continue
                        conv = _convert_unit(fv, src_unit, dst_unit)
                        if dst_unit == "ree_sum_ppm":
                            if conv > rec["ree_parts"].get(elem, 0.0):
                                rec["ree_parts"][elem] = conv
                        elif elem in ("PT", "PD"):
                            if conv > rec["pge_parts"].get(elem, 0.0):
                                rec["pge_parts"][elem] = conv
                        else:
                            if conv > metrics.get(dst_key, 0.0):
                                metrics[dst_key] = conv

    results: list[dict[str, Any]] = []
    for rec in samples_by_id.values():
        if rec["ree_parts"]:
            rec["metrics"]["ree_ppm"] = sum(rec["ree_parts"].values())
        if rec["pge_parts"]:
            rec["metrics"]["pt_pd_ppb"] = sum(rec["pge_parts"].values())
        if not rec["metrics"]:
            continue
        top_c, badge, tier = compute_top_commodity_and_badge(rec["metrics"])
        rec["top_comm"] = top_c
        rec["badge"] = badge
        rec["tier"] = tier
        rec["summary"] = build_assay_summary(rec["metrics"], top_commodity=top_c)
        if rec["summary"]:
            results.append(rec)

    # 2. NGS Stream Sediments & Soils (`geochem.zip`)
    ngs_count = 0
    with zipfile.ZipFile(ngs_zip) as zf:
        with zf.open("geochem.csv") as fh:
            rdr = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"))
            for r in rdr:
                fips = (r.get("FIPS") or "").strip().lower()
                if fips and not fips.startswith(fips_prefixes):
                    continue
                try:
                    lat = float(r.get("LATITUDE") or 0)
                    lon = float(r.get("LONGITUDE") or 0)
                except Exception:
                    continue
                if not (state_bbox[1] <= lat <= state_bbox[3] and state_bbox[0] <= lon <= state_bbox[2]):
                    continue
                if not state_prep.intersects(Point(lon, lat)):
                    continue

                def _pos(col: str) -> float:
                    v = (r.get(col) or "").strip()
                    if not v:
                        return 0.0
                    try:
                        fv = float(v)
                        return fv if (math.isfinite(fv) and fv > 0.0) else 0.0
                    except ValueError:
                        return 0.0

                metrics: dict[str, float] = {}
                au_ppb = max(_pos("AU_AA"), _pos("AU_INAA"), _pos("AU_ICP10"), _pos("AU_ICP40"), _pos("AU_NURE"))
                if au_ppb > 0:
                    metrics["au_ppm"] = au_ppb / 1000.0
                pt_pd = _pos("PT_AA") + _pos("PD_AA")
                if pt_pd > 0:
                    metrics["pt_pd_ppb"] = pt_pd
                ag_ppm = max(_pos("AG_ICP40"), _pos("AG_ICP10"))
                if ag_ppm > 0:
                    metrics["ag_ppm"] = ag_ppm
                cu_ppm = max(_pos("CU_ICP40"), _pos("CU_ICP10"))
                if cu_ppm > 0:
                    metrics["cu_pct"] = cu_ppm / 10000.0
                pb_ppm = max(_pos("PB_ICP40"), _pos("PB_ICP10"))
                if pb_ppm > 0:
                    metrics["pb_pct"] = pb_ppm / 10000.0
                zn_ppm = max(_pos("ZN_ICP40"), _pos("ZN_ICP10"))
                if zn_ppm > 0:
                    metrics["zn_pct"] = zn_ppm / 10000.0
                mo_ppm = max(_pos("MO_ICP40"), _pos("MO_ICP10"))
                if mo_ppm > 0:
                    metrics["mo_ppm"] = mo_ppm
                cr_ppm = _pos("CR_ICP40")
                if cr_ppm > 0:
                    metrics["cr_pct"] = cr_ppm / 10000.0
                ni_ppm = _pos("NI_ICP40")
                if ni_ppm > 0:
                    metrics["ni_pct"] = ni_ppm / 10000.0
                li_ppm = _pos("LI_ICP40")
                if li_ppm > 0:
                    metrics["li_ppm"] = li_ppm
                w_ppm = _pos("W_VS")
                if w_ppm > 0:
                    metrics["w_ppm"] = w_ppm
                fe_pct = _pos("FE_ICP40")
                if fe_pct > 0:
                    metrics["fe_pct"] = fe_pct
                ree_sum = (
                    _pos("LA_ICP40") + _pos("CE_ICP40") + _pos("ND_ICP40")
                    + _pos("Y_ICP40") + _pos("YB_ICP40") + _pos("EU_ICP40")
                )
                if ree_sum > 0:
                    metrics["ree_ppm"] = ree_sum
                if not metrics:
                    continue
                top_c, badge, tier = compute_top_commodity_and_badge(metrics)
                summary = build_assay_summary(metrics, top_commodity=top_c)
                if not summary:
                    continue
                med = sanitize_trail_text(r.get("MEDIUM") or "Stream Sediment", max_len=32) or "Stream Sediment"
                tdesc = sanitize_trail_text(r.get("TYPEDESC") or med, max_len=48) or med
                cdate = (r.get("COLL_DATE") or "").strip()
                date_str = cdate[:4] if len(cdate) >= 4 and cdate[:4].isdigit() else ""
                results.append({
                    "lab_id": (r.get("LABNO") or r.get("REC_NO") or f"NGS{ngs_count}").strip(),
                    "lat": round(lat, 5),
                    "lon": round(lon, 5),
                    "medium": med,
                    "rock_type": tdesc,
                    "date_str": date_str,
                    "source": "USGS NGS Sediment",
                    "metrics": metrics,
                    "top_comm": top_c,
                    "badge": badge,
                    "tier": tier,
                    "summary": summary,
                })
                ngs_count += 1

    print(
        f"[prospect:{st_up}] USGS geochem assays: total={len(results):,} "
        f"(NGDB Rock={len(results) - ngs_count:,}, NGS Sediment/Soil={ngs_count:,})",
        flush=True,
    )
    return results


# ---------------------------------------------------------------------------
# Generalized Historic Mines & Critical Mineral Deposits Loader (All 50 States)
# ---------------------------------------------------------------------------

def load_historic_mines_for_state(
    state_code: str,
    state_name: str,
    state_bbox: tuple[float, float, float, float],
    state_prep: Any,
    mrds_zip: Path,
    cm_zip: Path,
    nmwi_zip: Path,
    national_dir: Path,
) -> list[dict[str, Any]]:
    st_up = state_code.strip().upper()
    st_name_up = state_name.strip().upper()
    st_name_lo = state_name.strip().lower()
    st_lo = state_code.strip().lower()
    mines: list[dict[str, Any]] = []
    seen_cells: set[tuple[str, int, int]] = set()

    def _add(rec: dict[str, Any]) -> None:
        key = (rec["name"].lower(), int(round(rec["lat"] * 200)), int(round(rec["lon"] * 200)))
        if key in seen_cells:
            return
        seen_cells.add(key)
        mines.append(rec)

    # 1. USGS Critical Mineral Deposits v3.0 (tonnage & published grades!)
    cm_dir = national_dir / "cm_v3"
    if not list(cm_dir.rglob("*.shp")):
        cm_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(cm_zip) as zf:
            zf.extractall(cm_dir)
    for shp in cm_dir.rglob("*.shp"):
        meta, _, _, fields = pyogrio_raw.read(shp)
        fnames = list(meta["fields"])
        idx = {n: i for i, n in enumerate(fnames)}
        if "State" not in idx or "Lat_WGS84" not in idx:
            continue
        for i in range(len(fields[0])):
            st = str(fields[idx["State"]][i] or "").strip().upper()
            if st not in (st_up, st_name_up):
                continue
            try:
                lat = float(fields[idx["Lat_WGS84"]][i])
                lon = float(fields[idx["Long_WGS84"]][i])
            except Exception:
                continue
            if not state_prep.intersects(Point(lon, lat)):
                continue
            name = sanitize_trail_text(fields[idx["Deposit_na"]][i], max_len=100)
            if not name:
                continue
            crit = sanitize_trail_text(fields[idx["CritMin"]][i], max_len=120)
            res1 = sanitize_trail_text(fields[idx["Resources1"]][i], max_len=240)
            prod1 = sanitize_trail_text(fields[idx["Prduction1"]][i], max_len=240)
            grade_note = " | ".join(p for p in (res1, prod1) if p)[:320]
            _add({
                "name": name,
                "lat": round(lat, 5),
                "lon": round(lon, 5),
                "siteType": "Critical Mineral Deposit",
                "commodities": crit or "Critical Minerals",
                "depositType": sanitize_trail_text(fields[idx["DepType"]][i] or fields[idx["MinSystem"]][i], max_len=90),
                "gradeNote": grade_note,
                "status": sanitize_trail_text(fields[idx["DepCat"]][i], max_len=60),
                "source": "USGS Critical Minerals v3.0",
                "tier": 1,
            })

    # 2. USGS National Mine Waste Inventory v2.0
    nmwi_dir = national_dir / "nmwi_v2"
    if not list(nmwi_dir.rglob("*.shp")):
        nmwi_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(nmwi_zip) as zf:
            zf.extractall(nmwi_dir)
    for shp in nmwi_dir.rglob("*.shp"):
        meta, _, geom_wkb, fields = pyogrio_raw.read(shp)
        fnames = list(meta["fields"])
        st_i = next((i for i, n in enumerate(fnames) if n.upper() == "STATE"), -1)
        if st_i < 0:
            continue
        nm_i = next((i for i, n in enumerate(fnames) if n.upper() in ("FEAT_NAME", "SITE_NAME", "NAME", "MINE_NAME")), -1)
        cm_i = next((i for i, n in enumerate(fnames) if "COMMOD" in n.upper()), -1)
        tp_i = next((i for i, n in enumerate(fnames) if "TYPE" in n.upper() or "CLASS" in n.upper()), -1)
        for i in range(len(fields[0])):
            if str(fields[st_i][i] or "").strip().upper() not in (st_up, st_name_up):
                continue
            try:
                g = shapely_wkb.loads(geom_wkb[i])
                pt = g.representative_point()
                lat, lon = pt.y, pt.x
            except Exception:
                continue
            if not state_prep.intersects(Point(lon, lat)):
                continue
            name = sanitize_trail_text(fields[nm_i][i] if nm_i >= 0 else "", max_len=100) or "Historic Mine Waste Site"
            comm = sanitize_trail_text(fields[cm_i][i] if cm_i >= 0 else "", max_len=100)
            ftyp = sanitize_trail_text(fields[tp_i][i] if tp_i >= 0 else "", max_len=60)
            _add({
                "name": name,
                "lat": round(lat, 5),
                "lon": round(lon, 5),
                "siteType": f"Mine Waste ({ftyp})" if ftyp else "Mine Waste / Tailings",
                "commodities": comm,
                "depositType": "",
                "gradeNote": "",
                "status": "Historic Waste Inventory",
                "source": "USGS Mine Waste v2.0",
                "tier": 2,
            })

    # 3. USGS MRDS (all 50 states)
    with zipfile.ZipFile(mrds_zip) as zf:
        cname = next(n for n in zf.namelist() if n.endswith(".csv"))
        with zf.open(cname) as fh:
            rdr = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"))
            for r in rdr:
                if (r.get("state") or "").strip().lower() not in (st_name_lo, st_lo):
                    continue
                try:
                    lat = float(r.get("latitude") or 0)
                    lon = float(r.get("longitude") or 0)
                except Exception:
                    continue
                if not (state_bbox[1] <= lat <= state_bbox[3] and state_bbox[0] <= lon <= state_bbox[2]):
                    continue
                if not state_prep.intersects(Point(lon, lat)):
                    continue
                name = sanitize_trail_text(r.get("site_name"), max_len=100)
                if not name or name.lower() in ("unnamed", "unnamed prospect", "unnamed mine"):
                    continue
                comms: list[str] = []
                for ck in ("commod1", "commod2", "commod3"):
                    cv = sanitize_trail_text(r.get(ck), max_len=80)
                    if cv:
                        for tok in re.split(r"[,;]", cv):
                            t = tok.strip()
                            if t and t not in comms:
                                comms.append(t)
                dep_type = sanitize_trail_text(r.get("dep_type") or r.get("oper_type"), max_len=70)
                dev_stat = sanitize_trail_text(r.get("dev_stat"), max_len=40)
                prod_size = (r.get("prod_size") or "").strip().upper()
                ore = sanitize_trail_text(r.get("ore"), max_len=90)
                is_placer = "placer" in (dep_type or "").lower() or "placer" in name.lower()
                is_prod = "producer" in (dev_stat or "").lower()
                tier = 1 if prod_size in ("L", "M") else (2 if is_prod or is_placer else 3)
                _add({
                    "name": name,
                    "lat": round(lat, 5),
                    "lon": round(lon, 5),
                    "siteType": "Placer Mine" if is_placer else ("Active Producer" if dev_stat == "Producer" else "Historic Mine / Prospect"),
                    "commodities": ", ".join(comms[:6]),
                    "depositType": dep_type,
                    "gradeNote": f"Ore: {ore}" if ore else "",
                    "status": dev_stat,
                    "source": "USGS MRDS",
                    "tier": tier,
                })

    print(f"[prospect:{st_up}] Historic mines & deposits: {len(mines):,}", flush=True)
    return mines


# ---------------------------------------------------------------------------
# Universal Bedrock Geology Loader (USGS SGMC for CONUS 48 + USGS AK Geology)
# ---------------------------------------------------------------------------

def classify_sgmc_generalize(generalize: str | None, lith_text: str | None, unit_name: str | None, unit_code: str | None) -> str:
    """Map USGS SGMC `GENERALIZE` + lithology fields cleanly to Outland's 6 visual lithClass buckets."""
    gen = (generalize or "").lower()
    if "ultramafic" in gen:
        return "ULTRAMAFIC"
    if "intrusive" in gen or "plutonic" in gen:
        return "IGNEOUS_INTRUSIVE"
    if "volcanic" in gen or "extrusive" in gen:
        return "IGNEOUS_VOLCANIC"
    if "metamorphic" in gen or "tectonite" in gen or "melange" in gen:
        return "METAMORPHIC"
    if "unconsolidated" in gen or "alluvi" in gen or "surficial" in gen or "glacial" in gen:
        return "ALLUVIAL_PLACER"
    return classify_lithology(lith_text, unit_name, unit_code)


def load_sgmc_geology_for_state(
    state_code: str,
    state_prep: Any,
    work_dir: Path,
    *,
    state_geom: Any = None,
) -> tuple[list[dict[str, Any]], list[Any], list[dict[str, Any]]]:
    """Download & parse USGS SGMC `{ST}.zip` (`{ST}_geol_poly.shp` + `{ST}_units.csv`) for any CONUS state."""
    st_up = state_code.strip().upper()
    url = SGMC_SHP_URL_TMPL.format(ST=st_up)
    zpath = _download_cached(url, work_dir / f"sgmc_{st_up}.zip")
    ext_dir = work_dir / f"sgmc_{st_up}"
    if not list(ext_dir.rglob("*_geol_poly.shp")):
        ext_dir.mkdir(parents=True, exist_ok=True)
        with zipfile.ZipFile(zpath) as zf:
            zf.extractall(ext_dir)

    # 1. Load `{ST}_units.csv` metadata lookup keyed by `unit_link`
    units_by_link: dict[str, dict[str, str]] = {}
    csv_files = list(ext_dir.rglob("*_units.csv"))
    if csv_files:
        with csv_files[0].open("r", encoding="utf-8", errors="replace") as fh:
            for row in csv.DictReader(fh):
                lk = (row.get("unit_link") or "").strip()
                if lk and lk not in units_by_link:
                    units_by_link[lk] = row

    # 2. Parse `{ST}_geol_poly.shp`
    shp = next(ext_dir.rglob("*_geol_poly.shp"))
    meta, _, geom_wkb, fields = pyogrio_raw.read(shp)
    fnames = list(meta["fields"])
    idx = {n.upper(): i for i, n in enumerate(fnames)}

    geology_features: list[dict[str, Any]] = []
    geo_geoms: list[Any] = []
    geo_props: list[dict[str, Any]] = []
    n_rows = len(fields[0]) if len(fields) > 0 else 0

    for i in range(n_rows):
        try:
            g = shapely_wkb.loads(geom_wkb[i])
        except Exception:
            continue
        raw_orig = str(fields[idx["ORIG_LABEL"]][i] if "ORIG_LABEL" in idx else "").strip()
        raw_sgmc = str(fields[idx["SGMC_LABEL"]][i] if "SGMC_LABEL" in idx else "").strip()
        ulink = str(fields[idx["UNIT_LINK"]][i] if "UNIT_LINK" in idx else "").strip()
        gen = str(fields[idx["GENERALIZE"]][i] if "GENERALIZE" in idx else "").strip()
        # Skip open-water polygons
        if raw_orig.lower() == "water" or gen.lower() == "water" or "water;" in ulink.lower():
            continue

        sg = clip_geom_to_state(g, state_geom, state_prep, simplify_tol=0.00022)
        if sg is None or sg.is_empty:
            continue

        ucode = decode_fgdc_geologic_code(raw_orig, sgmc_label=raw_sgmc)
        urow = units_by_link.get(ulink) or {}
        raw_uname = _NONE_ON_MAP_RE.sub("", str(urow.get("unit_name") or "")).strip()
        uname = sanitize_trail_text(raw_uname, max_len=110)
        uage = clean_geology_age(urow.get("unit_age"))
        if not uage:
            uage = infer_age_from_unit_code(ucode)
        rocks = [
            sanitize_trail_text(_NONE_ON_MAP_RE.sub("", str(urow.get(k) or "")), max_len=50)
            for k in ("rocktype1", "rocktype2", "rocktype3")
        ]
        rocks = [r for r in rocks if r]
        raw_desc = _NONE_ON_MAP_RE.sub("", str(urow.get("unitdesc") or "")).strip()
        first_sent = re.sub(r"\s+", " ", raw_desc).split(". ")[0].strip() if raw_desc else ""
        if rocks and first_sent:
            ulith = sanitize_trail_text(f"{', '.join(rocks[:3])} — {first_sent}", max_len=130)
        elif rocks:
            ulith = sanitize_trail_text(", ".join(rocks[:3]), max_len=130)
        else:
            ulith = sanitize_trail_text(first_sent or gen, max_len=130)

        # Fallback unitName to clean rock/lithology description whenever unitName is empty or equals unitCode
        if not uname or (ucode and uname.lower() == ucode.lower()) or (raw_orig and uname.lower() == raw_orig.lower()):
            rock_name = sanitize_trail_text(", ".join(r.title() for r in rocks[:3]), max_len=90) if rocks else ""
            if rock_name and (not ucode or rock_name.lower() != ucode.lower()):
                uname = rock_name
            elif ucode.lower() == "dam":
                uname = "Dam / Artificial Fill"
            else:
                gen_name = clean_generalize_unit_name(gen)
                if gen_name and (not ucode or gen_name.lower() != ucode.lower()):
                    uname = gen_name
                else:
                    uname = sanitize_trail_text(first_sent, max_len=90) or "Geologic Unit"

        lclass = classify_sgmc_generalize(gen, ulith, uname, ucode)
        pr = {
            "unitCode": ucode,
            "unitName": uname or "Geologic Unit",
            "age": uage,
            "lithology": ulith,
            "lithClass": lclass,
            "source": "USGS SGMC",
        }
        geo_geoms.append(sg)
        geo_props.append(pr)
        geology_features.append({"type": "Feature", "geometry": sg, "properties": pr})

    print(f"[prospect:{st_up}] Loaded {len(geology_features):,} USGS SGMC geology polygons", flush=True)
    return geology_features, geo_geoms, geo_props


def load_ak_usgs_geology(
    geol_geojsonl: Path,
    state_prep: Any,
    *,
    state_geom: Any = None,
) -> tuple[list[dict[str, Any]], list[Any], list[dict[str, Any]]]:
    """Load official USGS Geologic Map of Alaska (`Geologic_map_of_Alaska_FeatureLayer/FeatureServer/6`)."""
    geology_features: list[dict[str, Any]] = []
    geo_geoms: list[Any] = []
    geo_props: list[dict[str, Any]] = []
    for ft in iter_geojsonl(geol_geojsonl):
        try:
            g = shape(ft["geometry"])
        except Exception:
            continue
        p = ft.get("properties") or {}
        raw_legend = sanitize_trail_text(p.get("LEGEND"), max_len=180)
        legend_code = ""
        legend_desc = raw_legend
        if " - " in raw_legend:
            legend_code, legend_desc = [part.strip() for part in raw_legend.split(" - ", 1)]
        ucode = decode_fgdc_geologic_code(legend_code) if legend_code else decode_fgdc_geologic_code(p.get("STATE_LABEL"))
        uname = sanitize_trail_text(p.get("STATE_UNITNAME"), max_len=110) or sanitize_trail_text(legend_desc, max_len=110)
        if uname.lower() in ("water", "ice", "glacier", "icefield"):
            continue

        sg = clip_geom_to_state(g, state_geom, state_prep, is_ak=True, simplify_tol=0.0005)
        if sg is None or sg.is_empty:
            continue

        uage = clean_geology_age(p.get("AGE_RANGE")) or infer_age_from_unit_code(ucode)
        ulith = sanitize_trail_text(legend_desc, max_len=130)
        if not uname or (ucode and uname.lower() == ucode.lower()):
            uname = ulith or "Geologic Unit"
        lclass = classify_lithology(ulith, uname, ucode)
        pr = {
            "unitCode": ucode,
            "unitName": uname or "Geologic Unit",
            "age": uage,
            "lithology": ulith if ulith.lower() != uname.lower() else "",
            "lithClass": lclass,
            "source": "USGS AK Geology",
        }
        geo_geoms.append(sg)
        geo_props.append(pr)
        geology_features.append({"type": "Feature", "geometry": sg, "properties": pr})
    print(f"[prospect:AK] Loaded {len(geology_features):,} USGS AK Geology polygons (Western Hemisphere clipped)", flush=True)
    return geology_features, geo_geoms, geo_props


# ---------------------------------------------------------------------------
# State-Specific Mineral Lease & Alaska State Claim Adapters
# ---------------------------------------------------------------------------

def cluster_ak_state_claims(
    geojsonl_path: Path,
    state_prep: Any,
    *,
    state_geom: Any = None,
) -> tuple[list[dict[str, Any]], list[tuple[str, str, str, float, float]]]:
    """Cluster AK DNR Active State Mining Claims cleanly by TRS/geometry cell and index ALL into search."""
    clusters: dict[str, dict[str, Any]] = {}
    search_rows: list[tuple[str, str, str, float, float]] = []
    raw_count = 0

    for ft in iter_geojsonl(geojsonl_path):
        try:
            g = shape(ft["geometry"])
        except Exception:
            continue
        g = clip_geom_to_state(g, state_geom, state_prep, is_ak=True, simplify_tol=0.00012)
        if g is None or g.is_empty:
            continue
        pt = g.representative_point()
        raw_count += 1
        p = ft.get("properties") or {}
        cname = sanitize_trail_text(p.get("CLAIM_NAME") or p.get("CASE_ID"), max_len=80) or "AK State Claim"
        cid = sanitize_trail_text(p.get("CASE_ID"), max_len=32)
        owner = sanitize_trail_text(p.get("CSTMRNM"), max_len=70)
        mtrs = sanitize_trail_text(p.get("RFRNCMTRSC"), max_len=32)
        acres = 0.0
        try:
            acres = round(float(p.get("TOT_ACRES") or 0.0), 1)
        except Exception:
            pass
        mod_ms = p.get("DATE_ALF")
        mod_str = ""
        if isinstance(mod_ms, (int, float)) and abs(mod_ms) > 1e9:
            try:
                mod_str = datetime.datetime.fromtimestamp(mod_ms / 1000.0, tz=datetime.timezone.utc).strftime("%Y-%m-%d")
            except Exception:
                pass

        b = g.bounds
        key = f"{round(b[0],4)}_{round(b[1],4)}_{round(b[2],4)}_{round(b[3],4)}"
        if key not in clusters:
            clusters[key] = {
                "geom": g,
                "rep_pt": pt,
                "status": "ACTIVE",
                "claimCount": 0,
                "lodeCount": 0,
                "placerCount": 0,
                "millCount": 0,
                "tunnelCount": 0,
                "claimName": cname,
                "serialNo": cid,
                "claimType": f"AK State Claim ({owner})" if owner else "AK State Mining Claim",
                "sampleClaims": [],
                "recordAcres": acres,
                "plssLegal": mtrs,
                "modifiedDate": mod_str,
                "source": "AK DNR State Claims",
            }
        rec = clusters[key]
        rec["claimCount"] += 1
        if len(rec["sampleClaims"]) < 6:
            lbl = f"{cname} ({cid})" if cid and cid not in cname else cname
            if lbl not in rec["sampleClaims"]:
                rec["sampleClaims"].append(lbl)
        if mod_str and mod_str > rec["modifiedDate"]:
            rec["modifiedDate"] = mod_str

        # Index ALL AK DNR state claims (no 25k truncation cap!)
        if cname:
            sub = " • ".join(x for x in ("Active AK State Claim", owner, mtrs) if x)
            title = f"{cname} ({cid})" if cid and cid not in cname else cname
            search_rows.append((title, sub, "MINING_CLAIM", round(pt.y, 5), round(pt.x, 5)))

    cluster_list = list(clusters.values())
    print(f"[prospect:AK] Clustered AK DNR State Claims: {raw_count:,} raw -> {len(cluster_list):,} polygons (search={len(search_rows):,})", flush=True)
    return cluster_list, search_rows


def build_state_extra_features(
    state_code: str,
    extra_paths: dict[str, Path],
    state_prep: Any,
    assay_pts: list[Point],
    assay_recs: list[dict[str, Any]],
    assay_tree: STRtree | None,
    geo_geoms: list[Any],
    geo_props: list[dict[str, Any]],
    geo_tree: STRtree | None,
    dist_geoms: list[Any],
    dist_names: list[str],
    dist_tree: STRtree | None,
    mine_pts: list[Point],
    mine_recs: list[dict[str, Any]],
    mine_tree: STRtree | None,
    *,
    state_geom: Any = None,
) -> dict[str, Any]:
    """Convert harvested state-agency layers into unified Prospect features (leases, state claims, withdrawals)."""
    st = state_code.strip().lower()
    is_ak = st == "ak"
    lease_features: list[dict[str, Any]] = []
    extra_active_claims: list[dict[str, Any]] = []
    extra_withdrawals: list[dict[str, Any]] = []
    priority_search_rows: list[tuple[str, str, str, float, float]] = []
    claim_search_rows: list[tuple[str, str, str, float, float]] = []
    state_trust_count = 0
    active_state_lease_count = 0
    ak_state_claims_raw = 0

    def _enrich(g: Any, pt: Point) -> dict[str, Any]:
        return enrich_polygon_with_spatial_geology(
            g, pt, assay_pts, assay_recs, assay_tree,
            geo_geoms, geo_props, geo_tree,
            dist_geoms, dist_names, dist_tree,
            mine_pts, mine_recs, mine_tree,
        )

    def _clean_legal_str(raw_val: Any, max_len: int = 60) -> str:
        val = sanitize_trail_text(raw_val, max_len=max_len)
        return "" if val.strip().upper() in ("NONE", "NULL", "N/A") else val

    # --- UTAH (SITLA) ---
    if st == "ut":
        if "ut_sitla_mineral_own" in extra_paths:
            for ft in iter_geojsonl(extra_paths["ut_sitla_mineral_own"]):
                p = ft.get("properties") or {}
                if p.get("otherown") is not None and str(p.get("otherown")).strip() not in ("1", "1.0"):
                    continue
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, simplify_tol=0.00014)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                trs = clean_ut_trscombo(p.get("trscombo"))
                legal = _clean_legal_str(p.get("legalown"), max_len=60)
                county = sanitize_trail_text(p.get("countylabel"), max_len=40)
                acres = round(float(p.get("minownacres") or 0.0), 1)
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_METALLIFEROUS",
                        "leaseStatus": "AVAILABLE_STATE_TRUST",
                        "title": f"UT SITLA State Trust Minerals ({trs})" if trs else "UT SITLA State Trust Minerals",
                        "plssLegal": f"{trs} {legal}".strip(),
                        "county": county.title() if county else "",
                        "acres": acres,
                        "source": "UT SITLA",
                        **_enrich(g, pt),
                    },
                })
                state_trust_count += 1

        if "ut_sitla_mineral_contracts" in extra_paths:
            for ft in iter_geojsonl(extra_paths["ut_sitla_mineral_contracts"]):
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, simplify_tol=0.00012)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                p = ft.get("properties") or {}
                lbl = sanitize_trail_text(p.get("label") or p.get("leasegis"), max_len=36)
                lessee = sanitize_trail_text(p.get("customer_name"), max_len=90)
                comm = sanitize_trail_text(p.get("app_descr"), max_len=60)
                acres = round(float(p.get("lseacres") or 0.0), 1)
                title = f"UT SITLA Lease {lbl}" + (f" ({comm.title()})" if comm else "")
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_METALLIFEROUS",
                        "leaseStatus": "ACTIVE_LEASE",
                        "title": title,
                        "agreementNo": lbl,
                        "lessee": lessee,
                        "acres": acres,
                        "source": "UT SITLA",
                        **_enrich(g, pt),
                    },
                })
                active_state_lease_count += 1
                priority_search_rows.append((
                    title,
                    f"Active UT SITLA Lease • {lessee}" if lessee else "Active UT SITLA Mineral Lease",
                    "STATE_MINERAL_LEASE",
                    round(pt.y, 5),
                    round(pt.x, 5),
                ))

    # --- ARIZONA (ASLD) ---
    elif st == "az":
        if "az_asld_base_mineral" in extra_paths:
            for ft in iter_geojsonl(extra_paths["az_asld_base_mineral"]):
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, simplify_tol=0.00014)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                p = ft.get("properties") or {}
                twp = p.get("township")
                twpd = sanitize_trail_text(p.get("townshipdirection"), max_len=4)
                rng = p.get("range")
                rngd = sanitize_trail_text(p.get("rangedirection"), max_len=4)
                sec = p.get("section")
                trs = ""
                try:
                    if twp and rng and sec:
                        trs = f"T{int(float(twp))}{twpd} R{int(float(rng))}{rngd} Sec {int(float(sec))}"
                except Exception:
                    trs = ""
                legal = _clean_legal_str(p.get("legaldescription"), max_len=50)
                acres = round(float(p.get("acres") or p.get("gisacres") or 0.0), 1)
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_METALLIFEROUS",
                        "leaseStatus": "AVAILABLE_STATE_TRUST",
                        "title": f"AZ State Trust Minerals ({trs})" if trs else "AZ State Trust Minerals",
                        "plssLegal": f"{trs} {legal}".strip(),
                        "acres": acres,
                        "source": "AZ ASLD",
                        **_enrich(g, pt),
                    },
                })
                state_trust_count += 1

        if "az_asld_mineral_leases" in extra_paths:
            for ft in iter_geojsonl(extra_paths["az_asld_mineral_leases"]):
                p = ft.get("properties") or {}
                # Only real active leases have a non-empty agreement `name` (filters out 18,390 unleased base tracts!)
                agree = sanitize_trail_text(p.get("name"), max_len=40)
                if not agree:
                    continue
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, simplify_tol=0.00012)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                lessee = sanitize_trail_text(p.get("accountname"), max_len=90)
                twp = p.get("township")
                twpd = sanitize_trail_text(p.get("townshipdirection"), max_len=4)
                rng = p.get("range")
                rngd = sanitize_trail_text(p.get("rangedirection"), max_len=4)
                sec = p.get("section")
                trs = ""
                try:
                    if twp and rng and sec:
                        trs = f"T{int(float(twp))}{twpd} R{int(float(rng))}{rngd} Sec {int(float(sec))}"
                except Exception:
                    trs = ""
                legal = _clean_legal_str(p.get("legaldescription"), max_len=60)
                acres = round(float(p.get("acres") or p.get("gisacres") or 0.0), 1)
                title = f"AZ State Mineral Lease {agree}"
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_METALLIFEROUS",
                        "leaseStatus": "ACTIVE_LEASE",
                        "title": title,
                        "agreementNo": agree,
                        "lessee": lessee,
                        "plssLegal": f"{trs} {legal}".strip(),
                        "acres": acres,
                        "source": "AZ ASLD",
                        **_enrich(g, pt),
                    },
                })
                active_state_lease_count += 1
                priority_search_rows.append((
                    title,
                    f"Active AZ ASLD Mineral Lease • {lessee}" if lessee else "Active AZ ASLD Mineral Lease",
                    "STATE_MINERAL_LEASE",
                    round(pt.y, 5),
                    round(pt.x, 5),
                ))

    # --- NEW MEXICO (NM SLO Minerals Leases MapServer/1) ---
    elif st == "nm":
        if "nm_slo_active_leases" in extra_paths:
            for ft in iter_geojsonl(extra_paths["nm_slo_active_leases"]):
                p = ft.get("properties") or {}
                ltype = sanitize_trail_text(p.get("LEASE_TYPE"), max_len=50)
                if ltype.lower() in ("salt water disposal", "water"):
                    continue
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, simplify_tol=0.00014)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                agree = sanitize_trail_text(p.get("UNIQUEKEY"), max_len=40)
                lessee = sanitize_trail_text(p.get("OGRID_NAM"), max_len=90)
                acres = round(float(p.get("LSE_ACRG") or 0.0), 1)
                title = f"NM Mineral Lease {agree}" if agree else "NM State Mineral Lease"
                if ltype:
                    title = f"{title} ({ltype})"
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_METALLIFEROUS",
                        "leaseStatus": "ACTIVE_LEASE",
                        "title": title,
                        "agreementNo": agree,
                        "lessee": lessee,
                        "acres": acres,
                        "source": "NM SLO",
                        **_enrich(g, pt),
                    },
                })
                active_state_lease_count += 1
                priority_search_rows.append((
                    title,
                    f"Active NM SLO Mineral Lease • {lessee}" if lessee else "Active NM SLO Mineral Lease",
                    "STATE_MINERAL_LEASE",
                    round(pt.y, 5),
                    round(pt.x, 5),
                ))

    # --- IDAHO (ID IDL Endowment Lands Only) ---
    elif st == "id":
        if "id_idl_endowment" in extra_paths:
            for ft in iter_geojsonl(extra_paths["id_idl_endowment"]):
                p = ft.get("properties") or {}
                ownertype = str(p.get("OWNERTYPE") or "").strip()
                if ownertype and ownertype != "Beneficiary: IDL Endowment":
                    continue
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, simplify_tol=0.00014)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                pid = sanitize_trail_text(p.get("PARCELID"), max_len=36)
                desc = _clean_legal_str(p.get("SURF_ENDOWMENT_DESC"), max_len=70)
                acres = round(float(p.get("GISACRES") or p.get("L_ACRES") or 0.0), 1)
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_METALLIFEROUS",
                        "leaseStatus": "AVAILABLE_STATE_TRUST",
                        "title": f"ID State Endowment Tract ({pid})" if pid else "ID State Endowment Tract",
                        "tractId": pid,
                        "plssLegal": desc,
                        "acres": acres,
                        "source": "ID IDL Endowment",
                        **_enrich(g, pt),
                    },
                })
                state_trust_count += 1

    # --- ALASKA (AK DNR State Mining Claims, Leaseholds, Mineral Leases & Closing Order Polygons) ---
    elif st == "ak":
        if "ak_dnr_claims_active" in extra_paths:
            ak_clusters, ak_search = cluster_ak_state_claims(
                extra_paths["ak_dnr_claims_active"], state_prep, state_geom=state_geom
            )
            claim_search_rows.extend(ak_search)
            for c in ak_clusters:
                ak_state_claims_raw += c["claimCount"]
                enrich = _enrich(c["geom"], c["rep_pt"])
                extra_active_claims.append({
                    "type": "Feature",
                    "geometry": c["geom"],
                    "properties": {
                        "status": "ACTIVE",
                        "claimCount": c["claimCount"],
                        "lodeCount": 0,
                        "placerCount": 0,
                        "millCount": 0,
                        "tunnelCount": 0,
                        "claimName": c["claimName"],
                        "serialNo": c["serialNo"],
                        "claimType": c["claimType"],
                        "sampleClaims": " • ".join(c["sampleClaims"]),
                        "recordAcres": c["recordAcres"],
                        "plssLegal": c["plssLegal"],
                        "modifiedDate": c["modifiedDate"],
                        "source": "AK DNR State Claims",
                        **enrich,
                    },
                })

        if "ak_dnr_leasehold" in extra_paths:
            for ft in iter_geojsonl(extra_paths["ak_dnr_leasehold"]):
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, is_ak=True, simplify_tol=0.00025)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                p = ft.get("properties") or {}
                cid = sanitize_trail_text(p.get("CASE_ID"), max_len=32)
                lessee = sanitize_trail_text(p.get("CSTMRNM"), max_len=90)
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": "STATE_LEASEHOLD",
                        "leaseStatus": "ACTIVE_OPS",
                        "title": f"AK Leasehold Location ({cid})" if cid else "AK Leasehold Location",
                        "agreementNo": cid,
                        "lessee": lessee,
                        "source": "AK DNR",
                        **_enrich(g, pt),
                    },
                })

        if "ak_dnr_mineral_leases" in extra_paths:
            for ft in iter_geojsonl(extra_paths["ak_dnr_mineral_leases"]):
                try:
                    g = clip_geom_to_state(shape(ft["geometry"]), state_geom, state_prep, is_ak=True, simplify_tol=0.00025)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                pt = g.representative_point()
                p = ft.get("properties") or {}
                cid = sanitize_trail_text(p.get("CASE_ID"), max_len=32)
                lessee = sanitize_trail_text(p.get("CSTMRNM"), max_len=90)
                lbl = sanitize_trail_text(p.get("CTSCLABEL") or p.get("CSTYPDSCRP"), max_len=48)
                lkind = "STATE_OIL_GAS" if "O&G" in lbl.upper() or "OIL" in lbl.upper() else "STATE_METALLIFEROUS"
                title = f"AK State Lease ({cid})" if cid else "AK State Mineral Lease"
                lease_features.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "leaseKind": lkind,
                        "leaseStatus": "ACTIVE_LEASE",
                        "title": title,
                        "agreementNo": cid,
                        "lessee": lessee,
                        "source": "AK DNR",
                        **_enrich(g, pt),
                    },
                })
                active_state_lease_count += 1
                priority_search_rows.append((
                    title,
                    f"Active AK DNR Mineral Lease • {lessee}" if lessee else "Active AK DNR Mineral Lease",
                    "STATE_MINERAL_LEASE",
                    round(pt.y, 5),
                    round(pt.x, 5),
                ))

        if "ak_dnr_mineral_orders" in extra_paths:
            for ft in iter_geojsonl(extra_paths["ak_dnr_mineral_orders"]):
                p = ft.get("properties") or {}
                if str(p.get("LANDSTATUS") or "").strip().upper() != "CL":
                    continue
                try:
                    raw_g = shape(ft["geometry"])
                    g = extract_polygonal_geometry(raw_g if raw_g.is_valid else raw_g.buffer(0))
                    if g is None or g.is_empty:
                        continue
                    g = clip_geom_to_state(g, state_geom, state_prep, is_ak=True, simplify_tol=0.00025)
                    if g is None or g.is_empty:
                        continue
                except Exception:
                    continue
                cid = sanitize_trail_text(p.get("CASE_ID") or p.get("CTSCLABEL"), max_len=32)
                extra_withdrawals.append({
                    "type": "Feature",
                    "geometry": g,
                    "properties": {
                        "status": "WITHDRAWN",
                        "caseName": f"AK Mineral Closing Order ({cid})" if cid else "AK Mineral Closing Order",
                        "serialNo": cid,
                        "prodType": "Mineral Closing Order",
                        "acres": 0.0,
                        "source": "AK DNR Mineral Orders",
                    },
                })

    return {
        "leases": lease_features,
        "extra_active_claims": extra_active_claims,
        "extra_withdrawals": extra_withdrawals,
        "search_rows": priority_search_rows,
        "claim_search_rows": claim_search_rows,
        "state_trust_count": state_trust_count,
        "active_state_lease_count": active_state_lease_count,
        "ak_state_claims_raw": ak_state_claims_raw,
    }


# ---------------------------------------------------------------------------
# 50-State R2 Publisher & Live CDN Verifier
# ---------------------------------------------------------------------------

def manifest_r2_target_for_state(state_code: str) -> tuple[str, str]:
    """Return `(bucket, manifest_key)` matching Cloudflare Worker 50-state routing (`worker_play_billing.js:1386-1388`).

    - 15 live production states: `(outland-{st}-packs, "manifest.json")`
    - 35 expansion states: `("outland-35state-staging", "states/{st}/manifest.dropin.json")`
    """
    st = state_code.strip().lower()
    bucket, _ = r2_target_for_state(st, f"{st}_geology_mining.pmtiles")
    if st in PROD_15_STATES:
        return bucket, "manifest.json"
    return bucket, f"states/{st}/manifest.dropin.json"


def publish_state_prospect_to_r2(
    state_code: str,
    pmtiles_path: Path,
    search_db_path: Path,
    coverage: dict[str, int],
    *,
    verify_cdn: bool = True,
) -> dict[str, Any]:
    st = state_code.strip().lower()
    s3 = r2_sync.create_r2_client()
    pm_meta = upload_to_state_r2(pmtiles_path, st, verify_pmtiles=True, delete_local=False, client=s3)
    db_meta = upload_to_state_r2(search_db_path, st, verify_pmtiles=False, delete_local=False, client=s3)
    print(f"[r2:{st.upper()}] Uploaded {pm_meta['name']} ({pm_meta['sizeBytes']:,} B) & {db_meta['name']} ({db_meta['sizeBytes']:,} B)", flush=True)

    bucket, manifest_key = manifest_r2_target_for_state(st)
    raw_manifest = s3.get_object(Bucket=bucket, Key=manifest_key)["Body"].read().decode("utf-8")
    manifest = json.loads(raw_manifest)
    manifest["prospect"] = {
        "version": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d"),
        "coverage": coverage,
        "files": [
            {"name": pm_meta["name"], "sizeBytes": pm_meta["sizeBytes"], "sha256": pm_meta["sha256"]},
            {"name": db_meta["name"], "sizeBytes": db_meta["sizeBytes"], "sha256": db_meta["sha256"]},
        ],
    }
    manifest_bytes = (json.dumps(manifest, indent=2) + "\n").encode("utf-8")
    m_sha = hashlib.sha256(manifest_bytes).hexdigest()
    s3.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=manifest_bytes,
        ContentType="application/json; charset=utf-8",
        Metadata={"sha256": m_sha},
    )
    print(f"[r2:{st.upper()}] Updated r2://{bucket}/{manifest_key} with prospect section (sha256={m_sha[:16]}...)", flush=True)

    if verify_cdn:
        pm_url = f"https://packs.outlandmaps.com/{st}/{pm_meta['name']}"
        req = urllib.request.Request(pm_url, headers={**UA, "Range": "bytes=0-15"})
        with urllib.request.urlopen(req, timeout=25) as r:
            magic = r.read()[:7]
            if r.status not in (200, 206) or magic != b"PMTiles":
                raise RuntimeError(f"Live CDN verify failed for {pm_url}: status={r.status} magic={magic!r}")
        m_url = f"https://packs.outlandmaps.com/{st}/manifest.json"
        with urllib.request.urlopen(urllib.request.Request(m_url, headers=UA), timeout=25) as r:
            live_m = json.loads(r.read().decode("utf-8"))
            if not live_m.get("prospect", {}).get("files"):
                raise RuntimeError(f"Live CDN manifest missing prospect section at {m_url}")
        print(f"[cdn:{st.upper()}] Verified live zero-auth HTTP 206 PMTiles + manifest.json on packs.outlandmaps.com", flush=True)

    return {"pmtiles": pm_meta, "search_db": db_meta, "manifest_sha256": m_sha}


# ---------------------------------------------------------------------------
# Per-State Harvest & Build Orchestrator
# ---------------------------------------------------------------------------

async def harvest_state_arcgis_layers(
    state_code: str,
    bbox_str: str,
    work_dir: Path,
) -> dict[str, Path]:
    st = state_code.strip().lower()
    office = BLM_OFFICE_BY_STATE.get(st)
    specs: dict[str, dict[str, Any]] = {}

    if office:
        specs["blm_claims_active"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Mining_Claims_Not_Closed/FeatureServer/0",
            "where": f"CSE_NR LIKE '{office}%'",
            "bbox": bbox_str,
            "out_fields": "OBJECTID,CSE_NAME,BLM_PROD,CSE_NR,LEG_CSE_NR,CSE_DISP,CSE_META,RCRD_ACRS,Created,Modified",
            "concurrency": 8,
        }
        specs["blm_claims_closed"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Mining_Claims_Closed/FeatureServer/0",
            "where": f"CSE_NR LIKE '{office}%'",
            "bbox": bbox_str,
            "out_fields": "OBJECTID,CSE_NAME,BLM_PROD,CSE_NR,LEG_CSE_NR,CSE_DISP,CSE_META,RCRD_ACRS,Created,Modified",
            "concurrency": 6,
        }
        specs["blm_withdrawals"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Withdrawals/FeatureServer/1",
            "where": "1=1",
            "bbox": bbox_str,
            "out_fields": "*",
            "concurrency": 6,
        }
        specs["blm_notices"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Locatable_Notices/FeatureServer/0",
            "where": "1=1",
            "bbox": bbox_str,
            "out_fields": "*",
            "concurrency": 4,
        }
        specs["blm_plans_ops"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Locatable_Plans_Of_Operations/FeatureServer/0",
            "where": "1=1",
            "bbox": bbox_str,
            "out_fields": "*",
            "concurrency": 4,
        }
        specs["blm_non_energy_leasables"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Non_Energy_Leasables/FeatureServer/0",
            "where": "1=1",
            "bbox": bbox_str,
            "out_fields": "*",
            "concurrency": 4,
        }
        specs["blm_coal_cases"] = {
            "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Coal_Cases/FeatureServer/1",
            "where": "1=1",
            "bbox": bbox_str,
            "out_fields": "*",
            "concurrency": 4,
        }

    # Add state-specific mineral agencies (UT SITLA, AZ ASLD, NM SLO, ID IDL, AK DNR + AK USGS Geology)
    for k, v in STATE_EXTRA_ARCGIS.get(st, {}).items():
        specs[k] = {**v, "bbox": None}

    out_paths: dict[str, Path] = {}
    for name, spec in specs.items():
        out_file = work_dir / f"{name}.geojsonl"
        done_marker = work_dir / f"{name}.done.json"
        if done_marker.exists() and out_file.exists():
            info = json.loads(done_marker.read_text(encoding="utf-8"))
            print(f"[cache:{st.upper()}] {name}: {info.get('feature_count', 0):,} features", flush=True)
            out_paths[name] = out_file
            continue
        print(f"[harvest:{st.upper()}] {name} <- {spec['url']}", flush=True)
        try:
            stats = await harvest_arcgis_layer_async(
                layer_url=spec["url"],
                out_geojsonl=out_file,
                where=spec["where"],
                geometry_bbox=spec["bbox"],
                out_fields=spec["out_fields"],
                concurrency=spec["concurrency"],
                min_free_gb=5.0,
            )
            print(
                f"[harvest:{st.upper()}] {name}: {stats.feature_count:,} feats in {stats.elapsed_sec:.1f}s "
                f"(failed={stats.failed_slices}/{stats.total_slices})",
                flush=True,
            )
            done_marker.write_text(
                json.dumps({"feature_count": stats.feature_count, "elapsed_sec": round(stats.elapsed_sec, 2)}),
                encoding="utf-8",
            )
            out_paths[name] = out_file
        except Exception as ex:
            # Never fail an entire state build if a secondary optional state endpoint hiccups,
            # EXCEPT core BLM active claims which must succeed in Mining Law states.
            if name in ("blm_claims_active", "ak_usgs_geology"):
                raise
            print(f"[warn:{st.upper()}] Optional layer {name} failed ({ex}); continuing without it.", flush=True)
    return out_paths


def build_state_prospect(
    state_code: str,
    *,
    national_dir: Path = DEFAULT_NATIONAL_DIR,
    state_root: Path = DEFAULT_STATE_ROOT,
    publish: bool = False,
    cleanup_after_publish: bool = True,
) -> dict[str, Any]:
    st = state_code.strip().lower()
    if st not in STATE_NAMES:
        raise ValueError(f"Unknown US state code: {state_code!r}")

    # Montana keeps its flagship MBMG 1:100k DM3 + DNRC + DEQ + Yogo Sapphire builder
    if st == "mt":
        return build_montana_prospect(
            state_root / "mt",
            publish=publish,
            national_dir=national_dir,
            cleanup_after_publish=cleanup_after_publish,
        )

    t0 = time.monotonic()
    is_ak = st == "ak"
    national_dir.mkdir(parents=True, exist_ok=True)
    work_dir = state_root / st
    work_dir.mkdir(parents=True, exist_ok=True)

    usgs_files = ensure_usgs_bulk_files(national_dir)
    st_geom, state_prep, state_bbox, state_fips, state_name = load_state_boundary(st, national_dir)
    point_prep = prep(
        extract_polygonal_geometry(st_geom.buffer(0.01).intersection(AK_WEST_CLIP_BOX)) or st_geom
        if is_ak
        else st_geom.buffer(0.01)
    )
    bbox_str = f"{state_bbox[0]},{state_bbox[1]},{state_bbox[2]},{state_bbox[3]}"

    arcgis_files = asyncio.run(harvest_state_arcgis_layers(st, bbox_str, work_dir))

    # 1. Load USGS Lab Geochemistry Assays
    assay_recs = load_usgs_geochem_for_state(
        st, state_name, state_fips, state_bbox, point_prep,
        usgs_files["ngdbrock-tab.zip"], usgs_files["geochem.zip"],
    )
    assay_pts = [Point(r["lon"], r["lat"]) for r in assay_recs]
    assay_tree = STRtree(assay_pts) if assay_pts else None

    # 2. Load Historic Mines & Critical Mineral Deposits
    mine_recs = load_historic_mines_for_state(
        st, state_name, state_bbox, point_prep,
        usgs_files["mrds-csv.zip"],
        usgs_files["critical_mineral_deposits_v3.zip"],
        usgs_files["USGS_NMWI_v2_shapefiles.zip"],
        national_dir,
    )
    mine_pts = [Point(r["lon"], r["lat"]) for r in mine_recs]
    mine_tree = STRtree(mine_pts) if mine_pts else None

    # 3. Load Bedrock Geology (USGS SGMC for CONUS 48; USGS AK Geology for AK) — clipped strictly to state!
    if is_ak:
        geology_features, geo_geoms, geo_props = load_ak_usgs_geology(
            arcgis_files["ak_usgs_geology"], state_prep, state_geom=st_geom
        )
    elif st == "hi":
        geology_features, geo_geoms, geo_props = [], [], []
    else:
        geology_features, geo_geoms, geo_props = load_sgmc_geology_for_state(
            st, state_prep, work_dir, state_geom=st_geom
        )
    geo_tree = STRtree(geo_geoms) if geo_geoms else None

    district_features: list[dict[str, Any]] = []
    dist_geoms: list[Any] = []
    dist_names: list[str] = []
    dist_tree: STRtree | None = None

    priority_search_rows: list[tuple[str, str, str, float, float]] = []
    claim_search_rows: list[tuple[str, str, str, float, float]] = []

    # 4. BLM Federal Mining Claims (Active & Recently Closed — clipped strictly to state!)
    active_claim_features: list[dict[str, Any]] = []
    closed_claim_features: list[dict[str, Any]] = []
    raw_blm_active_total = 0

    if "blm_claims_active" in arcgis_files:
        active_clusters, active_search = cluster_blm_claims(
            arcgis_files["blm_claims_active"], "ACTIVE", state_prep, state_geom=st_geom, is_ak=is_ak
        )
        claim_search_rows.extend(active_search)
        for c in active_clusters:
            raw_blm_active_total += c["claimCount"]
            enrich = enrich_polygon_with_spatial_geology(
                c["geom"], c["rep_pt"], assay_pts, assay_recs, assay_tree,
                geo_geoms, geo_props, geo_tree, dist_geoms, dist_names, dist_tree,
                mine_pts, mine_recs, mine_tree,
            )
            active_claim_features.append({
                "type": "Feature",
                "geometry": c["geom"],
                "properties": {
                    "status": "ACTIVE",
                    "claimCount": c["claimCount"],
                    "lodeCount": c["lodeCount"],
                    "placerCount": c["placerCount"],
                    "millCount": c["millCount"],
                    "tunnelCount": c["tunnelCount"],
                    "claimName": c["claimName"],
                    "serialNo": c["serialNo"],
                    "claimType": c["claimType"],
                    "sampleClaims": " • ".join(c["sampleClaims"]),
                    "recordAcres": c["recordAcres"],
                    "plssLegal": c["plssLegal"],
                    "modifiedDate": c["modifiedDate"],
                    "source": "BLM MLRS",
                    **enrich,
                },
            })

    if "blm_claims_closed" in arcgis_files:
        closed_clusters, closed_search = cluster_blm_claims(
            arcgis_files["blm_claims_closed"], "CLOSED_RECENT", state_prep, state_geom=st_geom, is_ak=is_ak
        )
        claim_search_rows.extend(closed_search)
        for c in closed_clusters:
            enrich = enrich_polygon_with_spatial_geology(
                c["geom"], c["rep_pt"], assay_pts, assay_recs, assay_tree,
                geo_geoms, geo_props, geo_tree, dist_geoms, dist_names, dist_tree,
                mine_pts, mine_recs, mine_tree,
            )
            closed_claim_features.append({
                "type": "Feature",
                "geometry": c["geom"],
                "properties": {
                    "status": "CLOSED_RECENT",
                    "claimCount": c["claimCount"],
                    "lodeCount": c["lodeCount"],
                    "placerCount": c["placerCount"],
                    "claimName": c["claimName"],
                    "serialNo": c["serialNo"],
                    "claimType": c["claimType"],
                    "sampleClaims": " • ".join(c["sampleClaims"]),
                    "recordAcres": c["recordAcres"],
                    "plssLegal": c["plssLegal"],
                    "modifiedDate": c["modifiedDate"],
                    "source": "BLM MLRS (Closed Past 12 Mo)",
                    **enrich,
                },
            })

    # 5. True Federal Locatable-Mineral Withdrawals (clipped strictly to state!)
    withdrawal_features: list[dict[str, Any]] = []
    if "blm_withdrawals" in arcgis_files:
        for ft in iter_geojsonl(arcgis_files["blm_withdrawals"]):
            p = ft.get("properties") or {}
            if not is_true_locatable_mineral_withdrawal(p):
                continue
            try:
                g = clip_geom_to_state(shape(ft["geometry"]), st_geom, state_prep, is_ak=is_ak, simplify_tol=0.00018)
                if g is None or g.is_empty:
                    continue
            except Exception:
                continue
            raw_wname = p.get("CSE_NAME") or p.get("BLM_PROD") or "Federal Mineral Withdrawal"
            wname = sanitize_trail_text(raw_wname, max_len=90) or "Federal Mineral Withdrawal"
            if wname.isupper() and len(wname) > 8:
                wname = wname.title()
            serial = sanitize_trail_text(p.get("CSE_NR") or p.get("LEG_CSE_NR"), max_len=32)
            prod = sanitize_trail_text(p.get("BLM_PROD"), max_len=60) or "Withdrawal"
            acres = 0.0
            try:
                acres = round(float(p.get("RCRD_ACRS") or 0.0), 1)
            except Exception:
                pass
            withdrawal_features.append({
                "type": "Feature",
                "geometry": g,
                "properties": {
                    "status": "WITHDRAWN",
                    "caseName": wname,
                    "serialNo": serial,
                    "prodType": prod,
                    "acres": acres,
                    "source": "BLM MLRS Withdrawals",
                },
            })
    print(f"[prospect:{st.upper()}] True BLM locatable-mineral withdrawals: {len(withdrawal_features):,}", flush=True)

    # 6. BLM Federal Solid Leasables, Coal Cases, Notices & Plans of Operations (clipped strictly to state!)
    lease_features: list[dict[str, Any]] = []
    for key, lkind, lstat, lbl in (
        ("blm_notices", "BLM_NOTICE", "ACTIVE_OPS", "BLM Exploration Notice"),
        ("blm_plans_ops", "BLM_PLAN_OPS", "ACTIVE_OPS", "BLM Mining Plan of Operations"),
        ("blm_non_energy_leasables", "BLM_SOLID_LEASE", "ACTIVE_LEASE", "BLM Non-Energy Solid Mineral Lease"),
        ("blm_coal_cases", "BLM_COAL_LEASE", "ACTIVE_LEASE", "BLM Coal Case / Lease"),
    ):
        if key not in arcgis_files:
            continue
        for ft in iter_geojsonl(arcgis_files[key]):
            try:
                g = clip_geom_to_state(shape(ft["geometry"]), st_geom, state_prep, is_ak=is_ak, simplify_tol=0.00015)
                if g is None or g.is_empty:
                    continue
            except Exception:
                continue
            pt = g.representative_point()
            p = ft.get("properties") or {}
            cname = sanitize_trail_text(p.get("CSE_NAME") or p.get("BLM_PROD"), max_len=80) or lbl
            serial = sanitize_trail_text(p.get("CSE_NR") or p.get("LEG_CSE_NR"), max_len=32)
            acres = 0.0
            try:
                acres = round(float(p.get("RCRD_ACRS") or 0.0), 1)
            except Exception:
                pass
            enrich = enrich_polygon_with_spatial_geology(
                g, pt, assay_pts, assay_recs, assay_tree,
                geo_geoms, geo_props, geo_tree, dist_geoms, dist_names, dist_tree,
                mine_pts, mine_recs, mine_tree,
            )
            lease_features.append({
                "type": "Feature",
                "geometry": g,
                "properties": {
                    "leaseKind": lkind,
                    "leaseStatus": lstat,
                    "title": f"{cname} ({serial})" if serial else cname,
                    "agreementNo": serial,
                    "acres": acres,
                    "source": "BLM MLRS",
                    **enrich,
                },
            })

    # 7. State-Specific Mineral Trust Tracts, Active State Leases & AK State Mining Claims
    extras = build_state_extra_features(
        st, arcgis_files, state_prep,
        assay_pts, assay_recs, assay_tree,
        geo_geoms, geo_props, geo_tree,
        dist_geoms, dist_names, dist_tree,
        mine_pts, mine_recs, mine_tree,
        state_geom=st_geom,
    )
    lease_features.extend(extras["leases"])
    # Geometrically subtract active leases from AVAILABLE_STATE_TRUST and emit trust BEFORE active leases/ops
    lease_features = subtract_active_leases_from_trust(lease_features)
    final_state_trust_count = sum(
        1 for ft in lease_features if (ft.get("properties") or {}).get("leaseStatus") == "AVAILABLE_STATE_TRUST"
    )
    active_claim_features.extend(extras["extra_active_claims"])
    withdrawal_features.extend(extras["extra_withdrawals"])
    priority_search_rows.extend(extras["search_rows"])
    claim_search_rows.extend(extras["claim_search_rows"])
    total_raw_active = raw_blm_active_total + extras["ak_state_claims_raw"]

    # 8. Build Assay & Mine Point Features + Priority Search Rows (ALL historic mines ALWAYS indexed BEFORE claims!)
    assay_features: list[dict[str, Any]] = []
    for r in assay_recs:
        props = {
            "labId": r["lab_id"],
            "medium": r["medium"],
            "rockType": r["rock_type"],
            "date": r["date_str"],
            "source": r["source"],
            "topCommodity": r["top_comm"],
            "badge": r["badge"],
            "tier": r["tier"],
            "summary": r["summary"],
        }
        m = r["metrics"]
        for k_src, k_dst in (
            ("au_ppm", "auPpm"), ("ag_ppm", "agPpm"), ("cu_pct", "cuPct"), ("pb_pct", "pbPct"),
            ("zn_pct", "znPct"), ("mo_ppm", "moPpm"), ("pt_pd_ppb", "ptPdPpb"), ("fe_pct", "fePct"),
            ("ree_ppm", "reePpm"), ("cr_pct", "crPct"), ("ni_pct", "niPct"), ("li_ppm", "liPpm"), ("w_ppm", "wPpm"),
        ):
            rv = _safe_round_pos(m.get(k_src), 4)
            if rv is not None:
                props[k_dst] = rv
        assay_features.append({"type": "Feature", "geometry": Point(r["lon"], r["lat"]), "properties": props})
        if r["tier"] == 1 and r["badge"]:
            priority_search_rows.append((
                f"USGS Assay {r['badge']} ({r['lab_id']})",
                f"{r['medium']} • {r['summary']}",
                "USGS_ASSAY",
                r["lat"],
                r["lon"],
            ))

    mine_features: list[dict[str, Any]] = []
    for r in mine_recs:
        mine_features.append({
            "type": "Feature",
            "geometry": Point(r["lon"], r["lat"]),
            "properties": {
                "name": r["name"],
                "siteType": r["siteType"],
                "commodities": r["commodities"],
                "depositType": r["depositType"],
                "gradeNote": r["gradeNote"],
                "status": r["status"],
                "source": r["source"],
                "tier": r["tier"],
            },
        })
        kind = "CRITICAL_MINERAL" if r["source"] == "USGS Critical Minerals v3.0" else "HISTORIC_MINE"
        sub = " • ".join(p for p in (r["siteType"], r["commodities"], r["source"]) if p)
        priority_search_rows.append((r["name"], sub, kind, r["lat"], r["lon"]))

    # Always index ALL mines, active leases & tier-1 assays FIRST before BLM/state claim rows
    search_rows = priority_search_rows + claim_search_rows

    # 9. Compile PMTiles + Search/Spatial Assay SQLite DB
    out_dir = work_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)
    pmtiles_path = out_dir / f"{st}_geology_mining.pmtiles"
    search_db_path = out_dir / f"{st}_geology_mining_search.db"

    # Alaska spans >45° of longitude; z6-z11 keeps AK compact (~60-85 MB) while z6-z12 gives crisp 1.7m CONUS precision
    max_z = 11 if is_ak else 12
    pm_info = compile_prospect_pmtiles(
        {
            "mining_districts": district_features,
            "bedrock_geology": geology_features,
            "mineral_withdrawals": withdrawal_features,
            "mineral_leases": lease_features,
            "mining_claims_closed": closed_claim_features,
            "mining_claims_active": active_claim_features,
            "historic_mines": mine_features,
            "geochem_assays": assay_features,
        },
        pmtiles_path,
        min_zoom=6,
        max_zoom=max_z,
    )
    db_info = write_prospect_search_and_assay_db(search_db_path, search_rows, assay_recs)

    coverage = {
        "activeClaimClusters": len(active_claim_features),
        "activeClaimsTotal": total_raw_active,
        "closedClaimClusters": len(closed_claim_features),
        "withdrawalCount": len(withdrawal_features),
        "stateTrustTracts": final_state_trust_count,
        "activeStateLeases": extras["active_state_lease_count"],
        "geochemSamples": len(assay_recs),
        "historicMines": len(mine_recs),
        "geologyUnits": len(geology_features),
    }
    summary: dict[str, Any] = {
        "state": st,
        "elapsed_sec": round(time.monotonic() - t0, 1),
        "pmtiles_mb": round(pm_info["size_bytes"] / 1e6, 2),
        "bounds": pm_info["bounds"],
        "search_db_mb": round(search_db_path.stat().st_size / 1e6, 2),
        "coverage": coverage,
    }
    print(f"[prospect:{st.upper()}] BUILD SUMMARY ({summary['elapsed_sec']}s): {json.dumps(summary)}", flush=True)

    if publish:
        summary["r2"] = publish_state_prospect_to_r2(st, pmtiles_path, search_db_path, coverage, verify_cdn=True)
        if cleanup_after_publish:
            shutil.rmtree(work_dir, ignore_errors=True)
            print(f"[clean:{st.upper()}] Deleted temporary scratch {work_dir}", flush=True)

    return summary


def parse_state_list(raw: str) -> list[str]:
    key = raw.strip().lower()
    if key == "wave1":
        return list(WESTERN_WAVE_1)
    if key == "wave2":
        return list(WESTERN_WAVE_2)
    if key == "west":
        return list(WESTERN_WAVE_1) + list(WESTERN_WAVE_2)
    if key == "all50":
        return list(ALL_50_STATES)
    out = []
    for tok in raw.split(","):
        s = tok.strip().lower()
        if s:
            if s not in STATE_NAMES:
                raise ValueError(f"Unknown state code: {s!r}")
            out.append(s)
    return out


def main() -> int:
    ap = argparse.ArgumentParser(description="Generalized 50-state Prospect Mode builder & R2 publisher.")
    ap.add_argument("--states", required=True, help="Comma-separated state codes (e.g. id,wy,co) or preset: wave1, wave2, west, all50")
    ap.add_argument("--national-dir", type=Path, default=DEFAULT_NATIONAL_DIR)
    ap.add_argument("--state-root", type=Path, default=DEFAULT_STATE_ROOT)
    ap.add_argument("--publish", action="store_true", help="Upload to R2, update state manifest.json, and verify live CDN")
    ap.add_argument("--keep-work", action="store_true", help="Keep per-state scratch directory after publishing")
    args = ap.parse_args()

    states = parse_state_list(args.states)
    results = []
    for st in states:
        print(f"\n==================== PROSPECT BUILD: {st.upper()} ({STATE_NAMES[st]}) ====================", flush=True)
        res = build_state_prospect(
            st,
            national_dir=args.national_dir,
            state_root=args.state_root,
            publish=args.publish,
            cleanup_after_publish=not args.keep_work,
        )
        results.append(res)
    print("\n==================== ALL REQUESTED STATES COMPLETE ====================")
    print(json.dumps(results, indent=2), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
