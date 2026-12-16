"""50-State Public-Domain / Non-ODbL Trails & Riding Destinations Builder (`{st}_trails_gov.*`).

Produces 100% ODbL-free vector PMTiles v3 (z7–z14) and SQLite FTS5 search DBs for all 50 US states:
- `mtb_trails` (LineString): USFS NFS Trails (`TRAIL_TYPE='TERRA'` & `bikeLegal=True`) + BLM GTLF L4
  non-motorized bike-legal + BLM Top MTB (URL-stripped) + NPS whitelisted bike-legal unpaved trails,
  all hard-clipped against NWPS Wilderness polygons with zero fabricated difficulty ratings.
- `ohv_trails` (LineString): USFS MVUM Roads + Trails (`schema.normalize_mvum_feature`, 5 canonical
  vehicle classes + 14 seasonal date windows) + BLM National GTLF motorized routes (L0–L3, ~143.6k
  routes mapped cleanly to the exact same 5 vehicle classes), hard-clipped against NWPS Wilderness.
- `ohv_open_areas` (Polygon): BLM National OHV Designated Open Areas / Dunes / Scramble Areas.
- `riding_destinations` (Point): Curated `ohv_parks_directory.json` (257 POIs across all 50 states,
  explicit `accessType` & `feeNote`, entrance POIs only) + USFS INFRA/RecOpportunities Sites +
  RIDB Recreation.gov Facilities (with `PermittedEquipment` trailer/RV lengths) + BLM Recreation Sites.
- `{st}_trails_gov_search.db`: Exact `{st}_search.db` FTS5 DDL (`places` + `places_fts`),
  verified `PRAGMA integrity_check == ok`.

Strict legal/safety gates:
- ZERO ODbL / OpenStreetMap data anywhere.
- ZERO banned agencies/datasets (CA State Parks lines, MN DNR lines, ID IDPR lines, VA DCR,
  stale 2019 CO CPW, WV Hatfield-McCoy lines, OKDOT, IA ISU GISF, MA DCR ORV fire roads,
  NY MAPPWD, MD STATUS=5, AK RS 2477, mine shafts/adits).
- Hard disk-space guard (>= 20 GB free) and immediate cleanup after verified live R2 upload.
"""

from __future__ import annotations

import argparse
import asyncio
import concurrent.futures
import csv
import html
import io
import json
import math
import re
import shutil
import struct
import time
import zipfile
from pathlib import Path
from typing import Any, Iterator

import pyogrio
import shapely
from shapely.geometry import Point, mapping, shape
from shapely.ops import unary_union
from shapely.prepared import prep
from shapely.strtree import STRtree

from pipeline.core.arcgis_fast import harvest_arcgis_layer_async
from pipeline.core.config import PROJECT_ROOT, get_free_disk_gb
from pipeline.core.download import download_file_async
from pipeline.core.national_bulk import _is_geographic_lonlat_crs, _make_reprojectors, _open_vector_source_path
from pipeline.core.schema import (
    approx_centroid,
    clean_str,
    geodesic_length_miles,
    get_prop_ci,
    normalize_mvum_feature,
    normalize_trail_feature,
)
from pipeline.orchestrator import r2_sync
from pipeline.trails_rec.common_trails import (
    ALL_50_STATES,
    CANONICAL_DESTINATION_CATEGORIES,
    CANONICAL_VEHICLE_CLASSES,
    CATEGORY_TO_SEARCH_KIND,
    DEFAULT_STATS_DIR,
    MIN_SAFE_FREE_GB,
    STATE_COVERAGE_TIERS,
    STATE_NAME_TO_CODE,
    STATE_NAMES,
    clip_out_wilderness_line,
    compile_trails_pmtiles,
    ensure_free_disk,
    is_excluded_admin_office_poi,
    is_excluded_mtb_trail,
    is_excluded_ohv_staging_poi,
    is_excluded_ohv_trail,
    is_generic_unnamed_poi,
    is_horse_only_trailhead,
    is_in_hi_closed_nw_islands,
    load_nwps_wilderness_geoms,
    load_state_polygons_50,
    load_strict_bike_ban_geoms,
    sanitize_trail_text,
    upload_to_state_r2,
    write_state_stats_json,
    write_trails_search_db,
)

# ---------------------------------------------------------------------------
# Authoritative Public-Domain Federal Source URLs
# ---------------------------------------------------------------------------

USFS_BULK_URLS: dict[str, str] = {
    "Trans_Trail_NFS_Publish.gdb.zip": "https://data.fs.usda.gov/geodata/edw/edw_resources/fc/Trans_Trail_NFS_Publish.gdb.zip",
    "Trans_MVUM_Road.gdb.zip": "https://data.fs.usda.gov/geodata/edw/edw_resources/fc/Trans_MVUM_Road.gdb.zip",
    "Trans_MVUM_Trail.gdb.zip": "https://data.fs.usda.gov/geodata/edw/edw_resources/fc/Trans_MVUM_Trail.gdb.zip",
    "Rec_Infra_RecSite.gdb.zip": "https://data.fs.usda.gov/geodata/edw/edw_resources/fc/Rec_Infra_RecSite.gdb.zip",
    "Rec_RecOpportunities.gdb.zip": "https://data.fs.usda.gov/geodata/edw/edw_resources/fc/Rec_RecOpportunities.gdb.zip",
}

RIDB_BULK_URL = "https://ridb.recreation.gov/downloads/RIDBFullExport_V1_CSV.zip"

BLM_REST_SOURCES: dict[str, dict[str, Any]] = {
    "blm_gtlf_roads_open": {
        "url": "https://services1.arcgis.com/KbxwQRRfWyEYLgp4/arcgis/rest/services/BLM_Natl_GTLF_Public_Motorized_Roads/FeatureServer/3",
        "fallback_url": "https://gis.blm.gov/arcgis/rest/services/transportation/BLM_Natl_GTLF_Public_Display/MapServer/0",
        "out_fields": "OBJECTID,ADMIN_ST,ROUTE_PRMRY_NM,ROUTE_PLAN_ID,FAMS_ID,PLAN_ASSET_CLASS,PLAN_OHV_ROUTE_DSGNTN,OHV_ROUTE_DSGNTN_LIM,OHV_DSGNTN_LIM_EXPLAIN,PLAN_MODE_TRNSPRT,PLAN_ALLOW_MODE_TRNSPRT,PLAN_SEASON_RSTRCT_CODE,OBSRVE_SRFCE_TYPE,OBSRVE_ROUTE_USE_CLASS,GIS_MILES,BLM_MILES",
        "where": "1=1",
    },
    "blm_gtlf_roads_limited": {
        "url": "https://services1.arcgis.com/KbxwQRRfWyEYLgp4/arcgis/rest/services/BLM_Natl_GTLF_Limited_Public_Motorized_Roads/FeatureServer/0",
        "fallback_url": "https://gis.blm.gov/arcgis/rest/services/transportation/BLM_Natl_GTLF_Public_Display/MapServer/1",
        "out_fields": "OBJECTID,ADMIN_ST,ROUTE_PRMRY_NM,ROUTE_PLAN_ID,FAMS_ID,PLAN_ASSET_CLASS,PLAN_OHV_ROUTE_DSGNTN,OHV_ROUTE_DSGNTN_LIM,OHV_DSGNTN_LIM_EXPLAIN,PLAN_MODE_TRNSPRT,PLAN_ALLOW_MODE_TRNSPRT,PLAN_SEASON_RSTRCT_CODE,OBSRVE_SRFCE_TYPE,OBSRVE_ROUTE_USE_CLASS,GIS_MILES,BLM_MILES",
        "where": "1=1",
    },
    "blm_gtlf_trails_open": {
        "url": "https://services1.arcgis.com/KbxwQRRfWyEYLgp4/arcgis/rest/services/BLM_Natl_GTLF_Public_Motorized_Trails/FeatureServer/4",
        "fallback_url": "https://gis.blm.gov/arcgis/rest/services/transportation/BLM_Natl_GTLF_Public_Display/MapServer/2",
        "out_fields": "OBJECTID,ADMIN_ST,ROUTE_PRMRY_NM,ROUTE_PLAN_ID,FAMS_ID,PLAN_ASSET_CLASS,PLAN_OHV_ROUTE_DSGNTN,OHV_ROUTE_DSGNTN_LIM,OHV_DSGNTN_LIM_EXPLAIN,PLAN_MODE_TRNSPRT,PLAN_ALLOW_MODE_TRNSPRT,PLAN_SEASON_RSTRCT_CODE,OBSRVE_SRFCE_TYPE,OBSRVE_ROUTE_USE_CLASS,GIS_MILES,BLM_MILES",
        "where": "1=1",
    },
    "blm_gtlf_trails_limited": {
        "url": "https://services1.arcgis.com/KbxwQRRfWyEYLgp4/arcgis/rest/services/BLM_Natl_GTLF_Limited_Public_Motorized_Trails/FeatureServer/1",
        "fallback_url": "https://gis.blm.gov/arcgis/rest/services/transportation/BLM_Natl_GTLF_Public_Display/MapServer/3",
        "out_fields": "OBJECTID,ADMIN_ST,ROUTE_PRMRY_NM,ROUTE_PLAN_ID,FAMS_ID,PLAN_ASSET_CLASS,PLAN_OHV_ROUTE_DSGNTN,OHV_ROUTE_DSGNTN_LIM,OHV_DSGNTN_LIM_EXPLAIN,PLAN_MODE_TRNSPRT,PLAN_ALLOW_MODE_TRNSPRT,PLAN_SEASON_RSTRCT_CODE,OBSRVE_SRFCE_TYPE,OBSRVE_ROUTE_USE_CLASS,GIS_MILES,BLM_MILES",
        "where": "1=1",
    },
    "blm_gtlf_nonmot_bike": {
        "url": "https://gis.blm.gov/arcgis/rest/services/transportation/BLM_Natl_GTLF_Public_Display/MapServer/4",
        "out_fields": "OBJECTID,ADMIN_ST,ROUTE_PRMRY_NM,ROUTE_PLAN_ID,PLAN_ASSET_CLASS,PLAN_OHV_ROUTE_DSGNTN,OHV_ROUTE_DSGNTN_LIM,OHV_DSGNTN_LIM_EXPLAIN,PLAN_MODE_TRNSPRT,PLAN_ALLOW_MODE_TRNSPRT,PLAN_ACCESS_RSTRCT,PLAN_SEASON_RSTRCT_CODE,OBSRVE_SRFCE_TYPE,GIS_MILES",
        "where": "1=1",
    },
    "blm_top_mtb_lines": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation/MapServer/5",
        "out_fields": "OBJECTID,ROUTE_PRMRY_NM,UNIT_NAME,PLAN_ASSET_CLASS,GIS_MILES",
        "where": "1=1",
    },
    "blm_ohv_open_areas": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation/MapServer/9",
        "out_fields": "OBJECTID,FET_TYPE,FET_SUBTYPE,FET_NAME,ADMIN_ST,GIS_ACRES,DESCRIPTION,UNIT_NAME",
        "where": "FET_TYPE=3",
    },
    "blm_rec_ohv_pts": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation_Sites_Facilities/MapServer/6",
        "out_fields": "OBJECTID,RecAreaID,RecAreaName,RecAreaDescription,RecAreaFeeDescription,StayLimit,Keywords,State",
        "where": "1=1",
    },
    "blm_rec_trailheads": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation_Sites_Facilities/MapServer/7",
        "out_fields": "OBJECTID,RecAreaID,RecAreaName,RecAreaDescription,RecAreaFeeDescription,StayLimit,Keywords,State",
        "where": "1=1",
    },
    "blm_rec_camping": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation_Sites_Facilities/MapServer/2",
        "out_fields": "OBJECTID,RecAreaID,RecAreaName,RecAreaDescription,RecAreaFeeDescription,StayLimit,Keywords,State",
        "where": "1=1",
    },
    "blm_rec_mtb_pts": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation/MapServer/4",
        "out_fields": "OBJECTID,MBT_NAME,Descriptio,Label",
        "where": "1=1",
    },
    "blm_rec_featured": {
        "url": "https://gis.blm.gov/arcgis/rest/services/recreation/BLM_Natl_Recreation/MapServer/12",
        "out_fields": "OBJECTID,RecSiteName,FeatureType,FeaturedActivity,ContactState,RecSiteFee,Description,RecSiteSeason",
        "where": "1=1",
    },
    "nps_bike_trails": {
        "url": "https://mapservices.nps.gov/arcgis/rest/services/NationalDatasets/NPS_Public_Trails/MapServer/0",
        "out_fields": "OBJECTID,TRLNAME,TRLALTNAME,MAPLABEL,TRLSTATUS,TRLSURFACE,TRLTYPE,TRLCLASS,TRLUSE,PUBLICDISPLAY,UNITNAME,UNITCODE,OPENTOPUBLIC",
        "where": "TRLUSE LIKE '%Bicycle%'",
    },
}

DEFAULT_OHV_DIRECTORY_PATH = Path(__file__).resolve().parent / "ohv_parks_directory.json"
DEFAULT_CACHE_DIR = PROJECT_ROOT / "runs" / "scratch" / "trails_gov_cache"
DEFAULT_NAT_OUT_DIR = PROJECT_ROOT / "runs" / "scratch" / "nat_out"

# ---------------------------------------------------------------------------
# Strict Legal & Hazard Exclusions
# ---------------------------------------------------------------------------

_ODBL_FORBIDDEN_RE = re.compile(r"\b(odbl|openstreetmap|osm|geofabrik)\b", re.IGNORECASE)

_BANNED_LINE_SOURCE_TOKENS: tuple[str, ...] = (
    "ca_csp", "california state parks", "ca state parks", "recreationalroutes",
    "mn_dnr", "mndnr", "trans_ohv_trails_mn", "minnesota dnr",
    "idpr", "idaho_recreation_trails", "idaho dept of parks",
    "vdcr", "va_dcr", "virginia dcr",
    "cpwadmindata", "cotrex", "co_cpw", "colorado parks and wildlife",
    "hatfield-mccoy", "hatfield mccoy", "trailsheaven",
    "okdot", "isu gisf", "isugisf",
    "mappwd", "rs 2477", "rs2477", "ma dcr orv",
)

_MINE_HAZARD_RE = re.compile(
    r"\b(mine\s*shaft|mineshaft|mine\s*adit|adit\b|abandoned\s*mine|prospect\s*pit|tailings\s*shaft)\b",
    re.IGNORECASE,
)

_PAVED_SURFACE_TOKENS: tuple[str, ...] = (
    "ASPHALT", "CONCRETE", "PAVED", "BITUMINOUS", "BRICK", "PAVER", "SOLID SURFACE",
)

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_THIRD_PARTY_URL_RE = re.compile(
    r"https?://[^\s]*?(mtbproject|trailforks|alltrails|onxmaps|singletracks|gaiagps|thedyrt|hipcamp|ioverlander)[^\s]*",
    re.IGNORECASE,
)


def strip_clean_text(raw: Any, max_len: int = 200) -> str:
    s = sanitize_trail_text(raw, max_len=0)
    if not s:
        return ""
    s = html.unescape(s)
    s = _HTML_TAG_RE.sub(" ", s)
    s = _THIRD_PARTY_URL_RE.sub("", s)
    return sanitize_trail_text(s, max_len=max_len)


def is_mine_hazard(name: str, description: str = "") -> bool:
    return bool(_MINE_HAZARD_RE.search(f"{name} {description}"))


def is_banned_gov_feature(layer_name: str, props: dict[str, Any]) -> bool:
    """Return True if a feature violates ODbL isolation, banned-agency rules, or mine-hazard rules."""
    lic = str(props.get("sourceLicense") or "")
    src = str(props.get("source") or "")
    agency = str(props.get("agency") or "")
    operator = str(props.get("operator") or "")
    name = str(props.get("name") or "")
    desc = str(props.get("description") or "")

    # 1. Zero ODbL / OpenStreetMap contamination in gov packs
    if _ODBL_FORBIDDEN_RE.search(f"{lic} {src} {agency}"):
        return True

    # 2. Zero mine shafts / adits
    if is_mine_hazard(name, desc):
        return True

    # 3. Line layers (`mtb_trails`, `ohv_trails`) must NEVER contain banned/restricted agencies or private trail lines
    if layer_name in ("mtb_trails", "ohv_trails"):
        blob = f"{src} {agency} {operator} {name} {props.get('trailSystem', '')} {props.get('permitNote', '')}".lower()
        if any(tok in blob for tok in _BANNED_LINE_SOURCE_TOKENS):
            return True
        if str(props.get("status") or "").strip() == "5":
            return True

    return False


def parse_usfs_grade_pct(raw_grade: Any) -> float | None:
    """Parse USFS `TYPICAL_TRAIL_GRADE` (e.g., `TG04 - 8-12%`, `TG05 - +12-20%`, `>20%`) -> max grade %."""
    s = clean_str(raw_grade)
    if not s:
        return None
    up = s.upper()
    # Strip leading USFS code prefix like "TG04 - " so digits in "TG04" aren't parsed as a percentage range
    body = re.sub(r"^TG\d+\s*[-–:]\s*", "", up).strip()
    # Look for explicit numeric range like 8-12% or +12-20%
    m_rng = re.search(r"(\d+(?:\.\d+)?)\s*[-–]\s*(\d+(?:\.\d+)?)\s*%?", body)
    if m_rng:
        hi = float(m_rng.group(2))
        if 0 < hi <= 60:
            return round(hi, 1)
    # Look for >20% / +20%
    m_gt = re.search(r"[>+]\s*(\d+(?:\.\d+)?)\s*%", body)
    if m_gt:
        val = float(m_gt.group(1))
        if 0 < val <= 60:
            return round(val + 5.0 if ">" in m_gt.group(0) else val, 1)
    m_single = re.search(r"(\d+(?:\.\d+)?)\s*%", body)
    if m_single:
        val = float(m_single.group(1))
        if 0 < val <= 60:
            return round(val, 1)
    # Fallback to standard USFS TG codes
    tg_map = {
        "TG01": 5.0,
        "TG02": 8.0,
        "TG03": 10.0,
        "TG04": 12.0,
        "TG05": 20.0,
        "TG06": 25.0,
    }
    for code, pct in tg_map.items():
        if code in up:
            return pct
    return None


def _clean_surface_label(raw: Any) -> str:
    s = clean_str(raw)
    if not s:
        return ""
    up = s.upper()
    if "NATIVE" in up or up == "NAT":
        return "Native Dirt"
    if "IMPROVED" in up or up == "IMP":
        return "Improved Dirt"
    if "AGG" in up or "GRAVEL" in up or "CRUSH" in up:
        return "Gravel / Aggregate"
    if "ROCK" in up or "SLICKROCK" in up or "STONE" in up:
        return "Rock"
    if "SAND" in up:
        return "Sand"
    if "SNOW" in up:
        return "Snow"
    if any(tok in up for tok in _PAVED_SURFACE_TOKENS):
        return "Paved"
    return s.title() if s.isupper() else s


def _is_paved_surface(raw: Any) -> bool:
    s = (clean_str(raw) or "").upper()
    return any(tok in s for tok in _PAVED_SURFACE_TOKENS)


# ---------------------------------------------------------------------------
# Layer 1: `mtb_trails` Normalizers (USFS + BLM GTLF L4 + BLM Top MTB + NPS)
# ---------------------------------------------------------------------------

def _approx_line_miles(shp: Any) -> float:
    """Fast WGS84 approximate length in miles using mid-latitude cosine scaling (~100x faster than Python haversine)."""
    b = shp.bounds
    mid_lat = (b[1] + b[3]) * 0.5
    cos_lat = max(0.05, math.cos(math.radians(mid_lat)))
    # Convert lon degrees to ~equatorial scale if needed; simple fast approx via bounds or Shapely length
    # Exact-enough within ~1-2% for short segments:
    gtype = shp.geom_type
    lines = [shp] if gtype == "LineString" else (list(shp.geoms) if gtype == "MultiLineString" else [])
    total = 0.0
    deg_lat_mi = 69.054
    deg_lon_mi = 69.172 * cos_lat
    for ln in lines:
        coords = ln.coords
        n = len(coords)
        if n < 2:
            continue
        x0, y0 = coords[0][0], coords[0][1]
        for i in range(1, n):
            x1, y1 = coords[i][0], coords[i][1]
            dx = (x1 - x0) * deg_lon_mi
            dy = (y1 - y0) * deg_lat_mi
            total += math.hypot(dx, dy)
            x0, y0 = x1, y1
    return round(total, 2)


def _iter_gdb_shapely_fast(
    src_path: Path,
    *,
    scratch_dir: Path,
    batch_size: int = 25_000,
) -> Iterator[tuple[Any, dict[str, Any]]]:
    """Stream `(shapely_geom_4326, props)` in vectorized C-speed, cleanly skipping nonlinear WKB curves."""
    ds_path, cleanup_dir = _open_vector_source_path(src_path, scratch_dir)
    try:
        layers = pyogrio.list_layers(ds_path)
        spatial = [str(row[0]) for row in layers if row[1] not in (None, "None", "")]
        layer = spatial[0] if spatial else str(layers[0][0])
        info = pyogrio.read_info(ds_path, layer=layer)
        src_crs = info.get("crs")
        needs_reproject = not _is_geographic_lonlat_crs(src_crs)
        batch_reproj, row_reproj = _make_reprojectors(str(src_crs)) if needs_reproject else (None, None)

        with pyogrio.open_arrow(ds_path, layer=layer, batch_size=batch_size, use_pyarrow=True) as (meta, reader):
            gcol = meta.get("geometry_name") or "wkb_geometry"
            if gcol not in reader.schema.names:
                for cand in ("wkb_geometry", "geometry", "SHAPE", "geom"):
                    if cand in reader.schema.names:
                        gcol = cand
                        break
            pcols = [c for c in reader.schema.names if c != gcol]

            for batch in reader:
                wkbs = batch[gcol].to_pylist()
                py_cols = {c: batch[c].to_pylist() for c in pcols}
                lin_idxs: list[int] = []
                lin_wkbs: list[bytes] = []
                for i, w in enumerate(wkbs):
                    if not w or len(w) < 5:
                        continue
                    gt = struct.unpack_from("<I" if w[0] == 1 else ">I", w, 1)[0] & 0xFFFF
                    if (gt % 1000) in (1, 2, 3, 4, 5, 6):
                        lin_idxs.append(i)
                        lin_wkbs.append(w)
                if not lin_wkbs:
                    continue
                geoms = shapely.force_2d(shapely.from_wkb(lin_wkbs, on_invalid="ignore"))
                if batch_reproj is not None:
                    geoms = batch_reproj(geoms)
                elif row_reproj is not None:
                    geoms = [row_reproj(g) if (g is not None and not g.is_empty) else None for g in geoms]
                for pos, orig_i in enumerate(lin_idxs):
                    shp = geoms[pos]
                    if shp is None or shp.is_empty:
                        continue
                    props = {c: py_cols[c][orig_i] for c in pcols if py_cols[c][orig_i] is not None}
                    yield shp, props
    finally:
        if cleanup_dir and cleanup_dir.exists():
            shutil.rmtree(cleanup_dir, ignore_errors=True)


def normalize_usfs_mtb_feature(
    feat: dict[str, Any],
    *,
    state_code: str,
    forest_name_map: dict[str, str] | None = None,
    wilderness_geoms: list[Any] = (),
    wilderness_tree: STRtree | None = None,
    geom_shp: Any | None = None,
) -> dict[str, Any] | None:
    """Normalize USFS NFS trail into `mtb_trails` (strict TERRA + bikeLegal + non-Wilderness)."""
    raw_p = feat.get("properties") or {}
    # Fast pre-filter before doing geometry work
    raw_tt = clean_str(get_prop_ci(raw_p, "TRAIL_TYPE", "trail_type", "trailType"))
    if raw_tt is not None and raw_tt.upper() != "TERRA":
        return None
    sma = (clean_str(get_prop_ci(raw_p, "SPECIAL_MGMT_AREA")) or "").upper()
    if "WILDERNESS" in sma and "STUDY" not in sma:
        return None

    # W3L3-01 / W3L2-02: USFS `BICYCLE_ACCPT_DISC` means "Accepted / Discouraged" (defaulting on
    # hiking, horse, hunter-walking, boardwalk, canoe-portage, snowmobile & AT segments!).
    # Reject trails that ONLY carry BICYCLE_ACCPT_DISC without explicit BICYCLE_MANAGED / BICYCLE_ACCPT / BICYCLE_ALLOWED.
    has_bike_managed = bool(clean_str(get_prop_ci(raw_p, "BICYCLE_MANAGED", "bicycle_managed")))
    has_bike_accpt = bool(clean_str(get_prop_ci(raw_p, "BICYCLE_ACCPT", "bicycle_accpt")))
    has_bike_disc = bool(clean_str(get_prop_ci(raw_p, "BICYCLE_ACCPT_DISC", "bicycle_accpt_disc")))
    has_bike_allowed = bool(clean_str(get_prop_ci(raw_p, "BICYCLE_ALLOWED", "bicycle_allowed", "bicycleAllowed")))
    if has_bike_disc and not (has_bike_managed or has_bike_accpt or has_bike_allowed):
        return None

    dummy_feat = {"type": "Feature", "geometry": feat.get("geometry") or {"type": "Point", "coordinates": [0, 0]}, "properties": raw_p}
    norm = normalize_trail_feature(dummy_feat, include_non_terra=False)
    if norm is None:
        return None
    np = norm["properties"]
    if np.get("trailType") != "TERRA" or not np.get("bikeLegal"):
        return None
    if _is_paved_surface(np.get("surface")):
        return None

    admin_org = clean_str(get_prop_ci(raw_p, "ADMIN_ORG", "MANAGING_ORG")) or ""
    forest_key = admin_org[:4] if len(admin_org) >= 4 else admin_org
    trail_sys = (forest_name_map or {}).get(forest_key) or clean_str(get_prop_ci(raw_p, "FORESTNAME")) or "National Forest System"
    tname = np.get("trailName") or "USFS Trail"
    if is_excluded_mtb_trail(
        tname,
        trail_sys,
        is_bike_managed=has_bike_managed,
        motorized=bool(np.get("motorized", False)),
        national_trail_designation=get_prop_ci(raw_p, "NATIONAL_TRAIL_DESIGNATION"),
    ):
        return None

    try:
        shp = geom_shp if geom_shp is not None else shape(feat["geometry"])
    except Exception:
        return None
    # W4L2-04: Hard-exclude KY Land Between the Lakes Turkey Bay OHV Area motorized trails from mtb_trails
    if state_code.lower() == "ky":
        sb = shp.bounds
        if sb[2] >= -88.11 and sb[0] <= -88.01 and sb[3] >= 36.71 and sb[1] <= 36.81:
            return None
    clipped = clip_out_wilderness_line(shp, list(wilderness_geoms), wilderness_tree)
    if clipped is None:
        return None
    was_clipped = clipped is not shp
    raw_mi = np.get("lengthMiles")
    len_mi = _approx_line_miles(clipped) if (was_clipped or not raw_mi) else float(raw_mi)
    if len_mi < 0.05:
        return None
    clipped_json = mapping(clipped)

    bike_dates = clean_str(np.get("bicycleAllowed")) or ""
    if re.search(r"\d{1,2}/\d{1,2}", bike_dates):
        legal_note = f"USFS Bike-Legal ({bike_dates}); bikes prohibited in Wilderness (36 CFR 261.18)"
    else:
        legal_note = "USFS Bike-Legal Trail; bikes prohibited in Wilderness (36 CFR 261.18)"

    props: dict[str, Any] = {
        "name": tname,
        "trailSystem": trail_sys,
        "difficulty": "unrated",
        "difficultySource": "unrated",
        "surface": _clean_surface_label(np.get("surface")) or "Native Dirt",
        "direction": "both",
        "ebikeAllowed": bool(np.get("ebikeAllowed", False)),
        "lengthMi": round(float(len_mi), 2),
        "agency": "USFS",
        "source": "usfs",
        "sourceLicense": "Public Domain",
        "stateCode": state_code.lower(),
        "legalNote": legal_note,
    }
    max_grade = parse_usfs_grade_pct(np.get("trailGrade"))
    if max_grade is not None:
        props["maxGradePct"] = max_grade

    if is_banned_gov_feature("mtb_trails", props):
        return None
    return {"type": "Feature", "geometry": clipped_json, "properties": props}


def normalize_blm_mtb_feature(
    feat: dict[str, Any],
    *,
    state_code: str,
    wilderness_geoms: list[Any] = (),
    wilderness_tree: STRtree | None = None,
) -> dict[str, Any] | None:
    """Normalize BLM GTLF L4 (Non-Motorized bike-legal) or BLM Top MTB L5 into `mtb_trails`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}

    asset_cls = (clean_str(get_prop_ci(p, "PLAN_ASSET_CLASS")) or "").upper()
    if any(bad in asset_cls for bad in ("LINEAR DISTURBANCE", "NOT ASSESSED", "CLOSED")):
        return None

    # Note: On BLM GTLF L4 (Non-Motorized), `PLAN_OHV_ROUTE_DSGNTN == 'Closed'` means
    # closed to *motorized OHVs* (normal for non-motorized bike-legal singletrack!).
    # Check `PLAN_ACCESS_RSTRCT` & `PLAN_MODE_TRNSPRT` instead for actual bike/public closures.
    mode = (clean_str(get_prop_ci(p, "PLAN_MODE_TRNSPRT")) or "").upper()
    allow_mode = (clean_str(get_prop_ci(p, "PLAN_ALLOW_MODE_TRNSPRT")) or "").upper()
    lim_exp = (clean_str(get_prop_ci(p, "OHV_DSGNTN_LIM_EXPLAIN")) or "").upper()
    access_rstr = (clean_str(get_prop_ci(p, "PLAN_ACCESS_RSTRCT")) or "").upper()

    # Hard-exclude non-mechanized / foot-only / equestrian-only / closed-to-bikes routes
    combined_mode = f"{mode} {allow_mode} {lim_exp} {access_rstr}"
    if any(
        ban in combined_mode
        for ban in ("NON-MECHANIZED", "NON_MECH", "NON MECHANIZED", "NO BICYCLE", "NO BIKE", "FOOT ONLY", "HIKER ONLY", "EQUESTRIAN ONLY", "CLOSED TO PUBLIC", "ADMIN ONLY", "ADMINISTRATIVE")
    ):
        return None
    if mode == "NON-MECHANIZED" or allow_mode in ("FOOT", "HORSE", "NON_MECH", "HIKING_ONLY", "EQUESTRIAN_ONLY"):
        return None

    raw_surf = clean_str(get_prop_ci(p, "OBSRVE_SRFCE_TYPE")) or ""
    if _is_paved_surface(raw_surf):
        return None

    try:
        shp = shape(geom)
    except Exception:
        return None
    clipped = clip_out_wilderness_line(shp, list(wilderness_geoms), wilderness_tree)
    if clipped is None:
        return None
    clipped_json = mapping(clipped)
    len_mi = geodesic_length_miles(clipped_json) or 0.0
    if len_mi < 0.05:
        return None

    name = sanitize_trail_text(get_prop_ci(p, "ROUTE_PRMRY_NM", "ROUTE_PLAN_ID"), max_len=140) or "BLM Trail"
    unit = sanitize_trail_text(get_prop_ci(p, "UNIT_NAME"), max_len=100) or f"BLM {state_code.upper()}"
    if is_excluded_mtb_trail(name, unit, is_bike_managed=("BIKE" in allow_mode or "MECH" in allow_mode)):
        return None
    lim_note = strip_clean_text(get_prop_ci(p, "OHV_DSGNTN_LIM_EXPLAIN"), max_len=120)
    legal_note = f"BLM Non-Motorized Bike-Legal Trail ({lim_note})" if lim_note else "BLM Non-Motorized Bike-Legal Trail"

    props: dict[str, Any] = {
        "name": name,
        "trailSystem": unit,
        "difficulty": "unrated",
        "difficultySource": "unrated",
        "surface": _clean_surface_label(raw_surf) or "Native Dirt",
        "direction": "both",
        "ebikeAllowed": False,
        "lengthMi": round(float(len_mi), 2),
        "agency": "BLM",
        "source": "blm",
        "sourceLicense": "Public Domain",
        "stateCode": state_code.lower(),
        "legalNote": legal_note,
    }
    if is_banned_gov_feature("mtb_trails", props):
        return None
    return {"type": "Feature", "geometry": clipped_json, "properties": props}


def normalize_nps_mtb_feature(
    feat: dict[str, Any],
    *,
    state_code: str,
    wilderness_geoms: list[Any] = (),
    wilderness_tree: STRtree | None = None,
) -> dict[str, Any] | None:
    """Normalize whitelisted NPS bike-legal unpaved trail (36 CFR 4.30) into `mtb_trails`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    trl_use = (clean_str(get_prop_ci(p, "TRLUSE")) or "").lower()
    if "bicycle" not in trl_use and "bike" not in trl_use:
        return None
    status = (clean_str(get_prop_ci(p, "TRLSTATUS")) or "").upper()
    if any(bad in status for bad in ("CLOSED", "DECOMMISSION", "PROPOSED", "PLANNED", "ABANDONED")):
        return None
    pub = (clean_str(get_prop_ci(p, "PUBLICDISPLAY")) or "").upper()
    if "NO PUBLIC" in pub:
        return None
    surf = clean_str(get_prop_ci(p, "TRLSURFACE")) or ""
    if _is_paved_surface(surf):
        return None

    try:
        shp = shape(geom)
    except Exception:
        return None
    clipped = clip_out_wilderness_line(shp, list(wilderness_geoms), wilderness_tree)
    if clipped is None:
        return None
    clipped_json = mapping(clipped)
    len_mi = geodesic_length_miles(clipped_json) or 0.0
    if len_mi < 0.05:
        return None

    name = clean_str(get_prop_ci(p, "TRLNAME", "MAPLABEL", "TRLALTNAME")) or "NPS Bike Trail"
    unit = clean_str(get_prop_ci(p, "UNITNAME", "UNITCODE")) or "National Park Service"
    if is_excluded_mtb_trail(name, unit, is_bike_managed=True):
        return None
    props: dict[str, Any] = {
        "name": name,
        "trailSystem": unit,
        "difficulty": "unrated",
        "difficultySource": "unrated",
        "surface": _clean_surface_label(surf) or "Gravel / Dirt",
        "direction": "both",
        "ebikeAllowed": False,
        "lengthMi": round(float(len_mi), 2),
        "agency": "NPS",
        "source": "nps",
        "sourceLicense": "Public Domain",
        "stateCode": state_code.lower(),
        "legalNote": f"NPS Designated Bicycle Trail ({unit}, 36 CFR 4.30)",
    }
    if is_banned_gov_feature("mtb_trails", props):
        return None
    return {"type": "Feature", "geometry": clipped_json, "properties": props}


# ---------------------------------------------------------------------------
# Layer 2: `ohv_trails` Normalizers (USFS MVUM + BLM National GTLF L0-L3)
# ---------------------------------------------------------------------------

def normalize_usfs_ohv_feature(
    feat: dict[str, Any],
    *,
    route_type: str,
    state_code: str,
    forest_name_map: dict[str, str] | None = None,
    trail_enrich_map: dict[tuple[str, str], dict[str, Any]] | None = None,
    wilderness_geoms: list[Any] = (),
    wilderness_tree: STRtree | None = None,
    geom_shp: Any | None = None,
) -> dict[str, Any] | None:
    """Normalize USFS MVUM road/trail via `schema.normalize_mvum_feature` into `ohv_trails`."""
    raw_p = feat.get("properties") or {}
    dummy_feat = {"type": "Feature", "geometry": feat.get("geometry") or {"type": "Point", "coordinates": [0, 0]}, "properties": raw_p}
    norm = normalize_mvum_feature(dummy_feat, route_type=route_type)
    if norm is None:
        return None
    np = norm["properties"]

    try:
        shp = geom_shp if geom_shp is not None else shape(feat["geometry"])
    except Exception:
        return None
    # W4L2-04: Hard-exclude KY Land Between the Lakes Turkey Bay OHV Area motorized trails from mtb_trails
    if state_code.lower() == "ky":
        sb = shp.bounds
        if sb[2] >= -88.11 and sb[0] <= -88.01 and sb[3] >= 36.71 and sb[1] <= 36.81:
            return None
    clipped = clip_out_wilderness_line(shp, list(wilderness_geoms), wilderness_tree)
    if clipped is None:
        return None
    was_clipped = clipped is not shp
    gis_mi_raw = get_prop_ci(raw_p, "GIS_MILES", "SEG_LENGTH")
    try:
        gis_mi = float(gis_mi_raw) if gis_mi_raw is not None else 0.0
    except (TypeError, ValueError):
        gis_mi = 0.0
    len_mi = _approx_line_miles(clipped) if (was_clipped or gis_mi <= 0) else gis_mi
    if len_mi < 0.02:
        return None
    clipped_json = mapping(clipped)

    surface = _clean_surface_label(np.get("surface"))
    max_grade: float | None = None
    rid = np.get("roadId") or ""
    admin_org = clean_str(get_prop_ci(raw_p, "ADMINORG", "ADMIN_ORG")) or ""

    # Enrich USFS MVUM trails with surface & grade from NFS Trails when matching (trail_no, admin_org)
    if route_type == "trail" and trail_enrich_map and rid:
        enr = trail_enrich_map.get((rid.upper(), admin_org[:4])) or trail_enrich_map.get((rid.upper(), ""))
        if enr:
            if not surface and enr.get("surface"):
                surface = _clean_surface_label(enr["surface"])
            if enr.get("maxGradePct") is not None:
                max_grade = enr["maxGradePct"]

    forest = (
        clean_str(get_prop_ci(raw_p, "FORESTNAME", "forestName"))
        or (forest_name_map or {}).get(admin_org[:4], "")
        or ""
    )
    district = clean_str(get_prop_ci(raw_p, "DISTRICTNAME", "districtName")) or ""
    permit_parts = []
    if forest:
        permit_parts.append(forest)
    if district:
        permit_parts.append(district)
    permit_parts.append("Verify local MVUM & active Forest Orders")
    permit_note = " • ".join(permit_parts)

    vc = np.get("vehicleClass") or "all_vehicles"
    if vc not in CANONICAL_VEHICLE_CLASSES:
        vc = "all_vehicles"

    rname = np.get("roadName") or ("USFS Motorized Trail" if route_type == "trail" else "USFS Motorized Road")
    if is_excluded_ohv_trail(rname, state_code=state_code, trail_system=forest):
        return None

    props: dict[str, Any] = {
        "name": rname,
        "routeId": rid,
        "routeType": np.get("routeType") or route_type,
        "vehicleClass": vc,
        "allowedVehicles": np.get("allowedVehicles") or "Motorized Vehicles",
        "designation": np.get("designation") or "USFS MVUM Route",
        "datesOpen": np.get("datesOpen") or "",
        "seasonal": bool(np.get("seasonal", False)),
        "maintLevel": np.get("maintLevel") or "",
        "surface": surface,
        "trailWidth": np.get("trailWidth") or "",
        "lengthMi": round(float(len_mi), 2),
        "agency": "USFS",
        "forestName": forest,
        "districtName": district,
        "source": "usfs_mvum",
        "sourceLicense": "Public Domain",
        "stateCode": state_code.lower(),
        "permitNote": permit_note,
    }
    if max_grade is not None:
        props["maxGradePct"] = max_grade

    if is_banned_gov_feature("ohv_trails", props):
        return None
    return {"type": "Feature", "geometry": clipped_json, "properties": props}


def _normalize_blm_limitation_text(raw: Any) -> str:
    s = clean_str(raw)
    if not s:
        return ""
    # Fix known BLM national GTLF coded-domain typos verified live in offroad_sources.md §2.2
    fixed = re.sub(r"\bVEHICL\b", "Vehicle", s, flags=re.IGNORECASE)
    fixed = re.sub(r"\bLMITED\b", "Limited", fixed, flags=re.IGNORECASE)
    return fixed


def _classify_blm_vehicle_class(
    allow_mode: str,
    use_class: str,
    lim_explain: str,
    route_type: str,
) -> tuple[str, str, str]:
    """Map BLM GTLF mode/use-class into `(vehicleClass, allowedVehicles, trailWidth)`."""
    am = allow_mode.upper()
    uc = use_class.upper()
    ex = lim_explain.upper()

    # 1. Single-track motorcycle
    if any(tok in am for tok in ("MTC_ONLY", "MTC_SHARED", "TECH_MTC")) or "SINGLE TRACK" in uc or "MOTORCYCLE ONLY" in ex:
        return "moto_singletrack", "Motorcycle Only", "Singletrack"

    # 2. <=50" ATV
    if any(tok in am for tok in ("MTC_ATV_ONLY", "MTC_ATV_SHARED")) or uc == "ATV" or '50"' in ex or "50 INCH" in ex or "<=50" in ex or "< 50" in ex:
        return "atv_50", 'ATV <=50", Motorcycle', '<=50"'

    # 3. UTV / SxS (>50"–65")
    if any(tok in am for tok in ("MTC_ATV_UTV", "UTV")) or uc == "UTV" or any(tok in ex for tok in ("UTV", "SXS", '60"', '62"', '64"', '65"')):
        return "utv_sxs", 'UTV / SxS, ATV <=50", Motorcycle', '>50"'

    # 4. Highway-legal 4x4 only
    if "STRT_LGL" in am or "STREET LEGAL" in ex or "HIGHWAY LEGAL" in ex or "LICENSED" in ex:
        return "highway_4x4", "Highway Legal Vehicles Only", ""

    # 5. All motorized vehicles (including BLM primitive roads & high-clearance 4x4)
    if any(tok in am for tok in ("ALL_MOTO", "TECH_HI_CLEAR", "TECH_VEH")) or "4WD" in uc or "2WD" in uc:
        return "all_vehicles", "All Motorized Vehicles", ""

    return ("all_vehicles", "All Motorized Vehicles", "") if route_type == "road" else ("atv_50", 'ATV <=50", Motorcycle', '<=50"')


def normalize_blm_ohv_feature(
    feat: dict[str, Any],
    *,
    default_route_type: str,
    is_limited: bool,
    state_code: str,
    wilderness_geoms: list[Any] = (),
    wilderness_tree: STRtree | None = None,
) -> dict[str, Any] | None:
    """Normalize BLM National GTLF L0–L3 motorized feature into `ohv_trails`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}

    asset_cls = (clean_str(get_prop_ci(p, "PLAN_ASSET_CLASS")) or "").upper()
    if any(bad in asset_cls for bad in ("LINEAR DISTURBANCE", "NOT ASSESSED", "CLOSED")):
        return None

    dsg = (clean_str(get_prop_ci(p, "PLAN_OHV_ROUTE_DSGNTN")) or "").upper()
    if dsg == "CLOSED":
        return None

    mode = (clean_str(get_prop_ci(p, "PLAN_MODE_TRNSPRT")) or "").upper()
    if "NON-MOTORIZED" in mode or "NON-MECHANIZED" in mode or "NON_MECH" in mode:
        return None

    use_class = clean_str(get_prop_ci(p, "OBSRVE_ROUTE_USE_CLASS")) or ""
    uc_up = use_class.upper()
    if "IMPASSABLE" in uc_up or "OVER SNOW" in uc_up or "OVERSNOW" in uc_up:
        return None

    try:
        shp = shape(geom)
    except Exception:
        return None
    clipped = clip_out_wilderness_line(shp, list(wilderness_geoms), wilderness_tree)
    if clipped is None:
        return None
    was_clipped = clipped is not shp
    gis_mi_raw = get_prop_ci(p, "GIS_MILES", "BLM_MILES")
    try:
        gis_mi = float(gis_mi_raw) if gis_mi_raw is not None else 0.0
    except (TypeError, ValueError):
        gis_mi = 0.0
    len_mi = _approx_line_miles(clipped) if (was_clipped or gis_mi <= 0) else gis_mi
    if len_mi < 0.01:
        return None
    clipped_json = mapping(clipped) if was_clipped else geom

    rtype = "trail" if ("TRAIL" in asset_cls or default_route_type == "trail") else "road"
    allow_mode = clean_str(get_prop_ci(p, "PLAN_ALLOW_MODE_TRNSPRT")) or ""
    lim_type = _normalize_blm_limitation_text(get_prop_ci(p, "OHV_ROUTE_DSGNTN_LIM"))
    lim_explain = strip_clean_text(get_prop_ci(p, "OHV_DSGNTN_LIM_EXPLAIN"), max_len=160)

    vc, allowed_vehicles, trail_width = _classify_blm_vehicle_class(allow_mode, use_class, lim_explain, rtype)

    seas_code = (clean_str(get_prop_ci(p, "PLAN_SEASON_RSTRCT_CODE")) or "").upper()
    seasonal = (seas_code == "YES") or ("SEASON" in lim_type.upper()) or bool(
        re.search(r"\b(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec|\d{1,2}/\d{1,2})\b", lim_explain, re.IGNORECASE)
    )
    dates_open = lim_explain if seasonal else ""

    route_id = sanitize_trail_text(get_prop_ci(p, "ROUTE_PLAN_ID", "FAMS_ID"), max_len=60)
    raw_name = sanitize_trail_text(get_prop_ci(p, "ROUTE_PRMRY_NM"), max_len=140)
    if raw_name.upper() in ("NO NAME", "UNNAMED", "UNKNOWN", "NONE", "N/A", "NULL"):
        raw_name = ""
    if raw_name:
        display_name = raw_name
    elif route_id:
        display_name = f"BLM Trail {route_id}" if rtype == "trail" else f"BLM Route {route_id}"
    else:
        display_name = "BLM Motorized Trail" if rtype == "trail" else "BLM Primitive Road"

    if is_excluded_ohv_trail(display_name, state_code=state_code):
        return None

    if is_limited and lim_type:
        designation = f"BLM Limited Motorized ({lim_type})"
    elif "PRIMITIVE" in asset_cls:
        designation = "BLM Primitive Road (Open Motorized)"
    elif rtype == "trail":
        designation = "BLM Open Motorized Trail"
    else:
        designation = "BLM Open Motorized Road"

    maint_level = ""
    if "HIGH CLEARANCE" in uc_up or "SPECIALIZED" in uc_up:
        maint_level = "4WD High Clearance"
    elif "4WD" in uc_up:
        maint_level = "4WD"
    elif "2WD" in uc_up:
        maint_level = "2WD High Clearance"
    elif "PRIMITIVE" in asset_cls:
        maint_level = "Primitive Road"

    permit_note = lim_explain if lim_explain else "BLM Public Motorized Route — Stay on designated routes & verify state OHV sticker"

    props: dict[str, Any] = {
        "name": display_name,
        "routeId": route_id,
        "routeType": rtype,
        "vehicleClass": vc,
        "allowedVehicles": allowed_vehicles,
        "designation": designation,
        "datesOpen": dates_open,
        "seasonal": seasonal,
        "maintLevel": maint_level,
        "surface": _clean_surface_label(get_prop_ci(p, "OBSRVE_SRFCE_TYPE")) or "Native Dirt",
        "trailWidth": trail_width,
        "lengthMi": round(float(len_mi), 2),
        "agency": "BLM",
        "source": "blm_gtlf",
        "sourceLicense": "Public Domain",
        "stateCode": state_code.lower(),
        "permitNote": permit_note,
    }
    if is_banned_gov_feature("ohv_trails", props):
        return None
    return {"type": "Feature", "geometry": clipped_json, "properties": props}


# ---------------------------------------------------------------------------
# Layer 3: `ohv_open_areas` Normalizer (BLM Open Areas / Dunes / Scramble)
# ---------------------------------------------------------------------------

def normalize_blm_open_area_feature(
    feat: dict[str, Any],
    *,
    state_code: str,
    wilderness_geoms: list[Any] = (),
    wilderness_tree: STRtree | None = None,
) -> dict[str, Any] | None:
    """Normalize BLM OHV Designated Area polygon into `ohv_open_areas`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    name = clean_str(get_prop_ci(p, "FET_NAME", "UNIT_NAME"))
    if not name or is_mine_hazard(name):
        return None

    try:
        shp = shape(geom)
        if not shp.is_valid:
            shp = shp.buffer(0)
        if shp.is_empty or shp.geom_type not in ("Polygon", "MultiPolygon"):
            return None
        # Subtract NWPS Wilderness defensively
        if wilderness_tree is not None and wilderness_geoms:
            hits = [wilderness_geoms[int(i)] for i in wilderness_tree.query(shp) if wilderness_geoms[int(i)].intersects(shp)]
            if hits:
                shp = shp.difference(unary_union(hits))
                if shp.is_empty:
                    return None
                if shp.geom_type == "GeometryCollection":
                    polys = [g for g in shp.geoms if g.geom_type in ("Polygon", "MultiPolygon") and not g.is_empty]
                    if not polys:
                        return None
                    shp = unary_union(polys)
    except Exception:
        return None

    low_nm = name.lower()
    if "dune" in low_nm or "sand" in low_nm:
        area_type = "Sand Dunes / Open OHV"
    elif "scramble" in low_nm:
        area_type = "OHV Scramble Area"
    else:
        area_type = clean_str(get_prop_ci(p, "FET_SUBTYPE")) or "OHV Open Play Area"

    desc = strip_clean_text(get_prop_ci(p, "DESCRIPTION"), max_len=150)
    permit_note = desc if desc else "BLM OHV Open Area — Verify local permit, whip flag & spark arrestor rules"
    acres_raw = get_prop_ci(p, "GIS_ACRES")
    acres = round(float(acres_raw), 1) if isinstance(acres_raw, (int, float)) and acres_raw > 0 else None

    props: dict[str, Any] = {
        "name": name.strip(),
        "areaType": area_type,
        "agency": "BLM",
        "permitNote": permit_note,
        "sourceLicense": "Public Domain",
        "stateCode": state_code.lower(),
    }
    if acres is not None:
        props["acres"] = acres
    if is_banned_gov_feature("ohv_open_areas", props):
        return None
    return {"type": "Feature", "geometry": mapping(shp), "properties": props}


# ---------------------------------------------------------------------------
# Layer 4: `riding_destinations` Normalizers (Curated + USFS + RIDB + BLM)
# ---------------------------------------------------------------------------

_RAW_FEDERAL_TOKENS: frozenset[str] = frozenset({
    "FEDERAL", "FED", "FEDERAL AGENCY", "FEDERAL GOVERNMENT", "GOVERNMENT", "GOV",
})


def normalize_gov_agency_operator(
    agency: str,
    operator: str,
    *,
    name: str = "",
    hint_text: str = "",
) -> tuple[str, str]:
    """Eliminate raw `"FEDERAL"` agency/operator strings by mapping cleanly to USFS/BLM/NPS/USACE/USFWS/USBR or Federal Public Land."""
    ag = strip_clean_text(agency, max_len=40)
    op = strip_clean_text(operator, max_len=80)
    ag_up = ag.upper()
    op_up = op.upper()
    if ag_up not in _RAW_FEDERAL_TOKENS and op_up not in _RAW_FEDERAL_TOKENS and ag:
        return ag, (op or ag)

    hint = f"{ag} {op} {name} {hint_text}".upper()
    if any(k in hint for k in ("FOREST SERVICE", "USFS", "NATIONAL FOREST", "NATIONAL GRASSLAND", "RANGER DISTRICT")):
        return "USFS", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "USDA Forest Service")
    if "LAND MANAGEMENT" in hint or re.search(r"\bBLM\b", hint) or "FIELD OFFICE" in hint:
        return "BLM", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "Bureau of Land Management")
    if any(k in hint for k in ("NATIONAL PARK", "NATIONAL MONUMENT", "NATIONAL SEASHORE", "NATIONAL LAKESHORE", "NATIONAL PRESERVE", "NATIONAL RECREATION AREA")) or re.search(r"\bNPS\b", hint):
        return "NPS", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "National Park Service")
    if any(k in hint for k in ("CORPS OF ENGINEERS", "ARMY CORPS", "USACE")):
        return "USACE", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "US Army Corps of Engineers")
    if any(k in hint for k in ("FISH AND WILDLIFE", "WILDLIFE REFUGE", "USFWS")):
        return "USFWS", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "US Fish & Wildlife Service")
    if any(k in hint for k in ("RECLAMATION", "USBR")):
        return "USBR", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "Bureau of Reclamation")
    if any(k in hint for k in ("TENNESSEE VALLEY", "TVA")):
        return "TVA", (op if (op and op_up not in _RAW_FEDERAL_TOKENS) else "Tennessee Valley Authority")

    clean_ag = "Federal Public Land" if (not ag or ag_up in _RAW_FEDERAL_TOKENS) else ag
    clean_op = "Federal Public Land" if (not op or op_up in _RAW_FEDERAL_TOKENS) else op
    return clean_ag, clean_op


def _make_destination_feature(
    *,
    lon: float,
    lat: float,
    name: str,
    category: str,
    access_type: str,
    fee_note: str,
    trailer_parking: bool,
    camping: bool,
    operator: str,
    agency: str,
    description: str,
    source: str,
    source_license: str,
    state_code: str,
    score: int,
    allowed_vehicles: str = "",
) -> dict[str, Any] | None:
    clean_name = strip_clean_text(name, max_len=110)
    if not clean_name or len(clean_name) < 2:
        return None
    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0) or (lat == 0.0 and lon == 0.0):
        return None
    if state_code.strip().lower() == "hi" and is_in_hi_closed_nw_islands(lat, lon):
        return None
    cat = category if category in CANONICAL_DESTINATION_CATEGORIES else "trailhead"
    acc = access_type if access_type in ("public_free", "public_fee", "private_commercial") else "public_free"
    clamped_score = max(10, min(100, int(score)))
    tier = 1 if clamped_score >= 75 else (2 if clamped_score >= 55 else (3 if clamped_score >= 35 else 4))

    clean_agency, clean_operator = normalize_gov_agency_operator(
        agency or "PUBLIC",
        operator or agency or "PUBLIC",
        name=clean_name,
        hint_text=description,
    )

    props: dict[str, Any] = {
        "name": clean_name,
        "category": cat,
        "categoryLabel": CANONICAL_DESTINATION_CATEGORIES[cat],
        "accessType": acc,
        "feeNote": strip_clean_text(fee_note, max_len=140) or ("Private / Commercial Park — Admission Fee & Rules Apply" if acc == "private_commercial" else ("Public Fee / Permit Required" if acc == "public_fee" else "Public Free")),
        "trailerParking": bool(trailer_parking),
        "camping": bool(camping),
        "operator": clean_operator,
        "agency": clean_agency,
        "description": strip_clean_text(description, max_len=200),
        "source": source,
        "sourceLicense": source_license,
        "stateCode": state_code.lower(),
        "score": clamped_score,
        "tier": tier,
    }
    clean_av = strip_clean_text(allowed_vehicles, max_len=140)
    if clean_av:
        props["allowedVehicles"] = clean_av
    if is_banned_gov_feature("riding_destinations", props):
        return None
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [round(float(lon), 5), round(float(lat), 5)]},
        "properties": props,
    }


def load_curated_ohv_destinations(
    directory_path: Path = DEFAULT_OHV_DIRECTORY_PATH,
) -> dict[str, list[dict[str, Any]]]:
    """Load curated 50-state `ohv_parks_directory.json` into per-state `riding_destinations` features."""
    raw = json.loads(Path(directory_path).read_text(encoding="utf-8"))
    by_state: dict[str, list[dict[str, Any]]] = {st: [] for st in ALL_50_STATES}
    cls_labels = {
        "highway_4x4": "4x4",
        "all_vehicles": "Full-Size 4x4",
        "utv_sxs": "SxS/UTV",
        "atv_50": '50" ATV',
        "moto_singletrack": "Moto",
    }
    for e in raw.get("entries") or []:
        st = str(e.get("state") or "").strip().lower()
        if st not in by_state:
            continue
        classes = e.get("allowedClasses") or []
        desc = str(e.get("description") or "").strip()
        allowed_vehicles = ", ".join(cls_labels.get(c, c) for c in classes) if classes else ""
        acc = str(e.get("accessType") or "public_free")
        agency = "PRIVATE" if acc == "private_commercial" else (str(e.get("operator") or "PUBLIC")[:32])
        feat = _make_destination_feature(
            lon=float(e["lon"]),
            lat=float(e["lat"]),
            name=str(e["name"]),
            category=str(e.get("category") or "ohv_park"),
            access_type=acc,
            fee_note=str(e.get("feeNote") or ""),
            trailer_parking=bool(e.get("trailerParking", True)),
            camping=bool(e.get("camping", False)),
            operator=str(e.get("operator") or ""),
            agency=agency,
            description=desc,
            source="curated_ohv_dir",
            source_license="Curated Public Directory",
            state_code=st,
            score=88 if e.get("category") in ("ohv_park", "ohv_staging") else 84,
            allowed_vehicles=allowed_vehicles,
        )
        if feat is not None:
            by_state[st].append(feat)
    return by_state


def normalize_usfs_rec_site(feat: dict[str, Any], *, state_code: str) -> dict[str, Any] | None:
    """Normalize USFS `Rec_Infra_RecSite` or `Rec_RecOpportunities` point into `riding_destinations`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    ctr = approx_centroid(geom)
    if not ctr:
        return None
    lat, lon = ctr
    p = feat.get("properties") or {}

    status = (clean_str(get_prop_ci(p, "DEVELOPMENT_STATUS", "SEASONAL_OPERATIONAL_STATUS", "OPENSTATUS")) or "").upper()
    if any(bad in status for bad in ("DECOMMISSION", "PROPOSED", "CLOSED PERMANENT", "REMOVED")):
        return None

    name = clean_str(get_prop_ci(p, "PUBLIC_SITE_NAME", "SITE_NAME", "RECAREANAME", "RECAREA_NAME"))
    if not name or is_generic_unnamed_poi(name):
        return None

    site_type = (clean_str(get_prop_ci(p, "SITE_TYPE", "MARKERTYPE")) or "").upper()
    acts = (clean_str(get_prop_ci(p, "ACTIVITY_TYPE_LIST", "MARKERACTIVITY", "MARKERACTIVITYGROUP")) or "").upper()
    combined = f"{site_type} {acts} {name.upper()}"

    if is_excluded_admin_office_poi(name, site_type):
        return None
    if re.search(r"\bdistrict\s*$|\bnational\s+forest\s*$", name, re.IGNORECASE):
        return None
    # W4L2-10: Reject mislocated MS Rattle Snake Bay downtown Beaumont town-hall coordinate
    if state_code.lower() == "ms" and "rattle" in name.lower() and "bay" in name.lower() and (31.160 <= lat <= 31.175 and -88.932 <= lon <= -88.918):
        return None

    if ("OHV STAGING" in site_type or "OHV" in site_type or ("TRAILHEAD" in site_type and any(k in acts for k in ("OHV", "ATV", "MOTORCYCLE", "4WD")))) and not is_excluded_ohv_staging_poi(name, site_type):
        cat = "ohv_staging"
        score = 72
    elif "TRAILHEAD" in site_type and any(k in acts for k in ("BICYCL", "MOUNTAIN BIK", "BIKE")) and not is_horse_only_trailhead(name):
        cat = "mtb_trailhead"
        score = 68
    elif "CAMPGROUND" in site_type or "CAMPING" in site_type or "GROUP CAMP" in site_type or "RV" in site_type or "CABIN" in site_type:
        cat = "campground"
        score = 64 if "CAMPGROUND" in site_type else 50
    elif "OBSERVATION" in site_type or "OVERLOOK" in combined or ("LOOKOUT" in site_type and "CABIN" not in site_type):
        cat = "overlook"
        score = 58
    elif "TRAILHEAD" in site_type:
        cat = "trailhead"
        score = 52
    elif "WATERFALL" in combined:
        cat = "waterfall"
        score = 62
    elif "HOT SPRING" in combined:
        cat = "hot_spring"
        score = 60
    else:
        return None

    if str(get_prop_ci(p, "SPOTLIGHTDISPLAY") or "").upper() == "Y":
        score = min(92, score + 18)
    elif str(get_prop_ci(p, "ATTRACTIONDISPLAY") or "").upper() == "Y":
        score = min(86, score + 12)

    fee_charged = (clean_str(get_prop_ci(p, "FEE_CHARGED")) or "").upper()
    fee_desc = strip_clean_text(get_prop_ci(p, "FEE_DESCRIPTION", "FEEDESCRIPTION", "PASSES"), max_len=120)
    is_fee = fee_charged in ("Y", "YES", "1", "TRUE") or bool(fee_desc and "NO FEE" not in fee_desc.upper() and "FREE" not in fee_desc.upper())
    acc = "public_fee" if is_fee else "public_free"

    season = clean_str(get_prop_ci(p, "OPEN_SEASON", "SEASON_DESCRIPTION")) or ""
    if not season:
        s_start = clean_str(get_prop_ci(p, "OPEN_SEASON_START"))
        s_end = clean_str(get_prop_ci(p, "OPEN_SEASON_END"))
        if s_start and s_end:
            season = f"{s_start}–{s_end}"

    desc = strip_clean_text(get_prop_ci(p, "RECAREA_DESCRIPTION", "RECAREADESCRIPTION", "IMPORTANT_INFO"), max_len=170)
    if season and season.lower() not in desc.lower():
        desc = f"Season: {season}. {desc}".strip()

    forest = clean_str(get_prop_ci(p, "FORESTNAME", "OPERATED_BY")) or "USDA Forest Service"
    camping = cat == "campground" or "CAMP" in acts
    trailer = cat in ("ohv_staging", "campground") and ("RV" in combined or "TRAILER" in combined or cat == "ohv_staging")

    return _make_destination_feature(
        lon=lon,
        lat=lat,
        name=name,
        category=cat,
        access_type=acc,
        fee_note=fee_desc or ("USFS Recreation Fee / Pass" if is_fee else "USFS Public Free"),
        trailer_parking=trailer,
        camping=camping,
        operator=forest,
        agency="USFS",
        description=desc,
        source="usfs_rec",
        source_license="Public Domain",
        state_code=state_code,
        score=score,
    )


def normalize_blm_rec_site(feat: dict[str, Any], *, layer_kind: str, state_code: str) -> dict[str, Any] | None:
    """Normalize BLM Recreation point (`ohv`, `trailhead`, `camping`, `mtb`, `featured`)."""
    geom = feat.get("geometry")
    if not geom:
        return None
    ctr = approx_centroid(geom)
    if not ctr:
        return None
    lat, lon = ctr
    p = feat.get("properties") or {}

    name = clean_str(get_prop_ci(p, "RecAreaName", "RecSiteName", "MBT_NAME", "Label"))
    if not name or is_generic_unnamed_poi(name):
        return None
    if is_excluded_admin_office_poi(name):
        return None
    desc = strip_clean_text(get_prop_ci(p, "RecAreaDescription", "Description", "Descriptio"), max_len=180)
    kw = (clean_str(get_prop_ci(p, "Keywords", "FeaturedActivity", "FeatureType")) or "").upper()
    fee_desc = strip_clean_text(get_prop_ci(p, "RecAreaFeeDescription", "RecSiteFee"), max_len=120)
    stay = clean_str(get_prop_ci(p, "StayLimit")) or ""

    if layer_kind == "ohv":
        if is_excluded_ohv_staging_poi(name):
            return None
        cat = "ohv_staging"
        score = 78
    elif layer_kind == "mtb":
        cat = "trailhead" if is_horse_only_trailhead(name) else "mtb_trailhead"
        score = 80
    elif layer_kind == "camping":
        cat = "campground"
        score = 66
    elif layer_kind == "trailhead":
        if any(k in f"{name.upper()} {kw}" for k in ("OHV", "ATV", "ORV", "MOTORCYCLE")) and not is_excluded_ohv_staging_poi(name):
            cat = "ohv_staging"
            score = 72
        elif any(k in f"{name.upper()} {kw}" for k in ("MTB", "MOUNTAIN BIK", "BIKE", "BICYCL")) and not is_horse_only_trailhead(name):
            cat = "mtb_trailhead"
            score = 70
        else:
            cat = "trailhead"
            score = 56
    else:  # featured
        score = 82
        if any(k in f"{name.upper()} {kw}" for k in ("OHV", "ATV", "DUNE", "OFF-HIGHWAY")) and not is_excluded_ohv_staging_poi(name):
            cat = "ohv_staging"
        elif any(k in f"{name.upper()} {kw}" for k in ("BIKE", "MTB", "CYCL")) and not is_horse_only_trailhead(name):
            cat = "mtb_trailhead"
        elif "CAMP" in kw or "CAMP" in name.upper():
            cat = "campground"
        elif "OVERLOOK" in name.upper() or "SCENIC" in kw:
            cat = "overlook"
        else:
            cat = "trailhead"

    is_fee = bool(fee_desc and not any(tok in fee_desc.lower() for tok in ("no fee", "free", "none")))
    if stay and stay.lower() not in desc.lower():
        desc = f"{desc} Stay limit: {stay}.".strip() if desc else f"Stay limit: {stay}."

    return _make_destination_feature(
        lon=lon,
        lat=lat,
        name=name,
        category=cat,
        access_type="public_fee" if is_fee else "public_free",
        fee_note=fee_desc or ("BLM Recreation Fee / Permit" if is_fee else "BLM Public Free"),
        trailer_parking=cat in ("ohv_staging", "campground"),
        camping=(cat == "campground" or "CAMP" in kw),
        operator="Bureau of Land Management",
        agency="BLM",
        description=desc,
        source="blm_rec",
        source_license="Public Domain",
        state_code=state_code,
        score=score,
    )


def parse_ridb_zip_to_destinations(ridb_zip: Path, state_polys: dict[str, dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """Parse RIDB bulk CSV export into per-state federal `riding_destinations` across all 50 states."""
    by_state: dict[str, list[dict[str, Any]]] = {st: [] for st in ALL_50_STATES}
    if not ridb_zip.exists():
        return by_state

    # Build 50-state EXACT spatial lookup — ALWAYS verify coordinates fall strictly inside the target state!
    st_list = list(state_polys.keys())
    st_geoms = [state_polys[s]["geom"] for s in st_list]
    st_exact_prep = {s: prep(state_polys[s]["geom"]) for s in st_list}
    st_tree = STRtree(st_geoms) if st_geoms else None

    def _resolve_state(raw_st: str, lon: float, lat: float) -> str | None:
        pt = Point(lon, lat)
        s = (raw_st or "").strip().lower()
        hint: str | None = None
        if s in STATE_NAMES:
            hint = s
        elif s.upper() in STATE_NAME_TO_CODE:
            hint = STATE_NAME_TO_CODE[s.upper()]
        # 1. Exact polygon check on hinted state first
        if hint and hint in st_exact_prep and st_exact_prep[hint].intersects(pt):
            if hint == "hi" and is_in_hi_closed_nw_islands(lat, lon):
                return None
            return hint
        # 2. Exact polygon check across all 50 states (zero buffered cross-border spillover!)
        if st_tree is not None:
            for idx in st_tree.query(pt):
                cand = st_list[int(idx)]
                if st_exact_prep[cand].intersects(pt):
                    if cand == "hi" and is_in_hi_closed_nw_islands(lat, lon):
                        return None
                    return cand
        return None

    with zipfile.ZipFile(ridb_zip, "r") as zf:
        names = set(zf.namelist())

        # 1. Organizations map + OrgEntities + RecAreas linkage (eliminates raw "FEDERAL"!)
        org_map: dict[str, tuple[str, str]] = {}
        if "Organizations_API_v1.csv" in names:
            with zf.open("Organizations_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    oid = (r.get("OrgID") or "").strip()
                    abbr = (r.get("OrgAbbrevName") or "").strip()
                    full = (r.get("OrgName") or "").strip()
                    if oid and (abbr or full):
                        org_map[oid] = (abbr, full)

        ent_org: dict[tuple[str, str], str] = {}
        if "OrgEntities_API_v1.csv" in names:
            with zf.open("OrgEntities_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    et = (r.get("EntityType") or "").strip().lower()
                    eid = (r.get("EntityID") or "").strip()
                    oid = (r.get("OrgID") or "").strip()
                    if et and eid and oid:
                        ent_org[(et, eid)] = oid

        rec_info: dict[str, tuple[str, str]] = {}
        if "RecAreas_API_v1.csv" in names:
            with zf.open("RecAreas_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    rid = (r.get("RecAreaID") or "").strip()
                    if rid:
                        rec_info[rid] = ((r.get("ParentOrgID") or "").strip(), (r.get("RecAreaName") or "").strip())

        fac_rec: dict[str, str] = {}
        if "RecAreaFacilities_API_v1.csv" in names:
            with zf.open("RecAreaFacilities_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    fid = (r.get("FacilityID") or "").strip()
                    rid = (r.get("RecAreaID") or "").strip()
                    if fid and rid and fid not in fac_rec:
                        fac_rec[fid] = rid

        def _resolve_ridb_agency(r: dict[str, str], fid: str, name: str) -> tuple[str, str]:
            poid = (r.get("ParentOrgID") or "").strip()
            prid = (r.get("ParentRecAreaID") or "").strip() or fac_rec.get(fid, "")
            rec_poid, rec_nm = rec_info.get(prid, ("", ""))
            oid = (
                (poid if poid in org_map else "")
                or ent_org.get(("facility", fid), "")
                or ent_org.get(("campground", fid), "")
                or ent_org.get(("rec area", prid), "")
                or ent_org.get(("recarea", prid), "")
                or (rec_poid if rec_poid in org_map else "")
            )
            abbr, full = org_map.get(oid, ("", ""))
            email = (r.get("FacilityEmail") or "").strip().lower()
            desc_hint = strip_clean_text(r.get("FacilityDescription"), max_len=160)
            hint = f"{abbr} {full} {rec_nm} {name} {desc_hint}".upper()

            if abbr.upper() in ("FS", "USFS") or "FOREST SERVICE" in hint or "@fs.fed.us" in email or "@usda.gov" in email or "NATIONAL FOREST" in hint or "NATIONAL GRASSLAND" in hint or "RANGER DISTRICT" in hint:
                return "USFS", "USDA Forest Service"
            if abbr.upper() == "BLM" or "LAND MANAGEMENT" in hint or "@blm.gov" in email or re.search(r"\bBLM\b", hint):
                return "BLM", "Bureau of Land Management"
            if abbr.upper() == "NPS" or "NATIONAL PARK" in hint or "@nps.gov" in email or "NATIONAL MONUMENT" in hint or "NATIONAL SEASHORE" in hint or "NATIONAL LAKESHORE" in hint or "NATIONAL PRESERVE" in hint or "NATIONAL RECREATION AREA" in hint:
                return "NPS", "National Park Service"
            if abbr.upper() in ("USACE", "COE") or "CORPS OF ENGINEERS" in hint or "ARMY CORPS" in hint or "@usace.army.mil" in email:
                return "USACE", "US Army Corps of Engineers"
            if abbr.upper() in ("FWS", "USFWS") or "FISH AND WILDLIFE" in hint or "@fws.gov" in email or "WILDLIFE REFUGE" in hint:
                return "USFWS", "US Fish & Wildlife Service"
            if abbr.upper() in ("BOR", "USBR") or "RECLAMATION" in hint or "@usbr.gov" in email:
                return "USBR", "Bureau of Reclamation"
            if abbr.upper() == "TVA" or "TENNESSEE VALLEY" in hint:
                return "TVA", "Tennessee Valley Authority"
            clean_abbr = "" if abbr.upper() in _RAW_FEDERAL_TOKENS else abbr[:20]
            clean_full = "" if full.upper() in _RAW_FEDERAL_TOKENS else full[:80]
            if clean_full:
                return (clean_abbr or clean_full[:20]), clean_full
            if clean_abbr:
                return clean_abbr, clean_abbr
            return "Federal Public Land", "Federal Public Land"

        # 2. Facility -> State from FacilityAddresses
        fac_state: dict[str, str] = {}
        if "FacilityAddresses_API_v1.csv" in names:
            with zf.open("FacilityAddresses_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    fid = (r.get("FacilityID") or "").strip()
                    st = (r.get("AddressStateCode") or "").strip().lower()
                    if fid and st in STATE_NAMES and fid not in fac_state:
                        fac_state[fid] = st

        # 3. Activities map + Facility -> activities
        act_names: dict[str, str] = {}
        if "Activities_API_v1.csv" in names:
            with zf.open("Activities_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    aid = (r.get("ActivityID") or "").strip()
                    anm = (r.get("ActivityName") or "").strip().upper()
                    if aid and anm:
                        act_names[aid] = anm

        fac_acts: dict[str, set[str]] = {}
        if "EntityActivities_API_v1.csv" in names:
            with zf.open("EntityActivities_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    if (r.get("EntityType") or "").strip().lower() != "facility":
                        continue
                    fid = (r.get("EntityID") or "").strip()
                    anm = act_names.get((r.get("ActivityID") or "").strip(), "")
                    if fid and anm:
                        fac_acts.setdefault(fid, set()).add(anm)

        # 4. Campsite count & max RV/trailer length per FacilityID
        camp_to_fac: dict[str, str] = {}
        fac_camp_count: dict[str, int] = {}
        if "Campsites_API_v1.csv" in names:
            with zf.open("Campsites_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    cid = (r.get("CampsiteID") or "").strip()
                    fid = (r.get("FacilityID") or "").strip()
                    if cid and fid:
                        camp_to_fac[cid] = fid
                        fac_camp_count[fid] = fac_camp_count.get(fid, 0) + 1

        fac_max_ft: dict[str, int] = {}
        if "PermittedEquipment_API_v1.csv" in names and camp_to_fac:
            with zf.open("PermittedEquipment_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    cid = (r.get("CampsiteID") or "").strip()
                    fid = camp_to_fac.get(cid)
                    if not fid:
                        continue
                    try:
                        ml = int(float(r.get("MaxLength") or 0))
                    except (TypeError, ValueError):
                        ml = 0
                    if ml > fac_max_ft.get(fid, 0):
                        fac_max_ft[fid] = ml

        # 5. Facilities
        skip_types = ("TREE PERMIT", "TICKET", "TOUR", "PASS", "EVENT", "TIMED ENTRY", "PERMIT", "LOTTERY")
        if "Facilities_API_v1.csv" in names:
            with zf.open("Facilities_API_v1.csv") as fh:
                for r in csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8-sig", errors="replace")):
                    if (r.get("Enabled") or "").strip().lower() == "false":
                        continue
                    ftype = (r.get("FacilityTypeDescription") or "").strip().upper()
                    if any(sk in ftype for sk in skip_types):
                        continue
                    try:
                        lat = float(r.get("FacilityLatitude") or 0)
                        lon = float(r.get("FacilityLongitude") or 0)
                    except (TypeError, ValueError):
                        continue
                    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0) or (lat == 0.0 and lon == 0.0):
                        continue
                    # Drop non-US territories
                    if lat < 18.0 or lat > 72.0 or (lon > -65.0 and lon < 170.0):
                        continue

                    fid = (r.get("FacilityID") or "").strip()
                    st = _resolve_state(fac_state.get(fid, ""), lon, lat)
                    if not st:
                        continue

                    name = clean_str(r.get("FacilityName"))
                    if not name or is_generic_unnamed_poi(name):
                        continue
                    nm_up = name.upper()
                    if any(sk in nm_up for sk in ("CHRISTMAS TREE", "FIREWOOD PERMIT", "TIMED ENTRY", "MUSEUM TOUR", "CAVE TOUR", "VISITOR CENTER PASS")):
                        continue
                    # Drop administrative Ranger District offices, Ranger Stations, Visitor Centers, HQ & generic wrappers
                    if is_excluded_admin_office_poi(name, ftype):
                        continue
                    if is_excluded_ohv_staging_poi(name, ftype) and not any(k in nm_up for k in ("CAMPGROUND", "TRAILHEAD", "OVERLOOK", "LOOKOUT", "WATERFALL")):
                        continue
                    # W4L2-10: Reject mislocated MS Rattle Snake Bay downtown Beaumont coordinate
                    if st == "ms" and "rattle" in nm_up.lower() and "bay" in nm_up.lower() and (31.160 <= lat <= 31.175 and -88.932 <= lon <= -88.918):
                        continue

                    acts = fac_acts.get(fid, set())
                    acts_blob = " ".join(acts)
                    kw = (r.get("Keywords") or "").upper()
                    blob = f"{nm_up} {ftype} {acts_blob} {kw}"
                    sites = fac_camp_count.get(fid, 0)
                    max_ft = fac_max_ft.get(fid, 0)
                    reservable = (r.get("Reservable") or "").strip().lower() == "true"

                    has_explicit_ohv_name = bool(re.search(r"\b(?:ohv|orv|atv|off[- ]?highway|off[- ]?road|motorized|staging)\b", f"{nm_up} {ftype}", re.IGNORECASE))
                    is_viewpoint_only = (sites == 0) and bool(re.search(r"\b(?:overlook|lookout|viewpoint|crest)\b", nm_up, re.IGNORECASE)) and "CAMP" not in nm_up

                    if is_viewpoint_only:
                        cat = "overlook"
                        score = 60
                    elif has_explicit_ohv_name and not is_excluded_ohv_staging_poi(name, ftype):
                        cat = "ohv_staging"
                        score = 74
                    elif "CAMPGROUND" in ftype or "CAMPGROUND" in nm_up or sites >= 3:
                        cat = "campground"
                        score = 62 + min(18, int(3 * math.log2(1 + sites)))
                    elif any(k in blob for k in ("MOUNTAIN BIK", "MTB", "BIKE PARK")) and "TRAIL" in blob and not is_horse_only_trailhead(name):
                        cat = "mtb_trailhead"
                        score = 68
                    elif "TRAILHEAD" in ftype or "TRAILHEAD" in nm_up:
                        cat = "trailhead"
                        score = 56
                    elif "OVERLOOK" in nm_up or "LOOKOUT" in nm_up:
                        cat = "overlook"
                        score = 60
                    elif "CAMP" in ftype or "CABIN" in ftype:
                        cat = "campground"
                        score = 54
                    else:
                        continue

                    if reservable:
                        score = min(90, score + 8)

                    agency, operator_disp = _resolve_ridb_agency(r, fid, name)
                    fee_raw = strip_clean_text(r.get("FacilityUseFeeDescription"), max_len=110)
                    is_fee = reservable or bool(fee_raw and "free" not in fee_raw.lower() and "no fee" not in fee_raw.lower())
                    fee_parts = []
                    if reservable:
                        fee_parts.append("Reservable (Recreation.gov)")
                    if fee_raw:
                        fee_parts.append(fee_raw)
                    fee_note = " • ".join(fee_parts) if fee_parts else ("Federal Recreation Fee" if is_fee else "Public Free")

                    desc_parts = []
                    if sites > 0:
                        desc_parts.append(f"{sites} campsites")
                    if max_ft >= 15:
                        desc_parts.append(f"Max RV/trailer {max_ft} ft")
                    raw_desc = strip_clean_text(r.get("FacilityDescription"), max_len=150)
                    if raw_desc:
                        desc_parts.append(raw_desc)
                    desc = " • ".join(desc_parts)

                    feat = _make_destination_feature(
                        lon=lon,
                        lat=lat,
                        name=name,
                        category=cat,
                        access_type="public_fee" if is_fee else "public_free",
                        fee_note=fee_note,
                        trailer_parking=(max_ft >= 20 or cat == "ohv_staging"),
                        camping=(cat == "campground" or sites > 0),
                        operator=operator_disp,
                        agency=agency,
                        description=desc,
                        source="ridb",
                        source_license="Public Domain",
                        state_code=st,
                        score=score,
                    )
                    if feat is not None:
                        by_state[st].append(feat)
    return by_state


def _norm_poi_name(name: str) -> str:
    s = re.sub(r"\([^)]*\)", " ", (name or "").lower())
    s = re.sub(r"[^a-z0-9]+", " ", s).strip()
    for stop in ("campground", "trailhead", "recreation area", "ohv", "orv", "area", "park", "staging"):
        s = re.sub(rf"\b{stop}\b", "", s)
    return re.sub(r"\s+", " ", s).strip()


def deduplicate_destinations(dests: list[dict[str, Any]], radius_deg: float = 0.0025) -> list[dict[str, Any]]:
    """Deduplicate overlapping destinations (~250m) with priority: curated > blm > usfs > ridb."""
    priority = {"curated_ohv_dir": 0, "blm_rec": 1, "usfs_rec": 2, "ridb": 3}
    ordered = sorted(
        dests,
        key=lambda f: (
            priority.get(str((f.get("properties") or {}).get("source") or ""), 9),
            -int((f.get("properties") or {}).get("score") or 0),
        ),
    )
    kept: list[dict[str, Any]] = []
    # Spatial grid index (~250m buckets)
    grid: dict[tuple[int, int], list[int]] = {}

    for feat in ordered:
        coords = (feat.get("geometry") or {}).get("coordinates") or []
        if len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        p = feat.get("properties") or {}
        cat = str(p.get("category") or "")
        raw_nm = str(p.get("name") or "").strip().lower()
        nm_norm = _norm_poi_name(raw_nm)
        gx, gy = int(math.floor(lon / radius_deg)), int(math.floor(lat / radius_deg))

        dup_idx: int | None = None
        for dx in (-1, 0, 1):
            for dy in (-1, 0, 1):
                for ki in grid.get((gx + dx, gy + dy), ()):
                    kp = kept[ki]["properties"]
                    kc = kept[ki]["geometry"]["coordinates"]
                    dlon, dlat = abs(kc[0] - lon), abs(kc[1] - lat)
                    if dlon > radius_deg or dlat > radius_deg:
                        continue
                    kcat = str(kp.get("category") or "")
                    kraw = str(kp.get("name") or "").strip().lower()
                    # Identical exact name within ~150m collapses multi-layer clones (e.g. Imperial Dam 3x)
                    if raw_nm and raw_nm == kraw and dlon < 0.0015 and dlat < 0.0015:
                        dup_idx = ki
                        break
                    same_group = (
                        (kcat == cat)
                        or ({kcat, cat} <= {"ohv_park", "ohv_staging", "trailhead"})
                        or ({kcat, cat} <= {"mtb_trailhead", "trailhead"})
                    )
                    if not same_group:
                        continue
                    knm = _norm_poi_name(kraw)
                    if nm_norm and knm and (nm_norm == knm or nm_norm in knm or knm in nm_norm):
                        dup_idx = ki
                        break
                    if dlon < 0.0006 and dlat < 0.0006 and kcat == cat:
                        dup_idx = ki
                        break
                if dup_idx is not None:
                    break
            if dup_idx is not None:
                break

        if dup_idx is not None:
            # Merge helpful boolean amenities & authoritative fee status from federal duplicates
            kp = kept[dup_idx]["properties"]
            if p.get("trailerParking"):
                kp["trailerParking"] = True
            if p.get("camping"):
                kp["camping"] = True
            if not kp.get("description") and p.get("description"):
                kp["description"] = p["description"]
            if not kp.get("allowedVehicles") and p.get("allowedVehicles"):
                kp["allowedVehicles"] = p["allowedVehicles"]
            if (
                kp.get("source") != "curated_ohv_dir"
                and kp.get("accessType") == "public_free"
                and p.get("accessType") == "public_fee"
            ):
                kp["accessType"] = "public_fee"
                if p.get("feeNote"):
                    kp["feeNote"] = p["feeNote"]
            continue

        idx = len(kept)
        kept.append(feat)
        grid.setdefault((gx, gy), []).append(idx)

    return kept


# ---------------------------------------------------------------------------
# Stage 1: Harvest & Partition All Federal Public-Domain Data Across 50 States
# ---------------------------------------------------------------------------

async def _harvest_blm_and_nps_async(raw_dir: Path, *, min_free_gb: float = MIN_SAFE_FREE_GB) -> dict[str, Path]:
    """Harvest BLM GTLF (5 layers), BLM OHV Open Areas, BLM Rec Sites, BLM Top MTB, and NPS Bike Trails."""
    out_paths: dict[str, Path] = {}
    rest_dir = raw_dir / "rest"
    rest_dir.mkdir(parents=True, exist_ok=True)

    async def _fetch_one(key: str, cfg: dict[str, Any]) -> None:
        dest = rest_dir / f"{key}.geojsonl"
        done_marker = rest_dir / f"{key}.done"
        if done_marker.exists() and dest.exists():
            out_paths[key] = dest
            print(f"[gov_cache] cached {key}: {dest.stat().st_size / 1e6:.1f} MB", flush=True)
            return
        urls = [cfg["url"]]
        if cfg.get("fallback_url"):
            urls.append(cfg["fallback_url"])
        last_exc: Exception | None = None
        for u in urls:
            try:
                stats = await harvest_arcgis_layer_async(
                    u,
                    dest,
                    where=cfg.get("where", "1=1"),
                    out_fields=cfg.get("out_fields", "*"),
                    concurrency=12,
                    min_free_gb=min_free_gb,
                    max_error_ratio=0.05,
                )
                done_marker.write_text(
                    json.dumps({"url": u, "features": stats.feature_count, "elapsed": round(stats.elapsed_sec, 1)}),
                    encoding="utf-8",
                )
                out_paths[key] = dest
                print(
                    f"[gov_cache] harvested {key}: {stats.feature_count:,} feats in {stats.elapsed_sec:.1f}s ({dest.stat().st_size / 1e6:.1f} MB)",
                    flush=True,
                )
                return
            except Exception as exc:
                last_exc = exc
                print(f"[gov_cache] WARN {key} failed on {u[:80]}: {exc}", flush=True)
        print(f"[gov_cache] ERROR {key} exhausted all URLs: {last_exc}", flush=True)
        dest.touch(exist_ok=True)
        out_paths[key] = dest

    # Run medium/small REST services first, then the 4 large BLM GTLF layers in parallel (bounded)
    small_keys = [k for k in BLM_REST_SOURCES if not k.startswith("blm_gtlf_roads")]
    large_keys = [k for k in BLM_REST_SOURCES if k.startswith("blm_gtlf_roads")]
    await asyncio.gather(*(_fetch_one(k, BLM_REST_SOURCES[k]) for k in small_keys))
    for k in large_keys:
        await _fetch_one(k, BLM_REST_SOURCES[k])
    return out_paths


def prepare_national_gov_cache(
    cache_dir: Path = DEFAULT_CACHE_DIR,
    nat_out_dir: Path = DEFAULT_NAT_OUT_DIR,
    *,
    force_repartition: bool = False,
    cleanup_raw_after: bool = True,
    target_states: set[str] | None = None,
) -> Path:
    """Download/harvest all federal public-domain datasets once and partition into per-state shards."""
    cache_dir = Path(cache_dir)
    raw_dir = cache_dir / "raw"
    by_state_dir = cache_dir / "by_state"
    done_flag = by_state_dir / "_partition_complete.json"
    active_states = tuple(sorted(s.lower() for s in target_states if s.lower() in STATE_NAMES)) if target_states else ALL_50_STATES
    active_set = frozenset(active_states)
    if not force_repartition and done_flag.exists():
        all_present = all((by_state_dir / st / "riding_destinations.geojsonl").exists() for st in active_states)
        if all_present:
            print(f"[gov_cache] reusing existing partitioned cache at {by_state_dir}", flush=True)
            return by_state_dir

    raw_dir.mkdir(parents=True, exist_ok=True)
    ensure_free_disk(cache_dir, min_free_gb=MIN_SAFE_FREE_GB, context="prepare_national_gov_cache")

    # 1. Ensure USFS bulk GDBs + RIDB ZIP are downloaded
    async def _fetch_all_downloads() -> dict[str, Path]:
        dl_tasks = []
        for fname, url in USFS_BULK_URLS.items():
            dl_tasks.append(download_file_async(url, raw_dir / fname, connections=4, min_free_gb=MIN_SAFE_FREE_GB))
        dl_tasks.append(download_file_async(RIDB_BULK_URL, raw_dir / "RIDBFullExport_V1_CSV.zip", connections=4, min_free_gb=MIN_SAFE_FREE_GB))
        await asyncio.gather(*dl_tasks)
        return await _harvest_blm_and_nps_async(raw_dir, min_free_gb=MIN_SAFE_FREE_GB)

    rest_paths = asyncio.run(_fetch_all_downloads())
    print(f"[gov_cache] all federal downloads & REST harvests ready; free disk = {get_free_disk_gb(cache_dir):.2f} GB", flush=True)

    # 2. Load 50-state polygons + NWPS Wilderness polygons
    cb_zip = nat_out_dir / "tiger" / "cb_2025_us_state_500k.zip"
    if not cb_zip.exists():
        asyncio.run(
            download_file_async(
                "https://www2.census.gov/geo/tiger/GENZ2025/shp/cb_2025_us_state_500k.zip",
                raw_dir / "cb_2025_us_state_500k.zip",
                min_free_gb=MIN_SAFE_FREE_GB,
            )
        )
        cb_zip = raw_dir / "cb_2025_us_state_500k.zip"

    state_polys = load_state_polygons_50(cb_zip, scratch_dir=cache_dir)
    nwps_pq = nat_out_dir / "usfws" / "nwps_wilderness.parquet"
    w_geoms, w_tree = load_nwps_wilderness_geoms(nwps_pq)
    padus_pq = nat_out_dir / "padus" / "padus_4_1_fee.parquet"
    ban_geoms, ban_tree = load_strict_bike_ban_geoms(padus_pq)
    print(f"[gov_cache] loaded {len(state_polys)} state polygons, {len(w_geoms)} NWPS Wilderness & {len(ban_geoms)} strict bike-ban park polygons", flush=True)

    # Spatial index for fast 50-state EXACT assignment (prepared GEOS polygons = ~100x faster, ZERO border spillover!)
    st_codes = sorted(state_polys.keys())
    st_exact_geoms = [state_polys[s]["geom"] for s in st_codes]
    st_prep_exact = [prep(g) for g in st_exact_geoms]
    st_tree = STRtree(st_exact_geoms)

    # Per-state Wilderness (+ strict park bike-ban for MTB) slices for ultra-fast local clipping
    st_wilderness: dict[str, tuple[list[Any], STRtree | None]] = {}
    st_wilderness_mtb: dict[str, tuple[list[Any], STRtree | None]] = {}
    for st in active_states:
        sg = state_polys[st]["geom"]
        w_hits = [w_geoms[int(i)] for i in w_tree.query(sg) if w_geoms[int(i)].intersects(sg)] if w_tree is not None else []
        b_hits = [ban_geoms[int(i)] for i in ban_tree.query(sg) if ban_geoms[int(i)].intersects(sg)] if ban_tree is not None else []
        st_wilderness[st] = (w_hits, STRtree(w_hits) if w_hits else None)
        mtb_hits = w_hits + b_hits
        st_wilderness_mtb[st] = (mtb_hits, STRtree(mtb_hits) if mtb_hits else None)

    st_code_to_idx = {s: idx for idx, s in enumerate(st_codes)}

    def _matching_states_for_geom(shp: Any, hint_state: str | None = None, exact_point: bool = False) -> list[str]:
        if exact_point and hint_state:
            hs = hint_state.strip().lower()
            if hs in st_code_to_idx and st_prep_exact[st_code_to_idx[hs]].intersects(shp):
                return [hs] if hs in active_set else []
        idxs = st_tree.query(shp)
        hits: list[str] = []
        for idx in idxs:
            i = int(idx)
            if st_prep_exact[i].intersects(shp):
                cand = st_codes[i]
                if exact_point:
                    return [cand] if cand in active_set else []
                if cand in active_set:
                    hits.append(cand)
        return hits

    def _clip_poly_to_state(shp: Any, st: str) -> Any | None:
        i = st_code_to_idx.get(st)
        if i is None:
            return shp
        if st_prep_exact[i].covers(shp):
            return shp
        try:
            inter = shp.intersection(st_exact_geoms[i])
            if inter.is_empty:
                return None
            if inter.geom_type in ("Polygon", "MultiPolygon"):
                return inter
            if inter.geom_type == "GeometryCollection":
                polys = [g for g in inter.geoms if g.geom_type in ("Polygon", "MultiPolygon") and not g.is_empty]
                if not polys:
                    return None
                return polys[0] if len(polys) == 1 else unary_union(polys)
            return None
        except Exception:
            return shp

    def _clip_line_to_state(shp: Any, st: str) -> Any | None:
        i = st_code_to_idx.get(st)
        if i is None:
            return shp
        if st_prep_exact[i].covers(shp):
            return shp
        try:
            inter = shp.intersection(st_exact_geoms[i])
            if inter.is_empty:
                return None
            if inter.geom_type in ("LineString", "MultiLineString"):
                return inter
            if inter.geom_type == "GeometryCollection":
                lns = [g for g in inter.geoms if g.geom_type in ("LineString", "MultiLineString") and not g.is_empty]
                if not lns:
                    return None
                return lns[0] if len(lns) == 1 else unary_union(lns)
            return None
        except Exception:
            return shp

    # Prepare per-state output directories & open GeoJSONL writers cleanly per stage
    if by_state_dir.exists():
        shutil.rmtree(by_state_dir, ignore_errors=True)
    for st in active_states:
        (by_state_dir / st).mkdir(parents=True, exist_ok=True)

    # Save 50-state bboxes for worker compilation
    (by_state_dir / "_state_bboxes.json").write_text(
        json.dumps({st: state_polys[st]["bbox"] for st in st_codes}, indent=2),
        encoding="utf-8",
    )

    def _open_layer_handles(layer_name: str, mode: str = "a") -> dict[str, Any]:
        return {st: (by_state_dir / st / f"{layer_name}.geojsonl").open(mode, encoding="utf-8") for st in active_states}

    def _close_handles(handles: dict[str, Any]) -> None:
        for fh in handles.values():
            fh.close()

    # ------------------------------------------------------------------
    # Step A: USFS MVUM Roads & Trails -> forest_name_map + ohv_trails
    # ------------------------------------------------------------------
    # First build a quick trail enrichment map from Trans_Trail_NFS_Publish (surface & grade for MVUM trails)
    forest_name_map: dict[str, str] = {}
    trail_enrich_map: dict[tuple[str, str], dict[str, Any]] = {}

    # Pass 1 on MVUM Roads -> forest_name_map + ohv_trails
    print("[gov_cache] streaming USFS MVUM Roads...", flush=True)
    ohv_handles = _open_layer_handles("ohv_trails", "w")
    usfs_mvum_counts = {"roads": 0, "trails": 0}
    try:
        mvum_rd_zip = raw_dir / "Trans_MVUM_Road.gdb.zip"
        for shp, p in _iter_gdb_shapely_fast(mvum_rd_zip, scratch_dir=cache_dir):
            ao = clean_str(get_prop_ci(p, "ADMINORG")) or ""
            fn = clean_str(get_prop_ci(p, "FORESTNAME")) or ""
            if len(ao) >= 4 and fn and ao[:4] not in forest_name_map:
                forest_name_map[ao[:4]] = fn
            feat = {"type": "Feature", "geometry": None, "properties": p}
            for st in _matching_states_for_geom(shp):
                st_shp = _clip_line_to_state(shp, st)
                if st_shp is None:
                    continue
                wg, wt = st_wilderness[st]
                nf = normalize_usfs_ohv_feature(
                    feat,
                    route_type="road",
                    state_code=st,
                    forest_name_map=forest_name_map,
                    wilderness_geoms=wg,
                    wilderness_tree=wt,
                    geom_shp=st_shp,
                )
                if nf is not None:
                    ohv_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                    usfs_mvum_counts["roads"] += 1
        print(f"[gov_cache] USFS MVUM Roads emitted: {usfs_mvum_counts['roads']:,} ({len(forest_name_map)} forests mapped)", flush=True)
    finally:
        _close_handles(ohv_handles)

    # Step B: USFS NFS Trails -> mtb_trails + build trail_enrich_map for MVUM Trails!
    print("[gov_cache] streaming USFS NFS Trails...", flush=True)
    mtb_handles = _open_layer_handles("mtb_trails", "w")
    usfs_mtb_count = 0
    try:
        trails_zip = raw_dir / "Trans_Trail_NFS_Publish.gdb.zip"
        for shp, p in _iter_gdb_shapely_fast(trails_zip, scratch_dir=cache_dir):
            tno = (clean_str(get_prop_ci(p, "TRAIL_NO")) or "").upper()
            ao = (clean_str(get_prop_ci(p, "ADMIN_ORG", "MANAGING_ORG")) or "")[:4]
            surf = clean_str(get_prop_ci(p, "TRAIL_SURFACE")) or ""
            grade = parse_usfs_grade_pct(get_prop_ci(p, "TYPICAL_TRAIL_GRADE"))
            if tno and (surf or grade is not None):
                rec = {"surface": surf, "maxGradePct": grade}
                if (tno, ao) not in trail_enrich_map:
                    trail_enrich_map[(tno, ao)] = rec
                if (tno, "") not in trail_enrich_map:
                    trail_enrich_map[(tno, "")] = rec
            feat = {"type": "Feature", "geometry": None, "properties": p}
            for st in _matching_states_for_geom(shp):
                st_shp = _clip_line_to_state(shp, st)
                if st_shp is None:
                    continue
                wg, wt = st_wilderness_mtb[st]
                nf = normalize_usfs_mtb_feature(
                    feat,
                    state_code=st,
                    forest_name_map=forest_name_map,
                    wilderness_geoms=wg,
                    wilderness_tree=wt,
                    geom_shp=st_shp,
                )
                if nf is not None:
                    mtb_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                    usfs_mtb_count += 1
        print(f"[gov_cache] USFS Bike-Legal MTB Trails emitted: {usfs_mtb_count:,}", flush=True)
    finally:
        _close_handles(mtb_handles)

    # Step C: USFS MVUM Trails -> ohv_trails (enriched with surface & grade!)
    print("[gov_cache] streaming USFS MVUM Trails...", flush=True)
    ohv_handles = _open_layer_handles("ohv_trails", "a")
    try:
        mvum_tr_zip = raw_dir / "Trans_MVUM_Trail.gdb.zip"
        for shp, p in _iter_gdb_shapely_fast(mvum_tr_zip, scratch_dir=cache_dir):
            feat = {"type": "Feature", "geometry": None, "properties": p}
            for st in _matching_states_for_geom(shp):
                st_shp = _clip_line_to_state(shp, st)
                if st_shp is None:
                    continue
                wg, wt = st_wilderness[st]
                nf = normalize_usfs_ohv_feature(
                    feat,
                    route_type="trail",
                    state_code=st,
                    forest_name_map=forest_name_map,
                    trail_enrich_map=trail_enrich_map,
                    wilderness_geoms=wg,
                    wilderness_tree=wt,
                    geom_shp=st_shp,
                )
                if nf is not None:
                    ohv_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                    usfs_mvum_counts["trails"] += 1
        print(f"[gov_cache] USFS MVUM Trails emitted: {usfs_mvum_counts['trails']:,}", flush=True)

        # Step C2 (DATA-04 permanent guard): USFS Region 8 omits Alabama (ADMIN_ORG 0801*) from
        # national Trans_MVUM_Road & Trans_MVUM_Trail GDBs. Inject open AL NFSR roads from cached
        # EDW_RoadBasic_01/0 + the 7 official <=50" ATV loops (Kentuck ORV Loops 1-5 & Flint Creek A-B)
        # from Trans_Trail_NFS_Publish so Alabama NEVER loses its 793+ USFS motorized routes!
        al_roadbasic_path = raw_dir / "rest" / "al_usfs_roadbasic.geojsonl"
        al_forest_map = {
            "080101": ("William B. Bankhead National Forest", "Bankhead Ranger District"),
            "080102": ("Conecuh National Forest", "Conecuh Ranger District"),
            "080103": ("Talladega National Forest", "Oakmulgee Ranger District"),
            "080104": ("Talladega National Forest", "Talladega Ranger District"),
            "080105": ("Tuskegee National Forest", "Tuskegee Ranger District"),
            "080106": ("Talladega National Forest", "Shoal Creek Ranger District"),
        }
        al_wg, al_wt = st_wilderness.get("al", ([], None))
        al_injected_roads = 0
        if "al" in active_set and al_roadbasic_path.exists():
            with al_roadbasic_path.open("r", encoding="utf-8") as rfh:
                for line in rfh:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        rf = json.loads(s)
                        rshp = shape(rf["geometry"])
                    except Exception:
                        continue
                    st_shp = _clip_line_to_state(rshp, "al")
                    if st_shp is None:
                        continue
                    rp = dict(rf.get("properties") or {})
                    ao6 = str(get_prop_ci(rp, "ADMIN_ORG", "MANAGING_ORG") or "")[:6]
                    fn, dn = al_forest_map.get(ao6, ("National Forests in Alabama", ""))
                    rp.setdefault("FORESTNAME", fn)
                    rp.setdefault("DISTRICTNAME", dn)
                    rp.setdefault("SYMBOL", "3")
                    rp.setdefault("MVUM_SYMBOL_NAME", "Roads open to highway legal vehicles only, Yearlong")
                    rp.setdefault("PASSENGERVEHICLE", "open")
                    rp.setdefault("PASSENGERVEHICLE_DATESOPEN", "01/01-12/31")
                    rp.setdefault("HIGHCLEARANCEVEHICLE", "open")
                    rp.setdefault("HIGHCLEARANCEVEHICLE_DATESOPEN", "01/01-12/31")
                    nf = normalize_usfs_ohv_feature(
                        {"type": "Feature", "geometry": None, "properties": rp},
                        route_type="road",
                        state_code="al",
                        forest_name_map=forest_name_map,
                        wilderness_geoms=al_wg,
                        wilderness_tree=al_wt,
                        geom_shp=st_shp,
                    )
                    if nf is not None:
                        ohv_handles["al"].write(json.dumps(nf, separators=(",", ":")) + "\n")
                        al_injected_roads += 1
        al_injected_trails = 0
        trails_zip_al = raw_dir / "Trans_Trail_NFS_Publish.gdb.zip"
        if "al" in active_set and trails_zip_al.exists():
            for shp, tp in _iter_gdb_shapely_fast(trails_zip_al, scratch_dir=cache_dir):
                ao = str(get_prop_ci(tp, "ADMIN_ORG", "MANAGING_ORG") or "")
                if not ao.startswith("0801"):
                    continue
                if str(get_prop_ci(tp, "TERRA_MOTORIZED") or "").upper() != "Y":
                    continue
                st_shp = _clip_line_to_state(shp, "al")
                if st_shp is None:
                    continue
                fn, dn = al_forest_map.get(ao[:6], ("National Forests in Alabama", ""))
                atv_dates = clean_str(get_prop_ci(tp, "ATV_MANAGED", "ATV_ACCPT")) or "04/01-12/31"
                moto_dates = clean_str(get_prop_ci(tp, "MOTORCYCLE_MANAGED", "MOTORCYCLE_ACCPT")) or atv_dates
                is_seas = atv_dates != "01/01-12/31"
                m_props = {
                    "ID": clean_str(get_prop_ci(tp, "TRAIL_NO")) or "",
                    "NAME": clean_str(get_prop_ci(tp, "TRAIL_NAME")) or "",
                    "ADMINORG": ao,
                    "FORESTNAME": fn,
                    "DISTRICTNAME": dn,
                    "SYMBOL": "8" if is_seas else "7",
                    "MVUM_SYMBOL_NAME": (
                        'Trails open to vehicles 50" or less in width, Seasonal'
                        if is_seas
                        else 'Trails open to vehicles 50" or less in width, Yearlong'
                    ),
                    "ATV": "open",
                    "ATV_DATESOPEN": atv_dates,
                    "MOTORCYCLE": "open",
                    "MOTORCYCLE_DATESOPEN": moto_dates,
                    "GIS_MILES": get_prop_ci(tp, "GIS_MILES"),
                    "SURFACETYPE": get_prop_ci(tp, "TRAIL_SURFACE"),
                }
                nf = normalize_usfs_ohv_feature(
                    {"type": "Feature", "geometry": None, "properties": m_props},
                    route_type="trail",
                    state_code="al",
                    forest_name_map=forest_name_map,
                    trail_enrich_map=trail_enrich_map,
                    wilderness_geoms=al_wg,
                    wilderness_tree=al_wt,
                    geom_shp=st_shp,
                )
                if nf is not None:
                    ohv_handles["al"].write(json.dumps(nf, separators=(",", ":")) + "\n")
                    al_injected_trails += 1
        if al_injected_roads or al_injected_trails:
            print(f"[gov_cache] AL DATA-04 injected: {al_injected_roads} NFSR roads + {al_injected_trails} <=50\" ATV trails", flush=True)
    finally:
        _close_handles(ohv_handles)
    trail_enrich_map.clear()

    # Step D: BLM GTLF Motorized (L0-L3) -> ohv_trails
    ohv_handles = _open_layer_handles("ohv_trails", "a")
    blm_ohv_count = 0
    try:
        for key, def_rt, is_lim in (
            ("blm_gtlf_roads_open", "road", False),
            ("blm_gtlf_roads_limited", "road", True),
            ("blm_gtlf_trails_open", "trail", False),
            ("blm_gtlf_trails_limited", "trail", True),
        ):
            fpath = rest_paths.get(key)
            if not fpath or not fpath.exists():
                continue
            with fpath.open("r", encoding="utf-8") as fh:
                for line in fh:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        feat = json.loads(s)
                        shp = shape(feat["geometry"])
                    except Exception:
                        continue
                    hint = clean_str((feat.get("properties") or {}).get("ADMIN_ST"))
                    for st in _matching_states_for_geom(shp, hint_state=hint):
                        st_shp = _clip_line_to_state(shp, st)
                        if st_shp is None:
                            continue
                        wg, wt = st_wilderness[st]
                        clipped_feat = {"type": "Feature", "geometry": mapping(st_shp), "properties": feat.get("properties") or {}}
                        nf = normalize_blm_ohv_feature(
                            clipped_feat,
                            default_route_type=def_rt,
                            is_limited=is_lim,
                            state_code=st,
                            wilderness_geoms=wg,
                            wilderness_tree=wt,
                        )
                        if nf is not None:
                            ohv_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                            blm_ohv_count += 1
        print(f"[gov_cache] BLM GTLF Motorized emitted: {blm_ohv_count:,}", flush=True)
    finally:
        _close_handles(ohv_handles)

    # Step E: BLM GTLF L4 + BLM Top MTB L5 + NPS Whitelisted Bike Trails -> mtb_trails
    mtb_handles = _open_layer_handles("mtb_trails", "a")
    blm_mtb_count = 0
    nps_mtb_count = 0
    try:
        for key in ("blm_gtlf_nonmot_bike", "blm_top_mtb_lines"):
            fpath = rest_paths.get(key)
            if not fpath or not fpath.exists():
                continue
            with fpath.open("r", encoding="utf-8") as fh:
                for line in fh:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        feat = json.loads(s)
                        shp = shape(feat["geometry"])
                    except Exception:
                        continue
                    hint = clean_str((feat.get("properties") or {}).get("ADMIN_ST"))
                    for st in _matching_states_for_geom(shp, hint_state=hint):
                        st_shp = _clip_line_to_state(shp, st)
                        if st_shp is None:
                            continue
                        wg, wt = st_wilderness_mtb[st]
                        clipped_feat = {"type": "Feature", "geometry": mapping(st_shp), "properties": feat.get("properties") or {}}
                        nf = normalize_blm_mtb_feature(clipped_feat, state_code=st, wilderness_geoms=wg, wilderness_tree=wt)
                        if nf is not None:
                            mtb_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                            blm_mtb_count += 1
        nps_path = rest_paths.get("nps_bike_trails")
        if nps_path and nps_path.exists():
            with nps_path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        feat = json.loads(s)
                        shp = shape(feat["geometry"])
                    except Exception:
                        continue
                    for st in _matching_states_for_geom(shp):
                        st_shp = _clip_line_to_state(shp, st)
                        if st_shp is None:
                            continue
                        wg, wt = st_wilderness_mtb[st]
                        clipped_feat = {"type": "Feature", "geometry": mapping(st_shp), "properties": feat.get("properties") or {}}
                        nf = normalize_nps_mtb_feature(clipped_feat, state_code=st, wilderness_geoms=wg, wilderness_tree=wt)
                        if nf is not None:
                            mtb_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                            nps_mtb_count += 1
        print(f"[gov_cache] BLM MTB emitted: {blm_mtb_count:,} | NPS Bike-Legal emitted: {nps_mtb_count:,}", flush=True)
    finally:
        _close_handles(mtb_handles)

    # Step F: BLM OHV Open Area Polygons -> ohv_open_areas
    oa_handles = _open_layer_handles("ohv_open_areas", "w")
    oa_count = 0
    try:
        oa_path = rest_paths.get("blm_ohv_open_areas")
        if oa_path and oa_path.exists():
            with oa_path.open("r", encoding="utf-8") as fh:
                for line in fh:
                    s = line.strip()
                    if not s:
                        continue
                    try:
                        feat = json.loads(s)
                        shp = shape(feat["geometry"])
                    except Exception:
                        continue
                    hint = clean_str((feat.get("properties") or {}).get("ADMIN_ST"))
                    for st in _matching_states_for_geom(shp, hint_state=hint):
                        st_shp = _clip_poly_to_state(shp, st)
                        if st_shp is None:
                            continue
                        wg, wt = st_wilderness[st]
                        clipped_feat = {"type": "Feature", "geometry": mapping(st_shp), "properties": feat.get("properties") or {}}
                        nf = normalize_blm_open_area_feature(clipped_feat, state_code=st, wilderness_geoms=wg, wilderness_tree=wt)
                        if nf is not None:
                            oa_handles[st].write(json.dumps(nf, separators=(",", ":")) + "\n")
                            oa_count += 1
        print(f"[gov_cache] BLM OHV Open Areas emitted: {oa_count:,}", flush=True)
    finally:
        _close_handles(oa_handles)

    # Step G: Riding Destinations (Curated OHV Directory + USFS Rec Sites + BLM Rec Sites + RIDB)
    print("[gov_cache] compiling riding_destinations (Curated + USFS + BLM + RIDB)...", flush=True)
    raw_curated = load_curated_ohv_destinations()
    dests_by_state: dict[str, list[dict[str, Any]]] = {st: [] for st in active_states}
    for st in active_states:
        st_i = st_code_to_idx[st]
        for cf in raw_curated.get(st) or []:
            c = cf["geometry"]["coordinates"]
            pt = Point(float(c[0]), float(c[1]))
            # Never emit a curated destination that sits inside ANOTHER state's exact polygon!
            in_other = any(
                st_codes[int(idx)] != st and st_prep_exact[int(idx)].intersects(pt)
                for idx in st_tree.query(pt)
            )
            if in_other:
                continue
            dests_by_state[st].append(cf)
    ridb_by_state = parse_ridb_zip_to_destinations(raw_dir / "RIDBFullExport_V1_CSV.zip", state_polys)
    for st in active_states:
        dests_by_state[st].extend(ridb_by_state.get(st) or [])

    # USFS Rec Sites (Rec_Infra_RecSite + Rec_RecOpportunities)
    for gname in ("Rec_Infra_RecSite.gdb.zip", "Rec_RecOpportunities.gdb.zip"):
        gpath = raw_dir / gname
        if not gpath.exists():
            continue
        for shp, p in _iter_gdb_shapely_fast(gpath, scratch_dir=cache_dir):
            pt = shp if shp.geom_type == "Point" else shp.representative_point()
            sts = _matching_states_for_geom(pt, exact_point=True)
            if not sts:
                continue
            st = sts[0]
            nf = normalize_usfs_rec_site({"type": "Feature", "geometry": mapping(pt), "properties": p}, state_code=st)
            if nf is not None:
                dests_by_state[st].append(nf)

    # BLM Rec Sites
    for key, lkind in (
        ("blm_rec_ohv_pts", "ohv"),
        ("blm_rec_mtb_pts", "mtb"),
        ("blm_rec_trailheads", "trailhead"),
        ("blm_rec_camping", "camping"),
        ("blm_rec_featured", "featured"),
    ):
        fpath = rest_paths.get(key)
        if not fpath or not fpath.exists():
            continue
        with fpath.open("r", encoding="utf-8") as fh:
            for line in fh:
                s = line.strip()
                if not s:
                    continue
                try:
                    feat = json.loads(s)
                except Exception:
                    continue
                ctr = approx_centroid(feat.get("geometry"))
                if not ctr:
                    continue
                hint = clean_str((feat.get("properties") or {}).get("State") or (feat.get("properties") or {}).get("ContactState"))
                sts = _matching_states_for_geom(Point(ctr[1], ctr[0]), hint_state=hint, exact_point=True)
                if not sts:
                    continue
                st = sts[0]
                nf = normalize_blm_rec_site(feat, layer_kind=lkind, state_code=st)
                if nf is not None:
                    dests_by_state[st].append(nf)

    total_dests = 0
    for st in active_states:
        deduped = deduplicate_destinations(dests_by_state[st])
        with (by_state_dir / st / "riding_destinations.geojsonl").open("w", encoding="utf-8") as fh:
            for f in deduped:
                fh.write(json.dumps(f, separators=(",", ":")) + "\n")
        total_dests += len(deduped)
    print(f"[gov_cache] Riding Destinations deduped & partitioned across {len(active_states)} states: {total_dests:,}", flush=True)

    summary = {
        "usfsMtbSegments": usfs_mtb_count,
        "blmMtbSegments": blm_mtb_count,
        "npsMtbSegments": nps_mtb_count,
        "usfsMvumRoads": usfs_mvum_counts["roads"],
        "usfsMvumTrails": usfs_mvum_counts["trails"],
        "blmOhvSegments": blm_ohv_count,
        "blmOpenAreas": oa_count,
        "destinations": total_dests,
    }
    done_flag.write_text(json.dumps(summary, indent=2), encoding="utf-8")

    # Immediately delete bulky raw downloads to keep disk super lean!
    if cleanup_raw_after and raw_dir.exists():
        shutil.rmtree(raw_dir, ignore_errors=True)
        print(f"[gov_cache] cleaned raw downloads; free disk = {get_free_disk_gb(cache_dir):.2f} GB", flush=True)

    return by_state_dir


# ---------------------------------------------------------------------------
# Stage 2: Per-State Compiler (`{st}_trails_gov.pmtiles` + `_search.db`)
# ---------------------------------------------------------------------------

def _read_geojsonl_list(path: Path) -> list[dict[str, Any]]:
    if not path.exists() or path.stat().st_size == 0:
        return []
    out: list[dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as fh:
        for line in fh:
            s = line.strip()
            if s:
                out.append(json.loads(s))
    return out


_GENERIC_SEARCH_NAMES: frozenset[str] = frozenset({
    "USFS TRAIL", "BLM TRAIL", "NPS BIKE TRAIL", "USFS MOTORIZED ROAD",
    "USFS MOTORIZED TRAIL", "BLM MOTORIZED TRAIL", "BLM PRIMITIVE ROAD",
    "UNNAMED", "NO NAME",
})


def build_search_rows_for_gov_layers(
    state_code: str,
    layers: dict[str, list[dict[str, Any]]],
) -> list[tuple[str, str, str, float, float]]:
    """Build SQLite FTS5 `(title, subtitle, kind, lat, lon)` rows from all 4 gov layers."""
    rows: list[tuple[str, str, str, float, float]] = []
    st_up = state_code.upper()

    # 1. Riding Destinations (highest search utility!)
    for f in layers.get("riding_destinations") or []:
        p = f.get("properties") or {}
        ctr = approx_centroid(f.get("geometry"))
        if not ctr:
            continue
        name = str(p.get("name") or "").strip()
        if not name:
            continue
        cat = str(p.get("category") or "trailhead")
        kind = CATEGORY_TO_SEARCH_KIND.get(cat, "TRAILHEAD")
        cat_label = str(p.get("categoryLabel") or CANONICAL_DESTINATION_CATEGORIES.get(cat, "Trailhead"))
        acc = str(p.get("accessType") or "public_free")
        acc_tag = "Private / Fee" if acc == "private_commercial" else ("Public Fee" if acc == "public_fee" else "Public Free")
        sub_parts = [cat_label, acc_tag]
        if p.get("operator") and str(p["operator"]).upper() != "PRIVATE":
            sub_parts.append(str(p["operator"]))
        sub_parts.append(st_up)
        rows.append((name, " • ".join(sub_parts), kind, ctr[0], ctr[1]))

    # 2. OHV Open Areas
    for f in layers.get("ohv_open_areas") or []:
        p = f.get("properties") or {}
        ctr = approx_centroid(f.get("geometry"))
        if not ctr:
            continue
        name = str(p.get("name") or "").strip()
        if not name:
            continue
        atype = str(p.get("areaType") or "OHV Open Area")
        agency = str(p.get("agency") or "BLM")
        rows.append((name, f"OHV Open Area • {atype} • {agency} • {st_up}", "OHV_OPEN_AREA", ctr[0], ctr[1]))

    # 3. Named MTB Trails
    for f in layers.get("mtb_trails") or []:
        p = f.get("properties") or {}
        name = str(p.get("name") or "").strip()
        if not name or name.upper() in _GENERIC_SEARCH_NAMES:
            continue
        ctr = approx_centroid(f.get("geometry"))
        if not ctr:
            continue
        tsys = str(p.get("trailSystem") or p.get("agency") or "Public Land")
        len_mi = p.get("lengthMi")
        sub_parts = ["MTB Trail (Bike-Legal)", tsys]
        if isinstance(len_mi, (int, float)) and len_mi >= 0.05:
            sub_parts.append(f"{len_mi:.1f} mi")
        sub_parts.append(st_up)
        rows.append((name, " • ".join(sub_parts), "MTB_TRAIL", ctr[0], ctr[1]))

    # 4. Named OHV / 4-Wheeler Routes (W3L2-07: include National Forest / Management Unit in subtitle!)
    vc_labels = {
        "highway_4x4": "4x4 Highway-Legal",
        "all_vehicles": "All OHV / 4x4",
        "utv_sxs": "UTV / SxS",
        "atv_50": '50" ATV',
        "moto_singletrack": "Moto Singletrack",
    }
    for f in layers.get("ohv_trails") or []:
        p = f.get("properties") or {}
        name = str(p.get("name") or "").strip()
        if not name or name.upper() in _GENERIC_SEARCH_NAMES:
            continue
        ctr = approx_centroid(f.get("geometry"))
        if not ctr:
            continue
        vc = vc_labels.get(str(p.get("vehicleClass") or ""), "OHV Route")
        agency = str(p.get("agency") or "USFS")
        unit_label = str(p.get("forestName") or p.get("adminUnit") or "").strip()
        if not unit_label:
            pnote = str(p.get("permitNote") or "").strip()
            first_seg = pnote.split("•")[0].strip() if "•" in pnote else ""
            if first_seg and any(tok in first_seg.lower() for tok in ("forest", "grassland", "blm", "district", "field office")):
                unit_label = first_seg
        sub_parts = [f"OHV / 4-Wheeler ({vc})"]
        if unit_label:
            sub_parts.append(unit_label)
            if agency and agency.upper() not in unit_label.upper():
                sub_parts.append(agency)
        else:
            sub_parts.append(agency)
        if p.get("datesOpen"):
            sub_parts.append(str(p["datesOpen"])[:90])
        sub_parts.append(st_up)
        rows.append((name, " • ".join(sub_parts), "OHV_TRAIL", ctr[0], ctr[1]))

    return rows


def compile_single_state_gov(
    state_code: str,
    by_state_dir: Path,
    out_dir: Path,
    *,
    fallback_bbox: list[float] | None = None,
    state_geom: Any | None = None,
) -> dict[str, Any]:
    """Compile `{st}_trails_gov.pmtiles` and `{st}_trails_gov_search.db` locally for one state."""
    st = state_code.lower()
    t0 = time.monotonic()
    st_in = Path(by_state_dir) / st
    st_out = Path(out_dir) / st
    st_out.mkdir(parents=True, exist_ok=True)

    layers = {
        "mtb_trails": _read_geojsonl_list(st_in / "mtb_trails.geojsonl"),
        "ohv_trails": _read_geojsonl_list(st_in / "ohv_trails.geojsonl"),
        "ohv_open_areas": _read_geojsonl_list(st_in / "ohv_open_areas.geojsonl"),
        "riding_destinations": _read_geojsonl_list(st_in / "riding_destinations.geojsonl"),
    }

    # Enforce strict state polygon containment on destinations (MVT + search DB parity)
    if state_geom is not None:
        st_prep = prep(state_geom)
        layers["riding_destinations"] = [
            f for f in layers["riding_destinations"]
            if (f.get("properties") or {}).get("source") == "curated_ohv_dir"
            or st_prep.intersects(Point(float(f["geometry"]["coordinates"][0]), float(f["geometry"]["coordinates"][1])))
        ]
    if st == "hi":
        layers["riding_destinations"] = [
            f for f in layers["riding_destinations"]
            if not is_in_hi_closed_nw_islands(
                float(f["geometry"]["coordinates"][1]),
                float(f["geometry"]["coordinates"][0]),
            )
        ]

    # Final defensive hygiene assertion before compilation
    for lname, feats in layers.items():
        for ft in feats:
            if is_banned_gov_feature(lname, ft.get("properties") or {}):
                raise RuntimeError(f"HYGIENE BLOCK in {st}/{lname}: {ft.get('properties')}")

    pm_path = st_out / f"{st}_trails_gov.pmtiles"
    db_path = st_out / f"{st}_trails_gov_search.db"

    pm_info = compile_trails_pmtiles(
        layers,
        pm_path,
        min_zoom=7,
        max_zoom=14,
        fallback_bbox=fallback_bbox,
        min_free_gb=MIN_SAFE_FREE_GB,
        work_dir=st_out,
    )
    search_rows = build_search_rows_for_gov_layers(st, layers)
    db_info = write_trails_search_db(db_path, search_rows, state_geom=state_geom)

    elapsed = round(time.monotonic() - t0, 2)
    return {
        "state": st,
        "pmtiles_path": str(pm_path),
        "search_db_path": str(db_path),
        "pmtiles_size": pm_path.stat().st_size,
        "search_db_size": db_path.stat().st_size,
        "mtbSegments": len(layers["mtb_trails"]),
        "ohvSegments": len(layers["ohv_trails"]),
        "openAreaCount": len(layers["ohv_open_areas"]),
        "destinationCount": len(layers["riding_destinations"]),
        "searchRows": db_info["totalRows"],
        "tilesWritten": pm_info.get("tiles_written", 0),
        "elapsedSec": elapsed,
    }


def _compile_worker_entry(args: tuple[str, str, str, list[float] | None, Any | None]) -> dict[str, Any]:
    st, by_state_str, out_str, bbox, st_geom = args
    return compile_single_state_gov(st, Path(by_state_str), Path(out_str), fallback_bbox=bbox, state_geom=st_geom)


def run_gov_pipeline(
    states: list[str],
    *,
    cache_dir: Path = DEFAULT_CACHE_DIR,
    nat_out_dir: Path = DEFAULT_NAT_OUT_DIR,
    stats_dir: Path = DEFAULT_STATS_DIR,
    upload_r2: bool = True,
    cleanup_state_outputs: bool = True,
    cleanup_cache_at_end: bool = False,
    skip_if_stats_exist: bool = False,
    batch_size: int = 8,
    max_workers: int = 6,
) -> list[dict[str, Any]]:
    """Run rolling-batch build, validate, R2 upload, stats emit, and cleanup for target states."""
    target_set = {s.lower() for s in states} if len(states) < len(ALL_50_STATES) else None
    by_state_dir = prepare_national_gov_cache(cache_dir=cache_dir, nat_out_dir=nat_out_dir, target_states=target_set)
    bboxes_path = by_state_dir / "_state_bboxes.json"
    state_bboxes: dict[str, list[float]] = json.loads(bboxes_path.read_text(encoding="utf-8")) if bboxes_path.exists() else {}
    cb_zip = Path(nat_out_dir) / "tiger" / "cb_2025_us_state_500k.zip"
    state_geoms: dict[str, Any] = {}
    if cb_zip.exists():
        sp50 = load_state_polygons_50(cb_zip, scratch_dir=cache_dir)
        state_geoms = {s: info["geom"] for s, info in sp50.items()}

    out_dir = cache_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)
    s3 = r2_sync.create_r2_client() if upload_r2 else None

    todo = []
    results: list[dict[str, Any]] = []
    for st in states:
        st_l = st.lower()
        existing_stats = Path(stats_dir) / f"{st_l}_gov.json"
        if skip_if_stats_exist and existing_stats.exists():
            results.append(json.loads(existing_stats.read_text(encoding="utf-8")))
            continue
        todo.append(st_l)

    print(f"[gov_builder] processing {len(todo)} states (skipped={len(results)}) in batches of {batch_size}, workers={max_workers}", flush=True)

    for b_start in range(0, len(todo), batch_size):
        batch = todo[b_start : b_start + batch_size]
        free_gb = ensure_free_disk(cache_dir, min_free_gb=MIN_SAFE_FREE_GB, context=f"batch {batch}")
        print(f"[gov_builder] === Batch {b_start // batch_size + 1}: {batch} (free={free_gb:.2f} GB) ===", flush=True)

        work_args = [(st, str(by_state_dir), str(out_dir), state_bboxes.get(st), state_geoms.get(st)) for st in batch]
        compiled: list[dict[str, Any]] = []
        if max_workers <= 1 or len(batch) == 1:
            for wa in work_args:
                compiled.append(_compile_worker_entry(wa))
        else:
            with concurrent.futures.ProcessPoolExecutor(max_workers=min(max_workers, len(batch))) as pool:
                for res in pool.map(_compile_worker_entry, work_args):
                    compiled.append(res)

        for info in compiled:
            st = info["state"]
            pm_path = Path(info["pmtiles_path"])
            db_path = Path(info["search_db_path"])

            if upload_r2:
                pm_up = upload_to_state_r2(pm_path, st, verify_pmtiles=True, delete_local=cleanup_state_outputs, client=s3)
                db_up = upload_to_state_r2(db_path, st, verify_pmtiles=False, delete_local=cleanup_state_outputs, client=s3)
                pm_meta = {"name": pm_up["name"], "sizeBytes": pm_up["sizeBytes"], "sha256": pm_up["sha256"]}
                db_meta = {"name": db_up["name"], "sizeBytes": db_up["sizeBytes"], "sha256": db_up["sha256"]}
            else:
                from pipeline.trails_rec.common_trails import compute_file_sha256
                pm_meta = {"name": pm_path.name, "sizeBytes": pm_path.stat().st_size, "sha256": compute_file_sha256(pm_path)}
                db_meta = {"name": db_path.name, "sizeBytes": db_path.stat().st_size, "sha256": compute_file_sha256(db_path)}

            tier_info = STATE_COVERAGE_TIERS.get(st, {"mtbTier": "C", "ohvTier": "D"})
            stats_payload = {
                "state": st,
                "pmtiles": pm_meta,
                "searchDb": db_meta,
                "mtbSegments": info["mtbSegments"],
                "ohvSegments": info["ohvSegments"],
                "openAreaCount": info["openAreaCount"],
                "destinationCount": info["destinationCount"],
                "ohvTier": tier_info["ohvTier"],
                "mtbGovSegments": info["mtbSegments"],
            }
            write_state_stats_json(stats_dir, st, "gov", stats_payload)
            results.append(stats_payload)

            # Delete per-state local build dir & input shard immediately after confirmed R2 upload
            if cleanup_state_outputs and upload_r2:
                shutil.rmtree(out_dir / st, ignore_errors=True)
                shutil.rmtree(by_state_dir / st, ignore_errors=True)

            print(
                f"  [OK] {st.upper()}: mtb={info['mtbSegments']:,} ohv={info['ohvSegments']:,} "
                f"openAreas={info['openAreaCount']} dests={info['destinationCount']:,} "
                f"pmtiles={pm_meta['sizeBytes']/1e6:.2f}MB db={db_meta['sizeBytes']/1e3:.0f}KB "
                f"({info['elapsedSec']}s)",
                flush=True,
            )

    if cleanup_cache_at_end and cache_dir.exists():
        shutil.rmtree(cache_dir, ignore_errors=True)
        print(f"[gov_builder] cleaned full cache dir; free disk = {get_free_disk_gb(PROJECT_ROOT):.2f} GB", flush=True)

    return results


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build & upload 50-state Public-Domain trails_gov packs")
    parser.add_argument("--states", type=str, default="", help="Comma-separated 2-letter state codes (default: all 50)")
    parser.add_argument("--all-50", action="store_true", help="Run all 50 US states")
    parser.add_argument("--no-upload", action="store_true", help="Build locally without uploading to R2")
    parser.add_argument("--skip-existing", action="store_true", help="Skip states whose {st}_gov.json already exists")
    parser.add_argument("--cleanup-cache", action="store_true", help="Delete local national cache after finishing")
    parser.add_argument("--batch-size", type=int, default=8)
    parser.add_argument("--workers", type=int, default=6)
    parser.add_argument("--stats-dir", type=Path, default=DEFAULT_STATS_DIR, help="Directory for per-state {st}_gov.json stats")
    args = parser.parse_args(argv)

    if args.all_50 and args.states.strip():
        parser.error("Cannot combine --all-50 with --states")
    if args.all_50 or not args.states.strip():
        target = list(ALL_50_STATES)
    else:
        target = [s.strip().lower() for s in args.states.split(",") if s.strip()]

    run_gov_pipeline(
        target,
        stats_dir=args.stats_dir,
        upload_r2=not args.no_upload,
        cleanup_state_outputs=not args.no_upload,
        cleanup_cache_at_end=args.cleanup_cache,
        skip_if_stats_exist=args.skip_existing,
        batch_size=args.batch_size,
        max_workers=args.workers,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
