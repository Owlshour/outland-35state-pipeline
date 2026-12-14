"""Montana Prospect Mode Builder (`mt_geology_mining.pmtiles` + `mt_geology_mining_search.db`).

Produces 100% Public-Domain / Open-Government offline vector tiles (z6-z13) and SQLite FTS5 +
spatial geochemistry assay DB for Montana (designed to generalize cleanly to other Western states):

1. `mining_claims_active` (Polygon, z7-z13): BLM MLRS Active Federal Mining Claims (`CSE_NR LIKE 'MT%'`),
   clustered by PLSS aliquot polygon with baked USGS lab mineral percentages + MBMG 1:100k bedrock.
2. `mining_claims_closed` (Polygon, z8-z13): BLM MLRS Recently Closed/Dropped Claims (past 12 months).
3. `mineral_withdrawals` (Polygon, z7-z13): BLM MLRS Federal Withdrawals (closed to mineral entry).
4. `mineral_leases` (Polygon, z7-z13): MT DNRC State Trust Metalliferous/Other Minerals (`MMB_OtherMinerals`),
   MT DNRC Active State Oil & Gas Leases, BLM Locatable Notices & Plans of Operations, BLM Solid Leases & Coal.
5. `geochem_assays` (Point, z6-z13): USGS NGDB Rock (~37.6k) + USGS NGS Stream-Sediment/Soil (~5.1k)
   qualified positive laboratory assays with exact wt%, ppm, ppb, and oz/t mineral percentages.
6. `historic_mines` (Point, z7-z13): USGS Critical Mineral Deposits v3.0 (Sept 2026, with published
   tonnage/grade), USGS National Mine Waste Inventory v2.0 (Oct 2026), USGS MRDS (~10.2k), and MT DEQ
   Abandoned Mine Areas (~7.0k).
7. `mining_districts` (Polygon, z6-z12): MT DEQ Historic Hard Rock Mining Districts (229) + MBMG
   Alluvial & Yogo Sapphire Districts (4).
8. `bedrock_geology` (Polygon, z7-z13): MBMG 1:100,000 Seamless Statewide Montana Bedrock & Surficial
   Geology (~116.9k polygons, zoom-tiered for fast 60 fps WebGL rendering).
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import datetime
import gzip
import hashlib
import io
import json
import math
import os
import re
import sqlite3
import subprocess
import sys
import time
import urllib.request
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Iterable

import mercantile
import shapely
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from pyogrio import raw as pyogrio_raw
from shapely import wkb as shapely_wkb
from shapely.geometry import Point, Polygon, MultiPolygon, box, mapping, shape
from shapely.prepared import prep
from shapely.strtree import STRtree

from pipeline.core.arcgis_fast import harvest_arcgis_layer_async
from pipeline.core.config import PROJECT_ROOT, find_pmtiles_bin
from pipeline.core.schema import finalize_search_db, init_search_db
from pipeline.core.vector_tiler import _encode_mvt_layer, _extract_valid_geom, _pb_bytes, _pb_varint
from pipeline.orchestrator import r2_sync
from pipeline.trails_rec.common_trails import (
    _clip_geom_to_rect,
    compute_file_sha256,
    r2_target_for_state,
    sanitize_trail_text,
    upload_to_state_r2,
)

UA = {"User-Agent": "OutlandMaps-ProspectETL/1.0"}
MT_BBOX = (-116.06, 44.35, -104.03, 49.01)
MT_BBOX_STR = f"{MT_BBOX[0]},{MT_BBOX[1]},{MT_BBOX[2]},{MT_BBOX[3]}"
DEFAULT_WORK_DIR = PROJECT_ROOT / "runs" / "scratch" / "prospect_mt"

# Authoritative Federal & Montana State Public-Domain Endpoints
BLM_HUB_BASE = "https://nlsdbpubgis.blm.gov/arcgishub/rest/services/HUB"
ARCGIS_SOURCES: dict[str, dict[str, Any]] = {
    "blm_claims_active": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Mining_Claims_Not_Closed/FeatureServer/0",
        "where": "CSE_NR LIKE 'MT%'",
        "bbox": None,
        "out_fields": "OBJECTID,CSE_NAME,BLM_PROD,CSE_NR,LEG_CSE_NR,CSE_DISP,CSE_META,RCRD_ACRS,Created,Modified",
        "concurrency": 8,
    },
    "blm_claims_closed": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Mining_Claims_Closed/FeatureServer/0",
        "where": "CSE_NR LIKE 'MT%'",
        "bbox": None,
        "out_fields": "OBJECTID,CSE_NAME,BLM_PROD,CSE_NR,LEG_CSE_NR,CSE_DISP,CSE_META,RCRD_ACRS,Created,Modified",
        "concurrency": 8,
    },
    "blm_withdrawals": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Withdrawals/FeatureServer/1",
        "where": "1=1",
        "bbox": MT_BBOX_STR,
        "out_fields": "*",
        "concurrency": 6,
    },
    "blm_notices": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Locatable_Notices/FeatureServer/0",
        "where": "1=1",
        "bbox": MT_BBOX_STR,
        "out_fields": "*",
        "concurrency": 4,
    },
    "blm_plans_ops": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Locatable_Plans_Of_Operations/FeatureServer/0",
        "where": "1=1",
        "bbox": MT_BBOX_STR,
        "out_fields": "*",
        "concurrency": 4,
    },
    "blm_non_energy_leasables": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Non_Energy_Leasables/FeatureServer/0",
        "where": "1=1",
        "bbox": MT_BBOX_STR,
        "out_fields": "*",
        "concurrency": 4,
    },
    "blm_coal_cases": {
        "url": f"{BLM_HUB_BASE}/BLM_Natl_MLRS_Coal_Cases/FeatureServer/1",
        "where": "1=1",
        "bbox": MT_BBOX_STR,
        "out_fields": "*",
        "concurrency": 4,
    },
    "dnrc_other_minerals": {
        "url": "https://gis.dnrc.mt.gov/arcgis/rest/services/TLMD/TLMS_Services/MapServer/6",
        "where": "1=1",
        "bbox": None,
        "out_fields": "OBJECTID,LInTrctID1,STRID,Othr_GLegl,Othr_GAcre,gisAcres,County1,PrevMining,Geol_Info,Expl_Drill",
        "concurrency": 6,
    },
    "dnrc_og_active_leases": {
        "url": "https://services2.arcgis.com/DRQySz3VhPgOv7Bo/arcgis/rest/services/MMB_Oil_and_Gas_Active_Lease/FeatureServer/1",
        "where": "1=1",
        "bbox": None,
        "out_fields": "OBJECTID,AgreementNumber,PrimaryCustomer,County,OGLeaseAcres,OGLeaseLegal,BeyondPrimTerm,TownshipRangeSection",
        "concurrency": 4,
    },
    "deq_mining_districts": {
        "url": "https://gis.mtdeq.us/hosting/rest/services/Hosted/Montana_Abandoned_Mine_Lands_Hard_Rock_Mining_Districts/FeatureServer/0",
        "where": "1=1",
        "bbox": None,
        "out_fields": "objectid,num,name,alt_name",
        "concurrency": 4,
    },
    "deq_abandoned_mines": {
        "url": "https://gis.mtdeq.us/hosting/rest/services/Hosted/Montana_Abandoned_Mine_Areas/FeatureServer/0",
        "where": "1=1",
        "bbox": None,
        "out_fields": "objectid,mine_name,mine_type,mine_activity,use_status,aml_mine_code",
        "concurrency": 6,
    },
    "mbmg_alluvial_sapphire": {
        "url": "https://services1.arcgis.com/WzgaGdfxzjVsajbb/arcgis/rest/services/Alluvial_Sapphire/FeatureServer/0",
        "where": "1=1",
        "bbox": None,
        "out_fields": "OBJECTID,DISTRICT,Description",
        "concurrency": 2,
    },
    "mbmg_yogo_sapphire": {
        "url": "https://services1.arcgis.com/WzgaGdfxzjVsajbb/arcgis/rest/services/Yogo_Sapphire/FeatureServer/0",
        "where": "1=1",
        "bbox": None,
        "out_fields": "OBJECTID,DISTRICT,Description",
        "concurrency": 2,
    },
    "mbmg_geology_100k": {
        "url": "https://services1.arcgis.com/WzgaGdfxzjVsajbb/arcgis/rest/services/MapUnitPolys100k_DM3/FeatureServer/0",
        "where": "1=1",
        "bbox": None,
        "out_fields": "OBJECTID,MapUnit,Name,Description",
        "concurrency": 10,
    },
    "mt_state_border": {
        "url": "https://services1.arcgis.com/ERdCHt0sNM6dENSD/arcgis/rest/services/Montana_Border/FeatureServer/0",
        "where": "1=1",
        "bbox": None,
        "out_fields": "*",
        "concurrency": 2,
    },
}

USGS_BULK_URLS = {
    "ngdbrock-tab.zip": "https://mrdata.usgs.gov/ngdb/rock/ngdbrock-tab.zip",
    "geochem.zip": "https://mrdata.usgs.gov/geochem/geochem.zip",
    "mrds-csv.zip": "https://mrdata.usgs.gov/mrds/mrds-csv.zip",
}

SCIENCEBASE_ITEMS = {
    "critical_mineral_deposits_v3.zip": ("6464de5bd34ec179a83d9e6c", "critical_mineral_deposits_v3.zip"),
    "USGS_NMWI_v2_shapefiles.zip": ("686317a5d4be025653d31f09", "USGS_NMWI_v2_shapefiles.zip"),
}

# ---------------------------------------------------------------------------
# Pure Helpers & Scientific Formatting (Unit-Tested)
# ---------------------------------------------------------------------------

def haversine_miles(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 3958.7613
    p1 = math.radians(lat1)
    p2 = math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp * 0.5) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl * 0.5) ** 2
    return 2.0 * r * math.asin(min(1.0, math.sqrt(max(0.0, a))))


def epoch_ms_to_date(val: Any) -> str:
    if val is None:
        return ""
    try:
        ms = float(val)
        if ms <= 0:
            return ""
        dt = datetime.datetime.fromtimestamp(ms / 1000.0, tz=datetime.timezone.utc)
        return dt.strftime("%Y-%m-%d")
    except Exception:
        s = str(val).strip()
        return s[:10] if len(s) >= 8 else ""


def format_plss_legal(cse_meta: str) -> str:
    """Format BLM `CSE_META` like 'MT 20 0040N 0070W 003 A SESW|...' into 'T4N R7W Sec 3 (SESW, NESW)'."""
    raw = (cse_meta or "").strip()
    if not raw:
        return ""
    by_trs: dict[tuple[str, str, str], list[str]] = defaultdict(list)
    for part in raw.split("|"):
        toks = part.strip().split()
        if len(toks) < 5:
            continue
        t_raw, r_raw, s_raw = toks[2], toks[3], toks[4]
        aliquot = toks[6] if len(toks) >= 7 else (toks[5] if len(toks) >= 6 and toks[5] != "A" else "")
        def _clean_tr(tok: str) -> str:
            m = re.match(r"^0*(\d+)0?([NSEW])$", tok.upper())
            if not m:
                return tok.lstrip("0") or tok
            num = m.group(1)
            hemi = m.group(2)
            # BLM encodes tenths as trailing digit (e.g. 0040N -> 4N, 0045N -> 4.5N)
            raw_num = tok[:-1].lstrip("0") or "0"
            if len(raw_num) >= 2 and raw_num.endswith("0"):
                return f"{int(raw_num[:-1])}{hemi}"
            if len(raw_num) >= 2 and raw_num.endswith("5"):
                return f"{int(raw_num[:-1])}.5{hemi}"
            return f"{int(num)}{hemi}"
        t_clean = _clean_tr(t_raw)
        r_clean = _clean_tr(r_raw)
        s_clean = s_raw.lstrip("0") or s_raw
        key = (t_clean, r_clean, s_clean)
        if aliquot and aliquot not in by_trs[key]:
            by_trs[key].append(aliquot)
    if not by_trs:
        return raw[:80]
    pieces = []
    for (t, r, s), aliqs in list(by_trs.items())[:2]:
        al_str = f" ({', '.join(aliqs[:4])})" if aliqs else ""
        pieces.append(f"T{t} R{r} Sec {s}{al_str}")
    if len(by_trs) > 2:
        pieces.append(f"+{len(by_trs) - 2} sec")
    return "; ".join(pieces)


def classify_lithology(lith: str, name: str = "", unit_code: str = "") -> str:
    blob = f"{lith} {name} {unit_code}".lower()
    if any(k in blob for k in ("ultramafic", "peridotite", "dunite", "norite", "anorthosite", "gabbro", "stillwater", "serpentinite", "kimberlite", "lamprophyre")):
        return "ULTRAMAFIC"
    if any(k in blob for k in ("alluvium", "alluvial", "gravel", "placer", "glacial", "moraine", "till", "terrace", "fluvial", "colluvium", "landslide", "tailings", "quaternary")) or unit_code.startswith(("Qa", "Qg", "Qt", "Ql", "Qs")):
        return "ALLUVIAL_PLACER"
    if any(k in blob for k in ("granite", "granodiorite", "monzonite", "diorite", "pluton", "batholith", "intrusive", "syenite", "pegmatite", "porphyry", "stock", "dike", "sill", "tonalite")):
        return "IGNEOUS_INTRUSIVE"
    if any(k in blob for k in ("volcanic", "rhyolite", "andesite", "basalt", "tuff", "dacite", "latite", "ash-flow", "breccia", "lava", "ignimbrite")):
        return "IGNEOUS_VOLCANIC"
    if any(k in blob for k in ("gneiss", "schist", "amphibolite", "quartzite", "argillite", "siltite", "phyllite", "marble", "metasediment", "metamorphic", "belt supergroup", "skarn", "hornfels")):
        return "METAMORPHIC"
    return "SEDIMENTARY"


def parse_ngdb_qualified_float(val_str: str | None, qual_str: str | None) -> tuple[float | None, bool]:
    """Return `(positive_float, is_greater_than)` ONLY for qualified positive USGS NGDB measurements.

    Rejects below-detection (`<`, `L`, `N`), interference (`H`, `B`), blank, zero, or negative sentinels.
    """
    if not val_str:
        return None, False
    vs = val_str.strip()
    if not vs or vs.upper() == "NULL":
        return None, False
    qs = (qual_str or "").strip().upper()
    if qs not in ("", "NULL", ">", "G"):
        return None, False
    try:
        fv = float(vs)
    except ValueError:
        return None, False
    if not math.isfinite(fv) or fv <= 0.0:
        return None, False
    return fv, (qs in (">", "G"))


def fmt_pct_or_ppm(pct_val: float | None, symbol: str) -> str | None:
    if pct_val is None or pct_val <= 0:
        return None
    if pct_val >= 0.01:
        return f"{symbol} {pct_val:.2f}%" if pct_val < 10 else f"{symbol} {pct_val:.1f}%"
    ppm = pct_val * 10000.0
    if ppm >= 10:
        return f"{symbol} {ppm:.0f} ppm"
    return f"{symbol} {ppm:.1f} ppm"


def fmt_precious_ppm(ppm_val: float | None, symbol: str, include_ozt: bool = False) -> str | None:
    if ppm_val is None or ppm_val <= 0:
        return None
    if ppm_val >= 10000.0:
        pct = ppm_val / 10000.0
        return f"{symbol} {pct:.2f}%"
    if ppm_val >= 10.0:
        base = f"{symbol} {ppm_val:.1f} ppm"
    elif ppm_val >= 0.1:
        base = f"{symbol} {ppm_val:.2f} ppm"
    else:
        ppb = ppm_val * 1000.0
        base = f"{symbol} {ppb:.0f} ppb"
    if include_ozt and ppm_val >= 0.5:
        ozt = ppm_val / 34.285714
        return f"{base} ({ozt:.2f} oz/t)"
    return base


def compute_top_commodity_and_badge(metrics: dict[str, float]) -> tuple[str, str, int]:
    """Return `(top_commodity_code, compact_map_badge, zoom_tier 1..3)` based on real economic thresholds."""
    au = metrics.get("au_ppm", 0.0)
    ag = metrics.get("ag_ppm", 0.0)
    cu = metrics.get("cu_pct", 0.0)
    pb = metrics.get("pb_pct", 0.0)
    zn = metrics.get("zn_pct", 0.0)
    mo = metrics.get("mo_ppm", 0.0)
    ptpd = metrics.get("pt_pd_ppb", 0.0)
    ree = metrics.get("ree_ppm", 0.0)
    cr = metrics.get("cr_pct", 0.0)
    ni = metrics.get("ni_pct", 0.0)
    fe = metrics.get("fe_pct", 0.0)
    li = metrics.get("li_ppm", 0.0)
    w = metrics.get("w_ppm", 0.0)

    # Priority 1: Gold anomaly (>= 0.1 ppm = 100 ppb; tier 1 >= 1.0 ppm)
    if au >= 0.10:
        badge = f"Au {au:.1f}g/t" if au >= 1.0 else f"Au {au:.2f}g/t"
        tier = 1 if au >= 1.0 else 2
        return "Au", badge, tier
    # Priority 2: Platinum / Palladium (>= 50 ppb; tier 1 >= 500 ppb)
    if ptpd >= 50.0:
        badge = f"PGE {ptpd / 1000.0:.2f}g/t" if ptpd >= 1000.0 else f"PGE {ptpd:.0f}ppb"
        tier = 1 if ptpd >= 500.0 else 2
        return "PGE", badge, tier
    # Priority 3: Silver anomaly (>= 10 ppm; tier 1 >= 100 ppm)
    if ag >= 10.0:
        badge = f"Ag {ag:.0f}g/t" if ag >= 100.0 else f"Ag {ag:.1f}g/t"
        tier = 1 if ag >= 100.0 else 2
        return "Ag", badge, tier
    # Priority 4: Copper anomaly (>= 0.05% = 500 ppm; tier 1 >= 0.5%)
    if cu >= 0.05:
        badge = f"Cu {cu:.2f}%" if cu < 10.0 else f"Cu {cu:.1f}%"
        tier = 1 if cu >= 0.50 else 2
        return "Cu", badge, tier
    # Priority 5: Rare Earth Elements (>= 500 ppm; tier 1 >= 2000 ppm = 0.2%)
    if ree >= 500.0:
        badge = f"REE {ree / 10000.0:.2f}%" if ree >= 1000.0 else f"REE {ree:.0f}ppm"
        tier = 1 if ree >= 2000.0 else 2
        return "REE", badge, tier
    # Priority 6: Lead / Zinc / Molybdenum / Chromium / Nickel / Tungsten / Lithium
    if pb >= 0.10:
        return "Pb", f"Pb {pb:.2f}%", (1 if pb >= 1.0 else 2)
    if zn >= 0.10:
        return "Zn", f"Zn {zn:.2f}%", (1 if zn >= 1.0 else 2)
    if cr >= 0.50:
        return "Cr", f"Cr {cr:.1f}%", (1 if cr >= 5.0 else 2)
    if ni >= 0.10:
        return "Ni", f"Ni {ni:.2f}%", (1 if ni >= 0.5 else 2)
    if mo >= 100.0:
        badge = f"Mo {mo / 10000.0:.2f}%" if mo >= 1000.0 else f"Mo {mo:.0f}ppm"
        return "Mo", badge, (1 if mo >= 1000.0 else 2)
    if w >= 100.0:
        badge = f"W {w / 10000.0:.2f}%" if w >= 1000.0 else f"W {w:.0f}ppm"
        return "W", badge, (1 if w >= 1000.0 else 2)
    if li >= 150.0:
        return "Li", f"Li {li:.0f}ppm", (1 if li >= 500.0 else 2)
    # Background / minor positive readings (tier 3, shown at z10+)
    if au > 0:
        return "Au", f"Au {au * 1000.0:.0f}ppb", 3
    if ag > 0:
        return "Ag", f"Ag {ag:.1f}ppm", 3
    if cu > 0:
        return "Cu", fmt_pct_or_ppm(cu, "Cu") or "Cu", 3
    if pb > 0:
        return "Pb", fmt_pct_or_ppm(pb, "Pb") or "Pb", 3
    if zn > 0:
        return "Zn", fmt_pct_or_ppm(zn, "Zn") or "Zn", 3
    if ree > 0:
        return "REE", f"REE {ree:.0f}ppm", 3
    if fe > 0:
        return "Fe", f"Fe {fe:.1f}%", 3
    return "Other", "", 3


def build_assay_summary(metrics: dict[str, float]) -> str:
    """Format concise human-readable percentage/ppm string for a single sample or tract rollup."""
    parts: list[str] = []
    if metrics.get("au_ppm", 0) > 0:
        s = fmt_precious_ppm(metrics["au_ppm"], "Au", include_ozt=True)
        if s:
            parts.append(s)
    if metrics.get("pt_pd_ppb", 0) > 0:
        p = metrics["pt_pd_ppb"]
        parts.append(f"Pt/Pd {p / 1000.0:.2f} ppm" if p >= 1000 else f"Pt/Pd {p:.0f} ppb")
    if metrics.get("ag_ppm", 0) > 0:
        s = fmt_precious_ppm(metrics["ag_ppm"], "Ag", include_ozt=False)
        if s:
            parts.append(s)
    for k, sym in [("cu_pct", "Cu"), ("pb_pct", "Pb"), ("zn_pct", "Zn"), ("cr_pct", "Cr"), ("ni_pct", "Ni")]:
        if metrics.get(k, 0) > 0:
            s = fmt_pct_or_ppm(metrics[k], sym)
            if s:
                parts.append(s)
    if metrics.get("mo_ppm", 0) > 0:
        m = metrics["mo_ppm"]
        parts.append(f"Mo {m / 10000.0:.2f}%" if m >= 1000 else f"Mo {m:.0f} ppm")
    if metrics.get("ree_ppm", 0) > 0:
        r = metrics["ree_ppm"]
        parts.append(f"REE {r / 10000.0:.2f}%" if r >= 1000 else f"REE {r:.0f} ppm")
    if metrics.get("w_ppm", 0) > 0:
        w = metrics["w_ppm"]
        parts.append(f"W {w / 10000.0:.2f}%" if w >= 1000 else f"W {w:.0f} ppm")
    if metrics.get("li_ppm", 0) > 0:
        parts.append(f"Li {metrics['li_ppm']:.0f} ppm")
    if metrics.get("fe_pct", 0) > 0 and len(parts) < 5:
        parts.append(f"Fe {metrics['fe_pct']:.1f}%")
    return " • ".join(parts[:6])


# ---------------------------------------------------------------------------
# Download & Harvest Helpers
# ---------------------------------------------------------------------------

def _download_cached(url: str, dest: Path) -> Path:
    if dest.exists() and dest.stat().st_size > 10_000:
        return dest
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    print(f"[prospect] Downloading {dest.name}...", flush=True)
    with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=180) as r, tmp.open("wb") as fh:
        while True:
            chunk = r.read(1024 * 1024)
            if not chunk:
                break
            fh.write(chunk)
    os.replace(tmp, dest)
    return dest


def ensure_usgs_bulk_files(work_dir: Path) -> dict[str, Path]:
    paths: dict[str, Path] = {}
    for fname, url in USGS_BULK_URLS.items():
        paths[fname] = _download_cached(url, work_dir / fname)
    for fname, (sb_id, sb_name) in SCIENCEBASE_ITEMS.items():
        dest = work_dir / fname
        if not (dest.exists() and dest.stat().st_size > 10_000):
            meta_url = f"https://www.sciencebase.gov/catalog/item/{sb_id}?format=json"
            with urllib.request.urlopen(urllib.request.Request(meta_url, headers=UA), timeout=30) as r:
                meta = json.loads(r.read().decode("utf-8", "replace"))
            furl = next(f["url"] for f in meta["files"] if f["name"] == sb_name)
            _download_cached(furl, dest)
        paths[fname] = dest
    return paths


async def harvest_all_arcgis_layers(work_dir: Path) -> dict[str, Path]:
    out_paths: dict[str, Path] = {}
    for name, spec in ARCGIS_SOURCES.items():
        out_file = work_dir / f"{name}.geojsonl"
        done_marker = work_dir / f"{name}.done.json"
        if done_marker.exists() and out_file.exists():
            info = json.loads(done_marker.read_text(encoding="utf-8"))
            print(f"[cache] {name}: {info.get('feature_count', 0):,} features", flush=True)
            out_paths[name] = out_file
            continue
        print(f"[harvest] {name} <- {spec['url']}", flush=True)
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
            f"[harvest] {name}: {stats.feature_count:,} feats in {stats.elapsed_sec:.1f}s "
            f"(failed={stats.failed_slices}/{stats.total_slices})",
            flush=True,
        )
        done_marker.write_text(
            json.dumps({"feature_count": stats.feature_count, "elapsed_sec": round(stats.elapsed_sec, 2)}),
            encoding="utf-8",
        )
        out_paths[name] = out_file
    return out_paths


def iter_geojsonl(path: Path) -> Iterable[dict[str, Any]]:
    if not path.exists():
        return
    with path.open("r", encoding="utf-8", errors="replace") as fh:
        for ln in fh:
            ln = ln.strip()
            if not ln:
                continue
            try:
                yield json.loads(ln)
            except Exception:
                continue


def load_mt_boundary(border_geojsonl: Path) -> Any:
    geoms = []
    for ft in iter_geojsonl(border_geojsonl):
        try:
            g = shape(ft["geometry"])
            if not g.is_valid:
                g = g.buffer(0)
            if not g.is_empty:
                geoms.append(g)
        except Exception:
            pass
    if not geoms:
        return box(*MT_BBOX)
    u = shapely.unary_union(geoms)
    return u.buffer(0.015).simplify(0.002, preserve_topology=True)


# ---------------------------------------------------------------------------
# USGS Geochemistry Loader (NGDB Rock + NGS Stream Sediments/Soils)
# ---------------------------------------------------------------------------

_NGDB_CHEM_TABLES = (
    ("xtbOtherChem.txt", "_AA"),
    ("xtbIcpmsChem.txt", "_MS"),
    ("xtbIcpaesChem.txt", "_AES"),
    ("xtbNaaChem.txt", "_NA"),
    ("xtbXrfChem.txt", "_XRF"),
    ("xtbEsChem.txt", "_S"),
    ("xtbUnknownChem.txt", "_UNK"),
)

# Maps element prefix in NGDB columns -> (canonical_metric_key, multiplier_for_ppm_to_canonical)
# Canonical units: au_ppm (ppm), ag_ppm (ppm), pt_pd_ppb (ppb), cu_pct (wt%), pb_pct (wt%),
# zn_pct (wt%), fe_pct (wt%), cr_pct (wt%), ni_pct (wt%), mo_ppm (ppm), ree_ppm (ppm), li_ppm (ppm), w_ppm (ppm)
_NGDB_ELEM_SPEC: dict[str, tuple[str, str]] = {
    "AU": ("au_ppm", "ppm"),
    "AG": ("ag_ppm", "ppm"),
    "PT": ("pt_pd_ppb", "ppb"),
    "PD": ("pt_pd_ppb", "ppb"),
    "CU": ("cu_pct", "pct"),
    "PB": ("pb_pct", "pct"),
    "ZN": ("zn_pct", "pct"),
    "FE": ("fe_pct", "pct"),
    "CR": ("cr_pct", "pct"),
    "NI": ("ni_pct", "pct"),
    "MO": ("mo_ppm", "ppm"),
    "LI": ("li_ppm", "ppm"),
    "W": ("w_ppm", "ppm"),
    "LA": ("ree_ppm", "ree_sum_ppm"),
    "CE": ("ree_ppm", "ree_sum_ppm"),
    "ND": ("ree_ppm", "ree_sum_ppm"),
    "PR": ("ree_ppm", "ree_sum_ppm"),
    "SM": ("ree_ppm", "ree_sum_ppm"),
    "DY": ("ree_ppm", "ree_sum_ppm"),
    "GD": ("ree_ppm", "ree_sum_ppm"),
    "Y": ("ree_ppm", "ree_sum_ppm"),
}


def _convert_unit(val: float, src_unit: str, dst_unit: str) -> float:
    # Convert src_unit ('PCT', 'PPM', 'PPB') -> dst_unit ('pct', 'ppm', 'ppb', 'ree_sum_ppm')
    if src_unit == "PCT":
        ppm = val * 10000.0
    elif src_unit == "PPB":
        ppm = val / 1000.0
    else:
        ppm = val
    if dst_unit == "pct":
        return ppm / 10000.0
    if dst_unit == "ppb":
        return ppm * 1000.0
    return ppm


def load_usgs_geochem_mt(
    rock_zip: Path,
    ngs_zip: Path,
    mt_prep: Any,
) -> list[dict[str, Any]]:
    """Load all Montana USGS NGDB Rock + NGS Stream-Sediment/Soil qualified lab assays."""
    csv.field_size_limit(10_000_000)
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
                try:
                    lat = float(r.get("LATITUDE") or 0)
                    lon = float(r.get("LONGITUDE") or 0)
                except Exception:
                    continue
                if not (MT_BBOX[1] <= lat <= MT_BBOX[3] and MT_BBOX[0] <= lon <= MT_BBOX[2]):
                    continue
                if st not in ("MT", "MONTANA", "", "NULL"):
                    continue
                if not mt_prep.intersects(Point(lon, lat)):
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

        # Join all 7 NGDB analytical tables for MT LAB_IDs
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
                col_plan: list[tuple[str, str, str, str, str, str]] = []
                fset = set(fnames)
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
                            prev = rec["ree_parts"].get(elem, 0.0)
                            if conv > prev:
                                rec["ree_parts"][elem] = conv
                        elif elem in ("PT", "PD"):
                            prev = rec["pge_parts"].get(elem, 0.0)
                            if conv > prev:
                                rec["pge_parts"][elem] = conv
                        else:
                            # Prefer higher-precision table order (already ordered), keep max qualified positive
                            if conv > metrics.get(dst_key, 0.0):
                                metrics[dst_key] = conv

    # Finalize REE & Pt+Pd sums for NGDB rock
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
        rec["summary"] = build_assay_summary(rec["metrics"])
        if rec["summary"]:
            results.append(rec)

    # 2. NGS Stream Sediments & Soils (`geochem.zip`)
    ngs_count = 0
    with zipfile.ZipFile(ngs_zip) as zf:
        with zf.open("geochem.csv") as fh:
            rdr = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"))
            for r in rdr:
                fips = (r.get("FIPS") or "").strip().lower()
                try:
                    lat = float(r.get("LATITUDE") or 0)
                    lon = float(r.get("LONGITUDE") or 0)
                except Exception:
                    continue
                if not (MT_BBOX[1] <= lat <= MT_BBOX[3] and MT_BBOX[0] <= lon <= MT_BBOX[2]):
                    continue
                if fips and not fips.startswith("f30") and not fips.startswith("30"):
                    continue
                if not mt_prep.intersects(Point(lon, lat)):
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
                # Au in NGS is ALWAYS ppb -> convert to ppm (/1000)
                au_ppb = max(_pos("AU_AA"), _pos("AU_INAA"), _pos("AU_ICP10"), _pos("AU_ICP40"), _pos("AU_NURE"))
                if au_ppb > 0:
                    metrics["au_ppm"] = au_ppb / 1000.0
                # Pt/Pd in NGS are ppb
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
                ree_sum = _pos("LA_ICP40") + _pos("CE_ICP40") + _pos("ND_ICP40") + _pos("Y_ICP40") + _pos("YB_ICP40") + _pos("EU_ICP40")
                if ree_sum > 0:
                    metrics["ree_ppm"] = ree_sum

                if not metrics:
                    continue
                top_c, badge, tier = compute_top_commodity_and_badge(metrics)
                summary = build_assay_summary(metrics)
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
        f"[prospect] Loaded USGS geochem assays for MT: total={len(results):,} "
        f"(NGDB Rock={len(results) - ngs_count:,}, NGS Sediment/Soil={ngs_count:,})",
        flush=True,
    )
    return results


# ---------------------------------------------------------------------------
# Historic Mines & Critical Mineral Deposits Loader
# ---------------------------------------------------------------------------

def load_historic_mines_mt(
    mrds_zip: Path,
    cm_zip: Path,
    nmwi_zip: Path,
    deq_aml_geojsonl: Path,
    mt_prep: Any,
    work_dir: Path,
) -> list[dict[str, Any]]:
    mines: list[dict[str, Any]] = []
    seen_cells: set[tuple[str, int, int]] = set()

    def _add(rec: dict[str, Any]) -> None:
        key = (rec["name"].lower(), int(round(rec["lat"] * 200)), int(round(rec["lon"] * 200)))
        if key in seen_cells:
            return
        seen_cells.add(key)
        mines.append(rec)

    # 1. USGS Critical Mineral Deposits v3.0 (highest priority — real published tonnage & grades!)
    cm_dir = work_dir / "cm_v3"
    if not list(cm_dir.rglob("*.shp")):
        cm_dir.mkdir(exist_ok=True)
        with zipfile.ZipFile(cm_zip) as zf:
            zf.extractall(cm_dir)
    for shp in cm_dir.rglob("*.shp"):
        meta, _, _, fields = pyogrio_raw.read(shp)
        fnames = list(meta["fields"])
        idx = {n: i for i, n in enumerate(fnames)}
        for i in range(len(fields[0])):
            st = str(fields[idx["State"]][i] or "").strip().upper()
            if st != "MT":
                continue
            try:
                lat = float(fields[idx["Lat_WGS84"]][i])
                lon = float(fields[idx["Long_WGS84"]][i])
            except Exception:
                continue
            if not mt_prep.intersects(Point(lon, lat)):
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

    # 2. USGS National Mine Waste Inventory v2.0 (Oct 2026)
    nmwi_dir = work_dir / "nmwi_v2"
    if not list(nmwi_dir.rglob("*.shp")):
        nmwi_dir.mkdir(exist_ok=True)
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
            if str(fields[st_i][i] or "").strip().upper() not in ("MT", "MONTANA"):
                continue
            try:
                g = shapely_wkb.loads(geom_wkb[i])
                pt = g.representative_point()
                lat, lon = pt.y, pt.x
            except Exception:
                continue
            if not mt_prep.intersects(Point(lon, lat)):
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

    # 3. USGS MRDS (10,272 MT sites)
    with zipfile.ZipFile(mrds_zip) as zf:
        cname = next(n for n in zf.namelist() if n.endswith(".csv"))
        with zf.open(cname) as fh:
            rdr = csv.DictReader(io.TextIOWrapper(fh, encoding="utf-8", errors="replace"))
            for r in rdr:
                if (r.get("state") or "").strip().lower() not in ("montana", "mt"):
                    continue
                try:
                    lat = float(r.get("latitude") or 0)
                    lon = float(r.get("longitude") or 0)
                except Exception:
                    continue
                if not (MT_BBOX[1] <= lat <= MT_BBOX[3] and MT_BBOX[0] <= lon <= MT_BBOX[2]):
                    continue
                if not mt_prep.intersects(Point(lon, lat)):
                    continue
                name = sanitize_trail_text(r.get("site_name"), max_len=100)
                if not name or name.lower() in ("unnamed", "unnamed prospect", "unnamed mine"):
                    continue
                comms = []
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
                is_major = prod_size in ("L", "M") or dev_stat.lower() in ("producer", "past producer")
                site_type = "Placer Mine" if "placer" in dep_type.lower() or "placer" in name.lower() else (
                    "Past Producer" if dev_stat.lower() == "past producer" else (
                        "Active Producer" if dev_stat.lower() == "producer" else "Historic Mine / Prospect"
                    )
                )
                _add({
                    "name": name,
                    "lat": round(lat, 5),
                    "lon": round(lon, 5),
                    "siteType": site_type,
                    "commodities": ", ".join(comms[:6]),
                    "depositType": dep_type,
                    "gradeNote": f"Ore: {ore}" if ore else "",
                    "status": dev_stat or "Occurrence",
                    "source": "USGS MRDS",
                    "tier": 1 if prod_size == "L" else (2 if is_major else 3),
                })

    # 4. MT DEQ Abandoned Mine Areas (7,034 sites)
    for ft in iter_geojsonl(deq_aml_geojsonl):
        p = ft.get("properties") or {}
        name = sanitize_trail_text(p.get("mine_name"), max_len=100)
        if not name or name.lower() in ("unnamed", "unknown"):
            continue
        try:
            g = shape(ft["geometry"])
            pt = g.representative_point()
            lat, lon = pt.y, pt.x
        except Exception:
            continue
        if not mt_prep.intersects(Point(lon, lat)):
            continue
        mtype = sanitize_trail_text(p.get("mine_type"), max_len=60)
        mact = sanitize_trail_text(p.get("mine_activity"), max_len=60)
        _add({
            "name": name,
            "lat": round(lat, 5),
            "lon": round(lon, 5),
            "siteType": mtype or "Abandoned Mine",
            "commodities": "",
            "depositType": mact,
            "gradeNote": "",
            "status": sanitize_trail_text(p.get("use_status"), max_len=40) or "Abandoned",
            "source": "MT DEQ AML",
            "tier": 3,
        })

    print(f"[prospect] Loaded historic mines & deposits for MT: {len(mines):,}", flush=True)
    return mines


# ---------------------------------------------------------------------------
# Claim Clustering & Spatial Assay Rollup
# ---------------------------------------------------------------------------

def cluster_blm_claims(
    geojsonl_path: Path,
    status_code: str,
    mt_prep: Any,
) -> tuple[list[dict[str, Any]], list[tuple[str, str, str, float, float]]]:
    """Cluster overlapping BLM MLRS PLSS claims sharing identical rounded geometry; also emit individual search rows."""
    clusters: dict[tuple[int, int, int, int, int], dict[str, Any]] = {}
    search_rows: list[tuple[str, str, str, float, float]] = []
    raw_count = 0
    kind_code = "MINING_CLAIM" if status_code == "ACTIVE" else "DROPPED_CLAIM"

    for ft in iter_geojsonl(geojsonl_path):
        raw_g = ft.get("geometry")
        if not raw_g:
            continue
        try:
            g = shape(raw_g)
            if not g.is_valid:
                g = g.buffer(0)
            if g.is_empty:
                continue
        except Exception:
            continue
        pt = g.representative_point()
        if not mt_prep.intersects(pt):
            continue
        raw_count += 1
        p = ft.get("properties") or {}
        cname = sanitize_trail_text(p.get("CSE_NAME"), max_len=80) or "Unnamed Claim"
        serial = sanitize_trail_text(p.get("CSE_NR"), max_len=32)
        prod = sanitize_trail_text(p.get("BLM_PROD"), max_len=40) or "Mining Claim"
        prod_low = prod.lower()
        acres = 0.0
        try:
            acres = round(float(p.get("RCRD_ACRS") or 0.0), 2)
        except Exception:
            acres = 0.0
        plss = format_plss_legal(str(p.get("CSE_META") or ""))
        mod_date = epoch_ms_to_date(p.get("Modified"))
        created_date = epoch_ms_to_date(p.get("Created"))

        # Emit individual searchable row (by Claim Name + Serial!)
        title = f"{cname} ({serial})" if serial else cname
        sub_prefix = "Active BLM" if status_code == "ACTIVE" else "Dropped BLM"
        sub = f"{sub_prefix} {prod}" + (f" • {plss}" if plss else "")
        search_rows.append((title, sub, kind_code, round(pt.y, 5), round(pt.x, 5)))

        b = g.bounds
        gkey = (
            int(round(b[0] * 2500)),
            int(round(b[1] * 2500)),
            int(round(b[2] * 2500)),
            int(round(b[3] * 2500)),
            int(round(g.area * 1_000_000)),
        )
        c = clusters.get(gkey)
        if c is None:
            c = {
                "geom": g,
                "rep_pt": pt,
                "status": status_code,
                "claimCount": 0,
                "lodeCount": 0,
                "placerCount": 0,
                "millCount": 0,
                "tunnelCount": 0,
                "claimName": cname,
                "serialNo": serial,
                "claimType": prod.title(),
                "sampleClaims": [],
                "recordAcres": acres,
                "plssLegal": plss,
                "modifiedDate": mod_date,
                "createdDate": created_date,
            }
            clusters[gkey] = c

        c["claimCount"] += 1
        if "lode" in prod_low:
            c["lodeCount"] += 1
        elif "placer" in prod_low:
            c["placerCount"] += 1
        elif "mill" in prod_low:
            c["millCount"] += 1
        elif "tunnel" in prod_low:
            c["tunnelCount"] += 1
        if len(c["sampleClaims"]) < 6:
            lbl = f"{cname} ({serial})" if serial else cname
            if lbl not in c["sampleClaims"]:
                c["sampleClaims"].append(lbl)
        if mod_date and mod_date > c["modifiedDate"]:
            c["modifiedDate"] = mod_date

    cluster_list = list(clusters.values())
    print(
        f"[prospect] Clustered BLM {status_code} claims: {raw_count:,} raw -> {len(cluster_list):,} PLSS polygons",
        flush=True,
    )
    return cluster_list, search_rows


def is_true_locatable_mineral_withdrawal(props: dict[str, Any]) -> bool:
    """Return True only when a BLM MLRS Withdrawal record genuinely closes locatable mineral entry.

    BLM MLRS includes thousands of historical `CSE_DISP='Status Record'` polygons with `SEG_MIN=None`
    for Organic Act National Forest boundaries (`FOREST SERVICE NATIONAL FORESTS WITHDRAWAL`), stock
    driveways, and power-site classifications that DO NOT close federal land to 1872 Mining Law entry
    (16 U.S.C. § 478), as well as withdrawals explicitly marked `CLSD-EXCP METALIFRUS MNG` (open to
    metalliferous hard-rock mining). Only keep:
      1. Active (`Authorized` / `Interim` / `Pending`) withdrawals where `SEG_MIN` segregates
         `LOCATABLE` or `ALL` minerals, OR
      2. Statutory mineral-entry closures (Wilderness, National Parks/Monuments/Refuges/Battlefields/
         Recreation Areas, Wild & Scenic Rivers, Military/Defense, Indian Reservations).
    """
    disp = str(props.get("CSE_DISP") or "").strip().upper()
    seg_min = str(props.get("SEG_MIN") or "").strip().upper()
    prod = str(props.get("BLM_PROD") or "").strip().upper()
    if "EXCP METALIFRUS" in seg_min or seg_min == "NONE":
        return False
    is_seg_closed = ("LOCATABLE" in seg_min) or (seg_min in ("ALL", "ALL MINERALS")) or ("ALL MINERALS" in seg_min)
    if disp in ("AUTHORIZED", "INTERIM", "PENDING") and is_seg_closed:
        return True
    statutory_tokens = (
        "WILDERNESS",
        "NATIONAL PARK",
        "NATIONAL MONUMENT",
        "NATIONAL REFUGE",
        "NATIONAL BATTLEFIELD",
        "NATIONAL RECREATION",
        "NATIONAL RECREATIONAL",
        "WILD AND SCENIC",
        "DEFENSE",
        "AIR FORCE",
        "ARMY",
        "MILITARY",
        "INDIAN RESERVATION",
        "INDIAN USE",
    )
    return any(tok in prod for tok in statutory_tokens)


def enrich_polygon_with_spatial_geology(
    poly_geom: Any,
    rep_pt: Point,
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
) -> dict[str, Any]:
    """Spatially join real USGS lab assays (inside & within 1 mi), MBMG 1:100k geology, district & mines."""
    out: dict[str, Any] = {}
    b = poly_geom.bounds

    # 1. USGS Lab Assays (inside polygon + within ~1.0 mi = 0.016 deg lat / 0.022 deg lon in MT)
    if assay_tree is not None:
        search_box = box(b[0] - 0.022, b[1] - 0.016, b[2] + 0.022, b[3] + 0.016)
        cand_idxs = assay_tree.query(search_box)
        in_metrics: dict[str, float] = {}
        near_metrics: dict[str, float] = {}
        in_cnt = 0
        near_cnt = 0
        nearest_mi = 99.0
        for idx in cand_idxs:
            ii = int(idx)
            pt = assay_pts[ii]
            rec = assay_recs[ii]
            is_inside = poly_geom.contains(pt)
            if is_inside:
                in_cnt += 1
                near_cnt += 1
                nearest_mi = 0.0
                for k, v in rec["metrics"].items():
                    if v > in_metrics.get(k, 0.0):
                        in_metrics[k] = v
                    if v > near_metrics.get(k, 0.0):
                        near_metrics[k] = v
            else:
                dmi = haversine_miles(rep_pt.y, rep_pt.x, pt.y, pt.x)
                # Also check distance to polygon boundary if polygon is large (>1 mi wide)
                if dmi <= 1.0 or poly_geom.distance(pt) <= 0.015:
                    near_cnt += 1
                    if dmi < nearest_mi:
                        nearest_mi = dmi
                    for k, v in rec["metrics"].items():
                        if v > near_metrics.get(k, 0.0):
                            near_metrics[k] = v

        if near_cnt > 0:
            active_metrics = in_metrics if in_cnt > 0 else near_metrics
            top_c, badge, _tier = compute_top_commodity_and_badge(active_metrics)
            summ = build_assay_summary(active_metrics)
            out["assayCountIn"] = in_cnt
            out["assayCount1Mi"] = near_cnt
            if nearest_mi < 99.0:
                out["nearestAssayMi"] = round(nearest_mi, 2)
            out["topCommodity"] = top_c
            if badge:
                out["assayBadge"] = badge
            if summ:
                prefix = f"Inside ({in_cnt} USGS assays): " if in_cnt > 0 else f"Within 1 mi ({near_cnt} USGS assays): "
                out["assaySummary"] = (prefix + summ)[:240]
            for k, prop_k in (
                ("au_ppm", "auMaxPpm"),
                ("ag_ppm", "agMaxPpm"),
                ("cu_pct", "cuMaxPct"),
                ("pb_pct", "pbMaxPct"),
                ("zn_pct", "znMaxPct"),
                ("mo_ppm", "moMaxPpm"),
                ("pt_pd_ppb", "ptPdMaxPpb"),
                ("fe_pct", "feMaxPct"),
                ("ree_ppm", "reeMaxPpm"),
            ):
                if active_metrics.get(k, 0) > 0:
                    out[prop_k] = round(active_metrics[k], 4)

    # 2. MBMG 1:100k Bedrock Geology at representative point
    if geo_tree is not None:
        for idx in geo_tree.query(rep_pt):
            ii = int(idx)
            if geo_geoms[ii].contains(rep_pt):
                gp = geo_props[ii]
                if gp.get("unitCode"):
                    out["geologyUnit"] = gp["unitCode"]
                if gp.get("unitName"):
                    out["geologyName"] = gp["unitName"]
                if gp.get("lithology"):
                    out["geologyLith"] = gp["lithology"]
                if gp.get("age"):
                    out["geologyAge"] = gp["age"]
                break

    # 3. MT DEQ Hard Rock Mining District / Sapphire Belt
    if dist_tree is not None:
        for idx in dist_tree.query(rep_pt):
            ii = int(idx)
            if dist_geoms[ii].contains(rep_pt):
                out["districtName"] = dist_names[ii]
                break

    # 4. Historic Mines within 1 mi
    if mine_tree is not None:
        mbox = box(b[0] - 0.022, b[1] - 0.016, b[2] + 0.022, b[3] + 0.016)
        m_idxs = mine_tree.query(mbox)
        mcnt = 0
        comms_counter: Counter[str] = Counter()
        for idx in m_idxs:
            ii = int(idx)
            pt = mine_pts[ii]
            if poly_geom.contains(pt) or haversine_miles(rep_pt.y, rep_pt.x, pt.y, pt.x) <= 1.0:
                mcnt += 1
                for tok in (mine_recs[ii].get("commodities") or "").split(","):
                    t = tok.strip()
                    if t:
                        comms_counter[t] += 1
        if mcnt > 0:
            out["historicMinesCount"] = mcnt
            if comms_counter:
                out["historicCommodities"] = ", ".join(c for c, _ in comms_counter.most_common(5))

    return out


# ---------------------------------------------------------------------------
# Zoom-Tiered PMTiles v3 Compiler for Prospect Layers (z6-z13)
# ---------------------------------------------------------------------------

def _should_emit_prospect_at_zoom(lname: str, props: dict[str, Any], geom_area: float, z: int) -> bool:
    if lname == "mining_districts":
        return z <= 12
    if lname == "mining_claims_active":
        return z >= 7
    if lname == "mining_claims_closed":
        return z >= 8
    if lname == "mineral_withdrawals":
        if z < 7:
            return False
        if z == 7:
            return geom_area >= 0.002
        if z == 8:
            return geom_area >= 0.0005
        return True
    if lname == "mineral_leases":
        if z < 7:
            return False
        if z == 7:
            return props.get("leaseStatus") == "ACTIVE_LEASE" or geom_area >= 0.0008
        return True
    if lname == "geochem_assays":
        tier = int(props.get("tier") or 3)
        if z <= 7:
            return tier <= 1
        if z <= 9:
            return tier <= 2
        return True
    if lname == "historic_mines":
        tier = int(props.get("tier") or 3)
        if z < 7:
            return False
        if z <= 8:
            return tier <= 1
        if z == 9:
            return tier <= 2
        return True
    if lname == "bedrock_geology":
        if z < 7:
            return False
        if z == 7:
            return geom_area >= 0.006
        if z == 8:
            return geom_area >= 0.0015
        if z == 9:
            return geom_area >= 0.0003
        return True
    return True


def compile_prospect_pmtiles(
    layer_features: dict[str, list[dict[str, Any]]],
    out_pmtiles: Path,
    *,
    min_zoom: int = 6,
    max_zoom: int = 13,
) -> dict[str, Any]:
    """Compile a z6-z13 Hilbert-clustered PMTiles v3 vector archive for Prospect Mode."""
    out_pmtiles = Path(out_pmtiles)
    out_pmtiles.parent.mkdir(parents=True, exist_ok=True)
    t0 = time.monotonic()

    layer_names = list(layer_features.keys())
    parsed_layers: dict[str, list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]]] = {}
    field_types_by_layer: dict[str, dict[str, str]] = {}

    minx = miny = 180.0
    maxx = maxy = -180.0

    for lname in layer_names:
        items = []
        ftypes: dict[str, str] = {}
        fid = 1
        for feat in layer_features.get(lname) or []:
            raw_g = feat.get("geometry")
            if not raw_g:
                continue
            try:
                shp = shape(raw_g) if isinstance(raw_g, dict) else raw_g
                if shp is None or shp.is_empty:
                    continue
                if shp.geom_type in ("Polygon", "MultiPolygon") and not shp.is_valid:
                    shp = shp.buffer(0)
                    if shp.is_empty:
                        continue
            except Exception:
                continue
            b = shp.bounds
            if not all(math.isfinite(v) for v in b):
                continue
            minx = min(minx, b[0])
            miny = min(miny, b[1])
            maxx = max(maxx, b[2])
            maxy = max(maxy, b[3])
            clean_pr: dict[str, Any] = {}
            for k, v in (feat.get("properties") or {}).items():
                if v is None or v == "":
                    continue
                clean_pr[k] = v
                if k not in ftypes:
                    if isinstance(v, bool):
                        ftypes[k] = "Boolean"
                    elif isinstance(v, (int, float)):
                        ftypes[k] = "Number"
                    else:
                        ftypes[k] = "String"
            garea = shp.area if shp.geom_type in ("Polygon", "MultiPolygon") else 0.0
            items.append((fid, shp, clean_pr, garea, b))
            fid += 1
        parsed_layers[lname] = items
        field_types_by_layer[lname] = ftypes

    root_set: set[tuple[int, int, int]] = set()
    for t in mercantile.tiles(minx, miny, maxx, maxy, zooms=[min_zoom]):
        root_set.add((t.z, t.x, t.y))
    root_tiles = sorted(root_set)

    root_trees: dict[str, STRtree | None] = {}
    for lname in layer_names:
        geoms_only = [it[1] for it in parsed_layers[lname]]
        root_trees[lname] = STRtree(geoms_only) if geoms_only else None

    encoded_tiles: list[tuple[int, bytes]] = []

    def _visit(z: int, x: int, y: int, cand_by_layer: dict[str, list[Any]]) -> None:
        tb = mercantile.bounds(x, y, z)
        pad_x = (tb.east - tb.west) * 0.03
        pad_y = (tb.north - tb.south) * 0.03
        w, s, e, n = tb.west - pad_x, tb.south - pad_y, tb.east + pad_x, tb.north + pad_y
        simp_tol = ((tb.east - tb.west) / (768.0 if z <= 9 else 1536.0)) if z < max_zoom else 0.0

        next_by_layer: dict[str, list[Any]] = {}
        tile_buf = bytearray()
        any_surviving = False

        for lname in layer_names:
            cands = cand_by_layer.get(lname)
            if not cands:
                continue
            survivors = []
            mvt_feats = []
            for fid, g, pr, garea, b in cands:
                if b[2] < w or b[0] > e or b[3] < s or b[1] > n:
                    continue
                clipped = _clip_geom_to_rect(g, w, s, e, n)
                if clipped is None:
                    continue
                cb = clipped.bounds
                survivors.append((fid, clipped, pr, garea, cb))
                if _should_emit_prospect_at_zoom(lname, pr, garea, z):
                    draw_g = clipped
                    if simp_tol > 0.0 and draw_g.geom_type in ("Polygon", "MultiPolygon", "LineString", "MultiLineString"):
                        try:
                            sg = draw_g.simplify(simp_tol, preserve_topology=False)
                            if not sg.is_empty:
                                draw_g = sg
                        except Exception:
                            pass
                    mvt_feats.append((fid, draw_g, pr))
            if survivors and not (lname == "mining_districts" and z >= 12):
                next_by_layer[lname] = survivors
                any_surviving = True
            if mvt_feats:
                lbytes = _encode_mvt_layer(lname, mvt_feats, x, y, z)
                if lbytes:
                    tile_buf.extend(_pb_bytes(3, lbytes))

        if tile_buf:
            tid = zxy_to_tileid(z, x, y)
            encoded_tiles.append((tid, gzip.compress(bytes(tile_buf), compresslevel=5)))

        if any_surviving and z < max_zoom:
            cx2, cy2, nz = x * 2, y * 2, z + 1
            _visit(nz, cx2, cy2, next_by_layer)
            _visit(nz, cx2 + 1, cy2, next_by_layer)
            _visit(nz, cx2, cy2 + 1, next_by_layer)
            _visit(nz, cx2 + 1, cy2 + 1, next_by_layer)

    for rz, rx, ry in root_tiles:
        tb = mercantile.bounds(rx, ry, rz)
        pad_x = (tb.east - tb.west) * 0.04
        pad_y = (tb.north - tb.south) * 0.04
        rbox = box(tb.west - pad_x, tb.south - pad_y, tb.east + pad_x, tb.north + pad_y)
        root_cands = {}
        for lname in layer_names:
            tree = root_trees[lname]
            if tree is None:
                continue
            idxs = tree.query(rbox)
            if len(idxs) > 0:
                items = parsed_layers[lname]
                root_cands[lname] = [items[int(i)] for i in idxs]
        if root_cands:
            _visit(rz, rx, ry, root_cands)

    encoded_tiles.sort(key=lambda pair: pair[0])
    tmp_out = out_pmtiles.with_suffix(".pmtiles.tmp")
    with tmp_out.open("wb") as fh:
        writer = PMTilesWriter(fh)
        for tid, payload in encoded_tiles:
            writer.write_tile(tid, payload)
        vector_layers_meta = [
            {
                "id": lname,
                "description": lname,
                "minzoom": min_zoom,
                "maxzoom": max_zoom,
                "fields": field_types_by_layer.get(lname, {}),
            }
            for lname in layer_names
        ]
        header = {
            "tile_type": TileType.MVT,
            "tile_compression": Compression.GZIP,
            "min_zoom": min_zoom,
            "max_zoom": max_zoom,
            "min_lon_e7": int(round(minx * 1e7)),
            "min_lat_e7": int(round(miny * 1e7)),
            "max_lon_e7": int(round(maxx * 1e7)),
            "max_lat_e7": int(round(maxy * 1e7)),
            "center_zoom": min_zoom,
            "center_lon_e7": int(round(((minx + maxx) * 0.5) * 1e7)),
            "center_lat_e7": int(round(((miny + maxy) * 0.5) * 1e7)),
        }
        metadata = {
            "name": out_pmtiles.stem,
            "format": "pbf",
            "type": "overlay",
            "vector_layers": vector_layers_meta,
        }
        writer.finalize(header, metadata)

    os.replace(tmp_out, out_pmtiles)
    pmtiles_bin = find_pmtiles_bin()
    if pmtiles_bin:
        subprocess.run([pmtiles_bin, "verify", str(out_pmtiles)], check=True, capture_output=True)
    else:
        r2_sync.verify_pmtiles_header_quick(out_pmtiles)

    elapsed = time.monotonic() - t0
    print(
        f"[prospect] Compiled {out_pmtiles.name}: {out_pmtiles.stat().st_size / 1e6:.2f} MB, "
        f"{len(encoded_tiles):,} tiles in {elapsed:.1f}s",
        flush=True,
    )
    return {
        "tiles_written": len(encoded_tiles),
        "size_bytes": out_pmtiles.stat().st_size,
        "min_zoom": min_zoom,
        "max_zoom": max_zoom,
        "layers": layer_names,
        "feature_counts": {ln: len(parsed_layers[ln]) for ln in layer_names},
    }


# ---------------------------------------------------------------------------
# Search + Spatial Geochem Assay SQLite DB Writer
# ---------------------------------------------------------------------------

def write_prospect_search_and_assay_db(
    db_path: Path,
    search_rows: Iterable[tuple[str, str, str, float, float]],
    assay_recs: list[dict[str, Any]],
) -> dict[str, Any]:
    """Write `mt_geology_mining_search.db` with exact `places`/`places_fts` DDL PLUS spatial `geochem_assays`."""
    deduped: list[tuple[str, str, str, float, float]] = []
    seen: set[tuple[str, str, int, int]] = set()
    for title, subtitle, kind, lat, lon in search_rows:
        t = sanitize_trail_text(title, max_len=140)
        if not t or len(t) < 2:
            continue
        k = (kind or "MINING_CLAIM").strip().upper()
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0) or (lat == 0.0 and lon == 0.0):
            continue
        sub = sanitize_trail_text(subtitle, max_len=220) or k.replace("_", " ").title()
        key = (t.lower(), k, int(round(lat * 200)), int(round(lon * 200)))
        if key in seen:
            continue
        seen.add(key)
        deduped.append((t, sub, k, round(float(lat), 5), round(float(lon), 5)))

    conn = init_search_db(db_path, seed_places=deduped, reset=True)
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS geochem_assays (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            lab_id TEXT NOT NULL,
            lat REAL NOT NULL,
            lon REAL NOT NULL,
            medium TEXT NOT NULL,
            rock_type TEXT NOT NULL,
            date_str TEXT NOT NULL,
            source TEXT NOT NULL,
            top_comm TEXT NOT NULL,
            au_ppm REAL,
            ag_ppm REAL,
            cu_pct REAL,
            pb_pct REAL,
            zn_pct REAL,
            mo_ppm REAL,
            pt_pd_ppb REAL,
            fe_pct REAL,
            ree_ppm REAL,
            cr_pct REAL,
            ni_pct REAL,
            li_ppm REAL,
            w_ppm REAL,
            summary TEXT NOT NULL
        );
        """
    )
    assay_tuples = []
    for r in assay_recs:
        m = r["metrics"]
        assay_tuples.append((
            r["lab_id"],
            float(r["lat"]),
            float(r["lon"]),
            r["medium"],
            r["rock_type"],
            r["date_str"],
            r["source"],
            r["top_comm"],
            round(m["au_ppm"], 5) if "au_ppm" in m else None,
            round(m["ag_ppm"], 4) if "ag_ppm" in m else None,
            round(m["cu_pct"], 5) if "cu_pct" in m else None,
            round(m["pb_pct"], 5) if "pb_pct" in m else None,
            round(m["zn_pct"], 5) if "zn_pct" in m else None,
            round(m["mo_ppm"], 3) if "mo_ppm" in m else None,
            round(m["pt_pd_ppb"], 2) if "pt_pd_ppb" in m else None,
            round(m["fe_pct"], 4) if "fe_pct" in m else None,
            round(m["ree_ppm"], 2) if "ree_ppm" in m else None,
            round(m["cr_pct"], 5) if "cr_pct" in m else None,
            round(m["ni_pct"], 5) if "ni_pct" in m else None,
            round(m["li_ppm"], 2) if "li_ppm" in m else None,
            round(m["w_ppm"], 2) if "w_ppm" in m else None,
            r["summary"],
        ))
    conn.executemany(
        """
        INSERT INTO geochem_assays (
            lab_id, lat, lon, medium, rock_type, date_str, source, top_comm,
            au_ppm, ag_ppm, cu_pct, pb_pct, zn_pct, mo_ppm, pt_pd_ppb,
            fe_pct, ree_ppm, cr_pct, ni_pct, li_ppm, w_ppm, summary
        ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,
        assay_tuples,
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_geochem_lat_lon ON geochem_assays(lat, lon);")
    conn.commit()
    summary = finalize_search_db(conn, db_path=db_path)
    if not summary.get("readOnlyVerified"):
        raise RuntimeError(f"SQLite integrity check failed for {db_path}")
    summary["geochem_assay_rows"] = len(assay_tuples)
    summary["search_place_rows"] = len(deduped)
    print(
        f"[prospect] Wrote {db_path.name}: {db_path.stat().st_size / 1e6:.2f} MB "
        f"(places={len(deduped):,}, geochem_assays={len(assay_tuples):,})",
        flush=True,
    )
    return summary


# ---------------------------------------------------------------------------
# R2 Publish & Live Montana Manifest Updater
# ---------------------------------------------------------------------------

def publish_mt_prospect_to_r2(
    pmtiles_path: Path,
    search_db_path: Path,
    coverage: dict[str, int],
) -> dict[str, Any]:
    s3 = r2_sync.create_r2_client()
    pm_meta = upload_to_state_r2(pmtiles_path, "mt", verify_pmtiles=True, delete_local=False, client=s3)
    db_meta = upload_to_state_r2(search_db_path, "mt", verify_pmtiles=False, delete_local=False, client=s3)
    print(f"[r2] Uploaded {pm_meta['name']} ({pm_meta['sizeBytes']:,} B) & {db_meta['name']} ({db_meta['sizeBytes']:,} B)")

    bucket, _ = r2_target_for_state("mt", pmtiles_path.name)
    manifest_key = "manifest.json"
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
    print(f"[r2] Updated r2://{bucket}/{manifest_key} with prospect section (sha256={m_sha[:16]}...)")
    return {"pmtiles": pm_meta, "search_db": db_meta, "manifest_sha256": m_sha}


# ---------------------------------------------------------------------------
# Main Build Orchestrator
# ---------------------------------------------------------------------------

def build_montana_prospect(work_dir: Path, *, publish: bool = False) -> dict[str, Any]:
    work_dir.mkdir(parents=True, exist_ok=True)
    usgs_files = ensure_usgs_bulk_files(work_dir)
    arcgis_files = asyncio.run(harvest_all_arcgis_layers(work_dir))

    mt_geom = load_mt_boundary(arcgis_files["mt_state_border"])
    mt_prep = prep(mt_geom)

    # 1. Load USGS Lab Assays
    assay_recs = load_usgs_geochem_mt(
        usgs_files["ngdbrock-tab.zip"],
        usgs_files["geochem.zip"],
        mt_prep,
    )
    assay_pts = [Point(r["lon"], r["lat"]) for r in assay_recs]
    assay_tree = STRtree(assay_pts) if assay_pts else None

    # 2. Load Historic Mines & Critical Mineral Deposits
    mine_recs = load_historic_mines_mt(
        usgs_files["mrds-csv.zip"],
        usgs_files["critical_mineral_deposits_v3.zip"],
        usgs_files["USGS_NMWI_v2_shapefiles.zip"],
        arcgis_files["deq_abandoned_mines"],
        mt_prep,
        work_dir,
    )
    mine_pts = [Point(r["lon"], r["lat"]) for r in mine_recs]
    mine_tree = STRtree(mine_pts) if mine_pts else None

    # 3. Load Mining Districts + Sapphire Belts
    district_features: list[dict[str, Any]] = []
    dist_geoms: list[Any] = []
    dist_names: list[str] = []
    search_rows: list[tuple[str, str, str, float, float]] = []

    for ft in iter_geojsonl(arcgis_files["deq_mining_districts"]):
        try:
            g = shape(ft["geometry"])
            if not g.is_valid:
                g = g.buffer(0)
            if g.is_empty:
                continue
        except Exception:
            continue
        p = ft.get("properties") or {}
        dname = sanitize_trail_text(p.get("name"), max_len=80)
        if not dname:
            continue
        alt = sanitize_trail_text(p.get("alt_name"), max_len=80)
        pt = g.representative_point()
        dist_geoms.append(g)
        dist_names.append(dname)
        district_features.append({
            "type": "Feature",
            "geometry": g,
            "properties": {
                "districtName": dname,
                "altName": alt,
                "districtKind": "HARD_ROCK_DISTRICT",
                "source": "MT DEQ",
            },
        })
        sub = f"Montana Hard Rock Mining District" + (f" ({alt})" if alt else "")
        search_rows.append((f"{dname} Mining District", sub, "MINING_DISTRICT", round(pt.y, 5), round(pt.x, 5)))

    for s_key, s_kind in (("mbmg_yogo_sapphire", "YOGO_SAPPHIRE"), ("mbmg_alluvial_sapphire", "ALLUVIAL_SAPPHIRE")):
        for ft in iter_geojsonl(arcgis_files[s_key]):
            try:
                g = shape(ft["geometry"])
                if not g.is_valid:
                    g = g.buffer(0)
                if g.is_empty:
                    continue
            except Exception:
                continue
            p = ft.get("properties") or {}
            dname = sanitize_trail_text(p.get("DISTRICT"), max_len=80) or ("Yogo Sapphire Dike" if "yogo" in s_key else "Montana Alluvial Sapphire Belt")
            desc = sanitize_trail_text(p.get("Description"), max_len=160)
            pt = g.representative_point()
            dist_geoms.append(g)
            dist_names.append(f"{dname} (Sapphire)")
            district_features.append({
                "type": "Feature",
                "geometry": g,
                "properties": {
                    "districtName": dname,
                    "description": desc,
                    "districtKind": s_kind,
                    "source": "MBMG",
                },
            })
            search_rows.append((f"{dname} Sapphire Belt", desc or "Montana Sapphire Deposit (MBMG)", "SAPPHIRE_BELT", round(pt.y, 5), round(pt.x, 5)))

    dist_tree = STRtree(dist_geoms) if dist_geoms else None
    print(f"[prospect] Loaded {len(district_features):,} mining districts & sapphire belts", flush=True)

    # 4. Load MBMG 1:100k Seamless Statewide Geology (pre-simplified cleanly for z7-z13)
    geology_features: list[dict[str, Any]] = []
    geo_geoms: list[Any] = []
    geo_props: list[dict[str, Any]] = []
    for ft in iter_geojsonl(arcgis_files["mbmg_geology_100k"]):
        try:
            g = shape(ft["geometry"])
            if not g.is_valid:
                g = g.buffer(0)
            if g.is_empty:
                continue
        except Exception:
            continue
        p = ft.get("properties") or {}
        ucode = sanitize_trail_text(p.get("MapUnit") or p.get("Label"), max_len=24)
        uname = sanitize_trail_text(p.get("Name") or p.get("MapUnitName"), max_len=110)
        uage = sanitize_trail_text(p.get("MapUnitAgeDisplay"), max_len=60)
        raw_desc = p.get("MapUnitLith") or p.get("Description") or ""
        # Extract concise first lithology sentence from MBMG DM3 Description (strip quadrangle header prefixes if long)
        if raw_desc and not p.get("MapUnitLith"):
            cleaned_desc = re.sub(r"\s+", " ", str(raw_desc)).strip()
            cleaned_desc = re.sub(r"^[A-Za-z0-9\s\-/]+quadrangle:\s*", "", cleaned_desc, flags=re.I)
            first_sent = cleaned_desc.split(". ")[0].strip()
            raw_desc = first_sent if len(first_sent) >= 18 else cleaned_desc
        ulith = sanitize_trail_text(raw_desc, max_len=130)
        lclass = classify_lithology(ulith, uname, ucode)
        pr = {
            "unitCode": ucode,
            "unitName": uname or ucode or "Geologic Unit",
            "age": uage,
            "lithology": ulith,
            "lithClass": lclass,
            "source": "MBMG 1:100k",
        }
        # Light topology-preserving simplification (~22m) keeps 116k polygons fast and compact
        sg = g.simplify(0.00022, preserve_topology=True)
        if sg.is_empty:
            sg = g
        geo_geoms.append(sg)
        geo_props.append(pr)
        geology_features.append({"type": "Feature", "geometry": sg, "properties": pr})
    geo_tree = STRtree(geo_geoms) if geo_geoms else None
    print(f"[prospect] Loaded {len(geology_features):,} MBMG 1:100k geology polygons", flush=True)

    # 5. Cluster Active & Recently Closed BLM Mining Claims + Enrich with Spatial USGS Percentages!
    active_clusters, active_search = cluster_blm_claims(arcgis_files["blm_claims_active"], "ACTIVE", mt_prep)
    closed_clusters, closed_search = cluster_blm_claims(arcgis_files["blm_claims_closed"], "CLOSED_RECENT", mt_prep)
    search_rows.extend(active_search)
    search_rows.extend(closed_search)

    active_claim_features: list[dict[str, Any]] = []
    for c in active_clusters:
        enrich = enrich_polygon_with_spatial_geology(
            c["geom"], c["rep_pt"],
            assay_pts, assay_recs, assay_tree,
            geo_geoms, geo_props, geo_tree,
            dist_geoms, dist_names, dist_tree,
            mine_pts, mine_recs, mine_tree,
        )
        props = {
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
        }
        active_claim_features.append({"type": "Feature", "geometry": c["geom"], "properties": props})

    closed_claim_features: list[dict[str, Any]] = []
    for c in closed_clusters:
        enrich = enrich_polygon_with_spatial_geology(
            c["geom"], c["rep_pt"],
            assay_pts, assay_recs, assay_tree,
            geo_geoms, geo_props, geo_tree,
            dist_geoms, dist_names, dist_tree,
            mine_pts, mine_recs, mine_tree,
        )
        props = {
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
        }
        closed_claim_features.append({"type": "Feature", "geometry": c["geom"], "properties": props})

    # 6. Federal Withdrawals (Strictly TRUE Locatable-Mineral Closures — Exclude Open National Forest Organic Act Proclamations!)
    withdrawal_features: list[dict[str, Any]] = []
    for ft in iter_geojsonl(arcgis_files["blm_withdrawals"]):
        p = ft.get("properties") or {}
        if not is_true_locatable_mineral_withdrawal(p):
            continue
        try:
            g = shape(ft["geometry"])
            if not g.is_valid:
                g = g.buffer(0)
            if g.is_empty:
                continue
        except Exception:
            continue
        pt = g.representative_point()
        if not mt_prep.intersects(pt):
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
            "geometry": g.simplify(0.00015, preserve_topology=True),
            "properties": {
                "status": "WITHDRAWN",
                "caseName": wname,
                "serialNo": serial,
                "prodType": prod,
                "acres": acres,
                "source": "BLM MLRS Withdrawals",
            },
        })
    print(f"[prospect] Prepared {len(withdrawal_features):,} true MT locatable-mineral withdrawals", flush=True)

    # 7. Mineral Leases & State Trust Mineral Tracts (Leasing!)
    lease_features: list[dict[str, Any]] = []
    dnrc_state_trust_count = 0
    dnrc_active_lease_count = 0

    # 7a. MT DNRC State Trust Metalliferous / Other Minerals (14,745 tracts — Leaseable via DNRC MMB)
    for ft in iter_geojsonl(arcgis_files["dnrc_other_minerals"]):
        try:
            g = shape(ft["geometry"])
            if not g.is_valid:
                g = g.buffer(0)
            if g.is_empty:
                continue
        except Exception:
            continue
        pt = g.representative_point()
        if not mt_prep.intersects(pt):
            continue
        p = ft.get("properties") or {}
        strid = sanitize_trail_text(p.get("STRID"), max_len=40)
        glegl = sanitize_trail_text(p.get("Othr_GLegl"), max_len=60)
        plss = f"{strid} {glegl}".strip()
        county = sanitize_trail_text(p.get("County1"), max_len=40)
        tract_id = sanitize_trail_text(p.get("LInTrctID1"), max_len=32)
        acres = 0.0
        try:
            acres = round(float(p.get("Othr_GAcre") or p.get("gisAcres") or 0.0), 1)
        except Exception:
            pass
        enrich = enrich_polygon_with_spatial_geology(
            g, pt,
            assay_pts, assay_recs, assay_tree,
            geo_geoms, geo_props, geo_tree,
            dist_geoms, dist_names, dist_tree,
            mine_pts, mine_recs, mine_tree,
        )
        lease_features.append({
            "type": "Feature",
            "geometry": g.simplify(0.00012, preserve_topology=True),
            "properties": {
                "leaseKind": "STATE_METALLIFEROUS",
                "leaseStatus": "AVAILABLE_STATE_TRUST",
                "title": f"MT State Trust Minerals ({strid or tract_id})",
                "tractId": tract_id,
                "plssLegal": plss,
                "county": county.title() if county else "",
                "acres": acres,
                "source": "MT DNRC Minerals Management Bureau",
                **enrich,
            },
        })
        dnrc_state_trust_count += 1

    # 7b. MT DNRC Active State Oil & Gas Leases (1,057)
    for ft in iter_geojsonl(arcgis_files["dnrc_og_active_leases"]):
        try:
            g = shape(ft["geometry"])
            if not g.is_valid:
                g = g.buffer(0)
            if g.is_empty:
                continue
        except Exception:
            continue
        pt = g.representative_point()
        if not mt_prep.intersects(pt):
            continue
        p = ft.get("properties") or {}
        agree = sanitize_trail_text(p.get("AgreementNumber"), max_len=40)
        lessee = sanitize_trail_text(p.get("PrimaryCustomer"), max_len=90)
        trs = sanitize_trail_text(p.get("TownshipRangeSection"), max_len=40)
        legal = sanitize_trail_text(p.get("OGLeaseLegal"), max_len=60)
        county = sanitize_trail_text(p.get("County"), max_len=40)
        acres = 0.0
        try:
            acres = round(float(p.get("OGLeaseAcres") or 0.0), 1)
        except Exception:
            pass
        lease_features.append({
            "type": "Feature",
            "geometry": g.simplify(0.00012, preserve_topology=True),
            "properties": {
                "leaseKind": "STATE_OIL_GAS",
                "leaseStatus": "ACTIVE_LEASE",
                "title": f"Active State O&G Lease {agree}".strip(),
                "agreementNo": agree,
                "lessee": lessee,
                "plssLegal": f"{trs} {legal}".strip(),
                "county": county.title() if county else "",
                "acres": acres,
                "source": "MT DNRC Active O&G Leases",
            },
        })
        dnrc_active_lease_count += 1

    # 7c. BLM Active Exploration Notices, Plans of Ops, Non-Energy Solid Leasables & Coal Cases
    for src_key, lkind, lstat, lbl in (
        ("blm_notices", "FED_EXPLORATION_OPS", "ACTIVE_OPS", "BLM Exploration Notice"),
        ("blm_plans_ops", "FED_EXPLORATION_OPS", "ACTIVE_OPS", "BLM Plan of Operations"),
        ("blm_non_energy_leasables", "FED_SOLID_LEASE", "ACTIVE_LEASE", "BLM Solid Mineral Lease"),
        ("blm_coal_cases", "FED_COAL_LEASE", "ACTIVE_LEASE", "BLM Coal Case"),
    ):
        for ft in iter_geojsonl(arcgis_files[src_key]):
            try:
                g = shape(ft["geometry"])
                if not g.is_valid:
                    g = g.buffer(0)
                if g.is_empty:
                    continue
            except Exception:
                continue
            pt = g.representative_point()
            if not mt_prep.intersects(pt):
                continue
            p = ft.get("properties") or {}
            cname = sanitize_trail_text(p.get("CSE_NAME"), max_len=80) or lbl
            serial = sanitize_trail_text(p.get("CSE_NR"), max_len=32)
            prod = sanitize_trail_text(p.get("BLM_PROD"), max_len=60) or lbl
            acres = 0.0
            try:
                acres = round(float(p.get("RCRD_ACRS") or 0.0), 1)
            except Exception:
                pass
            lease_features.append({
                "type": "Feature",
                "geometry": g.simplify(0.00012, preserve_topology=True),
                "properties": {
                    "leaseKind": lkind,
                    "leaseStatus": lstat,
                    "title": f"{cname} ({serial})" if serial else cname,
                    "agreementNo": serial,
                    "lessee": prod,
                    "plssLegal": format_plss_legal(str(p.get("CSE_META") or "")),
                    "acres": acres,
                    "source": "BLM MLRS",
                },
            })

    print(
        f"[prospect] Prepared {len(lease_features):,} mineral lease/trust/ops polygons "
        f"(DNRC State Trust={dnrc_state_trust_count:,}, Active State O&G={dnrc_active_lease_count:,})",
        flush=True,
    )

    # 8. Build Point GeoJSONs for `geochem_assays` & `historic_mines` + search rows
    assay_features: list[dict[str, Any]] = []
    for r in assay_recs:
        m = r["metrics"]
        props: dict[str, Any] = {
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
        for k, pk in (
            ("au_ppm", "auPpm"),
            ("ag_ppm", "agPpm"),
            ("cu_pct", "cuPct"),
            ("pb_pct", "pbPct"),
            ("zn_pct", "znPct"),
            ("mo_ppm", "moPpm"),
            ("pt_pd_ppb", "ptPdPpb"),
            ("fe_pct", "fePct"),
            ("ree_ppm", "reePpm"),
            ("cr_pct", "crPct"),
            ("ni_pct", "niPct"),
            ("li_ppm", "liPpm"),
            ("w_ppm", "wPpm"),
        ):
            if k in m and m[k] > 0:
                props[pk] = round(m[k], 4)
        assay_features.append({
            "type": "Feature",
            "geometry": Point(r["lon"], r["lat"]),
            "properties": props,
        })
        if r["tier"] == 1 and r["badge"]:
            search_rows.append((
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
        sub = " • ".join(x for x in (r["siteType"], r["commodities"], r["source"]) if x)
        search_rows.append((r["name"], sub, kind, r["lat"], r["lon"]))

    # 9. Compile PMTiles + SQLite Search/Assay DB
    out_dir = work_dir / "out"
    out_dir.mkdir(parents=True, exist_ok=True)
    pmtiles_path = out_dir / "mt_geology_mining.pmtiles"
    search_db_path = out_dir / "mt_geology_mining_search.db"

    layer_features = {
        "mining_districts": district_features,
        "bedrock_geology": geology_features,
        "mineral_withdrawals": withdrawal_features,
        "mineral_leases": lease_features,
        "mining_claims_closed": closed_claim_features,
        "mining_claims_active": active_claim_features,
        "historic_mines": mine_features,
        "geochem_assays": assay_features,
    }
    pm_info = compile_prospect_pmtiles(layer_features, pmtiles_path, min_zoom=6, max_zoom=12)
    db_info = write_prospect_search_and_assay_db(search_db_path, search_rows, assay_recs)

    coverage = {
        "activeClaimClusters": len(active_claim_features),
        "activeClaimsTotal": len(active_search),
        "closedClaimClusters": len(closed_claim_features),
        "withdrawalCount": len(withdrawal_features),
        "stateTrustTracts": dnrc_state_trust_count,
        "activeStateLeases": dnrc_active_lease_count,
        "geochemSamples": len(assay_recs),
        "historicMines": len(mine_recs),
        "geologyUnits": len(geology_features),
    }

    summary = {
        "state": "mt",
        "pmtiles": str(pmtiles_path),
        "search_db": str(search_db_path),
        "pmtiles_info": pm_info,
        "search_db_info": db_info,
        "coverage": coverage,
    }
    (out_dir / "mt_prospect_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print("[prospect] BUILD SUMMARY:", json.dumps(coverage, indent=2), flush=True)

    if publish:
        summary["r2"] = publish_mt_prospect_to_r2(pmtiles_path, search_db_path, coverage)
        (out_dir / "mt_prospect_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    return summary


def main() -> int:
    ap = argparse.ArgumentParser(description="Build & optionally publish Montana Prospect Mode pack.")
    ap.add_argument("--work-dir", type=Path, default=DEFAULT_WORK_DIR)
    ap.add_argument("--publish", action="store_true", help="Upload to Montana R2 bucket and update mt/manifest.json")
    args = ap.parse_args()
    build_montana_prospect(args.work_dir, publish=args.publish)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
