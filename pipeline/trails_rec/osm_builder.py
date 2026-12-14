"""50-State Pure-ODbL 1.0 OpenStreetMap Trails & Natural Riding Destinations ETL.

Builds and uploads physically isolated pure-ODbL packs for every US state:
  - `{st}_trails_osm.pmtiles` (PMTiles v3 MVT z7-z14):
      * `mtb_trails` (LineString)
      * `ohv_trails` (LineString)
      * `riding_destinations` (Point)
  - `{st}_trails_osm_search.db` (SQLite 3 FTS5, identical `places` + `places_fts` DDL)

Legal / ODbL 1.0 Compliance:
  - 100% pure OpenStreetMap (ODbL 1.0) features and attributes — ZERO merging with
    CC BY 4.0 state portals, proprietary Adventure Guides, or commercial datasets.
  - Public-Domain NWPS Wilderness polygons (17 U.S.C. § 105) + OSM Wilderness/NPS
    polygons are used strictly as negative legal exclusion masks (36 CFR § 261.18(b)
    & 36 CFR § 4.30).
  - Never fabricates IMBA difficulty ratings (`unrated` when explicit tags absent).
  - Hard-drops golf cart paths, paved paths/greenways, informal/social trails,
    private/no access, unfiltered `highway=track`, `tiger:reviewed=no`, and
    hazardous mine adits/shafts/ruins.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import math
import os
import re
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.parse
from pathlib import Path
from typing import Any

import osmium
import requests
from shapely.geometry import LineString, MultiLineString, MultiPolygon, Point, Polygon, mapping, shape
from shapely.ops import polygonize, unary_union
from shapely.prepared import prep
from shapely.strtree import STRtree

from pipeline.core.config import PROJECT_ROOT, USER_AGENT, get_free_disk_gb
from pipeline.core.schema import clean_str, geodesic_length_miles
from pipeline.orchestrator import r2_sync
from pipeline.trails_rec.common_trails import (
    ALL_50_STATES,
    CANONICAL_DESTINATION_CATEGORIES,
    CANONICAL_MTB_DIFFICULTIES,
    CANONICAL_VEHICLE_CLASSES,
    CATEGORY_TO_SEARCH_KIND,
    DEFAULT_STATS_DIR,
    HI_MAIN_ISLANDS_BBOX,
    MIN_SAFE_FREE_GB,
    STATE_COVERAGE_TIERS,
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
    is_nature_sanctuary_poi,
    load_nwps_wilderness_geoms,
    load_state_polygons_50,
    load_strict_bike_ban_geoms,
    point_in_wilderness,
    r2_target_for_state,
    upload_to_state_r2,
    write_state_stats_json,
    write_trails_search_db,
)

# ---------------------------------------------------------------------------
# Constants, Mirrors & Tag Rules
# ---------------------------------------------------------------------------

DEFAULT_TIGER_STATE_ZIP: Path = (
    PROJECT_ROOT / "runs" / "scratch" / "nat_out" / "tiger" / "cb_2025_us_state_500k.zip"
)
DEFAULT_NWPS_PARQUET: Path = (
    PROJECT_ROOT / "runs" / "scratch" / "nat_out" / "usfws" / "nwps_wilderness.parquet"
)
DEFAULT_PADUS_PARQUET: Path = (
    PROJECT_ROOT / "runs" / "scratch" / "nat_out" / "padus" / "padus_4_1_fee.parquet"
)
DEFAULT_OSM_WORK_DIR: Path = PROJECT_ROOT / "runs" / "scratch" / "trails_osm_work"

_RAW_OSM_NETWORK_CODES: frozenset[str] = frozenset({
    "lwn", "rwn", "nwn", "iwn", "lcn", "rcn", "ncn", "icn", "lhn", "rhn", "nhn",
})

GEOFABRIK_STATE_SLUGS: dict[str, str] = {
    st: name.lower().replace(" ", "-") for st, name in STATE_NAMES.items()
}

OSM_FR_REGIONS: dict[str, dict[str, Any]] = {
    "us-northeast": {
        "url": "https://download.openstreetmap.fr/extracts/north-america/us-northeast-latest.osm.pbf",
        "states": ("ct", "ma", "me", "nh", "nj", "ny", "pa", "ri", "vt"),
    },
    "us-midwest": {
        "url": "https://download.openstreetmap.fr/extracts/north-america/us-midwest-latest.osm.pbf",
        "states": ("ia", "il", "in", "ks", "mi", "mn", "mo", "nd", "ne", "oh", "sd", "wi"),
    },
    "us-west": {
        "url": "https://download.openstreetmap.fr/extracts/north-america/us-west-latest.osm.pbf",
        "states": ("az", "ca", "co", "id", "mt", "nm", "nv", "or", "ut", "wa", "wy"),
    },
    "us-south": {
        "url": "https://download.openstreetmap.fr/extracts/north-america/us-south-latest.osm.pbf",
        "states": (
            "al", "ar", "de", "fl", "ga", "ky", "la", "md",
            "ms", "nc", "ok", "sc", "tn", "tx", "va", "wv",
        ),
    },
}

# Surface classification sets
PAVED_SURFACES: frozenset[str] = frozenset({
    "asphalt", "concrete", "concrete:lanes", "concrete:plates", "paved",
    "paving_stones", "paving_stones:30", "paving_stones:lanes", "cobblestone",
    "unhewn_cobblestone", "sett", "tarmac", "chipseal", "bitumen", "brick",
    "bricks", "metal", "steel", "artificial_turf", "rubber", "acrylic", "tartan",
})

UNPAVED_SURFACES: frozenset[str] = frozenset({
    "unpaved", "dirt", "earth", "ground", "gravel", "fine_gravel", "compacted",
    "rock", "sand", "mud", "grass", "clay", "pebblestone", "woodchips", "soil",
    "loam", "scree", "stone", "shells", "pine_needles", "roots", "trail",
    "crushed_limestone", "gravel;dirt", "dirt;rock", "rock;dirt", "dirt;gravel",
    "earth;rock", "ground;rock", "dirt;sand", "sand;dirt", "natural",
})

# MTB exclusions
MTB_EXCLUDED_ACCESS: frozenset[str] = frozenset({
    "private", "no", "customers", "permissive_private", "military", "restricted",
    "members", "residents", "guests",
})

MTB_EXCLUDED_BICYCLE: frozenset[str] = frozenset({
    "no", "dismount", "private", "prohibited", "use_sidepath", "customers",
})

MTB_EXCLUDED_HIGHWAYS: frozenset[str] = frozenset({
    "motorway", "motorway_link", "trunk", "trunk_link", "primary", "primary_link",
    "secondary", "secondary_link", "tertiary", "tertiary_link", "residential",
    "living_street", "service", "unclassified", "steps", "pedestrian", "corridor",
    "elevator", "proposed", "construction", "abandoned", "razed", "disused",
    "bus_guideway", "raceway", "road", "via_ferrata",
})

MTB_URBAN_HIGHWAYS: frozenset[str] = frozenset({
    "footway", "sidewalk", "cycleway",
})

MTB_TRAIL_HIGHWAYS: frozenset[str] = frozenset({
    "path", "bridleway", "track",
})

# OHV exclusions (STRICT trespass gate — zero unfiltered highway=track!)
OHV_EXCLUDED_ACCESS: frozenset[str] = frozenset({
    "private", "no", "forestry", "agricultural", "permissive", "customers",
    "permissive_private", "military", "restricted", "delivery", "destination",
    "permit", "members", "residents", "guests",
})

OHV_ALLOWED_HIGHWAYS: frozenset[str] = frozenset({
    "track", "path", "bridleway", "unclassified", "road",
})

# POI exclusions
POI_EXCLUDED_ACCESS: frozenset[str] = frozenset({
    "private", "no", "customers", "permissive_private", "military", "restricted",
    "members", "residents", "guests", "employees",
})

_USACE_PUBLIC_RE = re.compile(r"\b(?:army\s+corps|corps\s+of\s+engineers|usace)\b", re.IGNORECASE)
_OSM_MILITARY_POI_RE = re.compile(
    r"\b(?:fam\s*camp|air\s+force(?:\s+(?:base|academy))?|space\s+force|afb|"
    r"joint\s+base|naval\s+(?:base|station|air\s+station|weapons|support)|"
    r"air\s+base|army\s+(?:base|post|depot|garrison|rec(?:reation)?)|"
    r"marine\s+corps(?:\s+base)?|military(?:\s+(?:base|camp|reservation|rec))?|"
    r"u\.?s\.?\s*(?:army|navy|air\s+force|marines?)|"
    r"mwr|department\s+of\s+defense|dod|national\s+guard|"
    r"navy\s+(?:camp|rv|rec|lodge|base|station)|"
    r"army\s+camp|marine\s+base)\b",
    re.IGNORECASE,
)
_OSM_MILITARY_BRANCH_RE = re.compile(r"\b(?:army|navy|marine)\b", re.IGNORECASE)
_OSM_BENIGN_MARINE_RE = re.compile(
    r"\bmarine\s+(?:park|state\s+park|sanctuary|reserve|preserve|trail|area|drive|way|view|overlook|life|habitat|garden)\b",
    re.IGNORECASE,
)
_OSM_TRAILER_PARK_RE = re.compile(
    r"\b(?:trailer\s+park|mobile\s+home(?:\s+park)?|manufactured\s+home(?:\s+park)?|"
    r"rv\s+storage|mh\s+park|backyard)\b",
    re.IGNORECASE,
)
_OSM_YOUTH_SCOUT_CAMP_RE = re.compile(
    r"\b(?:boy\s+scouts?|girl\s*scouts?|girlscout|bsa|gsusa|"
    r"scout\s+(?:camp|campground|hollow|ranch|reservation|base)|"
    r"ymca|ywca|4-?h\s+(?:camp|campground|center|club)|"
    r"youth\s+(?:camp|camping|campground|ranch|group)|"
    r"church\s+camp|bible\s+camp|summer\s+camp|canoe\s+base|"
    r"camp\s+hale\s+koa)\b",
    re.IGNORECASE,
)
_OSM_CASINO_RE = re.compile(r"\bcasino\b", re.IGNORECASE)
_OSM_COMMERCIAL_CAMP_RE = re.compile(
    r"\b(?:koa(?:\s+(?:journey|holiday|resort|campground|kamp))?|kampgrounds?(?:\s+of\s+america)?|"
    r"jellystone(?:\s+park)?|yogi\s+bear'?s?|sun\s+outdoors|sun\s+rv\s+resorts?|"
    r"thousand\s+trails|good\s+sam|encore\s+rv|equity\s+lifestyle|"
    r"rv\s+resort|camping\s+resort|family\s+resort|camp\s+resort|resort|"
    r"rv\s+park|campground\s*(?:&|and)\s*rv|rv\s*(?:&|and)\s*campground|"
    r"glamping|motel|hotel|spa|private\s+(?:camp|campground|rv|park)|"
    r"country\s+club|golf\s+resort)\b|(?:&|and)\s+rv\b",
    re.IGNORECASE,
)
_OSM_COMMERCIAL_BRANDS: frozenset[str] = frozenset({
    "koa", "kampgrounds of america", "jellystone", "jellystone park",
    "yogi bear's jellystone park", "sun outdoors", "sun rv resorts",
    "thousand trails", "good sam", "encore",
})
_OSM_HOT_SPRING_NON_NATURAL_RE = re.compile(
    r"\b(?:trail|trails|hiking|path|road|park|campground|motel|hotel|resort|spa|inn|lodge|bathhouse|baths|club|pools?|ranch)\b",
    re.IGNORECASE,
)


def _is_military_poi(tags: dict[str, str], text_blob: str) -> bool:
    if _tag_low(tags, "landuse") == "military":
        return True
    mil_tag = _tag_low(tags, "military")
    if mil_tag and mil_tag not in ("no", "false", "0"):
        return True
    if not text_blob:
        return False
    if _OSM_MILITARY_POI_RE.search(text_blob):
        # Allow legitimate US Army Corps of Engineers public campgrounds unless explicitly military base/FamCamp
        if _USACE_PUBLIC_RE.search(text_blob) and not re.search(
            r"\b(?:fam\s*camp|air\s+force|afb|naval|marine\s+corps|military|joint\s+base|mwr|dod)\b",
            text_blob,
            re.IGNORECASE,
        ):
            return False
        return True
    if _OSM_MILITARY_BRANCH_RE.search(text_blob) and not _USACE_PUBLIC_RE.search(text_blob):
        cleaned = _OSM_BENIGN_MARINE_RE.sub("", text_blob)
        if _OSM_MILITARY_BRANCH_RE.search(cleaned):
            return True
    return False


def _is_excluded_commercial_or_restricted_camp(tags: dict[str, str], name: str, operator: str) -> bool:
    """Return True if an OSM camp_site is military, trailer park, youth/scout, casino, or commercial resort/KOA."""
    brand = _tag_raw(tags, "brand")
    blob = f"{name} {operator} {brand}".strip()
    if _is_military_poi(tags, blob):
        return True
    if _OSM_TRAILER_PARK_RE.search(blob):
        return True
    if _tag_low(tags, "permanent_camping") in ("only", "yes") or _tag_low(tags, "landuse") == "residential":
        return True
    if _OSM_YOUTH_SCOUT_CAMP_RE.search(blob):
        return True
    if (
        _tag_low(tags, "group_only") in ("yes", "true", "1")
        or _tag_low(tags, "scout") in ("yes", "only")
        or _tag_low(tags, "camp_site") == "youth"
    ):
        return True
    if _OSM_CASINO_RE.search(blob):
        return True
    if brand.lower() in _OSM_COMMERCIAL_BRANDS:
        return True
    if _OSM_COMMERCIAL_CAMP_RE.search(blob):
        return True
    if _tag_low(tags, "operator:type") in ("private", "business", "company", "commercial") or _tag_low(tags, "ownership") == "private":
        return True
    return False

HAZARD_MAN_MADE: frozenset[str] = frozenset({
    "adit", "mineshaft", "mine", "tailings_pond", "shaft", "spoil_heap",
})

HAZARD_HISTORIC: frozenset[str] = frozenset({
    "mine", "mine_shaft", "ruins", "quarry", "mine_adit",
})

YES_LIKE: frozenset[str] = frozenset({"yes", "designated"})
EBIKE_ALLOW_VALUES: frozenset[str] = frozenset({
    "yes", "designated", "permissive", "class1", "class_1", "class 1",
    "class2", "class_2", "class 2", "class3", "class_3", "class 3",
    "pedelec", "allowed",
})

# C++ TagFilter specs for Sweep 2 (Way scan) — skips millions of urban footways/sidewalks & roads in C++!
# Any footway/cycleway/unclassified way that carries mtb:scale*, atv, ohv, 4wd_only, or route=* relation
# membership is still captured cleanly via the explicit tag specs below + Sweep 2b IdFilter!
WAY_TAG_FILTER_SPECS: tuple[tuple[str, str], ...] = (
    ("highway", "path"),
    ("highway", "track"),
    ("highway", "bridleway"),
    ("highway", "trailhead"),
    ("mtb:scale:imba", "0"), ("mtb:scale:imba", "1"), ("mtb:scale:imba", "2"),
    ("mtb:scale:imba", "3"), ("mtb:scale:imba", "4"),
    ("mtb:scale", "0"), ("mtb:scale", "0+"), ("mtb:scale", "0-"),
    ("mtb:scale", "1"), ("mtb:scale", "1+"), ("mtb:scale", "1-"),
    ("mtb:scale", "2"), ("mtb:scale", "2+"), ("mtb:scale", "2-"),
    ("mtb:scale", "3"), ("mtb:scale", "3+"), ("mtb:scale", "3-"),
    ("mtb:scale", "4"), ("mtb:scale", "5"), ("mtb:scale", "6"),
    ("atv", "yes"), ("atv", "designated"),
    ("ohv", "yes"), ("ohv", "designated"),
    ("4wd_only", "yes"), ("4wd_only", "recommended"),
    ("tourism", "camp_site"),
    ("tourism", "viewpoint"),
    ("waterway", "waterfall"),
    ("natural", "waterfall"),
    ("natural", "hot_spring"),
    ("boundary", "protected_area"),
    ("boundary", "national_park"),
    ("leisure", "nature_reserve"),
)

# Official OSM Wiki IMBA (`mtb:scale:imba`) & STS (`mtb:scale`) mapping tables (W3L3-08 fix):
#   mtb:scale:imba=0 (White/Easiest) & 1 (Green/Easy) -> green
#   mtb:scale:imba=2 (Blue/More Difficult)            -> blue
#   mtb:scale:imba=3 (Black/Very Difficult)           -> black
#   mtb:scale:imba=4 (Double Black/Extremely Diff.)   -> double_black
#   mtb:scale=0/1 (STS S0/S1) -> green, 2 (S2) -> blue, 3 (S3) -> black, 4..6 (S4+) -> double_black
IMBA_TO_DIFFICULTY: dict[str, str] = {
    "0": "green",
    "1": "green",
    "2": "blue",
    "3": "black",
    "4": "double_black",
}

STS_TO_DIFFICULTY: dict[str, str] = {
    "0": "green",
    "1": "green",
    "2": "blue",
    "3": "black",
    "4": "double_black",
    "5": "double_black",
    "6": "double_black",
}

_UNICODE_DASH_RE = re.compile(r"[\u2010-\u2015\u2212]+")
_HATFIELD_MCCOY_RE = re.compile(r"\b(?:hatfield[\s\-_]*mccoy|hmrra)\b", re.IGNORECASE)
_WV_HMT_SYSTEM_RE = re.compile(
    r"(?:\b(?:rockhouse|buffalo\s+mountain|pinnacle\s+creek|bearwallow|devil\s+anse|"
    r"ivy\s+branch|pocahontas\s+trail\s+system|indian\s+ridge|warrior\s+trail\s+system|"
    r"hillbilly\s+trail|braveheart|cabwaylingo\s+trail\s+system)\b"
    r"|(?<![a-z0-9])(?:buf|bw|bh|rh|pc|ir|da|ib|poc|wr)[\s\-_]*(?:#\s*\d*|easy|mod|med|most|hard|black|blue|green|\?+))",
    re.IGNORECASE,
)
_WV_HMT_CODED_TRAIL_RE = re.compile(
    r"(?<![a-z0-9])(?:buf|bw|bh|rh|pc|ir|da|ib|poc|wr)[\s\-_]*(?:#\s*\d*|easy|mod|med|most|hard|black|blue|green|\?+)",
    re.IGNORECASE,
)
_NUM_UNIT_RE = re.compile(r"^\s*([0-9]+(?:\.[0-9]+)?)\s*(in|inch|inches|\"|ft|feet|'|m|cm)?\s*$", re.IGNORECASE)


def _normalize_unicode_dashes(text: str) -> str:
    """Normalize Unicode hyphens/en-dashes/em-dashes (\u2010-\u2015, \u2212) to ASCII '-'."""
    return _UNICODE_DASH_RE.sub("-", text or "")


def is_excluded_hatfield_mccoy_line(text: str, state_code: str = "", *, is_ohv: bool = True) -> bool:
    """Return True if trail line metadata identifies a leased/copyrighted Hatfield-McCoy (WV) trail line."""
    norm = _normalize_unicode_dashes(text)
    if not norm:
        return False
    if _HATFIELD_MCCOY_RE.search(norm):
        return True
    if state_code.strip().lower() == "wv":
        if is_ohv and _WV_HMT_SYSTEM_RE.search(norm):
            return True
        if _WV_HMT_CODED_TRAIL_RE.search(norm):
            return True
    return False

# ---------------------------------------------------------------------------
# Pure Tag Parsing & Classification Functions (100% Unit-Testable)
# ---------------------------------------------------------------------------


def _tag_low(tags: dict[str, str], key: str) -> str:
    val = tags.get(key)
    return str(val).strip().lower() if val is not None else ""


def _tag_raw(tags: dict[str, str], key: str) -> str:
    val = tags.get(key)
    return clean_str(val) or ""


def _is_truthy_flag(val: str) -> bool:
    return val.strip().lower() in ("yes", "true", "1")


def _has_golf_tag(tags: dict[str, str]) -> bool:
    if "golf" in tags and _tag_low(tags, "golf") not in ("", "no", "false"):
        return True
    if _tag_low(tags, "leisure") == "golf_course":
        return True
    if _tag_low(tags, "golf_cart") in ("yes", "designated", "only"):
        return True
    return False


def _has_hazard_or_abandoned_tag(tags: dict[str, str]) -> bool:
    if _tag_low(tags, "man_made") in HAZARD_MAN_MADE:
        return True
    if _tag_low(tags, "historic") in HAZARD_HISTORIC:
        return True
    ab = _tag_low(tags, "abandoned")
    if ab and ab not in ("no", "false", "0"):
        return True
    ru = _tag_low(tags, "ruins")
    if ru and ru not in ("no", "false", "0"):
        return True
    dis = _tag_low(tags, "disused")
    if dis and dis not in ("no", "false", "0"):
        return True
    for k in tags:
        kl = k.lower()
        if kl.startswith("abandoned:") or kl.startswith("ruins:") or kl.startswith("disused:"):
            return True
    return False


def _is_paved_surface(surface: str) -> bool:
    if not surface:
        return False
    low = surface.strip().lower()
    if low in PAVED_SURFACES:
        return True
    # Compound values like "asphalt;concrete" or "paved;asphalt"
    tokens = [t.strip() for t in re.split(r"[;,/]", low) if t.strip()]
    if tokens and all(t in PAVED_SURFACES for t in tokens):
        return True
    if any(t in ("asphalt", "concrete", "paved", "paving_stones", "cobblestone") for t in tokens):
        return True
    return False


def _parse_scale_token(raw: str) -> str:
    s = (raw or "").strip().lower()
    if not s:
        return ""
    # Strip trailing +/- qualifiers such as "1+", "2-", "S1"
    s = s.lstrip("s")
    m = re.match(r"^([0-6])[\+\-]?$", s)
    return m.group(1) if m else ""


def _parse_maxwidth_inches(raw: str) -> float | None:
    s = (raw or "").strip()
    if not s:
        return None
    m = _NUM_UNIT_RE.match(s)
    if not m:
        return None
    val = float(m.group(1))
    unit = (m.group(2) or "m").lower()
    if unit in ("in", "inch", "inches", '"'):
        return val
    if unit in ("ft", "feet", "'"):
        return val * 12.0
    if unit == "cm":
        return val / 2.54
    # OSM default maxwidth unit is meters
    return val * 39.3700787


def parse_mtb_difficulty(
    tags: dict[str, str],
    rel_info: dict[str, Any] | None = None,
) -> tuple[str, str]:
    """Map explicit `mtb:scale:imba` or `mtb:scale` ONLY; never fabricate difficulty.

    Mapping (per contract #226):
      - `mtb:scale:imba`: 0->green, 1->blue, 2->black, 3|4->double_black (`osm_imba`)
      - `mtb:scale`:      0->green, 1->blue, 2->black, 3|4|5|6->double_black (`osm_scale`)
      - otherwise:        `unrated` (`unrated`)
    """
    imba_tok = _parse_scale_token(tags.get("mtb:scale:imba", ""))
    if imba_tok in IMBA_TO_DIFFICULTY:
        return IMBA_TO_DIFFICULTY[imba_tok], "osm_imba"

    sts_tok = _parse_scale_token(tags.get("mtb:scale", ""))
    if sts_tok in STS_TO_DIFFICULTY:
        return STS_TO_DIFFICULTY[sts_tok], "osm_scale"

    if rel_info:
        rel_imba = _parse_scale_token(str(rel_info.get("imba") or ""))
        if rel_imba in IMBA_TO_DIFFICULTY:
            return IMBA_TO_DIFFICULTY[rel_imba], "osm_imba"
        rel_sts = _parse_scale_token(str(rel_info.get("scale") or ""))
        if rel_sts in STS_TO_DIFFICULTY:
            return STS_TO_DIFFICULTY[rel_sts], "osm_scale"

    return "unrated", "unrated"


def is_osm_wilderness_tags(tags: dict[str, str]) -> bool:
    """Return True for OSM Wilderness polygons (`protect_class=1b` or Wilderness reserve)."""
    boundary = _tag_low(tags, "boundary")
    leisure = _tag_low(tags, "leisure")
    pclass = _tag_low(tags, "protect_class")
    if boundary == "protected_area" and pclass in ("1a", "1b"):
        return True
    if boundary in ("protected_area", "national_park") or leisure == "nature_reserve":
        combined = " ".join(
            _tag_low(tags, k) for k in ("name", "official_name", "designation", "protect_title")
        )
        if "wilderness" in combined and "urban wilderness" not in combined:
            return True
    return False


def is_osm_nps_tags(tags: dict[str, str]) -> bool:
    """Return True for OSM National Park Service polygons (`boundary=national_park`)."""
    if is_osm_wilderness_tags(tags):
        return False
    boundary = _tag_low(tags, "boundary")
    if boundary != "national_park":
        return False
    combined = " ".join(_tag_low(tags, k) for k in ("name", "operator", "protect_title"))
    # Avoid mis-tagged State/County/City parks
    if any(
        bad in combined
        for bad in ("state park", "state forest", "county park", "regional park", "city park", "municipal park")
    ):
        return False
    return True


_KNOWN_OHV_STATE_PARK_TOKENS: tuple[str, ...] = (
    "svra", "ohv", "orv", "off-road", "off road", "vehicular", "motorized",
    "silver lake", "coral pink", "sand hollow", "st. joe", "saint joe",
    "wolf den run", "redbird", "interlake", "little sahara", "glamis",
    "ocotillo", "hollister", "hungry valley", "prairie city", "oceano",
    "carnegie", "beaver dunes", "bruneau", "moon rocks",
)


def is_osm_strict_no_bike_park_tags(tags: dict[str, str]) -> bool:
    """Return True for OSM park polygons where bicycles are strictly prohibited on ALL unpaved trails
    even if individual ways are mistagged `bicycle=designated` (e.g. ME Baxter SP incl. SFMA, ND TRNP)."""
    boundary = _tag_low(tags, "boundary")
    leisure = _tag_low(tags, "leisure")
    if boundary not in ("protected_area", "national_park") and leisure not in ("park", "nature_reserve"):
        return False
    combined = " ".join(_tag_low(tags, k) for k in ("name", "official_name", "protect_title", "operator"))
    if "baxter state park" in combined or "theodore roosevelt national park" in combined:
        return True
    return False


def is_osm_non_ohv_state_park_tags(tags: dict[str, str]) -> bool:
    """Return True for OSM State Park polygons where general off-road OHV riding is banned (W3L3-04 / W3L2-03)."""
    if is_osm_wilderness_tags(tags) or is_osm_nps_tags(tags):
        return False
    boundary = _tag_low(tags, "boundary")
    leisure = _tag_low(tags, "leisure")
    if boundary not in ("protected_area", "national_park") and leisure not in ("park", "nature_reserve"):
        return False
    combined = " ".join(_tag_low(tags, k) for k in ("name", "official_name", "protect_title", "designation"))
    if "worthington state forest" in combined or "baxter state park" in combined:
        return True
    if "state park" not in combined:
        return False
    if any(ok in combined for ok in _KNOWN_OHV_STATE_PARK_TOKENS):
        return False
    return True


def classify_mtb_way(
    tags: dict[str, str],
    rel_info: dict[str, Any] | None = None,
    state_code: str = "",
) -> dict[str, Any] | None:
    """Evaluate an OSM way against strict Phase 1 MTB inclusion & hard-exclusion rules.

    Returns normalized properties dict (plus internal `_reverse` & `_nps_exempt` flags)
    or None if excluded.
    """
    # 1. HARD EXCLUSIONS FIRST (NEVER BYPASSED)
    if _has_golf_tag(tags):
        return None
    if _has_hazard_or_abandoned_tag(tags):
        return None
    if _is_truthy_flag(_tag_low(tags, "informal")):
        return None
    if _is_truthy_flag(_tag_low(tags, "area")) or _is_truthy_flag(_tag_low(tags, "indoor")):
        return None
    if _is_truthy_flag(_tag_low(tags, "wilderness")):
        return None
    if _tag_low(tags, "trail_visibility") in ("no", "horrible", "bad"):
        return None

    access = _tag_low(tags, "access")
    if access in MTB_EXCLUDED_ACCESS:
        return None

    bicycle = _tag_low(tags, "bicycle")
    mtb = _tag_low(tags, "mtb")
    if bicycle in MTB_EXCLUDED_BICYCLE or mtb in MTB_EXCLUDED_BICYCLE:
        return None

    highway = _tag_low(tags, "highway")
    if not highway or highway in MTB_EXCLUDED_HIGHWAYS:
        return None

    surface_raw = _tag_low(tags, "surface")
    if _is_paved_surface(surface_raw):
        return None

    if _tag_low(tags, "footway") in ("sidewalk", "crossing", "boardwalk"):
        return None
    if _tag_low(tags, "bridge") == "boardwalk" or _tag_low(tags, "man_made") == "boardwalk":
        return None
    if _tag_low(tags, "landuse") == "cemetery" or _tag_low(tags, "amenity") == "grave_yard":
        return None
    if _tag_low(tags, "snowmobile") in ("designated", "only"):
        return None

    # Legally excluded copyrighted/leased systems & statutory non-bike trails (AT/PCT/SHT/Horse/Snowmobile/Boardwalk)
    mtb_combined_names = " ".join(
        filter(
            None,
            [
                _tag_raw(tags, "name"),
                _tag_raw(tags, "alt_name"),
                _tag_raw(tags, "ref"),
                _tag_raw(tags, "operator"),
                _tag_raw(tags, "network"),
                str((rel_info or {}).get("trailSystem") or ""),
                str((rel_info or {}).get("operator") or ""),
                str((rel_info or {}).get("network") or ""),
            ],
        )
    )
    if mtb_combined_names and is_excluded_hatfield_mccoy_line(mtb_combined_names, state_code=state_code, is_ohv=False):
        return None

    # Check explicit MTB signals
    diff, diff_source = parse_mtb_difficulty(tags, rel_info)
    has_explicit_mtb_scale = bool(
        _parse_scale_token(tags.get("mtb:scale:imba", ""))
        or _parse_scale_token(tags.get("mtb:scale", ""))
    )
    in_mtb_rel = bool(rel_info)

    # Hard-exclude non-bike trails (Appalachian Trail, PCT, Superior Hiking Trail, Snowmobile, HWT, Horse, Boardwalk, junk)
    raw_name_chk = _tag_raw(tags, "name") or _tag_raw(tags, "alt_name") or _tag_raw(tags, "ref")
    rel_sys_chk = str((rel_info or {}).get("trailSystem") or "")
    if raw_name_chk and is_excluded_mtb_trail(
        raw_name_chk,
        rel_sys_chk,
        is_bike_managed=(has_explicit_mtb_scale or in_mtb_rel or bicycle == "designated" or mtb in YES_LIKE),
    ):
        return None
    if not raw_name_chk and rel_sys_chk and is_excluded_mtb_trail(rel_sys_chk, "", is_bike_managed=False):
        return None
    if _tag_low(tags, "horse") == "designated" and bicycle not in YES_LIKE and mtb not in YES_LIKE and not has_explicit_mtb_scale:
        return None

    # Urban footway / sidewalk / cycleway: ONLY keep if explicit mtb:scale* or route=mtb AND unpaved
    if highway in MTB_URBAN_HIGHWAYS:
        if not (has_explicit_mtb_scale or in_mtb_rel):
            return None
        # Require non-paved; for cycleway without explicit surface tag, require explicit mtb:scale* or unpaved
        if highway == "cycleway" and not surface_raw and not has_explicit_mtb_scale:
            return None

    # 2. POSITIVE INCLUSION CHECK
    included = False
    if has_explicit_mtb_scale or in_mtb_rel:
        included = True
    elif highway in MTB_TRAIL_HIGHWAYS and (bicycle in YES_LIKE or mtb in YES_LIKE):
        # Drop lit/segregated urban multi-use greenways when surface is untagged
        if not surface_raw and (
            _is_truthy_flag(_tag_low(tags, "lit"))
            or _is_truthy_flag(_tag_low(tags, "segregated"))
            or _tag_low(tags, "cycleway") not in ("", "no")
        ):
            return None
        if highway == "track":
            # Prevent unreviewed TIGER or private forestry tracks from leaking into MTB
            if _tag_low(tags, "tiger:reviewed") == "no":
                return None
            if access in ("forestry", "agricultural") and mtb not in YES_LIKE:
                return None
            if not surface_raw and mtb not in YES_LIKE:
                ttype = _tag_low(tags, "tracktype")
                if ttype not in ("grade2", "grade3", "grade4", "grade5"):
                    return None
        included = True

    if not included:
        return None

    # 3. DIRECTIONALITY (`both|oneway|downhill_only`)
    oneway_bike = _tag_low(tags, "oneway:bicycle")
    oneway_gen = _tag_low(tags, "oneway")
    oneway_val = oneway_bike if oneway_bike else oneway_gen
    incline = _tag_low(tags, "incline")
    mtb_type = _tag_low(tags, "mtb:type")

    is_oneway = oneway_val in ("yes", "1", "true", "-1")
    reverse_geom = oneway_val == "-1"
    if mtb_type == "downhill" or (
        is_oneway and (incline in ("down", "-1") or incline.startswith("-"))
    ):
        direction = "downhill_only"
    elif is_oneway:
        direction = "oneway"
    else:
        direction = "both"

    # 4. E-BIKE LEGALITY (bool)
    ebike_allowed = False
    for ek in ("e-bike", "ebike", "electric_bicycle", "bicycle:electric", "e_bike"):
        ev = _tag_low(tags, ek)
        if ev in EBIKE_ALLOW_VALUES:
            ebike_allowed = True
            break

    name = _tag_raw(tags, "name") or _tag_raw(tags, "alt_name") or _tag_raw(tags, "ref")
    raw_net = _tag_raw(tags, "network")
    if raw_net.lower() in _RAW_OSM_NETWORK_CODES:
        raw_net = ""
    raw_rel_sys = (clean_str(rel_info.get("trailSystem")) if rel_info else None) or ""
    if raw_rel_sys.lower() in _RAW_OSM_NETWORK_CODES:
        raw_rel_sys = ""
    trail_system = (
        raw_rel_sys
        or _tag_raw(tags, "operator")
        or raw_net
        or ""
    )
    surface_clean = surface_raw if surface_raw else "unpaved"

    return {
        "name": name,
        "trailSystem": trail_system,
        "difficulty": diff,
        "difficultySource": diff_source,
        "surface": surface_clean,
        "direction": direction,
        "ebikeAllowed": ebike_allowed,
        "lengthMi": 0.0,
        "agency": "OpenStreetMap",
        "source": "osm",
        "sourceLicense": "ODbL 1.0",
        "stateCode": state_code.lower(),
        "legalNote": "Community-mapped (OSM) — verify local signage, seasonal closures & e-bike rules",
        "_reverse": reverse_geom,
        "_nps_exempt": bool(bicycle == "designated" or has_explicit_mtb_scale),
    }


def classify_ohv_way(
    tags: dict[str, str],
    rel_info: dict[str, Any] | None = None,
    state_code: str = "",
) -> dict[str, Any] | None:
    """Evaluate an OSM way against STRICT Phase 1 OHV trespass & vehicle-class gates.

    ZERO unfiltered `highway=track`! Requires explicit motorized/OHV intent and
    strictly excludes private/forestry/agricultural/permissive/customers access and
    unreviewed 2007 TIGER lines (`tiger:reviewed=no`).
    """
    # 1. STRICT HARD EXCLUSIONS
    if _tag_low(tags, "tiger:reviewed") == "no":
        return None
    if _has_golf_tag(tags):
        return None
    if _has_hazard_or_abandoned_tag(tags):
        return None
    if _is_truthy_flag(_tag_low(tags, "informal")):
        return None
    if _is_truthy_flag(_tag_low(tags, "area")) or _is_truthy_flag(_tag_low(tags, "wilderness")):
        return None

    access = _tag_low(tags, "access")
    if access in OHV_EXCLUDED_ACCESS:
        return None
    mv = _tag_low(tags, "motor_vehicle")
    if mv in OHV_EXCLUDED_ACCESS:
        return None
    veh = _tag_low(tags, "vehicle")
    if veh in OHV_EXCLUDED_ACCESS:
        return None

    highway = _tag_low(tags, "highway")
    if highway not in OHV_ALLOWED_HIGHWAYS:
        return None

    surface_raw = _tag_low(tags, "surface")
    if _is_paved_surface(surface_raw):
        return None
    if _tag_low(tags, "landuse") == "cemetery" or _tag_low(tags, "amenity") == "grave_yard":
        return None
    if _tag_low(tags, "bridge") == "boardwalk" or _tag_low(tags, "man_made") == "boardwalk":
        return None
    if _tag_low(tags, "snowmobile") in ("yes", "designated", "only") and _tag_low(tags, "atv") not in ("designated",):
        return None
    if _tag_low(tags, "seasonal") == "winter":
        return None

    # Legally excluded copyrighted/private lease systems + prohibited OHV paths (cemeteries, snowmobile, banned parks)
    combined_names = " ".join(
        filter(
            None,
            [
                _tag_raw(tags, "name"),
                _tag_raw(tags, "alt_name"),
                _tag_raw(tags, "ref"),
                _tag_raw(tags, "operator"),
                _tag_raw(tags, "network"),
                str((rel_info or {}).get("name") or ""),
                str((rel_info or {}).get("ref") or ""),
                str((rel_info or {}).get("operator") or ""),
                str((rel_info or {}).get("network") or ""),
            ],
        )
    )
    if combined_names and is_excluded_hatfield_mccoy_line(combined_names, state_code=state_code, is_ohv=True):
        return None
    primary_ohv_name = _tag_raw(tags, "name") or _tag_raw(tags, "alt_name") or str((rel_info or {}).get("name") or "")
    if is_excluded_ohv_trail(primary_ohv_name, state_code=state_code, trail_system=combined_names):
        return None

    # 2. EXPLICIT MOTORIZED / OHV INTENT (NO UNFILTERED highway=track!)
    atv = _tag_low(tags, "atv")
    ohv = _tag_low(tags, "ohv")
    moto = _tag_low(tags, "motorcycle")
    fourwd = _tag_low(tags, "4wd_only")
    utv = _tag_low(tags, "utv") or _tag_low(tags, "sxs") or _tag_low(tags, "side_by_side")
    motorcar = _tag_low(tags, "motorcar")
    rel_route = str((rel_info or {}).get("route") or "").strip().lower()

    has_atv = atv in YES_LIKE
    has_ohv = ohv in YES_LIKE
    has_utv = utv in YES_LIKE
    has_4wd = fourwd in ("yes", "recommended")
    has_moto = moto in YES_LIKE and highway in ("path", "track", "bridleway")
    has_rel = rel_route in ("atv", "4wd", "offroad", "ohv", "motorcycle")
    has_mv_desig = mv == "designated" and highway in ("path", "track")

    if not (has_atv or has_ohv or has_utv or has_4wd or has_moto or has_rel or has_mv_desig):
        return None

    # Extra guard: highway=unclassified/road requires explicit 4wd_only / atv / ohv / route=4wd|atv|offroad
    if highway in ("unclassified", "road") and not (has_4wd or has_atv or has_ohv or has_utv or has_rel):
        return None

    # 3. CLASSIFY INTO THE 5 CANONICAL `vehicleClass` VALUES
    maxwidth_in = _parse_maxwidth_inches(tags.get("maxwidth", "") or tags.get("maxwidth:physical", ""))

    if (
        (has_moto or rel_route == "motorcycle")
        and not (has_atv or has_ohv or has_utv or has_4wd or has_mv_desig or rel_route in ("atv", "4wd", "offroad", "ohv"))
        and (atv == "no" or highway == "path" or motorcar == "no")
    ):
        vehicle_class = "moto_singletrack"
    elif has_utv or (
        (has_atv or has_ohv) and maxwidth_in is not None and 50.5 < maxwidth_in <= 68.0
    ):
        vehicle_class = "utv_sxs"
    elif (has_atv or rel_route == "atv") and not has_4wd and (
        (maxwidth_in is not None and maxwidth_in <= 50.5)
        or motorcar == "no"
        or highway == "path"
        or (not has_ohv and not has_mv_desig)
    ):
        vehicle_class = "atv_50"
    elif (has_4wd or rel_route == "4wd") and not (has_atv or has_ohv or has_utv or rel_route in ("atv", "offroad", "ohv")):
        vehicle_class = "highway_4x4"
    elif has_ohv or has_mv_desig or rel_route in ("offroad", "ohv") or (has_4wd and has_atv):
        if motorcar == "no" and atv != "no":
            vehicle_class = "utv_sxs" if (maxwidth_in is not None and maxwidth_in > 50.5) else "atv_50"
        else:
            vehicle_class = "all_vehicles"
    elif has_moto:
        vehicle_class = "moto_singletrack"
    else:
        vehicle_class = "highway_4x4"

    assert vehicle_class in CANONICAL_VEHICLE_CLASSES

    route_type = "trail" if (
        highway in ("path", "bridleway")
        or vehicle_class in ("moto_singletrack", "atv_50")
    ) else "road"

    allowed_map = {
        "highway_4x4": "Full-Size 4x4 / High-Clearance Vehicles",
        "all_vehicles": "All Motorized Vehicles (4x4, SxS, ATV, Moto)",
        "utv_sxs": 'UTV / SxS (>50"), ATV, Motorcycle',
        "atv_50": 'ATV <=50", Motorcycle',
        "moto_singletrack": "Motorcycle Singletrack Only",
    }
    desig_map = {
        "highway_4x4": "OSM 4WD / High-Clearance Route",
        "all_vehicles": "OSM All-Vehicles Off-Road Route",
        "utv_sxs": 'OSM UTV / SxS (>50") Trail',
        "atv_50": 'OSM ATV (<=50") Trail',
        "moto_singletrack": "OSM Motorcycle Singletrack",
    }

    # Seasonal / datesOpen extraction
    raw_seasonal = _tag_low(tags, "seasonal")
    opening_hours = _tag_raw(tags, "opening_hours") or _tag_raw(tags, "motor_vehicle:conditional")
    dates_open = ""
    if opening_hours and len(opening_hours) <= 80:
        dates_open = opening_hours
    is_seasonal = bool(
        (raw_seasonal and raw_seasonal not in ("no", "false", "0", "yearlong", "year-round"))
        or (dates_open and dates_open.lower() not in ("24/7", "mo-su 00:00-24:00", "jan-dec"))
    )

    name = (
        _tag_raw(tags, "name")
        or _tag_raw(tags, "alt_name")
        or str((rel_info or {}).get("name") or "").strip()
    )
    route_id = _tag_raw(tags, "ref") or _tag_raw(tags, "unsigned_ref") or str((rel_info or {}).get("ref") or "").strip()
    if not name and route_id:
        name = f"Trail {route_id}" if route_type == "trail" else f"Route {route_id}"

    surface_clean = surface_raw if surface_raw else "unpaved"

    props_out = {
        "name": name,
        "routeId": route_id,
        "routeType": route_type,
        "vehicleClass": vehicle_class,
        "allowedVehicles": allowed_map[vehicle_class],
        "designation": desig_map[vehicle_class],
        "datesOpen": dates_open,
        "seasonal": is_seasonal,
        "surface": surface_clean,
        "lengthMi": 0.0,
        "agency": "OpenStreetMap",
        "source": "osm",
        "sourceLicense": "ODbL 1.0",
        "stateCode": state_code.lower(),
        "permitNote": "Community-mapped (OSM) — verify official MVUM, permits & gate signage",
    }
    return apply_state_ohv_props_legality(props_out, state_code)


def apply_state_ohv_props_legality(props: dict[str, Any], state_code: str) -> dict[str, Any]:
    """Enforce state-statutory vehicle-class rules on OSM OHV trails (W4L3-06 CT & NJ)."""
    st = (state_code or "").strip().lower()
    if st == "ct":
        # Under C.G.S. § 14-387 / CT DEEP rules, ATVs are strictly illegal on CT State Forests;
        # Pachaug Enduro & Thomaston Dam are motorcycle-only singletrack!
        if props.get("vehicleClass") in ("atv_50", "utv_sxs", "all_vehicles"):
            props = dict(props)
            props["vehicleClass"] = "moto_singletrack"
            props["routeType"] = "trail"
            props["allowedVehicles"] = "Motorcycle Singletrack Only (No ATVs — CT Law)"
            props["designation"] = "CT Motorcycle-Only Trail (OSM)"
            props["permitNote"] = "CT State Forest / USACE Moto-Only — ATVs & 4-wheelers strictly illegal on CT public lands"
    elif st == "nj":
        # Under N.J.A.C. 7:2-3.4, ATVs & unplated dirt bikes are strictly illegal on NJ State Forests;
        # Wharton SF / Pine Barrens sand roads are street-legal registered 4x4 ONLY!
        if props.get("vehicleClass") != "highway_4x4":
            props = dict(props)
            props["vehicleClass"] = "highway_4x4"
            props["routeType"] = "road"
            props["allowedVehicles"] = "Street-Legal Licensed 4x4 Only (No ATVs/Dirt Bikes)"
            props["designation"] = "NJ Street-Legal 4x4 Sand Road (N.J.A.C. 7:2-3.4)"
            props["permitNote"] = "NJ Street-Legal Registered 4x4 ONLY — ATVs & unlicensed dirt bikes strictly prohibited (N.J.A.C. 7:2-3.4)"
    return props


def classify_poi_tags(tags: dict[str, str], state_code: str = "") -> dict[str, Any] | None:
    """Evaluate OSM node/area tags for pure-ODbL `riding_destinations` POIs.

    Includes: `highway=trailhead`, `tourism=viewpoint`, `waterway=waterfall` (+ `natural=waterfall`),
    `natural=hot_spring`, `tourism=camp_site`.
    Hard-excludes private/customers/backyard access, hazard mines/adits/shafts/ruins,
    golf courses, camp pitches, and benches.
    """
    if _has_golf_tag(tags):
        return None
    if _has_hazard_or_abandoned_tag(tags):
        return None
    if _is_truthy_flag(_tag_low(tags, "indoor")) or _is_truthy_flag(_tag_low(tags, "private")):
        return None

    access = _tag_low(tags, "access")
    if access in POI_EXCLUDED_ACCESS:
        return None
    if _tag_low(tags, "tourism") == "camp_pitch" or _tag_low(tags, "camp_site") == "pitch":
        return None
    if _tag_low(tags, "amenity") in ("bench", "townhall", "courthouse", "police", "fire_station", "post_office"):
        return None
    if _tag_low(tags, "office") not in ("", "no"):
        return None
    if _tag_low(tags, "information") in ("visitor_centre", "visitor_center", "office"):
        return None
    if "residential" in tags and _tag_low(tags, "residential") not in ("", "no"):
        return None

    highway = _tag_low(tags, "highway")
    tourism = _tag_low(tags, "tourism")
    waterway = _tag_low(tags, "waterway")
    natural = _tag_low(tags, "natural")

    name = _tag_raw(tags, "name") or _tag_raw(tags, "alt_name")
    operator = _tag_raw(tags, "operator")
    desc = _tag_raw(tags, "description") or _tag_raw(tags, "note")
    name_low = name.lower()

    # Hard-exclude military bases & non-recreation offices / city halls / visitor centers / headquarters
    if _is_military_poi(tags, f"{name} {operator}".strip()):
        return None
    if name and is_excluded_admin_office_poi(name):
        return None

    category = ""
    base_score = 40
    no_ohv_upgrade = False
    no_mtb_upgrade = False

    if highway == "trailhead":
        if not name or is_generic_unnamed_poi(name):
            return None
        atv = _tag_low(tags, "atv")
        ohv = _tag_low(tags, "ohv")
        moto = _tag_low(tags, "motorcycle")
        fourwd = _tag_low(tags, "4wd_only")
        bike = _tag_low(tags, "bicycle")
        mtb = _tag_low(tags, "mtb")
        sport = _tag_low(tags, "sport")
        horse = _tag_low(tags, "horse")
        foot = _tag_low(tags, "foot")
        hiking = _tag_low(tags, "hiking")
        motor_banned = (
            _tag_low(tags, "motor_vehicle") in ("no", "private", "prohibited")
            or _tag_low(tags, "motorized") in ("no", "prohibited")
            or _tag_low(tags, "vehicle") in ("no", "private", "prohibited")
            or (atv == "no" and ohv not in YES_LIKE)
        )
        has_ohv_intent = (
            atv in YES_LIKE
            or ohv in YES_LIKE
            or fourwd == "yes"
            or moto in YES_LIKE
            or any(k in name_low for k in ("ohv", "atv", "orv", "off-road", "offroad", "staging", "4x4", "utv"))
        )
        has_mtb_intent = (
            mtb in YES_LIKE
            or bike == "designated"
            or "mtb" in sport
            or any(k in name_low for k in ("mtb", "mountain bike", "bike trail", "singletrack"))
        )
        foot_only_tagged = (
            foot in ("yes", "designated", "only")
            and not has_ohv_intent
            and (motor_banned or bike == "no" or hiking in ("yes", "designated"))
        )
        sanctuary_or_excluded_ohv = (
            motor_banned
            or foot_only_tagged
            or is_excluded_ohv_staging_poi(name, operator=operator)
            or is_nature_sanctuary_poi(name, operator)
        )
        no_ohv_upgrade = sanctuary_or_excluded_ohv or is_horse_only_trailhead(name)
        no_mtb_upgrade = (
            bike in MTB_EXCLUDED_BICYCLE
            or mtb in MTB_EXCLUDED_BICYCLE
            or is_nature_sanctuary_poi(name, operator)
            or is_horse_only_trailhead(name)
        )
        if (
            has_ohv_intent
            and not sanctuary_or_excluded_ohv
            and not is_horse_only_trailhead(name)
            and not (horse in YES_LIKE and atv not in YES_LIKE and ohv not in YES_LIKE and moto not in YES_LIKE and fourwd != "yes")
        ):
            category = "ohv_staging"
            base_score = 62
        elif (
            has_mtb_intent
            and not no_mtb_upgrade
            and not (horse in YES_LIKE and bike not in YES_LIKE and mtb not in YES_LIKE)
        ):
            category = "mtb_trailhead"
            base_score = 58
        else:
            category = "trailhead"
            base_score = 48
    elif waterway == "waterfall" or natural == "waterfall":
        category = "waterfall"
        base_score = 56
        if not name or is_generic_unnamed_poi(name):
            return None
    elif natural == "hot_spring":
        category = "hot_spring"
        base_score = 60
        if not name or is_generic_unnamed_poi(name):
            return None
        if (
            _tag_low(tags, "tourism") in ("resort", "hotel", "motel", "spa")
            or _tag_low(tags, "leisure") in ("resort", "spa", "swimming_pool")
            or _tag_low(tags, "amenity") in ("spa", "public_bath")
            or _tag_low(tags, "operator:type") in ("private", "business", "company", "commercial")
            or _tag_low(tags, "ownership") == "private"
        ):
            return None
        # W4L2-12 + #413 #1: Reject hiking trails, resorts, spas, lodges & commercial facilities mistagged natural=hot_spring
        if _OSM_HOT_SPRING_NON_NATURAL_RE.search(f"{name_low} {operator.lower()} {_tag_low(tags, 'brand')}"):
            return None
        if not desc:
            desc = "Natural hot spring — verify water temperature and public land access before entering."
    elif tourism == "camp_site":
        if not name and not operator:
            return None
        if _is_excluded_commercial_or_restricted_camp(tags, name, operator):
            return None
        category = "campground"
        base_score = 54
        if not name:
            name = f"{operator} Campground"
        if is_generic_unnamed_poi(name) or is_excluded_admin_office_poi(name):
            return None
    elif tourism == "viewpoint":
        if not name or is_generic_unnamed_poi(name):
            return None
        # W4L2-13: Reject commercial radio/TV broadcast towers mistagged tourism=viewpoint
        if _tag_low(tags, "man_made") in ("tower", "mast", "communications_tower", "water_tower"):
            return None
        if _tag_low(tags, "tower:type") in ("communication", "radio", "television", "broadcast"):
            return None
        if re.search(r"\b(?:radio|tv|television|broadcast|cell|antenna|transmitter)\s+tower\b|\b[wk][a-z]{2,4}[- ]?(?:am|fm|tv)\b", name_low):
            return None
        category = "overlook"
        base_score = 46
    else:
        return None

    fee_low = _tag_low(tags, "fee")
    has_charge = bool(_tag_raw(tags, "charge"))
    if fee_low in ("yes", "donation", "permit", "season", "interval") or has_charge:
        access_type = "public_fee"
        fee_note = "Fee or permit required (per OSM)"
    elif fee_low == "no":
        access_type = "public_free"
        fee_note = ""
    else:
        # Never stamp unverified OSM POIs with green "public_free" when fee=* is absent!
        access_type = "unknown"
        fee_note = ""

    trailer_parking = (
        _tag_low(tags, "caravans") in YES_LIKE
        or _tag_low(tags, "rv") in YES_LIKE
        or _tag_low(tags, "trailer") in YES_LIKE
        or _tag_low(tags, "hgv") in YES_LIKE
        or category == "ohv_staging"
    )
    camping = category == "campground" or _tag_low(tags, "tents") in YES_LIKE

    # Pure-OSM completeness score & anti-clutter tier (1..4)
    score = base_score
    if operator:
        score += 8
    if desc:
        score += 5
    if _tag_raw(tags, "wikidata") or _tag_raw(tags, "wikipedia"):
        score += 15
    if _tag_raw(tags, "ele"):
        score += 3
    score = max(25, min(90, score))
    tier = 1 if score >= 75 else (2 if score >= 58 else (3 if score >= 44 else 4))

    props_out: dict[str, Any] = {
        "name": name,
        "category": category,
        "categoryLabel": CANONICAL_DESTINATION_CATEGORIES.get(category, "Trailhead"),
        "accessType": access_type,
        "operator": operator,
        "description": desc,
        "agency": operator if operator else "OpenStreetMap",
        "feeNote": fee_note,
        "trailerParking": bool(trailer_parking),
        "camping": bool(camping),
        "source": "osm",
        "sourceLicense": "ODbL 1.0",
        "stateCode": state_code.lower(),
        "score": score,
        "tier": tier,
    }
    if no_ohv_upgrade:
        props_out["_no_ohv_upgrade"] = True
    if no_mtb_upgrade:
        props_out["_no_mtb_upgrade"] = True
    return props_out


# ---------------------------------------------------------------------------
# Fast 3-Sweep C++ `osmium` Streaming PBF Extractor (<500 MB RAM)
# ---------------------------------------------------------------------------


def _assemble_multipolygon(
    outer_way_ids: list[int],
    inner_way_ids: list[int],
    way_nodes: dict[int, list[int]],
    node_coords: dict[int, tuple[float, float]],
) -> Any | None:
    def _build_polys(wids: list[int]) -> list[Polygon]:
        lines: list[LineString] = []
        for wid in wids:
            nids = way_nodes.get(wid)
            if not nids:
                continue
            pts = [node_coords[nid] for nid in nids if nid in node_coords]
            if len(pts) >= 2:
                lines.append(LineString(pts))
        if not lines:
            return []
        try:
            return [p for p in polygonize(lines) if p.is_valid and not p.is_empty]
        except Exception:
            return []

    outers = _build_polys(outer_way_ids)
    if not outers:
        return None
    poly = outers[0] if len(outers) == 1 else unary_union(outers)
    if inner_way_ids:
        inners = _build_polys(inner_way_ids)
        if inners:
            try:
                poly = poly.difference(unary_union(inners))
            except Exception:
                pass
    if poly is None or poly.is_empty:
        return None
    if not poly.is_valid:
        poly = poly.buffer(0)
    return None if poly.is_empty else poly


def extract_osm_from_pbf(pbf_path: Path, *, state_code: str = "") -> dict[str, Any]:
    """Extract pure-ODbL MTB trails, OHV trails, natural POIs, and OSM Wilderness/NPS masks.

    Uses 3 C++-filtered sweeps via `osmium.FileProcessor` + `IdTracker` so even a 4.4 GiB
    regional PBF parses in ~45-90s with < 1 GB RAM (never indexes unused nodes!).
    """
    pbf_str = str(pbf_path)
    t0 = time.time()

    # --- SWEEP 1: Relations ONLY (C++ skips all nodes & ways) ---
    mtb_rel_by_way: dict[int, dict[str, Any]] = {}
    ohv_rel_by_way: dict[int, dict[str, Any]] = {}
    wilderness_rel_specs: list[tuple[list[int], list[int]]] = []
    nps_rel_specs: list[tuple[list[int], list[int]]] = []
    sp_non_ohv_rel_specs: list[tuple[list[int], list[int]]] = []
    rel_way_ids: set[int] = set()
    boundary_way_ids: set[int] = set()

    rel_proc = osmium.FileProcessor(pbf_str).with_filter(
        osmium.filter.EntityFilter(osmium.osm.RELATION)
    )
    for rel in rel_proc:
        if len(rel.tags) == 0:
            continue
        rtype = rel.tags.get("type", "")
        if rtype in ("route", "superroute"):
            route_val = (rel.tags.get("route") or "").strip().lower()
            if route_val == "mtb":
                rname = clean_str(rel.tags.get("name") or rel.tags.get("ref")) or ""
                rimba = rel.tags.get("mtb:scale:imba") or ""
                rscale = rel.tags.get("mtb:scale") or ""
                roper = clean_str(rel.tags.get("operator")) or ""
                rnet = clean_str(rel.tags.get("network")) or ""
                info = {"trailSystem": rname, "imba": rimba, "scale": rscale, "operator": roper, "network": rnet}
                for m in rel.members:
                    if m.type == "w":
                        prev = mtb_rel_by_way.get(m.ref)
                        if prev is None or (not prev.get("imba") and rimba) or (not prev.get("trailSystem") and rname):
                            mtb_rel_by_way[m.ref] = info
                        rel_way_ids.add(m.ref)
            elif route_val in ("atv", "4wd", "offroad", "ohv", "motorcycle"):
                rname = clean_str(rel.tags.get("name")) or ""
                rref = clean_str(rel.tags.get("ref")) or ""
                roper = clean_str(rel.tags.get("operator")) or ""
                rnet = clean_str(rel.tags.get("network")) or ""
                info = {"route": route_val, "name": rname, "ref": rref, "operator": roper, "network": rnet}
                for m in rel.members:
                    if m.type == "w":
                        if m.ref not in ohv_rel_by_way:
                            ohv_rel_by_way[m.ref] = info
                        rel_way_ids.add(m.ref)
        elif rtype in ("multipolygon", "boundary"):
            tags = {k: v for k, v in rel.tags}
            is_w = is_osm_wilderness_tags(tags) or is_osm_strict_no_bike_park_tags(tags)
            is_n = False if is_w else is_osm_nps_tags(tags)
            is_sp = False if (is_w or is_n) else is_osm_non_ohv_state_park_tags(tags)
            if is_w or is_n or is_sp:
                outers = [m.ref for m in rel.members if m.type == "w" and m.role in ("outer", "")]
                inners = [m.ref for m in rel.members if m.type == "w" and m.role == "inner"]
                if outers:
                    if is_w:
                        wilderness_rel_specs.append((outers, inners))
                    elif is_n:
                        nps_rel_specs.append((outers, inners))
                    else:
                        sp_non_ohv_rel_specs.append((outers, inners))
                    boundary_way_ids.update(outers)
                    boundary_way_ids.update(inners)

    t1 = time.time()
    print(
        f"[OSM] Sweep 1 (rels) {pbf_path.name} in {t1 - t0:.1f}s: "
        f"mtb_rel_ways={len(mtb_rel_by_way)} ohv_rel_ways={len(ohv_rel_by_way)} "
        f"wild_rels={len(wilderness_rel_specs)} nps_rels={len(nps_rel_specs)}",
        flush=True,
    )

    # --- SWEEP 2: Ways ONLY (C++ TagFilter + IdFilter for untagged boundary/route ways) ---
    mtb_way_recs: list[tuple[list[int], dict[str, Any]]] = []
    ohv_way_recs: list[tuple[list[int], dict[str, Any]]] = []
    poi_way_recs: list[tuple[list[int], dict[str, Any]]] = []
    wilderness_closed_ways: list[list[int]] = []
    nps_closed_ways: list[list[int]] = []
    sp_non_ohv_closed_ways: list[list[int]] = []
    boundary_way_nodes: dict[int, list[int]] = {}

    node_tracker = osmium.IdTracker()
    target_way_ids = boundary_way_ids | rel_way_ids
    seen_target_ways: set[int] = set()

    def _handle_way(w) -> None:
        wid = w.id
        if wid in target_way_ids:
            seen_target_ways.add(wid)
        tags = {k: v for k, v in w.tags} if len(w.tags) > 0 else {}
        node_refs: list[int] | None = None

        def _get_refs() -> list[int]:
            nonlocal node_refs
            if node_refs is None:
                node_refs = [n.ref for n in w.nodes]
            return node_refs

        if wid in boundary_way_ids:
            refs = _get_refs()
            if len(refs) >= 2:
                boundary_way_nodes[wid] = refs
                for nid in refs:
                    node_tracker.add_node(nid)

        if tags:
            # Standalone closed-way Wilderness or NPS polygon
            if w.is_closed() and len(w.nodes) >= 4:
                if is_osm_wilderness_tags(tags) or is_osm_strict_no_bike_park_tags(tags):
                    refs = _get_refs()
                    wilderness_closed_ways.append(refs)
                    for nid in refs:
                        node_tracker.add_node(nid)
                elif is_osm_nps_tags(tags):
                    refs = _get_refs()
                    nps_closed_ways.append(refs)
                    for nid in refs:
                        node_tracker.add_node(nid)
                elif is_osm_non_ohv_state_park_tags(tags):
                    refs = _get_refs()
                    sp_non_ohv_closed_ways.append(refs)
                    for nid in refs:
                        node_tracker.add_node(nid)

            mtb_props = classify_mtb_way(tags, mtb_rel_by_way.get(wid), state_code=state_code)
            if mtb_props is not None:
                refs = _get_refs()
                if len(refs) >= 2:
                    mtb_way_recs.append((refs, mtb_props))
                    for nid in refs:
                        node_tracker.add_node(nid)

            ohv_props = classify_ohv_way(tags, ohv_rel_by_way.get(wid), state_code=state_code)
            if ohv_props is not None:
                refs = _get_refs()
                if len(refs) >= 2:
                    ohv_way_recs.append((refs, ohv_props))
                    for nid in refs:
                        node_tracker.add_node(nid)

            # Closed-way / area POIs (campgrounds, viewpoints, waterfalls, trailheads, hot springs)
            if (
                tags.get("tourism") in ("camp_site", "viewpoint")
                or tags.get("highway") == "trailhead"
                or tags.get("waterway") == "waterfall"
                or tags.get("natural") in ("hot_spring", "waterfall")
            ):
                poi_props = classify_poi_tags(tags, state_code=state_code)
                if poi_props is not None:
                    refs = _get_refs()
                    if len(refs) >= 2:
                        poi_way_recs.append((refs, poi_props))
                        for nid in refs:
                            node_tracker.add_node(nid)

    way_proc = (
        osmium.FileProcessor(pbf_str)
        .with_filter(osmium.filter.EntityFilter(osmium.osm.WAY))
        .with_filter(osmium.filter.TagFilter(*WAY_TAG_FILTER_SPECS))
    )
    for w in way_proc:
        _handle_way(w)

    # Fetch any untagged boundary/route member ways missed by TagFilter
    missing_ways = target_way_ids - seen_target_ways
    if missing_ways:
        mw_tracker = osmium.IdTracker()
        for wid in missing_ways:
            mw_tracker.add_way(wid)
        way_proc2 = (
            osmium.FileProcessor(pbf_str)
            .with_filter(osmium.filter.EntityFilter(osmium.osm.WAY))
            .with_filter(mw_tracker.id_filter())
        )
        for w in way_proc2:
            _handle_way(w)

    t2 = time.time()
    print(
        f"[OSM] Sweep 2 (ways) {pbf_path.name} in {t2 - t1:.1f}s: "
        f"mtb_ways={len(mtb_way_recs)} ohv_ways={len(ohv_way_recs)} "
        f"poi_ways={len(poi_way_recs)} needed_nodes={len(node_tracker.node_ids())}",
        flush=True,
    )

    # --- SWEEP 3A: Needed Node Coordinates (C++ IdFilter skips 99%+ of nodes!) ---
    node_coords: dict[int, tuple[float, float]] = {}
    if len(node_tracker.node_ids()) > 0:
        coord_proc = (
            osmium.FileProcessor(pbf_str)
            .with_filter(osmium.filter.EntityFilter(osmium.osm.NODE))
            .with_filter(node_tracker.id_filter())
        )
        for n in coord_proc:
            if n.location.valid():
                node_coords[n.id] = (round(n.location.lon, 6), round(n.location.lat, 6))

    # --- SWEEP 3B: Pure-ODbL POI Nodes (C++ TagFilter skips 99.99% of nodes!) ---
    poi_features: list[dict[str, Any]] = []
    poi_tag_filter = osmium.filter.TagFilter(
        ("highway", "trailhead"),
        ("tourism", "viewpoint"),
        ("waterway", "waterfall"),
        ("natural", "waterfall"),
        ("natural", "hot_spring"),
        ("tourism", "camp_site"),
    )
    poi_proc = (
        osmium.FileProcessor(pbf_str)
        .with_filter(osmium.filter.EntityFilter(osmium.osm.NODE))
        .with_filter(poi_tag_filter)
    )
    for n in poi_proc:
        if not n.location.valid():
            continue
        tags = {k: v for k, v in n.tags}
        props = classify_poi_tags(tags, state_code=state_code)
        if props is not None:
            poi_features.append({
                "type": "Feature",
                "geometry": {"type": "Point", "coordinates": [round(n.location.lon, 6), round(n.location.lat, 6)]},
                "properties": props,
            })

    t3 = time.time()

    # --- Assemble Geometries ---
    def _build_line_features(recs: list[tuple[list[int], dict[str, Any]]]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for refs, props in recs:
            pts = [node_coords[nid] for nid in refs if nid in node_coords]
            if len(pts) < 2:
                continue
            if props.get("_reverse"):
                pts.reverse()
            ln = LineString(pts)
            b = ln.bounds
            if (b[2] - b[0]) > 20.0 or (b[3] - b[1]) > 20.0:
                continue
            gdict = mapping(ln)
            len_mi = geodesic_length_miles(gdict) or 0.0
            if len_mi < 0.01:
                continue
            props["lengthMi"] = round(len_mi, 2)
            out.append({"type": "Feature", "geometry": gdict, "properties": props})
        return out

    mtb_features = _build_line_features(mtb_way_recs)
    ohv_features = _build_line_features(ohv_way_recs)

    # Assemble area POI centroids
    for refs, props in poi_way_recs:
        pts = [node_coords[nid] for nid in refs if nid in node_coords]
        if len(pts) < 2:
            continue
        try:
            g = Polygon(pts) if (len(pts) >= 4 and pts[0] == pts[-1]) else LineString(pts)
            c = g.representative_point()
            if math.isfinite(c.x) and math.isfinite(c.y):
                poi_features.append({
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [round(c.x, 6), round(c.y, 6)]},
                    "properties": props,
                })
        except Exception:
            continue

    # Assemble OSM Wilderness & NPS polygons
    osm_wilderness_polys: list[Any] = []
    for outers, inners in wilderness_rel_specs:
        poly = _assemble_multipolygon(outers, inners, boundary_way_nodes, node_coords)
        if poly is not None:
            osm_wilderness_polys.append(poly)
    for refs in wilderness_closed_ways:
        pts = [node_coords[nid] for nid in refs if nid in node_coords]
        if len(pts) >= 4:
            try:
                p = Polygon(pts)
                if not p.is_valid:
                    p = p.buffer(0)
                if not p.is_empty:
                    osm_wilderness_polys.append(p)
            except Exception:
                pass

    osm_nps_polys: list[Any] = []
    for outers, inners in nps_rel_specs:
        poly = _assemble_multipolygon(outers, inners, boundary_way_nodes, node_coords)
        if poly is not None:
            osm_nps_polys.append(poly)
    for refs in nps_closed_ways:
        pts = [node_coords[nid] for nid in refs if nid in node_coords]
        if len(pts) >= 4:
            try:
                p = Polygon(pts)
                if not p.is_valid:
                    p = p.buffer(0)
                if not p.is_empty:
                    osm_nps_polys.append(p)
            except Exception:
                pass

    osm_sp_non_ohv_polys: list[Any] = []
    for outers, inners in sp_non_ohv_rel_specs:
        poly = _assemble_multipolygon(outers, inners, boundary_way_nodes, node_coords)
        if poly is not None:
            osm_sp_non_ohv_polys.append(poly)
    for refs in sp_non_ohv_closed_ways:
        pts = [node_coords[nid] for nid in refs if nid in node_coords]
        if len(pts) >= 4:
            try:
                p = Polygon(pts)
                if not p.is_valid:
                    p = p.buffer(0)
                if not p.is_empty:
                    osm_sp_non_ohv_polys.append(p)
            except Exception:
                pass

    t4 = time.time()
    print(
        f"[OSM] Parsed {pbf_path.name} in {t4 - t0:.1f}s "
        f"(rel={t1 - t0:.1f}s way={t2 - t1:.1f}s node={t3 - t2:.1f}s geom={t4 - t3:.1f}s): "
        f"mtb={len(mtb_features)} ohv={len(ohv_features)} pois={len(poi_features)} "
        f"osm_wild={len(osm_wilderness_polys)} osm_nps={len(osm_nps_polys)} osm_sp={len(osm_sp_non_ohv_polys)}",
        flush=True,
    )

    return {
        "mtb_trails": mtb_features,
        "ohv_trails": ohv_features,
        "riding_destinations": poi_features,
        "osm_wilderness_polys": osm_wilderness_polys,
        "osm_nps_polys": osm_nps_polys,
        "osm_non_ohv_state_park_polys": osm_sp_non_ohv_polys,
    }


# ---------------------------------------------------------------------------
# Spatial Masks (NWPS + OSM Wilderness + Non-Designated NPS) & Trailhead Refinement
# ---------------------------------------------------------------------------


def _strip_internal_props(props: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in props.items() if not k.startswith("_")}


def apply_spatial_masks(
    mtb_features: list[dict[str, Any]],
    ohv_features: list[dict[str, Any]],
    poi_features: list[dict[str, Any]],
    *,
    wilderness_polys: list[Any],
    nps_polys: list[Any],
    non_ohv_state_park_polys: list[Any] = (),
    min_length_mi: float = 0.01,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    """Spatially clip/exclude MTB & OHV trails inside Wilderness, non-designated NPS, and non-OHV State Park polygons."""
    w_tree = STRtree(wilderness_polys) if wilderness_polys else None
    n_tree = STRtree(nps_polys) if nps_polys else None
    sp_polys = list(non_ohv_state_park_polys or ())
    sp_tree = STRtree(sp_polys) if sp_polys else None

    clean_mtb: list[dict[str, Any]] = []
    for feat in mtb_features:
        props = feat.get("properties")
        if not props:
            continue
        nps_exempt = bool(props.get("_nps_exempt"))
        g = shape(feat["geometry"])
        if w_tree is not None:
            g = clip_out_wilderness_line(g, wilderness_polys, w_tree, min_length_mi=min_length_mi)
            if g is None:
                continue
        if n_tree is not None and not nps_exempt:
            g = clip_out_wilderness_line(g, nps_polys, n_tree, min_length_mi=min_length_mi)
            if g is None:
                continue
        gdict = mapping(g)
        lmi = geodesic_length_miles(gdict) or 0.0
        if lmi < min_length_mi:
            continue
        out_p = _strip_internal_props(props)
        out_p["lengthMi"] = round(lmi, 2)
        clean_mtb.append({"type": "Feature", "geometry": gdict, "properties": out_p})

    clean_ohv: list[dict[str, Any]] = []
    for feat in ohv_features:
        props = feat["properties"]
        g = shape(feat["geometry"])
        if w_tree is not None:
            g = clip_out_wilderness_line(g, wilderness_polys, w_tree, min_length_mi=min_length_mi)
            if g is None:
                continue
        # Unlicensed OHV (ATV/SxS/Moto/All-Vehicles) prohibited inside National Parks & non-OHV State Parks
        if n_tree is not None and props.get("vehicleClass") != "highway_4x4":
            g = clip_out_wilderness_line(g, nps_polys, n_tree, min_length_mi=min_length_mi)
            if g is None:
                continue
        if sp_tree is not None:
            g = clip_out_wilderness_line(g, sp_polys, sp_tree, min_length_mi=min_length_mi)
            if g is None:
                continue
        gdict = mapping(g)
        lmi = geodesic_length_miles(gdict) or 0.0
        if lmi < min_length_mi:
            continue
        out_p = _strip_internal_props(props)
        out_p["lengthMi"] = round(lmi, 2)
        clean_ohv.append({"type": "Feature", "geometry": gdict, "properties": out_p})

    clean_pois: list[dict[str, Any]] = []
    for feat in poi_features:
        props = dict(feat["properties"])
        pt = shape(feat["geometry"])
        in_wild = bool(w_tree is not None and point_in_wilderness(pt, wilderness_polys, w_tree))
        in_nps = bool(n_tree is not None and point_in_wilderness(pt, nps_polys, n_tree))
        in_sp = bool(sp_tree is not None and point_in_wilderness(pt, sp_polys, sp_tree))
        if props.get("category") == "ohv_staging" and (in_wild or in_nps or in_sp):
            continue
        if props.get("category") == "mtb_trailhead" and (in_wild or is_horse_only_trailhead(str(props.get("name") or ""))):
            props["category"] = "trailhead"
            props["categoryLabel"] = "Trailhead"
        no_ohv_upgrade = bool(props.get("_no_ohv_upgrade"))
        no_mtb_upgrade = bool(props.get("_no_mtb_upgrade"))
        out_p = _strip_internal_props(props)
        if in_nps:
            out_p["_in_nps"] = True
        if in_wild:
            out_p["_in_wild"] = True
        if no_ohv_upgrade:
            out_p["_no_ohv_upgrade"] = True
        if no_mtb_upgrade:
            out_p["_no_mtb_upgrade"] = True
        clean_pois.append({
            "type": "Feature",
            "geometry": feat["geometry"],
            "properties": out_p,
        })

    return clean_mtb, clean_ohv, clean_pois


def enrich_and_dedupe_pois(
    poi_features: list[dict[str, Any]],
    mtb_features: list[dict[str, Any]],
    ohv_features: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Pure OSM-to-OSM trailhead classification refinement & near-duplicate POI cleanup."""
    mtb_geoms = [shape(f["geometry"]) for f in mtb_features]
    ohv_geoms = [shape(f["geometry"]) for f in ohv_features]
    mtb_tree = STRtree(mtb_geoms) if mtb_geoms else None
    ohv_tree = STRtree(ohv_geoms) if ohv_geoms else None

    seen: set[tuple[str, str, int, int]] = set()
    out: list[dict[str, Any]] = []

    for feat in poi_features:
        props = dict(feat["properties"])
        in_nps = bool(props.pop("_in_nps", False))
        in_wild = bool(props.pop("_in_wild", False))
        no_ohv_upgrade = bool(props.pop("_no_ohv_upgrade", False))
        no_mtb_upgrade = bool(props.pop("_no_mtb_upgrade", False))
        props = _strip_internal_props(props)
        coords = feat["geometry"]["coordinates"]
        lon, lat = float(coords[0]), float(coords[1])
        pname = str(props.get("name") or "")
        op_name = str(props.get("operator") or "")

        if is_generic_unnamed_poi(pname) or is_excluded_admin_office_poi(pname):
            continue

        if props.get("category") == "trailhead":
            probe = Point(lon, lat).buffer(0.002)  # ~200m
            near_ohv = bool(ohv_tree is not None and len(ohv_tree.query(probe)) > 0)
            near_mtb = bool(mtb_tree is not None and len(mtb_tree.query(probe)) > 0)
            if (
                near_ohv
                and not near_mtb
                and not in_wild
                and not in_nps
                and not no_ohv_upgrade
                and not is_excluded_ohv_staging_poi(pname, operator=op_name)
                and not is_nature_sanctuary_poi(pname, op_name)
                and not is_horse_only_trailhead(pname)
            ):
                props["category"] = "ohv_staging"
                props["categoryLabel"] = "OHV Staging"
                props["trailerParking"] = True
                props["score"] = min(90, int(props.get("score", 50)) + 10)
            elif (
                near_mtb
                and not in_wild
                and not in_nps
                and not no_mtb_upgrade
                and not is_nature_sanctuary_poi(pname, op_name)
                and not is_horse_only_trailhead(pname)
            ):
                props["category"] = "mtb_trailhead"
                props["categoryLabel"] = "MTB Trailhead"
                props["score"] = min(90, int(props.get("score", 50)) + 8)
            sc = int(props.get("score", 48))
            props["tier"] = 1 if sc >= 75 else (2 if sc >= 58 else (3 if sc >= 44 else 4))

        # Dedupe node + closed-way duplicate OSM entries (~100m grid)
        dkey = (
            pname.strip().lower(),
            props.get("category", ""),
            int(round(lat * 1000)),
            int(round(lon * 1000)),
        )
        if dkey in seen:
            continue
        seen.add(dkey)
        out.append({"type": "Feature", "geometry": feat["geometry"], "properties": props})

    return out


# ---------------------------------------------------------------------------
# Search Rows & Coverage Tier Helpers
# ---------------------------------------------------------------------------


def build_osm_search_rows(
    mtb_features: list[dict[str, Any]],
    ohv_features: list[dict[str, Any]],
    poi_features: list[dict[str, Any]],
) -> list[tuple[str, str, str, float, float]]:
    """Build `(title, subtitle, kind, lat, lon)` rows for `{st}_trails_osm_search.db`."""
    rows: list[tuple[str, str, str, float, float]] = []

    diff_labels = {
        "green": "Green (Easy)",
        "blue": "Blue (Intermediate)",
        "black": "Black (Advanced)",
        "double_black": "Double-Black (Expert)",
        "unrated": "Bike-Legal (Unrated)",
    }
    vc_labels = {
        "highway_4x4": "4x4 / Overland",
        "all_vehicles": "All-Vehicles OHV",
        "utv_sxs": 'UTV / SxS (>50")',
        "atv_50": '50" ATV Trail',
        "moto_singletrack": "Moto Singletrack",
    }

    # Aggregate named MTB trails by (name_lower, trailSystem_lower) using length-weighted dominant difficulty
    mtb_groups: dict[tuple[str, str], dict[str, Any]] = {}
    for feat in mtb_features:
        p = feat["properties"]
        name = clean_str(p.get("name"))
        if not name or len(name) < 2:
            continue
        sys_name = clean_str(p.get("trailSystem")) or ""
        gkey = (name.lower(), sys_name.lower())
        shp = shape(feat["geometry"])
        pt = shp.representative_point()
        lmi = float(p.get("lengthMi") or 0.0)
        dval = str(p.get("difficulty") or "unrated")
        entry = mtb_groups.get(gkey)
        if entry is None:
            entry = {
                "name": name,
                "sys": sys_name,
                "diff_len": {},
                "len": lmi,
                "lat": pt.y,
                "lon": pt.x,
                "max_seg": lmi,
            }
            mtb_groups[gkey] = entry
        else:
            entry["len"] += lmi
            if lmi > entry["max_seg"]:
                entry["max_seg"] = lmi
                entry["lat"] = pt.y
                entry["lon"] = pt.x
        if dval != "unrated":
            entry["diff_len"][dval] = entry["diff_len"].get(dval, 0.0) + max(lmi, 0.01)

    for g in mtb_groups.values():
        dom_diff = max(g["diff_len"].items(), key=lambda kv: kv[1])[0] if g["diff_len"] else "unrated"
        parts = [diff_labels.get(dom_diff, "Bike-Legal (Unrated)")]
        if g["sys"] and g["sys"].lower() != g["name"].lower():
            parts.append(g["sys"])
        if g["len"] >= 0.05:
            parts.append(f"{g['len']:.1f} mi")
        parts.append("OSM")
        rows.append((g["name"], " • ".join(parts), "MTB_TRAIL", g["lat"], g["lon"]))

    # Aggregate named OHV trails by (name_lower, vehicleClass)
    ohv_groups: dict[tuple[str, str], dict[str, Any]] = {}
    for feat in ohv_features:
        p = feat["properties"]
        name = clean_str(p.get("name"))
        if not name or len(name) < 2:
            continue
        vc = p.get("vehicleClass", "all_vehicles")
        gkey = (name.lower(), vc)
        shp = shape(feat["geometry"])
        pt = shp.representative_point()
        lmi = float(p.get("lengthMi") or 0.0)
        entry = ohv_groups.get(gkey)
        if entry is None:
            ohv_groups[gkey] = {
                "name": name,
                "vc": vc,
                "len": lmi,
                "lat": pt.y,
                "lon": pt.x,
                "max_seg": lmi,
            }
        else:
            entry["len"] += lmi
            if lmi > entry["max_seg"]:
                entry["max_seg"] = lmi
                entry["lat"] = pt.y
                entry["lon"] = pt.x

    for g in ohv_groups.values():
        parts = [vc_labels.get(g["vc"], "OHV Route")]
        if g["len"] >= 0.05:
            parts.append(f"{g['len']:.1f} mi")
        parts.append("OSM")
        rows.append((g["name"], " • ".join(parts), "OHV_TRAIL", g["lat"], g["lon"]))

    # Named Pure-ODbL Riding Destinations
    for feat in poi_features:
        p = feat["properties"]
        name = clean_str(p.get("name"))
        if not name or len(name) < 2:
            continue
        cat = p.get("category", "trailhead")
        kind = CATEGORY_TO_SEARCH_KIND.get(cat, "TRAILHEAD")
        cat_label = p.get("categoryLabel") or CANONICAL_DESTINATION_CATEGORIES.get(cat, "Trailhead")
        op = clean_str(p.get("operator"))
        parts = [cat_label]
        if op and op.lower() != name.lower():
            parts.append(op)
        parts.append("OSM")
        lon, lat = feat["geometry"]["coordinates"]
        rows.append((name, " • ".join(parts), kind, float(lat), float(lon)))

    return rows


def compute_mtb_tier(state_code: str, mtb_segments: int, mtb_rated_segments: int) -> str:
    """Return calibrated `mtbTier` (`A|B|C`) aligned with Feasibility Study Section 3."""
    st = state_code.strip().lower()
    if st in STATE_COVERAGE_TIERS:
        tier = STATE_COVERAGE_TIERS[st]["mtbTier"]
        if tier in ("A", "B", "C"):
            return tier
    if mtb_rated_segments >= 800 or (mtb_rated_segments >= 400 and mtb_segments >= 1500):
        return "A"
    if mtb_rated_segments >= 100 or mtb_segments >= 300:
        return "B"
    return "C"


# ---------------------------------------------------------------------------
# Per-State Build, Validate, Upload & Stats Writer
# ---------------------------------------------------------------------------


def build_state_osm_pack(
    state_code: str,
    mtb_features: list[dict[str, Any]],
    ohv_features: list[dict[str, Any]],
    poi_features: list[dict[str, Any]],
    *,
    wilderness_polys: list[Any],
    nps_polys: list[Any],
    non_ohv_state_park_polys: list[Any] = (),
    state_geom: Any | None = None,
    fallback_bbox: list[float] | None = None,
    out_dir: Path = DEFAULT_OSM_WORK_DIR / "out",
    stats_dir: Path = DEFAULT_STATS_DIR,
    upload: bool = True,
    delete_local_after_upload: bool = True,
    r2_client=None,
) -> dict[str, Any]:
    """Spatially mask, compile PMTiles + FTS5 search DB, validate, upload to R2, and write stats JSON."""
    st = state_code.strip().lower()
    out_dir = Path(out_dir) / st
    out_dir.mkdir(parents=True, exist_ok=True)
    ensure_free_disk(out_dir, min_free_gb=MIN_SAFE_FREE_GB, context=f"osm build {st}")

    t0 = time.time()
    # Defense-in-depth state-specific exclusions (covers regional PBF extraction where state_code="")
    if st == "wv":
        mtb_features = [
            f for f in mtb_features
            if not is_excluded_hatfield_mccoy_line(
                f"{f['properties'].get('name', '')} {f['properties'].get('trailSystem', '')} {f['properties'].get('agency', '')}",
                state_code="wv",
                is_ohv=False,
            )
        ]
        ohv_features = [
            f for f in ohv_features
            if not is_excluded_hatfield_mccoy_line(
                f"{f['properties'].get('name', '')} {f['properties'].get('trailSystem', '')} {f['properties'].get('agency', '')}",
                state_code="wv",
                is_ohv=True,
            )
        ]
    mtb_features = [
        f for f in mtb_features
        if not is_excluded_mtb_trail(
            str(f["properties"].get("name") or ""),
            str(f["properties"].get("trailSystem") or ""),
            is_bike_managed=(f["properties"].get("difficulty", "unrated") != "unrated"),
        )
    ]
    ohv_features = [
        f for f in ohv_features
        if not is_excluded_ohv_trail(
            str(f["properties"].get("name") or ""),
            state_code=st,
            trail_system=str(f["properties"].get("trailSystem") or ""),
        )
    ]
    # W4L2-09: Drop KY Turkey Bay OHV Area motorized trails & Wranglers horse trails from mtb_trails
    if st == "ky":
        filtered_ky_mtb = []
        for f in mtb_features:
            sb = shape(f["geometry"]).bounds
            if sb[1] >= 36.71 and sb[3] <= 36.81 and sb[0] >= -88.12 and sb[2] <= -88.005:
                continue
            filtered_ky_mtb.append(f)
        mtb_features = filtered_ky_mtb
    # W4L3-06: Drop Worthington SF / Delaware Water Gap OHV leaks in NW NJ & apply state OHV legality
    if st == "nj":
        filtered_nj = []
        for f in ohv_features:
            sb = shape(f["geometry"]).bounds
            if sb[1] >= 40.95 and sb[2] <= -74.82:
                continue
            filtered_nj.append(f)
        ohv_features = filtered_nj
    for f in ohv_features:
        f["properties"] = apply_state_ohv_props_legality(f["properties"], st)

    # Stamp stateCode cleanly on every feature copy
    for f in mtb_features:
        f["properties"]["stateCode"] = st
    for f in ohv_features:
        f["properties"]["stateCode"] = st
    for f in poi_features:
        f["properties"]["stateCode"] = st

    # Enforce strict exact state polygon containment (+ HI closed NW islands / Nihoa NWR guard)
    # on ALL layers (MVT + search DB) so Geofabrik/osm.fr border buffers never leak Canada or neighbor states!
    if st == "hi":
        poi_features = [
            f for f in poi_features
            if not is_in_hi_closed_nw_islands(
                float(f["geometry"]["coordinates"][1]),
                float(f["geometry"]["coordinates"][0]),
            )
        ]

    if state_geom is not None:
        st_prep = prep(state_geom)

        def _clip_lines_to_state(feats: list[dict[str, Any]]) -> list[dict[str, Any]]:
            kept: list[dict[str, Any]] = []
            for ft in feats:
                try:
                    shp = shape(ft["geometry"])
                except Exception:
                    continue
                if not st_prep.intersects(shp):
                    continue
                if st_prep.covers(shp):
                    kept.append(ft)
                    continue
                try:
                    inter = shp.intersection(state_geom)
                except Exception:
                    continue
                if inter.is_empty:
                    continue
                lines: list[LineString] = []
                if inter.geom_type == "LineString" and len(inter.coords) >= 2:
                    lines = [inter]
                elif inter.geom_type == "MultiLineString":
                    lines = [ln for ln in inter.geoms if not ln.is_empty and len(ln.coords) >= 2]
                elif inter.geom_type == "GeometryCollection":
                    for sub in inter.geoms:
                        if sub.geom_type == "LineString" and not sub.is_empty and len(sub.coords) >= 2:
                            lines.append(sub)
                        elif sub.geom_type == "MultiLineString":
                            lines.extend(ln for ln in sub.geoms if not ln.is_empty and len(ln.coords) >= 2)
                if not lines:
                    continue
                clipped = lines[0] if len(lines) == 1 else MultiLineString(lines)
                gdict = mapping(clipped)
                lmi = geodesic_length_miles(gdict) or 0.0
                if lmi < 0.01:
                    continue
                np = dict(ft["properties"])
                np["lengthMi"] = round(lmi, 2)
                kept.append({"type": "Feature", "geometry": gdict, "properties": np})
            return kept

        mtb_features = _clip_lines_to_state(mtb_features)
        ohv_features = _clip_lines_to_state(ohv_features)
        poi_features = [
            f for f in poi_features
            if st_prep.intersects(Point(float(f["geometry"]["coordinates"][0]), float(f["geometry"]["coordinates"][1])))
        ]

    clean_mtb, clean_ohv, clean_pois = apply_spatial_masks(
        mtb_features,
        ohv_features,
        poi_features,
        wilderness_polys=wilderness_polys,
        nps_polys=nps_polys,
        non_ohv_state_park_polys=non_ohv_state_park_polys,
    )
    clean_pois = enrich_and_dedupe_pois(clean_pois, clean_mtb, clean_ohv)

    pmtiles_path = out_dir / f"{st}_trails_osm.pmtiles"
    db_path = out_dir / f"{st}_trails_osm_search.db"

    compile_info = compile_trails_pmtiles(
        {
            "mtb_trails": clean_mtb,
            "ohv_trails": clean_ohv,
            "riding_destinations": clean_pois,
        },
        pmtiles_path,
        min_zoom=7,
        max_zoom=14,
        fallback_bbox=fallback_bbox,
        min_free_gb=MIN_SAFE_FREE_GB,
        work_dir=out_dir,
    )

    search_rows = build_osm_search_rows(clean_mtb, clean_ohv, clean_pois)
    db_info = write_trails_search_db(db_path, search_rows, state_geom=state_geom)

    # Local header & integrity sanity validation
    pm_size = pmtiles_path.stat().st_size
    db_size = db_path.stat().st_size
    pm_sha = r2_sync.compute_sha256(pmtiles_path)
    db_sha = r2_sync.compute_sha256(db_path)

    if upload:
        s3 = r2_client or r2_sync.create_r2_client()
        up_pm = upload_to_state_r2(
            pmtiles_path,
            st,
            filename=pmtiles_path.name,
            verify_pmtiles=True,
            delete_local=delete_local_after_upload,
            client=s3,
        )
        up_db = upload_to_state_r2(
            db_path,
            st,
            filename=db_path.name,
            verify_pmtiles=False,
            delete_local=delete_local_after_upload,
            client=s3,
        )
        pm_size, pm_sha = up_pm["sizeBytes"], up_pm["sha256"]
        db_size, db_sha = up_db["sizeBytes"], up_db["sha256"]
        if delete_local_after_upload:
            shutil.rmtree(out_dir, ignore_errors=True)

    rated_count = sum(1 for f in clean_mtb if f["properties"].get("difficulty", "unrated") != "unrated")
    mtb_tier = compute_mtb_tier(st, len(clean_mtb), rated_count)

    stats_payload = {
        "state": st,
        "pmtiles": {
            "name": f"{st}_trails_osm.pmtiles",
            "sizeBytes": pm_size,
            "sha256": pm_sha,
        },
        "searchDb": {
            "name": f"{st}_trails_osm_search.db",
            "sizeBytes": db_size,
            "sha256": db_sha,
        },
        "mtbSegments": len(clean_mtb),
        "mtbRatedSegments": rated_count,
        "ohvSegments": len(clean_ohv),
        "destinationCount": len(clean_pois),
        "mtbTier": mtb_tier,
    }
    write_state_stats_json(stats_dir, st, "osm", stats_payload)

    elapsed = time.time() - t0
    print(
        f"[OSM:{st.upper()}] DONE in {elapsed:.1f}s | "
        f"mtb={len(clean_mtb)} (rated={rated_count}, tier={mtb_tier}) "
        f"ohv={len(clean_ohv)} pois={len(clean_pois)} search={db_info['totalRows']} | "
        f"pm={pm_size/1048576:.2f}MiB db={db_size/1024:.1f}KiB tiles={compile_info.get('tiles_written')} "
        f"free={get_free_disk_gb(PROJECT_ROOT):.1f}GiB",
        flush=True,
    )
    return stats_payload


# ---------------------------------------------------------------------------
# Disk-Safe Streaming Downloader (Geofabrik + osm.fr)
# ---------------------------------------------------------------------------


def download_pbf_stream(
    url: str,
    dest: Path,
    *,
    min_free_gb: float = MIN_SAFE_FREE_GB,
    max_retries: int = 5,
    timeout_sec: int = 60,
) -> Path:
    """Resumable streaming PBF download with strict disk-space checks."""
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    ensure_free_disk(dest.parent, min_free_gb=min_free_gb, context=f"pre-download {dest.name}")

    part = dest.with_suffix(dest.suffix + ".part")
    headers_base = {"User-Agent": USER_AGENT}

    # Check expected size & Range support via HEAD
    expected_len: int | None = None
    accept_ranges = False
    try:
        hr = requests.head(url, headers=headers_base, timeout=20, allow_redirects=True)
        if hr.status_code == 200:
            if hr.headers.get("Content-Length", "").isdigit():
                expected_len = int(hr.headers["Content-Length"])
            accept_ranges = hr.headers.get("Accept-Ranges", "").lower() == "bytes"
    except Exception:
        pass

    if dest.exists() and (expected_len is None or dest.stat().st_size == expected_len) and dest.stat().st_size > 100_000:
        print(f"[DL] Reusing complete {dest.name} ({dest.stat().st_size/1048576:.1f} MiB)", flush=True)
        return dest

    if expected_len is not None:
        free_gb = get_free_disk_gb(dest.parent)
        needed_gb = expected_len / (1024.0 ** 3)
        if free_gb - needed_gb < min_free_gb:
            raise RuntimeError(
                f"Insufficient disk space for {dest.name}: free={free_gb:.2f}GiB, "
                f"need={needed_gb:.2f}GiB, floor={min_free_gb:.1f}GiB"
            )

    # Parallel Range download for bandwidth-throttled hosts (Geofabrik per-connection cap)
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    if host.endswith("geofabrik.de") and accept_ranges and expected_len and expected_len > 8 * 1024 * 1024:
        t0 = time.time()
        chunk_size = 8 * 1024 * 1024
        ranges: list[tuple[int, int, int]] = []
        idx = 0
        pos = 0
        while pos < expected_len:
            end = min(expected_len - 1, pos + chunk_size - 1)
            ranges.append((idx, pos, end))
            idx += 1
            pos = end + 1

        chunk_dir = dest.parent / f".chunks_{dest.stem}"
        chunk_dir.mkdir(parents=True, exist_ok=True)
        try:
            def _dl_chunk(spec: tuple[int, int, int]) -> int:
                cidx, a, b = spec
                cpath = chunk_dir / f"{cidx:05d}.bin"
                need = b - a + 1
                if cpath.exists() and cpath.stat().st_size == need:
                    return need
                for att in range(max_retries):
                    try:
                        hdrs = {**headers_base, "Range": f"bytes={a}-{b}"}
                        with requests.get(url, headers=hdrs, stream=True, timeout=timeout_sec) as r:
                            if r.status_code != 206:
                                raise RuntimeError(f"Expected 206, got {r.status_code}")
                            with cpath.open("wb") as fh:
                                for blk in r.iter_content(chunk_size=262144):
                                    if blk:
                                        fh.write(blk)
                        if cpath.stat().st_size != need:
                            raise RuntimeError(f"Short chunk {cidx}: {cpath.stat().st_size} != {need}")
                        return need
                    except Exception:
                        if att + 1 >= max_retries:
                            raise
                        time.sleep(1.5 * (att + 1))
                raise RuntimeError(f"Chunk {cidx} failed")

            done_bytes = 0
            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as ex:
                futs = [ex.submit(_dl_chunk, sp) for sp in ranges]
                for fut in concurrent.futures.as_completed(futs):
                    done_bytes += fut.result()
                    dt = max(time.time() - t0, 0.1)
                    print(
                        f"[DL:6x] {dest.name}: {done_bytes/1048576:.1f}/{expected_len/1048576:.1f} MiB "
                        f"({100.0*done_bytes/expected_len:.1f}%) @ {(done_bytes/1048576)/dt:.2f} MiB/s",
                        flush=True,
                    )
            with part.open("wb") as out_fh:
                for cidx, _, _ in ranges:
                    with (chunk_dir / f"{cidx:05d}.bin").open("rb") as in_fh:
                        shutil.copyfileobj(in_fh, out_fh, length=1024 * 1024)
            os.replace(part, dest)
            dt = max(time.time() - t0, 0.01)
            print(
                f"[DL:6x] Finished {dest.name}: {expected_len/1048576:.1f} MiB in {dt:.1f}s "
                f"({(expected_len/1048576)/dt:.2f} MiB/s)",
                flush=True,
            )
            return dest
        finally:
            shutil.rmtree(chunk_dir, ignore_errors=True)

    t0 = time.time()
    for attempt in range(max_retries):
        existing = part.stat().st_size if part.exists() else 0
        req_headers = dict(headers_base)
        mode = "wb"
        if existing > 0 and (expected_len is None or existing < expected_len):
            req_headers["Range"] = f"bytes={existing}-"
            mode = "ab"
        try:
            with requests.get(url, headers=req_headers, stream=True, timeout=timeout_sec) as resp:
                if resp.status_code == 416 and expected_len and existing == expected_len:
                    os.replace(part, dest)
                    return dest
                if resp.status_code not in (200, 206):
                    raise RuntimeError(f"HTTP {resp.status_code} for {url}")
                if resp.status_code == 200 and existing > 0:
                    mode = "wb"
                    existing = 0
                written = existing
                last_log = time.time()
                next_disk_check = written + 128 * 1024 * 1024
                with part.open(mode) as fh:
                    for chunk in resp.iter_content(chunk_size=1024 * 1024):
                        if not chunk:
                            continue
                        fh.write(chunk)
                        written += len(chunk)
                        if written >= next_disk_check:
                            ensure_free_disk(dest.parent, min_free_gb=min_free_gb, context=f"dl {dest.name}")
                            next_disk_check = written + 128 * 1024 * 1024
                        now = time.time()
                        if now - last_log >= 20.0:
                            mb_s = (written - existing) / 1048576.0 / max(now - t0, 0.1)
                            pct = f"{100.0 * written / expected_len:.1f}%" if expected_len else "?"
                            print(
                                f"[DL] {dest.name}: {written/1048576:.1f} MiB ({pct}) @ {mb_s:.2f} MiB/s",
                                flush=True,
                            )
                            last_log = now
            if expected_len and part.stat().st_size != expected_len:
                raise RuntimeError(
                    f"Incomplete download {dest.name}: got {part.stat().st_size} != expected {expected_len}"
                )
            os.replace(part, dest)
            dt = max(time.time() - t0, 0.01)
            sz_mb = dest.stat().st_size / 1048576.0
            print(f"[DL] Finished {dest.name}: {sz_mb:.1f} MiB in {dt:.1f}s ({sz_mb/dt:.2f} MiB/s)", flush=True)
            return dest
        except Exception as exc:
            print(f"[DL] Attempt {attempt+1}/{max_retries} failed for {dest.name}: {exc}", flush=True)
            if attempt + 1 >= max_retries:
                part.unlink(missing_ok=True)
                raise
            time.sleep(2.0 * (attempt + 1))

    raise RuntimeError(f"Failed downloading {url}")


# ---------------------------------------------------------------------------
# Multi-State Regional & Single-State Geofabrik Pipelines
# ---------------------------------------------------------------------------


def _clip_polys_to_bbox(polys: list[Any], bbox: list[float]) -> list[Any]:
    if not polys:
        return []
    bw, bs, be, bn = bbox
    out = []
    for p in polys:
        b = p.bounds
        if b[2] >= bw and b[0] <= be and b[3] >= bs and b[1] <= bn:
            out.append(p)
    return out


def _route_features_to_states(
    extracted: dict[str, Any],
    target_states: tuple[str, ...],
    state_polys: dict[str, dict[str, Any]],
) -> dict[str, dict[str, list[dict[str, Any]]]]:
    """Assign extracted regional features cleanly into per-state buckets using EXACT TIGER state polys."""
    routed: dict[str, dict[str, list[dict[str, Any]]]] = {
        st: {"mtb_trails": [], "ohv_trails": [], "riding_destinations": []}
        for st in target_states
    }
    st_list = [st for st in target_states if st in state_polys]
    st_geoms = [state_polys[st]["geom"] for st in st_list]
    st_preps = [prep(g) for g in st_geoms]
    st_tree = STRtree(st_geoms)

    for layer_key in ("mtb_trails", "ohv_trails", "riding_destinations"):
        for feat in extracted[layer_key]:
            shp = shape(feat["geometry"])
            hits = st_tree.query(shp)
            for idx in hits:
                i = int(idx)
                if st_preps[i].intersects(shp):
                    st = st_list[i]
                    routed[st][layer_key].append({
                        "type": "Feature",
                        "geometry": feat["geometry"],
                        "properties": dict(feat["properties"]),
                    })
    return routed


def process_single_state_geofabrik(
    state_code: str,
    *,
    state_polys: dict[str, dict[str, Any]],
    nwps_wilderness: list[Any],
    work_dir: Path = DEFAULT_OSM_WORK_DIR,
    stats_dir: Path = DEFAULT_STATS_DIR,
    upload: bool = True,
    resume: bool = True,
    r2_client=None,
) -> dict[str, Any]:
    """Download single-state Geofabrik `.osm.pbf`, build, verify, upload, and delete PBF immediately."""
    st = state_code.strip().lower()
    stats_file = Path(stats_dir) / f"{st}_osm.json"
    if resume and stats_file.exists():
        existing = json.loads(stats_file.read_text(encoding="utf-8"))
        print(f"[OSM:{st.upper()}] Resume skip (already in {stats_file.name})", flush=True)
        return existing

    slug = GEOFABRIK_STATE_SLUGS[st]
    url = f"https://download.geofabrik.de/north-america/us/{slug}-latest.osm.pbf"
    pbf_path = Path(work_dir) / "pbf" / f"{slug}-latest.osm.pbf"

    try:
        download_pbf_stream(url, pbf_path)
        extracted = extract_osm_from_pbf(pbf_path, state_code=st)
    finally:
        # Delete PBF immediately once parsed into memory!
        pbf_path.unlink(missing_ok=True)
        pbf_path.with_suffix(pbf_path.suffix + ".part").unlink(missing_ok=True)

    st_info = state_polys[st]
    bbox = st_info["bbox"]
    w_polys = _clip_polys_to_bbox(nwps_wilderness, bbox) + _clip_polys_to_bbox(extracted["osm_wilderness_polys"], bbox)
    n_polys = _clip_polys_to_bbox(extracted["osm_nps_polys"], bbox)
    sp_polys = _clip_polys_to_bbox(extracted.get("osm_non_ohv_state_park_polys") or [], bbox)

    return build_state_osm_pack(
        st,
        extracted["mtb_trails"],
        extracted["ohv_trails"],
        extracted["riding_destinations"],
        wilderness_polys=w_polys,
        nps_polys=n_polys,
        non_ohv_state_park_polys=sp_polys,
        state_geom=st_info["geom"],
        fallback_bbox=bbox,
        out_dir=Path(work_dir) / "out",
        stats_dir=stats_dir,
        upload=upload,
        delete_local_after_upload=True,
        r2_client=r2_client,
    )


def process_region_osm_fr(
    region_name: str,
    *,
    state_polys: dict[str, dict[str, Any]],
    nwps_wilderness: list[Any],
    work_dir: Path = DEFAULT_OSM_WORK_DIR,
    stats_dir: Path = DEFAULT_STATS_DIR,
    upload: bool = True,
    resume: bool = True,
    max_workers: int = 3,
    only_states: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Download ONE `osm.fr` regional PBF, parse once, build+upload all states in region, delete PBF."""
    spec = OSM_FR_REGIONS[region_name]
    all_reg_states: tuple[str, ...] = spec["states"]
    target_states = tuple(
        st for st in all_reg_states
        if (only_states is None or st in only_states)
        and not (resume and (Path(stats_dir) / f"{st}_osm.json").exists())
    )
    if not target_states:
        print(f"[OSM:{region_name}] All states already complete (resume=True)", flush=True)
        return [
            json.loads((Path(stats_dir) / f"{st}_osm.json").read_text(encoding="utf-8"))
            for st in all_reg_states
            if (only_states is None or st in only_states) and (Path(stats_dir) / f"{st}_osm.json").exists()
        ]

    pbf_path = Path(work_dir) / "pbf" / f"{region_name}-latest.osm.pbf"
    try:
        download_pbf_stream(spec["url"], pbf_path)
        extracted = extract_osm_from_pbf(pbf_path)
    finally:
        # Delete the multi-GB regional PBF IMMEDIATELY after extraction!
        pbf_path.unlink(missing_ok=True)
        pbf_path.with_suffix(pbf_path.suffix + ".part").unlink(missing_ok=True)

    routed = _route_features_to_states(extracted, target_states, state_polys)
    osm_w_all = extracted["osm_wilderness_polys"]
    osm_n_all = extracted["osm_nps_polys"]
    osm_sp_all = extracted.get("osm_non_ohv_state_park_polys") or []
    # Free raw unrouted regional lists before tile compilation
    extracted.clear()

    def _build_one(st: str) -> dict[str, Any]:
        st_info = state_polys[st]
        bbox = st_info["bbox"]
        w_polys = _clip_polys_to_bbox(nwps_wilderness, bbox) + _clip_polys_to_bbox(osm_w_all, bbox)
        n_polys = _clip_polys_to_bbox(osm_n_all, bbox)
        sp_polys = _clip_polys_to_bbox(osm_sp_all, bbox)
        bucket = routed[st]
        res = build_state_osm_pack(
            st,
            bucket["mtb_trails"],
            bucket["ohv_trails"],
            bucket["riding_destinations"],
            wilderness_polys=w_polys,
            nps_polys=n_polys,
            non_ohv_state_park_polys=sp_polys,
            state_geom=st_info["geom"],
            fallback_bbox=bbox,
            out_dir=Path(work_dir) / "out",
            stats_dir=stats_dir,
            upload=upload,
            delete_local_after_upload=True,
        )
        bucket.clear()
        return res

    results: list[dict[str, Any]] = []
    # Compile & upload states in rolling bounded concurrency (keeps RAM & disk flat!)
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(max_workers, len(target_states)))) as ex:
        futs = {ex.submit(_build_one, st): st for st in target_states}
        for fut in concurrent.futures.as_completed(futs):
            st = futs[fut]
            results.append(fut.result())

    return results


# ---------------------------------------------------------------------------
# CLI Entry Point
# ---------------------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build & upload Pure-ODbL 1.0 OSM Trails & Natural Riding Destinations packs."
    )
    parser.add_argument("--states", nargs="*", help="One or more 2-letter state codes (uses Geofabrik)")
    parser.add_argument(
        "--region",
        choices=list(OSM_FR_REGIONS.keys()),
        help="Process an entire US region via fast osm.fr regional PBF",
    )
    parser.add_argument("--all-50", action="store_true", help="Process all 50 US states (AK+HI Geofabrik + 4 regions)")
    parser.add_argument("--no-upload", action="store_true", help="Build locally without uploading to R2")
    parser.add_argument("--no-resume", action="store_true", help="Rebuild even if {st}_osm.json already exists")
    parser.add_argument("--workers", type=int, default=3, help="Concurrent state compile/upload workers per region")
    parser.add_argument("--work-dir", type=Path, default=DEFAULT_OSM_WORK_DIR)
    parser.add_argument("--stats-dir", type=Path, default=DEFAULT_STATS_DIR)
    args = parser.parse_args(argv)

    ensure_free_disk(PROJECT_ROOT, min_free_gb=MIN_SAFE_FREE_GB, context="osm_builder startup")
    work_dir = Path(args.work_dir)
    work_dir.mkdir(parents=True, exist_ok=True)

    print("[OSM] Loading 50-state TIGER polygons, NWPS Wilderness & strict bike-ban park masks...", flush=True)
    state_polys = load_state_polygons_50(DEFAULT_TIGER_STATE_ZIP, scratch_dir=work_dir / "tiger_tmp")
    nwps_geoms, _ = load_nwps_wilderness_geoms(DEFAULT_NWPS_PARQUET)
    ban_geoms, _ = load_strict_bike_ban_geoms(DEFAULT_PADUS_PARQUET)
    nwps_geoms = nwps_geoms + ban_geoms
    print(
        f"[OSM] Loaded {len(state_polys)} states, {len(nwps_geoms)} Wilderness + strict bike-ban polygons "
        f"(free={get_free_disk_gb(PROJECT_ROOT):.1f} GiB)",
        flush=True,
    )

    upload = not args.no_upload
    resume = not args.no_resume
    s3 = r2_sync.create_r2_client() if upload else None

    if args.region:
        only = {s.lower() for s in args.states} if args.states else None
        process_region_osm_fr(
            args.region,
            state_polys=state_polys,
            nwps_wilderness=nwps_geoms,
            work_dir=work_dir,
            stats_dir=args.stats_dir,
            upload=upload,
            resume=resume,
            max_workers=args.workers,
            only_states=only,
        )
    elif args.states:
        for st in args.states:
            process_single_state_geofabrik(
                st.lower(),
                state_polys=state_polys,
                nwps_wilderness=nwps_geoms,
                work_dir=work_dir,
                stats_dir=args.stats_dir,
                upload=upload,
                resume=resume,
                r2_client=s3,
            )
    elif args.all_50:
        for st in ("hi", "ak"):
            process_single_state_geofabrik(
                st,
                state_polys=state_polys,
                nwps_wilderness=nwps_geoms,
                work_dir=work_dir,
                stats_dir=args.stats_dir,
                upload=upload,
                resume=resume,
                r2_client=s3,
            )
        for reg in ("us-northeast", "us-midwest", "us-west", "us-south"):
            process_region_osm_fr(
                reg,
                state_polys=state_polys,
                nwps_wilderness=nwps_geoms,
                work_dir=work_dir,
                stats_dir=args.stats_dir,
                upload=upload,
                resume=resume,
                max_workers=args.workers,
            )
    else:
        parser.print_help()
        return 2

    shutil.rmtree(work_dir / "pbf", ignore_errors=True)
    shutil.rmtree(work_dir / "tiger_tmp", ignore_errors=True)
    print(f"[OSM] All requested states finished! Free disk: {get_free_disk_gb(PROJECT_ROOT):.2f} GiB", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
