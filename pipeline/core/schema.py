"""Drop-in compatible schema normalization, GeoParquet I/O, and SQLite FTS5 search DB builders.

Implements all Outland Maps Core contracts verified in `docs/audit_core.md`,
`docs/ARCHITECTURE.md` §3.2 & §6.1, and `docs/manifest_schema.json`:
- Parcels (`parcels` layer + GeoParquet) honoring per-state `parcelFieldHints`, NC lowercase
  aliases, explicit `stateCode`, and null-omission.
- Exact 10 legacy `public_hunt` layers (`public_lands`, `mt_gmu`, `elk_zones`,
  `motorized_rules`, `mt_bma`, `wilderness` [lowercase `wildernessname`], `usfs_trails`
  [populated `lengthMiles`], `usfs_mvum`, `mt_burns`, `mt_fwp_access` [polygon->point centroid]).
- SC `Pub_Access='Closed'` / PAD-US `Pub_Access='XA'` private-easement filtering.
- Single-thread SQLite 3 FTS5 (`unicode61 remove_diacritics 2`, `journal_mode=DELETE`,
  `VACUUM`, read-only verified) with USGS GNIS + hunt/public + deduped rural/entity parcels.
"""

from __future__ import annotations

import csv
import datetime
import io
import json
import math
import re
import sqlite3
import zipfile
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq
from shapely import from_wkb, to_wkb
from shapely.geometry import MultiPolygon, mapping, shape
from shapely.ops import unary_union
from shapely.prepared import prep

CURRENT_YEAR = datetime.datetime.now(datetime.timezone.utc).year

GOV_KEYWORDS: tuple[str, ...] = (
    "UNITED STATES", "U S A", "USA ", "BUREAU OF LAND", "FOREST SERVICE", "USFS", "BLM",
    "STATE OF ", "DEPT OF NATURAL", "FISH AND WILDLIFE", "GAME AND FISH", "NATIONAL PARK",
    "CITY OF ", "TOWN OF ", "COUNTY OF ", "SCHOOL DISTRICT", "TRUST LAND",
    "DEPARTMENT OF ", "COMMONWEALTH OF ", "BOARD OF REGENTS", "CORPS OF ENGINEERS",
    "FISH & WILDLIFE", "WILDLIFE RESOURCES", "PARKS AND WILDLIFE", "CONSERVATION COMMISSION",
)

AGENCY_MAP: dict[str, str] = {
    "USFS": "USFS", "FS": "USFS", "FOREST SERVICE": "USFS", "USDA FOREST SERVICE": "USFS",
    "BLM": "BLM", "BUREAU OF LAND MANAGEMENT": "BLM",
    "NPS": "NPS", "NATIONAL PARK": "NPS", "NATIONAL PARK SERVICE": "NPS",
    "USPARKSERV": "NPS", "US PARK SERVICE": "NPS", "U.S. NATIONAL PARK SERVICE": "NPS",
    "FWS": "USFWS", "USFWS": "USFWS", "USFW": "USFWS", "FISH AND WILDLIFE": "USFWS",
    "U.S. FISH AND WILDLIFE SERVICE": "USFWS",
    "USDEPTOFAG": "USFS", "USDA": "USFS", "US DEPT OF AGRICULTURE": "USFS",
    "DOD": "DOD", "MIL": "DOD", "MILITARY": "DOD", "ARMY": "DOD", "AIR FORCE": "DOD",
    "NAVY": "DOD", "DOE": "DOD",
    "USACE": "USACE", "CORPS OF ENGINEERS": "USACE", "ARMY CORPS OF ENGINEERS": "USACE",
    "SERC": "FED", "SMITHSONIAN": "FED", "ARS": "FED", "OTHF": "FED",
    "BIA": "TRIBAL", "TRIB": "TRIBAL", "TRIBAL": "TRIBAL", "INDIAN": "TRIBAL", "NATIVE": "TRIBAL",
    "BOR": "USBR", "USBR": "USBR", "RECLAMATION": "USBR", "BUREAU OF RECLAMATION": "USBR",
    "ST": "STATE", "STAT": "STATE", "STATE": "STATE", "ASLD": "STATE", "TRUST": "STATE",
    "SDNR": "STATE", "SFW": "STATE", "SPRK": "SPR", "SPR": "SPR", "SLB": "STATE",
    "SDOL": "STATE", "SDOT": "STATE", "OTHS": "STATE", "STATE OF HAWAII": "STATE",
    "DNRUPLANDS": "WADNR", "DNRAQUATICS": "WADNR", "WASHINGTON DNR": "WADNR",
    "DLNR": "DLNR", "DLNR_DOFAW": "DLNR", "DOFAW": "DLNR", "SOFHDLNR": "DLNR",
    "SOFH DLNR": "DLNR", "SOFHDLNRLANDDIV": "DLNR", "SOFH DLNR LAND DIV": "DLNR",
    "DHHL": "DHHL", "HAWAIIAN HOME LANDS": "DHHL", "DEPT OF HAWAIIAN HOME LANDS": "DHHL",
    "TVA": "TVA", "TENNESSEE VALLEY AUTHORITY": "TVA",
    "LOCAL": "LOCAL", "LG": "LOCAL", "LOC": "LOCAL", "COUNTY": "LOCAL", "SDC": "LOCAL",
    "CNTY": "LOCAL", "CITY": "LOCAL", "REG": "LOCAL", "MUNI": "LOCAL",
    "DIST": "LOCAL", "UNKL": "LOCAL", "COUNTYOFKAUAI": "LOCAL",
}

_AGENCY_PATTERNS = [
    (re.compile(rf"\b{re.escape(k)}\b"), v)
    for k, v in sorted(AGENCY_MAP.items(), key=lambda kv: len(kv[0]), reverse=True)
]

PRIVATE_CODES: frozenset[str] = frozenset({
    "PVT", "PRI", "PRIVATE", "UND", "UNKNOWN", "UNK", "",
    "NGO", "TNC", "PVT_NGO", "JNT", "RWD", "OTHER",
    "GIRLSCOUTCOUNCIL", "DUCKSUNLIMITED", "FEDEASEM", "SPLIT", "AMERICASKESWICK",
    "USPOSTALSERVICE", "USPS", "ROAD", "HART", "NORTHSHOREVISTAS",
})
_PRIVATE_OWNER_TOKENS: tuple[str, ...] = (
    "PRIVATE", "KAMEHAMEHA", "PARKER RANCH", "BISHOP ESTATE", "POSTAL SERVICE",
    "USPOSTALSERVICE", "ETAL", "ET AL", "TRUSTEE", "ESTATE OF", "HOLDINGS",
    "SUBDIVISION", "VISTAS", "HOMEOWNERS", "INVESTMENTS", "DEVELOPMENT",
    "LLC", "INC.", "CORP.", "CORPORATION", "LTD", "LIMITED PARTNERSHIP",
)
CLOSED_ACCESS_VALUES: frozenset[str] = frozenset({
    "XA", "CLOSED", "NO ACCESS", "NO PUBLIC ACCESS", "RESTRICTED_PRIVATE", "PRIVATE",
})

# Canonical wildlife agency codes matching manifest_schema.json pattern `^[A-Z0-9_]{2,16}$`
STATE_WILDLIFE_AGENCY_CODES: dict[str, str] = {
    "ak": "ADFG", "al": "ADCNR", "ar": "AGFC", "ca": "CDFW", "ct": "CTDEEP",
    "de": "DNREC", "ga": "GADNR", "hi": "DLNR_DOFAW", "il": "IDNR", "ks": "KDWP",
    "ky": "KDFWR", "la": "LDWF", "ma": "MASSWILDLIFE", "md": "MDDNR", "me": "MDIFW",
    "mi": "MDNR", "mn": "MNDNR", "mo": "MDC", "ms": "MDWFP", "nc": "NCWRC",
    "nd": "NDGF", "ne": "NGPC", "nh": "NHFG", "nj": "NJDEP", "ny": "NYSDEC",
    "ok": "ODWC", "or": "ODFW", "pa": "PGC", "ri": "RIDEM", "sc": "SCDNR",
    "tn": "TWRA", "tx": "TPWD", "vt": "VTFW", "wa": "WDFW", "wv": "WVDNR",
}

# Verified public-land agency allowlist (blocks individual private names from leaking into agencyCode)
VERIFIED_PUBLIC_AGENCY_CODES: frozenset[str] = frozenset(
    set(AGENCY_MAP.values())
    | set(STATE_WILDLIFE_AGENCY_CODES.values())
    | {
        "FWP", "MFWP", "IDFG", "WGFD", "CPW", "NMDGF", "UDWR", "WDNR",
        "AZGFD", "NDOW", "SDGFP", "IADNR", "INDNR", "ODNR", "FWC", "VDWR",
        "IDL", "DNRC", "STL", "STATE_TRUST", "AKDNR", "AKMHT", "KYDF", "MEBPL",
        "NDFS", "NDTRUST", "NEBELF", "ORDSL", "PADCNR", "TNDOF", "VTANR", "WADNR",
        "WVDOF", "MDNR_CFA", "KYPARKS", "KNP", "MODNR", "NDPRD", "NYOPRHP", "OPRD",
        "TDEC", "ANHC", "BIA", "EBCI", "ANCSA", "USACE", "COE", "MILITARY", "DOE",
    }
)

# Exact 10 legacy public_hunt source layers (audit_core.md §1.4)
PUBLIC_HUNT_LAYERS: tuple[str, ...] = (
    "public_lands",
    "mt_gmu",
    "elk_zones",
    "motorized_rules",
    "mt_bma",
    "wilderness",
    "usfs_trails",
    "usfs_mvum",
    "mt_burns",
    "mt_fwp_access",
)

# Mapping from GNIS feature_class to Outland Maps `places.kind`
GNIS_CLASS_TO_KIND: dict[str, str] = {
    "Populated Place": "CITY",
    "Civil": "TOWN",
    "Locale": "TOWN",
    "Summit": "PEAK",
    "Ridge": "PEAK",
    "Range": "PEAK",
    "Pillar": "PEAK",
    "Cliff": "PEAK",
    "Crater": "PEAK",
    "Gap": "PASS",
    "Valley": "CANYON",
    "Basin": "CANYON",
    "Flat": "CANYON",
    "Bench": "CANYON",
    "Plain": "CANYON",
    "Slope": "CANYON",
    "Stream": "STREAM",
    "Canal": "STREAM",
    "Channel": "STREAM",
    "Gut": "STREAM",
    "Rapids": "STREAM",
    "Falls": "STREAM",
    "Spring": "STREAM",
    "Bend": "STREAM",
    "Crossing": "STREAM",
    "Lake": "LAKE",
    "Reservoir": "LAKE",
    "Bay": "LAKE",
    "Cove": "LAKE",
    "Harbor": "LAKE",
    "Swamp": "LAKE",
    "Dam": "LAKE",
    "Sea": "LAKE",
    "Park": "PARK",
    "Forest": "PARK",
    "Woods": "PARK",
    "Trail": "PARK",
    "Island": "PLACE",
    "Beach": "PLACE",
    "Cape": "PLACE",
    "Bar": "PLACE",
    "Glacier": "PLACE",
    "Arch": "PLACE",
    "Area": "PLACE",
    "Arroyo": "STREAM",
    "Lava": "PLACE",
    "Well": "PLACE",
}

# EPSG:4326 PROJJSON metadata for GeoParquet 1.1.0 compliance
EPSG_4326_PROJJSON: dict[str, Any] = {
    "$schema": "https://proj.org/schemas/v0.7/projjson.schema.json",
    "type": "GeographicCRS",
    "name": "WGS 84",
    "datum": {
        "type": "GeodeticReferenceFrame",
        "name": "World Geodetic System 1984",
        "ellipsoid": {
            "name": "WGS 84",
            "semi_major_axis": 6378137,
            "inverse_flattening": 298.257223563,
        },
    },
    "coordinate_system": {
        "subtype": "ellipsoidal",
        "axis": [
            {"name": "Geodetic longitude", "abbreviation": "lon", "direction": "east", "unit": "degree"},
            {"name": "Geodetic latitude", "abbreviation": "lat", "direction": "north", "unit": "degree"},
        ],
    },
    "id": {"authority": "EPSG", "code": 4326},
}


def derive_wildlife_agency_code(state_code: str, raw_agency: str | None = None) -> str:
    """Return canonical `[A-Z0-9_]{2,16}` state wildlife agency code for manifests & public_lands."""
    st = state_code.strip().lower()
    if st in STATE_WILDLIFE_AGENCY_CODES:
        return STATE_WILDLIFE_AGENCY_CODES[st]
    cleaned = re.sub(r"[^A-Z0-9]+", "_", (raw_agency or "STATE").upper()).strip("_")
    return (cleaned[:16] or "STATE") if len(cleaned) >= 2 else "STATE"


def clean_str(val: Any) -> str | None:
    if val is None:
        return None
    if isinstance(val, float) and math.isnan(val):
        return None
    s = str(val).strip()
    if not s or s.lower() in ("null", "none", "n/a", "<null>", "unknown", "nan", "nd", "-"):
        return None
    return s


def get_prop_ci(props: dict[str, Any], *keys: str) -> Any:
    if not props:
        return None
    low: dict[str, Any] | None = None
    for k in keys:
        if k in props and props[k] is not None:
            return props[k]
        if low is None:
            low = {pk.lower(): pv for pk, pv in props.items()}
        lk = k.lower()
        if lk in low and low[lk] is not None:
            return low[lk]
    return None


def _parse_float(raw: Any) -> float | None:
    if raw is None:
        return None
    try:
        fv = float(str(raw).replace(",", "").replace("$", "").strip())
        if math.isfinite(fv):
            return fv
    except (TypeError, ValueError):
        pass
    return None


def fmt_money(val: Any) -> str | None:
    fv = _parse_float(val)
    if fv is None or fv <= 0:
        return None
    return f"${int(round(fv)):,}"


def normalize_agency(raw: str | None, fallback: str = "PUBLIC") -> str:
    up = (raw or "").upper().strip()
    if not up:
        return fallback
    compact = re.sub(r"[^A-Z0-9_]+", "", up)
    if up in PRIVATE_CODES or compact in PRIVATE_CODES:
        return fallback
    if up in AGENCY_MAP:
        return AGENCY_MAP[up]
    if compact in AGENCY_MAP:
        return AGENCY_MAP[compact]
    for pat, code in _AGENCY_PATTERNS:
        if pat.search(up):
            return code
    # Only preserve explicitly verified public-land agency codes (never raw private landowner names!)
    if compact in VERIFIED_PUBLIC_AGENCY_CODES:
        return compact
    return fallback


def is_closed_or_private_public_land(props: dict[str, Any]) -> bool:
    """Reject private/unknown land or explicitly closed conservation easements (PAD-US XA, SC Closed, MD CREP/CE)."""
    pub_access = clean_str(get_prop_ci(props, "Pub_Access", "PUB_ACCESS", "PUBLIC_ACCESS", "ACCESS"))
    if pub_access and pub_access.upper() in CLOSED_ACCESS_VALUES:
        return True
    # W5L3-01: Reject private-land DNR conservation easements (e.g., MD CREP / Forest Legacy / CEDNR)
    dnr_type = clean_str(get_prop_ci(props, "DNRType", "DNR_TYPE", "LAND_TYPE"))
    if dnr_type and "conservation easement" in dnr_type.lower():
        return True
    raw_desig = clean_str(get_prop_ci(props, "DESIG", "Des_Tp"))
    if raw_desig and raw_desig.strip().upper() in ("CREP", "CEDNR"):
        return True
    can_hunt = clean_str(get_prop_ci(props, "CanHunt", "HUNTING_PERMITTED", "HUNTING"))
    if can_hunt and can_hunt.upper() in ("NO", "N", "CLOSED", "FALSE", "0"):
        # Only reject if explicitly marked closed AND it's a private easement/access record
        if pub_access and "CLOSED" in pub_access.upper():
            return True
    for key in ("Own_Type", "OWN_TYPE", "Mang_Type", "MANG_TYPE", "Own_Name", "OWN_NAME", "Mang_Name", "MANG_NAME", "OWNER", "LANDOWNER"):
        val = clean_str(get_prop_ci(props, key))
        if not val:
            continue
        up = val.upper()
        compact = re.sub(r"[^A-Z0-9_]+", "", up)
        if up in PRIVATE_CODES or compact in PRIVATE_CODES:
            # Allow if another explicit managing agency field identifies a verified public agency (e.g. PAD-US joint)
            if key in ("Own_Type", "OWN_TYPE", "Mang_Type", "MANG_TYPE"):
                return True
        if any(tok in up for tok in _PRIVATE_OWNER_TOKENS):
            return True
    return False


def compute_bbox(geom: dict[str, Any] | None) -> tuple[float, float, float, float] | None:
    if not geom:
        return None
    minx = miny = 1e9
    maxx = maxy = -1e9

    def walk(coords: Any) -> None:
        nonlocal minx, miny, maxx, maxy
        if not coords:
            return
        if isinstance(coords[0], (int, float)):
            x, y = float(coords[0]), float(coords[1])
            if math.isfinite(x) and math.isfinite(y):
                if x < minx:
                    minx = x
                if x > maxx:
                    maxx = x
                if y < miny:
                    miny = y
                if y > maxy:
                    maxy = y
        else:
            for sub in coords:
                walk(sub)

    walk(geom.get("coordinates"))
    if minx > maxx:
        return None
    return (round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6))


def approx_centroid(geom: dict[str, Any] | None) -> tuple[float, float] | None:
    """Return `(lat, lon)` representative point (prefers interior point via Shapely)."""
    if not geom:
        return None
    gtype = geom.get("type")
    if gtype == "Point":
        coords = geom.get("coordinates") or []
        if len(coords) >= 2:
            return (round(float(coords[1]), 5), round(float(coords[0]), 5))
    try:
        shp = shape(geom)
        if not shp.is_empty:
            pt = shp.representative_point()
            if math.isfinite(pt.x) and math.isfinite(pt.y):
                return (round(float(pt.y), 5), round(float(pt.x), 5))
    except Exception:
        pass
    bb = compute_bbox(geom)
    if not bb:
        return None
    return (round((bb[1] + bb[3]) * 0.5, 5), round((bb[0] + bb[2]) * 0.5, 5))


def _haversine_miles(lon1: float, lat1: float, lon2: float, lat2: float) -> float:
    r_miles = 3958.7613
    dlat = math.radians(lat2 - lat1)
    dlon = math.radians(lon2 - lon1)
    a = (
        math.sin(dlat * 0.5) ** 2
        + math.cos(math.radians(lat1)) * math.cos(math.radians(lat2)) * math.sin(dlon * 0.5) ** 2
    )
    return 2.0 * r_miles * math.asin(min(1.0, math.sqrt(max(0.0, a))))


def geodesic_length_miles(geom: dict[str, Any] | None) -> float | None:
    """Compute WGS84 geodesic length in miles for LineString / MultiLineString geometries."""
    if not geom:
        return None
    gtype = geom.get("type")
    coords = geom.get("coordinates") or []
    lines: list[list[Any]] = []
    if gtype == "LineString":
        lines = [coords]
    elif gtype == "MultiLineString":
        lines = list(coords)
    else:
        return None

    total = 0.0
    for line in lines:
        if not line or len(line) < 2:
            continue
        for i in range(len(line) - 1):
            p1, p2 = line[i], line[i + 1]
            if len(p1) >= 2 and len(p2) >= 2:
                total += _haversine_miles(float(p1[0]), float(p1[1]), float(p2[0]), float(p2[1]))
    return round(total, 2) if total > 0 else 0.0


def _ring_signed_area2(ring: list[list[float]]) -> float:
    if len(ring) < 3:
        return 0.0
    total = 0.0
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        total += x1 * y2 - x2 * y1
    return total


def _point_in_ring(x: float, y: float, ring: list[list[float]]) -> bool:
    inside = False
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i][0], ring[i][1]
        x2, y2 = ring[(i + 1) % n][0], ring[(i + 1) % n][1]
        if ((y1 > y) != (y2 > y)) and (x < (x2 - x1) * (y - y1) / ((y2 - y1) or 1e-15) + x1):
            inside = not inside
    return inside


def esri_rings_to_geojson(rings: list[Any] | None) -> dict[str, Any] | None:
    """Convert Esri JSON polygon rings (CW exterior, CCW hole) into RFC 7946 Polygon/MultiPolygon."""
    exteriors: list[tuple[float, list[list[float]]]] = []
    holes: list[list[list[float]]] = []
    for raw in rings or []:
        if not raw or len(raw) < 3:
            continue
        ring = [[float(pt[0]), float(pt[1])] for pt in raw]
        if ring[0] != ring[-1]:
            ring.append(ring[0])
        if len(ring) < 4:
            continue
        area2 = _ring_signed_area2(ring)
        if area2 < 0:
            exteriors.append((abs(area2), list(reversed(ring))))
        elif area2 > 0:
            holes.append(list(reversed(ring)))
    if not exteriors and holes:
        exteriors = [(abs(_ring_signed_area2(r)), list(reversed(r))) for r in holes]
        holes = []
    if not exteriors:
        return None

    polygons: list[list[list[list[float]]]] = [[ext] for _, ext in exteriors]
    ext_meta = []
    for idx, (area, ext) in enumerate(exteriors):
        xs = [p[0] for p in ext]
        ys = [p[1] for p in ext]
        ext_meta.append((idx, area, min(xs), min(ys), max(xs), max(ys), ext))

    for hole in holes:
        if len(polygons) == 1:
            polygons[0].append(hole)
            continue
        hx, hy = hole[0][0], hole[0][1]
        best_idx = None
        best_area = float("inf")
        for idx, area, minx, miny, maxx, maxy, ext in ext_meta:
            if minx <= hx <= maxx and miny <= hy <= maxy and _point_in_ring(hx, hy, ext):
                if area < best_area:
                    best_area = area
                    best_idx = idx
        polygons[best_idx if best_idx is not None else 0].append(hole)

    if len(polygons) == 1:
        return {"type": "Polygon", "coordinates": polygons[0]}
    return {"type": "MultiPolygon", "coordinates": polygons}


def esri_to_geojson(raw: dict[str, Any]) -> list[dict[str, Any]]:
    feats: list[dict[str, Any]] = []
    for f in raw.get("features") or []:
        g = f.get("geometry") or {}
        geom = None
        if "rings" in g:
            geom = esri_rings_to_geojson(g["rings"])
        elif "paths" in g:
            geom = {"type": "MultiLineString", "coordinates": g["paths"]}
        elif "x" in g and "y" in g:
            geom = {"type": "Point", "coordinates": [float(g["x"]), float(g["y"])]}
        if geom:
            feats.append({"type": "Feature", "geometry": geom, "properties": f.get("attributes") or {}})
    return feats


def derive_projected_parcel_out_fields(state_cfg: dict[str, Any]) -> str:
    """Return explicit ArcGIS `outFields` column list (preferring `parcelOutFields`, then `parcelFieldHints`)."""
    explicit = str(state_cfg.get("parcelOutFields") or "").strip()
    if explicit and explicit != "*":
        return explicit
    hints = state_cfg.get("parcelFieldHints")
    if isinstance(hints, dict):
        seen: set[str] = set()
        cols: list[str] = []
        for group in ("id", "owner", "address", "mailing", "acres", "muni"):
            for col in hints.get(group) or []:
                c = str(col).strip()
                if c and c.lower() not in seen:
                    seen.add(c.lower())
                    cols.append(c)
        if cols:
            return ",".join(cols)
    return "*"


def _merge_hint_keys(hints: dict[str, list[str]] | None, hint_group: str, defaults: tuple[str, ...]) -> tuple[str, ...]:
    if not hints:
        return defaults
    extra = hints.get(hint_group) or []
    if not extra:
        return defaults
    seen: set[str] = set()
    ordered: list[str] = []
    for k in (*extra, *defaults):
        lk = k.lower()
        if lk not in seen:
            seen.add(lk)
            ordered.append(k)
    return tuple(ordered)


_DEFAULT_OWNER_KEYS: tuple[str, ...] = (
    "OWNERNME1", "OWNERNAME", "OWNER_NAME", "PRIMARY_OWNER", "OWNNAME", "OWNNAME1",
    "OWNER1", "OWNER", "ONAME", "OWN_NAME", "NAM1", "FEEOWNER", "TAXPAYER", "TAX_NAME", "NAME",
)
_DEFAULT_SITUS_KEYS: tuple[str, ...] = (
    "SITEADRESS", "SITEADD", "SITUS", "SITUS_ADDR", "SITUS_ADDRESS", "PHY_ADDR1",
    "PROP_ADDR", "PROPERTY_ADDR", "ADDRESS", "PARCEL_ADD", "PARCEL_ADDR", "LOC_ADDR",
    "FULLADDR", "SITE_ADDR", "LOCATION", "PROP_LOC", "E911ADDR", "E911DESC", "ADRLABEL",
)
_DEFAULT_MAIL_KEYS: tuple[str, ...] = (
    "PSTLADRESS", "MAILADD", "MAILADDR", "MAIL_ADDR", "OWN_ADDR1", "OWNER_ADDR",
    "MAILING_AD", "MAIL_ADD1", "MAILING_ADDRESS", "OWNADDR", "ADDRGL1",
)
_DEFAULT_COUNTY_KEYS: tuple[str, ...] = (
    "CONAME", "CNTYNAME", "COUNTY", "COUNTY_NAME", "LOCALITY", "CO_NAME",
    "CNTY_NAME", "TOWN_NAME", "MUNI_NAME", "TOWN", "TNAME", "TOWNCODE",
)
_DEFAULT_ID_KEYS: tuple[str, ...] = (
    "PARCELID", "PARCELNO", "PARCEL_ID", "PARNO", "ALTPARNO", "PIN", "APN", "PARCEL_NO",
    "VGIN_QPID", "STATE_PARCEL_ID", "STATE_ID", "PROP_ID", "MAP_PAR_ID", "LOC_ID",
    "SPAN", "PARCID", "SBL", "PRINT_KEY", "PLATLOT", "TMK", "UNIQUEGISID", "MAP_BK_LOT", "PID",
)
_DEFAULT_ACRES_KEYS: tuple[str, ...] = (
    "GISACRES", "GIS_ACRES", "ACRES", "ACRESGL", "DEEDACRES", "DEEDAC", "CALC_ACRE",
    "CALC_ACRES", "CALCACRES", "LAND_ACRES", "LOT_SIZE", "ACREAGE", "CACREAGE",
    "TOTACRES", "LEGAL_AREA", "ACRES_POLY",
)
_EXTRA_PARCEL_KEYS: tuple[str, ...] = (
    "CAREOF", "CARE_OF", "OWN_CO", "CO_OWNER", "OWNNAME2", "OWNER2", "ADD_OWNER",
    "PROPTYPE", "PROP_TYPE", "PARCELTYPE", "LANDUSE", "USE_DESC", "CLASS_DESC", "OWNERSHIP_TYPE",
    "TOTALVALUE", "TOT_VAL", "ASSESSVALUE", "MKT_VAL", "TOTAL_VALUE", "AV_TOTAL",
    "LANDVALUE", "LAND_VAL", "LAND_VALUE", "AV_LAND",
    "BLDGVALUE", "IMPR_VAL", "BLDG_VAL", "BUILDING_VALUE", "AV_BLDG",
    "TAXYEAR", "TAX_YEAR", "ASSESS_YR", "YR_ASSESSED",
    "SUBDIV", "SUBDIVISION", "SUB_NAME", "PLAT_NAME",
    "TRS", "TRS_SECTION", "PLSS", "SEC_TWP_RNG",
    "LEGAL", "LEGAL_DESC", "LEGALDESC", "LEGAL_DESCRIPTION",
    "LND_SQFOOT", "SQFT", "LOT_SQFT", "AREA_SQFT",
)


def parcel_relevant_column_names(field_hints: dict[str, list[str]] | None = None) -> list[str]:
    """Return all candidate raw column names inspected by `normalize_parcel_properties()`.

    Used to prune wide statewide FGDB/GPKG/SHP parcel schemas (often 80-150 columns)
    down to only fields relevant to Outland Maps, cutting I/O and memory dramatically.
    """
    seen: set[str] = set()
    cols: list[str] = []
    if isinstance(field_hints, dict):
        for group in ("id", "owner", "address", "mailing", "acres", "muni"):
            for k in field_hints.get(group) or []:
                c = str(k).strip()
                if c and c.lower() not in seen:
                    seen.add(c.lower())
                    cols.append(c)
    for group_keys in (
        _DEFAULT_OWNER_KEYS,
        _DEFAULT_SITUS_KEYS,
        _DEFAULT_MAIL_KEYS,
        _DEFAULT_COUNTY_KEYS,
        _DEFAULT_ID_KEYS,
        _DEFAULT_ACRES_KEYS,
        _EXTRA_PARCEL_KEYS,
    ):
        for k in group_keys:
            if k.lower() not in seen:
                seen.add(k.lower())
                cols.append(k)
    return cols


def normalize_parcel_properties(
    props: dict[str, Any],
    geom: dict[str, Any],
    state_upper: str,
    fallback_id: str,
    field_hints: dict[str, list[str]] | None = None,
) -> tuple[dict[str, Any], tuple[float, float, float, float] | None]:
    """Normalize raw parcel attributes to Outland Maps' exact parcel schema (`audit_core.md` §1.3)."""
    owner_keys = _merge_hint_keys(field_hints, "owner", _DEFAULT_OWNER_KEYS)
    situs_keys = _merge_hint_keys(field_hints, "address", _DEFAULT_SITUS_KEYS)
    mail_keys = _merge_hint_keys(field_hints, "mailing", _DEFAULT_MAIL_KEYS)
    county_keys = _merge_hint_keys(field_hints, "muni", _DEFAULT_COUNTY_KEYS)
    id_keys = _merge_hint_keys(field_hints, "id", _DEFAULT_ID_KEYS)
    acres_keys = _merge_hint_keys(field_hints, "acres", _DEFAULT_ACRES_KEYS)

    owner = clean_str(get_prop_ci(props, *owner_keys)) or "Private Landowner"
    situs = clean_str(get_prop_ci(props, *situs_keys))
    mailing = clean_str(get_prop_ci(props, *mail_keys))
    county = clean_str(get_prop_ci(props, *county_keys))
    pid = clean_str(get_prop_ci(props, *id_keys)) or fallback_id

    care_of = clean_str(get_prop_ci(props, "CAREOF", "CARE_OF", "OWN_CO", "CO_OWNER", "OWNNAME2", "OWNER2", "ADD_OWNER"))
    prop_type = clean_str(get_prop_ci(props, "PROPTYPE", "PROP_TYPE", "PARCELTYPE", "LANDUSE", "USE_DESC", "CLASS_DESC", "OWNERSHIP_TYPE"))
    total_val = fmt_money(get_prop_ci(props, "TOTALVALUE", "TOT_VAL", "ASSESSVALUE", "MKT_VAL", "TOTAL_VALUE", "AV_TOTAL"))
    land_val = fmt_money(get_prop_ci(props, "LANDVALUE", "LAND_VAL", "LAND_VALUE", "AV_LAND"))
    bldg_val = fmt_money(get_prop_ci(props, "BLDGVALUE", "IMPR_VAL", "BLDG_VAL", "BUILDING_VALUE", "AV_BLDG"))
    tax_yr = clean_str(get_prop_ci(props, "TAXYEAR", "TAX_YEAR", "ASSESS_YR", "YR_ASSESSED"))
    subdiv = clean_str(get_prop_ci(props, "SUBDIV", "SUBDIVISION", "SUB_NAME", "PLAT_NAME"))
    trs = clean_str(get_prop_ci(props, "TRS", "TRS_SECTION", "PLSS", "SEC_TWP_RNG"))
    legal = clean_str(get_prop_ci(props, "LEGAL", "LEGAL_DESC", "LEGALDESC", "LEGAL_DESCRIPTION"))
    if legal and len(legal) > 220:
        legal = legal[:217] + "..."

    acres: float | None = None
    acres_raw = get_prop_ci(props, *acres_keys)
    fv = _parse_float(acres_raw)
    if fv is not None and fv > 0:
        acres = round(fv, 2)
    if acres is None:
        sqft_raw = get_prop_ci(props, "LND_SQFOOT", "SQFT", "LOT_SQFT", "AREA_SQFT")
        sfv = _parse_float(sqft_raw)
        if sfv is not None and sfv > 0:
            acres = round(sfv / 43560.0, 2)

    is_gov = any(kw in owner.upper() for kw in GOV_KEYWORDS)
    if not is_gov and prop_type and any(kw in prop_type.upper() for kw in ("PUBLIC", "FEDERAL", "STATE", "EXEMPT GOV", "MUNICIPAL")):
        is_gov = True

    bb = compute_bbox(geom)
    out_props = {
        "parcelId": pid,
        "ownerName": owner,
        "isGov": is_gov,
        "stateCode": state_upper,
        "countyName": county,
        "acres": acres,
        "situsAddress": situs,
        "mailingAddress": mailing,
        "careOf": care_of,
        "propertyType": prop_type,
        "totalValue": total_val,
        "landValue": land_val,
        "buildingValue": bldg_val,
        "taxYear": tax_yr,
        "subdivision": subdiv,
        "trsSection": trs,
        "legalDescription": legal,
        "bbox": f"{bb[0]},{bb[1]},{bb[2]},{bb[3]}" if bb else None,
    }
    return ({k: v for k, v in out_props.items() if v is not None}, bb)


_UPPER_KEEP_ACRONYMS: frozenset[str] = frozenset({
    "WMA", "NRMA", "NEA", "FMA", "PFA", "HCF", "FT", "NWR", "NF", "NP", "NRA",
    "BLM", "USFS", "USACE", "USFWS", "NPS", "DOD", "MD", "DNR", "MDDNR", "MET",
    "C&O", "C&D", "USA", "SP", "SF", "SB", "FPA", "A.M.", "E.A.",
})
_TITLE_LOWER_WORDS: frozenset[str] = frozenset({"of", "the", "and", "at", "in", "on", "for", "to", "de"})
_MC_FIXES: dict[str, str] = {
    "MCKEE": "McKee",
    "MCINTOSH": "McIntosh",
    "MCCLELLANS": "McClellans",
    "MCCOOLE": "McCoole",
}
_GENERIC_PUBLIC_UNIT_RE = re.compile(
    r"^(?:"
    r"|unknown|none|public\s+land|state\s+land|state\s+of\s+[a-z\s]+\s+land"
    r"|[a-z\s]+\s+(?:mddnr|dnr|dep|deep|dem|dnrec|dcnr|state|public|federal|local)\s+land"
    r"|maryland\s+dnr|\d{8,14}"
    r")$",
    re.IGNORECASE,
)


def is_generic_public_land_unit(unit_name: str | None) -> bool:
    """Return True iff `unit_name` is blank, numeric account ID, or a generic placeholder name."""
    s = re.sub(r"\s+", " ", (unit_name or "").strip())
    return bool(_GENERIC_PUBLIC_UNIT_RE.match(s))


def _smart_title_token(tok: str, is_first: bool) -> str:
    up = tok.upper()
    if up in _UPPER_KEEP_ACRONYMS:
        return up
    if up in _MC_FIXES:
        return _MC_FIXES[up]
    if "-" in tok:
        parts = tok.split("-")
        return "-".join(_smart_title_token(pt, is_first and idx == 0) for idx, pt in enumerate(parts))
    low = tok.lower()
    if not is_first and low in _TITLE_LOWER_WORDS:
        return low
    if "'" in low:
        head, tail = low.split("'", 1)
        return (head.capitalize() if head else "") + "'" + tail
    return low.capitalize()


def format_public_land_unit_name(
    unit: str,
    *,
    agency_code: str,
    desig: str = "",
    from_wildland: bool = False,
) -> str:
    """Clean whitespace, humanize ALL-CAPS state GIS names, and expand trailing SP/SF/SB abbreviations."""
    u = re.sub(r"\s+", " ", (unit or "").strip())
    if not u:
        return u
    # Title-case ALL-CAPS strings (e.g. MD_ProtectedLands DNRName: 'PATAPSCO VALLEY SP' -> 'Patapsco Valley SP')
    if any(ch.isalpha() for ch in u) and u == u.upper():
        toks = u.split(" ")
        u = " ".join(_smart_title_token(t, i == 0) for i, t in enumerate(toks))
    # Expand state-level trailing abbreviations without altering county/local "Special Park" names
    if agency_code in ("SPR", "MDDNR", "STATE", "MEBPL"):
        u = re.sub(r"\bSp$", "State Park", u, flags=re.IGNORECASE)
        u = re.sub(r"\bSf$", "State Forest", u, flags=re.IGNORECASE)
        if desig == "SP-B" or agency_code == "SPR":
            u = re.sub(r"\bSb$", "State Battlefield", u, flags=re.IGNORECASE)
    # Restore crisp acronym casing on PAD-US mixed-case names (e.g. 'Mckee Beshers Wma' -> 'McKee-Beshers WMA')
    for acr in ("WMA", "NRMA", "NEA", "FMA", "PFA", "HCF"):
        u = re.sub(rf"\b{acr}\b", acr, u, flags=re.IGNORECASE)
    u = re.sub(r"\bMckee\s+Beshers\b", "McKee-Beshers", u, flags=re.IGNORECASE)
    if from_wildland and "wildland" not in u.lower():
        u = f"{u} Wildland"
    return u


def _extract_polygonal(geom):
    if geom is None or geom.is_empty:
        return None
    if geom.geom_type in ("Polygon", "MultiPolygon"):
        return geom
    if geom.geom_type == "GeometryCollection":
        polys = [g for g in geom.geoms if g.geom_type in ("Polygon", "MultiPolygon") and not g.is_empty]
        if not polys:
            return None
        flat = [p for sub in polys for p in (sub.geoms if sub.geom_type == "MultiPolygon" else [sub])]
        return MultiPolygon(flat) if len(flat) > 1 else flat[0]
    return None


def suppress_generic_overlaps_on_state_parks(features: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """W5L3-01 permanent guard: unnamed/generic MDDNR/STATE or overlapping Wildland polygons
    MUST NEVER obscure official State Park (`SPR`) polygons. Also orders `SPR` after generic
    layers so State Parks render crisply on top."""
    if not features:
        return features
    spr_geoms = []
    for ft in features:
        p = ft.get("properties") or {}
        if str(p.get("agencyCode") or "").upper() != "SPR":
            continue
        raw_g = ft.get("geometry")
        if not raw_g:
            continue
        try:
            g = shape(raw_g)
            if not g.is_valid:
                g = g.buffer(0)
            pg = _extract_polygonal(g)
            if pg is not None and not pg.is_empty and pg.area > 0:
                spr_geoms.append(pg)
        except Exception:
            continue
    if not spr_geoms:
        return features

    spr_union = unary_union(spr_geoms)
    spr_prep = prep(spr_union)

    non_spr: list[dict[str, Any]] = []
    spr_feats: list[dict[str, Any]] = []
    for ft in features:
        p = ft.get("properties") or {}
        ag = str(p.get("agencyCode") or "").upper()
        un = str(p.get("unitName") or "")
        if ag == "SPR":
            spr_feats.append(ft)
            continue
        if ag in ("MDDNR", "STATE", "PUBLIC") and (
            is_generic_public_land_unit(un) or "wildland" in un.lower()
        ):
            raw_g = ft.get("geometry")
            if raw_g:
                try:
                    g = shape(raw_g)
                    if not g.is_valid:
                        g = g.buffer(0)
                    pg = _extract_polygonal(g)
                    if pg is not None and pg.area > 0 and spr_prep.intersects(pg):
                        diff = _extract_polygonal(pg.difference(spr_union))
                        if diff is None or diff.is_empty or diff.area < max(pg.area * 0.05, 1e-10):
                            continue
                        ft = {**ft, "geometry": mapping(diff)}
                except Exception:
                    pass
        non_spr.append(ft)
    return non_spr + spr_feats


def normalize_public_land_feature(
    feat: dict[str, Any],
    *,
    state_name: str,
    agency_override: str = "AUTO",
) -> dict[str, Any] | None:
    """Normalize a PAD-US / BLM SMA / state public-land feature into `{agencyCode, unitName}`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    if is_closed_or_private_public_land(p):
        return None

    raw_ag = clean_str(
        get_prop_ci(
            p,
            "ADMIN_AGENCY_CODE", "Mang_Name", "Own_Name", "Mang_Type", "ADM_MANAGE",
            "OWNER", "AGENCY", "MANAGER", "MANAGING_AGENCY", "OWNER_TYPE",
        )
    ) or ""
    if agency_override == "AUTO":
        if not raw_ag or raw_ag.upper() in PRIVATE_CODES:
            return None
        code = normalize_agency(raw_ag, "")
        if not code:
            return None
    else:
        code = normalize_agency(agency_override, agency_override)

    primary_unit = clean_str(
        get_prop_ci(
            p,
            "Unit_Nm", "Loc_Nm", "DNRName", "ADMIN_UNIT_NAME", "NAME", "PROP_NAME", "PROPERTY_NAME",
            "UNIT_NAME", "AREA_NAME", "FOREST_NAME", "SITE_NAME", "WMA_NAME",
        )
    )
    wildland_unit = clean_str(get_prop_ci(p, "WNAME")) if primary_unit is None else None
    from_wildland = wildland_unit is not None
    unit = (
        primary_unit
        or wildland_unit
        or clean_str(get_prop_ci(p, "ORGNAME", "Des_Tp"))
        or f"{state_name} {code} Land"
    )
    unit = re.sub(r"\s+", " ", unit).strip()
    # W4L3-04: Strip ArcGIS XML blobs & pure 9-12 digit parcel account IDs leaking into unitName
    if "<arcgis" in unit.lower() or "arrayofpropertyset" in unit.lower() or re.fullmatch(r"\d{8,14}", unit.strip()):
        alt_u = clean_str(get_prop_ci(p, "Loc_Nm", "DNRName", "NAME", "SITE_NAME", "PROP_NAME"))
        if alt_u and "<arcgis" not in alt_u.lower() and not re.fullmatch(r"\d{8,14}", alt_u.strip()):
            unit = re.sub(r"\s+", " ", alt_u).strip()
        else:
            unit = f"{state_name} {code} Land"
    # Fix upstream PAD-US typo "Oaha" -> "Oahe"
    unit = re.sub(r"\bOaha\b", "Oahe", unit)
    # W3L3-03 / W3L1-04 / W4L2-02 guard: National Forests misclassified as STATE/PUBLIC/FEDERAL/OTHF/LOCAL -> USFS
    if code in ("STATE", "PUBLIC", "FEDERAL", "OTHF", "OTHS", "LOCAL", "FED", "SCDNR", "KDFWR") and re.search(
        r"\bnational\s+forest\b", unit, re.IGNORECASE
    ):
        code = "USFS"
    # W4L3-04 / W5L3-01: Baxter State Park & MD/state parks classified as wildlife/trust -> SPR
    # Genuine MD WMAs & State Forests MUST remain MDDNR wildlife/forest land!
    des_tp = (clean_str(get_prop_ci(p, "Des_Tp", "DESIG", "DESIGNATION")) or "").strip().upper()
    managed_by = (clean_str(get_prop_ci(p, "ManagedBy", "MANAGED_BY")) or "").strip().lower()
    is_wma_or_sf = des_tp in ("WMA", "SF", "SFD", "CFL", "SFN") or bool(
        re.search(r"\b(?:wildlife\s+management\s+area|wma|state\s+forest|chesapeake\s+forest|sf)\b", unit, re.IGNORECASE)
    )
    if re.search(r"\bbaxter\s+state\s+park\b", unit, re.IGNORECASE):
        code = "SPR"
    elif code in ("MDDNR", "MEBPL", "STATE") and not is_wma_or_sf and (
        des_tp in ("SP", "SP-B", "NEA", "NRMA", "RT", "HCF")
        or "maryland park service" in managed_by
        or re.search(
            r"\b(?:state\s+park|state\s+battlefield|natural\s+environment\s+area|natural\s+resource\s+management\s+area)\b",
            unit,
            re.IGNORECASE,
        )
        or re.search(r"\b(?:sp|nrma|nea)$", unit, re.IGNORECASE)
    ):
        code = "SPR"
    elif (
        state_name.strip().lower() == "maryland"
        and code == "STATE"
        and re.search(r"\b(?:wildlife\s+management\s+area|wma)\b", unit, re.IGNORECASE)
    ):
        code = "MDDNR"
    # W4L1-01 / W4L2-01: USACE civil-works reservoirs misclassified as DOD -> USACE
    if code == "DOD" and re.search(
        r"\b(?:recreation\s+area|public\s+use\s+area|reservoir|lake|dam|lock\s+and\s+dam|rv\s+recreation)\b",
        unit,
        re.IGNORECASE,
    ) and not re.search(
        r"\b(?:fort|base|afb|air\s+force|arsenal|proving\s+ground|depot|range|camp|naval|navy|ammunition|missile|marine\s+corps|armory|guard|radar|test\s+site)\b",
        unit,
        re.IGNORECASE,
    ):
        code = "USACE"
    unit = format_public_land_unit_name(unit, agency_code=code, desig=des_tp, from_wildland=from_wildland)
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {"agencyCode": code, "unitName": unit},
    }


def normalize_gmu_feature(
    feat: dict[str, Any],
    *,
    unit_label: str,
) -> dict[str, Any] | None:
    """Normalize a state GMU/WMU/DMU/Zone feature into `{districtNumber, districtName, region}`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    raw_num = clean_str(
        get_prop_ci(
            p,
            "SUBLABEL", "UNITSUB", "ZONE_NAM", "ZONE_LTR", "DMZ", "DEERMU", "AREA_ID", "DISTRICT_N",
            "DEERMANAGEMENTUNIT", "BOUNDARY", "IDENTIFIER", "UNITNAME",
            "GISDB_DIR", "COUNTY_NAME", "COUNTY",
            "GMU", "WMU", "WMU_ID", "DMU", "WMD", "UNIT", "UNIT_ID", "ZONE", "ZONE_ID",
            "DISTRICT", "SUBUNIT", "HUNT_UNIT", "DPA", "NAME", "UNIT_NAME",
        )
    ) or ""
    # Strip trailing ".0" from numeric GIS IDs like "3.0"
    if re.fullmatch(r"\d+\.0", raw_num):
        raw_num = raw_num[:-2]

    raw_nm = clean_str(
        get_prop_ci(
            p,
            "MANGEMENTUNITNAME", "MANAGEMENTUNITNAME", "ZONE_NAM", "UNITNAME",
            "GISDB_DIR", "COUNTY_NAME", "COUNTY",
            "NAME", "UNIT_NAME", "DMU_NAME", "GMU_NAME", "WMU_NAME", "ZONE_NAME", "LABEL", "SUBUNIT",
        )
    )

    ul_low = unit_label.strip().lower()
    if ul_low == "county" and raw_num:
        base_c = raw_num.title() if raw_num.isupper() else raw_num
        if base_c.lower().endswith((" county", " city", " parish", " borough")):
            num = base_c
            nm = base_c
        else:
            num = f"{base_c} County"
            nm = num
    else:
        num = raw_num
        # Shorten verbose CA Zone A parenthetical on map labels while preserving full name in districtName
        if num == "A (North Unit 160)":
            num = "A (North)"
        elif num == "A (South Unit 110)":
            num = "A (South)"

        if raw_nm:
            # Clean Michigan "DMU-003 Allegan County" -> "DMU 003 — Allegan County"
            mi_m = re.match(r"^DMU-(\w+)\s+(.+)$", raw_nm, re.IGNORECASE)
            if mi_m:
                nm = f"DMU {mi_m.group(1)} \u2014 {mi_m.group(2).strip()}"
            elif ul_low in raw_nm.lower():
                nm = raw_nm
            else:
                nm = f"{unit_label} {raw_nm}"
        else:
            nm = f"{unit_label} {num}".strip() if num else unit_label

    reg_raw = clean_str(get_prop_ci(p, "REGION", "REG", "DISTRICT_REGION", "IDNR_Regions", "ZONE_LTR", "AREA_NAME")) or ""
    if re.fullmatch(r"\d+\.0", reg_raw):
        reg_raw = reg_raw[:-2]
    reg = reg_raw
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {"districtNumber": num or nm, "districtName": nm, "region": reg},
    }


def normalize_bma_feature(
    feat: dict[str, Any],
    *,
    agency: str,
    polyline_buffer_deg: float = 0.00025,
) -> dict[str, Any] | None:
    """Normalize walk-in hunting / BMA / easement feature. Lightly buffers polylines (e.g. AK 17(b))."""
    geom = feat.get("geometry")
    if not geom:
        return None
    gtype = geom.get("type")
    if gtype in ("LineString", "MultiLineString") and polyline_buffer_deg > 0:
        try:
            shp = shape(geom)
            if not shp.is_empty:
                geom = mapping(shp.buffer(polyline_buffer_deg))
        except Exception:
            pass
    p = feat.get("properties") or {}
    name = (
        clean_str(
            get_prop_ci(
                p,
                "BMA_NAME", "NAME", "SITE_NAME", "AREA_NAME", "TRACT_NAME", "PROP_NAME",
                "EASEMENT_ID", "EIN", "CASEFILE", "WIA_NAME", "WIHA_NAME",
            )
        )
        or f"{agency} Walk-In Area"
    )
    num = clean_str(get_prop_ci(p, "BMA_NUM", "TRACT_ID", "SITE_ID", "ID", "EIN", "OBJECTID")) or ""
    perm = clean_str(get_prop_ci(p, "PERMISSION", "ACCESS_TYPE", "HUNT_TYPE", "PROGRAM", "SEASON")) or "Walk-In Access"
    pdf = clean_str(get_prop_ci(p, "PDF_URL", "MAP_URL", "URL", "HYPERLINK")) or ""
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {"bmaName": name, "bmaNumber": num, "permissionType": perm, "pdfMapUrl": pdf},
    }


def normalize_wilderness_feature(feat: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize NWPS/USFS wilderness feature with lowercase `wildernessname` + `gis_acres`."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    name = clean_str(get_prop_ci(p, "wildernessname", "NAME", "WILDERNESS", "UNIT_NAME"))
    if not name:
        return None
    acres = _parse_float(get_prop_ci(p, "gis_acres", "ACRES", "GIS_ACRES", "CALC_ACRES"))
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "wildernessname": name,
            "gis_acres": round(acres, 1) if acres is not None else 0.0,
        },
    }


_USFS_MVUM_SYMBOL_NAMES: dict[str, str] = {
    "1": "Roads open to all Vehicles, Yearlong",
    "2": "Roads open to all Vehicles, Seasonal",
    "3": "Roads open to highway legal vehicles only, Yearlong",
    "4": "Roads open to highway legal vehicles only, Seasonal",
    "5": "Trails open to all vehicles, Yearlong",
    "6": "Trails open to all vehicles, Seasonal",
    "7": 'Trails open to vehicles 50" or less in width, Yearlong',
    "8": 'Trails open to vehicles 50" or less in width, Seasonal',
    "9": "Trails open to motorcycles, Yearlong",
    "10": "Trails open to motorcycles, Seasonal",
    "11": "Special Designation, Yearlong",
    "12": "Special Designation, Seasonal",
    "16": 'Wheeled OHV <50", Yearlong',
    "17": 'Wheeled OHV <50", Seasonal',
}

# All 14 official USFS EDW MVUM per-vehicle open + *_datesopen column pairs (plus common aliases)
_MVUM_VEHICLE_SPECS: tuple[tuple[str, str, tuple[str, ...], tuple[str, ...]], ...] = (
    ("hwy", "Passenger Car", ("PASSENGERVEHICLE", "PASSENGERCAR"), ("PASSENGERVEHICLE_DATESOPEN", "PASSENGERCAR_DATESOPEN")),
    ("hwy", "High Clearance", ("HIGHCLEARANCEVEHICLE", "HIGHCLEARANCE"), ("HIGHCLEARANCEVEHICLE_DATESOPEN", "HIGHCLEARANCE_DATESOPEN")),
    ("hwy", "Truck", ("TRUCK",), ("TRUCK_DATESOPEN",)),
    ("hwy", "Bus", ("BUS",), ("BUS_DATESOPEN",)),
    ("hwy", "Motorhome", ("MOTORHOME",), ("MOTORHOME_DATESOPEN",)),
    (
        "gt50",
        '4WD >50"',
        ("FOURWD_GT50INCHES", "FOURWD_GT50", "WHEELED_OHV_GT50"),
        ("FOURWD_GT50_DATESOPEN", "FOURWD_GT50INCHES_DATESOPEN", "WHEELED_OHV_GT50_DATESOPEN"),
    ),
    ("gt50", '2WD >50"', ("TWOWD_GT50INCHES", "TWOWD_GT50"), ("TWOWD_GT50_DATESOPEN", "TWOWD_GT50INCHES_DATESOPEN")),
    (
        "gt50",
        'Tracked OHV >50"',
        ("TRACKED_OHV_GT50INCHES", "TRACKED_OHV_GT50"),
        ("TRACKED_OHV_GT50_DATESOPEN", "TRACKED_OHV_GT50INCHES_DATESOPEN"),
    ),
    (
        "gt50",
        'Other OHV >50"',
        ("OTHER_OHV_GT50INCHES", "OTHER_OHV_GT50"),
        ("OTHER_OHV_GT50_DATESOPEN", "OTHER_OHV_GT50INCHES_DATESOPEN"),
    ),
    ("lt50", 'ATV <=50"', ("ATV",), ("ATV_DATESOPEN",)),
    ("moto", "Motorcycle", ("MOTORCYCLE",), ("MOTORCYCLE_DATESOPEN",)),
    (
        "lt50",
        'Other Wheeled OHV <=50"',
        ("OTHERWHEELED_OHV", "OTHER_WHEELED_OHV"),
        ("OTHERWHEELED_OHV_DATESOPEN", "OTHER_WHEELED_OHV_DATESOPEN"),
    ),
    (
        "lt50",
        'Tracked OHV <=50"',
        ("TRACKED_OHV_LT50INCHES", "TRACKED_OHV_LT50"),
        ("TRACKED_OHV_LT50_DATESOPEN", "TRACKED_OHV_LT50INCHES_DATESOPEN"),
    ),
    (
        "lt50",
        'Other OHV <=50"',
        ("OTHER_OHV_LT50INCHES", "OTHER_OHV_LT50"),
        ("OTHER_OHV_LT50_DATESOPEN", "OTHER_OHV_LT50INCHES_DATESOPEN"),
    ),
)

_MVUM_PLACEHOLDER_NAMES: frozenset[str] = frozenset({
    "NO NAME", "UNNAMED", "UN-NAMED", "NONAME", "NO-NAME", "NOT NAMED",
})

_VALID_MVUM_VEHICLE_CLASSES: frozenset[str] = frozenset({
    "highway_4x4", "all_vehicles", "utv_sxs", "atv_50", "moto_singletrack",
})


def _clean_date_window(raw: str | None) -> str:
    s = clean_str(raw)
    if not s:
        return ""
    s = re.sub(r"\s*-\s*", "-", s)
    s = re.sub(r"\s*,\s*", ", ", s)
    s = re.sub(r"\s+", " ", s).strip()
    return s


def _is_yearlong_dates(s: str | None) -> bool:
    if not s:
        return False
    compact = re.sub(r"\s+", "", s).lower()
    return compact in ("01/01-12/31", "1/1-12/31", "01/01-12/30", "yearlong", "year-round")


def _is_open_flag(val: Any) -> bool:
    s = clean_str(val)
    if not s:
        return False
    return s.lower() in ("open", "y", "yes", "1", "true", "allowed")


def normalize_trail_feature(
    feat: dict[str, Any],
    *,
    include_non_terra: bool = False,
) -> dict[str, Any] | None:
    """Normalize USFS trail feature: filter non-TERRA snow/water trails and preserve bike/width/surface/e-bike fields."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}

    raw_tt = clean_str(get_prop_ci(p, "TRAIL_TYPE", "trail_type", "trailType"))
    if raw_tt is not None:
        trail_type = raw_tt.upper()
        if not include_non_terra and trail_type != "TERRA":
            return None
    else:
        trail_type = "TERRA"

    tname = clean_str(get_prop_ci(p, "trailName", "trail_name", "TRAIL_NAME", "NAME")) or ""
    tno = clean_str(get_prop_ci(p, "trailNumber", "trail_no", "TRAIL_NO", "ID")) or ""
    tclass = clean_str(get_prop_ci(p, "trailClass", "trail_class", "TRAIL_CLASS")) or ""
    allowed_terra = clean_str(
        get_prop_ci(p, "ALLOWED_TERRA_USE", "allowed_terra_use", "allowedTerraUse", "allowedUse")
    ) or ""

    # Motorized flag (idempotent on bool `motorized`, else USFS `TERRA_MOTORIZED` / use codes)
    raw_moto = get_prop_ci(p, "TERRA_MOTORIZED", "terra_motorized", "MOTORIZED", "motorized")
    if isinstance(raw_moto, bool):
        moto = raw_moto
    else:
        moto_str = str(raw_moto or "").strip().upper()
        if moto_str in ("Y", "YES", "1", "TRUE", "OPEN"):
            moto = True
        elif moto_str in ("N", "NO", "0", "FALSE", "CLOSED"):
            moto = False
        else:
            moto = (
                any(d in allowed_terra for d in ("4", "5", "6"))
                or any(
                    clean_str(get_prop_ci(p, col)) is not None
                    for col in (
                        "MOTORCYCLE_MANAGED", "MOTORCYCLE_ACCPT",
                        "ATV_MANAGED", "ATV_ACCPT",
                        "FOURWD_MANAGED", "FOURWD_ACCPT",
                    )
                )
            )

    # Bicycle legality (`ALLOWED_TERRA_USE` digit '3' = Bicycle, plus `BICYCLE_*` dates/flags)
    bike_allowed_raw = clean_str(get_prop_ci(p, "BICYCLE_ALLOWED", "bicycle_allowed", "bicycleAllowed"))
    bike_managed = _clean_date_window(get_prop_ci(p, "BICYCLE_MANAGED", "bicycle_managed"))
    bike_accpt = _clean_date_window(
        get_prop_ci(p, "BICYCLE_ACCPT", "bicycle_accpt", "BICYCLE_ACCPT_DISC", "bicycle_accpt_disc")
    )
    bike_restr = _clean_date_window(get_prop_ci(p, "BICYCLE_RESTRICTED", "bicycle_restricted"))
    bike_restr_yr = _is_yearlong_dates(bike_restr)
    has_raw_bike_cols = any(
        x for x in (bike_managed, bike_accpt, bike_restr)
    ) or (bike_allowed_raw is not None)

    if isinstance(p.get("bikeLegal"), bool) and not any((bike_managed, bike_accpt, bike_restr)):
        bike_legal = p["bikeLegal"]
        bicycle_allowed = bike_allowed_raw or ("yes" if bike_legal else "")
    elif bike_restr_yr:
        bike_legal = False
        bicycle_allowed = "no"
    elif bike_allowed_raw is not None:
        up_ba = bike_allowed_raw.upper()
        if up_ba in ("Y", "YES", "1", "TRUE", "OPEN", "MANAGED", "ACCEPTED"):
            bike_legal = True
            bicycle_allowed = bike_allowed_raw
        elif up_ba in ("N", "NO", "0", "FALSE", "CLOSED", "RESTRICTED", "PROHIBITED"):
            bike_legal = False
            bicycle_allowed = "no"
        elif re.search(r"\d{1,2}/\d{1,2}", bike_allowed_raw):
            bike_legal = True
            bicycle_allowed = _clean_date_window(bike_allowed_raw)
        else:
            bike_legal = "3" in allowed_terra
            bicycle_allowed = bike_allowed_raw
    elif bike_managed:
        bike_legal = True
        bicycle_allowed = bike_managed
    elif bike_accpt:
        bike_legal = True
        bicycle_allowed = bike_accpt
    elif "3" in allowed_terra:
        bike_legal = True
        bicycle_allowed = "yes"
    elif bike_restr:
        bike_legal = False
        bicycle_allowed = f"restricted ({bike_restr})"
    else:
        bike_legal = False
        bicycle_allowed = "" if not has_raw_bike_cols else "no"

    # E-bike legality (`E_BIKE_CLASS1..3_{MANAGED,ACCPT,RESTRICTED}` or explicit `EBIKE`/`ebike`)
    open_ebike_classes: list[str] = []
    any_ebike_restricted = False
    for cls_num in ("1", "2", "3"):
        c_restr = _clean_date_window(get_prop_ci(p, f"E_BIKE_CLASS{cls_num}_RESTRICTED"))
        c_open = (
            _clean_date_window(get_prop_ci(p, f"E_BIKE_CLASS{cls_num}_MANAGED"))
            or _clean_date_window(get_prop_ci(p, f"E_BIKE_CLASS{cls_num}_ACCPT"))
            or _clean_date_window(get_prop_ci(p, f"E_BIKE_CLASS{cls_num}_ACCPT_DISC"))
        )
        c_flag = get_prop_ci(p, f"E_BIKE_CLASS{cls_num}")
        if c_restr:
            any_ebike_restricted = True
        if (c_open or _is_open_flag(c_flag)) and not _is_yearlong_dates(c_restr):
            open_ebike_classes.append(f"class{cls_num}")

    raw_ebike = clean_str(get_prop_ci(p, "EBIKE", "ebike", "EBIKE_ALLOWED", "e_bike"))
    if open_ebike_classes:
        ebike_str = ",".join(open_ebike_classes)
        ebike_allowed = True
    elif raw_ebike is not None:
        ebike_str = raw_ebike
        ebike_allowed = raw_ebike.lower() not in (
            "n", "no", "0", "false", "restricted", "prohibited", "closed", "none",
        )
    elif isinstance(p.get("ebikeAllowed"), bool):
        ebike_allowed = p["ebikeAllowed"]
        ebike_str = "yes" if ebike_allowed else ""
    elif any_ebike_restricted:
        ebike_str = "restricted"
        ebike_allowed = False
    else:
        ebike_str = ""
        ebike_allowed = False

    surface = clean_str(get_prop_ci(p, "TRAIL_SURFACE", "trail_surface", "SURFACE", "surface")) or ""
    tread_width = clean_str(
        get_prop_ci(p, "TYPICAL_TREAD_WIDTH", "typical_tread_width", "treadWidth", "trailWidth", "TREAD_WIDTH")
    ) or ""
    trail_grade = clean_str(
        get_prop_ci(p, "TYPICAL_TRAIL_GRADE", "typical_trail_grade", "trailGrade", "TRAIL_GRADE")
    ) or ""

    seg_len = _parse_float(
        get_prop_ci(p, "lengthMiles", "segment_length", "SEGMENT_LENGTH", "GIS_MILES", "LENGTH_MILES", "MILES")
    )
    if seg_len is not None and seg_len > 0:
        length_mi = round(seg_len, 2)
    else:
        length_mi = geodesic_length_miles(geom)

    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "trailName": tname or (f"Trail #{tno}" if tno else "USFS Trail"),
            "trailNumber": tno,
            "trailClass": tclass,
            "trailType": trail_type,
            "motorized": moto,
            "lengthMiles": length_mi,
            "allowedTerraUse": allowed_terra,
            "allowedUse": allowed_terra,
            "bikeLegal": bike_legal,
            "bicycleAllowed": bicycle_allowed,
            "surface": surface,
            "treadWidth": tread_width,
            "trailWidth": tread_width,
            "trailGrade": trail_grade,
            "ebike": ebike_str,
            "ebikeAllowed": ebike_allowed,
        },
    }


def normalize_mvum_feature(
    feat: dict[str, Any],
    *,
    route_type: str | None = None,
) -> dict[str, Any] | None:
    """Normalize USFS MVUM road/trail feature with full symbol, vehicle-class, and 14-field seasonal date parsing."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}

    rid = clean_str(get_prop_ci(p, "roadId", "ID", "ROAD_ID", "RTE_NO", "TRAIL_NO", "FIELD_ID")) or ""
    raw_rnm = clean_str(get_prop_ci(p, "roadName", "NAME", "ROAD_NAME", "TRAIL_NAME")) or ""
    if raw_rnm.upper() in _MVUM_PLACEHOLDER_NAMES:
        raw_rnm = ""

    sym_code_raw = clean_str(get_prop_ci(p, "SYMBOL", "MVUM_SYMBOL"))
    sym_code = sym_code_raw.strip() if sym_code_raw else ""

    # Read MVUM_SYMBOL_NAME FIRST (falling back to SYMBOL_NAME / designation / SYMBOL code table)
    sym = clean_str(
        get_prop_ci(
            p,
            "MVUM_SYMBOL_NAME",
            "mvum_symbol_name",
            "SYMBOL_NAME",
            "symbol_name",
            "designation",
            "DESIGNATION",
        )
    )
    if not sym and sym_code in _USFS_MVUM_SYMBOL_NAMES:
        sym = _USFS_MVUM_SYMBOL_NAMES[sym_code]
    if not sym:
        sym = clean_str(get_prop_ci(p, "SBS_SYMBOL_NAME")) or ""

    # Determine routeType ("trail" vs "road") — NEVER mislabel trails as "FR {id}"!
    if route_type in ("road", "trail"):
        rtype = route_type
    else:
        existing_rt = (clean_str(get_prop_ci(p, "routeType", "ROUTE_TYPE")) or "").lower()
        if existing_rt in ("road", "trail"):
            rtype = existing_rt
        elif sym_code in ("5", "6", "7", "8", "9", "10", "16", "17"):
            rtype = "trail"
        elif sym_code in ("1", "2", "3", "4"):
            rtype = "road"
        elif any(
            clean_str(get_prop_ci(p, k)) is not None
            for k in ("TRAILSYSTEM", "TRAILSTATUS", "TRAILCLASS", "TRAIL_NO", "TRAIL_NAME")
        ):
            rtype = "trail"
        elif any(tok in sym.upper() for tok in ("TRAIL", '50"', "<50", "<=50", "MOTORCYCLE", "WHEELED OHV")):
            rtype = "trail"
        elif "ROAD" in sym.upper() or any(
            clean_str(get_prop_ci(p, k)) is not None
            for k in ("SYSTEM", "OPERATIONALMAINTLEVEL", "OPER_MAINT_LEVEL", "SURFACETYPE")
        ):
            rtype = "road"
        else:
            rtype = "road"

    # Parse ALL 14 USFS vehicle permission & *_datesopen columns
    allowed_labels: list[str] = []
    open_groups: set[str] = set()
    dates_by_label: list[tuple[str, str, str]] = []  # (group, label, date_str)
    for grp, label, open_keys, date_keys in _MVUM_VEHICLE_SPECS:
        open_val = get_prop_ci(p, *open_keys)
        date_val = _clean_date_window(get_prop_ci(p, *date_keys))
        open_str = (clean_str(open_val) or "").lower()
        is_open = open_str in ("open", "y", "yes", "1", "true", "allowed") or (
            not open_str
            and bool(date_val)
            and date_val.lower() not in ("closed", "none", "no", "n", "restricted")
        )
        if is_open:
            open_groups.add(grp)
            allowed_labels.append(label)
            if date_val:
                dates_by_label.append((grp, label, date_val))

    # Parse E-bike open flags on MVUM routes
    ebike_open_flags = [
        _is_open_flag(get_prop_ci(p, f"E_BIKE_CLASS{n}"))
        for n in ("1", "2", "3")
    ]
    if any(ebike_open_flags):
        ebike_allowed = True
    elif isinstance(p.get("ebikeAllowed"), bool):
        ebike_allowed = p["ebikeAllowed"]
    else:
        ebike_allowed = False

    # Consolidate 14 *_datesopen fields into clean `datesOpen`
    existing_dates_open = _clean_date_window(get_prop_ci(p, "datesOpen", "DATES_OPEN"))
    raw_seas = clean_str(get_prop_ci(p, "SEASONAL", "SEASONAL_NOTE", "seasonalNote")) or ""
    if dates_by_label:
        uniq_dates = list(dict.fromkeys(d for _, _, d in dates_by_label))
        if len(uniq_dates) == 1:
            dates_open = uniq_dates[0]
        else:
            # Compact per-group summary if vehicles have split seasonal windows
            grp_names = {"hwy": "Highway", "gt50": '>50" OHV', "lt50": 'ATV <=50"', "moto": "Moto"}
            grp_dates: dict[str, list[str]] = {}
            for grp, _, d in dates_by_label:
                bucket = grp_dates.setdefault(grp, [])
                if d not in bucket:
                    bucket.append(d)
            parts = [f"{grp_names[g]}: {', '.join(ds)}" for g, ds in grp_dates.items()]
            dates_open = "; ".join(parts)
    elif existing_dates_open:
        dates_open = existing_dates_open
    elif re.search(r"\d{1,2}/\d{1,2}", raw_seas):
        dates_open = _clean_date_window(raw_seas)
    else:
        dates_open = ""

    # Seasonal boolean & human-readable `seasonalNote`
    has_non_yearlong_dates = bool(dates_by_label) and any(
        not _is_yearlong_dates(d) for _, _, d in dates_by_label
    )
    if dates_by_label:
        is_s = has_non_yearlong_dates or ("SEASONAL" in sym.upper()) or (
            raw_seas.lower() not in ("", "n", "no", "none", "yearlong", "year-round", "0", "false")
            and not _is_yearlong_dates(raw_seas)
        )
    elif isinstance(p.get("seasonal"), bool) and not sym_code and "MVUM_SYMBOL_NAME" not in p:
        is_s = p["seasonal"]
    else:
        is_s = (
            ("SEASONAL" in sym.upper())
            or (
                raw_seas.lower() not in ("", "n", "no", "none", "yearlong", "year-round", "0", "false")
                and not _is_yearlong_dates(raw_seas)
            )
            or (bool(dates_open) and not _is_yearlong_dates(dates_open))
        )

    if is_s:
        if dates_open and not _is_yearlong_dates(dates_open):
            seasonal_note = dates_open
        elif raw_seas and raw_seas.lower() not in ("seasonal", "y", "yes", "true", "1"):
            seasonal_note = raw_seas
        else:
            seasonal_note = "Seasonal"
    else:
        seasonal_note = "Yearlong"

    # Classify into 5 canonical vehicle classes:
    # `highway_4x4`, `all_vehicles`, `utv_sxs`, `atv_50`, `moto_singletrack`
    existing_vc = (clean_str(get_prop_ci(p, "vehicleClass", "VEHICLE_CLASS")) or "").lower()
    sym_up = sym.upper()
    if sym_code in ("9", "10"):
        vehicle_class = "moto_singletrack"
    elif sym_code in ("7", "8", "16", "17"):
        vehicle_class = "atv_50"
    elif sym_code in ("3", "4"):
        vehicle_class = "highway_4x4"
    elif sym_code in ("1", "2", "5", "6"):
        vehicle_class = "all_vehicles"
    elif open_groups:
        hwy = "hwy" in open_groups
        gt50 = "gt50" in open_groups
        lt50 = "lt50" in open_groups
        moto = "moto" in open_groups
        if hwy and (lt50 or moto):
            vehicle_class = "all_vehicles"
        elif hwy:
            vehicle_class = "highway_4x4"
        elif gt50:
            vehicle_class = "utv_sxs"
        elif lt50:
            vehicle_class = "atv_50"
        elif moto:
            vehicle_class = "moto_singletrack"
        else:
            vehicle_class = "all_vehicles"
    elif existing_vc in _VALID_MVUM_VEHICLE_CLASSES:
        vehicle_class = existing_vc
    elif "MOTORCYCLE" in sym_up:
        vehicle_class = "moto_singletrack"
    elif any(tok in sym_up for tok in ('50"', "<50", "<=50", "50 INCH", "ATV")):
        vehicle_class = "atv_50"
    elif any(tok in sym_up for tok in ("UTV", "SXS", '60"', '62"', '64"', '65"', ">50")):
        vehicle_class = "utv_sxs"
    elif "HIGHWAY" in sym_up:
        vehicle_class = "highway_4x4"
    elif "ALL VEHICLE" in sym_up:
        vehicle_class = "all_vehicles"
    else:
        vehicle_class = "all_vehicles" if rtype == "road" else "atv_50"

    # Never collapse designation to "Designated Motorized Road"
    if not sym:
        default_desig = {
            "highway_4x4": "Roads open to highway legal vehicles only",
            "all_vehicles": "Trails open to all vehicles" if rtype == "trail" else "Roads open to all Vehicles",
            "utv_sxs": 'Trails open to >50" OHV / UTV' if rtype == "trail" else 'Roads open to >50" OHV / UTV',
            "atv_50": 'Trails open to vehicles 50" or less in width',
            "moto_singletrack": "Trails open to motorcycles",
        }
        sym = default_desig.get(vehicle_class, "Designated Motorized Route")

    # Allowed vehicles human-readable summary
    if allowed_labels:
        allowed_vehicles = ", ".join(allowed_labels)
    else:
        existing_av = clean_str(get_prop_ci(p, "allowedVehicles", "ALLOWED_VEHICLES"))
        if existing_av:
            allowed_vehicles = existing_av
        else:
            fallback_av = {
                "highway_4x4": "Highway Legal Vehicles Only",
                "all_vehicles": "All Motorized Vehicles",
                "utv_sxs": 'OHV >50" / UTV / SxS',
                "atv_50": 'ATV <=50", Motorcycle',
                "moto_singletrack": "Motorcycle Only",
            }
            allowed_vehicles = fallback_av.get(vehicle_class, "Motorized Vehicles")

    # Display name: NEVER prefix trails as "FR {id}"!
    if raw_rnm:
        display_name = raw_rnm
    elif rtype == "trail":
        display_name = f"Trail {rid}" if rid else "USFS Motorized Trail"
    else:
        display_name = f"FR {rid}" if rid else "USFS Motorized Road"

    existing_tw = clean_str(get_prop_ci(p, "trailWidth", "TRAIL_WIDTH"))
    if existing_tw:
        trail_width = existing_tw
    elif vehicle_class == "atv_50":
        trail_width = '<=50"'
    elif vehicle_class == "moto_singletrack":
        trail_width = "Singletrack"
    elif vehicle_class == "utv_sxs":
        trail_width = '>50"'
    else:
        trail_width = ""

    surface = clean_str(get_prop_ci(p, "SURFACETYPE", "SURFACE_TYPE", "SURFACE", "surface")) or ""
    maint_level = clean_str(
        get_prop_ci(p, "OPERATIONALMAINTLEVEL", "OPER_MAINT_LEVEL", "MAINT_LEVEL", "maintLevel")
    ) or ""

    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "roadId": rid,
            "roadName": display_name,
            "designation": sym,
            "routeType": rtype,
            "vehicleClass": vehicle_class,
            "allowedVehicles": allowed_vehicles,
            "seasonal": is_s,
            "datesOpen": dates_open,
            "seasonalNote": seasonal_note,
            "surface": surface,
            "maintLevel": maint_level,
            "trailWidth": trail_width,
            "ebikeAllowed": ebike_allowed,
        },
    }


def normalize_burn_feature(feat: dict[str, Any], *, current_year: int = CURRENT_YEAR) -> dict[str, Any] | None:
    """Normalize NIFC historic wildfire perimeter (`FIRE_YEAR >= 2000`, `GIS_ACRES >= 25`)."""
    geom = feat.get("geometry")
    if not geom:
        return None
    p = feat.get("properties") or {}
    yr_raw = get_prop_ci(p, "FIRE_YEAR", "FIREYEAR", "attr_FireDiscoveryDateTime", "poly_CreateDate", "YEAR")
    if yr_raw is None:
        return None
    try:
        m = re.search(r"(19|20)\d{2}", str(yr_raw))
        if not m:
            return None
        yr = int(m.group(0))
    except (TypeError, ValueError):
        return None
    acres = _parse_float(get_prop_ci(p, "GIS_ACRES", "poly_GISAcres", "ACRES", "TOTAL_ACRES")) or 0.0
    if yr < 2000 or (0 < acres < 25):
        return None
    fn = (clean_str(get_prop_ci(p, "INCIDENT", "poly_IncidentName", "FIRE_NAME", "NAME")) or "Wildfire").title()
    age = max(0, current_year - yr)
    band = "recent" if age <= 5 else ("prime" if age <= 12 else "older")
    return {
        "type": "Feature",
        "geometry": geom,
        "properties": {
            "fireName": fn,
            "fireYear": yr,
            "acres": int(round(acres)),
            "burnBand": band,
            "label": f"{fn} ({yr})",
        },
    }


def normalize_access_feature(
    feat: dict[str, Any],
    *,
    agency: str,
    default_site_type: str = "WMA",
) -> dict[str, Any] | None:
    """Normalize public access feature into a Point (`mt_fwp_access`), converting polygons to centroids."""
    geom = feat.get("geometry")
    if not geom:
        return None
    ctr = approx_centroid(geom)
    if not ctr:
        return None
    lat, lon = ctr
    p = feat.get("properties") or {}
    sname = (
        clean_str(
            get_prop_ci(
                p,
                "NAME", "SITE_NAME", "PROP_NAME", "PROPERTY_NAME", "AREA_NAME",
                "WMA_NAME", "UNIT_NAME", "ACCESS_NAME", "FACILITY", "RAMP_NAME", "PARK_NAME", "LABEL",
            )
        )
        or f"{agency} Public Access"
    )
    stype_raw = (clean_str(get_prop_ci(p, "SITE_TYPE", "TYPE", "CATEGORY", "FACILITY_TYPE")) or "").upper()
    if any(k in stype_raw for k in ("BOAT", "FISH", "RAMP", "LAUNCH", "FAS")):
        site_type = "FAS"
    elif "PARK" in stype_raw:
        site_type = "PARK"
    else:
        site_type = default_site_type
    boat = clean_str(get_prop_ci(p, "BOAT", "BOAT_RAMP", "BOAT_LAUNCH", "BOATING")) or ""
    camp = clean_str(get_prop_ci(p, "CAMPING", "CAMP")) or ""
    return {
        "type": "Feature",
        "geometry": {"type": "Point", "coordinates": [lon, lat]},
        "properties": {
            "siteName": sname,
            "siteType": site_type,
            "boatFacility": boat,
            "camping": camp,
            "hunting": "Yes",
            "huntAccess": f"{agency} Public Access",
        },
    }


class StreamingGeoParquetWriter:
    """Bounded-memory EPSG:4326 Zstd GeoParquet v1.1.0 writer for fixed schemas.

    Flushes fixed-size Arrow row groups directly to disk (default 25,000 rows,
    ~15-30 MiB peak RAM even for 5M+ statewide parcel files) and writes the
    final GeoParquet v1.1.0 `geo` footer metadata (`bbox`, `geometry_types`,
    EPSG:4326 PROJJSON) on `close()` without rewriting any data bytes.
    """

    def __init__(
        self,
        out_path: Path,
        columns_schema: list[tuple[str, pa.DataType]],
        *,
        compression: str = "zstd",
        batch_size: int = 25_000,
    ) -> None:
        self.out_path = Path(out_path)
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        self.columns_schema = list(columns_schema)
        self.compression = compression
        self.batch_size = max(1, int(batch_size))

        fields = [pa.field(name, dtype) for name, dtype in self.columns_schema]
        fields.append(pa.field("geometry", pa.binary()))
        self._schema = pa.schema(fields)
        self._writer = pq.ParquetWriter(
            self.out_path,
            self._schema,
            compression=self.compression,
            store_schema=False,
        )
        self._buf_cols: dict[str, list[Any]] = {name: [] for name, _ in self.columns_schema}
        self._buf_wkb: list[bytes] = []
        self._geom_types: set[str] = set()
        self._minx = 1e9
        self._miny = 1e9
        self._maxx = -1e9
        self._maxy = -1e9
        self.row_count: int = 0
        self.bbox: list[float] | None = None
        self._closed: bool = False

    def __enter__(self) -> "StreamingGeoParquetWriter":
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        if not self._closed:
            if exc_type is None:
                self.close()
            else:
                self.abort()

    def write_feature(
        self,
        feature: dict[str, Any],
        *,
        geom_shape: Any | None = None,
    ) -> bool:
        """Append one GeoJSON feature dict; flushes a row group automatically when full."""
        if self._closed:
            raise RuntimeError("Cannot write to a closed StreamingGeoParquetWriter")
        g = feature.get("geometry")
        if not g and geom_shape is None:
            return False
        try:
            shp = geom_shape if geom_shape is not None else shape(g)
            if shp.is_empty:
                return False
            wkb = to_wkb(shp)
            b = shp.bounds
        except Exception:
            return False

        if b[0] < self._minx:
            self._minx = b[0]
        if b[1] < self._miny:
            self._miny = b[1]
        if b[2] > self._maxx:
            self._maxx = b[2]
        if b[3] > self._maxy:
            self._maxy = b[3]
        self._geom_types.add(shp.geom_type)

        props = feature.get("properties") or {}
        for name, dtype in self.columns_schema:
            v = props.get(name)
            if v is not None:
                if pa.types.is_string(dtype):
                    v = str(v)
                elif pa.types.is_boolean(dtype):
                    v = bool(v)
                elif pa.types.is_integer(dtype):
                    try:
                        v = int(v)
                    except (TypeError, ValueError):
                        v = None
                elif pa.types.is_floating(dtype):
                    try:
                        v = float(v)
                    except (TypeError, ValueError):
                        v = None
            self._buf_cols[name].append(v)
        self._buf_wkb.append(wkb)
        self.row_count += 1

        if len(self._buf_wkb) >= self.batch_size:
            self._flush()
        return True

    def _flush(self) -> None:
        if not self._buf_wkb:
            return
        arrays: dict[str, pa.Array] = {
            name: pa.array(self._buf_cols[name], type=dtype)
            for name, dtype in self.columns_schema
        }
        arrays["geometry"] = pa.array(self._buf_wkb, type=pa.binary())
        self._writer.write_table(pa.table(arrays, schema=self._schema))
        for lst in self._buf_cols.values():
            lst.clear()
        self._buf_wkb.clear()

    def close(self) -> tuple[int, list[float] | None]:
        """Flush remaining rows, embed GeoParquet v1.1.0 footer metadata, and close."""
        if self._closed:
            return self.row_count, self.bbox
        self._flush()
        if self.row_count == 0:
            empty_arrays: dict[str, pa.Array] = {
                name: pa.array([], type=dtype)
                for name, dtype in self.columns_schema
            }
            empty_arrays["geometry"] = pa.array([], type=pa.binary())
            self._writer.write_table(pa.table(empty_arrays, schema=self._schema))
        self.bbox = (
            [round(self._minx, 6), round(self._miny, 6), round(self._maxx, 6), round(self._maxy, 6)]
            if self.row_count > 0 and self._minx <= self._maxx
            else None
        )
        geo_meta: dict[str, Any] = {
            "version": "1.1.0",
            "primary_column": "geometry",
            "columns": {
                "geometry": {
                    "encoding": "WKB",
                    "geometry_types": sorted(self._geom_types),
                    "crs": EPSG_4326_PROJJSON,
                }
            },
        }
        if self.bbox:
            geo_meta["columns"]["geometry"]["bbox"] = self.bbox
        self._writer.add_key_value_metadata({
            b"geo": json.dumps(geo_meta, separators=(",", ":")).encode("utf-8"),
        })
        self._writer.close()
        self._closed = True
        return self.row_count, self.bbox

    def abort(self) -> None:
        """Close and delete partial Parquet file after an aborted stream."""
        if not self._closed:
            try:
                self._writer.close()
            except Exception:
                pass
            self._closed = True
        self.out_path.unlink(missing_ok=True)


def write_geoparquet(
    features: Iterable[dict[str, Any]],
    out_path: Path,
    *,
    columns_schema: list[tuple[str, pa.DataType]] | None = None,
    compression: str = "zstd",
) -> tuple[int, list[float] | None]:
    """Write GeoJSON Feature iterable into an EPSG:4326 Zstd GeoParquet v1.1.0 file.

    Returns `(row_count, bbox_4)` where `bbox_4` is `[minx, miny, maxx, maxy]` or None if empty.
    Writes a valid schema-complete 0-row GeoParquet when `features` is empty.
    """
    out_path = Path(out_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    if columns_schema:
        with StreamingGeoParquetWriter(out_path, columns_schema, compression=compression) as writer:
            for f in features:
                writer.write_feature(f)
        return writer.row_count, writer.bbox

    feat_list = list(features)
    geom_wkb: list[bytes | None] = []
    geom_types: set[str] = set()
    minx = miny = 1e9
    maxx = maxy = -1e9
    prop_rows: list[dict[str, Any]] = []

    for f in feat_list:
        g = f.get("geometry")
        if not g:
            continue
        try:
            shp = shape(g)
            if shp.is_empty:
                continue
            wkb = to_wkb(shp)
            b = shp.bounds
            if b[0] < minx:
                minx = b[0]
            if b[1] < miny:
                miny = b[1]
            if b[2] > maxx:
                maxx = b[2]
            if b[3] > maxy:
                maxy = b[3]
            geom_types.add(shp.geom_type)
            geom_wkb.append(wkb)
            prop_rows.append(f.get("properties") or {})
        except Exception:
            continue

    n_rows = len(geom_wkb)
    bbox = [round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6)] if n_rows > 0 and minx <= maxx else None

    col_names: list[str] = []
    seen_c: set[str] = set()
    for pr in prop_rows:
        for k in pr:
            if k != "geometry" and k not in seen_c:
                seen_c.add(k)
                col_names.append(k)
    arrays: dict[str, pa.Array] = {}
    for c in col_names:
        vals = [pr.get(c) for pr in prop_rows]
        # Normalize mixed types cleanly to string if heterogeneous
        non_null_types = {type(v) for v in vals if v is not None}
        if len(non_null_types) > 1 and not (non_null_types <= {int, float}):
            vals = [str(v) if v is not None else None for v in vals]
        arrays[c] = pa.array(vals)
    arrays["geometry"] = pa.array(geom_wkb, type=pa.binary())
    table = pa.table(arrays)

    geo_meta: dict[str, Any] = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": sorted(geom_types),
                "crs": EPSG_4326_PROJJSON,
            }
        },
    }
    if bbox:
        geo_meta["columns"]["geometry"]["bbox"] = bbox

    existing_meta = dict(table.schema.metadata or {})
    existing_meta[b"geo"] = json.dumps(geo_meta, separators=(",", ":")).encode("utf-8")
    table = table.replace_schema_metadata(existing_meta)
    pq.write_table(table, out_path, compression=compression)
    return n_rows, bbox


def read_geoparquet_features(path: Path) -> list[dict[str, Any]]:
    """Read a GeoParquet file back into GeoJSON Feature dicts."""
    table = pq.read_table(path)
    if table.num_rows == 0:
        return []
    geom_col = "geometry"
    meta = table.schema.metadata or {}
    if b"geo" in meta:
        try:
            gm = json.loads(meta[b"geo"].decode("utf-8"))
            geom_col = gm.get("primary_column") or geom_col
        except Exception:
            pass
    if geom_col not in table.column_names:
        for cand in ("geometry", "SHAPE", "geom", "wkb_geometry"):
            if cand in table.column_names:
                geom_col = cand
                break
    prop_cols = [c for c in table.column_names if c != geom_col]
    py_cols = {c: table[c].to_pylist() for c in prop_cols}
    wkb_list = table[geom_col].to_pylist()

    out: list[dict[str, Any]] = []
    for i, wkb in enumerate(wkb_list):
        if not wkb:
            continue
        try:
            shp = from_wkb(wkb)
            if shp.is_empty:
                continue
            props = {c: py_cols[c][i] for c in prop_cols if py_cols[c][i] is not None}
            out.append({"type": "Feature", "geometry": mapping(shp), "properties": props})
        except Exception:
            continue
    return out


# Full US state FIPS & name maps for 2026 USGS GNIS (which uses `state_name` + `state_numeric`, no `state_alpha`)
_FIPS_TO_USPS: dict[str, str] = {
    "01": "AL", "02": "AK", "04": "AZ", "05": "AR", "06": "CA", "08": "CO", "09": "CT",
    "10": "DE", "11": "DC", "12": "FL", "13": "GA", "15": "HI", "16": "ID", "17": "IL",
    "18": "IN", "19": "IA", "20": "KS", "21": "KY", "22": "LA", "23": "ME", "24": "MD",
    "25": "MA", "26": "MI", "27": "MN", "28": "MS", "29": "MO", "30": "MT", "31": "NE",
    "32": "NV", "33": "NH", "34": "NJ", "35": "NM", "36": "NY", "37": "NC", "38": "ND",
    "39": "OH", "40": "OK", "41": "OR", "42": "PA", "44": "RI", "45": "SC", "46": "SD",
    "47": "TN", "48": "TX", "49": "UT", "50": "VT", "51": "VA", "53": "WA", "54": "WV",
    "55": "WI", "56": "WY",
}
_STATE_NAME_TO_USPS: dict[str, str] = {
    "ALABAMA": "AL", "ALASKA": "AK", "ARIZONA": "AZ", "ARKANSAS": "AR", "CALIFORNIA": "CA",
    "COLORADO": "CO", "CONNECTICUT": "CT", "DELAWARE": "DE", "DISTRICT OF COLUMBIA": "DC",
    "FLORIDA": "FL", "GEORGIA": "GA", "HAWAII": "HI", "IDAHO": "ID", "ILLINOIS": "IL",
    "INDIANA": "IN", "IOWA": "IA", "KANSAS": "KS", "KENTUCKY": "KY", "LOUISIANA": "LA",
    "MAINE": "ME", "MARYLAND": "MD", "MASSACHUSETTS": "MA", "MICHIGAN": "MI", "MINNESOTA": "MN",
    "MISSISSIPPI": "MS", "MISSOURI": "MO", "MONTANA": "MT", "NEBRASKA": "NE", "NEVADA": "NV",
    "NEW HAMPSHIRE": "NH", "NEW JERSEY": "NJ", "NEW MEXICO": "NM", "NEW YORK": "NY",
    "NORTH CAROLINA": "NC", "NORTH DAKOTA": "ND", "OHIO": "OH", "OKLAHOMA": "OK", "OREGON": "OR",
    "PENNSYLVANIA": "PA", "RHODE ISLAND": "RI", "SOUTH CAROLINA": "SC", "SOUTH DAKOTA": "SD",
    "TENNESSEE": "TN", "TEXAS": "TX", "UTAH": "UT", "VERMONT": "VT", "VIRGINIA": "VA",
    "WASHINGTON": "WA", "WEST VIRGINIA": "WV", "WISCONSIN": "WI", "WYOMING": "WY",
}


def parse_gnis_zip_for_states(
    gnis_zip_path: Path,
    target_states_upper: set[str] | None = None,
) -> list[dict[str, Any]]:
    """Parse USGS GNIS `DomesticNames_AllStates_Text.zip` or `DomesticNames_National_Text.zip`."""
    rows: list[dict[str, Any]] = []
    with zipfile.ZipFile(gnis_zip_path, "r") as zf:
        txt_members = [m for m in zf.namelist() if m.lower().endswith(".txt") and "domesticnames" in m.lower()]
        if not txt_members:
            txt_members = [m for m in zf.namelist() if m.lower().endswith(".txt")]

        for member in txt_members:
            m_st = re.search(r"_([A-Z]{2})\.txt$", member, re.IGNORECASE)
            file_st = m_st.group(1).upper() if m_st else ""
            if target_states_upper is not None and file_st and file_st not in target_states_upper:
                continue

            with zf.open(member, "r") as raw_fh:
                text_fh = io.TextIOWrapper(raw_fh, encoding="utf-8-sig", errors="replace", newline="")
                reader = csv.DictReader(text_fh, delimiter="|")
                if not reader.fieldnames:
                    continue
                for r in reader:
                    st = (r.get("state_alpha") or r.get("STATE_ALPHA") or "").strip().upper()
                    if len(st) != 2:
                        fips = (r.get("state_numeric") or r.get("STATE_NUMERIC") or "").strip().zfill(2)
                        st = _FIPS_TO_USPS.get(fips, "")
                    if len(st) != 2:
                        sname = (r.get("state_name") or r.get("STATE_NAME") or "").strip().upper()
                        st = _STATE_NAME_TO_USPS.get(sname, file_st)
                    if target_states_upper is not None and st not in target_states_upper:
                        continue
                    fclass = (r.get("feature_class") or r.get("FEATURE_CLASS") or "").strip()
                    kind = GNIS_CLASS_TO_KIND.get(fclass)
                    if not kind:
                        continue
                    name = clean_str(r.get("feature_name") or r.get("FEATURE_NAME"))
                    if not name:
                        continue
                    lat = _parse_float(r.get("prim_lat_dec") or r.get("PRIM_LAT_DEC"))
                    lon = _parse_float(r.get("prim_long_dec") or r.get("PRIM_LONG_DEC"))
                    if lat is None or lon is None or (lat == 0.0 and lon == 0.0):
                        continue
                    if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0):
                        continue
                    county = clean_str(r.get("county_name") or r.get("COUNTY_NAME"))
                    elev_ft = _parse_float(r.get("elev_in_ft") or r.get("ELEV_IN_FT"))
                    sub_parts = []
                    if county:
                        sub_parts.append(f"{county} County")
                    sub_parts.append(fclass)
                    if elev_ft is not None and elev_ft > 0 and kind in ("PEAK", "PASS"):
                        sub_parts.append(f"{int(round(elev_ft)):,} ft")
                    subtitle = " \u2022 ".join(sub_parts)
                    rows.append({
                        "state_alpha": st,
                        "title": name,
                        "subtitle": subtitle,
                        "kind": kind,
                        "lat": round(lat, 5),
                        "lon": round(lon, 5),
                    })
    return rows


def init_search_db(db_path: Path, seed_places: list[Any] | None = None, reset: bool = True) -> sqlite3.Connection:
    """Create `{st}_search.db` with Outland Maps' exact FTS5 schema (single-thread only!)."""
    db_path.parent.mkdir(parents=True, exist_ok=True)
    if reset and db_path.exists():
        db_path.unlink()
    for sidecar in (db_path.with_name(db_path.name + "-wal"), db_path.with_name(db_path.name + "-shm")):
        sidecar.unlink(missing_ok=True)
    conn = sqlite3.connect(str(db_path))
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=OFF;")
    cur.execute("PRAGMA synchronous=OFF;")
    cur.execute(
        "CREATE TABLE IF NOT EXISTS places ("
        "id INTEGER PRIMARY KEY AUTOINCREMENT, "
        "title TEXT NOT NULL, "
        "subtitle TEXT NOT NULL, "
        "kind TEXT NOT NULL, "
        "lat REAL NOT NULL, "
        "lon REAL NOT NULL);"
    )
    cur.execute(
        "CREATE VIRTUAL TABLE IF NOT EXISTS places_fts USING fts5("
        "title, subtitle, kind, content='places', content_rowid='id', "
        "tokenize='unicode61 remove_diacritics 2');"
    )
    if reset and seed_places:
        cur.executemany(
            "INSERT INTO places(title, subtitle, kind, lat, lon) VALUES (?,?,?,?,?)",
            seed_places,
        )
    conn.commit()
    return conn


def finalize_search_db(conn: sqlite3.Connection, db_path: Path | None = None) -> dict[str, Any]:
    """Rebuild FTS5, switch to DELETE journal mode, VACUUM, close, and verify read-only access."""
    cur = conn.cursor()
    cur.execute("INSERT INTO places_fts(places_fts) VALUES('rebuild');")
    conn.commit()
    cur.execute("PRAGMA journal_mode=DELETE;")
    cur.execute("VACUUM;")
    conn.commit()
    total_rows = int(cur.execute("SELECT COUNT(*) FROM places;").fetchone()[0])
    by_kind = {
        str(k): int(v)
        for k, v in cur.execute("SELECT kind, COUNT(*) FROM places GROUP BY kind;").fetchall()
    }
    conn.close()

    read_only_ok = True
    if db_path is not None:
        for sidecar in (db_path.with_name(db_path.name + "-wal"), db_path.with_name(db_path.name + "-shm")):
            if sidecar.exists():
                sidecar.unlink(missing_ok=True)
        ro = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
        try:
            ic = ro.execute("PRAGMA integrity_check;").fetchone()
            read_only_ok = bool(ic and ic[0] == "ok")
        finally:
            ro.close()

    return {
        "totalRows": total_rows,
        "byKind": by_kind,
        "ftsRebuilt": True,
        "readOnlyVerified": read_only_ok,
    }
