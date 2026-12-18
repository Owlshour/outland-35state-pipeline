#!/usr/bin/env python3
"""
In-place MVT `isGov` & `ownerName` healer for `{st}_parcels.pmtiles`.

Fixes live R2 parcel archives where public lands (federal/state/DLNR/MDNR/NPS/USFS/USFWS/BLM/etc.)
were erroneously stamped `isGov=false` / `"Private Landowner"` (Wave 2 findings `W2L3-03` HI,
`W2L2-01` MI, `W2L1-05` WY).

Design guarantees:
- Preserves 100% of parcel geometries, feature IDs, and non-(`isGov`, `ownerName`) attributes
  bit-for-bit across all zoom levels (`z10..z14`), leaving untouched tiles verbatim.
- Spatially cross-checks ONLY eligible parcels (`isGov=false` with blank/redacted `"Private Landowner"`
  or government-keyword `ownerName` or placeholder ID) against that state's freshly healed
  authoritative `{st}_public_hunt.pmtiles` (`public_lands` verified public agency polygons).
- NEVER flips genuine named private landowners/ranches/inholdings.
- Aggregates whole-parcel overlap across `max_z` tile seams when `(parcelId, bbox)` or unique
  `parcelId` is available so multi-tile parcels get 100% consistent decisions across all zooms
  and tile boundaries, with exact per-tile spatial fallback for non-unique/placeholder parcel IDs
  (e.g., WY `00000000000400`).
- Writes valid Hilbert-ordered clustered PMTiles v3, verifies with `pmtiles.exe verify` +
  `tests/code/validators.py`, uploads directly to R2 (`outland-wy-packs` for `wy`,
  `outland-35state-staging/states/{st}/ready/` for `hi`/`mi`), atomically updates ONLY
  `sizeBytes` + `sha256` on `{st}_parcels.pmtiles` in that state's live manifest with strict
  zero-loss preservation assertions, and verifies live HTTPS `HEAD` + HTTP Range spot tiles.
"""
from __future__ import annotations

import argparse
import concurrent.futures
import copy
import gzip
import hashlib
import json
import os
import re
import shutil
import struct
import subprocess
import sys
import time
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

import boto3
from boto3.s3.transfer import TransferConfig
import mercantile
import requests
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from shapely.affinity import affine_transform
from shapely.geometry import Point, Polygon, box
from shapely.ops import unary_union
from shapely.prepared import prep
from shapely.strtree import STRtree

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from pipeline.core.config import find_pmtiles_bin
from pipeline.core.schema import GOV_KEYWORDS
from pipeline.core.vector_tiler import _encode_mvt_value, _encode_varint, _pb_bytes, _pb_packed_uint32, _pb_varint
from pipeline.orchestrator.r2_sync import (
    STAGING_BUCKET,
    _is_precondition_failed_exc,
    compute_sha256,
    load_r2_credentials,
)
from pipeline.trails_rec.common_trails import PROD_15_STATES, STATE_NAMES as ALL_STATE_NAMES
from tests.code import validators as V

# Verified public-land agencies eligible to mark overlapping redacted parcels `isGov=true`.
# Explicitly EXCLUDES private/non-gov/tribal/CFA codes: PVT, PRIVATE, NGO, NONPROFIT, TNC,
# UNK, UNKNOWN, JNT, PUBLIC, TRIBAL, MDNR_CFA, CFA, "".
VERIFIED_PUB_AGENCIES: frozenset[str] = frozenset({
    "USFS", "NPS", "USFWS", "BLM", "USBR", "DOD", "USACE", "FED", "TVA",
    "DLNR", "DHHL", "STATE", "STATE_PARK", "SPR", "MDNR", "WGFD", "WADNR", "WDFW",
    "PADCNR", "PGC", "AZGFD", "NDOW", "GADNR", "TPWD", "NYSDEC", "MNDNR", "MASSWILDLIFE",
    "WMA", "DNR", "FWP", "IDFG", "WDNR", "VDWR", "FWC", "ODFW", "CPW", "UDWR", "NMDGF",
    "SDGFP", "NDGF", "NDTRUST", "NDFS", "NDPRD", "IADNR", "CTDEEP", "MEBPL", "MDIFW",
    "NJDEP", "DNREC", "MDDNR", "INDNR", "MDWFP", "NGPC", "NEBELF", "KDWP", "MDC", "MODNR",
    "KDFWR", "KYDF", "KYPARKS", "KNP", "LDWF", "ODWC", "SCDNR", "RIDEM", "IDNR",
    "LOCAL", "COUNTY", "MUNI", "CITY", "PARKS",
})

HIGH_PRIORITY_AGENCIES: frozenset[str] = frozenset({
    "NPS", "USFWS", "USFS", "BLM", "USBR", "DOD", "USACE", "FED", "TVA",
    "DLNR", "DHHL", "SPR", "STATE_PARK", "MDNR", "WGFD", "WADNR", "WDFW",
    "PADCNR", "PGC", "WDNR", "AZGFD", "NDOW", "WMA", "DNR",
    "SDGFP", "NDGF", "NDTRUST", "NDFS", "NDPRD", "IADNR", "CTDEEP", "MEBPL", "MDIFW",
    "NJDEP", "DNREC", "MDDNR", "INDNR", "MDWFP", "NGPC", "NEBELF", "KDWP", "MDC", "MODNR",
    "KDFWR", "KYDF", "KYPARKS", "KNP", "LDWF", "ODWC", "SCDNR", "RIDEM", "IDNR",
})

AGENCY_DISPLAY_NAMES: dict[str, str] = {
    "USFS": "U.S. Forest Service (USFS)",
    "NPS": "National Park Service (NPS)",
    "USFWS": "U.S. Fish & Wildlife Service (USFWS)",
    "BLM": "Bureau of Land Management (BLM)",
    "USBR": "Bureau of Reclamation (USBR)",
    "DOD": "U.S. Department of Defense (DOD)",
    "USACE": "U.S. Army Corps of Engineers (USACE)",
    "FED": "Federal Public Land",
    "TVA": "Tennessee Valley Authority (TVA)",
    "DLNR": "Hawaii DLNR",
    "DHHL": "Dept. of Hawaiian Home Lands (DHHL)",
    "MDNR": "Michigan DNR",
    "WDNR": "Wisconsin DNR",
    "WADNR": "Washington DNR",
    "WDFW": "Washington Dept. of Fish & Wildlife",
    "PADCNR": "Pennsylvania DCNR",
    "PGC": "Pennsylvania Game Commission",
    "AZGFD": "Arizona Game & Fish Dept.",
    "NDOW": "Nevada Dept. of Wildlife",
    "SDGFP": "South Dakota Game, Fish & Parks",
    "NDGF": "North Dakota Game & Fish",
    "NDTRUST": "North Dakota State Trust Land",
    "NDFS": "North Dakota Forest Service",
    "NDPRD": "North Dakota Parks & Recreation",
    "IADNR": "Iowa DNR",
    "CTDEEP": "Connecticut DEEP",
    "MEBPL": "Maine Bureau of Parks & Lands",
    "MDIFW": "Maine Dept. of Inland Fisheries & Wildlife",
    "NJDEP": "New Jersey DEP",
    "DNREC": "Delaware DNREC",
    "MDDNR": "Maryland DNR",
    "INDNR": "Indiana DNR",
    "MDWFP": "Mississippi DWFP",
    "NGPC": "Nebraska Game & Parks",
    "NEBELF": "Nebraska School Trust (BELF)",
    "KDWP": "Kansas Dept. of Wildlife & Parks",
    "MDC": "Missouri Dept. of Conservation",
    "MODNR": "Missouri DNR",
    "KDFWR": "Kentucky DFWR",
    "LDWF": "Louisiana DWF",
    "ODWC": "Oklahoma DWC",
    "SCDNR": "South Carolina DNR",
    "RIDEM": "Rhode Island DEM",
    "IDNR": "Illinois DNR",
    "SPR": "State Parks & Recreation",
    "STATE_PARK": "State Park",
    "WGFD": "Wyoming Game & Fish Dept.",
    "WMA": "Wildlife Management Area",
    "DNR": "Dept. of Natural Resources",
    "LOCAL": "Local Government / Public Park",
    "COUNTY": "County Public Land",
    "CITY": "Municipal Public Land",
    "MUNI": "Municipal Public Land",
    "PARKS": "Public Park",
}

STATE_NAMES: dict[str, str] = dict(ALL_STATE_NAMES)

REDACTED_OWNER_STRINGS: frozenset[str] = frozenset({
    "", "private landowner", "private", "unknown", "owner withheld", "withheld",
    "redacted", "none", "n/a", "na", "no owner", "not available", "unlisted",
    "null", "<null>", "exempt", "public", "public land", "tax exempt", "tax-exempt",
    "0", "-", "--", "unknown owner", "confidential",
})

APN_ONLY_OWNER_RE = re.compile(r"^\d[\d\-./\s]{4,}$")

AZ_COUNTY_MAP: dict[str, str] = {
    "1": "Apache", "2": "Cochise", "3": "Coconino", "4": "Gila",
    "5": "Graham", "6": "Greenlee", "7": "Maricopa", "8": "Mohave",
    "9": "Navajo", "10": "Pima", "11": "Pinal", "12": "Santa Cruz",
    "13": "Yavapai", "14": "Yuma", "15": "La Paz",
}

# Strictly anchored unambiguous federal/state government owners that can safely flip to
# isGov=true even along public-land boundary slivers where spatial overlap < threshold.
EXPLICIT_UNAMBIGUOUS_GOV_RE = re.compile(
    r"^(?:"
    r"U\.?\s*S\.?\s*(?:A\.?(?:/DEPT\.?\s*OF\s+INT.*)?|GOVERNMENT|GOVT\.?|FOREST\s+SERVICE|"
    r"DEPARTMENT\s+OF\s+(?:AGRICULTURE|THE\s+INTERIOR|DEFENSE)|"
    r"DEPT\.?\s+OF\s+(?:AGRICULTURE|THE\s+INTERIOR|DEFENSE)|"
    r"FISH\s*(?:&|AND)\s*WILDLIFE(?:\s+SERVICE)?|"
    r"ARMY\s+CORPS\s+OF\s+ENGINEERS|"
    r"BUREAU\s+OF\s+(?:LAND\s+MANAGEMENT|RECLAMATION))|"
    r"UNITED\s+STATES(?:\s+OF\s+AMERICA|\s+GOVERNMENT|\s+GOVT\.?|\s+FOREST\s+SERVICE|\s+DEPT\.?.*|\s+DEPARTMENT.*)?|"
    r"USDA\s+FOREST\s+SERVICE|"
    r"BUREAU\s+OF\s+(?:LAND\s+MANAGEMENT|RECLAMATION)|"
    r"NATIONAL\s+PARK\s+SERVICE|"
    r"STATE\s+OF\s+(?:WISCONSIN|ARIZONA|NEVADA|WASHINGTON|PENNSYLVANIA|MASSACHUSETTS|MICHIGAN|WYOMING|HAWAII|"
    r"SOUTH\s+DAKOTA|NORTH\s+DAKOTA|NEBRASKA|KANSAS|IOWA|MISSOURI|ILLINOIS|INDIANA|KENTUCKY|LOUISIANA|"
    r"MISSISSIPPI|OKLAHOMA|SOUTH\s+CAROLINA|MARYLAND|DELAWARE|NEW\s+JERSEY|CONNECTICUT|RHODE\s+ISLAND|MAINE)"
    r"(?:\s+(?:DNR|DCNR|DEEP|DEP|DEM|DNREC|DEPT\.?.*|DEPARTMENT.*|BOARD.*|LAND.*|PARKS.*|FOREST.*|GAME.*|WILDLIFE.*|TRUST.*|NATURAL\s+RESOURCES.*))?|"
    r"COMMONWEALTH\s+OF\s+(?:PENNSYLVANIA|MASSACHUSETTS|KENTUCKY|VIRGINIA)"
    r"(?:\s+(?:DCNR|DEPT\.?.*|DEPARTMENT.*|GAME.*|FISH.*|PARKS.*|FOREST.*|CONSERVATION.*))?|"
    r"(?:WISCONSIN|MICHIGAN|WASHINGTON|IOWA|INDIANA|ILLINOIS|MARYLAND|SOUTH\s+CAROLINA)\s+(?:DNR|DEPT\.?\s+OF\s+NATURAL\s+RESOURCES|DEPARTMENT\s+OF\s+NATURAL\s+RESOURCES)|"
    r"BOARD\s+OF\s+COMMISSIONERS\s+OF\s+PUBLIC\s+LANDS|"
    r"ARIZONA\s+STATE\s+LAND\s+DEPARTMENT|"
    r"PENNSYLVANIA\s+(?:GAME\s+COMMISSION|DCNR|FISH\s*(?:&|AND)\s*BOAT\s+COMMISSION)"
    r")$",
    re.IGNORECASE,
)

EXTRA_GOV_PATTERNS = re.compile(
    r"\b("
    r"UNITED\s+STATES|U\.?\s*S\.?\s*A\.?|U\.?\s*S\.?\s*GOV(?:ERNMENT|T)?|USA\b|USFS|USDA|FOREST\s+SERVICE|"
    r"BLM|BUREAU\s+OF\s+LAND|NATIONAL\s+PARK|NPS|USFWS|FISH\s*(?:&|AND)\s*WILDLIFE|"
    r"BUREAU\s+OF\s+RECLAMATION|USBR|ARMY\s+CORPS|USACE|DEPT\.?\s+OF\s+(?:DEFENSE|INTERIOR|NATURAL|LAND|AGRICULTURE)|"
    r"DEPARTMENT\s+OF|STATE\s+OF\s+[A-Z]+|COMMONWEALTH\s+OF\s+[A-Z]+|"
    r"(?:HAWAII|WYOMING|MICHIGAN|WISCONSIN|ARIZONA|NEVADA|WASHINGTON|PENNSYLVANIA|MASSACHUSETTS)\s+(?:GAME|STATE|BOARD|DEPT|DNR|PARKS|LAND)|"
    r"MDNR|WDNR|WADNR|WDFW|PADCNR|DLNR|DHHL|WGFD|ASLD|BCPL|"
    r"BOARD\s+OF\s+(?:LAND|COMMISSIONERS\s+OF\s+PUBLIC\s+LANDS)|STATE\s+(?:LAND|TRUST)|SCHOOL\s+TRUST|GAME\s*(?:&|AND)\s*FISH|"
    r"FEDERAL\s+(?:LAND|GOV)|GOVERNMENT|PUBLIC\s+LAND|STATE\s+PARK|NATIONAL\s+FOREST|NATIONAL\s+REFUGE|"
    r"COUNTY\s+OF\s+\w+|CITY\s+OF\s+\w+|TOWN\s+OF\s+\w+|VILLAGE\s+OF\s+\w+|TOWNSHIP\s+OF\s+\w+|"
    r"SCHOOL\s+DIST|UNIVERSITY\s+OF"
    r")\b",
    re.IGNORECASE,
)

PLACEHOLDER_PID_RE = re.compile(r"^(?:0+\d{0,4}|none|null|na|n/a|unknown|[-_\s]*)$", re.IGNORECASE)

GENERIC_UNIT_RE = re.compile(
    r"^(?:state\s+of\s+[a-z\s]+(?:\s+land.*)?|.*\bpublic\s+land$|govt\.?\s+.*|state\s+trust\s+land.*|"
    r"federal\s+land.*|blm\s+land.*|usfs\s+land.*|wyoming\s+state\s+trust.*|michigan\s+m?dnr\s+land.*|"
    r"[a-z\s]+\s+(?:local|state|public|federal|mddnr|dnr|dep|deep|dem|dnrec|dcnr|dfw|dwfp|dwc|fwp|gfp|gf|dwf|wrc|twra|tpwd|odfw|wdfw|cpw|udwr|wgfd|idfg|agfc|adfg|adcnr|cdfw|gadnr|idnr|kdwp|kdfwr|ldwf|mdc|mdifw|mdnr|mndnr|ngpc|nhfg|nysdec|odwc|pgc|ridem|scdnr|vtfw|wvdnr)\s+land.*|"
    r"lp\d+|maryland\s+dnr|hawaii\s+local\s+public\s+land.*|state\s+department\s+of\s+land.*|unknown|none|)$",
    re.IGNORECASE,
)

GENERIC_GOV_DISPLAY_OWNERS: frozenset[str] = frozenset(
    {v.strip().lower() for v in AGENCY_DISPLAY_NAMES.values()}
    | {f"state of {v.strip().lower()}" for v in STATE_NAMES.values()}
    | {"maryland mddnr land", "state land", "public land", "government"}
)


def is_generic_gov_owner(owner: str) -> bool:
    """Return True iff an already-isGov=true ownerName is only a generic agency/state placeholder
    (e.g., 'Maryland DNR', 'State of Maryland', 'Maryland MDDNR Land') that can be upgraded to a
    specific authoritative park/WMA/forest unit name."""
    s = re.sub(r"\s+", " ", (owner or "").strip())
    if not s:
        return True
    low = s.lower()
    if low in GENERIC_GOV_DISPLAY_OWNERS:
        return True
    return bool(GENERIC_UNIT_RE.match(s))

SELF_DESCRIBING_UNIT_RE = re.compile(
    r"\b(national|forest|park|refuge|reserve|game|wildlife|wma|whma|blm|usfs|nps|usfws|"
    r"dlnr|dhhl|mdnr|dnr|wgfd|state|county|city|govt|military|base|recreation|monument|"
    r"wilderness|sanctuary|preserve|public|land|bureau|dept|department|field\s+office|"
    r"natural\s+area|shoreline|dunes|harbor|harbour|beach|trail|river|lake|memorial)\b",
    re.IGNORECASE,
)

MVT_BOOL_TRUE_BYTES = _encode_mvt_value(True)


# ---------------------------------------------------------------------------
# Fast low-level MVT protobuf helpers
# ---------------------------------------------------------------------------

def _rv(buf: bytes, pos: int) -> tuple[int, int]:
    val = 0
    shift = 0
    while True:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7


def _decode_mvt_value(buf: bytes) -> Any:
    pos = 0
    n = len(buf)
    while pos < n:
        tag, pos = _rv(buf, pos)
        f, w = tag >> 3, tag & 7
        if w == 2:
            ln, pos = _rv(buf, pos)
            if f == 1:
                return buf[pos : pos + ln].decode("utf-8", "replace")
            pos += ln
        elif w == 5:
            v = struct.unpack_from("<f", buf, pos)[0]
            pos += 4
            if f == 2:
                return v
        elif w == 1:
            v = struct.unpack_from("<d", buf, pos)[0]
            pos += 8
            if f == 3:
                return v
        elif w == 0:
            v, pos = _rv(buf, pos)
            if f == 4:
                return v if v < (1 << 63) else v - (1 << 64)
            if f == 5:
                return v
            if f == 6:
                return (v >> 1) ^ -(v & 1)
            if f == 7:
                return bool(v)
    return None


def _decode_polygon_px(geom_bytes: bytes, pub_boxes=None):
    pos = 0
    n = len(geom_bytes)
    cx = cy = 0
    rings = []
    cur = []
    minx = miny = 10**9
    maxx = maxy = -10**9

    while pos < n:
        b = geom_bytes[pos]
        pos += 1
        if b < 0x80:
            ci = b
        else:
            ci = b & 0x7F
            sh = 7
            while True:
                b = geom_bytes[pos]
                pos += 1
                ci |= (b & 0x7F) << sh
                if b < 0x80:
                    break
                sh += 7
        cmd = ci & 7
        cnt = ci >> 3
        if cmd == 1 or cmd == 2:
            is_move = cmd == 1
            for _ in range(cnt):
                if pos >= n:
                    break
                b = geom_bytes[pos]
                pos += 1
                if b < 0x80:
                    dx = b
                else:
                    dx = b & 0x7F
                    sh = 7
                    while True:
                        b = geom_bytes[pos]
                        pos += 1
                        dx |= (b & 0x7F) << sh
                        if b < 0x80:
                            break
                        sh += 7
                b = geom_bytes[pos]
                pos += 1
                if b < 0x80:
                    dy = b
                else:
                    dy = b & 0x7F
                    sh = 7
                    while True:
                        b = geom_bytes[pos]
                        pos += 1
                        dy |= (b & 0x7F) << sh
                        if b < 0x80:
                            break
                        sh += 7
                cx += (dx >> 1) ^ -(dx & 1)
                cy += (dy >> 1) ^ -(dy & 1)
                if cx < minx:
                    minx = cx
                if cx > maxx:
                    maxx = cx
                if cy < miny:
                    miny = cy
                if cy > maxy:
                    maxy = cy
                if is_move:
                    if cur:
                        rings.append(cur)
                    cur = [(cx, cy)]
                else:
                    cur.append((cx, cy))
        elif cmd == 7:
            if cur:
                rings.append(cur)
                cur = []
    if cur:
        rings.append(cur)
    if not rings:
        return None, (0, 0, 0, 0)
    bb = (minx, miny, maxx, maxy)
    if pub_boxes is not None:
        hit = False
        for bx0, by0, bx1, by1 in pub_boxes:
            if maxx >= bx0 and minx <= bx1 and maxy >= by0 and miny <= by1:
                hit = True
                break
        if not hit:
            return None, bb

    polys = []
    cur_ext = None
    cur_holes = []
    for r in rings:
        if len(r) < 3:
            continue
        a2 = 0
        px0, py0 = r[-1]
        for px1, py1 in r:
            a2 += px0 * py1 - px1 * py0
            px0, py0 = px1, py1
        if a2 > 0:
            if cur_ext is not None:
                polys.append((cur_ext, cur_holes))
            cur_ext = r
            cur_holes = []
        elif a2 < 0:
            if cur_ext is not None:
                cur_holes.append(r)
    if cur_ext is not None:
        polys.append((cur_ext, cur_holes))
    geoms = []
    for ext, holes in polys:
        p = Polygon(ext, holes)
        if not p.is_valid:
            p = p.buffer(0)
        if not p.is_empty:
            geoms.append(p)
    if not geoms:
        return None, bb
    return (geoms[0] if len(geoms) == 1 else unary_union(geoms)), bb


def _iter_layer_raw(tile_bytes: bytes, target_layer: str) -> list[tuple[dict[str, Any], int, bytes, int]]:
    raw = gzip.decompress(tile_bytes) if tile_bytes[:2] == b"\x1f\x8b" else tile_bytes
    pos = 0
    n = len(raw)
    while pos < n:
        tag, pos = _rv(raw, pos)
        f, w = tag >> 3, tag & 7
        if w == 2:
            ln, pos = _rv(raw, pos)
            sub = raw[pos : pos + ln]
            pos += ln
            if f != 3:
                continue
            lp = 0
            ln2 = len(sub)
            lname = ""
            extent = 4096
            feats = []
            keys = []
            vals = []
            while lp < ln2:
                lt, lp = _rv(sub, lp)
                lf, lw = lt >> 3, lt & 7
                if lw == 0:
                    lv, lp = _rv(sub, lp)
                    if lf == 5:
                        extent = lv
                elif lw == 2:
                    lln, lp = _rv(sub, lp)
                    lsub = sub[lp : lp + lln]
                    lp += lln
                    if lf == 1:
                        lname = lsub.decode("utf-8", "replace")
                    elif lf == 2:
                        feats.append(lsub)
                    elif lf == 3:
                        keys.append(lsub.decode("utf-8", "replace"))
                    elif lf == 4:
                        vals.append(_decode_mvt_value(lsub))
                elif lw == 1:
                    lp += 8
                elif lw == 5:
                    lp += 4
            if lname != target_layer:
                continue
            out = []
            for fb in feats:
                fp = 0
                fn = len(fb)
                tags = []
                gtype = 0
                graw = b""
                while fp < fn:
                    ft, fp = _rv(fb, fp)
                    ff, fw = ft >> 3, ft & 7
                    if fw == 0:
                        fv, fp = _rv(fb, fp)
                        if ff == 3:
                            gtype = fv
                        elif ff == 2:
                            tags.append(fv)
                    elif fw == 2:
                        fln, fp = _rv(fb, fp)
                        fsub = fb[fp : fp + fln]
                        fp += fln
                        if ff == 2:
                            tp = 0
                            while tp < len(fsub):
                                tv, tp = _rv(fsub, tp)
                                tags.append(tv)
                        elif ff == 4:
                            graw = fsub
                    elif fw == 1:
                        fp += 8
                    elif fw == 5:
                        fp += 4
                props = {}
                for i in range(0, len(tags) - 1, 2):
                    if tags[i] < len(keys) and tags[i + 1] < len(vals):
                        props[keys[tags[i]]] = vals[tags[i + 1]]
                out.append((props, gtype, graw, extent))
            return out
        elif w == 0:
            _, pos = _rv(raw, pos)
        elif w == 1:
            pos += 8
        elif w == 5:
            pos += 4
    return []


# ---------------------------------------------------------------------------
# Eligibility, agency ranking, and ownerName formatting
# ---------------------------------------------------------------------------

def is_redacted_owner(owner: str) -> bool:
    s = owner.strip()
    if s.lower() in REDACTED_OWNER_STRINGS:
        return True
    # W3L1-02: Raw APN-only strings stored in ownerName (e.g., AZ "001-000165-00") are redacted
    if APN_ONLY_OWNER_RE.match(s):
        return True
    return False


def is_gov_named_owner(owner: str) -> bool:
    s = owner.strip()
    if not s:
        return False
    up = s.upper()
    if any(kw in up for kw in GOV_KEYWORDS):
        return True
    return bool(EXTRA_GOV_PATTERNS.search(s))


def is_unambiguous_gov_owner(owner: str) -> bool:
    s = re.sub(r"\s+", " ", (owner or "").strip()).strip(".,;")
    if not s:
        return False
    return bool(EXPLICIT_UNAMBIGUOUS_GOV_RE.match(s))


def is_eligible_for_gov_heal(props: dict[str, Any], *, state_code: str) -> bool:
    """Return True iff an `isGov=false` parcel is eligible to be spatially cross-checked
    against verified `public_lands` (never flips genuine named private landowners!)."""
    if props.get("isGov") is True or str(props.get("isGov", "")).lower() == "true":
        return False
    owner = str(props.get("ownerName") or "").strip()
    if is_redacted_owner(owner):
        return True
    if is_gov_named_owner(owner):
        return True
    return False


def parcel_unique_key(props: dict[str, Any]) -> str | None:
    """Return a globally unique parcel key across zooms & tile seams, or None if the parcel
    has a placeholder/non-unique ID and no bbox (requiring per-tile spatial fallback)."""
    pid = str(props.get("parcelId") or "").strip()
    bb = str(props.get("bbox") or "").strip()
    if bb and "," in bb:
        return f"{pid}|{bb}"
    if pid and not PLACEHOLDER_PID_RE.match(pid):
        return f"pid:{pid}"
    return None


def _clean_unit_name(raw: str) -> str:
    s = (raw or "").replace("\u2018", "'").replace("\u2019", "'").replace("\u201c", '"').replace("\u201d", '"')
    s = re.sub(r"\s+", " ", s).strip()
    return s


def pick_clean_owner_name(
    ag_areas: dict[tuple[str, str], float],
    state_code: str,
    existing_owner: str = "",
) -> str:
    """Choose the clearest authoritative public agency/unit `ownerName` from overlapping
    verified `public_lands` polygons."""
    if not ag_areas:
        if existing_owner and not is_redacted_owner(existing_owner):
            return existing_owner.strip()
        return f"State of {STATE_NAMES.get(state_code, state_code.upper())}"

    tot_pub = sum(ag_areas.values())
    # Deduplicate curly-apostrophe duplicates (e.g. Pu‘u vs Pu'u)
    merged: dict[tuple[str, str], float] = {}
    for (ag, un), area in ag_areas.items():
        ag_u = (ag or "").strip().upper()
        if ag_u not in VERIFIED_PUB_AGENCIES:
            continue
        un_c = _clean_unit_name(un)
        k = (ag_u, un_c)
        merged[k] = merged.get(k, 0.0) + area

    if not merged:
        return f"State of {STATE_NAMES.get(state_code, state_code.upper())}"

    # Keep candidates with significant overlap (>= 18% of max candidate area)
    max_area = max(merged.values())
    cands = [(ag, un, a) for (ag, un), a in merged.items() if a >= max_area * 0.18]

    def _score(item: tuple[str, str, float]) -> tuple[int, float]:
        ag, un, area = item
        is_generic = bool(GENERIC_UNIT_RE.match(un)) or len(un) < 3 or un.upper() == ag
        if ag in HIGH_PRIORITY_AGENCIES and not is_generic:
            tier = 4
        elif ag == "STATE" and not is_generic:
            tier = 3
        elif ag in HIGH_PRIORITY_AGENCIES:
            tier = 2
        elif ag == "STATE":
            tier = 1
        else:
            tier = 0  # LOCAL/COUNTY/CITY
        return (tier, area)

    best_ag, best_un, _ = max(cands, key=_score)
    if (
        best_un
        and len(best_un) >= 3
        and best_un.upper() != best_ag
        and not GENERIC_UNIT_RE.match(best_un)
        and not re.fullmatch(r"unknown|none", best_un, re.I)
    ):
        if best_ag == "MDNR" and re.fullmatch(r"michigan\s+m?dnr\s+land", best_un, re.I):
            return "Michigan DNR State Land"
        if SELF_DESCRIBING_UNIT_RE.search(best_un):
            return best_un
        return f"{best_un} ({best_ag})"

    if best_ag == "STATE":
        return f"State of {STATE_NAMES.get(state_code, state_code.upper())}"
    return AGENCY_DISPLAY_NAMES.get(best_ag, f"{best_ag} Public Land")


# ---------------------------------------------------------------------------
# Parallel spatial analysis on max_z tiles
# ---------------------------------------------------------------------------

def _decode_pub_tile_geoms(pub_tb: bytes) -> tuple[list[tuple[str, str, Any, tuple[float, float, float, float]]], list[Any], list[Any], STRtree | None]:
    clip4096 = box(0, 0, 4096, 4096)
    pub_feats = _iter_layer_raw(pub_tb, "public_lands")
    if not pub_feats:
        return [], [], [], None
    cleaned = []
    pg_list = []
    pg_prep = []
    for p, gtype, graw, ext in pub_feats:
        ag = str(p.get("agencyCode") or "").strip().upper()
        if ag not in VERIFIED_PUB_AGENCIES:
            continue
        if gtype != 3 or not graw:
            continue
        g, bb = _decode_polygon_px(graw)
        if g is None:
            continue
        if ext != 4096:
            s = 4096.0 / ext
            g = affine_transform(g, [s, 0, 0, s, 0, 0])
            bb = (bb[0] * s, bb[1] * s, bb[2] * s, bb[3] * s)
        if bb[0] < 0 or bb[1] < 0 or bb[2] > 4096 or bb[3] > 4096:
            g = g.intersection(clip4096)
        if not g.is_empty and g.area > 0:
            cleaned.append((ag, str(p.get("unitName") or ""), g, g.bounds))
            pg_list.append(g)
            pg_prep.append(prep(g))
    if not pg_list:
        return [], [], [], None
    return cleaned, pg_list, pg_prep, STRtree(pg_list)


def _analyze_pub_group_chunk(args):
    if len(args) == 5:
        groups, state_code, ov_strict, ov_rep, refresh_generic_gov = args
    else:
        groups, state_code, ov_strict, ov_rep = args
        refresh_generic_gov = False
    clip4096 = box(0, 0, 4096, 4096)
    key_stats = {}  # pkey -> [tot_area, pub_area, max_frag_area, rep_in, acres, crosses, ag_dict, existing_owner, was_already_gov]
    counted_tiles = set()  # (pkey, x, y)
    unkeyed_hits = 0
    unkeyed_checked = 0
    skipped_named_private = 0
    already_gov = 0

    for pz, px, py, pub_tb, child_tiles in groups:
        cleaned, pg_list, pg_prep, tree = _decode_pub_tile_geoms(pub_tb)
        if tree is None:
            continue

        for z_p, x, y, tb, dz in child_tiles:
            scale_in = 1.0 / (1 << dz)
            scale_back = float(1 << (2 * dz))
            mask = (1 << dz) - 1
            step = 4096.0 * scale_in
            ox, oy = (x & mask) * step, (y & mask) * step
            inv = float(1 << dz)

            pub_boxes_child = []
            for _, _, _, bnd in cleaned:
                x0 = (bnd[0] - ox) * inv
                y0 = (bnd[1] - oy) * inv
                x1 = (bnd[2] - ox) * inv
                y1 = (bnd[3] - oy) * inv
                if x1 >= 0 and x0 <= 4096 and y1 >= 0 and y0 <= 4096:
                    pub_boxes_child.append((x0, y0, x1, y1))
            if not pub_boxes_child:
                continue

            quad_box = box(ox, oy, ox + step, oy + step)
            full_cover_idxs = [i for i in range(len(pg_prep)) if pg_prep[i].covers(quad_box)]

            feats = _iter_layer_raw(tb, "parcels")
            for props, gtype, graw, ext in feats:
                if gtype != 3 or not graw:
                    continue
                is_already = props.get("isGov") is True or str(props.get("isGov", "")).lower() == "true"
                if is_already:
                    already_gov += 1
                    if not (refresh_generic_gov and is_generic_gov_owner(str(props.get("ownerName") or ""))):
                        continue
                elif not is_eligible_for_gov_heal(props, state_code=state_code):
                    skipped_named_private += 1
                    continue

                pboxes = pub_boxes_child if ext == 4096 else [
                    (a * ext / 4096.0, b * ext / 4096.0, c * ext / 4096.0, d * ext / 4096.0)
                    for a, b, c, d in pub_boxes_child
                ]
                g, bb = _decode_polygon_px(graw, pub_boxes=None if full_cover_idxs else pboxes)
                if g is None:
                    continue
                if ext != 4096:
                    s = 4096.0 / ext
                    g = affine_transform(g, [s, 0, 0, s, 0, 0])
                    bb = (bb[0] * s, bb[1] * s, bb[2] * s, bb[3] * s)
                crosses = bb[0] <= 1 or bb[1] <= 1 or bb[2] >= 4095 or bb[3] >= 4095
                if crosses:
                    g = g.intersection(clip4096)
                if g.is_empty or g.area <= 0:
                    continue
                area = g.area
                g_pub = affine_transform(g, [scale_in, 0, 0, scale_in, ox, oy])

                if full_cover_idxs:
                    pub_hit_area = area
                    rep_in = True
                    hit_ag = [(cleaned[i][0], cleaned[i][1], area) for i in full_cover_idxs]
                else:
                    cand_idxs = tree.query(g_pub, predicate="intersects")
                    if len(cand_idxs) == 0:
                        continue
                    covering = [int(i) for i in cand_idxs if pg_prep[int(i)].covers(g_pub)]
                    if covering:
                        pub_hit_area = area
                        rep_in = True
                        hit_ag = [(cleaned[i][0], cleaned[i][1], area) for i in covering]
                    else:
                        rp = g_pub.representative_point()
                        rep_in = False
                        inter_geoms = []
                        hit_ag = []
                        for ci in cand_idxs:
                            i = int(ci)
                            pg = pg_list[i]
                            if not rep_in and pg_prep[i].contains(rp):
                                rep_in = True
                            ig = g_pub.intersection(pg)
                            if not ig.is_empty and ig.area > 0:
                                inter_geoms.append(ig)
                                hit_ag.append((cleaned[i][0], cleaned[i][1], ig.area * scale_back))
                        if not inter_geoms:
                            continue
                        if len(inter_geoms) == 1:
                            pub_hit_area = inter_geoms[0].area * scale_back
                        else:
                            pub_hit_area = unary_union(inter_geoms).area * scale_back

                pkey = parcel_unique_key(props)
                if pkey is None:
                    unkeyed_checked += 1
                    ov = pub_hit_area / area if area > 0 else 0.0
                    if ov >= ov_strict or (rep_in and ov >= ov_rep):
                        unkeyed_hits += 1
                    continue

                counted_tiles.add((pkey, x, y))
                st = key_stats.get(pkey)
                if st is None:
                    st = [0.0, 0.0, 0.0, False, props.get("acres"), False, {}, str(props.get("ownerName") or ""), is_already]
                    key_stats[pkey] = st
                elif is_already:
                    st[8] = True
                st[0] += area
                st[1] += pub_hit_area
                if area > st[2]:
                    st[2] = area
                    st[3] = rep_in
                if crosses:
                    st[5] = True
                agd = st[6]
                for ag, un, ia in hit_ag:
                    k = (ag, un)
                    agd[k] = agd.get(k, 0.0) + ia

    return key_stats, counted_tiles, unkeyed_checked, unkeyed_hits, skipped_named_private, already_gov


def _pass1b_chunk(args):
    tiles, crossing_keys, counted_all = args
    clip4096 = box(0, 0, 4096, 4096)
    extra = {}
    for x, y, tb in tiles:
        feats = _iter_layer_raw(tb, "parcels")
        for props, gtype, graw, ext in feats:
            if gtype != 3 or not graw:
                continue
            pkey = parcel_unique_key(props)
            if not pkey or pkey not in crossing_keys or (pkey, x, y) in counted_all:
                continue
            g, bb = _decode_polygon_px(graw)
            if g is None:
                continue
            if ext != 4096:
                s = 4096.0 / ext
                g = affine_transform(g, [s, 0, 0, s, 0, 0])
            g = g.intersection(clip4096)
            if not g.is_empty and g.area > 0:
                cur = extra.get(pkey)
                if cur is None:
                    extra[pkey] = [g.area, g.area]
                else:
                    cur[0] += g.area
                    if g.area > cur[1]:
                        cur[1] = g.area
    return extra


# ---------------------------------------------------------------------------
# Bit-exact MVT layer rewriter (preserves geometry & all non-target tags!)
# ---------------------------------------------------------------------------

def _rewrite_parcels_layer(
    layer_bytes: bytes,
    state_code: str,
    flip_map: dict[str, str],
    fallback_pub_ctx: tuple | None,
    ov_strict: float,
    ov_rep: float,
    force_all_gov: bool = False,
    default_owner: str = "",
    flip_explicit_gov: bool = False,
    clean_az: bool = False,
    fix_dup_pids: bool = False,
    refresh_generic_gov: bool = False,
) -> tuple[bytes, int, list[str]]:
    """Rewrite ONLY `isGov`, `ownerName` (and `countyName` under `clean_az`) on matched features.
    Returns `(new_layer_bytes, modified_feature_count, sample_new_owners)`."""
    pos = 0
    n = len(layer_bytes)
    name = b"parcels"
    version = 2
    extent = 4096
    raw_features: list[bytes] = []
    old_keys: list[str] = []
    old_val_raw: list[bytes] = []
    old_val_dec: list[Any] = []
    others: list[bytes] = []

    while pos < n:
        tag, pos = _rv(layer_bytes, pos)
        f, w = tag >> 3, tag & 7
        if w == 0:
            v, pos = _rv(layer_bytes, pos)
            if f == 15:
                version = v
            elif f == 5:
                extent = v
            else:
                others.append(_encode_varint(tag) + _encode_varint(v))
        elif w == 2:
            ln, pos = _rv(layer_bytes, pos)
            sub = layer_bytes[pos : pos + ln]
            pos += ln
            if f == 1:
                name = sub
            elif f == 2:
                raw_features.append(sub)
            elif f == 3:
                old_keys.append(sub.decode("utf-8", "replace"))
            elif f == 4:
                old_val_raw.append(sub)
                old_val_dec.append(_decode_mvt_value(sub))
            else:
                others.append(_encode_varint(tag) + _encode_varint(ln) + sub)
        elif w == 1:
            others.append(_encode_varint(tag) + layer_bytes[pos : pos + 8])
            pos += 8
        elif w == 5:
            others.append(_encode_varint(tag) + layer_bytes[pos : pos + 4])
            pos += 4

    keys = list(old_keys)
    key_idx = {k: i for i, k in enumerate(keys)}
    if "isGov" not in key_idx:
        key_idx["isGov"] = len(keys)
        keys.append("isGov")
    if "ownerName" not in key_idx:
        key_idx["ownerName"] = len(keys)
        keys.append("ownerName")
    k_isgov = key_idx["isGov"]
    k_owner = key_idx["ownerName"]
    k_pid = key_idx.get("parcelId")
    if fix_dup_pids and k_pid is None:
        key_idx["parcelId"] = len(keys)
        keys.append("parcelId")
        k_pid = key_idx["parcelId"]
    k_county = key_idx.get("countyName")
    if clean_az and k_county is None:
        key_idx["countyName"] = len(keys)
        keys.append("countyName")
        k_county = key_idx["countyName"]

    val_raw = list(old_val_raw)
    raw_to_vidx: dict[bytes, int] = {}
    for idx, vb in enumerate(val_raw):
        if vb not in raw_to_vidx:
            raw_to_vidx[vb] = idx

    def get_val_idx_bytes(vb: bytes) -> int:
        idx = raw_to_vidx.get(vb)
        if idx is None:
            idx = len(val_raw)
            val_raw.append(vb)
            raw_to_vidx[vb] = idx
        return idx

    v_true_idx: int | None = None
    flipped = 0
    sample_owners: list[str] = []
    new_features: list[bytes] = []

    clip4096 = box(0, 0, 4096, 4096) if fallback_pub_ctx else None

    for feat in raw_features:
        fp = 0
        fn = len(feat)
        fid_bytes = b""
        gtype_bytes = b""
        gtype = 0
        geom_raw = b""
        geom_field_bytes = b""
        old_tag_ints: list[int] = []
        f_others = bytearray()

        while fp < fn:
            start = fp
            ftag, fp = _rv(feat, fp)
            ff, fw = ftag >> 3, ftag & 7
            if fw == 0:
                fv, fp = _rv(feat, fp)
                if ff == 1:
                    fid_bytes = feat[start:fp]
                elif ff == 2:
                    old_tag_ints.append(fv)
                elif ff == 3:
                    gtype = fv
                    gtype_bytes = feat[start:fp]
                else:
                    f_others.extend(feat[start:fp])
            elif fw == 2:
                fln, fp = _rv(feat, fp)
                sub = feat[fp : fp + fln]
                fp += fln
                if ff == 2:
                    tp = 0
                    while tp < len(sub):
                        tv, tp = _rv(sub, tp)
                        old_tag_ints.append(tv)
                elif ff == 4:
                    geom_raw = sub
                    geom_field_bytes = feat[start:fp]
                else:
                    f_others.extend(feat[start:fp])
            elif fw == 1:
                fp += 8
                f_others.extend(feat[start:fp])
            elif fw == 5:
                fp += 4
                f_others.extend(feat[start:fp])

        props = {}
        for ti in range(0, len(old_tag_ints) - 1, 2):
            ki, vi = old_tag_ints[ti], old_tag_ints[ti + 1]
            if ki < len(old_keys) and vi < len(old_val_dec):
                props[old_keys[ki]] = old_val_dec[vi]

        new_owner: str | None = None
        already = props.get("isGov") is True or str(props.get("isGov", "")).lower() == "true"

        if already and refresh_generic_gov:
            cur_own = str(props.get("ownerName") or "").strip()
            if is_generic_gov_owner(cur_own):
                pkey = parcel_unique_key(props)
                if pkey and pkey in flip_map and flip_map[pkey] != cur_own:
                    new_owner = flip_map[pkey]
        elif not already:
            pkey = parcel_unique_key(props)
            if pkey and pkey in flip_map:
                new_owner = flip_map[pkey]
            elif (pkey is None or fallback_pub_ctx is not None) and fallback_pub_ctx is not None and gtype == 3 and geom_raw and is_eligible_for_gov_heal(props, state_code=state_code):
                # Spatial fallback for unkeyed/placeholder features OR lower-zoom features not in max_z
                if pkey is None or (pkey not in flip_map and fallback_pub_ctx[0]):
                    only_unkeyed, cleaned, pg_list, pg_prep, tree, scale_in, scale_back, ox, oy, pub_boxes_child, full_cover_idxs = fallback_pub_ctx
                    if (pkey is None) or (not only_unkeyed):
                        pboxes = pub_boxes_child if extent == 4096 else [
                            (a * extent / 4096.0, b * extent / 4096.0, c * extent / 4096.0, d * extent / 4096.0)
                            for a, b, c, d in pub_boxes_child
                        ]
                        g, bb = _decode_polygon_px(geom_raw, pub_boxes=None if full_cover_idxs else pboxes)
                        if g is not None:
                            if extent != 4096:
                                s = 4096.0 / extent
                                g = affine_transform(g, [s, 0, 0, s, 0, 0])
                                bb = (bb[0] * s, bb[1] * s, bb[2] * s, bb[3] * s)
                            if bb[0] <= 1 or bb[1] <= 1 or bb[2] >= 4095 or bb[3] >= 4095:
                                g = g.intersection(clip4096)
                            if not g.is_empty and g.area > 0:
                                area = g.area
                                g_pub = affine_transform(g, [scale_in, 0, 0, scale_in, ox, oy])
                                agd: dict[tuple[str, str], float] = {}
                                if full_cover_idxs:
                                    ov = 1.0
                                    rep_in = True
                                    for i in full_cover_idxs:
                                        agd[(cleaned[i][0], cleaned[i][1])] = agd.get((cleaned[i][0], cleaned[i][1]), 0.0) + area
                                else:
                                    cand_idxs = tree.query(g_pub, predicate="intersects")
                                    ov = 0.0
                                    rep_in = False
                                    if len(cand_idxs) > 0:
                                        covering = [int(i) for i in cand_idxs if pg_prep[int(i)].covers(g_pub)]
                                        if covering:
                                            ov = 1.0
                                            rep_in = True
                                            for i in covering:
                                                agd[(cleaned[i][0], cleaned[i][1])] = agd.get((cleaned[i][0], cleaned[i][1]), 0.0) + area
                                        else:
                                            rp = g_pub.representative_point()
                                            inter_geoms = []
                                            for ci in cand_idxs:
                                                i = int(ci)
                                                if not rep_in and pg_prep[i].contains(rp):
                                                    rep_in = True
                                                ig = g_pub.intersection(pg_list[i])
                                                if not ig.is_empty and ig.area > 0:
                                                    inter_geoms.append(ig)
                                                    k = (cleaned[i][0], cleaned[i][1])
                                                    agd[k] = agd.get(k, 0.0) + ig.area * scale_back
                                            if inter_geoms:
                                                hit_a = inter_geoms[0].area * scale_back if len(inter_geoms) == 1 else unary_union(inter_geoms).area * scale_back
                                                ov = hit_a / area
                                if ov >= ov_strict or (rep_in and ov >= ov_rep):
                                    new_owner = pick_clean_owner_name(agd, state_code, str(props.get("ownerName") or ""))

            if new_owner is None and flip_explicit_gov:
                existing = str(props.get("ownerName") or "").strip()
                if is_unambiguous_gov_owner(existing):
                    new_owner = re.sub(r"\s+", " ", existing)

            if new_owner is None and force_all_gov:
                existing = str(props.get("ownerName") or "").strip()
                new_owner = default_owner if is_redacted_owner(existing) else existing

        # Optional AZ cleanup: decode numeric countyName ("11" -> "Pinal") and
        # replace raw APN-only private ownerName ("001-000165-00") -> "Private Landowner"
        new_county: str | None = None
        clean_priv_owner: str | None = None
        if clean_az:
            raw_cnty = str(props.get("countyName") or "").strip()
            if raw_cnty in AZ_COUNTY_MAP:
                new_county = AZ_COUNTY_MAP[raw_cnty]
            if new_owner is None and not already:
                raw_own = str(props.get("ownerName") or "").strip()
                if APN_ONLY_OWNER_RE.match(raw_own):
                    clean_priv_owner = "Private Landowner"

        # Optional SD duplicate batch-counter parcelId repair (W4L1-04):
        # Derive deterministic cross-zoom/cross-tile unique parcelId from bbox + situs + acres
        new_pid: str | None = None
        if fix_dup_pids:
            raw_pid = str(props.get("parcelId") or "").strip()
            st_u = state_code.upper()
            if not raw_pid or PLACEHOLDER_PID_RE.match(raw_pid) or re.fullmatch(rf"{st_u}-\d+", raw_pid, re.IGNORECASE):
                bb_str = str(props.get("bbox") or "").strip()
                seed_str = f"{bb_str}|{props.get('situsAddress') or ''}|{props.get('acres') or ''}" if bb_str else geom_raw.hex()[:64]
                h12 = hashlib.blake2b(seed_str.encode("utf-8"), digest_size=6).hexdigest().upper()
                new_pid = f"{st_u}-{h12}"

        if new_owner is None and new_county is None and clean_priv_owner is None and new_pid is None:
            new_features.append(feat)
            continue

        set_gov_true = new_owner is not None
        final_owner = new_owner if new_owner is not None else clean_priv_owner
        if set_gov_true and v_true_idx is None:
            v_true_idx = get_val_idx_bytes(MVT_BOOL_TRUE_BYTES)
        v_owner_idx = get_val_idx_bytes(_encode_mvt_value(final_owner)) if final_owner is not None else None
        v_county_idx = get_val_idx_bytes(_encode_mvt_value(new_county)) if new_county is not None else None
        v_pid_idx = get_val_idx_bytes(_encode_mvt_value(new_pid)) if new_pid is not None else None

        new_tags: list[int] = []
        saw_isgov = False
        saw_owner = False
        saw_county = False
        saw_pid = False
        for ti in range(0, len(old_tag_ints) - 1, 2):
            ki, vi = old_tag_ints[ti], old_tag_ints[ti + 1]
            if set_gov_true and ki == k_isgov:
                new_tags.extend((k_isgov, v_true_idx))
                saw_isgov = True
            elif v_owner_idx is not None and ki == k_owner:
                new_tags.extend((k_owner, v_owner_idx))
                saw_owner = True
            elif v_county_idx is not None and k_county is not None and ki == k_county:
                new_tags.extend((k_county, v_county_idx))
                saw_county = True
            elif v_pid_idx is not None and k_pid is not None and ki == k_pid:
                new_tags.extend((k_pid, v_pid_idx))
                saw_pid = True
            else:
                new_tags.extend((ki, vi))
        if set_gov_true and not saw_isgov:
            new_tags.extend((k_isgov, v_true_idx))
        if v_owner_idx is not None and not saw_owner:
            new_tags.extend((k_owner, v_owner_idx))
        if v_county_idx is not None and k_county is not None and not saw_county:
            new_tags.extend((k_county, v_county_idx))
        if v_pid_idx is not None and k_pid is not None and not saw_pid:
            new_tags.extend((k_pid, v_pid_idx))

        nf = bytearray()
        if fid_bytes:
            nf.extend(fid_bytes)
        nf.extend(_pb_packed_uint32(2, new_tags))
        if gtype_bytes:
            nf.extend(gtype_bytes)
        if geom_field_bytes:
            nf.extend(geom_field_bytes)
        if f_others:
            nf.extend(f_others)
        new_features.append(bytes(nf))
        flipped += 1
        if new_owner is not None and len(sample_owners) < 40:
            sample_owners.append(new_owner)

    if flipped == 0:
        return layer_bytes, 0, []

    out = bytearray()
    out.extend(_pb_varint(15, version))
    out.extend(_pb_bytes(1, name))
    for nf in new_features:
        out.extend(_pb_bytes(2, nf))
    for k in keys:
        out.extend(_pb_bytes(3, k.encode("utf-8")))
    for vb in val_raw:
        out.extend(_pb_bytes(4, vb))
    out.extend(_pb_varint(5, extent))
    for o in others:
        out.extend(o)
    return bytes(out), flipped, sample_owners


def _rewrite_tile_chunk(args):
    if len(args) == 14:
        (
            tile_items,
            is_gzip,
            state_code,
            flip_map,
            pub_raw_sub,
            pub_max_z,
            ov_strict,
            ov_rep,
            force_all_gov,
            default_owner,
            flip_explicit_gov,
            clean_az,
            fix_dup_pids,
            refresh_generic_gov,
        ) = args
    else:
        (
            tile_items,
            is_gzip,
            state_code,
            flip_map,
            pub_raw_sub,
            pub_max_z,
            ov_strict,
            ov_rep,
            force_all_gov,
            default_owner,
            flip_explicit_gov,
            clean_az,
            fix_dup_pids,
        ) = args
        refresh_generic_gov = False

    pub_cache = {}
    results = []
    total_flipped_feats = 0
    modified_tiles = 0
    owner_samples = set()

    for tid, z, x, y, orig_tb, needs_spatial_fallback in tile_items:
        fallback_ctx = None
        if needs_spatial_fallback:
            # Find matching pub tile at z (if z <= pub_max_z) or ancestor at pub_max_z / pub_max_z-1
            pz = min(z, pub_max_z)
            dz = z - pz
            px, py = x >> dz, y >> dz
            ptb = pub_raw_sub.get((pz, px, py))
            if ptb is None and pz > 10:
                pz -= 1
                dz = z - pz
                px, py = x >> dz, y >> dz
                ptb = pub_raw_sub.get((pz, px, py))
            if ptb is not None:
                decoded = pub_cache.get((pz, px, py))
                if decoded is None:
                    decoded = _decode_pub_tile_geoms(ptb)
                    pub_cache[(pz, px, py)] = decoded
                cleaned, pg_list, pg_prep, tree = decoded
                if tree is not None:
                    scale_in = 1.0 / (1 << dz)
                    scale_back = float(1 << (2 * dz))
                    mask = (1 << dz) - 1
                    step = 4096.0 * scale_in
                    ox, oy = (x & mask) * step, (y & mask) * step
                    inv = float(1 << dz)
                    pub_boxes_child = []
                    for _, _, _, bnd in cleaned:
                        x0 = (bnd[0] - ox) * inv
                        y0 = (bnd[1] - oy) * inv
                        x1 = (bnd[2] - ox) * inv
                        y1 = (bnd[3] - oy) * inv
                        if x1 >= 0 and x0 <= 4096 and y1 >= 0 and y0 <= 4096:
                            pub_boxes_child.append((x0, y0, x1, y1))
                    if pub_boxes_child:
                        quad_box = box(ox, oy, ox + step, oy + step)
                        full_cover_idxs = [i for i in range(len(pg_prep)) if pg_prep[i].covers(quad_box)]
                        # only_unkeyed=True so keyed parcels strictly honor Pass 1 whole-parcel decision!
                        fallback_ctx = (True, cleaned, pg_list, pg_prep, tree, scale_in, scale_back, ox, oy, pub_boxes_child, full_cover_idxs)

        raw = gzip.decompress(orig_tb) if is_gzip else orig_tb
        pos = 0
        n = len(raw)
        out = bytearray()
        tile_flipped = 0
        while pos < n:
            start = pos
            tag, pos = _rv(raw, pos)
            f, w = tag >> 3, tag & 7
            if w == 0:
                _, pos = _rv(raw, pos)
                out.extend(raw[start:pos])
            elif w == 1:
                pos += 8
                out.extend(raw[start:pos])
            elif w == 2:
                ln, payload_start = _rv(raw, pos)
                payload_end = payload_start + ln
                pos = payload_end
                if f == 3:
                    sub = raw[payload_start:payload_end]
                    # Check layer name
                    lp = 0
                    lname = ""
                    while lp < len(sub):
                        lt, lp = _rv(sub, lp)
                        lf, lw = lt >> 3, lt & 7
                        if lw == 0:
                            _, lp = _rv(sub, lp)
                        elif lw == 1:
                            lp += 8
                        elif lw == 5:
                            lp += 4
                        elif lw == 2:
                            lln, lp = _rv(sub, lp)
                            if lf == 1:
                                lname = sub[lp : lp + lln].decode("utf-8", "replace")
                                break
                            lp += lln
                    if lname == "parcels":
                        rew, fl, soms = _rewrite_parcels_layer(
                            sub,
                            state_code=state_code,
                            flip_map=flip_map,
                            fallback_pub_ctx=fallback_ctx,
                            ov_strict=ov_strict,
                            ov_rep=ov_rep,
                            force_all_gov=force_all_gov,
                            default_owner=default_owner,
                            flip_explicit_gov=flip_explicit_gov,
                            clean_az=clean_az,
                            fix_dup_pids=fix_dup_pids,
                            refresh_generic_gov=refresh_generic_gov,
                        )
                        if fl > 0:
                            out.extend(_pb_bytes(3, rew))
                            tile_flipped += fl
                            owner_samples.update(soms)
                            continue
                out.extend(raw[start:pos])
            elif w == 5:
                pos += 4
                out.extend(raw[start:pos])

        if tile_flipped > 0:
            new_tb = gzip.compress(bytes(out), compresslevel=6) if is_gzip else bytes(out)
            results.append((tid, new_tb))
            total_flipped_feats += tile_flipped
            modified_tiles += 1
        else:
            results.append((tid, orig_tb))

    return results, modified_tiles, total_flipped_feats, sorted(owner_samples)[:100]


# ---------------------------------------------------------------------------
# Spot-check verification (local AND live HTTPS Range!)
# ---------------------------------------------------------------------------

def _tile_px_to_lonlat(px: float, py: float, x: int, y: int, z: int, extent: int = 4096) -> tuple[float, float]:
    import math
    n = 1 << z
    tx = x + px / extent
    ty = y + py / extent
    lon = (tx / n) * 360.0 - 180.0
    lat = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * ty / n))))
    return lon, lat


def query_parcel_at_point(reader: Reader, z: int, lat: float, lon: float) -> list[dict[str, Any]]:
    t = mercantile.tile(lon, lat, z)
    tb = reader.get(z, t.x, t.y)
    if not tb:
        return []
    # Compute pixel coords of (lon, lat) inside tile (z, t.x, t.y)
    import math
    n = 1 << z
    tx = ((lon + 180.0) / 360.0) * n
    rad = math.radians(lat)
    ty = (1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) * 0.5 * n
    hits = []
    for props, gtype, graw, ext in _iter_layer_raw(tb, "parcels"):
        if gtype != 3 or not graw:
            continue
        px = (tx - t.x) * ext
        py = (ty - t.y) * ext
        g, bb = _decode_polygon_px(graw, pub_boxes=[(px - 1, py - 1, px + 1, py + 1)])
        if g is not None and g.contains(Point(px, py)):
            hits.append(props)
    return hits


def query_live_https_parcel_at_point(url: str, z: int, lat: float, lon: float) -> list[dict[str, Any]]:
    """Verify live R2/Cloudflare PMTiles via HTTP Range requests (exact same path mobile clients use)."""
    sess = requests.Session()

    def _get_bytes(offset: int, length: int) -> bytes:
        r = sess.get(url, headers={"Range": f"bytes={offset}-{offset + length - 1}"}, timeout=30)
        if r.status_code not in (200, 206):
            raise RuntimeError(f"HTTP Range {r.status_code} for {url}")
        return r.content

    reader = Reader(_get_bytes)
    return query_parcel_at_point(reader, z, lat, lon)


# ---------------------------------------------------------------------------
# R2 download / upload / atomic manifest update
# ---------------------------------------------------------------------------

def r2_coords_for_state(state_code: str) -> dict[str, str]:
    st = state_code.lower()
    if st in PROD_15_STATES:
        return {
            "bucket": f"outland-{st}-packs",
            "parcels_key": f"{st}_parcels.pmtiles",
            "public_hunt_key": f"{st}_public_hunt.pmtiles",
            "manifest_key": "manifest.json",
            "live_manifest_url": f"https://packs.outlandmaps.com/{st}/manifest.json",
            "live_parcels_url": f"https://packs.outlandmaps.com/{st}/{st}_parcels.pmtiles",
        }
    return {
        "bucket": STAGING_BUCKET,
        "parcels_key": f"states/{st}/ready/{st}_parcels.pmtiles",
        "public_hunt_key": f"states/{st}/ready/{st}_public_hunt.pmtiles",
        "manifest_key": f"states/{st}/manifest.dropin.json",
        "live_manifest_url": f"https://packs.outlandmaps.com/{st}/manifest.json",
        "live_parcels_url": f"https://packs.outlandmaps.com/{st}/{st}_parcels.pmtiles",
    }


def make_s3_client():
    ep, ak, sk = load_r2_credentials()
    return boto3.client("s3", endpoint_url=ep, aws_access_key_id=ak, aws_secret_access_key=sk, region_name="auto")


def download_r2_object(s3, bucket: str, key: str, dst: Path) -> int:
    dst.parent.mkdir(parents=True, exist_ok=True)
    head = s3.head_object(Bucket=bucket, Key=key)
    remote_sz = int(head["ContentLength"])
    tcfg = TransferConfig(multipart_threshold=64 * 1024 * 1024, multipart_chunksize=64 * 1024 * 1024, max_concurrency=8)
    tmp = dst.with_suffix(dst.suffix + ".part")
    try:
        s3.download_file(bucket, key, str(tmp), Config=tcfg)
        if tmp.stat().st_size != remote_sz:
            raise RuntimeError(f"Download size mismatch {key}: {tmp.stat().st_size} != {remote_sz}")
        os.replace(tmp, dst)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    return remote_sz


def upload_r2_pmtiles_and_patch_manifest(
    state_code: str,
    local_pmtiles: Path,
    *,
    dry_run: bool = False,
    verify_cdn: bool = True,
    client=None,
    max_cas_retries: int = 5,
) -> dict[str, Any]:
    st = state_code.lower()
    cfg = r2_coords_for_state(st)
    bucket = cfg["bucket"]
    parcels_key = cfg["parcels_key"]
    manifest_key = cfg["manifest_key"]
    fname = f"{st}_parcels.pmtiles"

    new_size = local_pmtiles.stat().st_size
    new_sha = compute_sha256(local_pmtiles)
    s3 = client or make_s3_client()

    def _patch_manifest(orig_manifest: dict[str, Any]) -> tuple[dict[str, Any], Any, Any]:
        new_manifest = copy.deepcopy(orig_manifest)
        core_files = new_manifest.get("core", {}).get("files", [])
        matched = [f for f in core_files if f.get("name") == fname]
        if len(matched) != 1:
            raise RuntimeError(
                f"[{st.upper()}] Expected exactly 1 '{fname}' entry in manifest core.files, found {len(matched)}"
            )
        o_size = matched[0].get("sizeBytes")
        o_sha = matched[0].get("sha256")
        matched[0]["sizeBytes"] = int(new_size)
        matched[0]["sha256"] = new_sha

        # Strict preservation assertions: ZERO lost keys/files/regions/trailsRec/prospect!
        assert set(new_manifest.keys()) == set(orig_manifest.keys()), "Top-level manifest keys changed!"
        for k, v in orig_manifest.items():
            if k != "core":
                assert new_manifest.get(k) == v, f"Manifest key {k!r} mutated!"
        assert len(new_manifest["core"]["files"]) == len(orig_manifest["core"]["files"]), "core.files length changed!"
        for a, b in zip(orig_manifest["core"]["files"], new_manifest["core"]["files"]):
            assert a.get("name") == b.get("name"), "core.files order/names mutated!"
            if a.get("name") != fname:
                assert a == b, f"Unrelated core file mutated: {a.get('name')}"
        return new_manifest, o_size, o_sha

    # Read & validate current live manifest first (fail-fast before uploading large PMTiles)
    init_resp = s3.get_object(Bucket=bucket, Key=manifest_key)
    orig_manifest = json.loads(init_resp["Body"].read().decode("utf-8"))
    _, old_size, old_sha = _patch_manifest(orig_manifest)

    if dry_run:
        return {
            "dry_run": True,
            "old_size": old_size,
            "new_size": new_size,
            "old_sha": old_sha,
            "new_sha": new_sha,
        }

    # 1. Upload healed PMTiles directly to R2
    tcfg = TransferConfig(multipart_threshold=64 * 1024 * 1024, multipart_chunksize=64 * 1024 * 1024, max_concurrency=8)
    s3.upload_file(
        str(local_pmtiles),
        bucket,
        parcels_key,
        ExtraArgs={
            "ContentType": "application/vnd.pmtiles",
            "Metadata": {"sha256": new_sha},
        },
        Config=tcfg,
    )
    head = s3.head_object(Bucket=bucket, Key=parcels_key)
    if int(head["ContentLength"]) != new_size:
        raise RuntimeError(f"R2 HEAD ContentLength mismatch: {head['ContentLength']} != {new_size}")

    # 2. Atomically upload patched manifest using conditional If-Match ETag CAS + bounded 412 retry
    cas_attempts = max(1, max_cas_retries)
    for cas_attempt in range(cas_attempts):
        resp = s3.get_object(Bucket=bucket, Key=manifest_key)
        raw_etag = resp.get("ETag") if isinstance(resp, dict) else None
        etag = raw_etag.strip() if isinstance(raw_etag, str) and raw_etag.strip() else None
        cur_manifest = json.loads(resp["Body"].read().decode("utf-8"))
        new_manifest, _, _ = _patch_manifest(cur_manifest)
        payload = (json.dumps(new_manifest, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
        put_kw: dict[str, Any] = {
            "Bucket": bucket,
            "Key": manifest_key,
            "Body": payload,
            "ContentType": "application/json; charset=utf-8",
            "Metadata": {"sha256": hashlib.sha256(payload).hexdigest()},
        }
        if etag:
            put_kw["IfMatch"] = etag
        try:
            s3.put_object(**put_kw)
            break
        except Exception as exc:
            if _is_precondition_failed_exc(exc) and cas_attempt + 1 < cas_attempts:
                time.sleep(0.25 * (cas_attempt + 1))
                continue
            raise

    # 3. Verify live HTTPS manifest + live HTTPS HEAD Content-Length == sizeBytes!
    live_cl: int | None = None
    if verify_cdn:
        r_man = requests.get(cfg["live_manifest_url"], headers={"Cache-Control": "no-cache"}, timeout=20)
        r_man.raise_for_status()
        live_man = r_man.json()
        live_entry = [f for f in live_man["core"]["files"] if f.get("name") == fname][0]
        if int(live_entry["sizeBytes"]) != new_size or live_entry["sha256"] != new_sha:
            raise RuntimeError(f"Live manifest mismatch: {live_entry} vs expected size={new_size} sha={new_sha}")

        r_head = requests.head(cfg["live_parcels_url"], headers={"Cache-Control": "no-cache"}, timeout=20)
        r_head.raise_for_status()
        live_cl = int(r_head.headers["Content-Length"])
        if live_cl != new_size:
            raise RuntimeError(f"Live HTTPS HEAD Content-Length mismatch: {live_cl} != {new_size}")

    return {
        "bucket": bucket,
        "parcels_key": parcels_key,
        "manifest_key": manifest_key,
        "old_size": old_size,
        "new_size": new_size,
        "old_sha": old_sha,
        "new_sha": new_sha,
        "live_head_cl": live_cl,
        "live_manifest_verified": bool(verify_cdn),
    }


# ---------------------------------------------------------------------------
# Main per-state driver
# ---------------------------------------------------------------------------

def heal_state(
    state_code: str,
    work_dir: Path,
    *,
    ov_strict: float = 0.85,
    ov_rep: float = 0.70,
    force_all_gov: bool = False,
    default_owner: str = "",
    flip_explicit_gov: bool = False,
    clean_az: bool = False,
    fix_dup_pids: bool = False,
    refresh_generic_gov: bool = False,
    analyze_only: bool = False,
    upload: bool = False,
    spot_checks: list[tuple[str, float, float, bool]] = (),
    n_workers: int | None = None,
) -> dict[str, Any]:
    st = state_code.lower()
    t0 = time.time()
    workers = n_workers or min(12, os.cpu_count() or 4)
    work_dir.mkdir(parents=True, exist_ok=True)
    pub_path = work_dir / f"{st}_public_hunt.pmtiles"
    src_path = work_dir / f"{st}_parcels.pmtiles"
    dst_path = work_dir / f"{st}_parcels_healed.pmtiles"

    cfg = r2_coords_for_state(st)
    s3 = make_s3_client()
    if not pub_path.exists():
        sz = download_r2_object(s3, cfg["bucket"], cfg["public_hunt_key"], pub_path)
        print(f"[{st.upper()}] Downloaded {pub_path.name} ({sz:,} B)", flush=True)
    if not src_path.exists():
        sz = download_r2_object(s3, cfg["bucket"], cfg["parcels_key"], src_path)
        print(f"[{st.upper()}] Downloaded {src_path.name} ({sz:,} B)", flush=True)

    # Read headers & pub_lands raw tiles
    with pub_path.open("rb") as fpub:
        rpub = Reader(MmapSource(fpub))
        pub_header = rpub.header()
        pub_max_z = int(pub_header["max_zoom"])
        pub_min_z = int(pub_header["min_zoom"])
    pub_raw: dict[tuple[int, int, int], bytes] = {}
    with pub_path.open("rb") as fpub:
        for (z, x, y), tb in all_tiles(MmapSource(fpub)):
            if z >= max(pub_min_z, pub_max_z - 3):
                pub_raw[(z, x, y)] = bytes(tb)

    with src_path.open("rb") as fpar:
        rpar = Reader(MmapSource(fpar))
        orig_header = rpar.header()
        orig_meta = rpar.metadata()
        par_min_z = int(orig_header["min_zoom"])
        par_max_z = int(orig_header["max_zoom"])
        tile_comp = orig_header["tile_compression"]
        is_gzip = tile_comp == Compression.GZIP

    print(
        f"[{st.upper()}] pub z{pub_min_z}..{pub_max_z} ({len(pub_raw)} tiles cached), "
        f"parcels z{par_min_z}..{par_max_z}, gzip={is_gzip}",
        flush=True,
    )

    # Pass 1: Analyze max_z parcel tiles grouped by parent pub tile
    groups_map = defaultdict(list)
    max_z_tiles = []
    with src_path.open("rb") as fpar:
        for (z, x, y), tb in all_tiles(MmapSource(fpar)):
            if z != par_max_z:
                continue
            tbb = bytes(tb)
            max_z_tiles.append((x, y, tbb))
            pz = min(par_max_z, pub_max_z)
            dz = par_max_z - pz
            px, py = x >> dz, y >> dz
            if (pz, px, py) in pub_raw:
                groups_map[(pz, px, py)].append((par_max_z, x, y, tbb, dz))
            elif (pz - 1, px >> 1, py >> 1) in pub_raw:
                groups_map[(pz - 1, px >> 1, py >> 1)].append((par_max_z, x, y, tbb, dz + 1))

    groups = [(pz, px, py, pub_raw[(pz, px, py)], kids) for (pz, px, py), kids in groups_map.items()]
    groups.sort(key=lambda g: -sum(len(k[3]) for k in g[4]))
    g_chunks = [(groups[i::workers], st, ov_strict, ov_rep, refresh_generic_gov) for i in range(workers)]
    print(f"[{st.upper()}] Pass 1A: {len(groups)} pub groups over {len(max_z_tiles)} z{par_max_z} tiles...", flush=True)

    merged = {}
    counted_all = set()
    total_unkeyed_checked = 0
    total_unkeyed_hits = 0
    total_skipped_named = 0
    total_already_gov = 0

    with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as ex:
        for pstats, ckeys, uchk, uhit, snamed, agov in ex.map(_analyze_pub_group_chunk, g_chunks):
            counted_all.update(ckeys)
            total_unkeyed_checked += uchk
            total_unkeyed_hits += uhit
            total_skipped_named += snamed
            total_already_gov += agov
            for pkey, sst in pstats.items():
                cur = merged.get(pkey)
                if cur is None:
                    merged[pkey] = sst
                else:
                    cur[0] += sst[0]
                    cur[1] += sst[1]
                    if sst[2] > cur[2]:
                        cur[2] = sst[2]
                        cur[3] = sst[3]
                    if sst[5]:
                        cur[5] = True
                    if len(sst) > 8 and sst[8]:
                        cur[8] = True
                    for k, v in sst[6].items():
                        cur[6][k] = cur[6].get(k, 0.0) + v

    crossing_keys = {k for k, sst in merged.items() if sst[5]}
    print(
        f"[{st.upper()}] Pass 1A done in {time.time()-t0:.1f}s: touched_keyed={len(merged)}, "
        f"crossing={len(crossing_keys)}, unkeyed_hits={total_unkeyed_hits}/{total_unkeyed_checked}, "
        f"skipped_named_private={total_skipped_named}, already_gov={total_already_gov}",
        flush=True,
    )

    # Pass 1B: account for non-public fragments of boundary-crossing keyed parcels
    if crossing_keys:
        t_chunks = [(max_z_tiles[i::workers], crossing_keys, counted_all) for i in range(workers)]
        extra_cnt = 0
        with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as ex:
            for ext_map in ex.map(_pass1b_chunk, t_chunks):
                for pkey, (ea, mfrag) in ext_map.items():
                    merged[pkey][0] += ea
                    if mfrag > merged[pkey][2]:
                        merged[pkey][2] = mfrag
                        merged[pkey][3] = False
                    extra_cnt += 1
        print(f"[{st.upper()}] Pass 1B done in {time.time()-t0:.1f}s: adjusted {extra_cnt} crossing keys", flush=True)

    # Build flip_map: pkey -> clean agency ownerName
    flip_map: dict[str, str] = {}
    buckets = Counter()
    owner_dist = Counter()
    refreshed_gov_count = 0
    for pkey, sst in merged.items():
        tot, pub, _, rep_in, acres, _, agd, existing_owner = sst[:8]
        was_already_gov = bool(sst[8]) if len(sst) > 8 else False
        ov = pub / tot if tot > 0 else 0.0
        if ov < 0.25: b = "0-25%"
        elif ov < 0.50: b = "25-50%"
        elif ov < 0.70: b = "50-70%"
        elif ov < 0.85: b = "70-85%"
        elif ov < 0.95: b = "85-95%"
        else: b = "95-100%"
        buckets[b] += 1
        if ov >= ov_strict or (rep_in and ov >= ov_rep):
            new_own = pick_clean_owner_name(agd, st, existing_owner)
            if was_already_gov:
                if is_generic_gov_owner(new_own) or new_own == existing_owner.strip():
                    continue
                refreshed_gov_count += 1
            flip_map[pkey] = new_own
            owner_dist[new_own] += 1

    print(f"[{st.upper()}] Overlap buckets: {dict(buckets)}", flush=True)
    print(
        f"[{st.upper()}] Keyed parcels to flip/refresh: {len(flip_map):,} "
        f"(refreshed_generic_gov={refreshed_gov_count:,}, + {total_unkeyed_hits:,} unkeyed z{par_max_z} hits; force_all_gov={force_all_gov})",
        flush=True,
    )
    print(f"[{st.upper()}] Top 15 new ownerNames: {owner_dist.most_common(15)}", flush=True)

    if analyze_only:
        return {
            "state": st,
            "analyze_only": True,
            "buckets": dict(buckets),
            "keyed_to_flip": len(flip_map),
            "unkeyed_hits": total_unkeyed_hits,
            "skipped_named_private": total_skipped_named,
            "already_gov": total_already_gov,
            "top_owners": owner_dist.most_common(20),
        }

    # Release max_z_tiles RAM before Pass 2
    del max_z_tiles, groups, groups_map, merged, counted_all

    # Pass 2: Single-pass Hilbert-ordered streaming rewrite via all_tiles() + persistent ProcessPool!
    # (PMTiles v3 stores directory entries in ascending tile_id Hilbert order; avoiding per-tile
    # Reader.get() eliminates repeated leaf-directory gzip decompression -> 50x faster on 100k+ tiles!)
    has_unkeyed = total_unkeyed_checked > 0
    batch_size = 12000
    print(
        f"[{st.upper()}] Pass 2: Streaming all_tiles rewrite across z{par_min_z}..{par_max_z} "
        f"(batches of {batch_size:,}, flip_explicit_gov={flip_explicit_gov}, clean_az={clean_az})...",
        flush=True,
    )

    mod_tiles_total = 0
    flipped_feats_total = 0
    processed_tiles = 0
    sample_owners_all: set[str] = set()
    tmp_out = dst_path.with_suffix(".pmtiles.tmp")

    def _flush_batch(ex, writer, batch_entries: list[tuple[int, int, int, int, bytes, bool]]) -> None:
        nonlocal mod_tiles_total, flipped_feats_total, processed_tiles
        if not batch_entries:
            return
        rw_chunks = []
        for i in range(workers):
            ch = batch_entries[i::workers]
            if not ch:
                continue
            if has_unkeyed:
                needed_pub = {}
                for _, z, x, y, _, _ in ch:
                    pz = min(z, pub_max_z)
                    dz = z - pz
                    k1 = (pz, x >> dz, y >> dz)
                    if k1 in pub_raw:
                        needed_pub[k1] = pub_raw[k1]
                    elif pz > 10:
                        k2 = (pz - 1, x >> (dz + 1), y >> (dz + 1))
                        if k2 in pub_raw:
                            needed_pub[k2] = pub_raw[k2]
            else:
                needed_pub = {}
            rw_chunks.append((
                ch, is_gzip, st, flip_map, needed_pub, pub_max_z,
                ov_strict, ov_rep, force_all_gov, default_owner,
                flip_explicit_gov, clean_az, fix_dup_pids, refresh_generic_gov,
            ))

        batch_out: list[tuple[int, bytes]] = []
        for res_list, mt, ff, soms in ex.map(_rewrite_tile_chunk, rw_chunks):
            batch_out.extend(res_list)
            mod_tiles_total += mt
            flipped_feats_total += ff
            sample_owners_all.update(soms)
        batch_out.sort(key=lambda r: r[0])
        for tid, tb in batch_out:
            writer.write_tile(tid, tb)
        processed_tiles += len(batch_out)
        print(
            f"[{st.upper()}] Pass 2 flushed {processed_tiles:,} tiles "
            f"(mod_tiles={mod_tiles_total:,}, mod_feats={flipped_feats_total:,}, {time.time()-t0:.1f}s)",
            flush=True,
        )

    with src_path.open("rb") as fpar, tmp_out.open("wb") as out_fh:
        writer = PMTilesWriter(out_fh)
        batch_entries: list[tuple[int, int, int, int, bytes, bool]] = []
        prev_tid = -1
        with concurrent.futures.ProcessPoolExecutor(max_workers=workers) as ex:
            for (z, x, y), tb in all_tiles(MmapSource(fpar)):
                tid = zxy_to_tileid(z, x, y)
                if tid < prev_tid:
                    raise RuntimeError(f"[{st.upper()}] Source PMTiles not in Hilbert order: {tid} < {prev_tid}")
                prev_tid = tid
                batch_entries.append((tid, z, x, y, bytes(tb), has_unkeyed))
                if len(batch_entries) >= batch_size:
                    _flush_batch(ex, writer, batch_entries)
                    batch_entries.clear()
            if batch_entries:
                _flush_batch(ex, writer, batch_entries)
                batch_entries.clear()

        # Update PMTiles tilestats metadata cleanly
        new_meta = copy.deepcopy(orig_meta) if isinstance(orig_meta, dict) else {}
        ts_layers = (new_meta.get("tilestats") or {}).get("layers")
        if isinstance(ts_layers, list):
            for tsl in ts_layers:
                if isinstance(tsl, dict) and tsl.get("layer") == "parcels":
                    attrs = tsl.get("attributes") or []
                    for attr in attrs:
                        if attr.get("attribute") == "isGov":
                            if force_all_gov:
                                attr["count"] = 1
                                attr["values"] = [True]
                            else:
                                attr["count"] = 2
                                attr["values"] = [False, True]
                        elif attr.get("attribute") == "ownerName":
                            existing_vals = list(attr.get("values") or [])
                            if clean_az:
                                existing_vals = [v for v in existing_vals if not (isinstance(v, str) and APN_ONLY_OWNER_RE.match(v.strip()))]
                            merged_vals = sorted(set(existing_vals) | sample_owners_all)
                            if force_all_gov and "Private Landowner" in merged_vals:
                                merged_vals.remove("Private Landowner")
                            attr["values"] = merged_vals[:100]
                            attr["count"] = max(int(attr.get("count") or 0), len(merged_vals))
                        elif clean_az and attr.get("attribute") == "countyName":
                            attr["values"] = sorted(set(AZ_COUNTY_MAP.values()))
                            attr["count"] = len(AZ_COUNTY_MAP)
                        elif fix_dup_pids and attr.get("attribute") == "parcelId":
                            attr["count"] = int(tsl.get("count") or 1000)
                            attr["values"] = []

        new_header = {
            "tile_type": TileType.MVT,
            "tile_compression": tile_comp,
            "min_zoom": par_min_z,
            "max_zoom": par_max_z,
            "min_lon_e7": orig_header["min_lon_e7"],
            "min_lat_e7": orig_header["min_lat_e7"],
            "max_lon_e7": orig_header["max_lon_e7"],
            "max_lat_e7": orig_header["max_lat_e7"],
            "center_zoom": orig_header["center_zoom"],
            "center_lon_e7": orig_header["center_lon_e7"],
            "center_lat_e7": orig_header["center_lat_e7"],
        }
        writer.finalize(new_header, new_meta)
    os.replace(tmp_out, dst_path)
    del pub_raw

    print(
        f"[{st.upper()}] Wrote {dst_path.name} ({dst_path.stat().st_size:,} B) in {time.time()-t0:.1f}s: "
        f"modified_tiles={mod_tiles_total:,}, flipped_tile_features={flipped_feats_total:,}",
        flush=True,
    )

    # 3. Validate with pmtiles.exe verify + tests/code/validators.py
    pmtiles_bin = find_pmtiles_bin()
    if not pmtiles_bin:
        raise RuntimeError("pmtiles.exe binary not found!")
    proc = subprocess.run([pmtiles_bin, "verify", str(dst_path)], capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"pmtiles verify FAILED: {proc.stderr or proc.stdout}")
    print(f"[{st.upper()}] pmtiles verify: PASS ({(proc.stdout or proc.stderr).strip()})", flush=True)

    vres = V.validate_pmtiles(dst_path, expected_tile_type="mvt", required_vector_layers=("parcels",))
    if not vres.ok:
        raise RuntimeError(f"validators.validate_pmtiles FAILED: {vres.errors}")
    print(f"[{st.upper()}] validators.validate_pmtiles: PASS", flush=True)

    # 4. Run local spot checks BEFORE uploading!
    spot_results = []
    if spot_checks:
        with dst_path.open("rb") as fh:
            rd = Reader(MmapSource(fh))
            for label, lat, lon, expect_gov in spot_checks:
                hits = query_parcel_at_point(rd, par_max_z, lat, lon)
                if not hits:
                    raise RuntimeError(f"[{st.upper()}] Spot check '{label}' ({lat}, {lon}) returned 0 parcels!")
                gov_vals = [bool(h.get("isGov")) for h in hits]
                ok = all(g == expect_gov for g in gov_vals)
                info = [(h.get("parcelId"), h.get("isGov"), h.get("ownerName"), h.get("acres")) for h in hits]
                print(f"[{st.upper()}] LOCAL SPOT '{label}': expect_isGov={expect_gov} -> {info} [{'PASS' if ok else 'FAIL'}]", flush=True)
                spot_results.append({"label": label, "lat": lat, "lon": lon, "expect_isGov": expect_gov, "hits": info, "pass": ok})
                if not ok:
                    raise RuntimeError(f"[{st.upper()}] Spot check FAILED for '{label}': expected isGov={expect_gov}, got {info}")

    upload_info = None
    if upload:
        upload_info = upload_r2_pmtiles_and_patch_manifest(st, dst_path, dry_run=False)
        print(f"[{st.upper()}] R2 UPLOAD + MANIFEST + LIVE HEAD PASS: {upload_info}", flush=True)
        # Verify spot checks live via HTTPS Range requests!
        for label, lat, lon, expect_gov in spot_checks:
            hits = query_live_https_parcel_at_point(cfg["live_parcels_url"], par_max_z, lat, lon)
            gov_vals = [bool(h.get("isGov")) for h in hits]
            ok = bool(hits) and all(g == expect_gov for g in gov_vals)
            info = [(h.get("parcelId"), h.get("isGov"), h.get("ownerName"), h.get("acres")) for h in hits]
            print(f"[{st.upper()}] LIVE HTTPS SPOT '{label}': expect_isGov={expect_gov} -> {info} [{'PASS' if ok else 'FAIL'}]", flush=True)
            if not ok:
                raise RuntimeError(f"[{st.upper()}] LIVE HTTPS spot check FAILED for '{label}': {info}")

    return {
        "state": st,
        "keyed_parcels_flipped": len(flip_map),
        "unkeyed_maxz_hits": total_unkeyed_hits,
        "force_all_gov": force_all_gov,
        "modified_tiles": mod_tiles_total,
        "flipped_tile_features": flipped_feats_total,
        "skipped_named_private": total_skipped_named,
        "already_gov": total_already_gov,
        "old_size": src_path.stat().st_size,
        "new_size": dst_path.stat().st_size,
        "new_sha256": compute_sha256(dst_path),
        "buckets": dict(buckets),
        "top_owners": owner_dist.most_common(15),
        "spot_checks": spot_results,
        "upload": upload_info,
        "elapsed_sec": round(time.time() - t0, 2),
    }


def main():
    ap = argparse.ArgumentParser(description="Heal isGov=false public-land parcels in live R2 PMTiles.")
    ap.add_argument("--state", required=True, choices=sorted(STATE_NAMES.keys()))
    ap.add_argument("--work-dir", required=True)
    ap.add_argument("--ov-strict", type=float, default=0.85)
    ap.add_argument("--ov-rep", type=float, default=0.70)
    ap.add_argument("--force-all-gov", action="store_true")
    ap.add_argument("--default-owner", default="")
    ap.add_argument("--flip-explicit-gov", action="store_true", help="Flip strictly unambiguous federal/state government owners (e.g. US GOVERNMENT, STATE OF WISCONSIN) even on boundary slivers")
    ap.add_argument("--clean-az", action="store_true", help="Decode AZ numeric countyName (1..15) and rewrite raw APN private ownerName to 'Private Landowner'")
    ap.add_argument("--fix-dup-pids", action="store_true", help="Replace broken batch-counter duplicate parcelIds (e.g. SD-0, SD-7166) with deterministic bbox-hashed unique parcelIds")
    ap.add_argument("--refresh-generic-gov", action="store_true", help="Upgrade already-isGov=true parcels carrying generic agency names (e.g. 'Maryland DNR') to specific overlapping public unit names (e.g. 'Patapsco Valley State Park')")
    ap.add_argument("--analyze-only", action="store_true")
    ap.add_argument("--upload", action="store_true")
    ap.add_argument("--cleanup", action="store_true", help="Delete work_dir after successful upload+verify")
    args = ap.parse_args()

    spot_map = {
        "hi": [
            ("DLNR Unit E (Puu Waawaa 41,980 ac)", 19.78163, -155.76826, True),
            ("Mauna Kea Unit A (11,352 ac)", 19.82084, -155.46748, True),
            ("Hawaii Volcanoes NP (27,119 ac)", 19.4194, -155.2885, True),
            ("Parker Ranch Waimea (private)", 20.0200, -155.6700, False),
            ("Parker Ranch Mana Rd (private 641 ac)", 20.0050, -155.5900, False),
            ("Kailua-Kona Residential (private)", 19.6400, -155.9950, False),
        ],
        "mi": [
            ("Silver Lake State Park (MI-40438)", 43.67980, -86.50677, True),
            ("Silver Lake State Park South (MI-40453)", 43.6730, -86.5120, True),
            ("Pigeon River Country State Forest (MI-57141)", 45.1800, -84.4200, True),
        ],
        "wy": [
            ("National Elk Refuge (USFWS)", 43.48500, -110.74500, True),
            ("Grand Teton NP (NPS)", 43.74000, -110.72000, True),
            ("Shoshone NF (USFS 00000000000400)", 42.75000, -108.92000, True),
            ("Bighorn NF (USFS)", 44.77000, -107.52000, True),
            ("Yellowstone NP (NPS)", 44.60000, -110.50000, True),
            ("Bridger-Teton NF (USFS)", 43.75000, -110.10000, True),
            ("Wilson / Teton Valley Private Ranch", 43.4950, -110.8750, False),
            ("Alta / Teton Valley Private Ranch", 43.7550, -111.0350, False),
            ("Teton Village Private Parcel", 43.5880, -110.8270, False),
        ],
        "az": [
            ("Pinal County ASLD State Trust (W3L1-02)", 33.07982, -112.05116, True),
        ],
        "nv": [
            ("Lake Tahoe NV State Park (W3L1-03)", 39.14394, -119.85769, True),
            ("Red Rock Canyon BLM (W3L1-03)", 36.13584, -115.42952, True),
        ],
        "wi": [
            ("Chequamegon-Nicolet NF US GOVERNMENT (W3L2-01)", 45.51570, -88.51372, True),
        ],
    }

    work = Path(args.work_dir)
    res = heal_state(
        args.state,
        work,
        ov_strict=args.ov_strict,
        ov_rep=args.ov_rep,
        force_all_gov=args.force_all_gov,
        default_owner=args.default_owner,
        flip_explicit_gov=args.flip_explicit_gov,
        clean_az=args.clean_az,
        fix_dup_pids=args.fix_dup_pids,
        refresh_generic_gov=args.refresh_generic_gov,
        analyze_only=args.analyze_only,
        upload=args.upload,
        spot_checks=spot_map.get(args.state, []),
    )
    print(json.dumps(res, indent=2))
    if args.cleanup and args.upload:
        shutil.rmtree(work, ignore_errors=True)
        disk_root = "C:\\" if os.name == "nt" else "/"
        free_gb = shutil.disk_usage(disk_root).free / (1024 ** 3)
        print(f"[{args.state.upper()}] Cleaned {work} -> {disk_root} free = {free_gb:.2f} GiB", flush=True)


if __name__ == "__main__":
    main()
