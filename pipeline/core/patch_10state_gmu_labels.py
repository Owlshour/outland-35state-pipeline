#!/usr/bin/env python3
"""
In-place MVT attribute & search.db patcher for the 10 expansion states whose `mt_gmu`
hunting unit labels had missing/wrong source fields (CA, AK, ME, NE, MA, NC, MI, VT, IL, MD).

Preserves 100% of every other layer in `{st}_public_hunt.pmtiles` (public_lands, usfs_trails,
usfs_mvum, mt_burns, mt_fwp_access, wilderness, mt_bma, mi_adventure_guide, etc.) AND 100% of
the tippecanoe-compiled `mt_gmu` polygon geometries byte-for-byte — updating ONLY the
`districtNumber`, `districtName`, and `region` tags on each `mt_gmu` feature plus the `GMU`
rows in `{st}_search.db`, validating with `pmtiles verify` and `tests/code/validators.py`,
uploading back to `outland-35state-staging`, and republishing each state's manifest with
strict integrity checks.
"""
from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import re
import shutil
import sqlite3
import subprocess
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import mercantile
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from shapely.geometry import Point, Polygon, box, shape
from shapely.strtree import STRtree

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from pipeline.core.config import find_pmtiles_bin
from pipeline.core.schema import STATE_WILDLIFE_AGENCY_CODES, normalize_gmu_feature
from pipeline.core.vector_tiler import _encode_mvt_value, _encode_varint, _pb_bytes, _pb_packed_uint32, _pb_varint
from pipeline.orchestrator.r2_sync import (
    STAGING_BUCKET,
    download_file,
    publish_state_manifests,
    read_json_object,
    upload_file,
)
from tests.code import validators as V


def _resolve_pmtiles_bin() -> str:
    exe = shutil.which("pmtiles") or find_pmtiles_bin()
    if not exe:
        raise FileNotFoundError(
            "pmtiles CLI binary not found on PATH or via pipeline.core.config.find_pmtiles_bin() (set PMTILES_BIN)"
        )
    return exe

ALL_10_TARGETS = ("ca", "ak", "me", "ne", "ma", "nc", "mi", "vt", "il", "md")

# Concrete spot-check coordinates (lon, lat, expected substring in districtNumber or districtName)
SPOT_CHECKS: dict[str, tuple[float, float, str]] = {
    "ca": (-122.45064, 37.54836, "A (South)"),   # San Mateo Peninsula (John's screenshot!)
    "ak": (-149.8997, 61.2181, "14C"),           # Anchorage
    "me": (-69.7795, 44.3106, "23"),             # Augusta WMD 23
    "ne": (-103.0, 42.75, "Pine Ridge"),         # NW Nebraska Pine Ridge
    "ma": (-71.0589, 42.3601, "10"),             # Boston WMZ 10
    "nc": (-78.6382, 35.7796, "3"),              # Raleigh District 3
    "mi": (-85.855, 42.529, "003"),              # Allegan County DMU 003
    "vt": (-72.5754, 44.2601, "H"),              # Montpelier WMU H
    "il": (-90.21, 42.36, "Jo Daviess"),         # NW Illinois Jo Daviess County
    "md": (-79.27, 39.56, "Garrett"),            # Western Maryland Garrett County
}


# ---------------------------------------------------------------------------
# Protobuf MVT low-level helpers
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


def _unzigzag(n: int) -> int:
    return (n >> 1) ^ -(n & 1)


def _tile_px_to_lonlat(px: float, py: float, x: int, y: int, z: int, extent: int = 4096) -> tuple[float, float]:
    n = 1 << z
    tx = x + px / extent
    ty = y + py / extent
    lon = (tx / n) * 360.0 - 180.0
    lat_rad = math.atan(math.sinh(math.pi * (1.0 - 2.0 * ty / n)))
    lat = math.degrees(lat_rad)
    return lon, lat


def _decode_first_polygon_sample_lonlat(
    geom_bytes: bytes, x: int, y: int, z: int, extent: int
) -> tuple[float, float] | None:
    """Decode packed MVT polygon geometry commands and return a guaranteed interior (lon, lat)."""
    ints: list[int] = []
    pos = 0
    n = len(geom_bytes)
    while pos < n:
        v, pos = _rv(geom_bytes, pos)
        ints.append(v)

    cx = cy = 0
    i = 0
    rings: list[list[tuple[int, int]]] = []
    cur: list[tuple[int, int]] = []
    while i < len(ints):
        cmd_int = ints[i]
        i += 1
        cmd = cmd_int & 7
        count = cmd_int >> 3
        if cmd == 1:  # MoveTo
            for _ in range(count):
                if i + 1 >= len(ints):
                    break
                cx += _unzigzag(ints[i])
                cy += _unzigzag(ints[i + 1])
                i += 2
                if cur:
                    rings.append(cur)
                cur = [(cx, cy)]
        elif cmd == 2:  # LineTo
            for _ in range(count):
                if i + 1 >= len(ints):
                    break
                cx += _unzigzag(ints[i])
                cy += _unzigzag(ints[i + 1])
                i += 2
                cur.append((cx, cy))
        elif cmd == 7:  # ClosePath
            if cur:
                rings.append(cur)
                cur = []
    if cur:
        rings.append(cur)

    if not rings:
        return None

    # Find largest exterior ring (positive signed area in MVT Y-down, or largest abs area)
    best_ring = None
    best_area = -1.0
    for r in rings:
        if len(r) < 3:
            continue
        # Signed area*2 in Y-down
        a2 = 0
        m = len(r)
        for k in range(m):
            x1, y1 = r[k]
            x2, y2 = r[(k + 1) % m]
            a2 += x1 * y2 - x2 * y1
        if a2 > 0 and a2 > best_area:
            best_area = a2
            best_ring = r
    if best_ring is None:
        best_ring = max(rings, key=len)

    try:
        # Build polygon with any hole rings that follow (clipped to tile [0..extent] if helpful)
        poly = Polygon(best_ring)
        if not poly.is_valid:
            poly = poly.buffer(0)
        if not poly.is_empty:
            tile_clip = box(0, 0, extent, extent)
            clipped = poly.intersection(tile_clip)
            target = clipped if (not clipped.is_empty and clipped.area > 0) else poly
            rp = target.representative_point()
            return _tile_px_to_lonlat(rp.x, rp.y, x, y, z, extent)
    except Exception:
        pass

    # Fallback: average vertex
    ax = sum(p[0] for p in best_ring) / len(best_ring)
    ay = sum(p[1] for p in best_ring) / len(best_ring)
    return _tile_px_to_lonlat(ax, ay, x, y, z, extent)


def _extract_layer_name(layer_bytes: bytes) -> str | None:
    pos = 0
    n = len(layer_bytes)
    while pos < n:
        tag, pos = _rv(layer_bytes, pos)
        f, w = tag >> 3, tag & 7
        if w == 0:
            _, pos = _rv(layer_bytes, pos)
        elif w == 1:
            pos += 8
        elif w == 2:
            ln, pos = _rv(layer_bytes, pos)
            if f == 1:
                return layer_bytes[pos : pos + ln].decode("utf-8", "replace")
            pos += ln
        elif w == 5:
            pos += 4
        else:
            raise ValueError(f"Bad wire type {w}")
    return None


def _decode_mvt_string_value(val_bytes: bytes) -> str | None:
    pos = 0
    n = len(val_bytes)
    while pos < n:
        tag, pos = _rv(val_bytes, pos)
        f, w = tag >> 3, tag & 7
        if w == 2:
            ln, pos = _rv(val_bytes, pos)
            if f == 1:
                return val_bytes[pos : pos + ln].decode("utf-8", "replace")
            pos += ln
        elif w == 0:
            v, pos = _rv(val_bytes, pos)
            if f in (4, 5):
                return str(v)
        elif w == 1:
            pos += 8
        elif w == 5:
            pos += 4
    return None


def _rewrite_mt_gmu_layer(
    layer_bytes: bytes,
    z: int,
    x: int,
    y: int,
    single_props: dict[str, str] | None,
    lookup_fn,
    oid_map: dict[str, dict[str, str]] | None = None,
) -> bytes:
    """Rewrite ONLY tags/keys/values of `mt_gmu` layer, preserving feature geometry bytes bit-for-bit."""
    pos = 0
    n = len(layer_bytes)
    name = b"mt_gmu"
    version = 2
    extent = 4096
    raw_features: list[bytes] = []
    old_keys: list[str] = []
    old_vals: list[str | None] = []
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
                old_vals.append(_decode_mvt_string_value(sub))
            else:
                others.append(_encode_varint(tag) + _encode_varint(ln) + sub)
        elif w == 1:
            others.append(_encode_varint(tag) + layer_bytes[pos : pos + 8])
            pos += 8
        elif w == 5:
            others.append(_encode_varint(tag) + layer_bytes[pos : pos + 4])
            pos += 4

    old_dn_key_idx = old_keys.index("districtNumber") if "districtNumber" in old_keys else -1

    keys: list[str] = ["districtNumber", "districtName", "region"]
    key_idx = {k: i for i, k in enumerate(keys)}
    values: list[bytes] = []
    val_idx: dict[str, int] = {}

    def get_val_idx(s: str) -> int:
        if s not in val_idx:
            val_idx[s] = len(values)
            values.append(_encode_mvt_value(s))
        return val_idx[s]

    new_features: list[bytes] = []
    for feat in raw_features:
        fp = 0
        fn = len(feat)
        fid_bytes = b""
        gtype_bytes = b""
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

        props = None
        if oid_map and old_dn_key_idx >= 0:
            for ti in range(0, len(old_tag_ints) - 1, 2):
                if old_tag_ints[ti] == old_dn_key_idx:
                    vi = old_tag_ints[ti + 1]
                    if 0 <= vi < len(old_vals) and old_vals[vi] in oid_map:
                        props = oid_map[old_vals[vi]]
                    break

        if props is None:
            if single_props is not None:
                props = single_props
            else:
                pt_ll = _decode_first_polygon_sample_lonlat(geom_raw, x, y, z, extent) if geom_raw else None
                if pt_ll is None:
                    tb = mercantile.bounds(x, y, z)
                    pt_ll = ((tb.west + tb.east) * 0.5, (tb.south + tb.north) * 0.5)
                props = lookup_fn(pt_ll[0], pt_ll[1])

        tags = [
            key_idx["districtNumber"], get_val_idx(props["districtNumber"]),
            key_idx["districtName"], get_val_idx(props["districtName"]),
            key_idx["region"], get_val_idx(props["region"]),
        ]
        nf = bytearray()
        if fid_bytes:
            nf.extend(fid_bytes)
        nf.extend(_pb_packed_uint32(2, tags))
        if gtype_bytes:
            nf.extend(gtype_bytes)
        if geom_field_bytes:
            nf.extend(geom_field_bytes)
        if f_others:
            nf.extend(f_others)
        new_features.append(bytes(nf))

    out = bytearray()
    out.extend(_pb_varint(15, version))
    out.extend(_pb_bytes(1, name))
    for nf in new_features:
        out.extend(_pb_bytes(2, nf))
    for k in keys:
        out.extend(_pb_bytes(3, k.encode("utf-8")))
    for vb in values:
        out.extend(_pb_bytes(4, vb))
    out.extend(_pb_varint(5, extent))
    for o in others:
        out.extend(o)
    return bytes(out)


def _patch_tile_bytes(
    orig_bytes: bytes,
    is_gzip: bool,
    z: int,
    x: int,
    y: int,
    single_props: dict[str, str] | None,
    lookup_fn,
    oid_map: dict[str, dict[str, str]] | None = None,
) -> tuple[bytes, bool]:
    """Return `(new_tile_bytes, was_modified)`. Preserves all non-mt_gmu layers bit-exact."""
    raw = gzip.decompress(orig_bytes) if is_gzip else orig_bytes
    pos = 0
    n = len(raw)
    out = bytearray()
    modified = False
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
                if _extract_layer_name(sub) == "mt_gmu":
                    rewritten = _rewrite_mt_gmu_layer(sub, z, x, y, single_props, lookup_fn, oid_map=oid_map)
                    out.extend(_pb_bytes(3, rewritten))
                    modified = True
                    continue
            out.extend(raw[start:pos])
        elif w == 5:
            pos += 4
            out.extend(raw[start:pos])
    if not modified:
        return orig_bytes, False
    res = gzip.compress(bytes(out), compresslevel=6) if is_gzip else bytes(out)
    return res, True


# ---------------------------------------------------------------------------
# Official ArcGIS GeoJSON downloader (paginated, WGS84)
# ---------------------------------------------------------------------------

def fetch_arcgis_geojson(url: str) -> list[dict[str, Any]]:
    base = url.rstrip("/")
    features: list[dict[str, Any]] = []
    offset = 0
    page_size = 200
    while True:
        params = urllib.parse.urlencode({
            "where": "1=1",
            "outFields": "*",
            "outSR": "4326",
            "f": "geojson",
            "resultOffset": offset,
            "resultRecordCount": page_size,
        })
        req = urllib.request.Request(f"{base}/query?{params}", headers={"User-Agent": "OutlandMaps/3.0.4"})
        with urllib.request.urlopen(req, timeout=60) as r:
            d = json.loads(r.read().decode("utf-8", "replace"))
        batch = d.get("features") or []
        features.extend(batch)
        if not batch or len(batch) < page_size:
            break
        offset += len(batch)
    return features


def build_unit_spatial_index(
    state_code: str, unit_label: str, raw_features: list[dict[str, Any]]
) -> tuple[list[Any], list[dict[str, str]], STRtree]:
    """Normalize official GIS polygons and build an antimeridian-safe Shapely STRtree."""
    geoms: list[Any] = []
    props_list: list[dict[str, str]] = []
    for feat in raw_features:
        norm = normalize_gmu_feature(feat, unit_label=unit_label)
        if not norm:
            continue
        pr = dict(norm["properties"])
        # Special polish for Maine IDENTIFIER=0 (unassigned/coastal water polygons)
        if state_code == "me" and pr["districtNumber"] == "0":
            pr["districtNumber"] = "Coastal"
            pr["districtName"] = "Coastal / Unassigned WMD"
        shp = shape(norm["geometry"])
        if shp.is_empty:
            continue
        if not shp.is_valid:
            shp = shp.buffer(0)
        if shp.is_empty:
            continue
        geoms.append(shp)
        props_list.append(pr)

    if not geoms:
        raise RuntimeError(f"Zero valid normalized GMU polygons for {state_code}")
    tree = STRtree(geoms)
    return geoms, props_list, tree


def make_lookup_helpers(state_code: str, geoms: list[Any], props_list: list[dict[str, str]], tree: STRtree):
    is_ak = state_code == "ak"

    def tile_single_props(z: int, x: int, y: int) -> dict[str, str] | None:
        tb = mercantile.bounds(x, y, z)
        tbox = box(tb.west, tb.south, tb.east, tb.north)
        idxs = list(tree.query(tbox, predicate="intersects"))
        if is_ak and tb.west > 160.0:
            tbox_shift = box(tb.west - 360.0, tb.south, tb.east - 360.0, tb.north)
            idxs.extend(int(i) for i in tree.query(tbox_shift, predicate="intersects"))
        unique_props = {(props_list[int(i)]["districtNumber"], props_list[int(i)]["districtName"], props_list[int(i)]["region"]) for i in idxs}
        if len(unique_props) == 1:
            dn, dnm, reg = next(iter(unique_props))
            return {"districtNumber": dn, "districtName": dnm, "region": reg}
        return None

    def lookup_point(lon: float, lat: float) -> dict[str, str]:
        candidates_pts = [Point(lon, lat)]
        if is_ak:
            if lon > 160.0:
                candidates_pts.append(Point(lon - 360.0, lat))
            elif lon < -160.0:
                candidates_pts.append(Point(lon + 360.0, lat))
        for pt in candidates_pts:
            hits = tree.query(pt, predicate="intersects")
            if len(hits) > 0:
                best = min((int(i) for i in hits), key=lambda idx: geoms[idx].area)
                return props_list[best]
        # Nearest polygon fallback (handles 1px simplification edge mismatch cleanly)
        best_i = int(tree.nearest(candidates_pts[0]))
        return props_list[best_i]

    return tile_single_props, lookup_point


# ---------------------------------------------------------------------------
# Search DB GMU row updater
# ---------------------------------------------------------------------------

def patch_search_db_gmus(
    src_db: Path,
    dst_db: Path,
    state_code: str,
    geoms: list[Any],
    props_list: list[dict[str, str]],
) -> tuple[int, int]:
    """Replace ONLY `kind = 'GMU'` rows in `{st}_search.db`, rebuild FTS5, and VACUUM."""
    dst_db.write_bytes(src_db.read_bytes())
    agency = STATE_WILDLIFE_AGENCY_CODES.get(state_code, "STATE")
    st_up = state_code.upper()

    conn = sqlite3.connect(str(dst_db))
    try:
        conn.execute("PRAGMA journal_mode=DELETE")
        old_cnt = conn.execute("SELECT COUNT(*) FROM places WHERE kind='GMU'").fetchone()[0]
        conn.execute("DELETE FROM places WHERE kind='GMU'")

        # Deduplicate by districtName so multi-polygon units don't create duplicate search rows
        by_name: dict[str, tuple[Any, dict[str, str]]] = {}
        for g, pr in zip(geoms, props_list):
            key = pr["districtName"]
            if key not in by_name or g.area > by_name[key][0].area:
                by_name[key] = (g, pr)

        rows = []
        for nm, (g, pr) in sorted(by_name.items()):
            rp = g.representative_point()
            lon, lat = float(rp.x), float(rp.y)
            if lon > 180.0:
                lon -= 360.0
            elif lon < -180.0:
                lon += 360.0
            title = f"{st_up} {nm}"
            reg_part = f" • {pr['region']}" if pr.get("region") else ""
            subtitle = f"{nm}{reg_part} • {agency}"
            rows.append((title, subtitle, "GMU", round(lat, 5), round(lon, 5)))

        conn.executemany(
            "INSERT INTO places (title, subtitle, kind, lat, lon) VALUES (?, ?, ?, ?, ?)",
            rows,
        )
        conn.execute("INSERT INTO places_fts(places_fts) VALUES('rebuild')")
        conn.commit()
        conn.execute("VACUUM")
        chk = conn.execute("PRAGMA integrity_check").fetchone()[0]
        if chk != "ok":
            raise RuntimeError(f"{dst_db.name} integrity_check failed: {chk}")
        new_cnt = conn.execute("SELECT COUNT(*) FROM places WHERE kind='GMU'").fetchone()[0]
    finally:
        conn.close()
    return old_cnt, new_cnt


# ---------------------------------------------------------------------------
# Per-state orchestrator
# ---------------------------------------------------------------------------

def patch_state(state_code: str, state_cfg: dict[str, Any], dry_run: bool = False) -> dict[str, Any]:
    t0 = time.time()
    st = state_code.lower()
    unit_label = state_cfg["unitLabel"]
    gmu_url = state_cfg["gmuUrl"]
    print(f"\n================ [{st.upper()}] Patching mt_gmu ({unit_label}) ================")

    # 1. Fetch official GIS hunting unit polygons
    raw_feats = fetch_arcgis_geojson(gmu_url)
    print(f"  [{st.upper()}] Fetched {len(raw_feats)} official polygons from {gmu_url}")
    geoms, props_list, tree = build_unit_spatial_index(st, unit_label, raw_feats)
    # Build exact OBJECTID -> normalized props lookup for states (like MI) whose prior ETL wrote OBJECTID
    oid_map: dict[str, dict[str, str]] | None = None
    if st == "mi":
        oid_map = {}
        for feat in raw_feats:
            raw_p = feat.get("properties") or {}
            oid = raw_p.get("OBJECTID")
            norm = normalize_gmu_feature(feat, unit_label=unit_label)
            if oid is not None and norm:
                oid_map[str(oid)] = dict(norm["properties"])
        print(f"  [{st.upper()}] Built exact OBJECTID primary-key map ({len(oid_map)} DMUs)")
    uniq_nums = sorted({p["districtNumber"] for p in props_list})
    uniq_names = sorted({p["districtName"] for p in props_list})
    print(f"  [{st.upper()}] Normalized {len(geoms)} polygons -> {len(uniq_nums)} unique numbers: {uniq_nums[:8]}")
    # Sanity guard: never allow bare unitLabel or huge area floats!
    for n in uniq_nums:
        if n.lower() == unit_label.lower():
            raise RuntimeError(f"[{st.upper()}] Bare unitLabel still present in districtNumber: {n}")
        if re.fullmatch(r"\d{7,}(\.\d+)?", n):
            raise RuntimeError(f"[{st.upper()}] Looks like SHAPE_Area leaked into districtNumber: {n}")

    tile_single_props, lookup_point = make_lookup_helpers(st, geoms, props_list, tree)

    # Verify spot-check lookup against spatial index
    if st in SPOT_CHECKS:
        slon, slat, expect_sub = SPOT_CHECKS[st]
        sp = lookup_point(slon, slat)
        print(f"  [{st.upper()}] Spot-check ({slat}, {slon}) -> {sp}")
        if expect_sub and expect_sub.lower() not in (sp["districtNumber"] + " " + sp["districtName"]).lower():
            raise RuntimeError(f"[{st.upper()}] Spot-check mismatch: expected '{expect_sub}', got {sp}")

    with tempfile.TemporaryDirectory(prefix=f"gmu_patch_{st}_", ignore_cleanup_errors=True) as td:
        work = Path(td)
        src_pm = work / f"{st}_public_hunt_orig.pmtiles"
        dst_pm = work / f"{st}_public_hunt.pmtiles"
        src_db = work / f"{st}_search_orig.db"
        dst_db = work / f"{st}_search.db"
        regions_gj = work / f"{st}_regions_buffered.geojson"

        # 2. Capture prior R2 manifests & download existing core files
        prior_dropin = read_json_object(f"states/{st}/manifest.dropin.json", bucket=STAGING_BUCKET)
        prior_staging = read_json_object(f"states/{st}/staging_manifest.json", bucket=STAGING_BUCKET)
        if not prior_dropin or not prior_staging:
            raise RuntimeError(f"[{st.upper()}] Missing prior R2 manifests!")

        download_file(f"states/{st}/ready/{st}_public_hunt.pmtiles", src_pm, bucket=STAGING_BUCKET)
        download_file(f"states/{st}/ready/{st}_search.db", src_db, bucket=STAGING_BUCKET)
        download_file(f"states/{st}/regions/{st}_regions_buffered.geojson", regions_gj, bucket=STAGING_BUCKET)

        # 3. Stream-patch mt_gmu tags across all tiles (keeping all other layers bit-exact)
        with src_pm.open("rb") as fh:
            source = MmapSource(fh)
            try:
                reader = Reader(source)
                orig_header = reader.header()
                orig_meta = reader.metadata()
                tile_comp = orig_header["tile_compression"]
                is_gzip = tile_comp == Compression.GZIP

                # Collect tile tuples in Hilbert order
                tiles_in: list[tuple[int, int, int, int, bytes]] = []
                for (z, x, y), tb in all_tiles(source):
                    tiles_in.append((zxy_to_tileid(z, x, y), z, x, y, bytes(tb)))
            finally:
                if hasattr(source, "mmap") and source.mmap is not None:
                    source.mmap.close()

        tiles_in.sort(key=lambda r: r[0])
        patched_count = 0
        shortcut_count = 0

        tmp_out = dst_pm.with_suffix(".pmtiles.tmp")
        with tmp_out.open("wb") as out_fh:
            writer = PMTilesWriter(out_fh)
            for tid, z, x, y, tb in tiles_in:
                sp_single = None if oid_map else tile_single_props(z, x, y)
                if sp_single is not None:
                    shortcut_count += 1
                new_tb, did_mod = _patch_tile_bytes(tb, is_gzip, z, x, y, sp_single, lookup_point, oid_map=oid_map)
                if did_mod:
                    patched_count += 1
                writer.write_tile(tid, new_tb)

            # Update tilestats for mt_gmu cleanly
            new_meta = json.loads(json.dumps(orig_meta)) if isinstance(orig_meta, dict) else {}
            ts_layers = (new_meta.get("tilestats") or {}).get("layers")
            if isinstance(ts_layers, list):
                for tsl in ts_layers:
                    if isinstance(tsl, dict) and tsl.get("layer") == "mt_gmu":
                        tsl["count"] = len(geoms)
                        tsl["attributes"] = [
                            {
                                "attribute": "districtName",
                                "count": len(uniq_names),
                                "type": "string",
                                "values": uniq_names[:100],
                            },
                            {
                                "attribute": "districtNumber",
                                "count": len(uniq_nums),
                                "type": "string",
                                "values": uniq_nums[:100],
                            },
                            {
                                "attribute": "region",
                                "count": len({p["region"] for p in props_list if p["region"]}),
                                "type": "string",
                                "values": sorted({p["region"] for p in props_list if p["region"]})[:100],
                            },
                        ]

            new_header = {
                "tile_type": TileType.MVT,
                "tile_compression": tile_comp,
                "min_zoom": int(orig_header["min_zoom"]),
                "max_zoom": int(orig_header["max_zoom"]),
                "min_lon_e7": orig_header["min_lon_e7"],
                "min_lat_e7": orig_header["min_lat_e7"],
                "max_lon_e7": orig_header["max_lon_e7"],
                "max_lat_e7": orig_header["max_lat_e7"],
                "center_zoom": orig_header["center_zoom"],
                "center_lon_e7": orig_header["center_lon_e7"],
                "center_lat_e7": orig_header["center_lat_e7"],
            }
            writer.finalize(new_header, new_meta)
        os.replace(tmp_out, dst_pm)

        # 4. Patch search.db GMU rows
        old_gmu_rows, new_gmu_rows = patch_search_db_gmus(src_db, dst_db, st, geoms, props_list)

        # 5. Validate PMTiles structure + layers + spot-check tile decoded string!
        subprocess.run([_resolve_pmtiles_bin(), "verify", str(dst_pm)], check=True, capture_output=True)
        orig_layer_ids = [
            vl["id"] for vl in (orig_meta.get("vector_layers") or []) if isinstance(vl, dict) and vl.get("id")
        ]
        vres = V.validate_pmtiles(
            dst_pm,
            expected_tile_type="mvt",
            required_vector_layers=tuple(orig_layer_ids),
        )
        if not vres.ok:
            raise RuntimeError(f"[{st.upper()}] PMTiles validation failed: {vres.errors}")

        # Verify spot-check z10 tile actually contains the fixed label string in mt_gmu!
        if st in SPOT_CHECKS:
            slon, slat, expect_sub = SPOT_CHECKS[st]
            t_sc = mercantile.tile(slon, slat, 10)
            with dst_pm.open("rb") as fh:
                sc_src = MmapSource(fh)
                try:
                    t_raw = Reader(sc_src).get(t_sc.z, t_sc.x, t_sc.y)
                finally:
                    if hasattr(sc_src, "mmap") and sc_src.mmap is not None:
                        sc_src.mmap.close()
            if not t_raw:
                raise RuntimeError(f"[{st.upper()}] Spot-check z10 tile {t_sc} missing!")
            dec = gzip.decompress(t_raw) if is_gzip else t_raw
            if expect_sub and expect_sub.encode("utf-8") not in dec:
                raise RuntimeError(f"[{st.upper()}] Spot-check tile {t_sc} missing expected label '{expect_sub}'!")
            print(f"  [{st.upper()}] Verified decoded z10 tile {t_sc} contains '{expect_sub or 'valid mt_gmu'}'!")

        elapsed = time.time() - t0
        print(
            f"  [{st.upper()}] Patched {patched_count}/{len(tiles_in)} tiles (shortcut={shortcut_count}), "
            f"search.db GMUs {old_gmu_rows}->{new_gmu_rows}, "
            f"size {src_pm.stat().st_size/1024/1024:.2f}->{dst_pm.stat().st_size/1024/1024:.2f} MB in {elapsed:.1f}s"
        )

        if dry_run:
            return {"state": st, "dry_run": True, "patched_tiles": patched_count, "uniq_nums": uniq_nums[:6]}

        # 6. Upload patched public_hunt.pmtiles + search.db to R2 & republish manifests
        upload_file(dst_pm, f"states/{st}/ready/{st}_public_hunt.pmtiles", bucket=STAGING_BUCKET, verify_pmtiles=True, delete_local=False)
        upload_file(dst_db, f"states/{st}/ready/{st}_search.db", bucket=STAGING_BUCKET, verify_pmtiles=False, delete_local=False)

        # Preserve exact prior region bbox mode (registry vs buffered geojson) so no region lidarFiles shift
        prior_reg_bb = {str(r["id"]): [round(float(v), 4) for v in r["bbox"]] for r in (prior_dropin.get("regions") or [])}
        cfg_reg_bb = {str(r["id"]): [round(float(v), 4) for v in r["bbox"]] for r in (state_cfg.get("regions") or [])}
        use_regions_gj = regions_gj if prior_reg_bb != cfg_reg_bb else None

        pub = publish_state_manifests(
            st,
            state_cfg,
            bucket=STAGING_BUCKET,
            existing_staging_manifest=prior_staging,
            regions_geojson_path=use_regions_gj,
            dry_run=False,
        )

        # Strict manifest preservation check (identical to inject_mi_adventure_guide.py!)
        new_dropin = pub["dropin_manifest"]
        old_core = {f["name"]: f for f in prior_dropin["core"]["files"]}
        new_core = {f["name"]: f for f in new_dropin["core"]["files"]}
        assert set(old_core.keys()) == set(new_core.keys()), f"[{st.upper()}] Core file list changed!"
        for cname in old_core:
            if cname not in (f"{st}_public_hunt.pmtiles", f"{st}_search.db"):
                assert old_core[cname] == new_core[cname], f"[{st.upper()}] Unexpected change on {cname}!"
        old_regs = {r["id"]: r for r in prior_dropin["regions"]}
        new_regs = {r["id"]: r for r in new_dropin["regions"]}
        assert set(old_regs.keys()) == set(new_regs.keys()), f"[{st.upper()}] Region IDs changed!"
        for rid in old_regs:
            for lk in ("hdFiles", "lidarFiles", "ultraZ17Files"):
                old_n = {x["name"] for x in old_regs[rid].get(lk) or []}
                new_n = {x["name"] for x in new_regs[rid].get(lk) or []}
                assert old_n.issubset(new_n), f"[{st.upper()}] Region {rid} lost files in {lk}!"

        print(f"  [{st.upper()}] UPLOADED & MANIFEST VERIFIED! New version: {new_dropin.get('version')}")
        return {
            "state": st,
            "patched_tiles": patched_count,
            "total_tiles": len(tiles_in),
            "gmu_count": len(geoms),
            "sample_nums": uniq_nums[:5],
            "new_version": new_dropin.get("version"),
            "elapsed_s": round(time.time() - t0, 1),
        }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--states", default=",".join(ALL_10_TARGETS), help="Comma-separated state codes")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args(argv)

    reg_raw = json.loads((REPO_ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
    states_map = reg_raw.get("states") if isinstance(reg_raw, dict) and "states" in reg_raw else reg_raw
    target_states = [s.strip().lower() for s in args.states.split(",") if s.strip()]

    results = []
    for st in target_states:
        results.append(patch_state(st, states_map[st], dry_run=args.dry_run))
    print("\n=== SUMMARY ===")
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
