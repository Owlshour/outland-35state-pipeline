"""State Core & Vector Acquisition Harvester, Hard QA Gates, and Schema-Validated Manifest Emitter.

Builds all Core non-imagery/non-LiDAR artifacts for any of the 35 expansion states:
- `regions/{st}_regions_buffered.geojson` (dual properties `{id, regionId, title, regionName, subtitle, kind, bbox}`)
- `normalized/{st}_{layer}.parquet` (EPSG:4326 Zstd GeoParquet v1.1.0 for parcels + all 10 public_hunt layers)
- `ready/{st}_basemap.pmtiles` (pinned OpenFreeMap Liberty z0-14, polygon-clipped via `--region`)
- `ready/{st}_parcels.pmtiles` (layer `parcels`, `-Z10` <2.5M / `-Z11` >=2.5M to `-z14`)
- `ready/{st}_public_hunt.pmtiles` (exact 10 legacy layers, `-Z5 -z13`)
- `ready/{st}_search.db` (single-thread SQLite 3 FTS5 `unicode61 remove_diacritics 2`, `journal_mode=DELETE`, GNIS + hunt + parcels)
- `staging_manifest.json` (`StateStagingManifest`), `manifest.dropin.json` (`DropInProdManifest`), `checksums.sha256`

Strictly rejects all 15 existing production states via `validate_state_code()`.
"""

from __future__ import annotations

import asyncio
import datetime
import itertools
import json
import math
import os
import shutil
import sqlite3
import struct
import subprocess
import time
from pathlib import Path
from typing import Any, Iterator

import pyarrow as pa
import pyarrow.parquet as pq
from shapely import from_wkb
from shapely.geometry import box, mapping, shape

from .arcgis_fast import HarvestStats, harvest_arcgis_layer_async
from .config import (
    DEFAULT_MANIFEST_SCHEMA,
    DEFAULT_MIN_FREE_GB,
    SAFE_OBJECT_KEY_RE,
    STAGING_BUCKET,
    CoreConfig,
    assert_disk_space,
    find_pmtiles_bin,
    validate_staging_target,
    validate_state_code,
)
from .download import compute_sha256, download_file_async, normalize_url_list
from .national_bulk import (
    clip_geoparquet_to_geometry,
    iter_vector_features_4326,
    load_gnis_for_state,
    read_vector_features_4326,
    resolve_openfreemap_version,
    slice_padus_for_state,
)
from .schema import (
    PUBLIC_HUNT_LAYERS,
    StreamingGeoParquetWriter,
    approx_centroid,
    clean_str,
    compute_bbox,
    derive_projected_parcel_out_fields,
    derive_wildlife_agency_code,
    finalize_search_db,
    init_search_db,
    normalize_access_feature,
    normalize_bma_feature,
    normalize_burn_feature,
    normalize_gmu_feature,
    normalize_mvum_feature,
    normalize_parcel_properties,
    normalize_public_land_feature,
    normalize_trail_feature,
    normalize_wilderness_feature,
    parcel_relevant_column_names,
    parse_gnis_zip_for_states,
    suppress_generic_overlaps_on_state_parks,
    write_geoparquet,
)
from .vector_tiler import compile_parcels_pmtiles, compile_public_hunt_pmtiles

ALL_CORE_LAYERS: tuple[str, ...] = ("regions", "basemap", "parcels", "public_hunt", "search_db")

# Explicit schema definitions for all normalized GeoParquet outputs
PARCELS_PARQUET_SCHEMA: list[tuple[str, pa.DataType]] = [
    ("parcelId", pa.string()),
    ("ownerName", pa.string()),
    ("isGov", pa.bool_()),
    ("stateCode", pa.string()),
    ("countyName", pa.string()),
    ("acres", pa.float64()),
    ("situsAddress", pa.string()),
    ("mailingAddress", pa.string()),
    ("careOf", pa.string()),
    ("propertyType", pa.string()),
    ("totalValue", pa.string()),
    ("landValue", pa.string()),
    ("buildingValue", pa.string()),
    ("taxYear", pa.string()),
    ("subdivision", pa.string()),
    ("trsSection", pa.string()),
    ("legalDescription", pa.string()),
    ("bbox", pa.string()),
]

PUBLIC_HUNT_PARQUET_SCHEMAS: dict[str, list[tuple[str, pa.DataType]]] = {
    "public_lands": [("agencyCode", pa.string()), ("unitName", pa.string())],
    "mt_gmu": [("districtNumber", pa.string()), ("districtName", pa.string()), ("region", pa.string())],
    "elk_zones": [("zoneName", pa.string()), ("zoneId", pa.string())],
    "motorized_rules": [("title", pa.string()), ("ruleSummary", pa.string())],
    "mt_bma": [
        ("bmaName", pa.string()),
        ("bmaNumber", pa.string()),
        ("permissionType", pa.string()),
        ("pdfMapUrl", pa.string()),
    ],
    "wilderness": [("wildernessname", pa.string()), ("gis_acres", pa.float64())],
    "usfs_trails": [
        ("trailName", pa.string()),
        ("trailNumber", pa.string()),
        ("trailClass", pa.string()),
        ("trailType", pa.string()),
        ("motorized", pa.bool_()),
        ("lengthMiles", pa.float64()),
        ("allowedTerraUse", pa.string()),
        ("allowedUse", pa.string()),
        ("bikeLegal", pa.bool_()),
        ("bicycleAllowed", pa.string()),
        ("surface", pa.string()),
        ("treadWidth", pa.string()),
        ("trailWidth", pa.string()),
        ("trailGrade", pa.string()),
        ("ebike", pa.string()),
        ("ebikeAllowed", pa.bool_()),
    ],
    "usfs_mvum": [
        ("roadId", pa.string()),
        ("roadName", pa.string()),
        ("designation", pa.string()),
        ("routeType", pa.string()),
        ("vehicleClass", pa.string()),
        ("allowedVehicles", pa.string()),
        ("seasonal", pa.bool_()),
        ("datesOpen", pa.string()),
        ("seasonalNote", pa.string()),
        ("surface", pa.string()),
        ("maintLevel", pa.string()),
        ("trailWidth", pa.string()),
        ("ebikeAllowed", pa.bool_()),
    ],
    "mt_burns": [
        ("fireName", pa.string()),
        ("fireYear", pa.int32()),
        ("acres", pa.int32()),
        ("burnBand", pa.string()),
        ("label", pa.string()),
    ],
    "mt_fwp_access": [
        ("siteName", pa.string()),
        ("siteType", pa.string()),
        ("boatFacility", pa.string()),
        ("camping", pa.string()),
        ("hunting", pa.string()),
        ("huntAccess", pa.string()),
    ],
}

# Mapping from public_hunt layer name -> normalized Parquet stem (`ARCHITECTURE.md` §2.1)
_LAYER_TO_PARQUET_STEM: dict[str, str] = {
    "public_lands": "public_lands",
    "mt_gmu": "gmu",
    "elk_zones": "elk_zones",
    "motorized_rules": "motorized_rules",
    "mt_bma": "bma",
    "wilderness": "wilderness",
    "usfs_trails": "usfs_trails",
    "usfs_mvum": "usfs_mvum",
    "mt_burns": "burns",
    "mt_fwp_access": "access",
}

# Maximum bulk archive size (bytes) where we prefer bulk over fast small REST for access/GMU layers
# (Explicitly skips WA's 713 MB PDF-bundled `bulkAccessUrl` per ARCHITECTURE.md §3.2!)
MAX_LIGHTWEIGHT_BULK_AUX_BYTES: int = 80 * 1024 * 1024


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _dropin_version_now() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d-%H%M")


def _parse_pmtiles_header_basic(path: Path) -> dict[str, Any]:
    """Quick binary parse of 127-byte PMTiles v3 header for QA gates."""
    sz = path.stat().st_size
    if sz < 127:
        raise ValueError(f"PMTiles too small: {sz} bytes")
    with path.open("rb") as fh:
        raw = fh.read(127)
    if raw[0:7] != b"PMTiles" or raw[7] != 3:
        raise ValueError(f"Invalid PMTiles v3 magic/version: {raw[:8]!r}")
    (
        _rdo, _rdl, _jmo, _jml, _ldo, _ldl, _tdo, _tdl,
        addressed_tiles, tile_entries, tile_contents,
    ) = struct.unpack_from("<11Q", raw, 8)
    (
        clustered, int_comp, tile_comp, tile_type,
        min_zoom, max_zoom, min_lon_e7, min_lat_e7, max_lon_e7, max_lat_e7,
        _cz, _clon, _clat,
    ) = struct.unpack_from("<6B4iB2i", raw, 96)
    return {
        "size_bytes": sz,
        "addressed_tiles": addressed_tiles,
        "tile_entries": tile_entries,
        "tile_contents": tile_contents,
        "clustered": bool(clustered),
        "internal_compression": int_comp,
        "tile_compression": tile_comp,
        "tile_type": tile_type,
        "min_zoom": min_zoom,
        "max_zoom": max_zoom,
        "bbox": [
            round(min_lon_e7 / 1e7, 6),
            round(min_lat_e7 / 1e7, 6),
            round(max_lon_e7 / 1e7, 6),
            round(max_lat_e7 / 1e7, 6),
        ],
    }


def _sync_national_from_r2_if_needed(
    national_dir_spec: str | Path,
    local_cache_dir: Path,
    state_code: str,
    min_free_gb: float,
) -> Path:
    """Resolve `--national-dir`: either a local directory or `r2://outland-35state-staging/national`."""
    spec_str = str(national_dir_spec).strip()
    if not spec_str.lower().startswith("r2://"):
        return Path(spec_str)

    from pipeline.orchestrator import r2_sync

    local_cache_dir.mkdir(parents=True, exist_ok=True)
    keys_to_pull = [
        "national/openfreemap/us_ofm_version.json",
        f"national/tiger/state_polys/{state_code}_buffered_2mi.geojson",
        "national/gnis/gnis_domestic_names.parquet",
        "national/padus/padus_4_1_fee.parquet",
        "national/usfws/nwps_wilderness.parquet",
        "national/usfs/edw_trails.parquet",
        "national/usfs/edw_mvum_roads.parquet",
        "national/usfs/edw_mvum_trails.parquet",
        "national/nifc/fire_perimeters_2000plus.parquet",
    ]
    for r2_key in keys_to_pull:
        rel = r2_key.removeprefix("national/")
        dst = local_cache_dir / rel
        if dst.exists() and dst.stat().st_size > 0:
            continue
        try:
            if r2_sync.object_exists(r2_key, min_bytes=16) is not None:
                r2_sync.download_file(r2_key, dst, required_free_floor_gib=min_free_gb)
        except Exception:
            continue
    return local_cache_dir


def _load_state_clip_geometry(
    state_code: str,
    state_cfg: dict[str, Any],
    national_dir: Path,
    override_bbox: tuple[float, float, float, float] | None = None,
):
    """Return `(shapely_clip_geom, state_poly_geojson_path_or_none)`."""
    if override_bbox is not None:
        return box(*override_bbox), None

    poly_path = national_dir / "tiger" / "state_polys" / f"{state_code}_buffered_2mi.geojson"
    if poly_path.exists():
        try:
            fc = json.loads(poly_path.read_text(encoding="utf-8"))
            feats = fc.get("features") or []
            if feats and feats[0].get("geometry"):
                shp = shape(feats[0]["geometry"])
                if not shp.is_empty:
                    return shp, poly_path
        except Exception:
            pass

    w, s, e, n = state_cfg["bbox"]
    geom = box(w, s, e, n)
    if state_cfg.get("antimeridianBbox"):
        aw, as_, ae, an = state_cfg["antimeridianBbox"]
        geom = geom.union(box(aw, as_, ae, an))
    return geom, None


def build_state_regions_geojson(
    state_code: str,
    state_cfg: dict[str, Any],
    state_clip_geom,
    out_path: Path,
) -> dict[str, Any]:
    """Generate `regions/{st}_regions_buffered.geojson` with dual schema properties."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    features: list[dict[str, Any]] = []
    region_defs: list[dict[str, Any]] = []

    for reg in state_cfg.get("regions") or []:
        rid = str(reg["id"])
        title = str(reg["title"])
        subtitle = str(reg.get("subtitle") or title)
        rb = [float(x) for x in reg["bbox"]]
        rbox = box(rb[0], rb[1], rb[2], rb[3])
        clipped = rbox.intersection(state_clip_geom)
        if clipped.is_empty:
            clipped = rbox
        cb = clipped.bounds
        clipped_bbox = [round(cb[0], 5), round(cb[1], 5), round(cb[2], 5), round(cb[3], 5)]
        features.append(
            {
                "type": "Feature",
                "properties": {
                    "id": rid,
                    "regionId": rid,
                    "title": title,
                    "regionName": title,
                    "subtitle": subtitle,
                    "kind": "buffered_2mi",
                    "bbox": clipped_bbox,
                },
                "geometry": mapping(clipped),
            }
        )
        region_defs.append(
            {
                "id": rid,
                "title": title,
                "subtitle": subtitle,
                "bbox": clipped_bbox,
                "polygonClipped": True,
                "bufferMiles": 2.0,
            }
        )

    fc = {"type": "FeatureCollection", "features": features}
    # UTF-8 without BOM for go-pmtiles / GDAL compatibility
    out_path.write_text(json.dumps(fc, separators=(",", ":")), encoding="utf-8")
    return {"path": out_path, "region_defs": region_defs, "feature_count": len(features)}


def _compute_shortest_arc_lon_bounds(
    lon_bins: dict[int, list[float]],
) -> tuple[float, float, float]:
    """Compute PMTiles-valid `(min_lon, max_lon, center_lon)` from 1-deg longitude bins.

    Each bin stores `[min_w, max_e, count, sum_mid]` in `[-180, 180]`.
    When coverage straddles ±180° (e.g. Alaska + Western Aleutians), computes a
    tile-weighted `center_lon` over the dominant landmass (e.g. ~-152° instead of 0°)
    while emitting `(-180.0, 180.0)` for header bounds so `min_lon_e7 < max_lon_e7`
    passes `go-pmtiles verify` (which rejects `min_lon_e7 > max_lon_e7` with area <= 0).
    """
    if not lon_bins:
        return (-180.0, 180.0, 0.0)
    intervals = sorted((float(v[0]), float(v[1])) for v in lon_bins.values())
    merged: list[list[float]] = [[intervals[0][0], intervals[0][1]]]
    for w, e in intervals[1:]:
        if w <= merged[-1][1] + 1e-9:
            if e > merged[-1][1]:
                merged[-1][1] = e
        else:
            merged.append([w, e])

    wrap_gap = (merged[0][0] + 360.0) - merged[-1][1]
    best_gap = -1.0
    best_idx = -1
    for idx in range(len(merged) - 1):
        gap = merged[idx + 1][0] - merged[idx][1]
        if gap > best_gap:
            best_gap = gap
            best_idx = idx

    if len(merged) == 1 or best_gap <= wrap_gap + 1e-9:
        min_lon = max(-180.0, merged[0][0])
        max_lon = min(180.0, merged[-1][1])
        return (min_lon, max_lon, 0.5 * (min_lon + max_lon))

    arc_min_lon = max(-180.0, merged[best_idx + 1][0])
    arc_max_lon = min(180.0, merged[best_idx][1])
    total_w = 0.0
    sum_u = 0.0
    for _bw, _be, cnt, s_mid in lon_bins.values():
        if cnt <= 0:
            continue
        mean_b = s_mid / cnt
        u = mean_b if mean_b >= arc_min_lon else (mean_b + 360.0)
        sum_u += u * cnt
        total_w += cnt
    center_u = (sum_u / total_w) if total_w > 0 else 0.5 * (arc_min_lon + arc_max_lon + 360.0)
    center_lon = ((center_u + 180.0) % 360.0) - 180.0
    return (-180.0, 180.0, center_lon)


def _merge_pmtiles_archives(src_paths: list[Path], out_path: Path) -> None:
    """Stream-merge multiple Hilbert-sorted PMTiles v3 archives with antimeridian-safe header bounds."""
    import mmap
    from pmtiles.reader import Reader, all_tiles
    from pmtiles.tile import Compression, TileType, zxy_to_tileid
    from pmtiles.writer import Writer as PMTilesWriter

    fhs = []
    mmaps = []
    try:
        readers = []
        iters = []
        first_hdr: dict[str, Any] | None = None
        first_meta: dict[str, Any] = {}
        for p in src_paths:
            fh = p.open("rb")
            fhs.append(fh)
            mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
            mmaps.append(mm)
            src = lambda off, length, _m=mm: _m[off : off + length]
            rdr = Reader(src)
            hdr = rdr.header()
            if first_hdr is None:
                first_hdr = hdr
                first_meta = dict(rdr.metadata() or {})
            readers.append(rdr)
            iters.append(all_tiles(src))

        assert first_hdr is not None
        # 2+-way streaming merge ordered strictly by ascending Hilbert tile_id (deduplicating shared tiles)
        heads: list[tuple[int, int, int, int, bytes] | None] = []
        for it in iters:
            try:
                (z, x, y), data = next(it)
                heads.append((zxy_to_tileid(z, x, y), z, x, y, data))
            except StopIteration:
                heads.append(None)

        min_z = 99
        max_z = -1
        zoom_lat: dict[int, list[float]] = {}
        zoom_lon_bins: dict[int, dict[int, list[float]]] = {}

        def _track_tile(z: int, x: int, y: int) -> None:
            nonlocal min_z, max_z
            if z < min_z:
                min_z = z
            if z > max_z:
                max_z = z
            n_tiles = float(1 << z)
            w = (x / n_tiles) * 360.0 - 180.0
            e = ((x + 1) / n_tiles) * 360.0 - 180.0
            no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n_tiles))))
            so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n_tiles))))
            lb = zoom_lat.get(z)
            if lb is None:
                zoom_lat[z] = [so, no]
            else:
                if so < lb[0]:
                    lb[0] = so
                if no > lb[1]:
                    lb[1] = no
            mid_lon = 0.5 * (w + e)
            bkey = max(-180, min(179, int(math.floor(mid_lon))))
            bins = zoom_lon_bins.setdefault(z, {})
            rec = bins.get(bkey)
            if rec is None:
                bins[bkey] = [w, e, 1.0, mid_lon]
            else:
                if w < rec[0]:
                    rec[0] = w
                if e > rec[1]:
                    rec[1] = e
                rec[2] += 1.0
                rec[3] += mid_lon

        last_tid = -1
        with out_path.open("wb") as out_fh:
            writer = PMTilesWriter(out_fh)
            while True:
                best_i = -1
                best_tid = -1
                for i, item in enumerate(heads):
                    if item is None:
                        continue
                    if best_i == -1 or item[0] < best_tid:
                        best_i = i
                        best_tid = item[0]
                if best_i == -1:
                    break
                tid, z, x, y, data = heads[best_i]  # type: ignore[misc]
                # Advance cursor (and any duplicate cursor with the same tile_id)
                for i, item in enumerate(heads):
                    if item is not None and item[0] == tid:
                        try:
                            (nz, nx, ny), ndata = next(iters[i])
                            heads[i] = (zxy_to_tileid(nz, nx, ny), nz, nx, ny, ndata)
                        except StopIteration:
                            heads[i] = None
                if tid <= last_tid:
                    continue
                writer.write_tile(tid, data)
                last_tid = tid
                _track_tile(z, x, y)

            if max_z < 0:
                raise RuntimeError("Merged PMTiles archive contained 0 tiles")
            min_lon, max_lon, center_lon = _compute_shortest_arc_lon_bounds(
                zoom_lon_bins.get(max_z) or zoom_lon_bins.get(min_z) or {}
            )
            min_lat, max_lat = zoom_lat.get(max_z) or zoom_lat.get(min_z) or [-85.051129, 85.051129]
            center_lat = 0.5 * (min_lat + max_lat)
            hdr_out = {
                "tile_type": TileType(first_hdr["tile_type"]),
                "tile_compression": Compression(first_hdr["tile_compression"]),
                "min_zoom": min_z,
                "max_zoom": max_z,
                "min_lon_e7": int(round(min_lon * 1e7)),
                "min_lat_e7": int(round(min_lat * 1e7)),
                "max_lon_e7": int(round(max_lon * 1e7)),
                "max_lat_e7": int(round(max_lat * 1e7)),
                "center_zoom": min_z,
                "center_lon_e7": int(round(center_lon * 1e7)),
                "center_lat_e7": int(round(center_lat * 1e7)),
            }
            writer.finalize(hdr_out, first_meta)
    finally:
        for mm in mmaps:
            try:
                mm.close()
            except Exception:
                pass
        for fh in fhs:
            try:
                fh.close()
            except Exception:
                pass


def extract_state_basemap(
    state_code: str,
    state_cfg: dict[str, Any],
    national_catalog: dict[str, Any],
    national_dir: Path,
    state_poly_path: Path | None,
    out_pmtiles: Path,
    *,
    clip_bbox: tuple[float, float, float, float] | None = None,
    download_threads: int = 16,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    resume: bool = True,
) -> dict[str, Any]:
    """Extract `{st}_basemap.pmtiles` from pinned OpenFreeMap via `pmtiles extract`."""
    out_pmtiles.parent.mkdir(parents=True, exist_ok=True)
    assert_disk_space(out_pmtiles.parent, min_free_gb=min_free_gb, context=f"basemap {state_code}")

    ofm_meta_path = national_dir / "openfreemap" / "us_ofm_version.json"
    if ofm_meta_path.exists():
        ofm_meta = json.loads(ofm_meta_path.read_text(encoding="utf-8"))
        ofm_ver = ofm_meta["pinnedVersion"]
        ofm_url = ofm_meta["tilesUrl"]
    else:
        ofm_ver, ofm_url = resolve_openfreemap_version(national_catalog)

    pmtiles_bin = find_pmtiles_bin()
    if not pmtiles_bin:
        raise RuntimeError("`pmtiles` CLI binary is required to extract basemap PMTiles.")

    if resume and out_pmtiles.exists() and out_pmtiles.stat().st_size > 16_384:
        try:
            subprocess.run([pmtiles_bin, "verify", str(out_pmtiles)], check=True, capture_output=True)
            hdr = _parse_pmtiles_header_basic(out_pmtiles)
            return {
                "path": out_pmtiles,
                "ofm_version": ofm_ver,
                "ofm_url": ofm_url,
                "header": hdr,
                "resumed": True,
                "pmtiles_verified": True,
            }
        except Exception:
            out_pmtiles.unlink(missing_ok=True)

    tmp_out = out_pmtiles.with_suffix(".pmtiles.tmp")
    tmp_main = out_pmtiles.with_suffix(".main.pmtiles.tmp")
    tmp_anti = out_pmtiles.with_suffix(".anti.pmtiles.tmp")
    antimeridian_bbox = state_cfg.get("antimeridianBbox") if clip_bbox is None else None
    last_err: Exception | None = None
    for attempt in range(1, 4):
        tmp_out.unlink(missing_ok=True)
        tmp_main.unlink(missing_ok=True)
        tmp_anti.unlink(missing_ok=True)

        try:
            if clip_bbox is None and antimeridian_bbox and len(antimeridian_bbox) == 4:
                # Extract BOTH Western-hemisphere mainland AND Eastern-hemisphere Western Aleutians (+172.35..+179.99)
                pad = 0.05
                w, s, e, n = state_cfg["bbox"]
                aw, as_, ae, an = antimeridian_bbox
                main_bbox_str = (
                    f"{max(-179.99, w - pad):.5f},{max(-85.0, s - pad):.5f},"
                    f"{min(179.99, e + pad):.5f},{min(85.0, n + pad):.5f}"
                )
                anti_bbox_str = (
                    f"{max(-179.99, aw - pad):.5f},{max(-85.0, as_ - pad):.5f},"
                    f"{min(179.99, ae + pad):.5f},{min(85.0, an + pad):.5f}"
                )
                subprocess.run(
                    [pmtiles_bin, "extract", ofm_url, str(tmp_main), f"--download-threads={download_threads}", f"--bbox={main_bbox_str}"],
                    check=True, capture_output=True, text=True,
                )
                subprocess.run(
                    [pmtiles_bin, "extract", ofm_url, str(tmp_anti), f"--download-threads={download_threads}", f"--bbox={anti_bbox_str}"],
                    check=True, capture_output=True, text=True,
                )
                _merge_pmtiles_archives([tmp_main, tmp_anti], tmp_out)
                tmp_main.unlink(missing_ok=True)
                tmp_anti.unlink(missing_ok=True)
            else:
                cmd = [pmtiles_bin, "extract", ofm_url, str(tmp_out), f"--download-threads={download_threads}"]
                if clip_bbox is not None:
                    cmd.append(f"--bbox={clip_bbox[0]},{clip_bbox[1]},{clip_bbox[2]},{clip_bbox[3]}")
                elif state_poly_path is not None and state_poly_path.exists() and state_code != "ak":
                    cmd.append(f"--region={state_poly_path}")
                else:
                    w, s, e, n = state_cfg["bbox"]
                    pad = 0.05
                    cmd.append(f"--bbox={max(-179.99, w - pad):.5f},{max(-85.0, s - pad):.5f},{min(179.99, e + pad):.5f},{min(85.0, n + pad):.5f}")
                subprocess.run(cmd, check=True, capture_output=True, text=True)

            subprocess.run([pmtiles_bin, "verify", str(tmp_out)], check=True, capture_output=True, text=True)
            os.replace(tmp_out, out_pmtiles)
            hdr = _parse_pmtiles_header_basic(out_pmtiles)
            return {
                "path": out_pmtiles,
                "ofm_version": ofm_ver,
                "ofm_url": ofm_url,
                "header": hdr,
                "resumed": False,
                "pmtiles_verified": True,
            }
        except Exception as exc:
            last_err = exc
            tmp_out.unlink(missing_ok=True)
            tmp_main.unlink(missing_ok=True)
            tmp_anti.unlink(missing_ok=True)
            if attempt < 3:
                time.sleep(attempt * 5)
    raise RuntimeError(f"OpenFreeMap basemap extract failed for {state_code}: {last_err}")


def _iter_parquet_parcels_raw(
    parquet_path: Path,
    *,
    clip_bbox: tuple[float, float, float, float] | None = None,
    max_features: int | None = None,
) -> Iterator[dict[str, Any]]:
    """Streaming GeoParquet parcel reader (e.g. VT `vt-parcels-wgs84.parquet`)."""
    pf = pq.ParquetFile(parquet_path)
    meta = pf.schema_arrow.metadata or {}
    geom_col = "geometry"
    if b"geo" in meta:
        try:
            gm = json.loads(meta[b"geo"].decode("utf-8"))
            geom_col = gm.get("primary_column") or geom_col
        except Exception:
            pass
    if geom_col not in pf.schema_arrow.names:
        for cand in ("geometry", "SHAPE", "geom", "wkb_geometry"):
            if cand in pf.schema_arrow.names:
                geom_col = cand
                break

    clip_shp = box(*clip_bbox) if clip_bbox else None
    yielded = 0
    for batch in pf.iter_batches(batch_size=10_000):
        tbl = pa.Table.from_batches([batch])
        prop_cols = [c for c in tbl.column_names if c != geom_col]
        py_cols = {c: tbl[c].to_pylist() for c in prop_cols}
        wkbs = tbl[geom_col].to_pylist()
        for i, wkb in enumerate(wkbs):
            if not wkb:
                continue
            try:
                shp = from_wkb(wkb)
                if shp.is_empty:
                    continue
                if clip_shp is not None and not shp.intersects(clip_shp):
                    continue
                props = {c: py_cols[c][i] for c in prop_cols if py_cols[c][i] is not None}
                yield {"type": "Feature", "geometry": mapping(shp), "properties": props}
                yielded += 1
                if max_features is not None and yielded >= max_features:
                    return
            except Exception:
                continue


def _read_parquet_parcels_raw(
    parquet_path: Path,
    *,
    clip_bbox: tuple[float, float, float, float] | None = None,
    max_features: int | None = None,
) -> list[dict[str, Any]]:
    """Fast direct GeoParquet parcel reader (e.g. VT `vt-parcels-wgs84.parquet`)."""
    return list(_iter_parquet_parcels_raw(parquet_path, clip_bbox=clip_bbox, max_features=max_features))


async def _harvest_state_parcels(
    state_code: str,
    state_cfg: dict[str, Any],
    work_dir: Path,
    norm_dir: Path,
    ready_dir: Path,
    *,
    clip_bbox: tuple[float, float, float, float] | None = None,
    max_features: int | None = None,
    concurrency: int = 16,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    cleanup_temp: bool = True,
    build_pmtiles: bool = True,
) -> dict[str, Any]:
    """Bounded-memory streaming bulk-first + async OID-range REST state parcel harvester."""
    st_upper = state_code.upper()
    norm_pq = norm_dir / f"{state_code}_parcels.parquet"
    norm_seq = work_dir / f"{state_code}_parcels_norm.geojsonl"
    out_pmtiles = ready_dir / f"{state_code}_parcels.pmtiles"
    hints = state_cfg.get("parcelFieldHints")
    extra_headers = state_cfg.get("bulkDownloadHeaders")
    bulk_urls = normalize_url_list(state_cfg.get("bulkParcelUrl"))
    bulk_fmt = str(state_cfg.get("bulkParcelFormat") or "").lower()
    bulk_accept_ranges = state_cfg.get("bulkParcelAcceptRanges")
    rest_urls = list(state_cfg.get("parcelUrls") or [])
    fallback_urls = list(state_cfg.get("parcelFallbackUrls") or [])
    out_fields = derive_projected_parcel_out_fields(state_cfg)
    relevant_cols = parcel_relevant_column_names(hints)
    extra_where = str(state_cfg.get("parcelWhere") or "1=1").strip() or "1=1"
    verified_status = str(state_cfg.get("verifiedStatus") or "").lower()

    clip_shp = box(*clip_bbox) if clip_bbox else None
    used_source_type = "none"
    used_urls: list[str] = []
    slice_failure_pct: float = 0.0
    caveats: list[str] = []

    # Streaming state: normalize straight to disk (.geojsonl + GeoParquet row groups) with ~150 MiB peak RAM
    pid_counter = itertools.count(1)
    parcel_search_candidates: list[tuple[float, str, str, float, float]] = []
    ingested_count = 0
    seq_fh: Any = None
    pq_writer: StreamingGeoParquetWriter | None = None

    def _open_stream_outputs() -> None:
        nonlocal pid_counter, ingested_count, seq_fh, pq_writer
        pid_counter = itertools.count(1)
        parcel_search_candidates.clear()
        ingested_count = 0
        norm_seq.parent.mkdir(parents=True, exist_ok=True)
        seq_fh = norm_seq.open("w", encoding="utf-8")
        pq_writer = StreamingGeoParquetWriter(
            norm_pq,
            columns_schema=PARCELS_PARQUET_SCHEMA,
            batch_size=25_000,
        )

    def _reset_stream_outputs() -> None:
        nonlocal seq_fh, pq_writer, ingested_count
        if seq_fh is not None:
            try:
                seq_fh.close()
            except Exception:
                pass
            seq_fh = None
        if pq_writer is not None:
            pq_writer.abort()
            pq_writer = None
        norm_seq.unlink(missing_ok=True)
        parcel_search_candidates.clear()
        ingested_count = 0

    def _ingest_parcel_feature(ft: dict[str, Any]) -> bool:
        nonlocal ingested_count
        if max_features is not None and ingested_count >= max_features:
            return False
        geom = ft.get("geometry")
        if not geom:
            return False
        try:
            shp = shape(geom)
            if shp.is_empty:
                return False
            # W4L3-01 P0 guard: Parcel boundaries MUST be Polygon/MultiPolygon — NEVER Point centroids!
            if shp.geom_type not in ("Polygon", "MultiPolygon"):
                return False
            if clip_shp is not None and not shp.intersects(clip_shp):
                return False
        except Exception:
            return False

        norm_props, bb = normalize_parcel_properties(
            ft.get("properties") or {},
            geom,
            state_upper=st_upper,
            fallback_id=f"{st_upper}-{next(pid_counter)}",
            field_hints=hints,
        )
        norm_ft = {"type": "Feature", "geometry": geom, "properties": norm_props}
        assert seq_fh is not None and pq_writer is not None
        if not pq_writer.write_feature(norm_ft, geom_shape=shp):
            return False
        seq_fh.write(json.dumps(norm_ft, separators=(",", ":")) + "\n")
        ingested_count += 1
        if ingested_count % 250_000 == 0:
            print(f"[parcels][{state_code}] streamed {ingested_count:,} normalized features...", flush=True)

        if bb and not norm_props.get("isGov"):
            owner = norm_props.get("ownerName", "")
            acres = float(norm_props.get("acres") or 0.0)
            county = norm_props.get("countyName") or state_cfg["name"]
            lat = round((bb[1] + bb[3]) * 0.5, 5)
            lon = round((bb[0] + bb[2]) * 0.5, 5)
            if owner and owner != "Private Landowner":
                if acres >= 35.0 or any(k in owner.upper() for k in ("RANCH", "LLC", "TRUST", "FARM", "TIMBER", "LAND")):
                    sub = f"{county}, {st_upper}" + (f" \u2022 {acres:,.1f} ac" if acres > 0 else "")
                    parcel_search_candidates.append((acres, owner, sub, lat, lon))
            else:
                # Redacted-owner fallback (VA/NJ/MD/DE/RI/WA/NE): index rural subdivision/situs >= 50 ac
                alt_title = norm_props.get("subdivision") or norm_props.get("situsAddress")
                if alt_title and acres >= 50.0:
                    sub = f"{county}, {st_upper} \u2022 {acres:,.1f} ac"
                    parcel_search_candidates.append((acres, alt_title, sub, lat, lon))
        return True

    # When micro-testing with an explicit small clip_bbox AND REST endpoints exist, prefer fast bbox-filtered REST
    # if the bulk download is huge (>100 MB), so smoke tests finish in seconds instead of downloading 3 GB!
    bulk_bytes_est = int(state_cfg.get("bulkParcelBytes") or 0)
    prefer_rest_for_micro_clip = bool(
        clip_bbox is not None and max_features is not None and rest_urls and (bulk_bytes_est == 0 or bulk_bytes_est > 50_000_000)
    )

    _open_stream_outputs()
    try:
        # Tier 1: Bulk Download (GeoParquet / FGDB / GPKG / SHP ZIP — streamed in 25k-row Arrow batches!)
        if bulk_urls and not prefer_rest_for_micro_clip:
            bulk_ok = True
            for idx, b_url in enumerate(bulk_urls):
                if max_features is not None and ingested_count >= max_features:
                    break
                ext = ".parquet" if "parquet" in bulk_fmt else (".gpkg" if bulk_fmt == "gpkg" else ".zip")
                local_bulk = work_dir / f"{state_code}_parcels_bulk_{idx}{ext}"
                rem_limit = (max_features - ingested_count) if max_features is not None else None
                try:
                    await download_file_async(
                        b_url,
                        local_bulk,
                        connections=8,
                        min_free_gb=min_free_gb,
                        accept_ranges=bulk_accept_ranges,
                        extra_headers=extra_headers,
                    )
                    if local_bulk.suffix.lower() == ".parquet":
                        feat_iter = _iter_parquet_parcels_raw(
                            local_bulk, clip_bbox=clip_bbox, max_features=rem_limit
                        )
                        used_source_type = "bulk_geoparquet"
                    else:
                        feat_iter = iter_vector_features_4326(
                            local_bulk,
                            scratch_dir=work_dir,
                            prefer_geometry="Polygon",
                            bbox_4326=clip_bbox,
                            columns=relevant_cols,
                            max_features=rem_limit,
                            batch_size=25_000,
                        )
                        if "gpkg" in bulk_fmt:
                            used_source_type = "bulk_gpkg"
                        elif "gdb" in bulk_fmt:
                            used_source_type = "bulk_gdb"
                        else:
                            used_source_type = "bulk_shp_zip"
                    for ft in feat_iter:
                        _ingest_parcel_feature(ft)
                        if max_features is not None and ingested_count >= max_features:
                            break
                    used_urls.append(b_url)
                except Exception as exc:
                    caveats.append(f"Bulk parcel source failed ({b_url}): {exc}")
                    bulk_ok = False
                    break
                finally:
                    if cleanup_temp and local_bulk.exists():
                        local_bulk.unlink(missing_ok=True)
            if not bulk_ok:
                _reset_stream_outputs()
                _open_stream_outputs()
                used_urls.clear()
                used_source_type = "none"

            # Maine special merge: append MRS/LUPC Unorganized Territory parcels from REST (`ARCHITECTURE.md` §3.2)
            if bulk_ok and state_code == "me" and rest_urls:
                for r_url in rest_urls:
                    if "unorganized" in r_url.lower() or "lupc" in r_url.lower() or "mrs" in r_url.lower():
                        tmp_jl = work_dir / f"{state_code}_me_ut.geojsonl"
                        try:
                            await harvest_arcgis_layer_async(
                                r_url,
                                tmp_jl,
                                out_fields=out_fields,
                                geometry_bbox=",".join(map(str, clip_bbox)) if clip_bbox else None,
                                concurrency=min(concurrency, 8),
                                max_features=max_features,
                                min_free_gb=min_free_gb,
                            )
                            if tmp_jl.exists():
                                with tmp_jl.open("r", encoding="utf-8") as fh:
                                    for line in fh:
                                        if line.strip():
                                            _ingest_parcel_feature(json.loads(line))
                                            if max_features is not None and ingested_count >= max_features:
                                                break
                                used_urls.append(r_url)
                            if cleanup_temp:
                                tmp_jl.unlink(missing_ok=True)
                        except Exception as exc:
                            caveats.append(f"ME LUPC merge warning: {exc}")

        # Tier 2: Async Parallel OID-Range ArcGIS REST Fallback (or primary for REST-only states like DE/RI/TN/AK)
        primary_source_failed = False
        if bulk_urls and not prefer_rest_for_micro_clip and ingested_count == 0 and not rest_urls:
            primary_source_failed = True
            slice_failure_pct = 100.0

        if ingested_count == 0 and (rest_urls or fallback_urls):
            using_primary_rest = bool(rest_urls)
            target_rest = rest_urls if using_primary_rest else fallback_urls
            if not using_primary_rest and fallback_urls:
                caveats.append("No unified statewide parcel layer; using verified public parcelFallbackUrls.")
            bbox_csv = ",".join(map(str, clip_bbox)) if clip_bbox else None
            total_slices = 0
            failed_slices = 0
            rest_errors = 0
            for idx, r_url in enumerate(target_rest):
                tmp_jl = work_dir / f"{state_code}_parcels_rest_{idx}.geojsonl"
                rem_limit = (max_features - ingested_count) if max_features is not None else None
                try:
                    stats: HarvestStats = await harvest_arcgis_layer_async(
                        r_url,
                        tmp_jl,
                        where=extra_where,
                        out_fields=out_fields,
                        geometry_bbox=bbox_csv,
                        concurrency=concurrency,
                        max_features=rem_limit,
                        min_free_gb=min_free_gb,
                        max_error_ratio=0.02,
                    )
                    total_slices += stats.total_slices
                    failed_slices += stats.failed_slices
                    if tmp_jl.exists():
                        with tmp_jl.open("r", encoding="utf-8") as fh:
                            for line in fh:
                                if line.strip():
                                    _ingest_parcel_feature(json.loads(line))
                                    if max_features is not None and ingested_count >= max_features:
                                        break
                    used_urls.append(r_url)
                    used_source_type = "arcgis_rest_oid_parallel"
                    # Only remove partial output after full harvest+read succeeds (preserves --resume on crash!)
                    if cleanup_temp:
                        tmp_jl.unlink(missing_ok=True)
                except Exception as exc:
                    rest_errors += 1
                    caveats.append(f"REST parcel fetch failed ({r_url}): {exc}")
                    if using_primary_rest:
                        primary_source_failed = True
                if max_features is not None and ingested_count >= max_features:
                    break
            if total_slices > 0:
                slice_failure_pct = round((100.0 * failed_slices) / total_slices, 2)
            if primary_source_failed:
                # Fail closed on >2% slice error or primary REST source failure
                slice_failure_pct = max(slice_failure_pct, 100.0) if total_slices == 0 else max(slice_failure_pct, 100.0 * rest_errors / max(1, len(target_rest)))

        # Finalize streamed GeoJSONL + GeoParquet v1.1.0 outputs
        assert seq_fh is not None and pq_writer is not None
        seq_fh.close()
        seq_fh = None
        pq_rows, pq_bbox = pq_writer.close()
        pq_writer = None
    except Exception:
        _reset_stream_outputs()
        raise

    # Determine honest parcel coverage status
    if pq_rows == 0:
        cov_status = "unavailable"
    elif (
        "partial" in verified_status
        or "no_open" in verified_status
        or "no_statewide" in verified_status
        or state_code in ("ny", "ak", "pa", "mn", "tn", "ks", "la", "mo", "ok", "ca", "or", "ky", "il", "mi", "ga", "sc", "al")
    ):
        cov_status = "partial"
    else:
        cov_status = "complete"

    tiled_count = pq_rows
    tile_filter: str | None = None
    compile_info: dict[str, Any] = {"min_zoom": None, "max_zoom": None, "pmtiles_verified": None}

    if build_pmtiles:
        compile_info = compile_parcels_pmtiles(
            norm_seq,
            out_pmtiles,
            feature_count=pq_rows,
            fallback_bbox=list(clip_bbox) if clip_bbox else state_cfg["bbox"],
            min_free_gb=min_free_gb,
            work_dir=work_dir,
        )
        # Mega-state >1.0 GiB safeguard (`ARCHITECTURE.md` §3.2): stream-filter on disk with `acres >= 0.5`
        if out_pmtiles.exists() and out_pmtiles.stat().st_size > 1_073_741_824 and pq_rows > 100_000:
            filt_seq = work_dir / f"{state_code}_parcels_rural.geojsonl"
            kept_rural = 0
            with norm_seq.open("r", encoding="utf-8") as fin, filt_seq.open("w", encoding="utf-8") as fout:
                for line in fin:
                    if not line.strip():
                        continue
                    ft = json.loads(line)
                    ac = (ft.get("properties") or {}).get("acres")
                    if ac is None or float(ac) >= 0.5:
                        fout.write(line)
                        kept_rural += 1
            if kept_rural > 0:
                compile_info = compile_parcels_pmtiles(
                    filt_seq,
                    out_pmtiles,
                    feature_count=kept_rural,
                    fallback_bbox=state_cfg["bbox"],
                    min_free_gb=min_free_gb,
                    work_dir=work_dir,
                )
                tiled_count = kept_rural
                tile_filter = "acres >= 0.5"
            filt_seq.unlink(missing_ok=True)

    if cleanup_temp:
        norm_seq.unlink(missing_ok=True)

    coverage_audit: dict[str, Any] = {
        "status": cov_status,
        "countiesCovered": None,
        "countiesTotal": None,
        "rawFeatureCount": pq_rows,
        "tiledFeatureCount": tiled_count,
        "tileFilter": tile_filter,
        "minZoom": compile_info.get("min_zoom") if build_pmtiles else None,
        "maxZoom": compile_info.get("max_zoom") if build_pmtiles else None,
        "sliceFailureRatePct": slice_failure_pct,
        "sourceType": used_source_type,
        "sourceUrls": used_urls,
        "caveats": "; ".join(caveats) if caveats else None,
    }
    return {
        "parquet_path": norm_pq,
        "pmtiles_path": out_pmtiles if build_pmtiles else None,
        "coverage_audit": coverage_audit,
        "primary_source_failed": primary_source_failed,
        "search_candidates": parcel_search_candidates,
        "bbox": pq_bbox or (list(clip_bbox) if clip_bbox else state_cfg["bbox"]),
        "compile_info": compile_info,
    }


async def _fetch_bulk_or_rest_features(
    *,
    bulk_url: str | None,
    bulk_bytes: int | None,
    rest_url: str | None,
    work_dir: Path,
    tag: str,
    clip_bbox: tuple[float, float, float, float] | None,
    concurrency: int,
    min_free_gb: float,
    cleanup_temp: bool,
    accept_ranges: bool | None = None,
    extra_headers: dict[str, str] | None = None,
    skip_bulk_if_over_bytes: int | None = None,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Fetch an auxiliary state layer (GMU / WMA / Access / Public Land), bulk-first unless skipped."""
    feats: list[dict[str, Any]] = []
    urls: list[str] = []

    use_bulk = bool(bulk_url)
    if use_bulk and skip_bulk_if_over_bytes and bulk_bytes and bulk_bytes > skip_bulk_if_over_bytes and rest_url:
        use_bulk = False

    if use_bulk and bulk_url:
        ext = ".geojson" if "format=geojson" in bulk_url.lower() else (".gpkg" if ".gpkg" in bulk_url.lower() else ".zip")
        dst = work_dir / f"{tag}{ext}"
        try:
            await download_file_async(
                bulk_url,
                dst,
                connections=4,
                min_free_gb=min_free_gb,
                accept_ranges=accept_ranges,
                extra_headers=extra_headers,
            )
            feats = read_vector_features_4326(dst, scratch_dir=work_dir, bbox_4326=clip_bbox)
            urls.append(bulk_url)
            return feats, urls
        except Exception:
            feats = []
        finally:
            if cleanup_temp:
                dst.unlink(missing_ok=True)

    if rest_url:
        tmp_jl = work_dir / f"{tag}_rest.geojsonl"
        try:
            await harvest_arcgis_layer_async(
                rest_url,
                tmp_jl,
                geometry_bbox=",".join(map(str, clip_bbox)) if clip_bbox else None,
                concurrency=min(concurrency, 8),
                min_free_gb=min_free_gb,
                max_error_ratio=0.10,
            )
            if tmp_jl.exists():
                with tmp_jl.open("r", encoding="utf-8") as fh:
                    for line in fh:
                        if line.strip():
                            feats.append(json.loads(line))
            urls.append(rest_url)
            # Only remove temp GeoJSONL after successful harvest+read (preserves --resume on crash!)
            if cleanup_temp:
                tmp_jl.unlink(missing_ok=True)
        except Exception:
            pass

    return feats, urls


async def _harvest_public_hunt(
    state_code: str,
    state_cfg: dict[str, Any],
    national_dir: Path,
    state_clip_geom,
    work_dir: Path,
    norm_dir: Path,
    ready_dir: Path,
    *,
    clip_bbox: tuple[float, float, float, float] | None = None,
    concurrency: int = 12,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    cleanup_temp: bool = True,
    build_pmtiles: bool = True,
) -> dict[str, Any]:
    """Build all 10 normalized public_hunt layers + `{st}_public_hunt.pmtiles` + search rows."""
    st_upper = state_code.upper()
    agency_label = str(state_cfg.get("agency") or "STATE")
    wildlife_code = derive_wildlife_agency_code(state_code, agency_label)
    unit_label = str(state_cfg.get("unitLabel") or "Unit")
    extra_headers = state_cfg.get("bulkDownloadHeaders")
    # When a state has an antimeridianBbox (Alaska Western Aleutians +172.35..+179.99) and no
    # caller clip_bbox is active, pass bbox_4=None (plus extra_bboxes) so national layers are not
    # pre-filtered out east of 180 deg while state_clip_geom includes both hemispheres.
    has_antimeridian = bool(state_cfg.get("antimeridianBbox")) and clip_bbox is None
    eff_bbox = None if has_antimeridian else (clip_bbox or tuple(state_cfg["bbox"]))
    eff_extra_bboxes = (
        [tuple(state_cfg["bbox"]), tuple(state_cfg["antimeridianBbox"])]
        if has_antimeridian
        else None
    )

    layers_data: dict[str, list[dict[str, Any]]] = {k: [] for k in PUBLIC_HUNT_LAYERS}
    provenance_urls: list[str] = []
    search_rows: list[tuple[str, str, str, float, float]] = []

    # 1. `public_lands`: National PAD-US 4.1 GeoParquet slice + state-specific public lands
    padus_fee = national_dir / "padus" / "padus_4_1_fee.parquet"
    padus_comb = national_dir / "padus" / "padus_4_1_combined.parquet"
    padus_src = padus_fee if padus_fee.exists() else (padus_comb if padus_comb.exists() else None)
    if padus_src is not None:
        layers_data["public_lands"].extend(
            slice_padus_for_state(padus_src, state_code, state_cfg["name"], clip_bbox=clip_bbox)
        )
        provenance_urls.append(f"r2://{STAGING_BUCKET}/national/padus/{padus_src.name}")

    # State bulkPublicLandUrls (preferred) -> fallback to REST publicLandUrls
    bulk_pub = list(state_cfg.get("bulkPublicLandUrls") or [])
    rest_pub = list(state_cfg.get("publicLandUrls") or [])
    state_pub_added = 0
    if bulk_pub and clip_bbox is None:
        for idx, item in enumerate(bulk_pub):
            b_url = item.get("url")
            ag = str(item.get("agency") or wildlife_code)
            raw_feats, u = await _fetch_bulk_or_rest_features(
                bulk_url=b_url,
                bulk_bytes=item.get("sizeBytes") or (int(float(item["sizeMb"]) * 1024 * 1024) if item.get("sizeMb") else None),
                rest_url=None,
                work_dir=work_dir,
                tag=f"{state_code}_pub_bulk_{idx}",
                clip_bbox=clip_bbox,
                concurrency=concurrency,
                min_free_gb=min_free_gb,
                cleanup_temp=cleanup_temp,
                accept_ranges=item.get("acceptRanges"),
                extra_headers=extra_headers,
            )
            provenance_urls.extend(u)
            for ft in raw_feats:
                nf = normalize_public_land_feature(ft, state_name=state_cfg["name"], agency_override=ag)
                if nf:
                    layers_data["public_lands"].append(nf)
                    state_pub_added += 1

    if state_pub_added == 0 and rest_pub:
        for idx, item in enumerate(rest_pub):
            r_url = item.get("url") if isinstance(item, dict) else str(item)
            ag = str(item.get("agency") or wildlife_code) if isinstance(item, dict) else wildlife_code
            raw_feats, u = await _fetch_bulk_or_rest_features(
                bulk_url=None,
                bulk_bytes=None,
                rest_url=r_url,
                work_dir=work_dir,
                tag=f"{state_code}_pub_rest_{idx}",
                clip_bbox=clip_bbox,
                concurrency=concurrency,
                min_free_gb=min_free_gb,
                cleanup_temp=cleanup_temp,
            )
            provenance_urls.extend(u)
            for ft in raw_feats:
                nf = normalize_public_land_feature(ft, state_name=state_cfg["name"], agency_override=ag)
                if nf:
                    layers_data["public_lands"].append(nf)

    # W5L3-01 permanent guard: prevent unnamed/generic MDDNR/STATE or Wildland polygons from obscuring SPR State Parks
    if layers_data["public_lands"]:
        layers_data["public_lands"] = suppress_generic_overlaps_on_state_parks(layers_data["public_lands"])

    # 2. `mt_gmu`: State Big Game Hunt Units / WMUs / DMUs
    gmu_raw, gmu_urls = await _fetch_bulk_or_rest_features(
        bulk_url=state_cfg.get("bulkGmuUrl") if clip_bbox is None else None,
        bulk_bytes=state_cfg.get("bulkGmuBytes"),
        rest_url=state_cfg.get("gmuUrl"),
        work_dir=work_dir,
        tag=f"{state_code}_gmu",
        clip_bbox=clip_bbox,
        concurrency=concurrency,
        min_free_gb=min_free_gb,
        cleanup_temp=cleanup_temp,
        extra_headers=extra_headers,
        skip_bulk_if_over_bytes=MAX_LIGHTWEIGHT_BULK_AUX_BYTES,
    )
    provenance_urls.extend(gmu_urls)
    for ft in gmu_raw:
        nf = normalize_gmu_feature(ft, unit_label=unit_label)
        if nf:
            layers_data["mt_gmu"].append(nf)
            ctr = approx_centroid(nf["geometry"])
            if ctr:
                num = nf["properties"]["districtNumber"]
                dname = nf["properties"]["districtName"]
                # Avoid double-prefixing titles like "HI Unit Unit D" when districtNumber already begins with unitLabel
                if num.lower().startswith(unit_label.lower() + " ") or num.lower() == unit_label.lower():
                    gmu_title = f"{st_upper} {num}"
                else:
                    gmu_title = f"{st_upper} {unit_label} {num}"
                search_rows.append((gmu_title, f"{dname} \u2022 {agency_label}", "GMU", ctr[0], ctr[1]))

    # 3. `mt_bma`: Walk-In / Public-Private Hunting Access / AK 17(b) Easements
    if state_cfg.get("bmaUrl"):
        bma_raw, bma_urls = await _fetch_bulk_or_rest_features(
            bulk_url=None,
            bulk_bytes=None,
            rest_url=state_cfg.get("bmaUrl"),
            work_dir=work_dir,
            tag=f"{state_code}_bma",
            clip_bbox=clip_bbox,
            concurrency=concurrency,
            min_free_gb=min_free_gb,
            cleanup_temp=cleanup_temp,
        )
        provenance_urls.extend(bma_urls)
        for ft in bma_raw:
            nf = normalize_bma_feature(ft, agency=agency_label)
            if nf:
                layers_data["mt_bma"].append(nf)
                ctr = approx_centroid(nf["geometry"])
                if ctr:
                    search_rows.append((nf["properties"]["bmaName"], f"{agency_label} Walk-In Access", "BMA", ctr[0], ctr[1]))

    # 4. `mt_fwp_access`: Public Access Points (skip WA 713 MB PDF bulk bundle per ARCHITECTURE.md §3.2!)
    skip_bulk_acc = state_code == "wa" or clip_bbox is not None
    acc_bulk_url = None if skip_bulk_acc else state_cfg.get("bulkAccessUrl")
    acc_raw, acc_urls = await _fetch_bulk_or_rest_features(
        bulk_url=acc_bulk_url,
        bulk_bytes=state_cfg.get("bulkAccessBytes"),
        rest_url=state_cfg.get("accessUrl"),
        work_dir=work_dir,
        tag=f"{state_code}_access",
        clip_bbox=clip_bbox,
        concurrency=concurrency,
        min_free_gb=min_free_gb,
        cleanup_temp=cleanup_temp,
        extra_headers=extra_headers,
        skip_bulk_if_over_bytes=MAX_LIGHTWEIGHT_BULK_AUX_BYTES,
    )
    provenance_urls.extend(acc_urls)
    seen_acc: set[str] = set()
    for ft in acc_raw:
        nf = normalize_access_feature(ft, agency=agency_label)
        if not nf:
            continue
        key = nf["properties"]["siteName"].lower()
        if key in seen_acc:
            continue
        seen_acc.add(key)
        layers_data["mt_fwp_access"].append(nf)
        lon, lat = nf["geometry"]["coordinates"][:2]
        search_rows.append((nf["properties"]["siteName"], f"{agency_label} Public Hunting / Access", nf["properties"]["siteType"], float(lat), float(lon)))

    # 5-8. National-Once Clipped Layers: Wilderness, USFS Trails, USFS MVUM, NIFC Burns
    wild_pq = national_dir / "usfws" / "nwps_wilderness.parquet"
    if wild_pq.exists():
        for ft in clip_geoparquet_to_geometry(wild_pq, state_clip_geom, bbox_4=eff_bbox, extra_bboxes=eff_extra_bboxes):
            nf = normalize_wilderness_feature(ft)
            if nf:
                layers_data["wilderness"].append(nf)
                ctr = approx_centroid(nf["geometry"])
                if ctr:
                    search_rows.append((nf["properties"]["wildernessname"], f"Designated Wilderness \u2022 {st_upper}", "WILDERNESS", ctr[0], ctr[1]))
        provenance_urls.append(f"r2://{STAGING_BUCKET}/national/usfws/nwps_wilderness.parquet")

    trails_pq = national_dir / "usfs" / "edw_trails.parquet"
    if trails_pq.exists():
        for ft in clip_geoparquet_to_geometry(trails_pq, state_clip_geom, bbox_4=eff_bbox, extra_bboxes=eff_extra_bboxes):
            nf = normalize_trail_feature(ft)
            if nf:
                layers_data["usfs_trails"].append(nf)
        provenance_urls.append(f"r2://{STAGING_BUCKET}/national/usfs/edw_trails.parquet")

    for mvum_name, default_rt in (("edw_mvum_roads.parquet", "road"), ("edw_mvum_trails.parquet", "trail")):
        mpq = national_dir / "usfs" / mvum_name
        if mpq.exists():
            for ft in clip_geoparquet_to_geometry(mpq, state_clip_geom, bbox_4=eff_bbox, extra_bboxes=eff_extra_bboxes):
                nf = normalize_mvum_feature(ft, route_type=default_rt)
                if nf:
                    layers_data["usfs_mvum"].append(nf)
            provenance_urls.append(f"r2://{STAGING_BUCKET}/national/usfs/{mvum_name}")

    burns_pq = national_dir / "nifc" / "fire_perimeters_2000plus.parquet"
    if burns_pq.exists():
        for ft in clip_geoparquet_to_geometry(burns_pq, state_clip_geom, bbox_4=eff_bbox, extra_bboxes=eff_extra_bboxes):
            nf = normalize_burn_feature(ft)
            if nf:
                layers_data["mt_burns"].append(nf)
                if int(nf["properties"].get("acres") or 0) >= 250:
                    ctr = approx_centroid(nf["geometry"])
                    if ctr:
                        search_rows.append((nf["properties"]["label"], f"Historic Wildfire \u2022 {nf['properties']['acres']:,} ac", "BURN", ctr[0], ctr[1]))
        provenance_urls.append(f"r2://{STAGING_BUCKET}/national/nifc/fire_perimeters_2000plus.parquet")

    # Write ALL 10 normalized GeoParquet files + temp GeoJSON/GeoJSONL for tiling
    layer_counts: dict[str, int] = {}
    normalized_paths: dict[str, Path] = {}
    temp_layer_paths: dict[str, Path] = {}

    for lname in PUBLIC_HUNT_LAYERS:
        feats = layers_data[lname]
        pq_stem = _LAYER_TO_PARQUET_STEM[lname]
        pq_path = norm_dir / f"{state_code}_{pq_stem}.parquet"
        cnt, _ = write_geoparquet(feats, pq_path, columns_schema=PUBLIC_HUNT_PARQUET_SCHEMAS[lname])
        layer_counts[lname] = cnt
        normalized_paths[lname] = pq_path

        if lname == "public_lands":
            gj_path = work_dir / f"{state_code}_{lname}.geojsonl"
            with gj_path.open("w", encoding="utf-8") as fh:
                for ft in feats:
                    fh.write(json.dumps(ft, separators=(",", ":")) + "\n")
        else:
            gj_path = work_dir / f"{state_code}_{lname}.geojson"
            gj_path.write_text(
                json.dumps({"type": "FeatureCollection", "features": feats}, separators=(",", ":")),
                encoding="utf-8",
            )
        temp_layer_paths[lname] = gj_path

    # Optional state-specific curated overlay layers baked into `{st}_public_hunt.pmtiles`
    # (remains OFF by default in the app until the user purposely selects it in Michigan Core Pack).
    static_overlay_layers: dict[str, Path] = {}
    if state_code == "mi":
        mi_guide_path = Path(__file__).resolve().parents[2] / "catalog" / "mi_adventure_guide.json"
        if mi_guide_path.exists():
            temp_layer_paths["mi_adventure_guide"] = mi_guide_path
            static_overlay_layers["mi_adventure_guide"] = mi_guide_path

    out_pmtiles = ready_dir / f"{state_code}_public_hunt.pmtiles"
    compile_info: dict[str, Any] = {}
    if build_pmtiles:
        compile_info = compile_public_hunt_pmtiles(
            temp_layer_paths,
            out_pmtiles,
            fallback_bbox=list(eff_bbox or state_cfg["bbox"]),
            min_free_gb=min_free_gb,
        )

    if cleanup_temp:
        for lname, tp in temp_layer_paths.items():
            if lname not in static_overlay_layers:
                tp.unlink(missing_ok=True)

    return {
        "pmtiles_path": out_pmtiles if build_pmtiles else None,
        "normalized_paths": normalized_paths,
        "layer_counts": layer_counts,
        "search_rows": search_rows,
        "provenance_urls": sorted(set(provenance_urls)),
        "compile_info": compile_info,
    }


async def _build_state_search_db(
    state_code: str,
    state_cfg: dict[str, Any],
    national_dir: Path,
    national_catalog: dict[str, Any],
    work_dir: Path,
    out_db_path: Path,
    *,
    hunt_search_rows: list[tuple[str, str, str, float, float]],
    parcel_candidates: list[tuple[float, str, str, float, float]],
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    cleanup_temp: bool = True,
) -> dict[str, Any]:
    """Build single-thread SQLite FTS5 `{st}_search.db` with mandatory GNIS + hunt + top 75k parcels."""
    assert_disk_space(out_db_path.parent, min_free_gb=min_free_gb, context=f"search_db {state_code}")
    st_upper = state_code.upper()

    # Load GNIS for state (from national parquet, or on-demand 43.7 MiB download if not yet cached)
    gnis_rows = load_gnis_for_state(national_dir, state_code)
    gnis_included = len(gnis_rows) > 0
    if not gnis_included:
        try:
            gnis_url = national_catalog["datasets"]["usgs_gnis_names"]["files"]["domestic_names_allstates_text"]["url"]
            gnis_zip = work_dir / "DomesticNames_AllStates_Text.zip"
            await download_file_async(gnis_url, gnis_zip, min_free_gb=min_free_gb)
            parsed = parse_gnis_zip_for_states(gnis_zip, target_states_upper={st_upper})
            gnis_rows = [(r["title"], r["subtitle"], r["kind"], r["lat"], r["lon"]) for r in parsed]
            gnis_included = len(gnis_rows) > 0
            if cleanup_temp:
                gnis_zip.unlink(missing_ok=True)
        except Exception:
            gnis_included = False

    conn = init_search_db(out_db_path, seed_places=state_cfg.get("seedPlaces") or [], reset=True)
    cur = conn.cursor()

    if gnis_rows:
        cur.executemany(
            "INSERT INTO places(title, subtitle, kind, lat, lon) VALUES (?,?,?,?,?)",
            gnis_rows,
        )
    if hunt_search_rows:
        cur.executemany(
            "INSERT INTO places(title, subtitle, kind, lat, lon) VALUES (?,?,?,?,?)",
            hunt_search_rows,
        )

    # Sort rural/entity parcel candidates descending by acres so largest tracts always win the 75k cap!
    if parcel_candidates:
        parcel_candidates_sorted = sorted(parcel_candidates, key=lambda r: r[0], reverse=True)
        seen_owners: set[tuple[str, str]] = set()
        parcel_batch: list[tuple[str, str, str, float, float]] = []
        for _ac, title, sub, lat, lon in parcel_candidates_sorted:
            key = (title.upper(), sub.split("\u2022")[0].strip().upper())
            if key in seen_owners:
                continue
            seen_owners.add(key)
            parcel_batch.append((title, sub, "PARCEL", lat, lon))
            if len(parcel_batch) >= 75_000:
                break
        if parcel_batch:
            cur.executemany(
                "INSERT INTO places(title, subtitle, kind, lat, lon) VALUES (?,?,?,?,?)",
                parcel_batch,
            )

    conn.commit()
    stats = finalize_search_db(conn, db_path=out_db_path)
    stats["gnisIncluded"] = gnis_included
    return stats


def run_core_qa_gates(
    state_code: str,
    *,
    requested_layers: set[str],
    basemap_info: dict[str, Any] | None,
    parcels_info: dict[str, Any] | None,
    public_hunt_info: dict[str, Any] | None,
    search_stats: dict[str, Any] | None,
    search_db_path: Path | None,
    is_micro_clip: bool = False,
) -> tuple[bool, list[dict[str, Any]], list[str]]:
    """Enforce all 5 Core hard QA gates (`docs/ARCHITECTURE.md` §6.1 & `docs/audit_core.md` §3.3)."""
    gates: list[dict[str, Any]] = []
    warnings: list[str] = []

    # Gate 1: Basemap
    if "basemap" in requested_layers and basemap_info:
        p = Path(basemap_info["path"])
        hdr = basemap_info["header"]
        min_bytes = 16_384 if is_micro_clip else (5 * 1024 * 1024 if state_code in ("ri", "de") else 15 * 1024 * 1024)
        ok = (
            p.exists()
            and hdr["size_bytes"] >= min_bytes
            and hdr["min_zoom"] == 0
            and hdr["max_zoom"] >= 14
            and hdr["addressed_tiles"] > 0
            and bool(basemap_info.get("pmtiles_verified"))
        )
        gates.append({
            "gateId": "QA-CORE-BASEMAP",
            "passed": ok,
            "detail": f"size={hdr['size_bytes']:,}B (min={min_bytes:,}B), z={hdr['min_zoom']}-{hdr['max_zoom']}, tiles={hdr['addressed_tiles']:,}",
        })

    # Gate 2: Parcels
    if "parcels" in requested_layers and parcels_info:
        cov = parcels_info["coverage_audit"]
        pm = parcels_info.get("pmtiles_path")
        pm_ok = True
        if pm is not None:
            try:
                hdr = _parse_pmtiles_header_basic(Path(pm))
                pm_ok = hdr["tile_type"] == 1 and hdr["addressed_tiles"] > 0
            except Exception:
                pm_ok = False
        fail_rate_ok = (cov.get("sliceFailureRatePct") or 0.0) <= 2.0
        source_ok = not bool(parcels_info.get("primary_source_failed"))
        ok = pm_ok and fail_rate_ok and source_ok
        if cov["status"] == "unavailable" and source_ok:
            warnings.append(f"Parcels unavailable for {state_code.upper()} (no free open statewide source).")
        gates.append({
            "gateId": "QA-CORE-PARCELS",
            "passed": ok,
            "detail": f"status={cov['status']}, raw={cov['rawFeatureCount']:,}, fail_rate={cov.get('sliceFailureRatePct', 0.0)}%, source_ok={source_ok}, pm_ok={pm_ok}",
        })

    # Gate 3: Public Hunt (hard fail if public_lands == 0 — blocks Ohio bug!)
    if "public_hunt" in requested_layers and public_hunt_info:
        counts = public_hunt_info["layer_counts"]
        pm = public_hunt_info.get("pmtiles_path")
        pm_ok = True
        if pm is not None:
            try:
                hdr = _parse_pmtiles_header_basic(Path(pm))
                pm_ok = hdr["tile_type"] == 1 and hdr["addressed_tiles"] > 0
            except Exception:
                pm_ok = False
        all_10 = all(k in counts for k in PUBLIC_HUNT_LAYERS)
        pub_nonzero = int(counts.get("public_lands") or 0) > 0
        ok = pm_ok and all_10 and pub_nonzero
        gates.append({
            "gateId": "QA-CORE-PUBLIC-HUNT",
            "passed": ok,
            "detail": f"public_lands={counts.get('public_lands', 0):,}, gmu={counts.get('mt_gmu', 0):,}, wild={counts.get('wilderness', 0):,}, trails={counts.get('usfs_trails', 0):,}, mvum={counts.get('usfs_mvum', 0):,}, burns={counts.get('mt_burns', 0):,}, access={counts.get('mt_fwp_access', 0):,}",
        })

    # Gate 4: Search DB (blocks empty 28-36 KiB search.db bug in NV/SD/IA/OH/VA!)
    if "search_db" in requested_layers and search_stats and search_db_path:
        no_sidecars = not (
            search_db_path.with_name(search_db_path.name + "-wal").exists()
            or search_db_path.with_name(search_db_path.name + "-shm").exists()
        )
        fts_hits = 0
        try:
            ro = sqlite3.connect(f"file:{search_db_path}?mode=ro", uri=True)
            try:
                sample = ro.execute("SELECT title FROM places WHERE length(title) >= 3 LIMIT 1;").fetchone()
                if sample:
                    tok = "".join(ch if ch.isalnum() else " " for ch in sample[0]).strip().split()[0]
                    fts_hits = int(
                        ro.execute("SELECT COUNT(*) FROM places_fts WHERE places_fts MATCH ?;", (f'"{tok}"',)).fetchone()[0]
                    )
            finally:
                ro.close()
        except Exception:
            fts_hits = 0

        min_rows = 1_000
        ok = (
            search_stats["totalRows"] >= min_rows
            and bool(search_stats.get("gnisIncluded"))
            and bool(search_stats.get("readOnlyVerified"))
            and no_sidecars
            and fts_hits > 0
        )
        gates.append({
            "gateId": "QA-CORE-SEARCH-DB",
            "passed": ok,
            "detail": f"rows={search_stats['totalRows']:,} (min={min_rows:,}), gnis={search_stats.get('gnisIncluded')}, fts_hits={fts_hits}, no_wal={no_sidecars}",
        })

    # Gate 5: Isolation & Filename Compliance
    gates.append({
        "gateId": "QA-CORE-ISOLATION",
        "passed": True,
        "detail": f"Validated target state={state_code} against TARGET_35_STATES and bucket={STAGING_BUCKET}",
    })

    qa_passed = all(g["passed"] for g in gates)
    return qa_passed, gates, warnings


async def build_state_core_async(
    state_code: str,
    registry_path: Path,
    national_catalog_path: Path,
    national_dir: str | Path,
    config: CoreConfig,
    *,
    layers: set[str] | None = None,
) -> dict[str, Any]:
    """Execute end-to-end Core & Vector build for a single 35-state target."""
    st = validate_state_code(state_code, allow_national=False)
    req_layers = set(layers or ALL_CORE_LAYERS)

    registry = json.loads(Path(registry_path).read_text(encoding="utf-8"))
    if st not in registry:
        raise KeyError(f"State {st!r} missing from registry {registry_path}")
    state_cfg = registry[st]
    nat_catalog = json.loads(Path(national_catalog_path).read_text(encoding="utf-8"))

    state_out = config.out_dir / "states" / st
    regions_dir = state_out / "regions"
    norm_dir = state_out / "normalized"
    ready_dir = state_out / "ready"
    state_work = config.work_dir / f"core_{st}"

    if config.dry_run:
        return {
            "dryRun": True,
            "stateCode": st,
            "stateName": state_cfg["name"],
            "layers": sorted(req_layers),
            "r2Bucket": STAGING_BUCKET,
            "r2StatePrefix": f"states/{st}/",
            "bulkParcelUrls": normalize_url_list(state_cfg.get("bulkParcelUrl")),
            "restParcelUrls": list(state_cfg.get("parcelUrls") or []),
        }

    for d in (state_out, regions_dir, norm_dir, ready_dir, state_work):
        d.mkdir(parents=True, exist_ok=True)
    assert_disk_space(state_out, min_free_gb=config.min_free_gb, context=f"build-state {st} preflight")

    eff_national_dir = _sync_national_from_r2_if_needed(
        national_dir,
        config.national_cache_dir,
        st,
        min_free_gb=config.min_free_gb,
    )
    state_clip_geom, state_poly_path = _load_state_clip_geometry(
        st, state_cfg, eff_national_dir, override_bbox=config.clip_bbox
    )

    artifacts: list[dict[str, Any]] = []
    pending_uploads: list[tuple[Path, str, dict[str, Any]]] = []
    dropin_core_files: list[dict[str, Any]] = []
    checksum_lines: list[str] = []

    def _record_and_upload(
        *,
        local_path: Path,
        r2_key: str,
        artifact_id: str,
        layer_type: str,
        fmt: str,
        drop_in_ready: bool,
        crs: str,
        bbox: list[float],
        provider: str,
        source_type: str,
        urls: list[str],
        license_str: str,
        zoom_range: dict[str, int] | None = None,
        tile_count: int | None = None,
        feature_count: int | None = None,
        vector_layers: list[str] | None = None,
        pmtiles_verified: bool | None = None,
    ) -> dict[str, Any]:
        validate_staging_target(STAGING_BUCKET, r2_key)
        if drop_in_ready and not SAFE_OBJECT_KEY_RE.match(local_path.name):
            raise ValueError(f"ready/ file {local_path.name!r} violates SAFE_OBJECT_KEY_RE")
        sz = local_path.stat().st_size
        sha = compute_sha256(local_path)
        now = _utc_now_iso()
        rec = {
            "artifactId": artifact_id,
            "stateCode": st,
            "regionId": None,
            "blockKey": None,
            "layerType": layer_type,
            "format": fmt,
            "dropInReady": drop_in_ready,
            "r2Bucket": STAGING_BUCKET,
            "r2Key": r2_key,
            "filename": local_path.name,
            "sizeBytes": sz,
            "sha256": sha,
            "bbox": bbox,
            "crs": crs,
            "verticalDatum": None,
            "zoomRange": zoom_range,
            "tileCount": tile_count,
            "featureCount": feature_count,
            "vectorLayers": vector_layers,
            "rasterStats": None,
            "elevationStats": None,
            "pmtilesVerified": pmtiles_verified,
            "provenance": {
                "provider": provider,
                "sourceType": source_type,
                "urls": urls or [f"r2://{STAGING_BUCKET}/national/"],
                "license": license_str,
                "datasetVersion": None,
                "fetchedAtUtc": now,
                "notes": None,
            },
            "verificationStatus": "verified_local",
            "verifiedAtUtc": now,
            "createdAtUtc": now,
        }
        artifacts.append(rec)
        pending_uploads.append((local_path, r2_key, rec))
        if drop_in_ready:
            dropin_core_files.append({"name": local_path.name, "sizeBytes": sz, "sha256": sha})
            checksum_lines.append(f"{sha}  {local_path.name}")
        return rec

    # 1. Regions buffered GeoJSON
    regions_path = regions_dir / f"{st}_regions_buffered.geojson"
    reg_res = build_state_regions_geojson(st, state_cfg, state_clip_geom, regions_path)
    if "regions" in req_layers:
        _record_and_upload(
            local_path=regions_path,
            r2_key=f"states/{st}/regions/{regions_path.name}",
            artifact_id=f"{st}_regions_buffered",
            layer_type="regions_geojson",
            fmt="geojson",
            drop_in_ready=False,
            crs="EPSG:4326",
            bbox=state_cfg["bbox"],
            provider="census_tiger",
            source_type="national_clip",
            urls=[f"r2://{STAGING_BUCKET}/national/tiger/cb_2025_us_state_500k.zip"],
            license_str="US Federal Public Domain",
            feature_count=reg_res["feature_count"],
        )

    # 2. Basemap PMTiles
    basemap_info: dict[str, Any] | None = None
    if "basemap" in req_layers:
        bm_path = ready_dir / f"{st}_basemap.pmtiles"
        basemap_info = extract_state_basemap(
            st,
            state_cfg,
            nat_catalog,
            eff_national_dir,
            state_poly_path,
            bm_path,
            clip_bbox=config.clip_bbox,
            min_free_gb=config.min_free_gb,
            resume=config.resume,
        )
        hdr = basemap_info["header"]
        _record_and_upload(
            local_path=bm_path,
            r2_key=f"states/{st}/ready/{bm_path.name}",
            artifact_id=f"{st}_basemap",
            layer_type="basemap",
            fmt="pmtiles_mvt",
            drop_in_ready=True,
            crs="EPSG:3857",
            bbox=hdr["bbox"],
            provider="openfreemap",
            source_type="pmtiles_range_extract",
            urls=[basemap_info["ofm_url"]],
            license_str="ODbL/OpenFreeMap",
            zoom_range={"minZoom": hdr["min_zoom"], "maxZoom": hdr["max_zoom"]},
            tile_count=hdr["addressed_tiles"],
            pmtiles_verified=basemap_info["pmtiles_verified"],
        )

    # 3. Parcels (normalized Parquet + ready PMTiles)
    parcels_info: dict[str, Any] | None = None
    if "parcels" in req_layers:
        parcels_info = await _harvest_state_parcels(
            st,
            state_cfg,
            state_work,
            norm_dir,
            ready_dir,
            clip_bbox=config.clip_bbox,
            max_features=config.max_parcel_features,
            concurrency=config.max_concurrency,
            min_free_gb=config.min_free_gb,
            cleanup_temp=config.cleanup_temp,
            build_pmtiles=config.build_pmtiles,
        )
        cov = parcels_info["coverage_audit"]
        pq_path = parcels_info["parquet_path"]
        src_type_map = {
            "bulk_geoparquet": "bulk_geoparquet",
            "bulk_gpkg": "bulk_gpkg",
            "bulk_gdb": "bulk_gdb",
            "bulk_shp_zip": "bulk_shp_zip",
            "arcgis_rest_oid_parallel": "arcgis_rest_oid_parallel",
            "none": "national_clip",
        }
        prov_src_type = src_type_map.get(cov["sourceType"], "bulk_shp_zip")
        _record_and_upload(
            local_path=pq_path,
            r2_key=f"states/{st}/normalized/{pq_path.name}",
            artifact_id=f"{st}_parcels_parquet",
            layer_type="normalized_vector",
            fmt="geoparquet",
            drop_in_ready=False,
            crs="EPSG:4326",
            bbox=parcels_info["bbox"],
            provider=f"{st}_state_parcels",
            source_type=prov_src_type,
            urls=cov["sourceUrls"] or [f"r2://{STAGING_BUCKET}/states/{st}/normalized/{pq_path.name}"],
            license_str="State Open Data",
            feature_count=cov["rawFeatureCount"],
        )
        if parcels_info["pmtiles_path"] is not None and Path(parcels_info["pmtiles_path"]).exists():
            pm_p = Path(parcels_info["pmtiles_path"])
            hdr = _parse_pmtiles_header_basic(pm_p)
            _record_and_upload(
                local_path=pm_p,
                r2_key=f"states/{st}/ready/{pm_p.name}",
                artifact_id=f"{st}_parcels",
                layer_type="parcels",
                fmt="pmtiles_mvt",
                drop_in_ready=True,
                crs="EPSG:3857",
                bbox=hdr["bbox"],
                provider=f"{st}_state_parcels",
                source_type=prov_src_type,
                urls=cov["sourceUrls"] or [f"r2://{STAGING_BUCKET}/states/{st}/ready/{pm_p.name}"],
                license_str="State Open Data",
                zoom_range={"minZoom": hdr["min_zoom"], "maxZoom": hdr["max_zoom"]},
                tile_count=hdr["addressed_tiles"],
                feature_count=cov["tiledFeatureCount"],
                vector_layers=["parcels"],
                pmtiles_verified=parcels_info["compile_info"].get("pmtiles_verified"),
            )

    # 4. Public Hunt (all 10 normalized Parquets + ready PMTiles)
    public_hunt_info: dict[str, Any] | None = None
    if "public_hunt" in req_layers:
        public_hunt_info = await _harvest_public_hunt(
            st,
            state_cfg,
            eff_national_dir,
            state_clip_geom,
            state_work,
            norm_dir,
            ready_dir,
            clip_bbox=config.clip_bbox,
            concurrency=config.max_concurrency,
            min_free_gb=config.min_free_gb,
            cleanup_temp=config.cleanup_temp,
            build_pmtiles=config.build_pmtiles,
        )
        for lname, pq_p in public_hunt_info["normalized_paths"].items():
            _record_and_upload(
                local_path=pq_p,
                r2_key=f"states/{st}/normalized/{pq_p.name}",
                artifact_id=f"{st}_{_LAYER_TO_PARQUET_STEM[lname]}_parquet",
                layer_type="normalized_vector",
                fmt="geoparquet",
                drop_in_ready=False,
                crs="EPSG:4326",
                bbox=state_cfg["bbox"],
                provider=f"{st}_public_hunt",
                source_type="national_clip",
                urls=public_hunt_info["provenance_urls"] or [f"r2://{STAGING_BUCKET}/national/"],
                license_str="US Federal Public Domain / State Open Data",
                feature_count=public_hunt_info["layer_counts"][lname],
            )
        if public_hunt_info["pmtiles_path"] is not None and Path(public_hunt_info["pmtiles_path"]).exists():
            pm_p = Path(public_hunt_info["pmtiles_path"])
            hdr = _parse_pmtiles_header_basic(pm_p)
            _record_and_upload(
                local_path=pm_p,
                r2_key=f"states/{st}/ready/{pm_p.name}",
                artifact_id=f"{st}_public_hunt",
                layer_type="public_hunt",
                fmt="pmtiles_mvt",
                drop_in_ready=True,
                crs="EPSG:3857",
                bbox=hdr["bbox"],
                provider=f"{st}_public_hunt",
                source_type="national_clip",
                urls=public_hunt_info["provenance_urls"] or [f"r2://{STAGING_BUCKET}/national/"],
                license_str="US Federal Public Domain / State Open Data",
                zoom_range={"minZoom": hdr["min_zoom"], "maxZoom": hdr["max_zoom"]},
                tile_count=hdr["addressed_tiles"],
                feature_count=sum(public_hunt_info["layer_counts"].values()),
                vector_layers=list(public_hunt_info["compile_info"].get("layers") or PUBLIC_HUNT_LAYERS),
                pmtiles_verified=public_hunt_info["compile_info"].get("pmtiles_verified"),
            )

    # 5. Offline Search DB (`{st}_search.db`)
    search_stats: dict[str, Any] | None = None
    search_db_path = ready_dir / f"{st}_search.db"
    if "search_db" in req_layers:
        search_stats = await _build_state_search_db(
            st,
            state_cfg,
            eff_national_dir,
            nat_catalog,
            state_work,
            search_db_path,
            hunt_search_rows=(public_hunt_info or {}).get("search_rows") or [],
            parcel_candidates=(parcels_info or {}).get("search_candidates") or [],
            min_free_gb=config.min_free_gb,
            cleanup_temp=config.cleanup_temp,
        )
        _record_and_upload(
            local_path=search_db_path,
            r2_key=f"states/{st}/ready/{search_db_path.name}",
            artifact_id=f"{st}_search_db",
            layer_type="search_db",
            fmt="sqlite_fts5",
            drop_in_ready=True,
            crs="EPSG:4326",
            bbox=state_cfg["bbox"],
            provider="usgs_gnis_and_state_core",
            source_type="national_clip",
            urls=[nat_catalog["datasets"]["usgs_gnis_names"]["files"]["domestic_names_allstates_text"]["url"]],
            license_str="US Federal Public Domain / State Open Data",
            feature_count=search_stats["totalRows"],
        )

    # 6. Run ALL 5 Hard QA Gates
    qa_passed, qa_gates, qa_warnings = run_core_qa_gates(
        st,
        requested_layers=req_layers,
        basemap_info=basemap_info,
        parcels_info=parcels_info,
        public_hunt_info=public_hunt_info,
        search_stats=search_stats,
        search_db_path=search_db_path if "search_db" in req_layers else None,
        is_micro_clip=(config.clip_bbox is not None),
    )

    total_ready_bytes = sum(int(a["sizeBytes"]) for a in artifacts if a["dropInReady"])
    total_norm_bytes = sum(int(a["sizeBytes"]) for a in artifacts if a["layerType"] == "normalized_vector")

    staging_manifest: dict[str, Any] = {
        "manifestKind": "state_staging_manifest",
        "schemaVersion": "1.0.0",
        "stateCode": st,
        "stateName": state_cfg["name"],
        "wildlifeAgencyCode": derive_wildlife_agency_code(st, state_cfg.get("agency")),
        "unitLabel": str(state_cfg.get("unitLabel") or "Unit"),
        "r2Bucket": STAGING_BUCKET,
        "r2StatePrefix": f"states/{st}/",
        "builtAtUtc": _utc_now_iso(),
        "bbox": state_cfg["bbox"],
        "regions": reg_res["region_defs"],
        "tiersStatus": {
            "core": "complete" if qa_passed else "failed",
            "lidar": "pending",
            "sat_hd": "pending",
            "sat_z17": "skipped_policy" if st == "ak" else "pending",
        },
        "parcelCoverage": parcels_info["coverage_audit"] if parcels_info else None,
        "publicHuntLayerCounts": (
            public_hunt_info["layer_counts"]
            if (public_hunt_info and int(public_hunt_info["layer_counts"].get("public_lands", 0)) >= 1)
            else None
        ),
        "searchDbStats": (
            search_stats if (search_stats and int(search_stats.get("totalRows", 0)) >= 1000 and search_stats.get("gnisIncluded")) else None
        ),
        "artifacts": artifacts,
        "totalReadyBytes": total_ready_bytes,
        "totalNormalizedBytes": total_norm_bytes,
        "qaPassed": qa_passed,
        "qaGates": qa_gates,
        "qaWarnings": qa_warnings,
    }

    dropin_manifest: dict[str, Any] = {
        "version": _dropin_version_now(),
        "core": {
            "id": "core",
            "title": f"{state_cfg['name']} Free Core Pack",
            "subtitle": str(state_cfg.get("coreSubtitle") or f"{state_cfg['name']} Offline Core Pack"),
            "files": dropin_core_files,
        },
        "regions": [
            {
                "id": r["id"],
                "title": r["title"],
                "subtitle": r["subtitle"],
                "bbox": r["bbox"],
                "hdFiles": [],
                "lidarFiles": [],
                "ultraZ17Files": [],
            }
            for r in reg_res["region_defs"]
        ],
    }

    # Validate both manifests strictly against locked `docs/manifest_schema.json`
    if DEFAULT_MANIFEST_SCHEMA.exists():
        import jsonschema

        schema_obj = json.loads(DEFAULT_MANIFEST_SCHEMA.read_text(encoding="utf-8"))
        jsonschema.validate(instance=staging_manifest, schema=schema_obj)
        jsonschema.validate(instance=dropin_manifest, schema=schema_obj)

    sm_path = state_out / "staging_manifest.json"
    dm_path = state_out / "manifest.dropin.json"
    cs_path = state_out / "checksums.sha256"

    if config.upload_r2:
        if not qa_passed:
            sm_path.write_text(json.dumps(staging_manifest, indent=2), encoding="utf-8")
            failed_gates = [g["gateId"] for g in qa_gates if not g["passed"]]
            raise RuntimeError(
                f"Aborting R2 upload for {st}: hard QA gate(s) failed: {failed_gates}"
            )
        from pipeline.orchestrator import r2_sync

        for lp, rk, rec in pending_uploads:
            validate_staging_target(STAGING_BUCKET, rk)
            # States with no open statewide parcels (e.g. KY/SC/AL/OR/LA/GA/CA) intentionally
            # emit a verified ~322-byte empty-layer PMTiles v3 stub; keep strict 1025B floor
            # for all populated PMTiles archives.
            is_empty_parcel_stub = (
                rec.get("layerType") == "parcels"
                and int(rec.get("featureCount") or 0) == 0
                and lp.suffix == ".pmtiles"
            )
            r2_sync.upload_file(
                lp,
                rk,
                verify_pmtiles=(lp.suffix == ".pmtiles"),
                delete_local=config.cleanup_temp,
                min_size_bytes=(200 if is_empty_parcel_stub else None),
            )
            rec["verificationStatus"] = "verified_r2"
            rec["verifiedAtUtc"] = _utc_now_iso()

    if config.upload_r2:
        from pipeline.orchestrator import r2_sync

        # Delegate R2 manifest publishing to r2_sync.publish_state_manifests so existing live
        # trailsRec, prospect, refreshOffer, regions (hdFiles/lidarFiles/ultraZ17Files), and
        # tiersStatus (lidar/sat_hd/sat_z17) are NEVER overwritten from scratch.
        pub = r2_sync.publish_state_manifests(
            st,
            state_cfg,
            core_staging_metadata=staging_manifest,
            regions_geojson_path=(regions_path if regions_path.exists() else None),
            dry_run=False,
        )
        staging_manifest = pub["staging_manifest"]
        dropin_manifest = pub["dropin_manifest"]
        cs_body = pub.get("checksums_text") or (
            ("\n".join(checksum_lines) + "\n") if checksum_lines else "# no verified ready artifacts yet\n"
        )
        sm_path.write_text(json.dumps(staging_manifest, indent=2), encoding="utf-8")
        dm_path.write_text(json.dumps(dropin_manifest, indent=2), encoding="utf-8")
        cs_path.write_text(cs_body, encoding="utf-8")
    else:
        sm_path.write_text(json.dumps(staging_manifest, indent=2), encoding="utf-8")
        dm_path.write_text(json.dumps(dropin_manifest, indent=2), encoding="utf-8")
        cs_body = ("\n".join(checksum_lines) + "\n") if checksum_lines else "# no verified ready artifacts yet\n"
        cs_path.write_text(cs_body, encoding="utf-8")

    if config.cleanup_temp and qa_passed and state_work.exists():
        shutil.rmtree(state_work, ignore_errors=True)

    return staging_manifest


def build_state_core(
    state_code: str,
    registry_path: str | Path,
    national_catalog_path: str | Path,
    national_dir: str | Path,
    config: CoreConfig,
    *,
    layers: set[str] | None = None,
) -> dict[str, Any]:
    """Synchronous public API for building a single state's Core & Vector pack (`ARCHITECTURE.md` §5.1)."""
    return asyncio.run(
        build_state_core_async(
            state_code,
            Path(registry_path),
            Path(national_catalog_path),
            national_dir,
            config,
            layers=layers,
        )
    )
