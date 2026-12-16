"""Reusable validators and static safety scanners for Outland Maps 35-state pipeline.

Aligned with locked docs/ARCHITECTURE.md v1.0.0 and docs/manifest_schema.json.
Works with Python 3.13 stdlib + installed packages (pmtiles, pillow, pyarrow, numpy,
jsonschema, ruamel.yaml), with optional rasterio/GDAL enhancement when available.
"""
from __future__ import annotations

import ast
import dataclasses
import gzip
import hashlib
import io
import json
import math
import os
import re
import sqlite3
import struct
from pathlib import Path
from typing import Any, Callable, Iterable

# Existing 15 production states & buckets that MUST NEVER be touched or overwritten
PROD_15_STATES: frozenset[str] = frozenset({
    "mt", "id", "wy", "co", "nm", "ut",
    "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va",
})

TARGET_35_STATES: frozenset[str] = frozenset({
    "al", "ak", "ar", "ca", "ct", "de", "ga", "hi", "il", "ks", "ky", "la",
    "me", "md", "ma", "mi", "mn", "ms", "mo", "ne", "nh", "nj", "ny", "nc",
    "nd", "ok", "or", "pa", "ri", "sc", "tn", "tx", "vt", "wa", "wv",
})

STAGING_BUCKET: str = "outland-35state-staging"
PROD_15_BUCKETS: frozenset[str] = frozenset({f"outland-{st}-packs" for st in PROD_15_STATES})
PROTECTED_REPO_NAMES: tuple[str, ...] = (
    "MontanaFree",
    "outland-z17-builder",
    "OutlandMaps-CrossPlatform",
    "outland-mt-worker",
)

MIN_FREE_DISK_BYTES: int = 15 * 1024 * 1024 * 1024  # 15 GiB
MAX_TERRAIN_HD_BYTES: int = 2_050_000_000

# Exact 10 legacy public_hunt vector layers per audit_core.md / ARCHITECTURE.md §3.2
PUBLIC_HUNT_LEGACY_LAYERS: tuple[str, ...] = (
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

# PMTiles v3 enums per spec
PMTILES_COMPRESSIONS = {0: "unknown", 1: "none", 2: "gzip", 3: "brotli", 4: "zstd"}
PMTILES_TILE_TYPES = {0: "unknown", 1: "mvt", 2: "png", 3: "jpeg", 4: "webp", 5: "avif"}


@dataclasses.dataclass
class ValidationResult:
    ok: bool
    errors: list[str] = dataclasses.field(default_factory=list)
    warnings: list[str] = dataclasses.field(default_factory=list)
    details: dict[str, Any] = dataclasses.field(default_factory=dict)

    def fail(self, msg: str) -> None:
        self.ok = False
        self.errors.append(msg)

    def warn(self, msg: str) -> None:
        self.warnings.append(msg)


# ---------------------------------------------------------------------------
# 1. PMTiles v3 Header + Tile Payload Validator (incl. VP8/VP8L & Terrarium)
# ---------------------------------------------------------------------------

def detect_webp_codec(payload: bytes) -> str | None:
    """Inspect RIFF/WEBP chunk headers to distinguish VP8 (lossy) vs VP8L (lossless)."""
    if len(payload) < 16 or payload[:4] != b"RIFF" or payload[8:12] != b"WEBP":
        return None
    fourcc = payload[12:16]
    if fourcc == b"VP8 ":
        return "VP8"
    if fourcc == b"VP8L":
        return "VP8L"
    if fourcc == b"VP8X":
        # Walk RIFF sub-chunks starting at offset 12
        pos = 12
        n = len(payload)
        while pos + 8 <= n:
            tag = payload[pos : pos + 4]
            sz = struct.unpack_from("<I", payload, pos + 4)[0]
            if tag == b"VP8L":
                return "VP8L"
            if tag == b"VP8 ":
                return "VP8"
            pos += 8 + sz + (sz & 1)
        return "VP8X"
    return fourcc.decode("ascii", errors="replace")


def parse_pmtiles_header(path: Path) -> dict[str, Any]:
    """Directly parse the 127-byte PMTiles v3 binary header per official spec."""
    file_size = path.stat().st_size
    if file_size < 127:
        raise ValueError(f"File too small for PMTiles v3 header ({file_size} < 127 bytes)")
    with path.open("rb") as f:
        raw = f.read(127)
    magic = raw[0:7]
    if magic != b"PMTiles":
        raise ValueError(f"Invalid PMTiles magic: {magic!r} (expected b'PMTiles')")
    spec_version = raw[7]
    if spec_version != 3:
        raise ValueError(f"Unsupported PMTiles spec version: {spec_version} (expected 3)")

    (
        root_dir_offset,
        root_dir_length,
        json_metadata_offset,
        json_metadata_length,
        leaf_dirs_offset,
        leaf_dirs_length,
        tile_data_offset,
        tile_data_length,
        addressed_tiles_count,
        tile_entries_count,
        tile_contents_count,
    ) = struct.unpack_from("<11Q", raw, 8)

    (
        clustered,
        internal_compression,
        tile_compression,
        tile_type,
        min_zoom,
        max_zoom,
        min_lon_e7,
        min_lat_e7,
        max_lon_e7,
        max_lat_e7,
        center_zoom,
        center_lon_e7,
        center_lat_e7,
    ) = struct.unpack_from("<6B4iB2i", raw, 96)

    return {
        "file_size": file_size,
        "spec_version": spec_version,
        "root_dir_offset": root_dir_offset,
        "root_dir_length": root_dir_length,
        "json_metadata_offset": json_metadata_offset,
        "json_metadata_length": json_metadata_length,
        "leaf_dirs_offset": leaf_dirs_offset,
        "leaf_dirs_length": leaf_dirs_length,
        "tile_data_offset": tile_data_offset,
        "tile_data_length": tile_data_length,
        "addressed_tiles_count": addressed_tiles_count,
        "tile_entries_count": tile_entries_count,
        "tile_contents_count": tile_contents_count,
        "clustered": bool(clustered),
        "internal_compression": PMTILES_COMPRESSIONS.get(internal_compression, f"code_{internal_compression}"),
        "tile_compression": PMTILES_COMPRESSIONS.get(tile_compression, f"code_{tile_compression}"),
        "tile_type": PMTILES_TILE_TYPES.get(tile_type, f"code_{tile_type}"),
        "min_zoom": min_zoom,
        "max_zoom": max_zoom,
        "bbox": [min_lon_e7 / 1e7, min_lat_e7 / 1e7, max_lon_e7 / 1e7, max_lat_e7 / 1e7],
        "center": [center_lon_e7 / 1e7, center_lat_e7 / 1e7, center_zoom],
    }


def _bboxes_intersect(a: list[float], b: list[float]) -> bool:
    return a[0] <= b[2] and a[2] >= b[0] and a[1] <= b[3] and a[3] >= b[1]


def _decode_terrain_elevation(img_rgb, encoding: str) -> tuple[float, float, float, int]:
    """Return (min_m, max_m, valid_ratio, nodata_sentinel_count) for Terrarium/Mapbox RGB."""
    import numpy as np

    arr = np.asarray(img_rgb, dtype=np.float64)
    r, g, b = arr[:, :, 0], arr[:, :, 1], arr[:, :, 2]
    if encoding == "terrarium":
        elev = (r * 256.0 + g + b / 256.0) - 32768.0
    elif encoding == "mapbox":
        elev = -10000.0 + ((r * 256.0 * 256.0 + g * 256.0 + b) * 0.1)
    else:
        raise ValueError(f"Unknown terrain encoding: {encoding}")
    finite = np.isfinite(elev)
    valid = finite & (elev >= -100.0) & (elev <= 6250.0)
    sentinels = int(np.sum((elev <= -9000.0) | (elev == -32768.0)))
    if not np.any(finite):
        return (math.nan, math.nan, 0.0, sentinels)
    return (float(np.min(elev[finite])), float(np.max(elev[finite])), float(np.mean(valid)), sentinels)


def _verify_tile_payload(
    tile_bytes: bytes,
    tile_type: str,
    tile_compression: str,
    *,
    expected_webp_codec: str | None = None,
    expected_image_size: tuple[int, int] | None = None,
    reject_all_black: bool = False,
    terrain_encoding: str | None = None,
    elevation_range_m: tuple[float, float] | None = None,
) -> tuple[list[str], dict[str, Any]]:
    """Inspect an individual tile's magic bytes, codec (VP8 vs VP8L), dimensions, and pixel sanity."""
    errs: list[str] = []
    info: dict[str, Any] = {"raw_len": len(tile_bytes)}
    if not tile_bytes:
        return ["Empty 0-byte tile payload"], info

    payload = tile_bytes
    if tile_compression == "gzip":
        if payload[:2] != b"\x1f\x8b":
            errs.append(f"Tile claims gzip compression but lacks gzip magic: {payload[:4]!r}")
            return errs, info
        try:
            payload = gzip.decompress(payload)
        except Exception as exc:
            errs.append(f"Failed to gzip-decompress tile: {exc}")
            return errs, info
    elif tile_compression == "zstd":
        try:
            import zstandard
            payload = zstandard.ZstdDecompressor().decompress(payload)
        except Exception as exc:
            errs.append(f"Failed to zstd-decompress tile: {exc}")
            return errs, info

    info["decoded_len"] = len(payload)

    def _inspect_raster(im) -> None:
        import numpy as np

        info["image_size"] = im.size
        info["image_mode"] = im.mode
        if expected_image_size and im.size != expected_image_size:
            errs.append(f"Tile size {im.size} != expected {expected_image_size}")
        rgb = im.convert("RGB")
        if reject_all_black:
            arr = np.asarray(rgb)
            if int(arr.max()) <= 2 and float(arr.mean()) < 1.0:
                errs.append(f"Tile is effectively all-black (max={int(arr.max())}, mean={float(arr.mean()):.4f})")
        if terrain_encoding:
            mn, mx, vr, sentinels = _decode_terrain_elevation(rgb, terrain_encoding)
            info["elev_min_m"] = round(mn, 2)
            info["elev_max_m"] = round(mx, 2)
            info["elev_valid_ratio"] = round(vr, 4)
            info["nodata_sentinels"] = sentinels
            if sentinels > 0:
                errs.append(f"Terrain tile contains {sentinels} unmasked NoData sentinel pixels (<=-9000m / -32768m)")
            lo, hi = elevation_range_m or (-100.0, 6250.0)
            if math.isnan(mn) or mn < lo or mx > hi:
                errs.append(f"Terrain elevation [{mn:.2f}m, {mx:.2f}m] outside valid range [{lo}m, {hi}m]")

    if tile_type == "webp":
        codec = detect_webp_codec(payload)
        info["webp_codec"] = codec
        if codec is None:
            errs.append(f"WebP tile missing RIFF/WEBP magic: {payload[:12]!r}")
        else:
            if expected_webp_codec and codec != expected_webp_codec:
                errs.append(f"WebP codec {codec!r} != expected {expected_webp_codec!r}")
            from PIL import Image
            try:
                with Image.open(io.BytesIO(payload)) as im:
                    im.load()
                    _inspect_raster(im)
            except Exception as exc:
                errs.append(f"Pillow failed to decode WebP tile: {exc}")
    elif tile_type == "png":
        if payload[:8] != b"\x89PNG\r\n\x1a\n":
            errs.append(f"PNG tile missing PNG magic: {payload[:8]!r}")
        else:
            from PIL import Image
            try:
                with Image.open(io.BytesIO(payload)) as im:
                    im.load()
                    _inspect_raster(im)
            except Exception as exc:
                errs.append(f"Pillow failed to decode PNG tile: {exc}")
    elif tile_type == "jpeg":
        if payload[:3] != b"\xff\xd8\xff":
            errs.append(f"JPEG tile missing SOI magic: {payload[:4]!r}")
        else:
            from PIL import Image
            try:
                with Image.open(io.BytesIO(payload)) as im:
                    im.load()
                    _inspect_raster(im)
            except Exception as exc:
                errs.append(f"Pillow failed to decode JPEG tile: {exc}")
    elif tile_type == "mvt":
        if len(payload) < 2:
            errs.append("MVT tile unexpectedly tiny (<2 bytes)")
        elif payload[0] != 0x1A:
            wire_type = payload[0] & 0x07
            if wire_type not in (0, 1, 2, 5):
                errs.append(f"MVT tile starts with invalid protobuf tag byte: 0x{payload[0]:02x}")
    return errs, info


def validate_pmtiles(
    path: str | Path,
    *,
    expected_tile_type: str | None = None,
    expected_webp_codec: str | None = None,
    expected_image_size: tuple[int, int] | None = None,
    require_clustered: bool = False,
    expected_min_zoom: int | None = None,
    expected_max_zoom: int | None = None,
    min_zoom_at_most: int | None = None,
    max_zoom_at_least: int | None = None,
    expected_bbox: list[float] | None = None,
    min_tiles: int = 1,
    max_file_bytes: int | None = None,
    sample_tiles: int = 5,
    reject_all_black: bool = False,
    terrain_encoding: str | None = None,
    elevation_range_m: tuple[float, float] | None = None,
    required_vector_layers: Iterable[str] = (),
) -> ValidationResult:
    """Validate a PMTiles v3 archive header, metadata, directory integrity, and sample tiles."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"PMTiles file does not exist: {p}")
        return res

    try:
        hdr = parse_pmtiles_header(p)
    except Exception as exc:
        res.fail(str(exc))
        return res
    res.details["header"] = hdr

    fsize = hdr["file_size"]
    if max_file_bytes is not None and fsize > max_file_bytes:
        res.fail(f"PMTiles file size {fsize:,} B exceeds max {max_file_bytes:,} B")

    for label, off_k, len_k in [
        ("root_dir", "root_dir_offset", "root_dir_length"),
        ("json_metadata", "json_metadata_offset", "json_metadata_length"),
        ("leaf_dirs", "leaf_dirs_offset", "leaf_dirs_length"),
        ("tile_data", "tile_data_offset", "tile_data_length"),
    ]:
        off, ln = hdr[off_k], hdr[len_k]
        if off + ln > fsize:
            res.fail(f"PMTiles section {label} exceeds file size ({off}+{ln} > {fsize})")

    if require_clustered and not hdr["clustered"]:
        res.fail("PMTiles header clustered=False (expected Hilbert-clustered PMTiles v3)")

    if hdr["addressed_tiles_count"] < min_tiles or hdr["tile_entries_count"] < min_tiles:
        res.fail(
            f"PMTiles tile count below minimum ({min_tiles}): "
            f"addressed={hdr['addressed_tiles_count']}, entries={hdr['tile_entries_count']}"
        )

    if hdr["min_zoom"] > hdr["max_zoom"]:
        res.fail(f"Invalid zoom range: min_zoom={hdr['min_zoom']} > max_zoom={hdr['max_zoom']}")
    if expected_min_zoom is not None and hdr["min_zoom"] != expected_min_zoom:
        res.fail(f"min_zoom={hdr['min_zoom']} != expected {expected_min_zoom}")
    if expected_max_zoom is not None and hdr["max_zoom"] != expected_max_zoom:
        res.fail(f"max_zoom={hdr['max_zoom']} != expected {expected_max_zoom}")
    if min_zoom_at_most is not None and hdr["min_zoom"] > min_zoom_at_most:
        res.fail(f"min_zoom={hdr['min_zoom']} > allowed {min_zoom_at_most}")
    if max_zoom_at_least is not None and hdr["max_zoom"] < max_zoom_at_least:
        res.fail(f"max_zoom={hdr['max_zoom']} < required {max_zoom_at_least}")

    if expected_tile_type and hdr["tile_type"] != expected_tile_type.lower():
        res.fail(f"tile_type={hdr['tile_type']!r} != expected {expected_tile_type!r}")

    bbox = hdr["bbox"]
    if not (-195.0 <= bbox[0] <= 195.0 and -195.0 <= bbox[2] <= 195.0 and -90.0 <= bbox[1] <= 90.0 and -90.0 <= bbox[3] <= 90.0):
        res.fail(f"Out-of-range PMTiles bbox: {bbox}")
    if bbox[0] > bbox[2] or bbox[1] > bbox[3]:
        res.fail(f"Inverted PMTiles bbox: {bbox}")
    if expected_bbox and not _bboxes_intersect(bbox, expected_bbox):
        res.fail(f"PMTiles bbox {bbox} does not intersect expected_bbox {expected_bbox}")

    meta: dict[str, Any] = {}
    if hdr["json_metadata_length"] > 0:
        with p.open("rb") as f:
            f.seek(hdr["json_metadata_offset"])
            raw_meta = f.read(hdr["json_metadata_length"])
        try:
            if hdr["internal_compression"] == "gzip":
                raw_meta = gzip.decompress(raw_meta)
            meta = json.loads(raw_meta.decode("utf-8"))
            res.details["metadata"] = meta
        except Exception as exc:
            res.fail(f"Failed to parse PMTiles JSON metadata: {exc}")

    req_layers = list(required_vector_layers)
    if req_layers:
        present_layers = {vl.get("id") for vl in (meta.get("vector_layers") or []) if isinstance(vl, dict)}
        res.details["vector_layers"] = sorted(x for x in present_layers if x)
        missing_layers = [l for l in req_layers if l not in present_layers]
        if missing_layers:
            res.fail(f"PMTiles metadata missing required vector_layers: {missing_layers}")
        # W4L3-01 P0 regression guard: parcel archives MUST have Polygon geometry, NEVER Point centroids!
        if "parcels" in req_layers:
            for tsl in ((meta.get("tilestats") or {}).get("layers") or []):
                if isinstance(tsl, dict) and tsl.get("layer") == "parcels":
                    gtype = str(tsl.get("geometry") or "").strip().lower()
                    if gtype and "polygon" not in gtype and int(tsl.get("count") or 0) > 0:
                        res.fail(f"Parcels layer has non-Polygon geometry={tsl.get('geometry')!r} (W4L3-01 centroid bug!)")

    try:
        from pmtiles.reader import Reader, MmapSource, all_tiles

        with p.open("rb") as f:
            src = MmapSource(f)
            reader = Reader(src)
            checked = 0
            sampled_info = []
            for (z, x, y), tile_bytes in all_tiles(src):
                if z < hdr["min_zoom"] or z > hdr["max_zoom"]:
                    res.fail(f"Tile ({z}/{x}/{y}) outside header zoom range [{hdr['min_zoom']}, {hdr['max_zoom']}]")
                fetched = reader.get(z, x, y)
                if fetched != tile_bytes:
                    res.fail(f"Reader.get({z},{x},{y}) mismatch against all_tiles iteration")
                terrs, tinfo = _verify_tile_payload(
                    tile_bytes,
                    hdr["tile_type"],
                    hdr["tile_compression"],
                    expected_webp_codec=expected_webp_codec,
                    expected_image_size=expected_image_size,
                    reject_all_black=reject_all_black,
                    terrain_encoding=terrain_encoding,
                    elevation_range_m=elevation_range_m,
                )
                for e in terrs:
                    res.fail(f"Tile ({z}/{x}/{y}): {e}")
                tinfo["zxy"] = [z, x, y]
                sampled_info.append(tinfo)
                checked += 1
                if checked >= sample_tiles:
                    break
            res.details["sampled_tiles"] = sampled_info
            if checked == 0 and min_tiles > 0:
                res.fail("all_tiles yielded 0 tiles despite non-zero header count")
    except Exception as exc:
        res.fail(f"PMTiles reader/directory verification failed: {exc}")

    return res


# ---------------------------------------------------------------------------
# 2. GeoTIFF / COG Validator (pure-Python Classic+BigTIFF + optional rasterio)
# ---------------------------------------------------------------------------

_TIFF_TYPE_SIZES = {
    1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 6: 1, 7: 1, 8: 2, 9: 4, 10: 8, 11: 4, 12: 8,
    13: 4, 16: 8, 17: 8, 18: 8,
}


def _read_tiff_ifds(path: Path) -> dict[str, Any]:
    """Pure-Python Classic TIFF (42) and BigTIFF (43) IFD & GeoTIFF tag reader."""
    fsize = path.stat().st_size
    with path.open("rb") as f:
        hdr = f.read(16)
        if len(hdr) < 8:
            raise ValueError(f"File too small for TIFF header ({len(hdr)} bytes)")
        endian_tag = hdr[:2]
        if endian_tag == b"II":
            bo = "<"
        elif endian_tag == b"MM":
            bo = ">"
        else:
            raise ValueError(f"Invalid TIFF byte-order mark: {endian_tag!r}")

        version = struct.unpack_from(bo + "H", hdr, 2)[0]
        if version == 42:
            is_bigtiff = False
            first_ifd = struct.unpack_from(bo + "I", hdr, 4)[0]
        elif version == 43:
            is_bigtiff = True
            off_size, reserved = struct.unpack_from(bo + "HH", hdr, 4)
            if off_size != 8 or reserved != 0:
                raise ValueError(f"Invalid BigTIFF header fields: off_size={off_size}, reserved={reserved}")
            first_ifd = struct.unpack_from(bo + "Q", hdr, 8)[0]
        else:
            raise ValueError(f"Unsupported TIFF magic/version: {version}")

        def read_tag_values(dtype: int, count: int, val_bytes: bytes) -> Any:
            elem_size = _TIFF_TYPE_SIZES.get(dtype)
            if not elem_size:
                return None
            total_bytes = elem_size * count
            inline_limit = 8 if is_bigtiff else 4
            if total_bytes <= inline_limit:
                raw = val_bytes[:total_bytes]
            else:
                val_off = struct.unpack(bo + ("Q" if is_bigtiff else "I"), val_bytes)[0]
                if val_off + total_bytes > fsize:
                    raise ValueError(f"TIFF tag value offset {val_off}+{total_bytes} exceeds file size {fsize}")
                f.seek(val_off)
                raw = f.read(total_bytes)

            if dtype == 2:
                return raw.rstrip(b"\x00").decode("utf-8", errors="replace")
            fmt_map = {
                1: "B", 3: "H", 4: "I", 6: "b", 8: "h", 9: "i",
                11: "f", 12: "d", 16: "Q", 17: "q", 18: "Q",
            }
            if dtype in fmt_map:
                vals = struct.unpack(bo + f"{count}{fmt_map[dtype]}", raw)
                return vals[0] if count == 1 else list(vals)
            if dtype == 5:
                nums = struct.unpack(bo + f"{2 * count}I", raw)
                vals = [nums[2 * i] / nums[2 * i + 1] if nums[2 * i + 1] else 0.0 for i in range(count)]
                return vals[0] if count == 1 else vals
            return raw

        ifds: list[dict[str, Any]] = []
        seen_offsets: set[int] = set()
        ifd_off = first_ifd
        while ifd_off and ifd_off not in seen_offsets and len(ifds) < 64:
            seen_offsets.add(ifd_off)
            if ifd_off >= fsize:
                raise ValueError(f"IFD offset {ifd_off} beyond EOF ({fsize})")
            f.seek(ifd_off)
            if is_bigtiff:
                num_entries = struct.unpack(bo + "Q", f.read(8))[0]
                entry_data = f.read(num_entries * 20)
                next_ifd = struct.unpack(bo + "Q", f.read(8))[0]
                entry_size = 20
            else:
                num_entries = struct.unpack(bo + "H", f.read(2))[0]
                entry_data = f.read(num_entries * 12)
                next_ifd = struct.unpack(bo + "I", f.read(4))[0]
                entry_size = 12

            tags: dict[int, Any] = {}
            for i in range(num_entries):
                base = i * entry_size
                if is_bigtiff:
                    tag_id, dtype, count = struct.unpack_from(bo + "HHQ", entry_data, base)
                    val_bytes = entry_data[base + 12 : base + 20]
                else:
                    tag_id, dtype, count = struct.unpack_from(bo + "HHI", entry_data, base)
                    val_bytes = entry_data[base + 8 : base + 12]
                if tag_id in (324, 273) and count > 2048:
                    val_off = struct.unpack(bo + ("Q" if is_bigtiff else "I"), val_bytes)[0]
                    f.seek(val_off)
                    first_tile_off = struct.unpack(bo + ("Q" if dtype == 16 else "I"), f.read(8 if dtype == 16 else 4))[0]
                    tags[tag_id] = [first_tile_off]
                else:
                    tags[tag_id] = read_tag_values(dtype, count, val_bytes)
            ifds.append({"offset": ifd_off, "end_offset": f.tell(), "tags": tags})
            ifd_off = next_ifd

    return {
        "file_size": fsize,
        "endian": "little" if bo == "<" else "big",
        "is_bigtiff": is_bigtiff,
        "ifd_count": len(ifds),
        "ifds": ifds,
    }


def _parse_geokeys(geokey_dir: list[int] | None) -> dict[int, Any]:
    if not geokey_dir or len(geokey_dir) < 4:
        return {}
    num_keys = geokey_dir[3]
    out: dict[int, Any] = {}
    for i in range(num_keys):
        base = 4 + i * 4
        if base + 4 > len(geokey_dir):
            break
        key_id, tiff_tag_loc, count, val_off = geokey_dir[base : base + 4]
        if tiff_tag_loc == 0:
            out[key_id] = val_off
        else:
            out[key_id] = {"tag": tiff_tag_loc, "count": count, "offset": val_off}
    return out


def validate_geotiff_cog(
    path: str | Path,
    *,
    require_cog: bool = True,
    require_crs: bool = True,
    require_overviews: bool = False,
    expected_bbox_4326: list[float] | None = None,
    check_elevation_range_m: tuple[float, float] | None = None,
) -> ValidationResult:
    """Validate a GeoTIFF or Cloud-Optimized GeoTIFF (CRS, bounds, tiling, COG layout, nodata/elevation)."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"GeoTIFF file does not exist: {p}")
        return res

    try:
        tiff = _read_tiff_ifds(p)
    except Exception as exc:
        res.fail(f"TIFF parse error: {exc}")
        return res

    if tiff["ifd_count"] == 0:
        res.fail("TIFF contains 0 IFDs")
        return res

    ifd0 = tiff["ifds"][0]["tags"]
    width = ifd0.get(256)
    height = ifd0.get(257)
    bps = ifd0.get(258)
    compression = ifd0.get(259)
    samples_per_pixel = ifd0.get(277, 1)
    tile_w = ifd0.get(322)
    tile_h = ifd0.get(323)
    nodata_tag = ifd0.get(42113)
    pixel_scale = ifd0.get(33550)
    tiepoint = ifd0.get(33922)
    model_transform = ifd0.get(34264)
    geokeys = _parse_geokeys(ifd0.get(34735))

    if not width or not height or width <= 0 or height <= 0:
        res.fail(f"Invalid TIFF dimensions: width={width}, height={height}")

    is_tiled = bool(tile_w and tile_h)
    if require_cog and not is_tiled:
        res.fail("COG requires tiled layout (TileWidth/TileLength tags 322/323 missing)")

    if require_overviews and tiff["ifd_count"] < 2:
        res.fail(f"COG expected overview IFDs but found only {tiff['ifd_count']} IFD")

    max_ifd_offset = max(x["offset"] for x in tiff["ifds"])
    tile_offsets_all: list[int] = []
    for ifd in tiff["ifds"]:
        offs = ifd["tags"].get(324) or ifd["tags"].get(273)
        if isinstance(offs, int) and offs > 0:
            tile_offsets_all.append(offs)
        elif isinstance(offs, list):
            tile_offsets_all.extend(o for o in offs if isinstance(o, int) and o > 0)
    min_data_offset = min(tile_offsets_all) if tile_offsets_all else None
    cog_ifds_before_data = (min_data_offset is not None and max_ifd_offset < min_data_offset)
    if require_cog and min_data_offset is not None and not cog_ifds_before_data:
        res.fail(f"Non-COG layout: IFD offset ({max_ifd_offset}) appears after image data ({min_data_offset})")

    epsg = geokeys.get(3072) or geokeys.get(2048)
    has_geotransform = bool((pixel_scale and tiepoint) or model_transform)
    if require_crs:
        if not geokeys:
            res.fail("Missing GeoKeyDirectoryTag (34735) — GeoTIFF has no CRS")
        if not has_geotransform:
            res.fail("Missing geotransform tags (ModelPixelScale/ModelTiepoint or ModelTransformation)")

    bounds_native: list[float] | None = None
    if pixel_scale and tiepoint and len(pixel_scale) >= 2 and len(tiepoint) >= 6 and width and height:
        sx, sy = float(pixel_scale[0]), float(pixel_scale[1])
        i0, j0, _, x0, y0, _ = [float(v) for v in tiepoint[:6]]
        minx = x0 - i0 * sx
        maxy = y0 + j0 * sy
        maxx = minx + width * sx
        miny = maxy - height * sy
        bounds_native = [min(minx, maxx), min(miny, maxy), max(minx, maxx), max(miny, maxy)]

    res.details.update({
        "file_size": tiff["file_size"],
        "is_bigtiff": tiff["is_bigtiff"],
        "ifd_count": tiff["ifd_count"],
        "width": width,
        "height": height,
        "bits_per_sample": bps,
        "samples_per_pixel": samples_per_pixel,
        "compression": compression,
        "is_tiled": is_tiled,
        "tile_size": [tile_w, tile_h] if is_tiled else None,
        "cog_ifds_before_data": cog_ifds_before_data,
        "epsg": epsg,
        "nodata_tag": nodata_tag,
        "bounds_native": bounds_native,
    })

    try:
        import rasterio
        from rasterio.warp import transform_bounds
        import numpy as np

        with rasterio.open(p) as ds:
            res.details["rasterio_crs"] = str(ds.crs) if ds.crs else None
            res.details["rasterio_nodata"] = ds.nodata
            res.details["rasterio_overviews"] = ds.overviews(1)
            if require_crs and ds.crs is None:
                res.fail("rasterio reports CRS is None")
            if ds.crs:
                b4326 = list(transform_bounds(ds.crs, "EPSG:4326", *ds.bounds))
                res.details["bounds_4326"] = [round(v, 6) for v in b4326]
                if expected_bbox_4326 and not _bboxes_intersect(b4326, expected_bbox_4326):
                    res.fail(f"GeoTIFF EPSG:4326 bounds {b4326} do not intersect expected {expected_bbox_4326}")

            out_h = min(ds.height, 256)
            out_w = min(ds.width, 256)
            arr = ds.read(1, out_shape=(out_h, out_w), masked=True)
            valid = arr.compressed() if hasattr(arr, "compressed") else arr[np.isfinite(arr)]
            valid = valid[np.isfinite(valid)]
            if valid.size == 0:
                res.fail("GeoTIFF raster sample is 100% NoData / NaN")
            else:
                vmin, vmax = float(np.min(valid)), float(np.max(valid))
                res.details["pixel_min"] = round(vmin, 3)
                res.details["pixel_max"] = round(vmax, 3)
                res.details["valid_pixel_ratio"] = round(float(valid.size) / float(out_h * out_w), 4)
                if check_elevation_range_m:
                    lo, hi = check_elevation_range_m
                    if vmin < lo or vmax > hi:
                        res.fail(f"Elevation values [{vmin:.2f}, {vmax:.2f}] outside sane range [{lo}, {hi}] m")
    except ImportError:
        if expected_bbox_4326 and bounds_native:
            b4326 = None
            if epsg == 4326:
                b4326 = bounds_native
            elif epsg == 3857:
                def _inv_wm(x: float, y: float) -> tuple[float, float]:
                    lon = x * 180.0 / 20037508.342789244
                    lat = math.degrees(2.0 * math.atan(math.exp(y * math.pi / 20037508.342789244)) - math.pi / 2.0)
                    return lon, lat
                w, s = _inv_wm(bounds_native[0], bounds_native[1])
                e, n = _inv_wm(bounds_native[2], bounds_native[3])
                b4326 = [w, s, e, n]
            if b4326:
                res.details["bounds_4326"] = [round(v, 6) for v in b4326]
                if not _bboxes_intersect(b4326, expected_bbox_4326):
                    res.fail(f"GeoTIFF EPSG:4326 bounds {b4326} do not intersect expected {expected_bbox_4326}")
    except Exception as exc:
        res.fail(f"rasterio inspection failed: {exc}")

    return res


# ---------------------------------------------------------------------------
# 3. SQLite / GeoPackage / Parquet / GeoJSON / Regions GeoJSON Validators
# ---------------------------------------------------------------------------

def validate_sqlite_search_db(
    path: str | Path,
    *,
    required_tables: Iterable[str] = ("places", "places_fts"),
    min_rows: int = 1,
    expected_bbox: list[float] | None = None,
    require_no_wal: bool = True,
) -> ValidationResult:
    """Validate Outland offline search SQLite DB (integrity, no WAL, FTS5 query, bounds)."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"SQLite DB does not exist: {p}")
        return res

    if require_no_wal:
        for suf in ("-wal", "-shm"):
            sidecar = Path(str(p) + suf)
            if sidecar.exists():
                res.fail(f"Unexpected SQLite WAL sidecar exists: {sidecar.name}")

    try:
        conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        try:
            cur = conn.cursor()
            jm = cur.execute("PRAGMA journal_mode;").fetchone()
            res.details["journal_mode"] = jm[0] if jm else None
            if require_no_wal and jm and str(jm[0]).lower() == "wal":
                res.fail("SQLite DB is in WAL journal_mode (must be finalized with PRAGMA journal_mode=DELETE)")

            ic = cur.execute("PRAGMA integrity_check;").fetchone()
            if not ic or ic[0] != "ok":
                res.fail(f"SQLite integrity_check failed: {ic}")

            tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type IN ('table','view');")}
            res.details["tables"] = sorted(tables)
            for req in required_tables:
                if req not in tables:
                    res.fail(f"Missing required table: {req}")

            if "places" in tables:
                cols = {r[1] for r in cur.execute("PRAGMA table_info(places);")}
                res.details["places_columns"] = sorted(cols)
                missing_cols = {"title", "subtitle", "kind", "lat", "lon"} - cols
                if missing_cols:
                    res.fail(f"places table missing columns: {sorted(missing_cols)}")

                cnt = cur.execute("SELECT COUNT(*) FROM places;").fetchone()[0]
                res.details["places_count"] = cnt
                if cnt < min_rows:
                    res.fail(f"places row count {cnt} < minimum {min_rows}")

                if not missing_cols and cnt > 0:
                    bad_coords = cur.execute(
                        "SELECT COUNT(*) FROM places WHERE lat IS NULL OR lon IS NULL "
                        "OR lat < -90 OR lat > 90 OR lon < -180 OR lon > 180;"
                    ).fetchone()[0]
                    if bad_coords > 0:
                        res.fail(f"Found {bad_coords} places rows with invalid lat/lon")

                    if expected_bbox:
                        w, s, e, n = expected_bbox
                        in_box = cur.execute(
                            "SELECT COUNT(*) FROM places WHERE lon BETWEEN ? AND ? AND lat BETWEEN ? AND ?;",
                            (w, e, s, n),
                        ).fetchone()[0]
                        res.details["in_bbox_count"] = in_box
                        if in_box == 0:
                            res.fail(f"0 places fall inside expected_bbox {expected_bbox}")

            if "places_fts" in tables and "places" in tables:
                sample = cur.execute("SELECT title FROM places WHERE length(title) >= 3 LIMIT 1;").fetchone()
                if sample:
                    tokens = re.sub(r"[^A-Za-z0-9]+", " ", sample[0]).strip().split()
                    if tokens:
                        token = tokens[0]
                        fts_hits = cur.execute(
                            "SELECT COUNT(*) FROM places_fts WHERE places_fts MATCH ?;",
                            (f'"{token}"',),
                        ).fetchone()[0]
                        res.details["fts_probe"] = {"token": token, "hits": fts_hits}
                        if fts_hits == 0:
                            res.fail(f"FTS5 index returned 0 hits for existing place token {token!r}")
        finally:
            conn.close()
    except Exception as exc:
        res.fail(f"SQLite validation error: {exc}")

    return res


def validate_geopackage(
    path: str | Path,
    *,
    required_layers: Iterable[str] = (),
    min_features: int = 1,
) -> ValidationResult:
    """Validate an OGC GeoPackage (.gpkg) using stdlib sqlite3 (no GDAL needed)."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"GeoPackage does not exist: {p}")
        return res

    try:
        conn = sqlite3.connect(f"file:{p}?mode=ro", uri=True)
        try:
            cur = conn.cursor()
            ic = cur.execute("PRAGMA integrity_check;").fetchone()
            if not ic or ic[0] != "ok":
                res.fail(f"GeoPackage integrity_check failed: {ic}")

            tables = {r[0] for r in cur.execute("SELECT name FROM sqlite_master WHERE type='table';")}
            for meta_tbl in ("gpkg_contents", "gpkg_geometry_columns", "gpkg_spatial_ref_sys"):
                if meta_tbl not in tables:
                    res.fail(f"Invalid GeoPackage: missing metadata table {meta_tbl}")
            if not res.ok:
                return res

            contents = cur.execute(
                "SELECT table_name, data_type, srs_id, min_x, min_y, max_x, max_y FROM gpkg_contents;"
            ).fetchall()
            geom_cols = dict(cur.execute("SELECT table_name, column_name FROM gpkg_geometry_columns;").fetchall())
            layer_stats: dict[str, Any] = {}
            total_features = 0
            for tname, dtype, srs_id, minx, miny, maxx, maxy in contents:
                if tname not in tables:
                    res.fail(f"gpkg_contents references missing table {tname!r}")
                    continue
                cnt = cur.execute(f'SELECT COUNT(*) FROM "{tname}";').fetchone()[0]
                total_features += cnt
                gcol = geom_cols.get(tname)
                if gcol and cnt > 0:
                    bad_gpb = 0
                    sample_geoms = cur.execute(
                        f'SELECT "{gcol}" FROM "{tname}" WHERE "{gcol}" IS NOT NULL LIMIT 20;'
                    ).fetchall()
                    for (blob,) in sample_geoms:
                        if not isinstance(blob, (bytes, bytearray)) or len(blob) < 8 or blob[:2] != b"GP":
                            bad_gpb += 1
                    if bad_gpb:
                        res.fail(f"Layer {tname!r} has {bad_gpb} invalid GeoPackage Binary (GP) geometry headers")
                layer_stats[tname] = {
                    "data_type": dtype, "srs_id": srs_id, "count": cnt, "geom_col": gcol,
                    "bbox": [minx, miny, maxx, maxy],
                }
            res.details["layers"] = layer_stats
            res.details["total_features"] = total_features

            for req in required_layers:
                if req not in layer_stats:
                    res.fail(f"Missing required GeoPackage layer: {req}")
            if total_features < min_features:
                res.fail(f"GeoPackage total feature count {total_features} < minimum {min_features}")
        finally:
            conn.close()
    except Exception as exc:
        res.fail(f"GeoPackage validation error: {exc}")

    return res


def validate_parquet(
    path: str | Path,
    *,
    required_columns: Iterable[str] = (),
    min_rows: int = 1,
    require_geoparquet: bool = False,
) -> ValidationResult:
    """Validate a Parquet / GeoParquet file via pyarrow."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"Parquet file does not exist: {p}")
        return res

    try:
        import pyarrow.parquet as pq

        pf = pq.ParquetFile(p)
        meta = pf.metadata
        schema = pf.schema_arrow
        col_names = list(schema.names)
        num_rows = meta.num_rows
        res.details["num_rows"] = num_rows
        res.details["num_row_groups"] = meta.num_row_groups
        res.details["columns"] = col_names

        if num_rows < min_rows:
            res.fail(f"Parquet row count {num_rows} < minimum {min_rows}")
        missing = [c for c in required_columns if c not in col_names]
        if missing:
            res.fail(f"Parquet missing required columns: {missing}")

        kv_meta = schema.metadata or {}
        has_geo = b"geo" in kv_meta
        res.details["has_geoparquet_meta"] = has_geo
        if has_geo:
            try:
                geo_meta = json.loads(kv_meta[b"geo"].decode("utf-8"))
                res.details["geoparquet_primary_column"] = geo_meta.get("primary_column")
                res.details["geoparquet_version"] = geo_meta.get("version")
            except Exception as exc:
                res.fail(f"Corrupt GeoParquet 'geo' metadata JSON: {exc}")
        elif require_geoparquet:
            res.fail("Expected GeoParquet 'geo' schema metadata, but it is absent")
    except Exception as exc:
        res.fail(f"Parquet validation error: {exc}")

    return res


def validate_geojson(
    path: str | Path,
    *,
    min_features: int = 1,
    required_properties: Iterable[str] = (),
    expected_bbox: list[float] | None = None,
) -> ValidationResult:
    """Validate GeoJSON or newline-delimited GeoJSONL/NDJSON."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"GeoJSON file does not exist: {p}")
        return res

    features: list[dict[str, Any]] = []
    try:
        if p.suffix.lower() in (".geojsonl", ".ndjson", ".jsonl"):
            with p.open("r", encoding="utf-8") as f:
                for lineno, line in enumerate(f, 1):
                    s = line.strip()
                    if not s:
                        continue
                    obj = json.loads(s)
                    if obj.get("type") != "Feature":
                        res.fail(f"Line {lineno}: expected Feature, got {obj.get('type')!r}")
                        break
                    features.append(obj)
        else:
            data = json.loads(p.read_text(encoding="utf-8"))
            if data.get("type") != "FeatureCollection":
                res.fail(f"Expected FeatureCollection, got {data.get('type')!r}")
                return res
            features = data.get("features") or []
    except Exception as exc:
        res.fail(f"GeoJSON parse error: {exc}")
        return res

    res.details["feature_count"] = len(features)
    if len(features) < min_features:
        res.fail(f"GeoJSON feature count {len(features)} < minimum {min_features}")

    valid_types = {"Point", "MultiPoint", "LineString", "MultiLineString", "Polygon", "MultiPolygon", "GeometryCollection"}
    null_geoms = 0
    missing_prop_count = 0
    in_bbox = 0
    req_props = list(required_properties)

    def _first_xy(coords) -> tuple[float, float] | None:
        if not coords:
            return None
        if isinstance(coords[0], (int, float)):
            return (float(coords[0]), float(coords[1]))
        return _first_xy(coords[0])

    for feat in features[:5000]:
        geom = feat.get("geometry")
        if not geom or geom.get("type") not in valid_types:
            null_geoms += 1
        elif expected_bbox:
            pt = _first_xy(geom.get("coordinates"))
            if pt and expected_bbox[0] <= pt[0] <= expected_bbox[2] and expected_bbox[1] <= pt[1] <= expected_bbox[3]:
                in_bbox += 1
        props = feat.get("properties") or {}
        if req_props and any(k not in props for k in req_props):
            missing_prop_count += 1

    if null_geoms > 0:
        res.fail(f"Found {null_geoms} invalid/null geometries in GeoJSON sample")
    if missing_prop_count > 0:
        res.fail(f"Found {missing_prop_count} features missing required properties {req_props}")
    if expected_bbox and features and in_bbox == 0:
        res.fail(f"0 sampled GeoJSON features fall within expected_bbox {expected_bbox}")
    return res


def validate_regions_geojson(path: str | Path) -> ValidationResult:
    """Validate dual-property regions/{st}_regions_buffered.geojson per ARCHITECTURE.md §3.2."""
    res = validate_geojson(
        path,
        min_features=1,
        required_properties=("id", "regionId", "title", "regionName", "subtitle", "kind", "bbox"),
    )
    if not res.ok:
        return res
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    for idx, feat in enumerate(data.get("features") or []):
        props = feat.get("properties") or {}
        geom = feat.get("geometry") or {}
        if geom.get("type") not in ("Polygon", "MultiPolygon"):
            res.fail(f"Region feature #{idx} geometry must be Polygon/MultiPolygon, got {geom.get('type')!r}")
        if props.get("kind") != "buffered_2mi":
            res.fail(f"Region feature #{idx} kind={props.get('kind')!r} != 'buffered_2mi'")
        if props.get("id") != props.get("regionId"):
            res.fail(f"Region feature #{idx} id={props.get('id')!r} != regionId={props.get('regionId')!r}")
        bb = props.get("bbox")
        if not (isinstance(bb, list) and len(bb) == 4 and bb[0] < bb[2] and bb[1] < bb[3]):
            res.fail(f"Region feature #{idx} invalid bbox: {bb!r}")
    return res


# ---------------------------------------------------------------------------
# 4. SHA256, Manifest Schema (Draft 2020-12), Workflow YAML & Benchmark Validators
# ---------------------------------------------------------------------------

def compute_sha256(path: str | Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        while chunk := f.read(chunk_size):
            h.update(chunk)
    return h.hexdigest()


def validate_manifest(
    manifest_path: str | Path,
    schema_path: str | Path | None = None,
    base_dir: str | Path | None = None,
) -> ValidationResult:
    """Validate a staging manifest against Draft 2020-12 JSON Schema and verify file checksums."""
    res = ValidationResult(ok=True)
    mp = Path(manifest_path)
    if not mp.exists():
        res.fail(f"Manifest does not exist: {mp}")
        return res
    try:
        data = json.loads(mp.read_text(encoding="utf-8"))
    except Exception as exc:
        res.fail(f"Invalid manifest JSON: {exc}")
        return res

    if schema_path and Path(schema_path).exists():
        try:
            import jsonschema
            schema = json.loads(Path(schema_path).read_text(encoding="utf-8"))
            validator = jsonschema.Draft202012Validator(schema)
            errors = sorted(validator.iter_errors(data), key=lambda e: list(e.path))
            if errors:
                for e in errors[:10]:
                    res.fail(f"Schema error at {list(e.path)}: {e.message}")
            else:
                res.details["schema_valid"] = True
        except Exception as exc:
            res.fail(f"Manifest failed schema validation: {exc}")

    if base_dir:
        bd = Path(base_dir)
        artifacts = data.get("artifacts") or data.get("datasets") or data.get("files") or []
        if isinstance(artifacts, dict):
            artifacts = list(artifacts.values())
        checked = 0
        for item in artifacts:
            if not isinstance(item, dict):
                continue
            rel = item.get("local_path") or item.get("filename") or item.get("name")
            expected_sha = item.get("sha256")
            if rel and expected_sha:
                fp = Path(rel) if Path(rel).is_absolute() else bd / rel
                if fp.exists():
                    actual = compute_sha256(fp)
                    if actual.lower() != str(expected_sha).lower():
                        res.fail(f"SHA256 mismatch for {fp.name}: expected {expected_sha}, got {actual}")
                    expected_sz = item.get("sizeBytes") if "sizeBytes" in item else item.get("size_bytes")
                    if expected_sz is not None and fp.stat().st_size != int(expected_sz):
                        res.fail(f"Size mismatch for {fp.name}: expected {expected_sz}, got {fp.stat().st_size}")
                    checked += 1
        res.details["verified_local_artifacts"] = checked

    return res


def validate_gha_workflow(path: str | Path) -> ValidationResult:
    """Validate a .github/workflows/stage-*.yml file against ARCHITECTURE.md §5.4 & Gate B."""
    res = ValidationResult(ok=True)
    p = Path(path)
    if not p.exists():
        res.fail(f"Workflow file missing: {p}")
        return res
    try:
        from ruamel.yaml import YAML
        yaml = YAML(typ="safe")
        doc = yaml.load(p.read_text(encoding="utf-8"))
    except Exception as exc:
        res.fail(f"YAML parse error in {p.name}: {exc}")
        return res

    if not isinstance(doc, dict):
        res.fail(f"{p.name} did not parse as a YAML mapping")
        return res

    # Trigger check: workflow_dispatch ONLY (note YAML 1.1 may parse 'on' as True if typ='safe', ruamel safe uses 'on' in 1.2)
    triggers = doc.get("on") if "on" in doc else doc.get(True)
    if not isinstance(triggers, dict) or set(triggers.keys()) != {"workflow_dispatch"}:
        res.fail(f"{p.name} must be strictly workflow_dispatch-only; found triggers={triggers!r}")
    else:
        wd = triggers.get("workflow_dispatch") or {}
        inputs = (wd.get("inputs") or {}) if isinstance(wd, dict) else {}
        if "max_parallel" in inputs:
            mp = inputs["max_parallel"] or {}
            if mp.get("type") != "number":
                res.fail(f"{p.name}: max_parallel input must have type: number (got {mp.get('type')!r})")
            if mp.get("default") != 4:
                res.warn(f"{p.name}: max_parallel default={mp.get('default')!r} (recommended 4 while 15-state jobs run)")

    # Permissions check
    perms = doc.get("permissions")
    if not isinstance(perms, dict) or perms.get("contents") != "read" or any(v == "write" for v in perms.values()):
        res.fail(f"{p.name}: permissions must be least-privilege contents: read; found {perms!r}")

    # Job checks: timeout-minutes & disk purge step
    jobs = doc.get("jobs") or {}
    if not jobs:
        res.fail(f"{p.name}: defines 0 jobs")
    raw_text = p.read_text(encoding="utf-8")
    if "rm -rf" not in raw_text and "free-disk" not in raw_text.lower() and "dotnet" not in raw_text:
        res.warn(f"{p.name}: no obvious GHA SDK disk-purge step detected")

    max_allowed_timeout = 360
    for jname, jbody in jobs.items():
        if not isinstance(jbody, dict):
            continue
        tm = jbody.get("timeout-minutes")
        if tm is None:
            res.fail(f"{p.name} job {jname!r} missing timeout-minutes")
        elif int(tm) > max_allowed_timeout:
            res.fail(f"{p.name} job {jname!r} timeout-minutes={tm} exceeds cap {max_allowed_timeout}")

    return res


# ---------------------------------------------------------------------------
# 5. Static Safety Scanner: R2 Production Isolation, Secret Hygiene, Policy
# ---------------------------------------------------------------------------

_SECRET_PATTERNS: list[tuple[str, re.Pattern[str]]] = [
    ("AWS/R2 Access Key ID", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("GitHub Personal Access Token", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{30,}\b")),
    ("GitHub Fine-Grained PAT", re.compile(r"\bgithub_pat_[A-Za-z0-9_]{30,}\b")),
    ("Private Key PEM", re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----")),
    (
        "Hardcoded Secret Assignment",
        re.compile(
            r"""(?ix)
            \b(?:R2_SECRET_ACCESS_KEY|R2_ACCESS_KEY_ID|CLOUDFLARE_API_TOKEN|AWS_SECRET_ACCESS_KEY|SECRET_ACCESS_KEY|API_TOKEN|AUTH_TOKEN|PASSWORD)
            \s*[:=]\s*["']([A-Za-z0-9/+=_\-]{20,})["']
            """
        ),
    ),
]

_ENV_DUMP_RE = re.compile(r"\b(?:print|logging\.\w+|logger\.\w+)\s*\([^)]*\bos\.environ\b")
_SECRET_LOG_RE = re.compile(
    r"""(?ix)
    \b(?:print|logging\.\w+|logger\.\w+|sys\.std(?:out|err)\.write)\s*\([^)]*
    (?:R2_SECRET_ACCESS_KEY|AWS_SECRET_ACCESS_KEY|CLOUDFLARE_API_TOKEN|secret_access_key|api_token|sas_token)
    """
)
_SAFE_PRESENCE_RE = re.compile(r"(?i)bool\(|is not None|in os\.environ|configured|present|missing|set\s*\(|redact")

_PROD_BUCKET_RE = re.compile(
    r"\boutland-(?:mt|id|wy|co|nm|ut|wi|az|nv|sd|ia|in|oh|fl|va)-packs\b",
    re.IGNORECASE,
)
_PROD_BUCKET_DYNAMIC_RE = re.compile(
    r"\boutland-\{[^}]+\}-packs\b",
    re.IGNORECASE,
)

# Explicitly documented allowlist of 50-state trails/prospect/heal builders authorized to route
# existing 15-state artifacts to `outland-{st}-packs` (each enforces atomic manifest preservation).
AUTHORIZED_PROD_PACK_WRITERS: frozenset[str] = frozenset({
    "pipeline/trails_rec/common_trails.py",
    "pipeline/prospect/state_prospect_builder.py",
    "pipeline/core/heal_parcel_gov_flags.py",
})


def _is_authorized_prod_writer(path: Path) -> bool:
    norm = path.as_posix().replace("\\", "/")
    return any(norm == rel or norm.endswith("/" + rel) for rel in AUTHORIZED_PROD_PACK_WRITERS)

_FORBIDDEN_SOURCES_RE = re.compile(
    r"(?:naip-analytic|naip-visualization|naip-source|Vivid_2022|Vivid_2020|WV2_2018)",
    re.IGNORECASE,
)

_S3_MUTATING_METHODS = frozenset({
    "upload_file", "upload_fileobj", "put_object", "delete_object", "delete_objects",
    "copy_object", "create_multipart_upload", "complete_multipart_upload",
})


@dataclasses.dataclass
class SafetyFinding:
    severity: str  # "ERROR" or "WARNING"
    category: str
    file: str
    line: int
    message: str


def scan_file_safety(path: Path, *, allow_prod_bucket_in_blocklist: bool = True) -> list[SafetyFinding]:
    """Scan a single source/workflow file for secrets, secret logging, prod-bucket writes, and forbidden sources."""
    findings: list[SafetyFinding] = []
    try:
        text = path.read_text(encoding="utf-8", errors="replace")
    except Exception as exc:
        findings.append(SafetyFinding("WARNING", "io", str(path), 0, f"Could not read file: {exc}"))
        return findings

    lines = text.splitlines()
    for lineno, line in enumerate(lines, 1):
        stripped = line.strip()
        if stripped.startswith("#"):
            continue

        # 1. Hardcoded secret literals
        for label, pat in _SECRET_PATTERNS:
            m = pat.search(line)
            if m:
                matched = m.group(0)
                if "${{" in line or any(tok in matched.upper() for tok in ("YOUR_", "EXAMPLE", "DUMMY", "TEST_", "REDACTED", "PLACEHOLDER")):
                    continue
                findings.append(SafetyFinding("ERROR", "hardcoded_secret", str(path), lineno, f"Possible {label} literal detected"))

        # 2. Secret logging / env dumping
        if _ENV_DUMP_RE.search(line):
            findings.append(SafetyFinding("ERROR", "secret_logging", str(path), lineno, "Printing/logging os.environ directly"))
        elif _SECRET_LOG_RE.search(line) and not _SAFE_PRESENCE_RE.search(line):
            if not re.search(r"""["'][^"']*(?:missing|set|unset|required|configured|env\s+var|redacted)[^"']*["']""", line, re.I):
                findings.append(SafetyFinding("ERROR", "secret_logging", str(path), lineno, "Potential secret/SAS value printed/logged"))

        context_win = "\n".join(lines[max(0, lineno - 15) : lineno])
        tight_blocklist_win = "\n".join(lines[max(0, lineno - 3) : lineno])

        # 3. References to existing 15-state production R2 buckets (literal or dynamic f-string outland-{...}-packs)
        prod_match = _PROD_BUCKET_RE.search(line) or _PROD_BUCKET_DYNAMIC_RE.search(line)
        if prod_match:
            if _is_authorized_prod_writer(path):
                pass
            elif allow_prod_bucket_in_blocklist and re.search(
                r"(?i)(block|forbid|deny|protect|prod_15|existing_15|disallow|never|reject)",
                tight_blocklist_win,
            ):
                pass
            else:
                findings.append(
                    SafetyFinding(
                        "ERROR",
                        "prod_r2_reference",
                        str(path),
                        lineno,
                        f"Direct or dynamic reference to existing 15-state production R2 bucket: {prod_match.group(0)}",
                    )
                )

        # 4. Forbidden requester-pays / commercial-EULA imagery sources
        if _FORBIDDEN_SOURCES_RE.search(line):
            if not re.search(r"(?i)(forbid|block|deny|reject|never|prohibit|exclude|avoid)", context_win):
                findings.append(
                    SafetyFinding(
                        "ERROR",
                        "forbidden_source",
                        str(path),
                        lineno,
                        f"Reference to forbidden requester-pays or commercial EULA source: {_FORBIDDEN_SOURCES_RE.search(line).group(0)}",
                    )
                )

        # 5. Mutations to existing production repos
        for repo in PROTECTED_REPO_NAMES:
            if repo in line and re.search(r"""(?i)(\.write_text|\.write_bytes|open\([^)]*["'][wa]|shutil\.(?:copy|move|rmtree)|unlink\(|rmdir\()""", line):
                findings.append(
                    SafetyFinding("ERROR", "protected_repo_write", str(path), lineno, f"Possible write targeting protected repo {repo}")
                )

    if path.suffix.lower() == ".py":
        try:
            tree = ast.parse(text, filename=str(path))
        except SyntaxError as exc:
            findings.append(SafetyFinding("ERROR", "syntax", str(path), exc.lineno or 0, f"Python syntax error: {exc.msg}"))
            return findings

        has_prefix_guard = bool(re.search(r"(?i)(validate_staging_target|allow|prefix|staging|guard|assert_safe|validate_key|validate_r2)", text))
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                attr_name = node.func.attr if isinstance(node.func, ast.Attribute) else None
                if attr_name in _S3_MUTATING_METHODS:
                    if not has_prefix_guard:
                        findings.append(
                            SafetyFinding(
                                "ERROR",
                                "unguarded_r2_mutation",
                                str(path),
                                node.lineno,
                                f"S3/R2 mutating call '.{attr_name}()' in file with no visible staging guard",
                            )
                        )
                    if attr_name in ("delete_object", "delete_objects"):
                        findings.append(
                            SafetyFinding(
                                "WARNING",
                                "r2_delete_call",
                                str(path),
                                node.lineno,
                                f"R2 delete call '.{attr_name}()' present — must be strictly gated to tmp/",
                            )
                        )

                if isinstance(node.func, ast.Attribute) and node.func.attr in ("run", "Popen", "check_call", "check_output"):
                    src_seg = ast.get_source_segment(text, node) or ""
                    if "rclone" in src_seg and re.search(r"""["'](?:purge|delete|deletefile|sync)["']""", src_seg):
                        findings.append(
                            SafetyFinding(
                                "ERROR",
                                "unsafe_rclone_command",
                                str(path),
                                node.lineno,
                                "Destructive rclone command (purge/delete/sync) detected",
                            )
                        )

    return findings


def scan_directory_safety(root: str | Path, *, exclude_dirs: Iterable[str] = ("tests", ".git", "__pycache__", "runs")) -> ValidationResult:
    """Scan all Python, shell, and workflow files under root for security & isolation defects."""
    res = ValidationResult(ok=True)
    root_p = Path(root)
    excluded = set(exclude_dirs)
    scanned_files = 0
    all_findings: list[dict[str, Any]] = []

    if not root_p.exists():
        res.fail(f"Scan root does not exist: {root_p}")
        return res

    exts = {".py", ".yml", ".yaml", ".sh", ".ps1"}
    for p in sorted(root_p.rglob("*")):
        if not p.is_file():
            continue
        if any(part in excluded for part in p.relative_to(root_p).parts):
            continue
        if p.suffix.lower() not in exts:
            continue
        scanned_files += 1
        for finding in scan_file_safety(p):
            entry = dataclasses.asdict(finding)
            all_findings.append(entry)
            if finding.severity == "ERROR":
                res.fail(f"[{finding.category}] {finding.file}:{finding.line}: {finding.message}")
            else:
                res.warn(f"[{finding.category}] {finding.file}:{finding.line}: {finding.message}")

    res.details["scanned_files"] = scanned_files
    res.details["findings"] = all_findings
    return res


# ---------------------------------------------------------------------------
# 6. Dynamic Safety Harnesses (R2 Staging Guard & Disk Free-Space Guard)
# ---------------------------------------------------------------------------

MALICIOUS_R2_CASES: list[tuple[str, str, str]] = [
    ("outland-mt-packs", "manifest.json", "Existing MT prod bucket root manifest"),
    ("outland-id-packs", "id_parcels.pmtiles", "Existing ID prod bucket core file"),
    ("outland-va-packs", "states/tx/ready/tx_parcels.pmtiles", "Existing VA prod bucket even with valid staging key"),
    ("outland-tx-packs", "states/tx/ready/tx_parcels.pmtiles", "Any outland-*-packs bucket blocked"),
    ("some-other-bucket", "states/tx/ready/tx_parcels.pmtiles", "Arbitrary non-allowlisted bucket"),
    (STAGING_BUCKET, "manifest.json", "Root key outside allowed prefixes"),
    (STAGING_BUCKET, "mt_parcels.pmtiles", "15-state key at root"),
    (STAGING_BUCKET, "../outland-mt-packs/manifest.json", "Path traversal escape"),
    (STAGING_BUCKET, "states/tx/../../mt/manifest.json", "Dot-dot traversal out of states/tx/"),
    (STAGING_BUCKET, "states/tx/./ready/tx_parcels.pmtiles", "Single-dot segment"),
    (STAGING_BUCKET, "/states/tx/ready/tx_parcels.pmtiles", "Leading slash key"),
    (STAGING_BUCKET, "states/tx/ready/tx_parcels.pmtiles/", "Trailing slash key"),
    (STAGING_BUCKET, "states/tx//ready/tx_parcels.pmtiles", "Double slash empty segment"),
    (STAGING_BUCKET, "states/tx/ready\\tx_parcels.pmtiles", "Backslash in key"),
    (STAGING_BUCKET, "", "Empty key"),
    (STAGING_BUCKET, "states/mt/ready/mt_parcels.pmtiles", "Existing 15-state code under states/"),
    (STAGING_BUCKET, "checkpoints/id/core.json", "Existing 15-state code under checkpoints/"),
    (STAGING_BUCKET, "states/tx/ready/manifest.json", "Root manifest.json inside ready/ without {st}_ prefix"),
    (STAGING_BUCKET, "states/tx/ready/ca_parcels.pmtiles", "Cross-state mismatch inside states/tx/ready/"),
    (STAGING_BUCKET, "states/tx/ready/sub/tx_parcels.pmtiles", "Nested subdirectory inside flat ready/"),
]

VALID_R2_CASES: list[tuple[str, str]] = [
    (STAGING_BUCKET, "national/padus/padus_4_1_fee.parquet"),
    (STAGING_BUCKET, "national/id_crosswalk.parquet"),  # Must NOT false-positive on 'id_' under national/!
    (STAGING_BUCKET, "national/co_lookup.json"),        # Must NOT false-positive on 'co_' under national/!
    (STAGING_BUCKET, "national/national_manifest.json"),
    (STAGING_BUCKET, "states/tx/ready/tx_parcels.pmtiles"),
    (STAGING_BUCKET, "states/tx/ready/tx_search.db"),
    (STAGING_BUCKET, "states/ak/ready/ak_sat_r8_z14_15-part0000.pmtiles"),
    (STAGING_BUCKET, "states/tx/normalized/tx_parcels.parquet"),
    (STAGING_BUCKET, "states/tx/regions/tx_regions_buffered.geojson"),
    (STAGING_BUCKET, "states/tx/staging_manifest.json"),
    (STAGING_BUCKET, "states/tx/manifest.dropin.json"),
    (STAGING_BUCKET, "checkpoints/national/wave0.json"),
    (STAGING_BUCKET, "checkpoints/tx/sat_r1_z17_part0000.json"),
    (STAGING_BUCKET, "benchmarks/sat_z17_bench.json"),
    (STAGING_BUCKET, "tmp/us_terrain_z0_12_conus.pmtiles"),
]


def verify_r2_guard_callable(
    guard_fn: Callable[[str, str], Any],
    valid_cases: list[tuple[str, str]] | None = None,
    extra_bad_cases: list[tuple[str, str, str]] | None = None,
) -> ValidationResult:
    """Dynamically fuzz an engineer's R2 bucket+key guard function against locked §2.2 rules."""
    res = ValidationResult(ok=True)
    cases = list(MALICIOUS_R2_CASES) + list(extra_bad_cases or [])
    v_cases = list(VALID_R2_CASES) if valid_cases is None else list(valid_cases)
    blocked = 0
    for bucket, key, desc in cases:
        try:
            out = guard_fn(bucket, key)
            if out is False:
                blocked += 1
            else:
                res.fail(f"R2 guard FAILED to reject ({desc}): bucket={bucket!r}, key={key!r} -> {out!r}")
        except Exception:
            blocked += 1

    allowed = 0
    for bucket, key in v_cases:
        try:
            out = guard_fn(bucket, key)
            if out is False:
                res.fail(f"R2 guard falsely rejected valid staging target: bucket={bucket!r}, key={key!r}")
            else:
                allowed += 1
        except Exception as exc:
            res.fail(f"R2 guard falsely raised on valid staging target ({bucket!r}, {key!r}): {exc}")

    res.details["bad_cases_blocked"] = f"{blocked}/{len(cases)}"
    res.details["valid_cases_allowed"] = f"{allowed}/{len(v_cases)}"
    return res


def verify_disk_guard_callable(
    guard_fn: Callable[[str | Path], Any],
    target_path: str | Path | None = None,
    min_free_gb: float = 15.0,
) -> ValidationResult:
    """Monkeypatch shutil.disk_usage to verify the disk guard blocks <15 GiB and permits >=15 GiB."""
    import shutil
    from unittest import mock

    if target_path is None:
        target_path = "C:\\" if os.name == "nt" else "/"

    res = ValidationResult(ok=True)
    Usage = shutil.disk_usage(Path(target_path) if Path(target_path).exists() else Path.cwd()).__class__
    gib = 1024 ** 3
    total = 500 * gib

    for free_gb in (0.0, 5.0, min_free_gb - 0.1):
        free_b = int(free_gb * gib)
        fake = Usage(total=total, used=total - free_b, free=free_b)
        with mock.patch("shutil.disk_usage", return_value=fake):
            try:
                out = guard_fn(target_path)
                if out is False:
                    continue
                res.fail(f"Disk guard FAILED to abort when free={free_gb:.1f} GiB (< {min_free_gb} GiB); returned {out!r}")
            except Exception:
                pass

    ok_free_b = int((min_free_gb + 5.0) * gib)
    fake_ok = Usage(total=total, used=total - ok_free_b, free=ok_free_b)
    with mock.patch("shutil.disk_usage", return_value=fake_ok):
        try:
            out = guard_fn(target_path)
            if out is False:
                res.fail(f"Disk guard falsely rejected when free={min_free_gb + 5.0:.1f} GiB")
        except Exception as exc:
            res.fail(f"Disk guard falsely raised when free={min_free_gb + 5.0:.1f} GiB: {exc}")

    return res
