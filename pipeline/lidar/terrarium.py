"""Terrarium RGB lossless terrain encoding, decoding, direct PMTiles v3 writer, and validator.

Matches Outland Maps' client decoding in engine.html byte-for-byte:
    elevation_m = R * 256.0 + G + B / 256.0 - 32768.0
    q = clamp(round((elevation_m + 32768.0) * 256.0), 0, 0xFFFFFF)
    R = (q >> 16) & 0xFF
    G = (q >> 8) & 0xFF
    B = q & 0xFF

CRITICAL: Terrarium RGB tiles MUST be compressed losslessly (`VP8L` lossless WebP
or PNG) at 512x512 pixels to match MapLibre tileSize=512 and engine.html's
512px bare-earth MDOW LiDAR renderer. Lossy WebP (`VP8 `) corrupts R/G carry bits.
"""

from __future__ import annotations

import io
import math
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import numpy as np
from PIL import Image
from pmtiles.reader import MmapSource, Reader
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter

from .geo import tile_bbox_ll

TERRARIUM_OFFSET = 32768.0
# Strict US vertical sanity bounds (Badwater Basin -86m to Denali 6190m + margin)
DEFAULT_MIN_ELEV_M = -100.0
DEFAULT_MAX_ELEV_M = 6250.0


@dataclass(frozen=True)
class ElevationValidationReport:
    """Summary of elevation array sanity checks."""

    valid: bool
    total_pixels: int
    valid_pixels: int
    nodata_fraction: float
    min_m: Optional[float]
    max_m: Optional[float]
    mean_m: Optional[float]
    reason: str = "ok"


def is_lossless_webp(tile_bytes: bytes) -> bool:
    """Return True iff bytes are a valid RIFF/WEBP container using lossless VP8L bitstream."""
    if len(tile_bytes) < 16 or tile_bytes[:4] != b"RIFF" or tile_bytes[8:12] != b"WEBP":
        return False
    fourcc = tile_bytes[12:16]
    if fourcc == b"VP8L":
        return True
    if fourcc == b"VP8X":
        # Extended WebP container: scan sub-chunks for VP8L and reject VP8 (lossy)
        pos = 12
        limit = min(len(tile_bytes), 4096)
        found_vp8l = False
        while pos + 8 <= limit:
            tag = tile_bytes[pos:pos + 4]
            chunk_len = struct.unpack_from("<I", tile_bytes, pos + 4)[0]
            if tag == b"VP8L":
                found_vp8l = True
            elif tag == b"VP8 ":
                return False
            pos += 8 + chunk_len + (chunk_len & 1)
        return found_vp8l
    return False


def is_png_bytes(tile_bytes: bytes) -> bool:
    return len(tile_bytes) >= 8 and tile_bytes[:8] == b"\x89PNG\r\n\x1a\n"


def validate_elevation_grid(
    elev_m: np.ndarray,
    nodata: Optional[float] = None,
    min_valid_m: float = DEFAULT_MIN_ELEV_M,
    max_valid_m: float = DEFAULT_MAX_ELEV_M,
    max_nodata_fraction: float = 0.999,
) -> ElevationValidationReport:
    """Validate an elevation raster (meters) for NoData, NaN/Inf, and US physical bounds."""
    arr = np.asarray(elev_m, dtype=np.float64)
    total = int(arr.size)
    if total == 0:
        return ElevationValidationReport(
            valid=False,
            total_pixels=0,
            valid_pixels=0,
            nodata_fraction=1.0,
            min_m=None,
            max_m=None,
            mean_m=None,
            reason="empty_array",
        )

    mask = np.isfinite(arr)
    if nodata is not None and np.isfinite(nodata):
        mask &= ~np.isclose(arr, float(nodata), rtol=0.0, atol=1e-4)
    # Catch unmasked USGS/GDAL/Terrarium nodata sentinels (-9999, -32768, -999999)
    mask &= arr > -9000.0
    mask &= arr < 1e5

    valid_vals = arr[mask]
    valid_count = int(valid_vals.size)
    nodata_frac = 1.0 - (valid_count / total)

    if valid_count == 0:
        return ElevationValidationReport(
            valid=False,
            total_pixels=total,
            valid_pixels=0,
            nodata_fraction=1.0,
            min_m=None,
            max_m=None,
            mean_m=None,
            reason="all_nodata",
        )

    vmin = float(np.min(valid_vals))
    vmax = float(np.max(valid_vals))
    vmean = float(np.mean(valid_vals))

    if nodata_frac > max_nodata_fraction:
        return ElevationValidationReport(
            valid=False,
            total_pixels=total,
            valid_pixels=valid_count,
            nodata_fraction=nodata_frac,
            min_m=vmin,
            max_m=vmax,
            mean_m=vmean,
            reason=f"excessive_nodata:{nodata_frac:.4f}",
        )

    if vmin < min_valid_m or vmax > max_valid_m:
        return ElevationValidationReport(
            valid=False,
            total_pixels=total,
            valid_pixels=valid_count,
            nodata_fraction=nodata_frac,
            min_m=vmin,
            max_m=vmax,
            mean_m=vmean,
            reason=f"elevation_out_of_bounds:[{vmin:.2f},{vmax:.2f}]",
        )

    return ElevationValidationReport(
        valid=True,
        total_pixels=total,
        valid_pixels=valid_count,
        nodata_fraction=nodata_frac,
        min_m=vmin,
        max_m=vmax,
        mean_m=vmean,
        reason="ok",
    )


def encode_terrarium_rgb(
    elev_m: np.ndarray,
    nodata: Optional[float] = None,
    nodata_fill_m: float = 0.0,
) -> np.ndarray:
    """Encode a 2D float elevation array (meters) into an (H, W, 3) uint8 Terrarium RGB array."""
    arr = np.asarray(elev_m, dtype=np.float64)
    if arr.ndim != 2:
        raise ValueError(f"Expected 2D elevation array, got shape {arr.shape}")

    clean = arr.copy()
    bad = ~np.isfinite(clean)
    if nodata is not None and np.isfinite(nodata):
        bad |= np.isclose(clean, float(nodata), rtol=0.0, atol=1e-4)
    bad |= (clean <= -9000.0) | (clean >= 1e5)
    if np.any(bad):
        clean[bad] = float(nodata_fill_m)

    q = np.rint((clean + TERRARIUM_OFFSET) * 256.0)
    q = np.clip(q, 0.0, float(0xFFFFFF)).astype(np.uint32)

    rgb = np.empty((arr.shape[0], arr.shape[1], 3), dtype=np.uint8)
    rgb[..., 0] = (q >> 16) & 0xFF
    rgb[..., 1] = (q >> 8) & 0xFF
    rgb[..., 2] = q & 0xFF
    return rgb


def decode_terrarium_rgb(rgb: np.ndarray) -> np.ndarray:
    """Decode an (H, W, 3|4) uint8 Terrarium RGB(A) array back to float32 elevation in meters."""
    arr = np.asarray(rgb)
    if arr.ndim != 3 or arr.shape[2] < 3:
        raise ValueError(f"Expected (H, W, 3+) array, got shape {arr.shape}")
    r = arr[..., 0].astype(np.float64)
    g = arr[..., 1].astype(np.float64)
    b = arr[..., 2].astype(np.float64)
    return (r * 256.0 + g + b / 256.0 - TERRARIUM_OFFSET).astype(np.float32)


def encode_terrarium_webp(
    elev_m: np.ndarray,
    nodata: Optional[float] = None,
    nodata_fill_m: float = 0.0,
    method: int = 4,
) -> bytes:
    """Encode elevation meters into lossless WebP (VP8L) Terrarium bytes."""
    rgb = encode_terrarium_rgb(elev_m, nodata=nodata, nodata_fill_m=nodata_fill_m)
    img = Image.fromarray(rgb, mode="RGB")
    buf = io.BytesIO()
    img.save(buf, format="WEBP", lossless=True, quality=100, method=method)
    raw = buf.getvalue()
    if not is_lossless_webp(raw):
        raise RuntimeError("Pillow produced non-VP8L WebP for Terrarium tile — refusing lossy DEM")
    return raw


def encode_terrarium_png(
    elev_m: np.ndarray,
    nodata: Optional[float] = None,
    nodata_fill_m: float = 0.0,
    compress_level: int = 6,
) -> bytes:
    """Encode elevation meters into lossless PNG Terrarium bytes."""
    rgb = encode_terrarium_rgb(elev_m, nodata=nodata, nodata_fill_m=nodata_fill_m)
    img = Image.fromarray(rgb, mode="RGB")
    buf = io.BytesIO()
    img.save(buf, format="PNG", compress_level=compress_level)
    return buf.getvalue()


def decode_terrarium_bytes(tile_bytes: bytes) -> np.ndarray:
    """Decode lossless WebP (VP8L) or PNG Terrarium tile bytes to a 2D float32 meter array."""
    with Image.open(io.BytesIO(tile_bytes)) as img:
        rgb = np.asarray(img.convert("RGB"), dtype=np.uint8)
    return decode_terrarium_rgb(rgb)


# ---------------------------------------------------------------------------
# Direct Hilbert-Clustered PMTiles v3 Writer (Zero SQLite .mbtiles!)
# ---------------------------------------------------------------------------

class DirectTerrariumPMTilesWriter:
    """Streams Hilbert-sorted Terrarium WebP/PNG tiles directly to PMTiles v3.

    Computes tight geographic header bounds and zoom range from actual written
    tiles so `engine.html` `headerCoversTile()` skips non-overlapping archives in O(1).
    """

    def __init__(
        self,
        out_path: Path | str,
        *,
        name: str,
        attribution: str = "USGS 3DEP / Mapterhorn",
        tile_type: TileType = TileType.WEBP,
        encoding: str = "terrarium",
    ) -> None:
        self.out_path = Path(out_path)
        self.name = name
        self.attribution = attribution
        self.tile_type = tile_type
        self.encoding = encoding
        self._fh: Any = None
        self._writer: Optional[PMTilesWriter] = None
        self._last_tileid: int = -1
        self.tile_count: int = 0
        self.total_tile_bytes: int = 0
        self.min_zoom: int = 99
        self.max_zoom: int = -1
        self.min_lon: float = 180.0
        self.min_lat: float = 90.0
        self.max_lon: float = -180.0
        self.max_lat: float = -90.0
        # Track tight bounds per zoom so low overview tiles (e.g. z0/0/0) never blow up header bbox
        self._zoom_bounds: dict[int, list[float]] = {}
        self._zoom_lon_bins: dict[int, dict[int, list[float]]] = {}
        self.header_summary: dict[str, Any] = {}

    def __enter__(self) -> "DirectTerrariumPMTilesWriter":
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = self.out_path.open("wb")
        self._writer = PMTilesWriter(self._fh)
        return self

    def write_tile_by_id(self, tileid: int, z: int, x: int, y: int, data: bytes) -> None:
        """Write a tile in strictly ascending Hilbert tileid order (for clustered=True)."""
        if self._writer is None:
            raise RuntimeError("DirectTerrariumPMTilesWriter is not open")
        if tileid <= self._last_tileid:
            raise ValueError(
                f"Tiles must be written in strictly increasing Hilbert tileid order "
                f"({tileid} <= {self._last_tileid}) for clustered=True PMTiles v3"
            )
        if not data:
            return
        self._writer.write_tile(tileid, data)
        self._last_tileid = tileid
        self.tile_count += 1
        self.total_tile_bytes += len(data)
        if z < self.min_zoom:
            self.min_zoom = z
        if z > self.max_zoom:
            self.max_zoom = z
        w, s, e, n = tile_bbox_ll(z, x, y)
        zb = self._zoom_bounds.get(z)
        if zb is None:
            self._zoom_bounds[z] = [w, s, e, n]
        else:
            if w < zb[0]:
                zb[0] = w
            if s < zb[1]:
                zb[1] = s
            if e > zb[2]:
                zb[2] = e
            if n > zb[3]:
                zb[3] = n
        if w < self.min_lon:
            self.min_lon = w
        if s < self.min_lat:
            self.min_lat = s
        if e > self.max_lon:
            self.max_lon = e
        if n > self.max_lat:
            self.max_lat = n
        mid_lon = 0.5 * (w + e)
        bkey = max(-180, min(179, int(math.floor(mid_lon))))
        bins = self._zoom_lon_bins.setdefault(z, {})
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

    @staticmethod
    def _compute_shortest_arc_lon(lon_bins: dict[int, list[float]]) -> tuple[float, float, float]:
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
        # PMTiles v3 / go-pmtiles verify requires min_lon_e7 < max_lon_e7 (positive area)
        return (-180.0, 180.0, center_lon)

    def write_tile(self, z: int, x: int, y: int, data: bytes) -> None:
        self.write_tile_by_id(zxy_to_tileid(z, x, y), z, x, y, data)

    def finalize(self) -> dict[str, Any]:
        if self._writer is None or self._fh is None:
            return self.header_summary
        try:
            if self.tile_count == 0:
                self._fh.close()
                self._fh = None
                self._writer = None
                self.out_path.unlink(missing_ok=True)
                return {"tile_count": 0}

            # Use tightest geographic bounds from max_zoom tiles (so z0/0/0 never inflates state bbox to world)
            tb = self._zoom_bounds.get(self.max_zoom, [self.min_lon, self.min_lat, self.max_lon, self.max_lat])
            lon_bins = self._zoom_lon_bins.get(self.max_zoom)
            if lon_bins:
                min_lon, max_lon, center_lon = self._compute_shortest_arc_lon(lon_bins)
            else:
                min_lon = max(-180.0, tb[0])
                max_lon = min(180.0, tb[2])
                center_lon = 0.5 * (min_lon + max_lon)
            min_lat = max(-85.0511287, tb[1])
            max_lat = min(85.0511287, tb[3])
            center_lat = 0.5 * (min_lat + max_lat)
            center_zoom = self.min_zoom

            fmt_str = "webp" if self.tile_type == TileType.WEBP else "png"
            header = {
                "tile_type": self.tile_type,
                "tile_compression": Compression.NONE,
                "min_zoom": self.min_zoom,
                "max_zoom": self.max_zoom,
                "min_lon_e7": int(round(min_lon * 1e7)),
                "min_lat_e7": int(round(min_lat * 1e7)),
                "max_lon_e7": int(round(max_lon * 1e7)),
                "max_lat_e7": int(round(max_lat * 1e7)),
                "center_zoom": center_zoom,
                "center_lon_e7": int(round(center_lon * 1e7)),
                "center_lat_e7": int(round(center_lat * 1e7)),
            }
            metadata = {
                "name": self.name,
                "format": fmt_str,
                "type": "baselayer",
                "encoding": self.encoding,
                "bounds": f"{min_lon:.6f},{min_lat:.6f},{max_lon:.6f},{max_lat:.6f}",
                "minzoom": str(self.min_zoom),
                "maxzoom": str(self.max_zoom),
                "attribution": self.attribution,
            }
            self._writer.finalize(header, metadata)
            self._fh.flush()
            self.header_summary = {
                "tile_count": self.tile_count,
                "min_zoom": self.min_zoom,
                "max_zoom": self.max_zoom,
                "bbox": [round(min_lon, 6), round(min_lat, 6), round(max_lon, 6), round(max_lat, 6)],
                "tile_type": fmt_str,
                "file_size": self.out_path.stat().st_size,
            }
            return self.header_summary
        finally:
            if self._fh is not None:
                self._fh.close()
                self._fh = None
            self._writer = None

    def __exit__(self, exc_type, exc, tb) -> None:
        if exc_type is not None:
            if self._fh is not None:
                self._fh.close()
                self._fh = None
            self._writer = None
            self.out_path.unlink(missing_ok=True)
        else:
            self.finalize()


# ---------------------------------------------------------------------------
# PMTiles v3 Binary Header + Lossless VP8L Terrarium Payload Verifier
# ---------------------------------------------------------------------------

def verify_terrarium_pmtiles(
    path: Path | str,
    *,
    vertical_datum: str = "NAVD88",
    min_elev_m: float = DEFAULT_MIN_ELEV_M,
    max_elev_m: float = DEFAULT_MAX_ELEV_M,
    sample_limit: int = 16,
    require_512px: bool = True,
) -> dict[str, Any]:
    """Independently verify a Terrarium PMTiles v3 archive and return ElevationStats + header info.

    Checks:
      1. PMTiles v3 magic bytes, version == 3, clustered == True, tile_compression == NONE.
      2. tile_type == WEBP (with VP8L lossless bitstream!) or PNG.
      3. Samples up to `sample_limit` real tiles across the archive, decodes Terrarium meters,
         enforces 512x512 dimensions, `-100m <= elev_m <= 6250m`, and zero unmasked NoData cliffs.
    """
    p = Path(path)
    if not p.exists() or p.stat().st_size < 127:
        raise ValueError(f"PMTiles file missing or <127 bytes: {p}")

    with p.open("rb") as hdr_fh:
        raw_hdr = hdr_fh.read(127)
    if raw_hdr[:7] != b"PMTiles" or raw_hdr[7] != 3:
        raise ValueError(f"Invalid PMTiles v3 header in {p.name}: magic={raw_hdr[:7]!r} ver={raw_hdr[7]}")

    clustered = bool(raw_hdr[96])
    internal_comp = raw_hdr[97]
    tile_comp = raw_hdr[98]
    tile_type = raw_hdr[99]
    if not clustered:
        raise ValueError(f"PMTiles archive {p.name} is not Hilbert-clustered (clustered=0)")
    if tile_comp != 1:
        raise ValueError(f"PMTiles terrain archive {p.name} must have tile_compression=none (1), got {tile_comp}")
    if tile_type not in (2, 4):
        raise ValueError(f"PMTiles terrain archive {p.name} must be webp (4) or png (2), got {tile_type}")

    with p.open("rb") as fh:
        src = MmapSource(fh)
        reader = Reader(src)
        hdr = reader.header()
        meta = reader.metadata()

        # Collect tile samples prioritizing max_zoom tiles (accurate local state/block elevations,
        # avoiding global z0..z4 overview tiles that include Mount Everest / global ocean trenches).
        from pmtiles.reader import all_tiles

        max_z = int(hdr.get("max_zoom", 0))
        local_z_floor = max(6, max_z - 1) if max_z >= 6 else 0
        high_z_tiles: list[tuple[int, int, int, bytes]] = []
        fallback_tiles: list[tuple[int, int, int, bytes]] = []
        total_tiles = 0
        stride = max(1, int(hdr.get("addressed_tiles_count", 1)) // max(1, sample_limit * 2))
        for idx, ((z, x, y), tile_data) in enumerate(all_tiles(src)):
            total_tiles += 1
            if z >= local_z_floor:
                if len(high_z_tiles) < sample_limit and (idx % stride == 0 or len(high_z_tiles) < 4):
                    high_z_tiles.append((z, x, y, tile_data))
            elif len(fallback_tiles) < 3:
                fallback_tiles.append((z, x, y, tile_data))
        sampled = high_z_tiles if high_z_tiles else fallback_tiles

    if total_tiles == 0 or not sampled:
        raise ValueError(f"PMTiles archive {p.name} contains 0 tiles")

    global_min = float("inf")
    global_max = float("-inf")
    total_px = 0
    nodata_px = 0
    tile_pixels_seen: set[int] = set()
    encoding_name = "terrarium_rgb_lossless_webp" if tile_type == 4 else "terrarium_rgb_png"

    for z, x, y, payload in sampled:
        if tile_type == 4:
            if not is_lossless_webp(payload):
                raise ValueError(
                    f"Tile {z}/{x}/{y} in {p.name} is NOT lossless VP8L WebP! "
                    "Lossy WebP corrupts Terrarium RGB elevation."
                )
        elif tile_type == 2:
            if not is_png_bytes(payload):
                raise ValueError(f"Tile {z}/{x}/{y} in {p.name} lacks PNG magic")

        with Image.open(io.BytesIO(payload)) as im:
            w, h = im.size
            if w != h:
                raise ValueError(f"Non-square terrain tile {z}/{x}/{y}: {w}x{h}")
            if require_512px and w != 512:
                raise ValueError(f"Terrain tile {z}/{x}/{y} is {w}x{h}, expected 512x512")
            tile_pixels_seen.add(w)
            rgb = np.asarray(im.convert("RGB"), dtype=np.uint8)

        elev = decode_terrarium_rgb(rgb)
        rep = validate_elevation_grid(
            elev,
            min_valid_m=min_elev_m,
            max_valid_m=max_elev_m,
            max_nodata_fraction=0.05,
        )
        if not rep.valid:
            raise ValueError(f"Tile {z}/{x}/{y} failed elevation QA in {p.name}: {rep.reason}")
        assert rep.min_m is not None and rep.max_m is not None
        if rep.min_m < global_min:
            global_min = rep.min_m
        if rep.max_m > global_max:
            global_max = rep.max_m
        total_px += rep.total_pixels
        nodata_px += (rep.total_pixels - rep.valid_pixels)

    bbox = [
        round(hdr["min_lon_e7"] / 1e7, 6),
        round(hdr["min_lat_e7"] / 1e7, 6),
        round(hdr["max_lon_e7"] / 1e7, 6),
        round(hdr["max_lat_e7"] / 1e7, 6),
    ]
    elevation_stats = {
        "minMeters": round(global_min, 2),
        "maxMeters": round(global_max, 2),
        "encoding": encoding_name,
        "tilePixels": max(tile_pixels_seen) if tile_pixels_seen else 512,
        "verticalDatum": vertical_datum,
        "noDataPixelPct": round(100.0 * nodata_px / max(1, total_px), 4),
    }
    return {
        "valid": True,
        "file_size": p.stat().st_size,
        "tile_count": total_tiles,
        "sampled_tiles": len(sampled),
        "min_zoom": int(hdr["min_zoom"]),
        "max_zoom": int(hdr["max_zoom"]),
        "bbox": bbox,
        "clustered": clustered,
        "internal_compression": internal_comp,
        "tile_compression": tile_comp,
        "tile_type": tile_type,
        "metadata": meta,
        "elevation_stats": elevation_stats,
    }
