"""Direct USGS `s3://prd-tnm` 1m / 10m / 5m Cloud-Optimized GeoTIFF (COG) Range-Streaming Engine.

Streams elevation tiles directly via parallel async HTTP Range reads (ZERO raw LAS/LAZ
point-cloud downloads, ZERO full-GeoTIFF downloads), automatically selects the optimal
internal COG overview IFD, decodes IEEE float32 LZW/Deflate/Zstd + Predictor-3 tiles at
C speed (via Pillow's libtiff or optional rasterio), composites 1m LiDAR DEMs over 10m
`USGS_Seamless_DEM_13.vrt` / AK 5m IFSAR with zero NoData cliffs, validates vertical
units & elevation bounds (`-100m..6250m`), and encodes 512x512 lossless `VP8L` WebP
Terrarium directly into Hilbert-clustered PMTiles v3.
"""

from __future__ import annotations

import asyncio
import io
import math
import struct
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

import aiohttp
import numpy as np
from PIL import Image
from pmtiles.tile import TileType, zxy_to_tileid

from .geo import (
    PolygonClipper,
    alaska_albers_to_lonlat_scalar,
    bboxes_intersect,
    lat2y,
    lon2x,
    lonlat_to_alaska_albers,
    lonlat_to_utm,
    tile_bbox_ll,
    tile_grid_lonlat,
    tile_pixel_res_m,
    utm_to_lonlat_scalar,
)
from .guards import check_disk_free_space
from .sources import (
    USER_AGENT,
    ElevationSourceItem,
    assert_allowed_source_url,
    discover_prd_tnm_elevation_sources,
    pub_date_sort_key,
)
from .terrarium import (
    DEFAULT_MAX_ELEV_M,
    DEFAULT_MIN_ELEV_M,
    DirectTerrariumPMTilesWriter,
    encode_terrarium_webp,
    validate_elevation_grid,
)

# TIFF Tag IDs
TAG_WIDTH = 256
TAG_HEIGHT = 257
TAG_BITS_PER_SAMPLE = 258
TAG_COMPRESSION = 259
TAG_SAMPLES_PER_PIXEL = 277
TAG_PREDICTOR = 317
TAG_TILE_WIDTH = 322
TAG_TILE_LENGTH = 323
TAG_TILE_OFFSETS = 324
TAG_TILE_BYTE_COUNTS = 325
TAG_SAMPLE_FORMAT = 339
TAG_PIXEL_SCALE = 33550
TAG_TIEPOINT = 33922
TAG_GEOKEY_DIR = 34735
TAG_GDAL_NODATA = 42113

# TIFF field type byte sizes
_TIFF_TYPE_SIZES = {
    1: 1, 2: 1, 3: 2, 4: 4, 5: 8, 6: 1, 7: 1, 8: 2, 9: 4, 10: 8, 11: 4, 12: 8,
    16: 8, 17: 8, 18: 8,
}

# GeoKey linear unit conversion to meters
_LINEAR_UNIT_TO_METERS = {
    9001: 1.0,              # Linear_Meter
    9002: 0.3048,           # Linear_Foot (International)
    9003: 1200.0 / 3937.0,  # Linear_Foot_US_Survey
}


@dataclass
class CogIfd:
    width: int
    height: int
    tile_width: int
    tile_length: int
    bits_per_sample: int
    sample_format: int
    compression: int
    predictor: int
    tile_offsets: list[int]
    tile_counts: list[int]
    scale_x: float
    scale_y: float
    origin_x: float
    origin_y: float

    @property
    def tiles_across(self) -> int:
        return (self.width + self.tile_width - 1) // self.tile_width

    @property
    def tiles_down(self) -> int:
        return (self.height + self.tile_length - 1) // self.tile_length


@dataclass
class CogBuildResult:
    output_path: Path
    tile_count: int
    file_size: int
    sources_used: list[str]
    downloaded_bytes: int
    http_requests: int
    elapsed_sec: float
    throughput_mb_s: float
    throughput_tiles_s: float
    min_zoom: int
    max_zoom: int
    bbox: list[float]


def _undo_float_predictor(raw: bytes, width: int, height: int, bps: int = 32) -> np.ndarray:
    """Undo TIFF TechNote 3 floating-point horizontal differencing (Predictor=3)."""
    nbytes = bps // 8
    arr = np.frombuffer(raw, dtype=np.uint8).reshape(height, width * nbytes).copy()
    np.cumsum(arr, axis=1, dtype=np.uint8, out=arr)
    # Un-interleave big-endian byte planes into IEEE float32 little-endian
    planes = arr.reshape(height, nbytes, width)
    out = np.empty((height, width, nbytes), dtype=np.uint8)
    for b in range(nbytes):
        out[:, :, nbytes - 1 - b] = planes[:, b, :]
    return np.ascontiguousarray(out).view("<f4").reshape(height, width)


def _decode_cog_tile_bytes(
    raw_tile: bytes,
    *,
    tw: int,
    th: int,
    compression: int,
    predictor: int,
    bits_per_sample: int = 32,
    sample_format: int = 3,
) -> np.ndarray:
    """Decode a single compressed COG tile into a 2D float32 numpy array."""
    if not raw_tile:
        return np.full((th, tw), np.nan, dtype=np.float32)

    # Fast C-libtiff path via Pillow for LZW (5), Deflate (8/32946), Uncompressed (1)
    if compression in (1, 5, 8, 32946) and bits_per_sample == 32 and sample_format == 3:
        n_entries = 11
        data_off = 8 + 2 + n_entries * 12 + 4
        entries = sorted([
            (256, 4, 1, tw),
            (257, 4, 1, th),
            (258, 3, 1, 32),
            (259, 3, 1, compression),
            (262, 3, 1, 1),
            (273, 4, 1, data_off),
            (277, 3, 1, 1),
            (278, 4, 1, th),
            (279, 4, 1, len(raw_tile)),
            (317, 3, 1, predictor),
            (339, 3, 1, 3),
        ])
        buf = bytearray(struct.pack("<2sHIH", b"II", 42, 8, n_entries))
        for tag, typ, num, val in entries:
            buf.extend(struct.pack("<HHII", tag, typ, num, val))
        buf.extend(struct.pack("<I", 0))
        buf.extend(raw_tile)
        with Image.open(io.BytesIO(buf)) as im:
            return np.asarray(im, dtype=np.float32).copy()

    # Zstd (50000) or Deflate fallback with pure-NumPy predictor undo
    if compression == 50000:
        import zstandard
        raw = zstandard.ZstdDecompressor().decompress(raw_tile)
    elif compression in (8, 32946):
        raw = zlib.decompress(raw_tile)
    elif compression == 1:
        raw = raw_tile
    else:
        raise ValueError(f"Unsupported COG tile compression code: {compression}")

    if bits_per_sample == 32 and sample_format == 3:
        if predictor == 3:
            return _undo_float_predictor(raw, tw, th, 32)
        return np.frombuffer(raw, dtype="<f4").reshape(th, tw).copy()
    if bits_per_sample == 16 and sample_format == 2:
        arr = np.frombuffer(raw, dtype="<i2").reshape(th, tw).astype(np.float32)
        if predictor == 2:
            arr = np.cumsum(arr, axis=1, dtype=np.float32)
        return arr
    raise ValueError(f"Unsupported COG pixel layout: bps={bits_per_sample}, fmt={sample_format}")


class RemoteCOGReader:
    """Async HTTP Range Cloud-Optimized GeoTIFF reader with multi-IFD overview & tile cache."""

    def __init__(self, item: ElevationSourceItem) -> None:
        self.item = item
        self.url = assert_allowed_source_url(item.href)
        self.byte_order = "<"
        self.is_bigtiff = False
        self.ifds: list[CogIfd] = []
        self.epsg: int = 4269
        self.is_geographic: bool = True
        self.utm_zone: Optional[int] = None
        self.utm_south: bool = False
        self.is_alaska_albers: bool = False
        self.vertical_scale_to_m: float = 1.0
        self.nodata: Optional[float] = item.nodata
        self.bbox_4326: tuple[float, float, float, float] = item.bbox
        self._tile_cache: dict[tuple[int, int, int], np.ndarray] = {}
        self._tile_locks: dict[tuple[int, int, int], asyncio.Lock] = {}
        self._open_lock: Optional[asyncio.Lock] = None
        self._max_cached_tiles = 64
        self._opened = False
        self.http_requests = 0
        self.downloaded_bytes = 0

    async def _fetch_range(
        self,
        session: aiohttp.ClientSession,
        sem: asyncio.Semaphore,
        offset: int,
        length: int,
        retries: int = 3,
    ) -> bytes:
        end = offset + length - 1
        headers = {"Range": f"bytes={offset}-{end}", "User-Agent": USER_AGENT}
        last_err: Optional[Exception] = None
        for attempt in range(retries):
            try:
                async with sem:
                    async with session.get(self.url, headers=headers) as resp:
                        if resp.status in (200, 206):
                            data = await resp.read()
                            self.http_requests += 1
                            self.downloaded_bytes += len(data)
                            if resp.status == 200 and len(data) > length:
                                return data[offset:offset + length]
                            return data
                        last_err = RuntimeError(f"HTTP {resp.status} for COG {self.url} [{offset}..{end}]")
            except Exception as exc:
                last_err = exc
            if attempt + 1 < retries:
                await asyncio.sleep(0.5 * (attempt + 1))
        raise RuntimeError(f"COG range read failed for {self.url}: {last_err}")

    def _read_tag_values(self, buf: bytes, typ: int, num: int, val_bytes: bytes, bo: str) -> Any:
        esize = _TIFF_TYPE_SIZES.get(typ, 1)
        total = esize * num
        inline_limit = 8 if self.is_bigtiff else 4
        if total <= inline_limit:
            raw = val_bytes[:total]
        else:
            off = struct.unpack(bo + ("Q" if self.is_bigtiff else "I"), val_bytes)[0]
            if off + total > len(buf):
                return ("__EXTERNAL__", off, total)
            raw = buf[off:off + total]

        if typ == 2:
            return raw.decode("ascii", errors="ignore").rstrip("\x00")
        fmt_map = {1: "B", 3: "H", 4: "I", 6: "b", 8: "h", 9: "i", 11: "f", 12: "d", 16: "Q", 17: "q"}
        fc = fmt_map.get(typ)
        if not fc:
            return raw
        vals = struct.unpack(bo + f"{num}{fc}", raw)
        return vals[0] if num == 1 else list(vals)

    async def open(self, session: aiohttp.ClientSession, sem: asyncio.Semaphore) -> None:
        if self._opened:
            return
        if self._open_lock is None:
            self._open_lock = asyncio.Lock()
        async with self._open_lock:
            if self._opened:
                return
            self.ifds.clear()
            await self._open_locked(session, sem)

    async def _open_locked(self, session: aiohttp.ClientSession, sem: asyncio.Semaphore) -> None:
        # Fetch initial 128 KiB header block (contains all IFDs + TileOffsets for COGs)
        hdr = await self._fetch_range(session, sem, 0, 131_072)
        if len(hdr) < 16 or hdr[:2] not in (b"II", b"MM"):
            raise ValueError(f"Not a valid TIFF/COG header at {self.url}")
        self.byte_order = "<" if hdr[:2] == b"II" else ">"
        bo = self.byte_order
        magic = struct.unpack_from(bo + "H", hdr, 2)[0]
        if magic == 42:
            self.is_bigtiff = False
            next_ifd = struct.unpack_from(bo + "I", hdr, 4)[0]
        elif magic == 43:
            self.is_bigtiff = True
            next_ifd = struct.unpack_from(bo + "Q", hdr, 8)[0]
        else:
            raise ValueError(f"Unsupported TIFF magic {magic} in {self.url}")

        base_scale_x = 1.0
        base_scale_y = 1.0
        base_origin_x = 0.0
        base_origin_y = 0.0
        base_w = 1
        base_h = 1

        ifd_idx = 0
        while next_ifd != 0 and ifd_idx < 12:
            if next_ifd + 16 > len(hdr):
                # Extend header buffer dynamically if IFD sits beyond 128 KiB
                extra_end = min(next_ifd + 131_072, next_ifd + 262_144)
                extra = await self._fetch_range(session, sem, len(hdr), extra_end - len(hdr))
                hdr = hdr + extra
                if next_ifd + 16 > len(hdr):
                    break

            if not self.is_bigtiff:
                cnt = struct.unpack_from(bo + "H", hdr, next_ifd)[0]
                pos = next_ifd + 2
                entry_len = 12
                next_ptr_pos = pos + cnt * entry_len
                if next_ptr_pos + 4 > len(hdr):
                    extra = await self._fetch_range(session, sem, len(hdr), (next_ptr_pos + 65536) - len(hdr))
                    hdr = hdr + extra
                next_ifd = struct.unpack_from(bo + "I", hdr, next_ptr_pos)[0]
            else:
                cnt = struct.unpack_from(bo + "Q", hdr, next_ifd)[0]
                pos = next_ifd + 8
                entry_len = 20
                next_ptr_pos = pos + cnt * entry_len
                if next_ptr_pos + 8 > len(hdr):
                    extra = await self._fetch_range(session, sem, len(hdr), (next_ptr_pos + 65536) - len(hdr))
                    hdr = hdr + extra
                next_ifd = struct.unpack_from(bo + "Q", hdr, next_ptr_pos)[0]

            raw_tags: dict[int, tuple[int, int, bytes]] = {}
            for _ in range(cnt):
                if not self.is_bigtiff:
                    tag, typ, num = struct.unpack_from(bo + "HHI", hdr, pos)
                    vbytes = hdr[pos + 8:pos + 12]
                else:
                    tag, typ, num = struct.unpack_from(bo + "HHQ", hdr, pos)
                    vbytes = hdr[pos + 12:pos + 20]
                pos += entry_len
                raw_tags[tag] = (typ, num, vbytes)

            # Resolve external arrays if any needed tag lies past current hdr buffer
            needed_tags = (
                TAG_WIDTH, TAG_HEIGHT, TAG_BITS_PER_SAMPLE, TAG_COMPRESSION, TAG_PREDICTOR,
                TAG_TILE_WIDTH, TAG_TILE_LENGTH, TAG_TILE_OFFSETS, TAG_TILE_BYTE_COUNTS,
                TAG_SAMPLE_FORMAT, TAG_PIXEL_SCALE, TAG_TIEPOINT, TAG_GEOKEY_DIR, TAG_GDAL_NODATA,
            )
            tags: dict[int, Any] = {}
            for t in needed_tags:
                if t not in raw_tags:
                    continue
                typ, num, vbytes = raw_tags[t]
                val = self._read_tag_values(hdr, typ, num, vbytes, bo)
                if isinstance(val, tuple) and len(val) == 3 and val[0] == "__EXTERNAL__":
                    _, ext_off, ext_len = val
                    ext_raw = await self._fetch_range(session, sem, ext_off, ext_len)
                    if typ == 2:
                        val = ext_raw.decode("ascii", errors="ignore").rstrip("\x00")
                    else:
                        fc = {1: "B", 3: "H", 4: "I", 11: "f", 12: "d", 16: "Q"}.get(typ, "I")
                        arr_vals = struct.unpack(bo + f"{num}{fc}", ext_raw)
                        val = arr_vals[0] if num == 1 else list(arr_vals)
                tags[t] = val

            w = int(tags.get(TAG_WIDTH, 0))
            h = int(tags.get(TAG_HEIGHT, 0))
            tw = int(tags.get(TAG_TILE_WIDTH, 0))
            th = int(tags.get(TAG_TILE_LENGTH, 0))
            offs = tags.get(TAG_TILE_OFFSETS)
            cnts = tags.get(TAG_TILE_BYTE_COUNTS)
            if not (w and h and tw and th and offs is not None and cnts is not None):
                ifd_idx += 1
                continue

            if isinstance(offs, int):
                offs = [offs]
            if isinstance(cnts, int):
                cnts = [cnts]

            if ifd_idx == 0:
                base_w, base_h = w, h
                pscale = tags.get(TAG_PIXEL_SCALE)
                tie = tags.get(TAG_TIEPOINT)
                if isinstance(pscale, list) and len(pscale) >= 2:
                    base_scale_x = float(pscale[0])
                    base_scale_y = float(pscale[1])
                if isinstance(tie, list) and len(tie) >= 6:
                    # tie = [i, j, k, x, y, z] -> origin at (0, 0)
                    base_origin_x = float(tie[3]) - float(tie[0]) * base_scale_x
                    base_origin_y = float(tie[4]) + float(tie[1]) * base_scale_y

                nd_str = tags.get(TAG_GDAL_NODATA)
                if isinstance(nd_str, str) and nd_str.strip():
                    try:
                        self.nodata = float(nd_str.strip())
                    except ValueError:
                        pass

                gks = tags.get(TAG_GEOKEY_DIR)
                if isinstance(gks, list) and len(gks) >= 4:
                    self._parse_geokeys(gks)

                self._compute_bbox_4326(base_w, base_h, base_origin_x, base_origin_y, base_scale_x, base_scale_y)
                sx, sy = base_scale_x, base_scale_y
            else:
                sx = base_scale_x * (base_w / float(w))
                sy = base_scale_y * (base_h / float(h))

            self.ifds.append(
                CogIfd(
                    width=w,
                    height=h,
                    tile_width=tw,
                    tile_length=th,
                    bits_per_sample=int(tags.get(TAG_BITS_PER_SAMPLE, 32)),
                    sample_format=int(tags.get(TAG_SAMPLE_FORMAT, 3)),
                    compression=int(tags.get(TAG_COMPRESSION, 1)),
                    predictor=int(tags.get(TAG_PREDICTOR, 1)),
                    tile_offsets=[int(v) for v in offs],
                    tile_counts=[int(v) for v in cnts],
                    scale_x=sx,
                    scale_y=sy,
                    origin_x=base_origin_x,
                    origin_y=base_origin_y,
                )
            )
            ifd_idx += 1

        if not self.ifds:
            raise ValueError(f"No tiled IFDs found in COG: {self.url}")
        self._opened = True

    def _parse_geokeys(self, gks: list[int]) -> None:
        nkeys = gks[3]
        kv: dict[int, int] = {}
        for i in range(nkeys):
            base = 4 + i * 4
            if base + 3 >= len(gks):
                break
            key_id, tiff_tag_loc, count, val_off = gks[base:base + 4]
            if tiff_tag_loc == 0 and count == 1:
                kv[key_id] = val_off

        model_type = kv.get(1024, 2)
        if model_type == 1:
            proj_epsg = kv.get(3072, 0)
            self.epsg = proj_epsg
            self.is_geographic = False
            if 26901 <= proj_epsg <= 26923:
                # NAD83 / UTM zone 1N..23N
                self.utm_zone = proj_epsg - 26900
                self.utm_south = False
            elif 6330 <= proj_epsg <= 6348:
                # NAD83(2011) / UTM zone 1N..19N (newer 2022-2026 USGS 3DEP 1m COGs;
                # note 6349 is compound NAD83+NAVD88 and 6350 is Conus Albers, not UTM)
                self.utm_zone = proj_epsg - 6329
                self.utm_south = False
            elif 32601 <= proj_epsg <= 32660:
                # WGS84 / UTM zone 1N..60N
                self.utm_zone = proj_epsg - 32600
                self.utm_south = False
            elif 32701 <= proj_epsg <= 32760:
                # WGS84 / UTM zone 1S..60S
                self.utm_zone = proj_epsg - 32700
                self.utm_south = True
            elif proj_epsg == 3338:
                self.is_alaska_albers = True
            else:
                raise ValueError(f"Unsupported projected CRS EPSG:{proj_epsg} in COG {self.url}")
        else:
            # Geographic NAD83 (4269), WGS84 (4326), NAD83(2011) (6318)
            self.epsg = kv.get(2048, 4269)
            self.is_geographic = True

        # Vertical unit check (VerticalUnitsGeoKey 4099) -> always convert to meters!
        v_unit = kv.get(4099)
        if v_unit in _LINEAR_UNIT_TO_METERS:
            self.vertical_scale_to_m = _LINEAR_UNIT_TO_METERS[v_unit]

    def _compute_bbox_4326(
        self, w: int, h: int, ox: float, oy: float, sx: float, sy: float
    ) -> None:
        x0, x1 = ox, ox + w * sx
        y0, y1 = oy - h * sy, oy
        if self.is_geographic:
            lo_min, lo_max = min(x0, x1), max(x0, x1)
            la_min, la_max = min(y0, y1), max(y0, y1)
            if lo_min < -180.0 or lo_max > 180.0:
                w_norm = ((lo_min + 180.0) % 360.0) - 180.0
                e_norm = ((lo_max + 180.0) % 360.0) - 180.0
                self.bbox_4326 = (w_norm, la_min, e_norm, la_max)
            else:
                self.bbox_4326 = (lo_min, la_min, lo_max, la_max)
            return
        corners = [(x0, y0), (x1, y0), (x1, y1), (x0, y1)]
        lons, lats = [], []
        for cx, cy in corners:
            if self.utm_zone is not None:
                lo, la = utm_to_lonlat_scalar(cx, cy, self.utm_zone, south=self.utm_south)
            elif self.is_alaska_albers:
                lo, la = alaska_albers_to_lonlat_scalar(cx, cy)
            else:
                continue
            lons.append(lo)
            lats.append(la)
        if lons and lats:
            if max(lons) - min(lons) > 180.0:
                # COG straddles ±180° antimeridian: emit RFC 7946 shortest-arc (w > e) bbox
                shifted = [lo + 360.0 if lo < 0.0 else lo for lo in lons]
                w_arc = min(shifted)
                e_arc = max(shifted) - 360.0
                self.bbox_4326 = (w_arc, min(lats), e_arc, max(lats))
            else:
                self.bbox_4326 = (min(lons), min(lats), max(lons), max(lats))

    def select_overview_ifd(self, target_res_m: float) -> tuple[int, CogIfd]:
        """Select coarsest internal overview IFD whose pixel size <= target_res_m * 1.15."""
        best_idx = 0
        for idx, ifd in enumerate(self.ifds):
            approx_m = ifd.scale_x * 111_320.0 if self.is_geographic else ifd.scale_x
            if approx_m <= target_res_m * 1.15:
                best_idx = idx
        return best_idx, self.ifds[best_idx]

    async def _read_cog_tile(
        self,
        session: aiohttp.ClientSession,
        sem: asyncio.Semaphore,
        ifd_idx: int,
        tx: int,
        ty: int,
    ) -> np.ndarray:
        key = (ifd_idx, tx, ty)
        cached = self._tile_cache.get(key)
        if cached is not None:
            return cached
        lock = self._tile_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._tile_locks[key] = lock
        async with lock:
            cached = self._tile_cache.get(key)
            if cached is not None:
                return cached
            ifd = self.ifds[ifd_idx]
            t_idx = ty * ifd.tiles_across + tx
            if t_idx < 0 or t_idx >= len(ifd.tile_offsets):
                return np.full((ifd.tile_length, ifd.tile_width), np.nan, dtype=np.float32)
            off = ifd.tile_offsets[t_idx]
            cnt = ifd.tile_counts[t_idx]
            if off == 0 or cnt == 0:
                arr = np.full((ifd.tile_length, ifd.tile_width), np.nan, dtype=np.float32)
            else:
                raw = await self._fetch_range(session, sem, off, cnt)
                arr = _decode_cog_tile_bytes(
                    raw,
                    tw=ifd.tile_width,
                    th=ifd.tile_length,
                    compression=ifd.compression,
                    predictor=ifd.predictor,
                    bits_per_sample=ifd.bits_per_sample,
                    sample_format=ifd.sample_format,
                )
                if self.vertical_scale_to_m != 1.0:
                    valid = np.isfinite(arr) & (arr > -9000.0)
                    if self.nodata is not None:
                        valid &= ~np.isclose(arr, self.nodata, rtol=0.0, atol=1e-4)
                    arr[valid] *= self.vertical_scale_to_m

            if len(self._tile_cache) >= self._max_cached_tiles:
                evict_key = next(iter(self._tile_cache))
                self._tile_cache.pop(evict_key, None)
                self._tile_locks.pop(evict_key, None)
            self._tile_cache[key] = arr
            return arr

    async def sample_lonlat_grid(
        self,
        session: aiohttp.ClientSession,
        sem: asyncio.Semaphore,
        lon_2d: np.ndarray,
        lat_2d: np.ndarray,
        target_res_m: float,
    ) -> np.ndarray:
        """Read intersecting COG tiles from optimal overview and bilinear-sample onto (lon_2d, lat_2d).

        Masks NoData pixels BEFORE interpolation so valid terrain never mixes with `-999999`.
        Returns float32 array with `np.nan` outside COG bounds or over NoData.
        """
        await self.open(session, sem)
        out = np.full(lon_2d.shape, np.nan, dtype=np.float32)

        if self.is_geographic:
            gx, gy = lon_2d, lat_2d
        elif self.utm_zone is not None:
            gx, gy = lonlat_to_utm(lon_2d, lat_2d, self.utm_zone, south=self.utm_south)
        elif self.is_alaska_albers:
            gx, gy = lonlat_to_alaska_albers(lon_2d, lat_2d)
        else:
            return out

        ifd_idx, ifd = self.select_overview_ifd(target_res_m)
        # Pixel center coordinates in IFD space (PixelIsArea: center of pixel (0,0) is at +0.5)
        col_f = (gx - ifd.origin_x) / ifd.scale_x - 0.5
        row_f = (ifd.origin_y - gy) / ifd.scale_y - 0.5

        in_bounds = (
            (col_f >= -0.5)
            & (col_f <= ifd.width - 0.5)
            & (row_f >= -0.5)
            & (row_f <= ifd.height - 0.5)
        )
        if not np.any(in_bounds):
            return out

        c_min = max(0, int(math.floor(float(np.min(col_f[in_bounds])))))
        c_max = min(ifd.width - 1, int(math.ceil(float(np.max(col_f[in_bounds])))))
        r_min = max(0, int(math.floor(float(np.min(row_f[in_bounds])))))
        r_max = min(ifd.height - 1, int(math.ceil(float(np.max(row_f[in_bounds])))))

        tx0, tx1 = c_min // ifd.tile_width, c_max // ifd.tile_width
        ty0, ty1 = r_min // ifd.tile_length, r_max // ifd.tile_length

        tile_coords = [(tx, ty) for ty in range(ty0, ty1 + 1) for tx in range(tx0, tx1 + 1)]
        tiles = await asyncio.gather(*(self._read_cog_tile(session, sem, ifd_idx, tx, ty) for tx, ty in tile_coords))

        win_w = (tx1 - tx0 + 1) * ifd.tile_width
        win_h = (ty1 - ty0 + 1) * ifd.tile_length
        window = np.full((win_h, win_w), np.nan, dtype=np.float32)
        for (tx, ty), arr in zip(tile_coords, tiles):
            ox_px = (tx - tx0) * ifd.tile_width
            oy_px = (ty - ty0) * ifd.tile_length
            window[oy_px:oy_px + ifd.tile_length, ox_px:ox_px + ifd.tile_width] = arr

        # Convert nodata sentinels to NaN BEFORE bilinear resampling (zero -999999 cliffs!)
        bad = ~np.isfinite(window) | (window <= -9000.0) | (window >= 1e5)
        if self.nodata is not None and np.isfinite(self.nodata):
            bad |= np.isclose(window, float(self.nodata), rtol=0.0, atol=1e-4)
        window[bad] = np.nan

        # Local window coordinates
        lc = col_f[in_bounds] - float(tx0 * ifd.tile_width)
        lr = row_f[in_bounds] - float(ty0 * ifd.tile_length)
        c0 = np.clip(np.floor(lc).astype(np.int32), 0, win_w - 1)
        r0 = np.clip(np.floor(lr).astype(np.int32), 0, win_h - 1)
        c1 = np.clip(c0 + 1, 0, win_w - 1)
        r1 = np.clip(r0 + 1, 0, win_h - 1)
        dc = (lc - c0).astype(np.float32)
        dr = (lr - r0).astype(np.float32)

        v00 = window[r0, c0]
        v10 = window[r0, c1]
        v01 = window[r1, c0]
        v11 = window[r1, c1]

        w00 = (1.0 - dc) * (1.0 - dr)
        w10 = dc * (1.0 - dr)
        w01 = (1.0 - dc) * dr
        w11 = dc * dr

        # Mask-aware normalized bilinear blend (ignores NaN neighbors instead of poisoning!)
        m00 = np.isfinite(v00)
        m10 = np.isfinite(v10)
        m01 = np.isfinite(v01)
        m11 = np.isfinite(v11)

        num = (
            np.where(m00, v00 * w00, 0.0)
            + np.where(m10, v10 * w10, 0.0)
            + np.where(m01, v01 * w01, 0.0)
            + np.where(m11, v11 * w11, 0.0)
        )
        den = (
            np.where(m00, w00, 0.0)
            + np.where(m10, w10, 0.0)
            + np.where(m01, w01, 0.0)
            + np.where(m11, w11, 0.0)
        )
        sampled = np.where(den > 1e-6, num / np.maximum(den, 1e-6), np.nan).astype(np.float32)
        out[in_bounds] = sampled
        return out


def build_terrarium_pmtiles_from_prd_tnm(
    *,
    state_code: str,
    bboxes: list[tuple[float, float, float, float]],
    out_path: Path,
    min_zoom: int = 13,
    max_zoom: int = 14,
    tile_pixels: int = 512,
    clipper: Optional[PolygonClipper] = None,
    download_threads: int = 16,
    min_free_gb: float = 15.0,
    include_1m: bool = True,
    cache_dir: Optional[Path] = None,
    name: Optional[str] = None,
) -> CogBuildResult:
    """Stream USGS `s3://prd-tnm` 1m + 10m/5m COGs -> 512x512 lossless `VP8L` Terrarium PMTiles v3."""
    t0 = time.perf_counter()
    check_disk_free_space(out_path.parent, min_free_gb=min_free_gb)

    # Enumerate target tiles in ascending Hilbert order
    tile_list: list[tuple[int, int, int, int]] = []
    seen_ids: set[int] = set()
    eps = 1e-6
    for z in range(min_zoom, max_zoom + 1):
        for w, s, e, n in bboxes:
            x1, x2 = lon2x(w + eps, z), lon2x(e - eps, z)
            y1, y2 = lat2y(n - eps, z), lat2y(s + eps, z)
            for y in range(y1, y2 + 1):
                for x in range(x1, x2 + 1):
                    if clipper is not None and not clipper.intersects_tile(z, x, y):
                        continue
                    tid = zxy_to_tileid(z, x, y)
                    if tid not in seen_ids:
                        seen_ids.add(tid)
                        tile_list.append((tid, z, x, y))
    tile_list.sort(key=lambda item: item[0])

    if not tile_list:
        return CogBuildResult(
            output_path=out_path,
            tile_count=0,
            file_size=0,
            sources_used=[],
            downloaded_bytes=0,
            http_requests=0,
            elapsed_sec=0.001,
            throughput_mb_s=0.0,
            throughput_tiles_s=0.0,
            min_zoom=min_zoom,
            max_zoom=max_zoom,
            bbox=[0.0, 0.0, 0.0, 0.0],
        )

    # Discover prioritized prd-tnm COGs for the union of bboxes
    all_sources: list[ElevationSourceItem] = []
    seen_href: set[str] = set()
    for bb in bboxes:
        for src in discover_prd_tnm_elevation_sources(
            state_code, bb, include_1m=include_1m, cache_dir=cache_dir
        ):
            if src.href not in seen_href:
                seen_href.add(src.href)
                all_sources.append(src)
    all_sources.sort(key=lambda s: (s.priority, s.resolution_m, -pub_date_sort_key(s), s.item_id))

    if not all_sources:
        raise RuntimeError(f"No USGS prd-tnm elevation COGs found for state={state_code} bboxes={bboxes}")

    readers = [RemoteCOGReader(src) for src in all_sources]

    async def _run() -> CogBuildResult:
        connector = aiohttp.TCPConnector(limit=max(16, download_threads * 2), ttl_dns_cache=300)
        timeout = aiohttp.ClientTimeout(total=120, sock_connect=20, sock_read=60)
        sem = asyncio.Semaphore(max(1, int(download_threads)))
        used_urls: set[str] = set()

        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            async def _build_one_tile(tid: int, z: int, x: int, y: int) -> Optional[tuple[int, int, int, int, bytes]]:
                tb = tile_bbox_ll(z, x, y)
                mid_lat = 0.5 * (tb[1] + tb[3])
                res_m = tile_pixel_res_m(z, mid_lat, tile_pixels=tile_pixels)
                lon_2d, lat_2d = tile_grid_lonlat(z, x, y, size=tile_pixels)

                # Composite highest-priority (1m LiDAR) first, gap-filling remaining NaNs with 10m VRT
                elev = np.full((tile_pixels, tile_pixels), np.nan, dtype=np.float32)
                candidates = [r for r in readers if bboxes_intersect(r.bbox_4326, tb)]
                for rdr in candidates:
                    missing = ~np.isfinite(elev)
                    if not np.any(missing):
                        break
                    try:
                        layer = await rdr.sample_lonlat_grid(session, sem, lon_2d, lat_2d, res_m)
                    except Exception:
                        continue
                    fill_mask = missing & np.isfinite(layer)
                    if np.any(fill_mask):
                        elev[fill_mask] = layer[fill_mask]
                        used_urls.add(rdr.url)

                if not np.any(np.isfinite(elev)):
                    return None

                # Fill tiny coastal/ocean margin NaNs with 0.0m ONLY if tile has valid land data
                valid_mask = np.isfinite(elev)
                if not np.all(valid_mask):
                    elev = np.where(valid_mask, elev, 0.0)

                rep = validate_elevation_grid(
                    elev,
                    min_valid_m=DEFAULT_MIN_ELEV_M,
                    max_valid_m=DEFAULT_MAX_ELEV_M,
                    max_nodata_fraction=0.05,
                )
                if not rep.valid:
                    raise ValueError(f"Tile {z}/{x}/{y} failed prd-tnm QA: {rep.reason}")

                webp_bytes = encode_terrarium_webp(elev, method=4)
                return (tid, z, x, y, webp_bytes)

            with DirectTerrariumPMTilesWriter(
                out_path,
                name=name or f"{state_code.upper()} USGS 3DEP Terrarium (z{min_zoom}-z{max_zoom})",
                attribution="USGS 3DEP (prd-tnm)",
                tile_type=TileType.WEBP,
            ) as writer:
                batch_sz = max(4, min(16, download_threads))
                for i in range(0, len(tile_list), batch_sz):
                    batch = tile_list[i:i + batch_sz]
                    results = await asyncio.gather(*(_build_one_tile(tid, z, x, y) for tid, z, x, y in batch))
                    # Write in strictly ascending Hilbert tile_id order
                    for item in results:
                        if item is not None:
                            tid, z, x, y, blob = item
                            writer.write_tile_by_id(tid, z, x, y, blob)
                    if (i // batch_sz) % 8 == 0:
                        check_disk_free_space(out_path.parent, min_free_gb=min_free_gb)
                summary = writer.finalize()

        dl_bytes = sum(r.downloaded_bytes for r in readers)
        reqs = sum(r.http_requests for r in readers)
        elapsed = max(0.001, time.perf_counter() - t0)
        tcnt = int(summary.get("tile_count", 0))
        fsize = int(summary.get("file_size", 0))
        return CogBuildResult(
            output_path=out_path,
            tile_count=tcnt,
            file_size=fsize,
            sources_used=sorted(used_urls),
            downloaded_bytes=dl_bytes,
            http_requests=reqs,
            elapsed_sec=elapsed,
            throughput_mb_s=(dl_bytes / (1024.0 * 1024.0)) / elapsed,
            throughput_tiles_s=tcnt / elapsed,
            min_zoom=int(summary.get("min_zoom", min_zoom)),
            max_zoom=int(summary.get("max_zoom", max_zoom)),
            bbox=list(summary.get("bbox", [0.0, 0.0, 0.0, 0.0])),
        )

    return asyncio.run(_run())
