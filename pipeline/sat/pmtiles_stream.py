"""Direct Hilbert-clustered Streaming PMTiles v3 Writer & Pure-Python Verifier.

Eliminates the legacy SQLite `.mbtiles` -> `pmtiles convert` 2x disk bloat and 3 extra
full-file read passes (`audit_sat_lidar.md` §2.2 Bottleneck #6 & `ARCHITECTURE.md` §3.3):
  - Streams encoded WebP tiles directly into per-zoom temporary binary buckets.
  - Preserves strict Hilbert `tile_id` clustering (`clustered = 1`) even across multi-zoom
    pyramids (`z0-13`, `z14-16`) or out-of-order concurrent worker completions.
  - Supports durable intra-part resumable journaling (`.partial/` directory) so interrupted
    builds resume at the exact last committed super-tile with zero duplicate fetches.
  - Computes inline streaming SHA-256 while writing the final atomic `.pmtiles` file.
  - Computes exact tight header bounds `[minLon, minLat, maxLon, maxLat]` from actual
    written tiles so `engine.html`'s `headerCoversTile()` skips non-overlapping parts in O(1).
"""

from __future__ import annotations

import dataclasses
import gzip
import hashlib
import io
import json
import math
import os
import shutil
import struct
import subprocess
import tempfile
from pathlib import Path
from typing import Any

from pmtiles.reader import MmapSource, Reader
from pmtiles.tile import (
    Compression,
    Entry,
    TileType,
    serialize_header,
    tileid_to_zxy,
    zxy_to_tileid,
)
from pmtiles.writer import optimize_directories

from pipeline.sat.guards import MIN_FREE_DISK_GIB, enforce_disk_floor, safe_unlink

HALF_WM: float = 20037508.342789244
_COPY_BUF_BYTES: int = 4 * 1024 * 1024


def lon2x(lon: float, z: int) -> int:
    """Convert WGS84 longitude to Web Mercator slippy tile X."""
    n = 1 << z
    clamped = max(-180.0, min(180.0 - 1e-12, float(lon)))
    return max(0, min(n - 1, int(math.floor(((clamped + 180.0) / 360.0) * n))))


def lat2y(lat: float, z: int) -> int:
    """Convert WGS84 latitude to Web Mercator slippy tile Y (XYZ, north=0)."""
    n = 1 << z
    clamped = max(-85.05112878, min(85.05112878, float(lat)))
    rad = math.radians(clamped)
    val = (1.0 - math.log(math.tan(rad) + 1.0 / math.cos(rad)) / math.pi) / 2.0 * n
    return max(0, min(n - 1, int(math.floor(val))))


def tile_bbox_ll(z: int, x: int, y: int) -> tuple[float, float, float, float]:
    """Return WGS84 (west, south, east, north) bounds of slippy XYZ tile (z, x, y)."""
    n = float(1 << z)
    w = (x / n) * 360.0 - 180.0
    e = ((x + 1) / n) * 360.0 - 180.0
    no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n))))
    so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n))))
    return (w, so, e, no)


def tile_bbox_wm(z: int, x: int, y: int) -> tuple[float, float, float, float]:
    """Return EPSG:3857 (xmin, ymin, xmax, ymax) meters of slippy XYZ tile (z, x, y)."""
    span = (2.0 * HALF_WM) / float(1 << z)
    xmin = -HALF_WM + x * span
    xmax = xmin + span
    ymax = HALF_WM - y * span
    ymin = ymax - span
    return (xmin, ymin, xmax, ymax)


def zxy_to_tileid_vec(z: int, xs, ys):
    """Vectorized NumPy implementation bit-for-bit identical to `pmtiles.tile.zxy_to_tileid`."""
    import numpy as np

    acc = sum((1 << tz) * (1 << tz) for tz in range(z))
    x = np.asarray(xs, dtype=np.int64).copy()
    y = np.asarray(ys, dtype=np.int64).copy()
    d = np.zeros_like(x, dtype=np.int64)
    s = 1 << (z - 1) if z > 0 else 0
    while s > 0:
        rx = ((x & s) > 0).astype(np.int64)
        ry = ((y & s) > 0).astype(np.int64)
        d += (s * s) * ((3 * rx) ^ ry)
        m_ry0 = ry == 0
        m_flip = m_ry0 & (rx == 1)
        x[m_flip] = (s - 1) - x[m_flip]
        y[m_flip] = (s - 1) - y[m_flip]
        tmp = x[m_ry0].copy()
        x[m_ry0] = y[m_ry0]
        y[m_ry0] = tmp
        s >>= 1
    return d + acc


@dataclasses.dataclass
class PMTilesWriteResult:
    """Summary returned by `DirectPMTilesWriter.finalize()`."""

    path: Path
    size_bytes: int
    sha256: str
    tile_count: int
    unique_tile_count: int
    min_zoom: int
    max_zoom: int
    bbox: list[float]
    clustered: bool


class _ZoomBucket:
    """Sequential binary tile stream for a single zoom level."""

    def __init__(self, zoom: int, path: Path, *, resume: bool = False) -> None:
        self.zoom = zoom
        self.path = path
        mode = "r+b" if (resume and path.exists()) else "w+b"
        self.fp = path.open(mode)
        self.entries: list[tuple[int, int, int]] = []  # (tile_id, local_offset, length)
        self.offset: int = 0
        self.sorted_in_order: bool = True
        self._last_tid: int = -1
        self._seen_ids: set[int] = set()
        self.has_duplicates: bool = False
        # Only dedup tiny uniform tiles (<= 2 KiB) to avoid multi-GB RAM bloat on unique WebP imagery.
        self._small_dedup: dict[bytes, tuple[int, int]] = {}

    def restore_entries(self, entries: list[tuple[int, int, int]], offset: int) -> None:
        """Restore committed entries from a resume journal and truncate any torn tail bytes."""
        self.fp.truncate(offset)
        self.fp.seek(offset)
        self.offset = offset
        self.entries = []
        self._seen_ids.clear()
        self._last_tid = -1
        self.sorted_in_order = True
        self.has_duplicates = False
        for tid, off, length in entries:
            if tid in self._seen_ids:
                self.has_duplicates = True
            self._seen_ids.add(tid)
            if tid < self._last_tid:
                self.sorted_in_order = False
            self._last_tid = tid
            self.entries.append((tid, off, length))

    def append(self, tile_id: int, data: bytes) -> tuple[int, int]:
        """Append tile payload and return (local_offset, length)."""
        if tile_id in self._seen_ids:
            self.has_duplicates = True
        else:
            self._seen_ids.add(tile_id)
        if tile_id < self._last_tid:
            self.sorted_in_order = False
        self._last_tid = tile_id

        length = len(data)
        if length <= 2048 and len(self._small_dedup) < 4096:
            digest = hashlib.blake2b(data, digest_size=16).digest()
            hit = self._small_dedup.get(digest)
            if hit is not None and hit[1] == length:
                self.entries.append((tile_id, hit[0], length))
                return hit
            off = self.offset
            self.fp.write(data)
            self.offset += length
            self._small_dedup[digest] = (off, length)
            self.entries.append((tile_id, off, length))
            return (off, length)

        off = self.offset
        self.fp.write(data)
        self.offset += length
        self.entries.append((tile_id, off, length))
        return (off, length)

    def read_at(self, local_off: int, length: int) -> bytes:
        """Read a previously written tile payload without disturbing the append file pointer."""
        self.fp.flush()
        self.fp.seek(local_off)
        try:
            data = self.fp.read(length)
        finally:
            self.fp.seek(self.offset)
        if len(data) != length:
            raise IOError(
                f"Short read in z{self.zoom} bucket at offset={local_off}: "
                f"expected {length} bytes, got {len(data)}"
            )
        return data

    def flush(self) -> None:
        self.fp.flush()

    def close(self) -> None:
        try:
            self.fp.close()
        except OSError:
            pass


class DirectPMTilesWriter:
    """Streaming, Hilbert-clustered PMTiles v3 writer with zero SQLite `.mbtiles` dependency.

    Usage:
        with DirectPMTilesWriter(out_path, tile_type=TileType.WEBP, min_free_gb=15.0) as w:
            w.write_tile(17, x, y, webp_bytes)
            result = w.finalize(metadata={"name": "...", "format": "webp", ...})
    """

    def __init__(
        self,
        out_path: str | Path,
        *,
        tile_type: TileType = TileType.WEBP,
        tile_compression: Compression = Compression.NONE,
        temp_dir: str | Path | None = None,
        resume_dir: str | Path | None = None,
        min_free_gb: float = MIN_FREE_DISK_GIB,
    ) -> None:
        self.out_path = Path(out_path).resolve()
        self.out_path.parent.mkdir(parents=True, exist_ok=True)
        self.tile_type = tile_type
        self.tile_compression = tile_compression
        self.min_free_gb = float(min_free_gb)

        self._owns_temp_dir = resume_dir is None
        if resume_dir is not None:
            self._work_dir = Path(resume_dir).resolve()
            self._work_dir.mkdir(parents=True, exist_ok=True)
        else:
            parent = Path(temp_dir).resolve() if temp_dir else self.out_path.parent
            parent.mkdir(parents=True, exist_ok=True)
            enforce_disk_floor(parent, min_free_gb=self.min_free_gb)
            self._work_dir = Path(tempfile.mkdtemp(prefix=f".pmt_stream_{self.out_path.stem}_", dir=str(parent)))

        self._buckets: dict[int, _ZoomBucket] = {}
        self._tile_count: int = 0
        self._bytes_written: int = 0
        self._last_disk_check_bytes: int = 0
        self._zoom_bounds: dict[int, list[float]] = {}
        self._zoom_lon_bins: dict[int, dict[int, list[float]]] = {}
        self._finalized: bool = False
        self._closed: bool = False

        # Optional durable journal for intra-part resume-after-interrupt
        self._journal_path: Path | None = (self._work_dir / "journal.jsonl") if resume_dir is not None else None
        self._completed_units: set[int] = set()
        if self._journal_path is not None and self._journal_path.exists():
            self._load_resume_journal()

    def _bucket(self, zoom: int, *, resume: bool = False) -> _ZoomBucket:
        b = self._buckets.get(zoom)
        if b is None:
            b = _ZoomBucket(zoom, self._work_dir / f"z{zoom:02d}.tiles.bin", resume=resume)
            self._buckets[zoom] = b
        return b

    @property
    def completed_units(self) -> set[int]:
        """Set of durable super-tile/unit indices restored from the resume journal."""
        return self._completed_units

    @property
    def tile_count(self) -> int:
        return self._tile_count

    def _update_bounds(self, z: int, x: int, y: int) -> None:
        w, s, e, n = tile_bbox_ll(z, x, y)
        bb = self._zoom_bounds.get(z)
        if bb is None:
            self._zoom_bounds[z] = [w, s, e, n]
        else:
            if w < bb[0]:
                bb[0] = w
            if s < bb[1]:
                bb[1] = s
            if e > bb[2]:
                bb[2] = e
            if n > bb[3]:
                bb[3] = n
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
        """Compute PMTiles-valid `(min_lon, max_lon, center_lon)` from 1-deg longitude bins.

        When tiles straddle ±180°, emits `(-180.0, 180.0)` so `min_lon_e7 < max_lon_e7`
        passes `go-pmtiles verify`, while keeping mainland-weighted `center_lon`.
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

    def _load_resume_journal(self) -> None:
        """Restore committed super-tiles/tiles from a previous interrupted run."""
        assert self._journal_path is not None
        per_zoom_entries: dict[int, list[tuple[int, int, int]]] = {}
        per_zoom_end: dict[int, int] = {}
        valid_lines: list[str] = []

        with self._journal_path.open("r", encoding="utf-8") as f:
            for raw in f:
                s = raw.strip()
                if not s:
                    continue
                try:
                    rec = json.loads(s)
                except json.JSONDecodeError:
                    # Truncated last line after crash/SIGINT — stop cleanly at last complete record.
                    break
                unit_idx = int(rec["u"])
                tiles = rec.get("t") or []
                ok = True
                for item in tiles:
                    z, tid, off, length = int(item[0]), int(item[1]), int(item[2]), int(item[3])
                    bin_path = self._work_dir / f"z{z:02d}.tiles.bin"
                    if not bin_path.exists() or bin_path.stat().st_size < (off + length):
                        ok = False
                        break
                if not ok:
                    break
                valid_lines.append(s)
                self._completed_units.add(unit_idx)
                for item in tiles:
                    z, tid, off, length = int(item[0]), int(item[1]), int(item[2]), int(item[3])
                    per_zoom_entries.setdefault(z, []).append((tid, off, length))
                    per_zoom_end[z] = max(per_zoom_end.get(z, 0), off + length)
                    tz, tx, ty = tileid_to_zxy(tid)
                    self._update_bounds(tz, tx, ty)
                    self._tile_count += 1
                    self._bytes_written += length

        for z, entries in per_zoom_entries.items():
            b = self._bucket(z, resume=True)
            b.restore_entries(entries, per_zoom_end[z])

        # Rewrite clean journal without any partial trailing line.
        tmp_j = self._journal_path.with_suffix(".jsonl.tmp")
        with tmp_j.open("w", encoding="utf-8") as wf:
            for ln in valid_lines:
                wf.write(ln + "\n")
        os.replace(tmp_j, self._journal_path)

    def write_tile(self, z: int, x: int, y: int, data: bytes) -> int:
        """Write a single tile `(z, x, y)` payload and return its PMTiles Hilbert `tile_id`."""
        if self._finalized or self._closed:
            raise RuntimeError("DirectPMTilesWriter is already finalized or closed.")
        if not data:
            raise ValueError(f"Refusing to write empty 0-byte tile at ({z}, {x}, {y}).")

        tid = zxy_to_tileid(z, x, y)
        b = self._bucket(z)
        b.append(tid, data)
        self._update_bounds(z, x, y)
        self._tile_count += 1
        self._bytes_written += len(data)

        # Periodic disk check every 64 MiB written
        if (self._bytes_written - self._last_disk_check_bytes) >= 64 * 1024 * 1024:
            self._last_disk_check_bytes = self._bytes_written
            enforce_disk_floor(
                self._work_dir,
                min_free_gb=self.min_free_gb,
                cleanup_paths=self._cleanup_targets(),
            )
        return tid

    def write_unit_batch(self, unit_idx: int, tiles: list[tuple[int, int, int, bytes]]) -> int:
        """Atomically write all tiles for a super-tile/unit and commit a durable resume record."""
        if self._finalized or self._closed:
            raise RuntimeError("DirectPMTilesWriter is already finalized or closed.")
        if unit_idx in self._completed_units:
            return 0

        journal_tiles: list[list[int]] = []
        # Sort within each zoom by Hilbert tile_id so bucket stays strictly ascending!
        by_zoom: dict[int, list[tuple[int, int, int, int, bytes]]] = {}
        for z, x, y, data in tiles:
            if not data:
                continue
            tid = zxy_to_tileid(z, x, y)
            by_zoom.setdefault(z, []).append((tid, z, x, y, data))

        written = 0
        for z in sorted(by_zoom.keys()):
            items = by_zoom[z]
            items.sort(key=lambda t: t[0])
            b = self._bucket(z)
            for tid, tz, tx, ty, data in items:
                off, length = b.append(tid, data)
                self._update_bounds(tz, tx, ty)
                journal_tiles.append([tz, tid, off, length])
                self._tile_count += 1
                self._bytes_written += length
                written += 1
            b.flush()

        self._completed_units.add(unit_idx)
        if self._journal_path is not None:
            with self._journal_path.open("a", encoding="utf-8") as jf:
                jf.write(json.dumps({"u": unit_idx, "t": journal_tiles}, separators=(",", ":")) + "\n")
                jf.flush()

        if (self._bytes_written - self._last_disk_check_bytes) >= 64 * 1024 * 1024:
            self._last_disk_check_bytes = self._bytes_written
            enforce_disk_floor(
                self._work_dir,
                min_free_gb=self.min_free_gb,
                cleanup_paths=self._cleanup_targets(),
            )
        return written

    def get_bucket_tile_map(self, zoom: int) -> dict[int, tuple[int, int]]:
        """Return a snapshot mapping `tile_id -> (local_offset, length)` for an in-progress zoom bucket."""
        b = self._buckets.get(zoom)
        if b is None or not b.entries:
            return {}
        return {tid: (off, length) for tid, off, length in b.entries}

    def read_bucket_tile(self, zoom: int, local_off: int, length: int) -> bytes:
        """Read raw tile bytes from an in-progress zoom bucket without disturbing append offsets."""
        if self._finalized or self._closed:
            raise RuntimeError("DirectPMTilesWriter is already finalized or closed.")
        b = self._buckets.get(zoom)
        if b is None:
            raise KeyError(f"Zoom bucket z{zoom} does not exist.")
        return b.read_at(local_off, length)

    def _cleanup_targets(self) -> list[Path]:
        if self._owns_temp_dir:
            return [self._work_dir]
        return []

    def finalize(
        self,
        metadata: dict[str, Any] | None = None,
        *,
        cleanup_resume_dir: bool = True,
    ) -> PMTilesWriteResult:
        """Assemble the Hilbert-clustered PMTiles v3 archive atomically with inline SHA-256."""
        if self._finalized:
            raise RuntimeError("DirectPMTilesWriter.finalize() already called.")
        if self._tile_count == 0 or not self._buckets:
            self.close(cleanup=True)
            raise RuntimeError(f"Cannot finalize empty PMTiles archive (0 tiles): {self.out_path}")

        sorted_zooms = sorted(self._buckets.keys())
        estimated_final_bytes = sum(b.offset for b in self._buckets.values()) + (8 * 1024 * 1024)
        enforce_disk_floor(
            self.out_path.parent,
            min_free_gb=self.min_free_gb,
            required_extra_bytes=estimated_final_bytes,
        )

        # Build globally sorted, deduplicated-per-tile_id entry table and plan tile-data emission
        global_entries: list[Entry] = []
        emit_plan: list[tuple[str, _ZoomBucket, list[tuple[int, int]] | None]] = []
        global_offset = 0
        addressed_tiles = 0
        unique_contents = 0

        for z in sorted_zooms:
            b = self._buckets[z]
            b.flush()
            if not b.entries:
                continue

            if b.sorted_in_order and not b.has_duplicates:
                # Fast zero-repack streaming path!
                seen_local_offs: set[int] = set()
                for tid, local_off, length in b.entries:
                    g_off = global_offset + local_off
                    if local_off not in seen_local_offs:
                        seen_local_offs.add(local_off)
                        unique_contents += 1
                    if (
                        global_entries
                        and tid == global_entries[-1].tile_id + global_entries[-1].run_length
                        and global_entries[-1].offset == g_off
                        and global_entries[-1].length == length
                    ):
                        global_entries[-1].run_length += 1
                    else:
                        global_entries.append(Entry(tid, g_off, length, 1))
                    addressed_tiles += 1
                emit_plan.append(("contiguous", b, None))
                global_offset += b.offset
            else:
                # Out-of-order or duplicate tile_id fallback: emit in strict ascending Hilbert order
                # so the resulting PMTiles v3 archive is ALWAYS clustered=True!
                dedup_by_tid: dict[int, tuple[int, int]] = {}
                for tid, local_off, length in b.entries:
                    dedup_by_tid[tid] = (local_off, length)
                ordered_tids = sorted(dedup_by_tid.keys())
                local_to_global: dict[tuple[int, int], int] = {}
                reads_needed: list[tuple[int, int]] = []
                for tid in ordered_tids:
                    local_off, length = dedup_by_tid[tid]
                    key = (local_off, length)
                    g_off = local_to_global.get(key)
                    if g_off is None:
                        g_off = global_offset
                        local_to_global[key] = g_off
                        reads_needed.append(key)
                        global_offset += length
                        unique_contents += 1
                    if (
                        global_entries
                        and tid == global_entries[-1].tile_id + global_entries[-1].run_length
                        and global_entries[-1].offset == g_off
                        and global_entries[-1].length == length
                    ):
                        global_entries[-1].run_length += 1
                    else:
                        global_entries.append(Entry(tid, g_off, length, 1))
                    addressed_tiles += 1
                emit_plan.append(("reordered", b, reads_needed))

        min_zoom = tileid_to_zxy(global_entries[0].tile_id)[0]
        max_zoom = tileid_to_zxy(global_entries[-1].tile_id)[0]
        # Use tight bounds strictly from the highest zoom level present (avoids z0/0/0 inflating header bbox to world!).
        target_z = max_zoom if max_zoom in self._zoom_bounds else min_zoom
        tight_bb = self._zoom_bounds.get(target_z) or [-180.0, -85.051129, 180.0, 85.051129]
        lon_bins = self._zoom_lon_bins.get(target_z)
        if lon_bins:
            arc_min_lon, arc_max_lon, center_lon = self._compute_shortest_arc_lon(lon_bins)
        else:
            arc_min_lon, arc_max_lon = tight_bb[0], tight_bb[2]
            center_lon = (arc_min_lon + arc_max_lon) / 2.0
        bbox = [
            round(arc_min_lon, 6),
            round(tight_bb[1], 6),
            round(arc_max_lon, 6),
            round(tight_bb[3], 6),
        ]
        center_lat = (bbox[1] + bbox[3]) / 2.0

        meta_obj: dict[str, Any] = dict(metadata or {})
        meta_obj.setdefault("format", "webp" if self.tile_type == TileType.WEBP else "png")
        meta_obj.setdefault("type", "baselayer")
        meta_obj["bounds"] = f"{bbox[0]},{bbox[1]},{bbox[2]},{bbox[3]}"
        meta_obj["minzoom"] = str(min_zoom)
        meta_obj["maxzoom"] = str(max_zoom)

        root_bytes, leaves_bytes, _ = optimize_directories(global_entries, 16384 - 127)
        compressed_metadata = gzip.compress(json.dumps(meta_obj, separators=(",", ":")).encode("utf-8"))

        header: dict[str, Any] = {
            "tile_type": self.tile_type,
            "tile_compression": self.tile_compression,
            "internal_compression": Compression.GZIP,
            "clustered": True,
            "min_zoom": min_zoom,
            "max_zoom": max_zoom,
            "min_lon_e7": int(round(bbox[0] * 1e7)),
            "min_lat_e7": int(round(bbox[1] * 1e7)),
            "max_lon_e7": int(round(bbox[2] * 1e7)),
            "max_lat_e7": int(round(bbox[3] * 1e7)),
            "center_zoom": min_zoom,
            "center_lon_e7": int(round(center_lon * 1e7)),
            "center_lat_e7": int(round(center_lat * 1e7)),
            "addressed_tiles_count": addressed_tiles,
            "tile_entries_count": len(global_entries),
            "tile_contents_count": unique_contents,
            "root_offset": 127,
            "root_length": len(root_bytes),
            "metadata_offset": 127 + len(root_bytes),
            "metadata_length": len(compressed_metadata),
            "leaf_directory_offset": 127 + len(root_bytes) + len(compressed_metadata),
            "leaf_directory_length": len(leaves_bytes),
            "tile_data_offset": 127 + len(root_bytes) + len(compressed_metadata) + len(leaves_bytes),
            "tile_data_length": global_offset,
        }
        header_bytes = serialize_header(header)

        tmp_out = self.out_path.with_name(f".{self.out_path.name}.tmp")
        sha = hashlib.sha256()
        total_written = 0

        try:
            with tmp_out.open("wb") as out_f:
                for block in (header_bytes, root_bytes, compressed_metadata, leaves_bytes):
                    out_f.write(block)
                    sha.update(block)
                    total_written += len(block)

                for mode, b, reads_needed in emit_plan:
                    if mode == "contiguous":
                        b.fp.seek(0)
                        remaining = b.offset
                        while remaining > 0:
                            chunk = b.fp.read(min(_COPY_BUF_BYTES, remaining))
                            if not chunk:
                                break
                            out_f.write(chunk)
                            sha.update(chunk)
                            total_written += len(chunk)
                            remaining -= len(chunk)
                    else:
                        assert reads_needed is not None
                        for local_off, length in reads_needed:
                            b.fp.seek(local_off)
                            chunk = b.fp.read(length)
                            if len(chunk) != length:
                                raise IOError(
                                    f"Short read during PMTiles reorder for z{b.zoom}: "
                                    f"expected {length}, got {len(chunk)}"
                                )
                            out_f.write(chunk)
                            sha.update(chunk)
                            total_written += len(chunk)
                    # Free per-zoom temp file early ONLY for ephemeral temp dirs; preserve resume_dir until os.replace succeeds!
                    if self._owns_temp_dir:
                        b.close()
                        safe_unlink(b.path)

            os.replace(tmp_out, self.out_path)
            self._finalized = True
        except Exception:
            safe_unlink(tmp_out)
            raise
        finally:
            self.close(cleanup=(self._owns_temp_dir or (self._finalized and cleanup_resume_dir)))

        return PMTilesWriteResult(
            path=self.out_path,
            size_bytes=total_written,
            sha256=sha.hexdigest(),
            tile_count=addressed_tiles,
            unique_tile_count=unique_contents,
            min_zoom=min_zoom,
            max_zoom=max_zoom,
            bbox=bbox,
            clustered=True,
        )

    def close(self, *, cleanup: bool = False) -> None:
        if self._closed:
            return
        for b in self._buckets.values():
            b.close()
        self._buckets.clear()
        self._closed = True
        if cleanup:
            safe_unlink(self._work_dir)

    def __enter__(self) -> DirectPMTilesWriter:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        # On error, preserve resume_dir if caller requested resumable mode; always delete owned temp dir.
        if not self._finalized:
            self.close(cleanup=self._owns_temp_dir)


def parse_pmtiles_v3_header(path: str | Path) -> dict[str, Any]:
    """Read and validate the 127-byte PMTiles v3 binary header directly."""
    p = Path(path)
    sz = p.stat().st_size
    if sz < 127:
        raise ValueError(f"PMTiles archive too small ({sz} B < 127 B): {p}")
    with p.open("rb") as f:
        raw = f.read(127)
    if raw[:7] != b"PMTiles" or raw[7] != 3:
        raise ValueError(f"Invalid PMTiles v3 magic/version in {p}: {raw[:8]!r}")

    (
        root_off,
        root_len,
        meta_off,
        meta_len,
        leaf_off,
        leaf_len,
        data_off,
        data_len,
        addressed,
        entries,
        contents,
    ) = struct.unpack_from("<11Q", raw, 8)
    (
        clustered,
        int_comp,
        tile_comp,
        tile_type,
        min_z,
        max_z,
        min_lon_e7,
        min_lat_e7,
        max_lon_e7,
        max_lat_e7,
        center_z,
        center_lon_e7,
        center_lat_e7,
    ) = struct.unpack_from("<6B4iB2i", raw, 96)

    return {
        "file_size": sz,
        "spec_version": 3,
        "root_offset": root_off,
        "root_length": root_len,
        "metadata_offset": meta_off,
        "metadata_length": meta_len,
        "leaf_directory_offset": leaf_off,
        "leaf_directory_length": leaf_len,
        "tile_data_offset": data_off,
        "tile_data_length": data_len,
        "addressed_tiles_count": addressed,
        "tile_entries_count": entries,
        "tile_contents_count": contents,
        "clustered": bool(clustered),
        "internal_compression": int_comp,
        "tile_compression": tile_comp,
        "tile_type": tile_type,
        "min_zoom": min_z,
        "max_zoom": max_z,
        "bbox": [min_lon_e7 / 1e7, min_lat_e7 / 1e7, max_lon_e7 / 1e7, max_lat_e7 / 1e7],
        "center": [center_lon_e7 / 1e7, center_lat_e7 / 1e7, center_z],
    }


def verify_sat_pmtiles(
    path: str | Path,
    *,
    expected_min_zoom: int | None = None,
    expected_max_zoom: int | None = None,
    sample_limit: int = 16,
    run_go_pmtiles: bool = True,
) -> dict[str, Any]:
    """Verify PMTiles v3 invariants + sample 256x256 lossy WebP RGB tiles (and `pmtiles verify` if present)."""
    import numpy as np
    from PIL import Image
    from pmtiles.reader import all_tiles

    p = Path(path)
    hdr = parse_pmtiles_v3_header(p)
    errors: list[str] = []

    if not hdr["clustered"]:
        errors.append("PMTiles header clustered flag is False (must be True)")
    if hdr["internal_compression"] != Compression.GZIP.value:
        errors.append(f"Expected internal_compression=GZIP(2), got {hdr['internal_compression']}")
    if hdr["tile_compression"] != Compression.NONE.value:
        errors.append(f"Expected tile_compression=NONE(1), got {hdr['tile_compression']}")
    if hdr["tile_type"] != TileType.WEBP.value:
        errors.append(f"Expected tile_type=WEBP(4), got {hdr['tile_type']}")
    if hdr["addressed_tiles_count"] <= 0:
        errors.append("Archive contains 0 addressed tiles")
    if expected_min_zoom is not None and hdr["min_zoom"] != expected_min_zoom:
        errors.append(f"min_zoom={hdr['min_zoom']} != expected {expected_min_zoom}")
    if expected_max_zoom is not None and hdr["max_zoom"] != expected_max_zoom:
        errors.append(f"max_zoom={hdr['max_zoom']} != expected {expected_max_zoom}")

    expected_end = hdr["tile_data_offset"] + hdr["tile_data_length"]
    if expected_end > hdr["file_size"]:
        errors.append(f"Truncated tile data section: {expected_end} > {hdr['file_size']}")

    sampled = 0
    all_black = 0
    lossy_vp8 = 0
    metadata: dict[str, Any] = {}
    with p.open("rb") as f:
        src = MmapSource(f)
        reader = Reader(src)
        metadata = reader.metadata() or {}
        stride = max(1, hdr["addressed_tiles_count"] // max(1, sample_limit))
        for idx, ((tz, tx, ty), payload) in enumerate(all_tiles(src)):
            if idx % stride != 0:
                continue
            if sampled >= sample_limit:
                break
            if len(payload) < 16 or payload[:4] != b"RIFF" or payload[8:12] != b"WEBP":
                errors.append(f"Tile ({tz},{tx},{ty}) missing RIFF/WEBP header")
                continue
            fourcc = payload[12:16]
            if fourcc in (b"VP8 ", b"VP8X"):
                lossy_vp8 += 1
            with Image.open(io.BytesIO(payload)) as im:
                if im.size != (256, 256):
                    errors.append(f"Tile ({tz},{tx},{ty}) size {im.size} != (256, 256)")
                rgb = np.asarray(im.convert("RGB"), dtype=np.uint8)
                # Lossy VP8 YUV420 can decode solid black (0,0,0) with max value 1-2.
                if int(rgb.max()) <= 2 and float(rgb.mean()) < 1.0:
                    all_black += 1
            sampled += 1

    if all_black > 0:
        errors.append(f"Found {all_black}/{sampled} completely black (all-zero) tiles in sample")
    if sampled == 0:
        errors.append("Could not read any tiles from PMTiles archive")

    go_pmtiles_verified: bool | None = None
    pmtiles_bin = shutil.which("pmtiles")
    if run_go_pmtiles and pmtiles_bin:
        proc = subprocess.run([pmtiles_bin, "verify", str(p)], capture_output=True, text=True)
        go_pmtiles_verified = proc.returncode == 0
        if not go_pmtiles_verified:
            errors.append(f"go-pmtiles verify failed: {(proc.stderr or proc.stdout).strip()}")

    result = {
        "ok": len(errors) == 0,
        "errors": errors,
        "header": hdr,
        "metadata": metadata,
        "sampled_tiles": sampled,
        "lossy_vp8_count": lossy_vp8,
        "all_black_tiles": all_black,
        "go_pmtiles_verified": go_pmtiles_verified,
    }
    return result


__all__ = [
    "DirectPMTilesWriter",
    "HALF_WM",
    "PMTilesWriteResult",
    "lat2y",
    "lon2x",
    "parse_pmtiles_v3_header",
    "tile_bbox_ll",
    "tile_bbox_wm",
    "tileid_to_zxy",
    "verify_sat_pmtiles",
    "zxy_to_tileid",
    "zxy_to_tileid_vec",
]
