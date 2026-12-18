"""Lossless PMTiles v3 Region Splitter & z7->z8 LiDAR Quadrant Slicer for OTA Pack Updates.

Splits oversized regional HD/Ultra-HD satellite PMTiles and coarse zoom-7 LiDAR PMTiles
directly from Cloudflare R2 (`outland-35state-staging`) without re-downloading source imagery
or re-encoding any tile bytes:
  1. `split-sat-region`: Streams source region parts one at a time, routes every `(z, x, y)`
     tile into target sub-regions by exact tile center lon/lat (with configurable seam overlap),
     flushes rolling parts via `DirectPMTilesWriter`, uploads & verifies to R2, and cleans disk.
  2. `split-lidar-z7-to-z8`: Streams each coarse `z7` LiDAR PMTiles archive and splits all
     tiles losslessly into its 4 exact `z8` quadrant archives (`{st}_terrain_hd_8-{x}-{y}.pmtiles`).
  3. `publish-split-manifest`: Loads the LIVE `states/{st}/manifest.dropin.json` from R2
     (preserving `core`, `trailsRec`, `prospect`, and untouched regions byte-for-byte), backs it
     up to `manifest.dropin.pre_split_backup.json`, rebuilds `regions[]` with the lean split
     sub-regions plus optional full-corridor combined bundles (distinct filenames, zero delete-lock
     collisions), validates SHA-256 + disjointness, and atomically publishes to R2.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import contextlib
import datetime
import json
import mmap
import re
import shutil
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from pmtiles.reader import Reader, all_tiles
from pmtiles.tile import Compression, TileType

from pipeline.orchestrator import r2_sync
from pipeline.orchestrator.safety import SAFE_OBJECT_KEY_RE, STAGING_BUCKET, validate_state_code
from pipeline.sat.pmtiles_stream import DirectPMTilesWriter, tile_bbox_ll

DEFAULT_HD_MAX_BYTES = 750 * 1024 * 1024
DEFAULT_Z17_MAX_BYTES = 1800 * 1024 * 1024
LIDAR_TILE_RE = re.compile(r"_terrain_hd_(\d+)-(\d+)-(\d+)\.pmtiles\Z", re.IGNORECASE)

# Canonical split specs for California (CA) and Texas (TX), aligned to exact z8 LiDAR seams:
#   CA: -120.9375 (Stockton/Placerville foothills) & -118.125 (Lone Pine / Eastern Sierra escarpment)
#   TX: -99.84375 (Abilene-West / Junction / Del Rio Edwards Plateau line)
SPLIT_CATALOG: dict[str, dict[str, Any]] = {
    "ca": {
        "lidar_z7_to_split": ["7-21-48", "7-22-48", "7-22-49", "7-22-50"],
        "sat_splits": {
            "r3": [
                {
                    "id": "r3a",
                    "title": "Region 3A — Bay Area, Mendocino & Sacramento Valley",
                    "subtitle": "San Francisco, Sacramento, Santa Rosa, Stockton, Mendocino NF, Point Reyes",
                    "extract_bbox": [-123.8591, 37.2, -120.9175, 39.5],
                    "bbox": [-123.8591, 37.2, -120.9375, 39.5],
                },
                {
                    "id": "r3b",
                    "title": "Region 3B — Northern Sierra, Tahoe & Gold Country",
                    "subtitle": "Lake Tahoe, Truckee, Auburn, Sonora, Tahoe, Eldorado & Stanislaus NFs",
                    "extract_bbox": [-120.9575, 37.2, -117.7, 39.5],
                    "bbox": [-120.9375, 37.2, -117.7, 39.5],
                },
            ],
            "r5": [
                {
                    "id": "r5a",
                    "title": "Region 5A — Southern & Eastern Sierra",
                    "subtitle": "Bishop, Mammoth Lakes, Mt. Whitney, Sequoia, Sierra & Inyo NFs",
                    "extract_bbox": [-119.0, 34.4, -118.04, 37.2],
                    "bbox": [-119.0, 34.4, -118.125, 37.2],
                },
                {
                    "id": "r5b",
                    "title": "Region 5B — Mojave Desert & Death Valley",
                    "subtitle": "Ridgecrest, Barstow, Death Valley NP, Mojave Preserve & Needles",
                    "extract_bbox": [-118.145, 34.4, -114.2142, 37.2],
                    "bbox": [-118.125, 34.4, -114.2142, 37.2],
                },
            ],
        },
        "bundle_renames": {
            "r3": (
                "Full Corridor — Bay Area, Sacramento & North Sierra (3A + 3B)",
                "Optional 1-tap combined bundle: San Francisco, Sacramento, Tahoe & Stanislaus NFs",
            ),
            "r5": (
                "Full Corridor — Southern Sierra, Owens Valley & Mojave (5A + 5B)",
                "Optional 1-tap combined bundle: Bishop, Sequoia, Inyo, Death Valley & Mojave",
            ),
        },
        "region_order": ["r1", "r2", "r3a", "r3b", "r4", "r5a", "r5b", "r6", "r3", "r5"],
    },
    "tx": {
        "lidar_z7_to_split": [
            "7-27-50", "7-27-51", "7-27-52", "7-27-53",
            "7-28-50", "7-28-51", "7-28-52", "7-28-53",
            "7-29-50", "7-29-51", "7-29-52", "7-29-53",
        ],
        "sat_splits": {
            "r3": [
                {
                    "id": "r3a",
                    "title": "Region 3A — Big Country & North-Central Plains",
                    "subtitle": "Abilene, Wichita Falls, Brownwood, Mineral Wells & Cross Timbers West",
                    "extract_bbox": [-99.8638, 30.8, -97.9, 34.6],
                    "bbox": [-99.84375, 30.8, -97.9, 34.6],
                },
                {
                    "id": "r3b",
                    "title": "Region 3B — Permian Basin, Concho Valley & Caprock",
                    "subtitle": "Midland, Odessa, San Angelo, Big Spring, Sweetwater & Matador WMA",
                    "extract_bbox": [-102.3, 30.8, -99.8238, 34.6],
                    "bbox": [-102.3, 30.8, -99.84375, 34.6],
                },
            ],
            "r6": [
                {
                    "id": "r6a",
                    "title": "Region 6A — Core Hill Country, Austin & San Antonio",
                    "subtitle": "Austin, San Antonio, Kerrville, Fredericksburg, Junction, Mason & Kerr WMAs",
                    "extract_bbox": [-99.8638, 29.2, -95.9, 31.5],
                    "bbox": [-99.84375, 29.2, -95.9, 31.5],
                },
                {
                    "id": "r6b",
                    "title": "Region 6B — West Hill Country & Edwards Plateau",
                    "subtitle": "Del Rio, Sonora, Rocksprings, Ozona, Amistad & Devils River",
                    "extract_bbox": [-101.7, 29.2, -99.8238, 31.5],
                    "bbox": [-101.7, 29.2, -99.84375, 31.5],
                },
            ],
        },
        "bundle_renames": {
            "r3": (
                "Full Region — Rolling Plains & Big Country (3A + 3B)",
                "Optional 1-tap combined bundle: Abilene, Wichita Falls, San Angelo, Midland & Matador WMA",
            ),
            "r6": (
                "Full Region — Hill Country & Edwards Plateau (6A + 6B)",
                "Optional 1-tap combined bundle: Austin, San Antonio, Kerrville, Del Rio & Edwards Plateau",
            ),
        },
        "region_order": ["r1", "r2", "r3a", "r3b", "r4", "r5", "r6a", "r6b", "r7", "r8", "r3", "r6"],
    },
}


def bboxes_overlap(a: list[float], b: list[float], eps: float = 1e-6) -> bool:
    """Return True if two WGS84 [w, s, e, n] boxes have positive-area intersection."""
    return not (
        a[2] <= b[0] + eps
        or a[0] >= b[2] - eps
        or a[3] <= b[1] + eps
        or a[1] >= b[3] - eps
    )


def point_in_bbox(lon: float, lat: float, bbox: list[float]) -> bool:
    return (bbox[0] <= lon <= bbox[2]) and (bbox[1] <= lat <= bbox[3])


@contextlib.contextmanager
def open_pmtiles_source(path: Path):
    """Context-managed read-only mmap reader source compatible with `pmtiles.reader.Reader` & `all_tiles`."""
    with path.open("rb") as fh:
        with mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ) as mm:
            def get_bytes(offset: int, length: int) -> bytes:
                return mm[offset : offset + length]

            yield get_bytes


def _extract_pmtiles_header_meta(path: Path) -> tuple[TileType, Compression, dict[str, Any]]:
    with open_pmtiles_source(path) as src:
        reader = Reader(src)
        hdr = reader.header()
        meta = reader.metadata()
        t_type = hdr.get("tile_type", TileType.WEBP)
        t_comp = hdr.get("tile_compression", Compression.NONE)
        if not isinstance(t_type, TileType):
            t_type = TileType(int(t_type))
        if not isinstance(t_comp, Compression):
            t_comp = Compression(int(t_comp))
        return t_type, t_comp, (meta if isinstance(meta, dict) else {})


class RollingPMTilesTarget:
    """Streams tiles into bounded-size PMTiles parts and flushes/uploads each part immediately."""

    def __init__(
        self,
        *,
        state: str,
        target_id: str,
        layer_tag: str,
        bbox: list[float],
        max_part_bytes: int,
        work_dir: Path,
        tile_type: TileType,
        tile_compression: Compression,
        base_metadata: dict[str, Any],
        upload_to_r2: bool,
        r2_client: Any = None,
        bucket: str = STAGING_BUCKET,
        min_free_gb: float = 5.0,
    ) -> None:
        self.state = state
        self.target_id = target_id
        self.layer_tag = layer_tag
        self.bbox = bbox
        self.max_part_bytes = int(max_part_bytes)
        self.work_dir = work_dir
        self.tile_type = tile_type
        self.tile_compression = tile_compression
        self.base_metadata = dict(base_metadata)
        self.upload_to_r2 = upload_to_r2
        self.r2_client = r2_client
        self.bucket = bucket
        self.min_free_gb = min_free_gb

        self.part_index = 0
        self.writer: DirectPMTilesWriter | None = None
        self.current_path: Path | None = None
        self.written_parts: list[dict[str, Any]] = []
        self.total_tiles = 0

    def _ensure_writer(self) -> DirectPMTilesWriter:
        if self.writer is None:
            fname = f"{self.state}_sat_{self.target_id}_{self.layer_tag}-part{self.part_index:04d}.pmtiles"
            self.current_path = self.work_dir / fname
            self.writer = DirectPMTilesWriter(
                self.current_path,
                tile_type=self.tile_type,
                tile_compression=self.tile_compression,
                temp_dir=self.work_dir,
                min_free_gb=self.min_free_gb,
            )
        return self.writer

    def write_tile(self, z: int, x: int, y: int, data: bytes) -> None:
        w = self._ensure_writer()
        w.write_tile(z, x, y, data)
        self.total_tiles += 1
        if w._bytes_written >= self.max_part_bytes:
            self.flush_current_part()

    def flush_current_part(self) -> None:
        if self.writer is None or self.current_path is None:
            return
        w = self.writer
        path = self.current_path
        self.writer = None
        self.current_path = None
        if w._tile_count == 0:
            w.close(cleanup=True)
            return

        meta = dict(self.base_metadata)
        meta["name"] = path.stem
        res = w.finalize(metadata=meta)
        w.close(cleanup=True)

        rec = {
            "name": path.name,
            "sizeBytes": int(res.size_bytes),
            "sha256": res.sha256,
            "tileCount": int(res.tile_count),
            "bbox": res.bbox,
        }
        if self.upload_to_r2:
            r2_key = f"states/{self.state}/ready/{path.name}"
            up = r2_sync.upload_file(
                path,
                r2_key,
                bucket=self.bucket,
                verify_pmtiles=True,
                delete_local=True,
                client=self.r2_client,
            )
            assert up.sha256 == res.sha256, f"SHA mismatch after upload for {path.name}"
        self.written_parts.append(rec)
        self.part_index += 1
        print(
            f"[{self.state.upper()} {self.target_id} {self.layer_tag}] flushed {path.name}: "
            f"{res.size_bytes / (1024**2):.1f} MiB, {res.tile_count:,} tiles, bbox={res.bbox}",
            flush=True,
        )


def split_local_sat_parts(
    *,
    state: str,
    source_paths: list[Path],
    targets: list[dict[str, Any]],
    layer: str,
    work_dir: Path,
    max_part_bytes: int | None = None,
    upload_to_r2: bool = False,
    r2_client: Any = None,
    bucket: str = STAGING_BUCKET,
    min_free_gb: float = 5.0,
) -> dict[str, list[dict[str, Any]]]:
    """Losslessly split local PMTiles satellite parts into target bounding boxes."""
    if not source_paths:
        raise ValueError("source_paths must be non-empty")
    layer_tag = "z14_16" if layer == "hd" else "z17"
    cap = max_part_bytes or (DEFAULT_HD_MAX_BYTES if layer == "hd" else DEFAULT_Z17_MAX_BYTES)
    t_type, t_comp, base_meta = _extract_pmtiles_header_meta(source_paths[0])

    roll_targets: list[RollingPMTilesTarget] = [
        RollingPMTilesTarget(
            state=state,
            target_id=str(t["id"]),
            layer_tag=layer_tag,
            bbox=[float(v) for v in (t.get("extract_bbox") or t["bbox"])],
            max_part_bytes=cap,
            work_dir=work_dir,
            tile_type=t_type,
            tile_compression=t_comp,
            base_metadata=base_meta,
            upload_to_r2=upload_to_r2,
            r2_client=r2_client,
            bucket=bucket,
            min_free_gb=min_free_gb,
        )
        for t in targets
    ]

    for src_path in source_paths:
        src_tiles = 0
        with open_pmtiles_source(src_path) as src:
            for (z, x, y), data in all_tiles(src):
                if not data:
                    continue
                src_tiles += 1
                w, s, e, n = tile_bbox_ll(z, x, y)
                cx = 0.5 * (w + e)
                cy = 0.5 * (s + n)
                for rt in roll_targets:
                    if point_in_bbox(cx, cy, rt.bbox):
                        rt.write_tile(z, x, y, data)
        print(f"  Streamed {src_path.name}: {src_tiles:,} tiles", flush=True)

    for rt in roll_targets:
        rt.flush_current_part()
    return {rt.target_id: rt.written_parts for rt in roll_targets}


def split_local_lidar_z7_to_z8(
    *,
    state: str,
    z7_path: Path,
    work_dir: Path,
    upload_to_r2: bool = False,
    r2_client: Any = None,
    bucket: str = STAGING_BUCKET,
    min_free_gb: float = 5.0,
) -> list[dict[str, Any]]:
    """Losslessly split one coarse `{st}_terrain_hd_7-{x}-{y}.pmtiles` into up to 4 exact z8 quadrants."""
    m = LIDAR_TILE_RE.search(z7_path.name)
    if not m:
        raise ValueError(f"Expected *_terrain_hd_7-X-Y.pmtiles filename, got {z7_path.name}")
    src_z, src_x, src_y = map(int, m.groups())
    if src_z != 7:
        raise ValueError(f"Expected z7 LiDAR tile, got z={src_z} in {z7_path.name}")

    t_type, t_comp, base_meta = _extract_pmtiles_header_meta(z7_path)
    quad_coords = [(src_x * 2 + dx, src_y * 2 + dy) for dx in (0, 1) for dy in (0, 1)]
    writers: dict[tuple[int, int], tuple[DirectPMTilesWriter, Path]] = {}

    def get_writer(qx: int, qy: int) -> DirectPMTilesWriter:
        key = (qx, qy)
        if key not in writers:
            out_path = work_dir / f"{state}_terrain_hd_8-{qx}-{qy}.pmtiles"
            w = DirectPMTilesWriter(
                out_path,
                tile_type=t_type,
                tile_compression=t_comp,
                temp_dir=work_dir,
                min_free_gb=min_free_gb,
            )
            writers[key] = (w, out_path)
        return writers[key][0]

    src_tiles = 0
    dropped_oob_tiles = 0
    with open_pmtiles_source(z7_path) as src:
        for (z, x, y), data in all_tiles(src):
            if not data:
                continue
            src_tiles += 1
            if z >= 8:
                shift = z - 8
                qx, qy = x >> shift, y >> shift
                if (qx, qy) in quad_coords:
                    get_writer(qx, qy).write_tile(z, x, y, data)
                else:
                    dropped_oob_tiles += 1
            else:
                # Replicate rare z<8 overview tiles into overlapping z8 quadrants
                tb = list(tile_bbox_ll(z, x, y))
                for qx, qy in quad_coords:
                    qbb = list(tile_bbox_ll(8, qx, qy))
                    if bboxes_overlap(tb, qbb):
                        get_writer(qx, qy).write_tile(z, x, y, data)
    if dropped_oob_tiles:
        print(
            f"  [WARN] {z7_path.name}: skipped {dropped_oob_tiles:,} z>=8 tile(s) outside parent 7-{src_x}-{src_y} quadrants",
            file=sys.stderr,
            flush=True,
        )

    results: list[dict[str, Any]] = []
    for (qx, qy), (w, out_path) in sorted(writers.items()):
        if w._tile_count == 0:
            w.close(cleanup=True)
            continue
        meta = dict(base_meta)
        meta["name"] = out_path.stem
        res = w.finalize(metadata=meta)
        w.close(cleanup=True)
        if upload_to_r2:
            r2_key = f"states/{state}/ready/{out_path.name}"
            up = r2_sync.upload_file(
                out_path,
                r2_key,
                bucket=bucket,
                verify_pmtiles=True,
                delete_local=True,
                client=r2_client,
            )
            assert up.sha256 == res.sha256, f"SHA mismatch after upload for {out_path.name}"
        results.append({
            "name": out_path.name,
            "sizeBytes": int(res.size_bytes),
            "sha256": res.sha256,
            "tileCount": int(res.tile_count),
            "bbox": list(tile_bbox_ll(8, qx, qy)),
        })
        print(
            f"[{state.upper()} LiDAR 7-{src_x}-{src_y} -> {out_path.name}] "
            f"{res.size_bytes / (1024**2):.1f} MiB, {res.tile_count:,} tiles",
            flush=True,
        )
    print(f"  Completed z7 LiDAR {z7_path.name} ({src_tiles:,} src tiles -> {len(results)} z8 quadrants)", flush=True)
    return results


def build_updated_manifest(
    *,
    state: str,
    existing_manifest: dict[str, Any],
    ready_file_index: dict[str, dict[str, Any]],
    spec: dict[str, Any],
) -> dict[str, Any]:
    """Build updated manifest preserving `core`, `trailsRec`, `prospect` & untouched regions verbatim."""
    st = state.lower()
    existing_by_id = {str(r["id"]): dict(r) for r in (existing_manifest.get("regions") or [])}

    # Index all LiDAR files available in ready/ by zoom level & tile coords
    z8_lidar: dict[tuple[int, int], dict[str, Any]] = {}
    z7_lidar: dict[tuple[int, int], dict[str, Any]] = {}
    other_lidar: list[tuple[list[float], dict[str, Any]]] = []
    for name, meta in sorted(ready_file_index.items()):
        if not name.startswith(f"{st}_terrain_hd_") or not name.endswith(".pmtiles"):
            continue
        m = LIDAR_TILE_RE.search(name)
        if not m:
            continue
        z, x, y = map(int, m.groups())
        entry = {"name": name, "sizeBytes": int(meta["sizeBytes"]), "sha256": str(meta["sha256"]).lower()}
        if z == 8:
            z8_lidar[(x, y)] = entry
        elif z == 7:
            z7_lidar[(x, y)] = entry
        else:
            other_lidar.append((list(tile_bbox_ll(z, x, y)), entry))

    def select_clean_lidar_for_bbox(bbox: list[float]) -> list[dict[str, Any]]:
        """Prefer lean z8 quadrants whenever a z7 parent has been split; fall back to z7 if not split."""
        chosen: list[dict[str, Any]] = []
        for (x8, y8), entry in sorted(z8_lidar.items()):
            tb = list(tile_bbox_ll(8, x8, y8))
            if bboxes_overlap(bbox, tb):
                chosen.append(entry)
        for (x7, y7), entry in sorted(z7_lidar.items()):
            # If ANY z8 child exists for this z7 parent in ready/, the parent was split into z8 quadrants
            parent_was_split = any((x7 * 2 + dx, y7 * 2 + dy) in z8_lidar for dx in (0, 1) for dy in (0, 1))
            if parent_was_split:
                continue
            tb = list(tile_bbox_ll(7, x7, y7))
            if bboxes_overlap(bbox, tb):
                chosen.append(entry)
        for tb, entry in other_lidar:
            if bboxes_overlap(bbox, tb):
                chosen.append(entry)
        chosen.sort(key=lambda e: e["name"])
        return chosen

    def collect_sat_entries(rid: str, layer_tag: str) -> list[dict[str, Any]]:
        prefix = f"{st}_sat_{rid}_{layer_tag}"
        out = [
            {"name": name, "sizeBytes": int(meta["sizeBytes"]), "sha256": str(meta["sha256"]).lower()}
            for name, meta in sorted(ready_file_index.items())
            if name.startswith(prefix) and name.endswith(".pmtiles")
        ]
        return out

    new_regions_by_id: dict[str, dict[str, Any]] = {}
    # 1. Start with all untouched regions + renamed full-corridor bundles.
    #    Upgrade split full-corridor / full-region bundles (r3/r5 in CA, r3/r6 in TX) to use
    #    lean z8 LiDAR quadrants so they drop 11.82 GiB of stale z7 LiDAR bloat while keeping
    #    non-split regions verbatim.
    bundle_renames = spec.get("bundle_renames") or {}
    for rid, reg in existing_by_id.items():
        copy_reg = dict(reg)
        if rid in bundle_renames:
            new_title, new_sub = bundle_renames[rid]
            copy_reg["title"] = new_title
            copy_reg["subtitle"] = new_sub
            bundle_bb = [round(float(v), 6) for v in copy_reg["bbox"]]
            clean_ld = select_clean_lidar_for_bbox(bundle_bb)
            if not clean_ld:
                raise RuntimeError(f"Missing clean LiDAR files for full bundle {st}:{rid}")
            copy_reg["lidarFiles"] = clean_ld
        new_regions_by_id[rid] = copy_reg

    # 2. Construct every split sub-region from verified R2 ready/ files
    for _src_rid, targets in (spec.get("sat_splits") or {}).items():
        for t in targets:
            tid = str(t["id"])
            bb = [round(float(v), 6) for v in t["bbox"]]
            hd = collect_sat_entries(tid, "z14_16")
            z17 = collect_sat_entries(tid, "z17")
            ld = select_clean_lidar_for_bbox(bb)
            if not hd:
                raise RuntimeError(f"Missing HD sat files for {st}:{tid}")
            if not z17:
                raise RuntimeError(f"Missing Ultra z17 sat files for {st}:{tid}")
            if not ld:
                raise RuntimeError(f"Missing LiDAR files for {st}:{tid}")
            new_regions_by_id[tid] = {
                "id": tid,
                "title": str(t["title"]),
                "subtitle": str(t["subtitle"]),
                "bbox": bb,
                "hdFiles": hd,
                "lidarFiles": ld,
                "ultraZ17Files": z17,
            }

    # Preserve canonical region_order AND keep any existing regions not listed in region_order (never drop!).
    ordered_ids = [rid for rid in spec["region_order"] if rid in new_regions_by_id]
    extra_ids = [rid for rid in new_regions_by_id if rid not in ordered_ids]
    ordered_regions = [new_regions_by_id[rid] for rid in ordered_ids + extra_ids]

    def _validate_pack_file(f: dict[str, Any], label: str) -> str:
        fname = str(f.get("name") or "")
        if not SAFE_OBJECT_KEY_RE.match(fname) or not fname.startswith(f"{st}_"):
            raise ValueError(f"Unsafe {label} filename: {fname!r}")
        sha = str(f.get("sha256") or "")
        if int(f.get("sizeBytes") or 0) <= 0 or not r2_sync.SHA256_RE.match(sha):
            raise ValueError(f"Invalid size/sha256 for {label} {fname!r}: {f}")
        return fname

    # Strict invariants:
    # 1. All hdFiles and ultraZ17Files must be 100% disjoint across ALL regions (zero LocalPackManager delete-lock bugs!)
    # 2. All regional & top-level pack files must satisfy SAFE_OBJECT_KEY_RE, positive sizeBytes, and strict 64-hex SHA256_RE.
    seen_exclusive: dict[str, str] = {}
    for r in ordered_regions:
        for f in (r.get("hdFiles") or []) + (r.get("ultraZ17Files") or []):
            fname = _validate_pack_file(f, f"sat({r['id']})")
            if fname in seen_exclusive:
                raise RuntimeError(
                    f"Non-disjoint exclusive sat file {fname} shared by {seen_exclusive[fname]} and {r['id']}"
                )
            seen_exclusive[fname] = r["id"]
        for f in (r.get("lidarFiles") or []):
            _validate_pack_file(f, f"lidar({r['id']})")

    for sec_name in ("core", "trailsRec", "prospect"):
        sec = existing_manifest.get(sec_name)
        if isinstance(sec, dict):
            for f in (sec.get("files") or []):
                _validate_pack_file(f, sec_name)

    updated = dict(existing_manifest)
    updated["version"] = datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d-%H%M")
    updated["regions"] = ordered_regions

    # 2. Verify core, trailsRec, and prospect were preserved identically
    assert updated.get("core") == existing_manifest.get("core"), "core section mutated unexpectedly"
    assert updated.get("trailsRec") == existing_manifest.get("trailsRec"), "trailsRec section mutated unexpectedly"
    assert updated.get("prospect") == existing_manifest.get("prospect"), "prospect section mutated unexpectedly"
    return updated


def cmd_split_sat_region(args: argparse.Namespace) -> int:
    st = validate_state_code(args.state, allow_national=False)
    spec = SPLIT_CATALOG[st]
    src_rid = args.source_region.strip().lower()
    targets = spec["sat_splits"][src_rid]
    layer = args.layer.strip().lower()
    assert layer in ("hd", "z17")

    s3 = r2_sync.create_r2_client()
    manifest = r2_sync.read_json_object(f"states/{st}/manifest.dropin.json", client=s3)
    if not manifest:
        raise RuntimeError(f"Missing live manifest.dropin.json for {st}")
    src_reg = next((r for r in manifest["regions"] if r["id"] == src_rid), None)
    if not src_reg:
        raise RuntimeError(f"Region {src_rid} not found in {st} manifest")

    file_list = src_reg.get("hdFiles") if layer == "hd" else src_reg.get("ultraZ17Files")
    if not file_list:
        raise RuntimeError(
            f"Region {st}:{src_rid} has no source files for layer {layer!r}; refusing to split empty layer"
        )
    layer_tag = "z14_16" if layer == "hd" else "z17"
    cap = args.max_part_bytes or (DEFAULT_HD_MAX_BYTES if layer == "hd" else DEFAULT_Z17_MAX_BYTES)

    work_dir = Path(tempfile.mkdtemp(prefix=f"split_{st}_{src_rid}_{layer}_"))
    try:
        # Probe first part to get exact header tile_type / compression / metadata
        first_name = file_list[0]["name"]
        first_local = work_dir / first_name
        r2_sync.download_file(
            f"states/{st}/ready/{first_name}",
            first_local,
            required_free_floor_gib=args.min_free_gb,
            verify_sha256=True,
            client=s3,
        )
        t_type, t_comp, base_meta = _extract_pmtiles_header_meta(first_local)

        roll_targets = [
            RollingPMTilesTarget(
                state=st,
                target_id=str(t["id"]),
                layer_tag=layer_tag,
                bbox=[float(v) for v in (t.get("extract_bbox") or t["bbox"])],
                max_part_bytes=cap,
                work_dir=work_dir,
                tile_type=t_type,
                tile_compression=t_comp,
                base_metadata=base_meta,
                upload_to_r2=not args.dry_run,
                r2_client=s3,
                min_free_gb=args.min_free_gb,
            )
            for t in targets
        ]

        for idx, fentry in enumerate(file_list):
            fname = fentry["name"]
            local_src = first_local if idx == 0 else (work_dir / fname)
            if idx > 0:
                r2_sync.download_file(
                    f"states/{st}/ready/{fname}",
                    local_src,
                    required_free_floor_gib=args.min_free_gb,
                    verify_sha256=True,
                    client=s3,
                )
            src_tiles = 0
            with open_pmtiles_source(local_src) as src:
                for (z, x, y), data in all_tiles(src):
                    if not data:
                        continue
                    src_tiles += 1
                    w, s, e, n = tile_bbox_ll(z, x, y)
                    cx = 0.5 * (w + e)
                    cy = 0.5 * (s + n)
                    for rt in roll_targets:
                        if point_in_bbox(cx, cy, rt.bbox):
                            rt.write_tile(z, x, y, data)
            print(f"[{st.upper()} {src_rid} {layer}] ({idx+1}/{len(file_list)}) streamed {fname}: {src_tiles:,} tiles", flush=True)
            local_src.unlink(missing_ok=True)

        for rt in roll_targets:
            rt.flush_current_part()
            print(
                f"[{st.upper()} {rt.target_id} {layer}] DONE: {len(rt.written_parts)} parts, "
                f"{sum(p['sizeBytes'] for p in rt.written_parts) / (1024**3):.2f} GB, {rt.total_tiles:,} tiles",
                flush=True,
            )
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
    return 0


def cmd_split_lidar(args: argparse.Namespace) -> int:
    st = validate_state_code(args.state, allow_national=False)
    spec = SPLIT_CATALOG[st]
    z7_list = (
        [x.strip() for x in args.z7_tiles.split(",") if x.strip()]
        if args.z7_tiles
        else list(spec["lidar_z7_to_split"])
    )
    s3 = r2_sync.create_r2_client()
    work_dir = Path(tempfile.mkdtemp(prefix=f"split_lidar_{st}_"))
    try:
        for idx, z7_tok in enumerate(z7_list):
            fname = f"{st}_terrain_hd_{z7_tok}.pmtiles"
            local_z7 = work_dir / fname
            print(f"[{st.upper()} LiDAR] ({idx+1}/{len(z7_list)}) downloading {fname}...", flush=True)
            r2_sync.download_file(
                f"states/{st}/ready/{fname}",
                local_z7,
                required_free_floor_gib=args.min_free_gb,
                verify_sha256=True,
                client=s3,
            )
            split_local_lidar_z7_to_z8(
                state=st,
                z7_path=local_z7,
                work_dir=work_dir,
                upload_to_r2=not args.dry_run,
                r2_client=s3,
                min_free_gb=args.min_free_gb,
            )
            local_z7.unlink(missing_ok=True)
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)
    return 0


def cmd_publish_manifest(args: argparse.Namespace) -> int:
    st = validate_state_code(args.state, allow_national=False)
    spec = SPLIT_CATALOG[st]
    s3 = r2_sync.create_r2_client()

    manifest_key = f"states/{st}/manifest.dropin.json"
    existing, manifest_etag = r2_sync.read_json_object_with_etag(manifest_key, client=s3)
    if not existing:
        raise RuntimeError(f"Missing live {manifest_key}")

    ready_objs = r2_sync.list_objects(f"states/{st}/ready/", client=s3)

    def _head(obj: dict[str, Any]) -> tuple[str, dict[str, Any]]:
        head = r2_sync._retry_call(
            lambda: s3.head_object(Bucket=STAGING_BUCKET, Key=obj["key"])
        )
        sha = r2_sync.extract_sha256_meta(head)
        sz = int(head.get("ContentLength", obj["size_bytes"]))
        if not sha or sz <= 0:
            raise RuntimeError(
                f"Fail-closed: R2 object {obj['key']} missing valid sha256 metadata or invalid size "
                f"(size={sz}, sha256={sha!r})"
            )
        return obj["name"], {"sizeBytes": sz, "sha256": sha}

    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as ex:
        pairs = list(ex.map(_head, ready_objs))
    ready_index = dict(pairs)

    updated = build_updated_manifest(
        state=st,
        existing_manifest=existing,
        ready_file_index=ready_index,
        spec=spec,
    )

    print(f"=== {st.upper()} UPDATED MANIFEST ({len(updated['regions'])} regions) ===", flush=True)
    for r in updated["regions"]:
        hd_gb = sum(f["sizeBytes"] for f in r["hdFiles"]) / (1024**3)
        li_gb = sum(f["sizeBytes"] for f in r["lidarFiles"]) / (1024**3)
        z17_gb = sum(f["sizeBytes"] for f in r["ultraZ17Files"]) / (1024**3)
        print(
            f"  {r['id']:4s} | {r['title']} | HD={hd_gb:.2f}G + LiDAR={li_gb:.2f}G = {hd_gb+li_gb:.2f}G | z17={z17_gb:.2f}G",
            flush=True,
        )

    if args.dry_run:
        print("[DRY-RUN] Skipping R2 upload.", flush=True)
        return 0

    backup_key = f"checkpoints/{st}/manifest.dropin.pre_split_backup.json"
    if not r2_sync.object_exists(backup_key, min_bytes=64, client=s3):
        r2_sync.upload_json(existing, backup_key, client=s3)
        print(f"Saved pre-split manifest backup to {backup_key}", flush=True)
    else:
        print(f"Preserving existing pre-split manifest backup at {backup_key}", flush=True)

    cas_attempts = 5
    for cas_attempt in range(cas_attempts):
        if cas_attempt > 0:
            existing, manifest_etag = r2_sync.read_json_object_with_etag(manifest_key, client=s3)
            if not existing:
                raise RuntimeError(f"Missing live {manifest_key} on CAS retry {cas_attempt}")
            updated = build_updated_manifest(
                state=st,
                existing_manifest=existing,
                ready_file_index=ready_index,
                spec=spec,
            )
        try:
            r2_sync.upload_json(updated, manifest_key, client=s3, if_match=manifest_etag)
            break
        except Exception as exc:
            if r2_sync._is_precondition_failed_exc(exc) and cas_attempt + 1 < cas_attempts:
                time.sleep(0.25 * (cas_attempt + 1))
                continue
            raise
    print(f"PUBLISHED {manifest_key} cleanly!", flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Lossless PMTiles v3 Region Splitter & z7->z8 LiDAR Slicer")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_sat = sub.add_parser("split-sat-region")
    p_sat.add_argument("--state", required=True, choices=["ca", "tx"])
    p_sat.add_argument("--source-region", required=True)
    p_sat.add_argument("--layer", required=True, choices=["hd", "z17"])
    p_sat.add_argument("--max-part-bytes", type=int, default=None)
    p_sat.add_argument("--min-free-gb", type=float, default=5.0)
    p_sat.add_argument("--dry-run", action="store_true")

    p_li = sub.add_parser("split-lidar-z7-to-z8")
    p_li.add_argument("--state", required=True, choices=["ca", "tx"])
    p_li.add_argument("--z7-tiles", default="")
    p_li.add_argument("--min-free-gb", type=float, default=5.0)
    p_li.add_argument("--dry-run", action="store_true")

    p_pub = sub.add_parser("publish-split-manifest")
    p_pub.add_argument("--state", required=True, choices=["ca", "tx"])
    p_pub.add_argument("--dry-run", action="store_true")

    args = ap.parse_args(argv)
    if args.cmd == "split-sat-region":
        return cmd_split_sat_region(args)
    if args.cmd == "split-lidar-z7-to-z8":
        return cmd_split_lidar(args)
    return cmd_publish_manifest(args)


if __name__ == "__main__":
    raise SystemExit(main())
