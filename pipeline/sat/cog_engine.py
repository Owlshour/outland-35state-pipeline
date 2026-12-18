"""High-Speed Direct-COG Single-Pass Satellite Pyramid Engine & Part Planner (`pipeline/sat/`).

Implements locked `docs/ARCHITECTURE.md` §3.3 & §5.2:
  - Direct cloud-native COG range reads (Planetary Computer NAIP, AWS Sentinel-2 L2A,
    optional KY/VT leaf-off S3 COGs) with HTTP/2 multiplexing & range coalescing.
  - Single-pass pyramid (`--layers hd,z17`): warps each `z14` super-tile ONCE at `2048x2048`,
    encodes `z17` WebP (`q=74, method=1`), and downsamples `z16 -> z15 -> z14` in-memory via
    masked 2x2 NumPy area averaging (`q=75, method=1`) — zero `USGSImageryOnly` scraping!
  - Standalone `--layers hd` mode reads directly at `1024x1024` (or `512x512` for AK `z14-15`)
    from COG internal overviews (4x-16x fewer pixels than `z17`).
  - Zero-barrier sliding-window `ThreadPoolExecutor` + Hilbert-ordered reorder buffer streaming
    directly into `DirectPMTilesWriter` (zero SQLite `.mbtiles`, zero `pmtiles convert`,
    guaranteed `clustered=1` PMTiles v3, inline streaming SHA-256, durable intra-part resume).
  - Mandatory polygon clipping (2-mile buffered GeoJSON polygons when provided), part-level
    Hilbert sharding (`<= 160,000` tiles/part), strict `>= 15 GiB` disk floor, and strict
    isolation to `outland-35state-staging`.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import dataclasses
import datetime
import io
import json
import math
import os
import sys
import tempfile
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any

import numpy as np
from pmtiles.tile import TileType

from pipeline.sat.guards import (
    MIN_FREE_DISK_GIB,
    STAGING_BUCKET,
    assert_allowed_imagery_source,
    detect_runner_venue,
    enforce_disk_floor,
    redact_secrets,
    safe_unlink,
    validate_sat_checkpoint_key,
    validate_sat_r2_key,
    validate_sat_smoke_tmp_key,
    validate_state_code,
)
from pipeline.sat.pmtiles_stream import (
    DirectPMTilesWriter,
    PMTilesWriteResult,
    lat2y,
    lon2x,
    tile_bbox_ll,
    tile_bbox_wm,
    verify_sat_pmtiles,
    zxy_to_tileid,
    zxy_to_tileid_vec,
)
from pipeline.sat.sources import (
    MPC_NAIP_SAS_URL,
    MPC_S2_SAS_URL,
    USER_AGENT,
    CogAsset,
    ImageryRoute,
    SasTokenManager,
    bbox_intersects,
    query_cogs_for_route,
    resolve_imagery_route,
    split_antimeridian_bbox,
)

DEFAULT_MAX_TILES_PER_PART: int = 160_000
MAX_PART_BYTES_SOFT: int = int(3.5 * (1024 ** 3))
SAT_BASE_CLIP_MIN_ZOOM: int = 9

# Optimal GDAL /vsicurl/ HTTP/2 & range-coalescing environment for Azure Blob & AWS S3 COGs.
# Note: GDAL_CACHEMAX >= 100000 is interpreted as exact bytes by both os.environ and rasterio.Env!
OPTIMAL_GDAL_ENV: dict[str, Any] = {
    "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
    "GDAL_HTTP_VERSION": "2",
    "GDAL_HTTP_MULTIPLEX": "YES",
    "GDAL_HTTP_MERGE_CONSECUTIVE_RANGES": "YES",
    "GDAL_HTTP_MAX_RETRY": "5",
    "GDAL_HTTP_RETRY_DELAY": "1",
    "GDAL_HTTP_TIMEOUT": "30",
    "VSI_CACHE": True,
    "VSI_CACHE_SIZE": 268_435_456,      # 256 MiB shared VSI range cache (16 GiB GHA runners)
    "GDAL_CACHEMAX": 512 * 1024 * 1024, # 512 MiB GDAL raster block cache (bytes)
    "AWS_NO_SIGN_REQUEST": "YES",       # Public free S3 buckets (sentinel-cogs, kyfromabove, vtopendata-prd)
}


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_layers_arg(layers: str | list[str] | tuple[str, ...]) -> list[str]:
    if isinstance(layers, str):
        parts = [p.strip().lower() for p in layers.split(",") if p.strip()]
    else:
        parts = [str(p).strip().lower() for p in layers if str(p).strip()]
    if not parts:
        raise ValueError("layers must specify at least one of: sat_base, hd, z17")
    valid = {"sat_base", "hd", "z17"}
    for p in parts:
        if p not in valid:
            raise ValueError(f"Unsupported layer {p!r}; expected subset of {sorted(valid)}")
    # Preserve deterministic order: sat_base, hd, z17
    ordered = [x for x in ("sat_base", "hd", "z17") if x in parts]
    return ordered


def _part_filename(state_code: str, region_id: str, layer: str, part_index: int, part_total: int) -> str:
    st = state_code.lower()
    rid = region_id.lower()
    if layer == "sat_base":
        return f"{st}_sat_base_z0_13.pmtiles"
    suffix = "z17" if layer == "z17" else "z14_16"
    if part_total <= 1:
        return f"{st}_sat_{rid}_{suffix}.pmtiles"
    return f"{st}_sat_{rid}_{suffix}-part{part_index:04d}.pmtiles"


def _schema_layer_type(layer: str) -> str:
    if layer == "sat_base":
        return "sat_base"
    if layer == "hd":
        return "sat_hd"
    return "sat_z17"


def load_state_regions(
    state_code: str,
    *,
    registry_path: str | Path | None = None,
    regions_geojson: str | Path | None = None,
    load_geometry: bool = True,
) -> tuple[str, list[float], list[dict[str, Any]]]:
    """Load state name, state bbox, and regions (preferring 2-mile buffered GeoJSON polygons)."""
    st = validate_state_code(state_code, allow_national=False)
    state_name = st.upper()
    state_bbox: list[float] | None = None
    reg_entries: dict[str, dict[str, Any]] = {}

    if registry_path and Path(registry_path).exists():
        reg = json.loads(Path(registry_path).read_text(encoding="utf-8"))
        # Support both flat {st: {...}} and nested {"states": {st: {...}}} layouts
        states_map = reg.get("states", reg) if isinstance(reg, dict) else {}
        if st in states_map:
            cfg = states_map[st]
            state_name = str(cfg.get("name") or state_name)
            state_bbox = [float(v) for v in cfg["bbox"]]
            for r in cfg.get("regions") or []:
                rid = str(r["id"]).strip().lower()
                reg_entries[rid] = {
                    "id": rid,
                    "title": str(r.get("title") or rid.upper()),
                    "subtitle": str(r.get("subtitle") or ""),
                    "bbox": [float(v) for v in r["bbox"]],
                    "geom": None,
                    "polygon_clipped": False,
                    "legacy": bool(r.get("legacy", False)),
                }

    if regions_geojson and Path(regions_geojson).exists():
        shape_fn = None
        if load_geometry:
            from shapely.geometry import shape as shape_fn

        fc = json.loads(Path(regions_geojson).read_text(encoding="utf-8"))
        by_id: dict[str, tuple[int, dict[str, Any]]] = {}
        for feat in fc.get("features") or []:
            props = feat.get("properties") or {}
            rid = str(
                props.get("regionId") or props.get("id") or props.get("region_id") or ""
            ).strip().lower()
            if not rid:
                num = props.get("regionNum") or props.get("region_num") or props.get("REGION")
                if num is None:
                    continue
                rid = f"r{num}"
            kind = str(props.get("kind") or "").strip().lower()
            priority = 2 if "buffered" in kind else (1 if kind == "" else 0)
            title = str(
                props.get("regionName")
                or props.get("title")
                or props.get("name")
                or reg_entries.get(rid, {}).get("title")
                or rid.upper()
            )
            subtitle = str(props.get("subtitle") or reg_entries.get(rid, {}).get("subtitle") or "")
            geom = None
            if load_geometry and shape_fn is not None and feat.get("geometry"):
                geom = shape_fn(feat["geometry"])
                minx, miny, maxx, maxy = geom.bounds
                bbox = [round(minx, 6), round(miny, 6), round(maxx, 6), round(maxy, 6)]
            else:
                raw_bb = props.get("bbox") or reg_entries.get(rid, {}).get("bbox") or [0.0, 0.0, 0.0, 0.0]
                bbox = [float(v) for v in raw_bb]

            entry = {
                "id": rid,
                "title": title,
                "subtitle": subtitle,
                "bbox": bbox,
                "geom": geom,
                "polygon_clipped": geom is not None,
                "legacy": bool(props.get("legacy", reg_entries.get(rid, {}).get("legacy", False))),
            }
            prev = by_id.get(rid)
            if prev is None or priority >= prev[0]:
                by_id[rid] = (priority, entry)

        for rid, (_, entry) in by_id.items():
            reg_entries[rid] = entry

    def _sort_key(item: dict[str, Any]) -> tuple[int, int, str]:
        s = item["id"]
        if s.startswith("r") and s[1:].isdigit():
            return (0, int(s[1:]), s)
        return (1, 0, s)

    regions = sorted(reg_entries.values(), key=_sort_key)
    if state_bbox is None and regions:
        state_bbox = [
            min(r["bbox"][0] for r in regions),
            min(r["bbox"][1] for r in regions),
            max(r["bbox"][2] for r in regions),
            max(r["bbox"][3] for r in regions),
        ]
    if state_bbox is None:
        raise ValueError(
            f"No region definitions found for state {st!r} (provide --registry, --regions-geojson, or --bbox)."
        )
    return state_name, state_bbox, regions


def get_state_bboxes(
    state_code: str,
    *,
    registry_path: str | Path | None = None,
    state_bbox: list[float] | None = None,
    regions: list[dict[str, Any]] | None = None,
) -> list[list[float]]:
    """Return normalized non-wrapping WGS84 [w,s,e,n] bboxes covering the full state.

    Includes Alaska's `antimeridianBbox` (Western Aleutians r8 east of 180 deg) from
    `catalog/registry_35states.json`, plus any disjoint antimeridian or buffered region boxes.
    """
    st = validate_state_code(state_code, allow_national=False)
    raw_boxes: list[list[float]] = []

    if registry_path and Path(registry_path).exists():
        reg = json.loads(Path(registry_path).read_text(encoding="utf-8"))
        states_map = reg.get("states", reg) if isinstance(reg, dict) else {}
        cfg = states_map.get(st) if isinstance(states_map, dict) else None
        if isinstance(cfg, dict):
            if isinstance(cfg.get("bbox"), (list, tuple)) and len(cfg["bbox"]) == 4:
                raw_boxes.append([float(v) for v in cfg["bbox"]])
            anti = cfg.get("antimeridianBbox")
            if isinstance(anti, (list, tuple)) and len(anti) == 4:
                aw, as_, ae, an = [float(v) for v in anti]
                if aw < ae and as_ < an:
                    raw_boxes.append([aw, as_, ae, an])

    if not raw_boxes and state_bbox is not None and len(state_bbox) == 4:
        raw_boxes.append([float(v) for v in state_bbox])

    boxes: list[list[float]] = []
    for rb in raw_boxes:
        for sb in split_antimeridian_bbox(rb):
            if sb not in boxes:
                boxes.append(sb)

    if regions:
        for r in regions:
            rbb = r.get("bbox")
            if not isinstance(rbb, (list, tuple)) or len(rbb) != 4:
                continue
            for sb in split_antimeridian_bbox([float(v) for v in rbb]):
                covered = any(
                    b[0] <= sb[0] + 1e-6
                    and b[1] <= sb[1] + 1e-6
                    and b[2] >= sb[2] - 1e-6
                    and b[3] >= sb[3] - 1e-6
                    for b in boxes
                )
                if not covered:
                    merged = False
                    for b in boxes:
                        if bbox_intersects(b, sb):
                            b[0] = min(b[0], sb[0])
                            b[1] = min(b[1], sb[1])
                            b[2] = max(b[2], sb[2])
                            b[3] = max(b[3], sb[3])
                            merged = True
                            break
                    if not merged:
                        boxes.append(sb)

    if not boxes:
        raise ValueError(f"Unable to resolve state bboxes for {st!r}")
    return [[round(v, 6) for v in b] for b in boxes]


def _build_statewide_clip_geom(regions: list[dict[str, Any]]) -> Any:
    """Build a unified Shapely clipping geometry across buffered state regions, or None if unclipped."""
    if not regions or not any(r.get("geom") is not None for r in regions):
        return None
    from shapely.geometry import box as box_fn
    from shapely.ops import unary_union

    parts: list[Any] = []
    for r in regions:
        g = r.get("geom")
        if g is not None:
            if not g.is_empty:
                parts.append(g)
        elif isinstance(r.get("bbox"), (list, tuple)) and len(r["bbox"]) == 4:
            for sb in split_antimeridian_bbox([float(v) for v in r["bbox"]]):
                parts.append(box_fn(sb[0], sb[1], sb[2], sb[3]))
    if not parts:
        return None
    return unary_union(parts)


def _try_autoload_regions_geojson(state_code: str, tmp_dir: Path) -> Path | None:
    """Best-effort download of `states/{st}/regions/{st}_regions_buffered.geojson` from R2 staging."""
    st = validate_state_code(state_code, allow_national=False)
    r2_key = f"states/{st}/regions/{st}_regions_buffered.geojson"
    try:
        from pipeline.orchestrator import r2_sync

        fc = r2_sync.read_json_object(r2_key, bucket=STAGING_BUCKET)
        if isinstance(fc, dict) and fc.get("features"):
            dest = tmp_dir / f"{st}_regions_buffered.geojson"
            dest.write_text(json.dumps(fc), encoding="utf-8")
            return dest
    except Exception as exc:
        print(
            f"[sat][warn] Auto-load of {r2_key} from R2 skipped: "
            f"{type(exc).__name__}: {redact_secrets(str(exc))}",
            file=sys.stderr,
            flush=True,
        )
    return None


def _normalize_sat_base_inputs(
    bboxes: list[list[float]],
    clip_geom: Any,
) -> tuple[list[list[float]], Any]:
    sub_boxes: list[list[float]] = []
    for bb in bboxes:
        for sb in split_antimeridian_bbox(bb):
            if sb not in sub_boxes:
                sub_boxes.append(sb)
    if not sub_boxes or clip_geom is None:
        return sub_boxes, clip_geom
    from shapely.geometry import box as box_fn
    from shapely.ops import unary_union

    bounds_union = unary_union([box_fn(sb[0], sb[1], sb[2], sb[3]) for sb in sub_boxes])
    clipped = clip_geom.intersection(bounds_union)
    return sub_boxes, clipped


def enumerate_sat_base_tiles(
    bboxes: list[list[float]],
    *,
    z_min: int = 0,
    z_max: int = 13,
    clip_geom: Any = None,
    clip_min_zoom: int = SAT_BASE_CLIP_MIN_ZOOM,
) -> list[tuple[int, int, int]]:
    """Enumerate deduplicated `(z, x, y)` tiles for statewide `sat_base` (`z0..z13`).

    - `z < clip_min_zoom` (`z0..z8` by default): rectangular across all normalized `bboxes`
      (including Alaska's Western Aleutians `antimeridianBbox`) so low-zoom overviews never show gaps.
    - `z >= clip_min_zoom` (`z9..z13` by default): quadtree-pruned against `clip_geom` when provided
      so open ocean and out-of-state tiles are skipped while 100% of buffered land/islands are kept.
    """
    sub_boxes, eff_geom = _normalize_sat_base_inputs(bboxes, clip_geom)
    if not sub_boxes or z_min > z_max:
        return []

    jobs: list[tuple[int, int, int]] = []
    use_clip = eff_geom is not None and not eff_geom.is_empty
    rect_end = min(z_max, clip_min_zoom - 1) if use_clip else z_max

    for z in range(z_min, rect_end + 1):
        seen_z: set[tuple[int, int]] = set()
        for sb in sub_boxes:
            x1, x2 = lon2x(sb[0], z), lon2x(sb[2], z)
            y1, y2 = lat2y(sb[3], z), lat2y(sb[1], z)
            for y in range(y1, y2 + 1):
                for x in range(x1, x2 + 1):
                    if (x, y) not in seen_z:
                        seen_z.add((x, y))
                        jobs.append((z, x, y))

    if not use_clip or z_max < clip_min_zoom:
        return jobs

    from shapely.geometry import box as box_fn
    from shapely.prepared import prep

    pg = prep(eff_geom)
    z_start = max(z_min, clip_min_zoom)
    cur_full: list[tuple[int, int]] = []
    cur_partial: list[tuple[int, int]] = []
    seen_start: set[tuple[int, int]] = set()

    for sb in sub_boxes:
        x1, x2 = lon2x(sb[0], z_start), lon2x(sb[2], z_start)
        y1, y2 = lat2y(sb[3], z_start), lat2y(sb[1], z_start)
        for y in range(y1, y2 + 1):
            for x in range(x1, x2 + 1):
                if (x, y) in seen_start:
                    continue
                seen_start.add((x, y))
                tb = box_fn(*tile_bbox_ll(z_start, x, y))
                if not pg.intersects(tb):
                    continue
                jobs.append((z_start, x, y))
                if z_start < z_max:
                    if pg.contains(tb):
                        cur_full.append((x, y))
                    else:
                        cur_partial.append((x, y))

    for z in range(z_start + 1, z_max + 1):
        next_full: list[tuple[int, int]] = []
        next_partial: list[tuple[int, int]] = []
        is_leaf = z == z_max

        for px, py in cur_full:
            cx0, cy0 = px << 1, py << 1
            c00 = (cx0, cy0)
            c10 = (cx0 + 1, cy0)
            c01 = (cx0, cy0 + 1)
            c11 = (cx0 + 1, cy0 + 1)
            jobs.append((z, c00[0], c00[1]))
            jobs.append((z, c10[0], c10[1]))
            jobs.append((z, c01[0], c01[1]))
            jobs.append((z, c11[0], c11[1]))
            if not is_leaf:
                next_full.extend((c00, c10, c01, c11))

        for px, py in cur_partial:
            cx0, cy0 = px << 1, py << 1
            for dy in (0, 1):
                cy = cy0 + dy
                for dx in (0, 1):
                    cx = cx0 + dx
                    tb = box_fn(*tile_bbox_ll(z, cx, cy))
                    if not pg.intersects(tb):
                        continue
                    jobs.append((z, cx, cy))
                    if not is_leaf:
                        if pg.contains(tb):
                            next_full.append((cx, cy))
                        else:
                            next_partial.append((cx, cy))

        cur_full = next_full
        cur_partial = next_partial

    return jobs


def count_sat_base_tiles(
    bboxes: list[list[float]],
    *,
    z_min: int = 0,
    z_max: int = 13,
    clip_geom: Any = None,
    clip_min_zoom: int = SAT_BASE_CLIP_MIN_ZOOM,
) -> int:
    """Fast exact count matching `len(enumerate_sat_base_tiles(...))` via O(1) interior subtree math."""
    sub_boxes, eff_geom = _normalize_sat_base_inputs(bboxes, clip_geom)
    if not sub_boxes or z_min > z_max:
        return 0

    total = 0
    use_clip = eff_geom is not None and not eff_geom.is_empty
    rect_end = min(z_max, clip_min_zoom - 1) if use_clip else z_max

    for z in range(z_min, rect_end + 1):
        if len(sub_boxes) == 1:
            sb = sub_boxes[0]
            x1, x2 = lon2x(sb[0], z), lon2x(sb[2], z)
            y1, y2 = lat2y(sb[3], z), lat2y(sb[1], z)
            total += max(0, x2 - x1 + 1) * max(0, y2 - y1 + 1)
        else:
            seen_z: set[tuple[int, int]] = set()
            for sb in sub_boxes:
                x1, x2 = lon2x(sb[0], z), lon2x(sb[2], z)
                y1, y2 = lat2y(sb[3], z), lat2y(sb[1], z)
                for y in range(y1, y2 + 1):
                    for x in range(x1, x2 + 1):
                        seen_z.add((x, y))
            total += len(seen_z)

    if not use_clip or z_max < clip_min_zoom:
        return total

    from shapely.geometry import box as box_fn
    from shapely.prepared import prep

    pg = prep(eff_geom)
    z_start = max(z_min, clip_min_zoom)
    cur_partial: list[tuple[int, int]] = []
    seen_start: set[tuple[int, int]] = set()
    full_subtree_start = (4 ** (z_max - z_start + 1) - 1) // 3

    for sb in sub_boxes:
        x1, x2 = lon2x(sb[0], z_start), lon2x(sb[2], z_start)
        y1, y2 = lat2y(sb[3], z_start), lat2y(sb[1], z_start)
        for y in range(y1, y2 + 1):
            for x in range(x1, x2 + 1):
                if (x, y) in seen_start:
                    continue
                seen_start.add((x, y))
                tb = box_fn(*tile_bbox_ll(z_start, x, y))
                if not pg.intersects(tb):
                    continue
                if z_start < z_max and pg.contains(tb):
                    total += full_subtree_start
                else:
                    total += 1
                    if z_start < z_max:
                        cur_partial.append((x, y))

    for z in range(z_start + 1, z_max + 1):
        next_partial: list[tuple[int, int]] = []
        is_leaf = z == z_max
        full_subtree = (4 ** (z_max - z + 1) - 1) // 3
        for px, py in cur_partial:
            cx0, cy0 = px << 1, py << 1
            for dy in (0, 1):
                cy = cy0 + dy
                for dx in (0, 1):
                    cx = cx0 + dx
                    tb = box_fn(*tile_bbox_ll(z, cx, cy))
                    if not pg.intersects(tb):
                        continue
                    if not is_leaf and pg.contains(tb):
                        total += full_subtree
                    else:
                        total += 1
                        if not is_leaf:
                            next_partial.append((cx, cy))
        cur_partial = next_partial

    return total


@dataclasses.dataclass(slots=True)
class SuperTileWork:
    """One z14 super-tile with its Hilbert ID and compact polygon-clipped child representation.

    When `full_super=True`, all `side x side` child tiles at `z_max` are active with zero per-tile
    tuple allocation — cutting RAM by 64x and making statewide TX/AK planning < 1s!
    """

    hilbert14: int
    px: int
    py: int
    z_max: int
    child_count: int
    full_super: bool
    child_coords: list[tuple[int, int]] | None
    bbox_ll: tuple[float, float, float, float]

    def resolved_child_coords(self) -> list[tuple[int, int]]:
        if self.child_coords is not None:
            return self.child_coords
        dz = self.z_max - 14
        side = 1 << dz
        bx0, by0 = self.px << dz, self.py << dz
        return [(bx0 + dx, by0 + dy) for dy in range(side) for dx in range(side)]


@dataclasses.dataclass
class HilbertSuperGrid:
    """Compact NumPy-backed Hilbert-ordered z14 super-tile grid for instant planning & sharding."""

    z_max: int
    hilbert14: np.ndarray        # int64 (N,)
    px: np.ndarray               # int32 (N,)
    py: np.ndarray               # int32 (N,)
    child_count: np.ndarray      # int16 (N,)
    full_super: np.ndarray       # bool  (N,)
    partial_coords: dict[tuple[int, int], list[tuple[int, int]]]

    def __len__(self) -> int:
        return int(self.px.size)

    def part_bbox_ll(self, start: int, end: int, fallback: list[float]) -> list[float]:
        if end <= start:
            return [round(float(v), 6) for v in fallback]
        n14 = float(1 << 14)
        min_px = int(self.px[start:end].min())
        max_px = int(self.px[start:end].max())
        min_py = int(self.py[start:end].min())
        max_py = int(self.py[start:end].max())
        w = (min_px / n14) * 360.0 - 180.0
        e = ((max_px + 1) / n14) * 360.0 - 180.0
        no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * min_py / n14))))
        so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (max_py + 1) / n14))))
        return [round(w, 6), round(so, 6), round(e, 6), round(no, 6)]

    def materialize_slice(self, start: int, end: int) -> list[SuperTileWork]:
        """Materialize `SuperTileWork` objects ONLY for a single part slice `[start:end]`."""
        out: list[SuperTileWork] = []
        n14 = float(1 << 14)
        for i in range(start, end):
            px_i = int(self.px[i])
            py_i = int(self.py[i])
            sw = (px_i / n14) * 360.0 - 180.0
            se = ((px_i + 1) / n14) * 360.0 - 180.0
            no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * py_i / n14))))
            so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (py_i + 1) / n14))))
            is_full = bool(self.full_super[i])
            out.append(
                SuperTileWork(
                    hilbert14=int(self.hilbert14[i]),
                    px=px_i,
                    py=py_i,
                    z_max=self.z_max,
                    child_count=int(self.child_count[i]),
                    full_super=is_full,
                    child_coords=None if is_full else self.partial_coords.get((px_i, py_i)),
                    bbox_ll=(sw, so, se, no),
                )
            )
        return out


def enumerate_hilbert_grid(
    bbox_ll: list[float],
    z_max: int,
    *,
    geom: Any = None,
) -> HilbertSuperGrid:
    """Vectorized Hilbert-ordered z14 super-tile grid enumeration (sub-second even for AK & TX!)."""
    if z_max < 14:
        raise ValueError(f"Super-tile enumeration requires z_max >= 14, got {z_max}")
    dz = z_max - 14
    side = 1 << dz
    full_count = side * side
    sub_boxes = split_antimeridian_bbox(bbox_ll)
    partial_coords: dict[tuple[int, int], list[tuple[int, int]]] = {}

    if geom is None:
        # Ultra-fast 100% vectorized NumPy path for bbox regions!
        all_px_list: list[np.ndarray] = []
        all_py_list: list[np.ndarray] = []
        all_cnt_list: list[np.ndarray] = []
        all_full_list: list[np.ndarray] = []

        for sb in sub_boxes:
            x1, x2 = lon2x(sb[0], z_max), lon2x(sb[2], z_max)
            y1, y2 = lat2y(sb[3], z_max), lat2y(sb[1], z_max)
            sx1, sx2 = x1 >> dz, x2 >> dz
            sy1, sy2 = y1 >> dz, y2 >> dz
            xs = np.arange(sx1, sx2 + 1, dtype=np.int32)
            ys = np.arange(sy1, sy2 + 1, dtype=np.int32)
            if xs.size == 0 or ys.size == 0:
                continue

            # Exact clipped child counts per column sx and row sy!
            bx0 = xs.astype(np.int64) << dz
            cx_start = np.maximum(bx0, x1)
            cx_end = np.minimum(bx0 + side - 1, x2)
            dx_cnt = np.maximum(0, cx_end - cx_start + 1).astype(np.int16)

            by0 = ys.astype(np.int64) << dz
            cy_start = np.maximum(by0, y1)
            cy_end = np.minimum(by0 + side - 1, y2)
            dy_cnt = np.maximum(0, cy_end - cy_start + 1).astype(np.int16)

            gx, gy = np.meshgrid(xs, ys)
            cnt_grid = dy_cnt[:, None] * dx_cnt[None, :]
            full_grid = cnt_grid == full_count

            # Populate partial_coords ONLY for border tiles (top/bottom row & left/right col)!
            if not bool(full_grid.all()):
                b_rows, b_cols = np.nonzero(~full_grid)
                for r_i, c_i in zip(b_rows.tolist(), b_cols.tolist()):
                    sx_v = int(xs[c_i])
                    sy_v = int(ys[r_i])
                    pts = [
                        (x, y)
                        for y in range(int(cy_start[r_i]), int(cy_end[r_i]) + 1)
                        for x in range(int(cx_start[c_i]), int(cx_end[c_i]) + 1)
                    ]
                    if pts:
                        partial_coords[(sx_v, sy_v)] = pts

            all_px_list.append(gx.ravel())
            all_py_list.append(gy.ravel())
            all_cnt_list.append(cnt_grid.ravel())
            all_full_list.append(full_grid.ravel())

        if not all_px_list:
            empty64 = np.empty(0, dtype=np.int64)
            empty32 = np.empty(0, dtype=np.int32)
            return HilbertSuperGrid(z_max, empty64, empty32, empty32, np.empty(0, dtype=np.int16), np.empty(0, dtype=bool), {})

        px_arr = np.concatenate(all_px_list)
        py_arr = np.concatenate(all_py_list)
        cnt_arr = np.concatenate(all_cnt_list)
        full_arr = np.concatenate(all_full_list)
        h_arr = zxy_to_tileid_vec(14, px_arr, py_arr)
        order = np.argsort(h_arr, kind="mergesort")
        h_arr = h_arr[order]
        px_arr = px_arr[order]
        py_arr = py_arr[order]
        cnt_arr = cnt_arr[order]
        full_arr = full_arr[order]
        if len(sub_boxes) > 1 and h_arr.size > 1:
            uniq = np.ones(h_arr.size, dtype=bool)
            uniq[1:] = h_arr[1:] != h_arr[:-1]
            h_arr, px_arr, py_arr, cnt_arr, full_arr = h_arr[uniq], px_arr[uniq], py_arr[uniq], cnt_arr[uniq], full_arr[uniq]
        return HilbertSuperGrid(z_max, h_arr, px_arr, py_arr, cnt_arr, full_arr, partial_coords)

    # Polygon-clipped path: coarse z11 -> z14 prepared-geometry pruning (instant interior acceptance!)
    from shapely.geometry import box as box_fn
    from shapely.prepared import prep

    pg = prep(geom)
    seen_super: set[tuple[int, int]] = set()
    px_list: list[int] = []
    py_list: list[int] = []
    cnt_list: list[int] = []
    full_list: list[bool] = []
    n14 = float(1 << 14)

    for sb in sub_boxes:
        x1, x2 = lon2x(sb[0], z_max), lon2x(sb[2], z_max)
        y1, y2 = lat2y(sb[3], z_max), lat2y(sb[1], z_max)
        sx1, sx2 = x1 >> dz, x2 >> dz
        sy1, sy2 = y1 >> dz, y2 >> dz

        for sy in range(sy1, sy2 + 1):
            by0 = sy << dz
            y_full = (by0 >= y1) and (by0 + side - 1 <= y2)
            no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * sy / n14))))
            so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (sy + 1) / n14))))

            for sx in range(sx1, sx2 + 1):
                if (sx, sy) in seen_super:
                    continue
                sw = (sx / n14) * 360.0 - 180.0
                se = ((sx + 1) / n14) * 360.0 - 180.0
                sbox = box_fn(sw, so, se, no)
                if not pg.intersects(sbox):
                    continue
                full_inside = bool(pg.contains(sbox))
                bx0 = sx << dz
                x_full = (bx0 >= x1) and (bx0 + side - 1 <= x2)

                if full_inside and x_full and y_full:
                    seen_super.add((sx, sy))
                    px_list.append(sx)
                    py_list.append(sy)
                    cnt_list.append(full_count)
                    full_list.append(True)
                    continue

                children: list[tuple[int, int]] = []
                for dy in range(side):
                    y = by0 + dy
                    if y < y1 or y > y2:
                        continue
                    for dx in range(side):
                        x = bx0 + dx
                        if x < x1 or x > x2:
                            continue
                        if full_inside:
                            children.append((x, y))
                        else:
                            tw, ts, te, tn = tile_bbox_ll(z_max, x, y)
                            if pg.intersects(box_fn(tw, ts, te, tn)):
                                children.append((x, y))
                if children:
                    seen_super.add((sx, sy))
                    is_full = len(children) == full_count
                    px_list.append(sx)
                    py_list.append(sy)
                    cnt_list.append(len(children))
                    full_list.append(is_full)
                    if not is_full:
                        partial_coords[(sx, sy)] = children

    if not px_list:
        empty64 = np.empty(0, dtype=np.int64)
        empty32 = np.empty(0, dtype=np.int32)
        return HilbertSuperGrid(z_max, empty64, empty32, empty32, np.empty(0, dtype=np.int16), np.empty(0, dtype=bool), {})

    px_arr = np.asarray(px_list, dtype=np.int32)
    py_arr = np.asarray(py_list, dtype=np.int32)
    cnt_arr = np.asarray(cnt_list, dtype=np.int16)
    full_arr = np.asarray(full_list, dtype=bool)
    h_arr = zxy_to_tileid_vec(14, px_arr, py_arr)
    order = np.argsort(h_arr, kind="mergesort")
    return HilbertSuperGrid(z_max, h_arr[order], px_arr[order], py_arr[order], cnt_arr[order], full_arr[order], partial_coords)


def partition_hilbert_grid(
    grid: HilbertSuperGrid,
    max_tiles_per_part: int = DEFAULT_MAX_TILES_PER_PART,
    *,
    count_pyramid_z14_to_zmax: bool = False,
) -> list[tuple[int, int, int]]:
    """Split a `HilbertSuperGrid` into balanced `(start_idx, end_idx, tile_weight)` slices in milliseconds."""
    n = len(grid)
    if n == 0:
        return []

    if count_pyramid_z14_to_zmax and grid.z_max > 14:
        # Exact closed-form upper-level multiplier for z14..z_max (z15: 5/4, z16: 21/16, z17: 85/64)
        full_pyr = {14: 1, 15: 5, 16: 21, 17: 85}.get(grid.z_max, int(1 << (2 * (grid.z_max - 14))))
        base_full = 1 << (2 * (grid.z_max - 14))
        weights = np.where(
            grid.full_super,
            full_pyr,
            np.ceil(grid.child_count.astype(np.float64) * (full_pyr / base_full)).astype(np.int64),
        ).astype(np.int64)
    else:
        weights = grid.child_count.astype(np.int64)

    total_tiles = int(weights.sum())
    if max_tiles_per_part <= 0 or total_tiles <= max_tiles_per_part:
        return [(0, n, total_tiles)]

    num_parts = math.ceil(total_tiles / max_tiles_per_part)
    target_per_part = math.ceil(total_tiles / num_parts)
    cumsum = np.cumsum(weights)

    slices: list[tuple[int, int, int]] = []
    start = 0
    while start < n:
        base_sum = int(cumsum[start - 1]) if start > 0 else 0
        rem_parts = max(1, num_parts - len(slices))
        if rem_parts == 1:
            end = n
            w_slice = int(cumsum[end - 1]) - base_sum
            if w_slice <= max_tiles_per_part:
                slices.append((start, end, w_slice))
                break
        cap_sum = base_sum + min(max_tiles_per_part, target_per_part if rem_parts > 1 else max_tiles_per_part)
        end = int(np.searchsorted(cumsum, cap_sum, side="right"))
        if end <= start:
            end = start + 1
        # Ensure we strictly stay <= max_tiles_per_part unless single super-tile exceeds it
        while end > start + 1 and (int(cumsum[end - 1]) - base_sum) > max_tiles_per_part:
            end -= 1
        slices.append((start, end, int(cumsum[end - 1]) - base_sum))
        start = end
    return slices


def enumerate_hilbert_supertiles(
    bbox_ll: list[float],
    z_max: int,
    *,
    geom: Any = None,
) -> list[SuperTileWork]:
    """Convenience wrapper returning materialized `SuperTileWork` objects in strict Hilbert order."""
    grid = enumerate_hilbert_grid(bbox_ll, z_max, geom=geom)
    return grid.materialize_slice(0, len(grid))


def partition_supertiles(
    super_entries: list[SuperTileWork],
    max_tiles_per_part: int = DEFAULT_MAX_TILES_PER_PART,
    *,
    count_pyramid_z14_to_zmax: bool = False,
) -> list[list[SuperTileWork]]:
    """Deterministically split Hilbert-ordered super-tiles into balanced parts `<= max_tiles_per_part`."""
    if not super_entries:
        return []

    full_pyr_weights = {14: 1, 15: 5, 16: 21, 17: 85}

    def _entry_tile_weight(e: SuperTileWork) -> int:
        if not count_pyramid_z14_to_zmax or e.z_max <= 14:
            return e.child_count
        if e.full_super:
            return full_pyr_weights.get(e.z_max, e.child_count)
        coords = e.resolved_child_coords()
        extra = 0
        cur_z = e.z_max - 1
        pts = set(coords)
        while cur_z >= 14:
            pts = {(x >> 1, y >> 1) for x, y in pts}
            extra += len(pts)
            cur_z -= 1
        return e.child_count + extra

    weights = [_entry_tile_weight(e) for e in super_entries]
    total_tiles = sum(weights)
    if max_tiles_per_part <= 0 or total_tiles <= max_tiles_per_part:
        return [super_entries]

    num_parts = math.ceil(total_tiles / max_tiles_per_part)
    target_per_part = math.ceil(total_tiles / num_parts)

    parts: list[list[SuperTileWork]] = []
    cur: list[SuperTileWork] = []
    cur_weight = 0
    for entry, w in zip(super_entries, weights):
        if cur and (cur_weight + w > max_tiles_per_part or (cur_weight >= target_per_part and len(parts) + 1 < num_parts)):
            parts.append(cur)
            cur = []
            cur_weight = 0
        cur.append(entry)
        cur_weight += w
    if cur:
        parts.append(cur)
    return parts


def _supertiles_bbox_ll(super_entries: list[SuperTileWork], fallback: list[float]) -> list[float]:
    if not super_entries:
        return [round(float(v), 6) for v in fallback]
    min_w = min(e.bbox_ll[0] for e in super_entries)
    min_s = min(e.bbox_ll[1] for e in super_entries)
    max_e = max(e.bbox_ll[2] for e in super_entries)
    max_n = max(e.bbox_ll[3] for e in super_entries)
    return [round(min_w, 6), round(min_s, 6), round(max_e, 6), round(max_n, 6)]


def downsample_2x2_masked(rgb: np.ndarray, filled: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Vectorized C-speed NumPy 2x2 masked area downsample (zero black halo on nodata seams).

    Input:  rgb `(2H, 2W, 3)` uint8, filled `(2H, 2W)` bool
    Output: rgb `(H, W, 3)` uint8, filled `(H, W)` bool
    """
    h2, w2, _ = rgb.shape
    h, w = h2 // 2, w2 // 2
    m = filled.reshape(h, 2, w, 2)
    counts = m.sum(axis=(1, 3), dtype=np.uint16)  # (H, W) in 0..4
    out_filled = counts > 0

    # Zero out unfilled pixels before summing so nodata never bleeds black into valid edges.
    masked_rgb = (rgb * filled[:, :, None]).astype(np.uint16, copy=False)
    sums = masked_rgb.reshape(h, 2, w, 2, 3).sum(axis=(1, 3))  # (H, W, 3) uint16
    denom = np.maximum(counts, 1)[:, :, None]
    out_rgb = ((sums + (denom >> 1)) // denom).astype(np.uint8)
    return out_rgb, out_filled


def _is_blank_rgb(rgb: np.ndarray) -> bool:
    """Detect all-black/nodata tiles and near-black fringe tiles that lossy VP8 WebP
    would quantize down to all-black (`max <= 2` and `mean < 1.0`)."""
    mean_val = float(rgb.mean())
    if mean_val < 1.0 and int(rgb.max()) <= 24:
        return True
    if mean_val < 1.0 and float((rgb > 3).mean()) < 0.005:
        return True
    return False


def _webp_decodes_blank(payload: bytes) -> bool:
    """Verify encoded WebP bytes will not trip `verify_sat_pmtiles()` all-black check."""
    from PIL import Image

    with Image.open(io.BytesIO(payload)) as dec_im:
        dec = np.asarray(dec_im.convert("RGB"), dtype=np.uint8)
        return int(dec.max()) <= 2 and float(dec.mean()) < 1.0


def _encode_webp_tile(rgb_256: np.ndarray, quality: int, method: int = 1) -> bytes:
    from PIL import Image

    im = Image.fromarray(rgb_256, mode="RGB")
    buf = io.BytesIO()
    im.save(buf, format="WEBP", quality=quality, method=method)
    return buf.getvalue()


def choose_cog_overview_level(asset_gsd_m: float, center_lat: float, z_max: int) -> int | None:
    """Pick the coarsest power-of-2 COG overview that STILL strictly oversamples `z_max` pixels.

    Examples (mid-latitude ~40°N, z17 target ~0.91 m/px, z16 target ~1.83 m/px):
      - 30cm NAIP at z17 -> OVERVIEW_LEVEL=0 (2x = 0.60m <= 0.86m) -> 2.4x-4x faster, zero blur!
      - 30cm NAIP at z16 -> OVERVIEW_LEVEL=1 (4x = 1.20m <= 1.74m) -> 6x-12x faster!
      - 60cm NAIP at z16 -> OVERVIEW_LEVEL=0 (2x = 1.20m <= 1.74m) -> 3x-4x faster!
      - 15cm KY/VT leaf-off at z17 -> OVERVIEW_LEVEL=1 (4x = 0.60m <= 0.86m) -> 8x-16x faster!
      - 60cm NAIP at z17 -> None (native 0.60m, preserves full crispness).
    """
    if asset_gsd_m <= 0.0:
        return None
    cos_lat = max(0.20, math.cos(math.radians(abs(center_lat))))
    target_gsd_m = (156543.03392 * cos_lat) / float(1 << z_max)
    max_allowed_gsd = target_gsd_m * 0.95
    best: int | None = None
    for ovr_idx in range(4):
        factor = 1 << (ovr_idx + 1)
        if asset_gsd_m * factor <= max_allowed_gsd:
            best = ovr_idx
        else:
            break
    return best


class ThreadLocalCogVrtPool:
    """Per-worker LRU cache of open `rasterio` + `WarpedVRT(EPSG:3857)` handles with SAS refresh."""

    def __init__(
        self,
        sas_managers: dict[str, SasTokenManager],
        max_open: int = 16,
        *,
        z_max: int = 17,
        center_lat: float = 39.0,
        enable_overview_selection: bool = True,
    ) -> None:
        self._sas_managers = sas_managers
        self._max_open = max_open
        self._z_max = z_max
        self._center_lat = center_lat
        self._enable_overview_selection = enable_overview_selection
        self._local = threading.local()
        self._all_lock = threading.Lock()
        self._all_caches: list[OrderedDict[str, dict[str, Any]]] = []

    def _cache(self) -> OrderedDict[str, dict[str, Any]]:
        c = getattr(self._local, "cache", None)
        if c is None:
            c = OrderedDict()
            self._local.cache = c
            with self._all_lock:
                self._all_caches.append(c)
        return c

    def get_src(self, asset: CogAsset, *, force_reopen: bool = False):
        import rasterio

        href = assert_allowed_imagery_source(asset.href)
        ovr_lvl = (
            choose_cog_overview_level(asset.gsd, self._center_lat, self._z_max)
            if self._enable_overview_selection
            else None
        )
        cache_key = f"{href}|ovr={ovr_lvl}"
        cache = self._cache()
        if not force_reopen and cache_key in cache:
            entry = cache.pop(cache_key)
            if not asset.requires_sas or (time.time() - entry["opened_at"]) < 1400:
                cache[cache_key] = entry
                return entry["src"]
            self._close_entry(entry)
        elif cache_key in cache:
            self._close_entry(cache.pop(cache_key))

        while len(cache) >= self._max_open:
            _, old = cache.popitem(last=False)
            self._close_entry(old)

        open_url = href
        if asset.requires_sas:
            coll = asset.sas_collection or "naip"
            mgr = self._sas_managers.get(coll)
            if mgr is None:
                sas_url = MPC_S2_SAS_URL if coll == "sentinel-2-l2a" else MPC_NAIP_SAS_URL
                mgr = SasTokenManager(sas_url=sas_url)
                self._sas_managers[coll] = mgr
            open_url = mgr.sign_href(href, force_refresh=force_reopen)

        open_kwargs: dict[str, Any] = {}
        if ovr_lvl is not None:
            open_kwargs["OVERVIEW_LEVEL"] = ovr_lvl
        try:
            src = rasterio.open(open_url, **open_kwargs)
        except Exception:
            # Graceful fallback if a specific COG lacks the requested overview level
            src = rasterio.open(open_url)

        entry = {"src": src, "vrt": None, "opened_at": time.time()}
        cache[cache_key] = entry
        return src

    def get_vrt(self, asset: CogAsset, *, force_reopen: bool = False):
        from rasterio.enums import Resampling
        from rasterio.vrt import WarpedVRT

        src = self.get_src(asset, force_reopen=force_reopen)
        href = assert_allowed_imagery_source(asset.href)
        ovr_lvl = (
            choose_cog_overview_level(asset.gsd, self._center_lat, self._z_max)
            if self._enable_overview_selection
            else None
        )
        cache_key = f"{href}|ovr={ovr_lvl}"
        entry = self._cache()[cache_key]
        if entry.get("vrt") is None:
            entry["vrt"] = WarpedVRT(
                src,
                crs="EPSG:3857",
                resampling=Resampling.bilinear,
                src_nodata=asset.src_nodata,
                nodata=0,
                warp_mem_limit=128,
            )
        return entry["vrt"]

    def close_all(self) -> None:
        with self._all_lock:
            for cache in self._all_caches:
                for entry in list(cache.values()):
                    self._close_entry(entry)
                cache.clear()
            self._all_caches.clear()

    @staticmethod
    def _close_entry(entry: dict[str, Any]) -> None:
        for k in ("vrt", "src"):
            obj = entry.get(k)
            if obj is not None:
                try:
                    obj.close()
                except Exception:
                    pass


class _SpatialCogIndex:
    """Fast O(1) cell-grid spatial index for super-tile -> overlapping CogAsset lookup."""

    def __init__(self, cogs: list[CogAsset], cell_deg: float = 0.125) -> None:
        self._cell = cell_deg
        self._grid: dict[tuple[int, int], list[CogAsset]] = {}
        for cog in cogs:
            for w, s, e, n in split_antimeridian_bbox(cog.bbox):
                gx1, gx2 = int(math.floor(w / cell_deg)), int(math.floor(e / cell_deg))
                gy1, gy2 = int(math.floor(s / cell_deg)), int(math.floor(n / cell_deg))
                for gx in range(gx1, gx2 + 1):
                    for gy in range(gy1, gy2 + 1):
                        self._grid.setdefault((gx, gy), []).append(cog)

    def query(self, bbox_ll: tuple[float, float, float, float]) -> list[CogAsset]:
        q_boxes = split_antimeridian_bbox(bbox_ll)
        seen: set[str] = set()
        hits: list[CogAsset] = []
        for qw, qs, qe, qn in q_boxes:
            gx1, gx2 = int(math.floor(qw / self._cell)), int(math.floor(qe / self._cell))
            gy1, gy2 = int(math.floor(qs / self._cell)), int(math.floor(qn / self._cell))
            for gx in range(gx1, gx2 + 1):
                for gy in range(gy1, gy2 + 1):
                    for c in self._grid.get((gx, gy), ()):
                        if c.id not in seen and bbox_intersects(bbox_ll, c.bbox):
                            seen.add(c.id)
                            hits.append(c)
        # Prefer lowest cloud score (for S2), newest year (for NAIP), finest GSD, and HIGHEST
        # overlap area with this super-tile so full-coverage quads always run BEFORE 300m edge collars!
        tile_area = sum(max(1e-9, qb[2] - qb[0]) * max(1e-9, qb[3] - qb[1]) for qb in q_boxes)

        def _overlap_frac(c: CogAsset) -> float:
            ov = 0.0
            for cw, cs, ce, cn in split_antimeridian_bbox(c.bbox):
                for qw, qs, qe, qn in q_boxes:
                    ow = max(0.0, min(qe, ce) - max(qw, cw))
                    oh = max(0.0, min(qn, cn) - max(qs, cs))
                    ov += ow * oh
            return ov / tile_area

        hits.sort(key=lambda c: (c.cloud_cover, -c.year, c.gsd, -round(_overlap_frac(c), 3), c.id))
        return hits


def _render_supertile_canvas(
    px: int,
    py: int,
    canvas_px: int,
    hits: list[CogAsset],
    vrt_pool: ThreadLocalCogVrtPool,
    err_lock: threading.Lock,
    err_logged: list[int],
    *,
    max_composite_cogs: int = 4,
) -> tuple[np.ndarray, np.ndarray, bool]:
    """Composite up to `max_composite_cogs` overlapping COGs into `(canvas_px, canvas_px, 3)` RGB."""
    from rasterio.enums import Resampling
    from rasterio.transform import from_bounds as tf_from_bounds
    from rasterio.warp import reproject, transform_bounds
    from rasterio.windows import Window, from_bounds

    xmin, ymin, xmax, ymax = tile_bbox_wm(14, px, py)
    dst_transform = tf_from_bounds(xmin, ymin, xmax, ymax, canvas_px, canvas_px)
    canvas = np.zeros((canvas_px, canvas_px, 3), dtype=np.uint8)
    filled = np.zeros((canvas_px, canvas_px), dtype=bool)
    had_transient_err = False

    for asset in hits[:max_composite_cogs]:
        if filled.all():
            break
        arr = None
        last_exc: Exception | None = None
        for attempt in range(3):
            try:
                src = vrt_pool.get_src(asset, force_reopen=(attempt > 0))
                indexes = list(asset.bands)
                if src.count < max(indexes):
                    indexes = [1, 1, 1] if src.count == 1 else list(range(1, min(4, src.count + 1)))

                used_direct = False
                if src.crs is not None:
                    try:
                        sb = transform_bounds("EPSG:3857", src.crs, xmin, ymin, xmax, ymax, densify_pts=8)
                        raw_win = from_bounds(*sb, transform=src.transform)
                        # Pad 2px for clean bilinear resampling at window borders
                        pad_win = Window(
                            math.floor(raw_win.col_off) - 2,
                            math.floor(raw_win.row_off) - 2,
                            math.ceil(raw_win.width) + 4,
                            math.ceil(raw_win.height) + 4,
                        )
                        full_src = Window(0, 0, src.width, src.height)
                        try:
                            swin = pad_win.intersection(full_src)
                        except Exception:
                            arr = None
                            last_exc = None
                            used_direct = True
                            break
                        if swin.width < 1.0 or swin.height < 1.0:
                            arr = None
                            last_exc = None
                            used_direct = True
                            break
                        # Direct single-pass coalesced COG read + in-memory reproject (~1.55x faster than WarpedVRT)
                        if swin.width <= 6144 and swin.height <= 6144:
                            raw = src.read(indexes=indexes, window=swin)
                            arr = np.zeros((3, canvas_px, canvas_px), dtype=np.uint8)
                            reproject(
                                source=raw[:3],
                                destination=arr,
                                src_transform=src.window_transform(swin),
                                src_crs=src.crs,
                                dst_transform=dst_transform,
                                dst_crs="EPSG:3857",
                                resampling=Resampling.bilinear,
                                src_nodata=asset.src_nodata,
                                dst_nodata=0,
                            )
                            used_direct = True
                    except Exception as direct_exc:
                        # Only fall back to WarpedVRT on CRS/window math edge cases; re-raise network/IO errors for retry
                        if "rasterioioerror" in type(direct_exc).__name__.lower() or "read failed" in str(direct_exc).lower():
                            raise

                if not used_direct:
                    vrt = vrt_pool.get_vrt(asset, force_reopen=False)
                    win = from_bounds(xmin, ymin, xmax, ymax, transform=vrt.transform)
                    full_win = Window(0, 0, vrt.width, vrt.height)
                    try:
                        inter = win.intersection(full_win)
                    except Exception:
                        arr = None
                        last_exc = None
                        break
                    if inter.width < 1.0 or inter.height < 1.0:
                        arr = None
                        last_exc = None
                        break
                    cx0 = max(0, min(canvas_px, int(round((inter.col_off - win.col_off) * canvas_px / win.width))))
                    cx1 = max(0, min(canvas_px, int(round((inter.col_off + inter.width - win.col_off) * canvas_px / win.width))))
                    cy0 = max(0, min(canvas_px, int(round((inter.row_off - win.row_off) * canvas_px / win.height))))
                    cy1 = max(0, min(canvas_px, int(round((inter.row_off + inter.height - win.row_off) * canvas_px / win.height))))
                    if cx1 <= cx0 or cy1 <= cy0:
                        arr = None
                        last_exc = None
                        break
                    sub = vrt.read(
                        indexes=indexes,
                        window=inter,
                        out_shape=(len(indexes), cy1 - cy0, cx1 - cx0),
                    )
                    arr = np.zeros((3, canvas_px, canvas_px), dtype=np.uint8)
                    arr[:, cy0:cy1, cx0:cx1] = sub[:3]

                last_exc = None
                break
            except Exception as exc:
                last_exc = exc
                low_msg = str(exc).lower()
                with err_lock:
                    if err_logged[0] < 12:
                        err_logged[0] += 1
                        print(
                            f"  [COG-ERR #{err_logged[0]}] attempt={attempt + 1} {asset.id}: "
                            f"{type(exc).__name__}: {redact_secrets(str(exc))}",
                            flush=True,
                        )
                if "404" in low_msg or "does not exist" in low_msg or "not found" in low_msg:
                    break
                time.sleep(0.8 * (attempt + 1))

        if last_exc is not None:
            low_msg = str(last_exc).lower()
            if not ("404" in low_msg or "does not exist" in low_msg or "not found" in low_msg):
                had_transient_err = True
        if arr is None or arr.shape != (3, canvas_px, canvas_px):
            continue

        rgb = np.transpose(arr, (1, 2, 0))
        valid = (rgb[:, :, 0] | rgb[:, :, 1] | rgb[:, :, 2]) > 0
        write_mask = valid & (~filled)
        if write_mask.any():
            canvas[write_mask] = rgb[write_mask]
            filled |= write_mask
        # Avoid downloading extra prior-cycle COGs just to fill isolated dark shadow pixels (0,0,0)
        # once >=99.5% of the super-tile is already populated (whether from 1 full quad or 2 seam quads)!
        if float(filled.mean()) >= 0.995:
            break

    return canvas, filled, had_transient_err


def _slice_pyramid_tiles(
    entry: SuperTileWork,
    canvas: np.ndarray,
    filled: np.ndarray,
    *,
    build_z17: bool,
    build_hd: bool,
    hd_z_min: int,
    hd_z_max: int,
    z17_quality: int,
    hd_quality: int,
    webp_method: int = 1,
) -> tuple[list[tuple[int, int, int, bytes]], list[tuple[int, int, int, bytes]]]:
    """Slice z17 tiles and/or downsample z16->z15->z14 tiles from ONE super-tile RGB canvas."""
    z17_tiles: list[tuple[int, int, int, bytes]] = []
    hd_tiles: list[tuple[int, int, int, bytes]] = []

    cur_rgb = canvas
    cur_filled = filled
    cur_z = entry.z_max
    active_coords = set(entry.resolved_child_coords())

    # Emit leaf zoom first, then step down 2x2 per zoom level down to z14!
    while cur_z >= 14:
        dz = cur_z - 14
        bx0, by0 = entry.px << dz, entry.py << dz
        want_this_z = (cur_z == 17 and build_z17) or (build_hd and hd_z_min <= cur_z <= hd_z_max)

        if want_this_z:
            q = z17_quality if cur_z == 17 else hd_quality
            target_list = z17_tiles if cur_z == 17 else hd_tiles
            for x, y in sorted(active_coords):
                dx, dy = x - bx0, y - by0
                y0, x0 = dy * 256, dx * 256
                tile_mask = cur_filled[y0:y0 + 256, x0:x0 + 256]
                if not tile_mask.any():
                    continue
                tile_rgb = cur_rgb[y0:y0 + 256, x0:x0 + 256]
                if _is_blank_rgb(tile_rgb):
                    continue
                payload = _encode_webp_tile(tile_rgb, quality=q, method=webp_method)
                if float(tile_rgb.mean()) < 2.0 and _webp_decodes_blank(payload):
                    continue
                target_list.append((cur_z, x, y, payload))

        if cur_z == 14 or not build_hd or cur_z <= hd_z_min:
            break
        cur_rgb, cur_filled = downsample_2x2_masked(cur_rgb, cur_filled)
        active_coords = {(x >> 1, y >> 1) for x, y in active_coords}
        cur_z -= 1

    return z17_tiles, hd_tiles


def _synthesize_missing_xyz_parents(
    writer: DirectPMTilesWriter,
    missing_by_zoom: dict[int, list[tuple[int, int, str]]],
    *,
    quality: int = 75,
    webp_method: int = 1,
) -> tuple[int, int, dict[int, int]]:
    """Bottom-up backfill for missing mid-zoom XYZ tiles (e.g. upstream HTTP 404 cache holes).

    Upstream USGS National Map `USGSImageryOnly` returns HTTP 404 across large mid-zoom regions
    (AK west of -146 deg W at z9-z11; HI statewide at z9) even when higher-zoom tiles exist
    (z10-z13 in HI; z11-z13 or z12-z13 in AK). Iterating bottom-up from the highest missing zoom
    down to the lowest lets each synthesized zoom feed its parent (z12 -> z11 -> z10 -> z9) with
    zero extra HTTP requests. Tiles with 0 existing `z+1` children (open ocean) are skipped to
    prevent archive bloat; partial coastal/island tiles (1-3 children) pre-fill missing quadrants
    from the nearest lower-zoom ancestor (`1 <= z - az <= 6`) before compositing child imagery.
    """
    from PIL import Image

    if not missing_by_zoom:
        return 0, 0, {}
    if not (hasattr(writer, "get_bucket_tile_map") and hasattr(writer, "read_bucket_tile")):
        return 0, 0, {}

    synthesized_total = 0
    synthesized_from_404 = 0
    per_zoom_counts: dict[int, int] = {}

    anc_maps: dict[int, dict[int, tuple[int, int]]] = {}
    anc_img_cache: OrderedDict[tuple[int, int], Any] = OrderedDict()

    def _get_anc_map(az: int) -> dict[int, tuple[int, int]]:
        m = anc_maps.get(az)
        if m is None:
            m = writer.get_bucket_tile_map(az)
            anc_maps[az] = m
        return m

    def _load_ancestor_rgb(z: int, x: int, y: int) -> np.ndarray | None:
        for dz in range(1, min(z, 6) + 1):
            az = z - dz
            amap = _get_anc_map(az)
            if not amap:
                continue
            ax, ay = x >> dz, y >> dz
            atid = zxy_to_tileid(az, ax, ay)
            loc = amap.get(atid)
            if loc is None:
                continue
            ckey = (az, atid)
            anc_im = anc_img_cache.get(ckey)
            if anc_im is not None:
                anc_img_cache.move_to_end(ckey)
            else:
                raw = writer.read_bucket_tile(az, loc[0], loc[1])
                with Image.open(io.BytesIO(raw)) as im:
                    anc_im = im.convert("RGB")
                    if anc_im.size != (256, 256):
                        anc_im = anc_im.resize((256, 256), Image.Resampling.BILINEAR)
                anc_img_cache[ckey] = anc_im
                while len(anc_img_cache) > 32:
                    anc_img_cache.popitem(last=False)
            step = 256 >> dz
            sub_x = x - (ax << dz)
            sub_y = y - (ay << dz)
            left = sub_x * step
            top = sub_y * step
            crop = anc_im.crop((left, top, left + step, top + step)).resize(
                (512, 512), Image.Resampling.BILINEAR
            )
            return np.asarray(crop, dtype=np.uint8)
        return None

    for z in sorted(missing_by_zoom.keys(), reverse=True):
        child_map = writer.get_bucket_tile_map(z + 1)
        if not child_map:
            continue
        existing_z = writer.get_bucket_tile_map(z)
        candidates = sorted(
            missing_by_zoom[z],
            key=lambda item: zxy_to_tileid(z, item[0], item[1]),
        )
        z_synth = 0
        for x, y, orig_status in candidates:
            tid = zxy_to_tileid(z, x, y)
            if tid in existing_z:
                continue
            cx0, cy0 = x << 1, y << 1
            avail: list[tuple[int, int, int, int]] = []
            for dy in (0, 1):
                for dx in (0, 1):
                    loc = child_map.get(zxy_to_tileid(z + 1, cx0 + dx, cy0 + dy))
                    if loc is not None:
                        avail.append((dx, dy, loc[0], loc[1]))
            if not avail:
                continue

            canvas = np.zeros((512, 512, 3), dtype=np.uint8)
            filled = np.zeros((512, 512), dtype=bool)
            has_anc = False
            if len(avail) < 4:
                anc_rgb = _load_ancestor_rgb(z, x, y)
                if anc_rgb is not None:
                    canvas[:, :, :] = anc_rgb
                    filled[:, :] = True
                    has_anc = True

            for dx, dy, off, length in avail:
                raw = writer.read_bucket_tile(z + 1, off, length)
                with Image.open(io.BytesIO(raw)) as cim:
                    rgb_im = cim.convert("RGB")
                    if rgb_im.size != (256, 256):
                        rgb_im = rgb_im.resize((256, 256), Image.Resampling.BILINEAR)
                    c_rgb = np.asarray(rgb_im, dtype=np.uint8)
                y0, x0 = dy * 256, dx * 256
                if has_anc:
                    valid = (c_rgb[:, :, 0] | c_rgb[:, :, 1] | c_rgb[:, :, 2]) > 0
                    quad = canvas[y0 : y0 + 256, x0 : x0 + 256]
                    quad[valid] = c_rgb[valid]
                else:
                    canvas[y0 : y0 + 256, x0 : x0 + 256] = c_rgb
                    filled[y0 : y0 + 256, x0 : x0 + 256] = True

            out_rgb, _ = downsample_2x2_masked(canvas, filled)
            if _is_blank_rgb(out_rgb):
                continue
            payload = _encode_webp_tile(out_rgb, quality=quality, method=webp_method)
            if float(out_rgb.mean()) < 2.0 and _webp_decodes_blank(payload):
                continue
            writer.write_tile(z, x, y, payload)
            existing_z[tid] = (0, 0)
            z_synth += 1
            synthesized_total += 1
            if orig_status == "404":
                synthesized_from_404 += 1

        if z_synth > 0:
            per_zoom_counts[z] = z_synth
            anc_maps.pop(z, None)

    return synthesized_total, synthesized_from_404, per_zoom_counts


async def _fetch_xyz_tiles_async(
    tile_url_template: str,
    jobs: list[tuple[int, int, int]],
    writer: DirectPMTilesWriter,
    *,
    quality: int = 75,
    concurrency: int = 32,
    webp_method: int = 1,
    fill_missing_parents: bool = True,
) -> tuple[int, int, int]:
    """High-throughput async HTTP pooled XYZ tile fetcher -> DirectPMTilesWriter (z0-13 & HI fallback)."""
    import aiohttp
    from PIL import Image

    assert_allowed_imagery_source(tile_url_template)
    sem = asyncio.Semaphore(max(4, min(64, concurrency)))
    written = 0
    http_errors = 0
    nodata_404 = 0
    missing_by_zoom: dict[int, list[tuple[int, int, str]]] = {}

    connector = aiohttp.TCPConnector(limit=max(8, concurrency * 2), ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=20, connect=8)

    async def _fetch_one(session: aiohttp.ClientSession, z: int, x: int, y: int):
        url = tile_url_template.format(z=z, x=x, y=y)
        async with sem:
            for attempt in range(4):
                try:
                    async with session.get(url) as resp:
                        if resp.status == 200:
                            raw = await resp.read()
                            if not raw:
                                return ("404", z, x, y, None)
                            with Image.open(io.BytesIO(raw)) as im:
                                rgb = im.convert("RGB")
                                if rgb.size != (256, 256):
                                    rgb = rgb.resize((256, 256), Image.Resampling.BILINEAR)
                                arr = np.asarray(rgb, dtype=np.uint8)
                                if _is_blank_rgb(arr):
                                    return ("404", z, x, y, None)
                                buf = io.BytesIO()
                                rgb.save(buf, format="WEBP", quality=quality, method=webp_method)
                                payload = buf.getvalue()
                                if float(arr.mean()) < 2.0 and _webp_decodes_blank(payload):
                                    return ("404", z, x, y, None)
                                return ("ok", z, x, y, payload)
                        if resp.status == 404:
                            return ("404", z, x, y, None)
                except Exception:
                    pass
                await asyncio.sleep(0.35 * (attempt + 1))
            return ("err", z, x, y, None)

    # Sort jobs by (z, hilbert_id) and process in streaming chunks so DirectPMTilesWriter stays clustered!
    sorted_jobs = sorted(jobs, key=lambda t: zxy_to_tileid(t[0], t[1], t[2]))
    total_jobs = len(sorted_jobs)
    t_fetch0 = time.perf_counter()
    last_log = t_fetch0
    headers = {"User-Agent": USER_AGENT}
    async with aiohttp.ClientSession(connector=connector, timeout=timeout, headers=headers) as session:
        chunk_size = max(128, concurrency * 8)
        for start in range(0, total_jobs, chunk_size):
            batch_jobs = sorted_jobs[start:start + chunk_size]
            tasks = [asyncio.create_task(_fetch_one(session, z, x, y)) for (z, x, y) in batch_jobs]
            results = await asyncio.gather(*tasks)
            # Commit in exact Hilbert order!
            for status, z, x, y, payload in results:
                if status == "ok" and payload:
                    writer.write_tile(z, x, y, payload)
                    written += 1
                elif status == "404":
                    nodata_404 += 1
                    missing_by_zoom.setdefault(z, []).append((x, y, "404"))
                else:
                    http_errors += 1
                    missing_by_zoom.setdefault(z, []).append((x, y, "err"))
            done_cnt = start + len(batch_jobs)
            now_t = time.perf_counter()
            if total_jobs >= 5000 and ((now_t - last_log) >= 60.0 or done_cnt == total_jobs):
                elapsed_s = max(0.001, now_t - t_fetch0)
                rate = done_cnt / elapsed_s
                print(
                    f"[sat_xyz] {done_cnt:,}/{total_jobs:,} ({100.0 * done_cnt / total_jobs:.1f}%) "
                    f"written={written:,} nodata={nodata_404:,} errs={http_errors:,} ({rate:.1f} tiles/s)",
                    file=sys.stderr,
                    flush=True,
                )
                last_log = now_t

    if fill_missing_parents and missing_by_zoom:
        synth_total, synth_404, synth_by_z = _synthesize_missing_xyz_parents(
            writer,
            missing_by_zoom,
            quality=quality,
            webp_method=webp_method,
        )
        if synth_total > 0:
            written += synth_total
            nodata_404 = max(0, nodata_404 - synth_404)
            z_summary = ", ".join(f"z{z}:{cnt:,}" for z, cnt in sorted(synth_by_z.items()))
            print(
                f"[sat_xyz] Backfilled {synth_total:,} missing parent tile(s) from higher-zoom children ({z_summary})",
                file=sys.stderr,
                flush=True,
            )

    return written, http_errors, nodata_404


def _build_shard_checkpoint(
    *,
    shard_id: str,
    state_code: str,
    region_id: str | None,
    layer: str,
    part_index: int | None,
    part_total: int | None,
    status: str,
    r2_key: str | None,
    size_bytes: int | None,
    sha256: str | None,
    elapsed_sec: float | None,
    tiles_per_sec: float | None,
    mb_per_sec: float | None,
    error_message: str | None = None,
) -> dict[str, Any]:
    """Emit a checkpoint strictly conforming to `docs/manifest_schema.json#/$defs/ShardCheckpoint`."""
    return {
        "manifestKind": "shard_checkpoint",
        "schemaVersion": "1.0.0",
        "shardId": shard_id,
        "stateCode": state_code,
        "regionId": region_id,
        "layerType": _schema_layer_type(layer),
        "partIndex": part_index,
        "partTotal": part_total,
        "status": status,
        "r2Key": r2_key,
        "sizeBytes": size_bytes,
        "sha256": sha256,
        "elapsedSec": round(elapsed_sec, 3) if elapsed_sec is not None else None,
        "throughputTilesPerSec": round(tiles_per_sec, 2) if tiles_per_sec is not None else None,
        "throughputMbPerSec": round(mb_per_sec, 3) if mb_per_sec is not None else None,
        "runnerVenue": detect_runner_venue(),
        "errorMessage": redact_secrets(error_message) if error_message else None,
        "updatedAtUtc": _utc_now_iso(),
    }


def _try_upload_artifact(
    local_path: Path,
    state_code: str,
    filename: str,
    checkpoint: dict[str, Any],
    *,
    delete_local: bool,
    smoke_tmp_only: bool = False,
) -> dict[str, Any]:
    """Upload finished satellite PMTiles & checkpoint through `pipeline.orchestrator.r2_sync`.

    When `smoke_tmp_only=True` (truncated `--max-supertiles` run), routes strictly to
    `tmp/smoke/{st}/{filename}` and NEVER writes to `states/{st}/ready/` or `checkpoints/{st}/`.
    """
    if smoke_tmp_only:
        bucket, r2_key = validate_sat_smoke_tmp_key(state_code, filename, bucket=STAGING_BUCKET)
    else:
        bucket, r2_key = validate_sat_r2_key(state_code, filename, bucket=STAGING_BUCKET)
        validate_sat_checkpoint_key(state_code, checkpoint["shardId"], bucket=STAGING_BUCKET)
    try:
        from pipeline.orchestrator import r2_sync
    except ImportError as exc:
        raise RuntimeError(
            f"--upload-r2 requires pipeline.orchestrator.r2_sync to be available: {exc}"
        ) from exc

    res = r2_sync.upload_file(
        local_path=local_path,
        r2_key=r2_key,
        verify_pmtiles=False,  # Already verified by verify_sat_pmtiles()
        delete_local=delete_local,
        content_type="application/vnd.pmtiles",
    )
    if not smoke_tmp_only and hasattr(r2_sync, "write_checkpoint"):
        r2_sync.write_checkpoint(checkpoint)
    return {
        "uploaded": True,
        "bucket": bucket,
        "r2Key": r2_key,
        "smokeTmpOnly": smoke_tmp_only,
        "remoteSizeBytes": getattr(res, "size_bytes", checkpoint["sizeBytes"]),
        "sha256": getattr(res, "sha256", checkpoint["sha256"]),
    }


def _try_r2_object_exists(state_code: str, filename: str, *, smoke_tmp_only: bool = False) -> dict[str, Any] | None:
    """Best-effort idempotent R2 check when `--resume --upload-r2` is active."""
    if smoke_tmp_only:
        _, r2_key = validate_sat_smoke_tmp_key(state_code, filename, bucket=STAGING_BUCKET)
    else:
        _, r2_key = validate_sat_r2_key(state_code, filename, bucket=STAGING_BUCKET)
    try:
        from pipeline.orchestrator import r2_sync

        if hasattr(r2_sync, "object_exists"):
            return r2_sync.object_exists(r2_key, min_bytes=16_384)
    except Exception as exc:
        print(
            f"[sat][warn] _try_r2_object_exists({r2_key}) failed: {type(exc).__name__}: {redact_secrets(str(exc))}",
            file=sys.stderr,
            flush=True,
        )
        return None
    return None


def plan_state_sat(
    state_code: str,
    *,
    registry_path: str | Path | None = None,
    sat_catalog_path: str | Path | None = None,
    regions_geojson: str | Path | None = None,
    layers: str | list[str] = "hd,z17",
    max_tiles_per_part: int = DEFAULT_MAX_TILES_PER_PART,
    prefer_state_cog: bool = False,
    out_path: str | Path | None = None,
    auto_load_regions_r2: bool | None = None,
) -> dict[str, Any]:
    """Plan deterministic, polygon-clipped, GitHub Actions matrix-ready satellite shards for `state_code`."""
    st = validate_state_code(state_code, allow_national=False)
    parsed_layers = _parse_layers_arg(layers)
    auto_reg_tmp: tempfile.TemporaryDirectory[str] | None = None
    effective_regions_geojson = regions_geojson
    should_autoload = (
        effective_regions_geojson is None
        and "sat_base" in parsed_layers
        and (
            auto_load_regions_r2 is True
            or (auto_load_regions_r2 is None and bool(os.environ.get("R2_ACCOUNT_ID")))
        )
    )
    if should_autoload:
        auto_reg_tmp = tempfile.TemporaryDirectory(prefix=f"sat_regions_{st}_")
        effective_regions_geojson = _try_autoload_regions_geojson(st, Path(auto_reg_tmp.name))

    try:
        state_name, state_bbox, regions = load_state_regions(
            st,
            registry_path=registry_path,
            regions_geojson=effective_regions_geojson,
            load_geometry=True,
        )
    finally:
        if auto_reg_tmp is not None:
            auto_reg_tmp.cleanup()

    shards: list[dict[str, Any]] = []
    skipped_policies: list[dict[str, Any]] = []

    if "sat_base" in parsed_layers:
        route = resolve_imagery_route(st, state_bbox, "sat_base", prefer_state_cog=prefer_state_cog)
        fname = _part_filename(st, "statewide", "sat_base", 0, 1)
        _, r2_key = validate_sat_r2_key(st, fname)
        sat_base_bboxes = get_state_bboxes(
            st,
            registry_path=registry_path,
            state_bbox=state_bbox,
            regions=regions,
        )
        clip_geom = _build_statewide_clip_geom(regions)
        est_tiles = count_sat_base_tiles(
            sat_base_bboxes,
            z_min=route.z_min,
            z_max=route.z_max,
            clip_geom=clip_geom,
            clip_min_zoom=SAT_BASE_CLIP_MIN_ZOOM,
        )
        shards.append({
            "shardId": fname.removesuffix(".pmtiles"),
            "stateCode": st,
            "regionId": None,
            "layers": "sat_base",
            "partIndex": 0,
            "partTotal": 1,
            "filename": fname,
            "r2Key": r2_key,
            "provider": route.provider,
            "zoomRange": {"minZoom": route.z_min, "maxZoom": route.z_max},
            "estimatedTiles": est_tiles,
            "bbox": state_bbox,
            "bboxes": sat_base_bboxes,
            "polygonClipped": clip_geom is not None,
        })

    regional_layers = [l for l in parsed_layers if l in ("hd", "z17")]
    if regional_layers:
        for reg in regions:
            if reg.get("legacy"):
                continue
            rid = reg["id"]
            r_bbox = reg["bbox"]
            r_geom = reg["geom"]

            hd_route = resolve_imagery_route(st, r_bbox, "hd", prefer_state_cog=prefer_state_cog) if "hd" in regional_layers else None
            z17_route = resolve_imagery_route(st, r_bbox, "z17", prefer_state_cog=prefer_state_cog) if "z17" in regional_layers else None

            if z17_route and z17_route.skipped_policy:
                skipped_policies.append({
                    "stateCode": st,
                    "regionId": rid,
                    "layer": "z17",
                    "status": "skipped_policy",
                    "reason": z17_route.skip_reason,
                })
                # Emit explicit `skipped_policy: True` shard entry so orchestrator.py recognizes
                # policy-skipped layers cleanly while stage-sat.yml & plan["matrix"] exclude them.
                shards.append({
                    "shardId": _part_filename(st, rid, "z17", 0, 1).removesuffix(".pmtiles"),
                    "stateCode": st,
                    "regionId": rid,
                    "region": rid,
                    "layers": "z17",
                    "partIndex": 0,
                    "part_index": 0,
                    "partTotal": 0,
                    "skipped_policy": True,
                    "status": "skipped_policy",
                    "reason": z17_route.skip_reason,
                    "provider": z17_route.provider,
                    "zoomRange": {"minZoom": 17, "maxZoom": 17},
                    "estimatedTiles": 0,
                    "superTileCount": 0,
                    "bbox": r_bbox,
                    "polygonClipped": bool(reg["polygon_clipped"]),
                })
                z17_route = None

            active_mode_layers: list[str] = []
            if hd_route and not hd_route.skipped_policy:
                active_mode_layers.append("hd")
            if z17_route and not z17_route.skipped_policy:
                active_mode_layers.append("z17")
            if not active_mode_layers:
                continue

            # Single-pass combined sharding when both hd & z17 use the SAME COG provider!
            if active_mode_layers == ["hd", "z17"] and hd_route and z17_route and hd_route.provider == z17_route.provider:
                grid = enumerate_hilbert_grid(r_bbox, 17, geom=r_geom)
                part_slices = partition_hilbert_grid(grid, max_tiles_per_part=max_tiles_per_part)
                ptot = len(part_slices)
                for pidx, (p_start, p_end, p_tiles) in enumerate(part_slices):
                    p_bbox = grid.part_bbox_ll(p_start, p_end, r_bbox)
                    z17_name = _part_filename(st, rid, "z17", pidx, ptot)
                    hd_name = _part_filename(st, rid, "hd", pidx, ptot)
                    _, z17_key = validate_sat_r2_key(st, z17_name)
                    _, hd_key = validate_sat_r2_key(st, hd_name)
                    shards.append({
                        "shardId": z17_name.removesuffix(".pmtiles"),
                        "stateCode": st,
                        "regionId": rid,
                        "layers": "hd,z17",
                        "partIndex": pidx,
                        "partTotal": ptot,
                        "filename": z17_name,
                        "secondaryFilename": hd_name,
                        "r2Key": z17_key,
                        "secondaryR2Key": hd_key,
                        "provider": z17_route.provider,
                        "zoomRange": {"minZoom": hd_route.z_min, "maxZoom": 17},
                        "estimatedTiles": int(p_tiles),
                        "superTileCount": int(p_end - p_start),
                        "bbox": p_bbox,
                        "polygonClipped": bool(reg["polygon_clipped"]),
                    })
            else:
                for lyr, route in (("hd", hd_route), ("z17", z17_route)):
                    if route is None or route.skipped_policy:
                        continue
                    grid = enumerate_hilbert_grid(r_bbox, route.z_max, geom=r_geom)
                    part_slices = partition_hilbert_grid(
                        grid,
                        max_tiles_per_part=max_tiles_per_part,
                        count_pyramid_z14_to_zmax=(lyr == "hd"),
                    )
                    ptot = len(part_slices)
                    for pidx, (p_start, p_end, p_tiles) in enumerate(part_slices):
                        p_bbox = grid.part_bbox_ll(p_start, p_end, r_bbox)
                        fname = _part_filename(st, rid, lyr, pidx, ptot)
                        _, r2_key = validate_sat_r2_key(st, fname)
                        shards.append({
                            "shardId": fname.removesuffix(".pmtiles"),
                            "stateCode": st,
                            "regionId": rid,
                            "layers": lyr,
                            "partIndex": pidx,
                            "partTotal": ptot,
                            "filename": fname,
                            "r2Key": r2_key,
                            "provider": route.provider,
                            "zoomRange": {"minZoom": route.z_min, "maxZoom": route.z_max},
                            "estimatedTiles": int(p_tiles),
                            "superTileCount": int(p_end - p_start),
                            "bbox": p_bbox,
                            "polygonClipped": bool(reg["polygon_clipped"]),
                        })

    runnable_shards = [s for s in shards if not s.get("skipped_policy")]
    skipped_shards = [s for s in shards if s.get("skipped_policy")]

    plan = {
        "schemaVersion": "1.0.0",
        "generatedAtUtc": _utc_now_iso(),
        "stateCode": st,
        "stateName": state_name,
        "stateBbox": state_bbox,
        "requestedLayers": parsed_layers,
        "maxTilesPerPart": max_tiles_per_part,
        "regionCount": len(regions),
        "shardCount": len(runnable_shards),
        "skippedShardCount": len(skipped_shards),
        "totalEstimatedTiles": sum(int(s["estimatedTiles"]) for s in runnable_shards),
        "skippedPolicies": skipped_policies,
        "shards": shards,
        # Ready for `fromJson(needs.plan.outputs.matrix_json)` in stage-sat.yml (runnable only)!
        "matrix": [
            {
                "state": s["stateCode"],
                "region": s["regionId"] or "statewide",
                "layers": s["layers"],
                "part_index": s["partIndex"],
                "shard_id": s["shardId"],
            }
            for s in runnable_shards
        ],
    }

    if out_path:
        op = Path(out_path)
        op.parent.mkdir(parents=True, exist_ok=True)
        op.write_text(json.dumps(plan, indent=2) + "\n", encoding="utf-8")

    return plan


def build_sat_part(
    state_code: str,
    region_id: str,
    *,
    layers: str | list[str] = "z17",
    part_index: int = 0,
    bbox: list[float] | None = None,
    registry_path: str | Path | None = None,
    regions_geojson: str | Path | None = None,
    sat_catalog_path: str | Path | None = None,
    out_dir: str | Path = ".",
    quality: int = 74,
    threads: int = 8,
    max_tiles_per_part: int = DEFAULT_MAX_TILES_PER_PART,
    prefer_state_cog: bool = False,
    upload_r2: bool = False,
    cleanup: bool = False,
    min_free_gb: float = MIN_FREE_DISK_GIB,
    resume: bool = False,
    dry_run: bool = False,
    max_supertiles: int | None = None,
    smoke_to_tmp: bool = False,
    auto_load_regions_r2: bool | None = None,
) -> dict[str, Any]:
    """Build (and optionally verify, checkpoint, upload & clean up) one satellite shard/part."""
    st = validate_state_code(state_code, allow_national=False)
    rid = (region_id or "r1").strip().lower()
    parsed_layers = _parse_layers_arg(layers)
    is_truncated_smoke = bool(max_supertiles is not None and max_supertiles > 0)
    use_smoke_tmp = bool(smoke_to_tmp or is_truncated_smoke)
    out_root = Path(out_dir).resolve()
    out_root.mkdir(parents=True, exist_ok=True)

    # Pre-flight local disk guard (>= 15.0 GiB default) BEFORE touching network or scratch!
    enforce_disk_floor(out_root, min_free_gb=min_free_gb)

    # Resolve target bbox & optional clipping polygon
    region_title = rid.upper()
    state_name = st.upper()
    geom = None
    sat_base_bboxes: list[list[float]] = []
    sat_base_clip_geom = None
    if bbox is not None:
        if len(bbox) != 4:
            raise ValueError(f"bbox must have 4 floats [w,s,e,n], got {bbox!r}")
        target_bbox = [float(v) for v in bbox]
        sat_base_bboxes = split_antimeridian_bbox(target_bbox)
        if regions_geojson and Path(regions_geojson).exists():
            try:
                state_name, _, regs = load_state_regions(st, regions_geojson=regions_geojson, load_geometry=True)
                if parsed_layers == ["sat_base"] or rid == "statewide":
                    sat_base_clip_geom = _build_statewide_clip_geom(regs)
                else:
                    for r in regs:
                        if r["id"] == rid:
                            region_title = r["title"]
                            geom = r["geom"]
                            break
            except Exception as exc:
                print(
                    f"[sat][warn] Failed loading region clip geometry from {regions_geojson}: "
                    f"{type(exc).__name__}: {redact_secrets(str(exc))}",
                    file=sys.stderr,
                    flush=True,
                )
    else:
        auto_reg_tmp: tempfile.TemporaryDirectory[str] | None = None
        effective_regions_geojson = regions_geojson
        should_autoload = (
            effective_regions_geojson is None
            and parsed_layers == ["sat_base"]
            and (
                auto_load_regions_r2 is True
                or (
                    auto_load_regions_r2 is None
                    and (upload_r2 or bool(os.environ.get("R2_ACCOUNT_ID")))
                )
            )
        )
        if should_autoload:
            auto_reg_tmp = tempfile.TemporaryDirectory(prefix=f"sat_regions_{st}_")
            effective_regions_geojson = _try_autoload_regions_geojson(st, Path(auto_reg_tmp.name))

        try:
            state_name, state_bbox, regs = load_state_regions(
                st,
                registry_path=registry_path,
                regions_geojson=effective_regions_geojson,
                load_geometry=True,
            )
        finally:
            if auto_reg_tmp is not None:
                auto_reg_tmp.cleanup()

        if parsed_layers == ["sat_base"] or rid == "statewide":
            target_bbox = state_bbox
            region_title = "Statewide"
            sat_base_bboxes = get_state_bboxes(
                st,
                registry_path=registry_path,
                state_bbox=state_bbox,
                regions=regs,
            )
            sat_base_clip_geom = _build_statewide_clip_geom(regs)
        else:
            reg_map = {r["id"]: r for r in regs}
            if rid not in reg_map:
                raise ValueError(f"Unknown region {rid!r} for state {st!r}; available: {sorted(reg_map)}")
            target_bbox = reg_map[rid]["bbox"]
            region_title = reg_map[rid]["title"]
            geom = reg_map[rid]["geom"]

    # --- MODE A: Statewide sat_base (z0-13) ---
    if parsed_layers == ["sat_base"]:
        route = resolve_imagery_route(st, target_bbox, "sat_base", prefer_state_cog=prefer_state_cog)
        fname = _part_filename(st, "statewide", "sat_base", 0, 1)
        if use_smoke_tmp:
            _, r2_key = validate_sat_smoke_tmp_key(st, fname)
        else:
            _, r2_key = validate_sat_r2_key(st, fname)
        out_pmtiles = out_root / fname
        ckpt_path = out_root / f"{fname.removesuffix('.pmtiles')}.checkpoint.json"

        if not sat_base_bboxes:
            sat_base_bboxes = split_antimeridian_bbox(target_bbox)
        jobs = enumerate_sat_base_tiles(
            sat_base_bboxes,
            z_min=route.z_min,
            z_max=route.z_max,
            clip_geom=sat_base_clip_geom,
            clip_min_zoom=SAT_BASE_CLIP_MIN_ZOOM,
        )

        full_sat_base_tiles = len(jobs)
        if is_truncated_smoke:
            assert max_supertiles is not None
            jobs = jobs[: max(1, int(max_supertiles) * 64)]

        if dry_run:
            return {
                "status": "dry_run",
                "stateCode": st,
                "regionId": None,
                "layers": ["sat_base"],
                "filename": fname,
                "r2Key": r2_key,
                "smokeTmpOnly": use_smoke_tmp,
                "truncatedSmokeCap": is_truncated_smoke,
                "provider": route.provider,
                "zoomRange": {"minZoom": route.z_min, "maxZoom": route.z_max},
                "plannedTiles": len(jobs),
                "fullPlannedTiles": full_sat_base_tiles,
                "bbox": target_bbox,
                "bboxes": sat_base_bboxes,
                "polygonClipped": sat_base_clip_geom is not None,
                "clipMinZoom": SAT_BASE_CLIP_MIN_ZOOM if sat_base_clip_geom is not None else None,
            }

        if resume:
            remote = _try_r2_object_exists(st, fname, smoke_tmp_only=use_smoke_tmp) if upload_r2 else None
            if remote:
                cp = _build_shard_checkpoint(
                    shard_id=fname.removesuffix(".pmtiles"),
                    state_code=st,
                    region_id=None,
                    layer="sat_base",
                    part_index=0,
                    part_total=1,
                    status="in_progress" if use_smoke_tmp else "skipped_existing",
                    r2_key=r2_key,
                    size_bytes=remote.get("size_bytes") or remote.get("Size"),
                    sha256=remote.get("sha256"),
                    elapsed_sec=0.0,
                    tiles_per_sec=None,
                    mb_per_sec=None,
                )
                ckpt_path.write_text(json.dumps(cp, indent=2) + "\n", encoding="utf-8")
                return {"status": "skipped_existing", "artifacts": [cp], "checkpoints": [cp]}
            if out_pmtiles.exists() and ckpt_path.exists():
                v = verify_sat_pmtiles(out_pmtiles, sample_limit=4, run_go_pmtiles=False)
                if v["ok"]:
                    cp = json.loads(ckpt_path.read_text(encoding="utf-8"))
                    cp_is_smoke = (
                        cp.get("status") != "completed"
                        or str(cp.get("r2Key") or "").startswith("tmp/")
                    )
                    if not (not use_smoke_tmp and cp_is_smoke):
                        if upload_r2:
                            cp["status"] = "in_progress" if use_smoke_tmp else "completed"
                            up_info = _try_upload_artifact(
                                out_pmtiles, st, fname, cp, delete_local=cleanup, smoke_tmp_only=use_smoke_tmp
                            )
                            return {
                                "status": "completed",
                                "resumedLocalUpload": True,
                                "smokeTmpOnly": use_smoke_tmp,
                                "artifacts": [{**cp, "upload": up_info}],
                                "checkpoints": [cp],
                            }
                        cp["status"] = "in_progress" if use_smoke_tmp else "skipped_existing"
                        return {"status": "skipped_existing", "artifacts": [cp], "checkpoints": [cp]}

        t0 = time.perf_counter()
        with DirectPMTilesWriter(out_pmtiles, tile_type=TileType.WEBP, min_free_gb=min_free_gb) as writer:
            written, http_errs, nodata_404 = asyncio.run(
                _fetch_xyz_tiles_async(
                    route.fallback_tile_url or route.source_urls[0],
                    jobs,
                    writer,
                    quality=75,
                    concurrency=max(16, min(64, threads * 4)),
                    webp_method=1,
                )
            )
            max_err = max(25, int(len(jobs) * 0.02))
            if written == 0 or http_errs > max_err:
                raise RuntimeError(
                    f"sat_base QA failed for {fname}: written={written}/{len(jobs)}, "
                    f"http_errors={http_errs} (limit={max_err}), nodata={nodata_404}"
                )
            res = writer.finalize(
                metadata={
                    "name": f"{state_name} Statewide Satellite Base (z{route.z_min}-z{route.z_max})",
                    "format": "webp",
                    "type": "baselayer",
                    "attribution": route.attribution,
                }
            )
        elapsed = max(0.001, time.perf_counter() - t0)
        verify = verify_sat_pmtiles(res.path, expected_min_zoom=res.min_zoom, expected_max_zoom=res.max_zoom)
        if not verify["ok"]:
            safe_unlink(res.path)
            raise RuntimeError(f"PMTiles verification failed for {fname}: {verify['errors']}")

        cp_note = (
            f"Smoke build ({len(jobs)}/{full_sat_base_tiles} sat_base tiles); staged to tmp/smoke only."
            if use_smoke_tmp
            else None
        )
        cp = _build_shard_checkpoint(
            shard_id=fname.removesuffix(".pmtiles"),
            state_code=st,
            region_id=None,
            layer="sat_base",
            part_index=0,
            part_total=1,
            status="in_progress" if use_smoke_tmp else "completed",
            r2_key=r2_key,
            size_bytes=res.size_bytes,
            sha256=res.sha256,
            elapsed_sec=elapsed,
            tiles_per_sec=res.tile_count / elapsed,
            mb_per_sec=(res.size_bytes / (1024 * 1024)) / elapsed,
            error_message=cp_note,
        )
        ckpt_path.write_text(json.dumps(cp, indent=2) + "\n", encoding="utf-8")
        upload_info = None
        if upload_r2:
            upload_info = _try_upload_artifact(
                res.path, st, fname, cp, delete_local=cleanup, smoke_tmp_only=use_smoke_tmp
            )
        return {
            "status": "completed",
            "stateCode": st,
            "regionId": None,
            "artifacts": [
                {
                    "layer": "sat_base",
                    "filename": fname,
                    "path": str(res.path),
                    "r2Key": r2_key,
                    "sizeBytes": res.size_bytes,
                    "sha256": res.sha256,
                    "tileCount": res.tile_count,
                    "minZoom": res.min_zoom,
                    "maxZoom": res.max_zoom,
                    "bbox": res.bbox,
                    "clustered": res.clustered,
                    "httpErrors": http_errs,
                    "nodataTiles": nodata_404,
                    "elapsedSec": round(elapsed, 3),
                    "tilesPerSec": round(res.tile_count / elapsed, 2),
                    "verified": verify["ok"],
                    "upload": upload_info,
                }
            ],
            "checkpoints": [cp],
        }

    # --- MODE B: Regional HD (z14-16 / AK z14-15) and/or Ultra-HD (z17) ---
    want_hd = "hd" in parsed_layers
    want_z17 = "z17" in parsed_layers
    hd_route = resolve_imagery_route(st, target_bbox, "hd", prefer_state_cog=prefer_state_cog) if want_hd else None
    z17_route = resolve_imagery_route(st, target_bbox, "z17", prefer_state_cog=prefer_state_cog) if want_z17 else None

    skipped_notices: list[dict[str, Any]] = []
    if z17_route and z17_route.skipped_policy:
        skipped_notices.append({
            "layer": "z17",
            "status": "skipped_policy",
            "reason": z17_route.skip_reason,
        })
        want_z17 = False
        z17_route = None

    if not want_hd and not want_z17:
        return {
            "status": "skipped_policy",
            "stateCode": st,
            "regionId": rid,
            "skipped": skipped_notices,
            "artifacts": [],
            "checkpoints": [],
        }

    primary_route = z17_route if want_z17 else hd_route
    assert primary_route is not None
    z_max = 17 if want_z17 else primary_route.z_max
    hd_z_min = hd_route.z_min if hd_route else 14
    hd_z_max = hd_route.z_max if hd_route else 16

    # Enumerate & partition deterministically into Hilbert parts <= 160,000 tiles!
    grid = enumerate_hilbert_grid(target_bbox, z_max, geom=geom)
    part_slices = partition_hilbert_grid(
        grid,
        max_tiles_per_part=max_tiles_per_part,
        count_pyramid_z14_to_zmax=(want_hd and not want_z17),
    )
    if not part_slices:
        raise RuntimeError(f"0 tiles enumerated for state={st} region={rid} bbox={target_bbox}")
    part_total = len(part_slices)
    if part_index < 0 or part_index >= part_total:
        raise ValueError(f"part_index={part_index} out of range [0, {part_total - 1}] for {st}/{rid}")
    p_start, p_end, _ = part_slices[part_index]
    full_part_supertiles = p_end - p_start
    if is_truncated_smoke:
        assert max_supertiles is not None
        p_end = min(p_end, p_start + max_supertiles)
    part_supers = grid.materialize_slice(p_start, p_end)
    part_bbox = grid.part_bbox_ll(p_start, p_end, target_bbox)

    z17_fname = _part_filename(st, rid, "z17", part_index, part_total) if want_z17 else None
    hd_fname = _part_filename(st, rid, "hd", part_index, part_total) if want_hd else None
    if use_smoke_tmp:
        # Guard against polluting drop-in states/{st}/ready/ or checkpoints/{st}/ with smoke runs!
        z17_r2_key = validate_sat_smoke_tmp_key(st, z17_fname)[1] if z17_fname else None
        hd_r2_key = validate_sat_smoke_tmp_key(st, hd_fname)[1] if hd_fname else None
    else:
        z17_r2_key = validate_sat_r2_key(st, z17_fname)[1] if z17_fname else None
        hd_r2_key = validate_sat_r2_key(st, hd_fname)[1] if hd_fname else None

    if dry_run:
        return {
            "status": "dry_run",
            "stateCode": st,
            "regionId": rid,
            "partIndex": part_index,
            "partTotal": part_total,
            "provider": primary_route.provider,
            "sourceType": primary_route.source_type,
            "license": primary_route.license,
            "zMax": z_max,
            "superTiles": len(part_supers),
            "leafTiles": sum(s.child_count for s in part_supers),
            "bbox": part_bbox,
            "outputs": [x for x in (z17_fname, hd_fname) if x],
            "r2Keys": [x for x in (z17_r2_key, hd_r2_key) if x],
            "skipped": skipped_notices,
        }

    # Check idempotent part-level resume before touching COGs!
    if resume:
        outputs_to_check = []
        if z17_fname:
            outputs_to_check.append(("z17", z17_fname, z17_r2_key))
        if hd_fname:
            outputs_to_check.append(("hd", hd_fname, hd_r2_key))

        all_exist = True
        existing_cps: list[dict[str, Any]] = []
        local_pending_uploads: list[tuple[Path, str, dict[str, Any]]] = []
        for lyr, fn, rk in outputs_to_check:
            lp = out_root / fn
            cp_p = out_root / f"{fn.removesuffix('.pmtiles')}.checkpoint.json"
            remote = _try_r2_object_exists(st, fn, smoke_tmp_only=use_smoke_tmp) if upload_r2 else None
            if remote:
                existing_cps.append(
                    _build_shard_checkpoint(
                        shard_id=fn.removesuffix(".pmtiles"),
                        state_code=st,
                        region_id=rid,
                        layer=lyr,
                        part_index=part_index,
                        part_total=part_total,
                        status="in_progress" if use_smoke_tmp else "skipped_existing",
                        r2_key=rk,
                        size_bytes=remote.get("size_bytes") or remote.get("Size"),
                        sha256=remote.get("sha256"),
                        elapsed_sec=0.0,
                        tiles_per_sec=None,
                        mb_per_sec=None,
                    )
                )
            elif lp.exists() and cp_p.exists() and verify_sat_pmtiles(lp, sample_limit=4, run_go_pmtiles=False)["ok"]:
                cp_loaded = json.loads(cp_p.read_text(encoding="utf-8"))
                cp_is_smoke = (
                    cp_loaded.get("status") != "completed"
                    or str(cp_loaded.get("r2Key") or "").startswith("tmp/")
                )
                # Full production run MUST NEVER reuse or skip a leftover truncated smoke file!
                if not use_smoke_tmp and cp_is_smoke:
                    all_exist = False
                    break
                if upload_r2:
                    # Remote object missing despite verified local file: upload instead of skipping!
                    cp_loaded["status"] = "in_progress" if use_smoke_tmp else "completed"
                    local_pending_uploads.append((lp, fn, cp_loaded))
                else:
                    cp_loaded["status"] = "in_progress" if use_smoke_tmp else "skipped_existing"
                existing_cps.append(cp_loaded)
            else:
                all_exist = False
                break
        if all_exist and existing_cps:
            if local_pending_uploads:
                uploaded_arts: list[dict[str, Any]] = []
                for lp, fn, cp_loaded in local_pending_uploads:
                    up_info = _try_upload_artifact(
                        lp, st, fn, cp_loaded, delete_local=cleanup, smoke_tmp_only=use_smoke_tmp
                    )
                    uploaded_arts.append({**cp_loaded, "upload": up_info})
                return {
                    "status": "completed",
                    "resumedLocalUpload": True,
                    "truncatedSmokeCap": is_truncated_smoke,
                    "smokeTmpOnly": use_smoke_tmp,
                    "stateCode": st,
                    "regionId": rid,
                    "partIndex": part_index,
                    "partTotal": part_total,
                    "artifacts": uploaded_arts,
                    "checkpoints": existing_cps,
                    "skipped": skipped_notices,
                }
            return {
                "status": "skipped_existing",
                "stateCode": st,
                "regionId": rid,
                "partIndex": part_index,
                "partTotal": part_total,
                "artifacts": existing_cps,
                "checkpoints": existing_cps,
                "skipped": skipped_notices,
            }

    # Handle XYZ tile fallback path (e.g., Hawaii outer islands Oahu/Maui/Kauai z14-16)
    if primary_route.source_type == "xyz_tile_fallback":
        assert hd_fname is not None and hd_r2_key is not None
        out_pmtiles = out_root / hd_fname
        ckpt_path = out_root / f"{hd_fname.removesuffix('.pmtiles')}.checkpoint.json"
        tile_jobs: list[tuple[int, int, int]] = []
        for s in part_supers:
            pts = set(s.resolved_child_coords())
            cz = s.z_max
            while cz >= hd_z_min:
                if cz <= hd_z_max:
                    for x, y in pts:
                        tile_jobs.append((cz, x, y))
                pts = {(x >> 1, y >> 1) for x, y in pts}
                cz -= 1

        t0 = time.perf_counter()
        with DirectPMTilesWriter(out_pmtiles, tile_type=TileType.WEBP, min_free_gb=min_free_gb) as writer:
            written, http_errs, nodata_404 = asyncio.run(
                _fetch_xyz_tiles_async(
                    primary_route.fallback_tile_url or primary_route.source_urls[0],
                    tile_jobs,
                    writer,
                    quality=75,
                    concurrency=max(16, min(64, threads * 4)),
                    webp_method=1,
                )
            )
            max_err = max(25, int(len(tile_jobs) * 0.02))
            if written == 0 or http_errs > max_err:
                raise RuntimeError(f"XYZ fallback QA failed for {hd_fname}: written={written}, errs={http_errs}")
            res = writer.finalize(
                metadata={
                    "name": f"{state_name} {region_title} HD Satellite (z{hd_z_min}-z{hd_z_max})",
                    "format": "webp",
                    "type": "baselayer",
                    "attribution": primary_route.attribution,
                }
            )
        elapsed = max(0.001, time.perf_counter() - t0)
        verify = verify_sat_pmtiles(res.path, expected_min_zoom=res.min_zoom, expected_max_zoom=res.max_zoom)
        if not verify["ok"]:
            safe_unlink(res.path)
            raise RuntimeError(f"PMTiles verification failed for {hd_fname}: {verify['errors']}")
        cp_note = (
            f"Truncated smoke cap ({len(part_supers)}/{full_part_supertiles} super-tiles); "
            f"not a complete production part."
            if is_truncated_smoke
            else ("Smoke build staged to tmp/smoke only." if use_smoke_tmp else None)
        )
        cp = _build_shard_checkpoint(
            shard_id=hd_fname.removesuffix(".pmtiles"),
            state_code=st,
            region_id=rid,
            layer="hd",
            part_index=part_index,
            part_total=part_total,
            status="in_progress" if use_smoke_tmp else "completed",
            r2_key=hd_r2_key,
            size_bytes=res.size_bytes,
            sha256=res.sha256,
            elapsed_sec=elapsed,
            tiles_per_sec=res.tile_count / elapsed,
            mb_per_sec=(res.size_bytes / (1024 * 1024)) / elapsed,
            error_message=cp_note,
        )
        ckpt_path.write_text(json.dumps(cp, indent=2) + "\n", encoding="utf-8")
        upload_info = (
            _try_upload_artifact(
                res.path, st, hd_fname, cp, delete_local=cleanup, smoke_tmp_only=use_smoke_tmp
            )
            if upload_r2
            else None
        )
        return {
            "status": "completed",
            "stateCode": st,
            "regionId": rid,
            "partIndex": part_index,
            "partTotal": part_total,
            "artifacts": [
                {
                    "layer": "hd",
                    "filename": hd_fname,
                    "path": str(res.path),
                    "r2Key": hd_r2_key,
                    "sizeBytes": res.size_bytes,
                    "sha256": res.sha256,
                    "tileCount": res.tile_count,
                    "minZoom": res.min_zoom,
                    "maxZoom": res.max_zoom,
                    "bbox": res.bbox,
                    "clustered": res.clustered,
                    "httpErrors": http_errs,
                    "nodataTiles": nodata_404,
                    "elapsedSec": round(elapsed, 3),
                    "tilesPerSec": round(res.tile_count / elapsed, 2),
                    "verified": verify["ok"],
                    "upload": upload_info,
                }
            ],
            "checkpoints": [cp],
            "skipped": skipped_notices,
        }

    # --- DIRECT CLOUD-NATIVE COG STREAMING ENGINE ---
    import rasterio

    t_start = time.perf_counter()
    cogs = query_cogs_for_route(primary_route, part_bbox)
    if not cogs:
        raise RuntimeError(
            f"0 COGs returned by provider={primary_route.provider} for {st}/{rid} bbox={part_bbox}"
        )
    cog_index = _SpatialCogIndex(cogs, cell_deg=0.125)
    years = sorted({c.year for c in cogs if c.year > 0})

    # Attach overlapping COGs to each super-tile (dropping super-tiles with zero COG coverage)
    scheduled: list[tuple[int, SuperTileWork, list[CogAsset]]] = []
    skipped_no_cog_tiles = 0
    for idx, entry in enumerate(part_supers):
        hits = cog_index.query(entry.bbox_ll)
        if not hits:
            skipped_no_cog_tiles += entry.child_count
            continue
        scheduled.append((idx, entry, hits))

    if not scheduled:
        raise RuntimeError(
            f"0 super-tiles intersect returned {len(cogs)} COGs for {st}/{rid} part={part_index}"
        )

    # Canvas size matches exact resolution needed:
    # z17 -> 2048x2048; z16 standalone -> 1024x1024 (COG overview!); z15 standalone (AK) -> 512x512!
    canvas_px = 256 * (1 << (z_max - 14))
    workers = max(1, min(32, int(threads)))
    max_in_flight = max(workers * 3, 16)

    sas_managers: dict[str, SasTokenManager] = {}
    if any(c.requires_sas for c in cogs):
        coll = next((c.sas_collection or "naip" for c in cogs if c.requires_sas), "naip")
        sas_url = MPC_S2_SAS_URL if coll == "sentinel-2-l2a" else MPC_NAIP_SAS_URL
        mgr = SasTokenManager(sas_url=sas_url)
        mgr.get_token()
        sas_managers[coll] = mgr

    center_lat = (part_bbox[1] + part_bbox[3]) / 2.0
    vrt_pool = ThreadLocalCogVrtPool(
        sas_managers,
        max_open=10,
        z_max=z_max,
        center_lat=center_lat,
        enable_overview_selection=True,
    )
    err_lock = threading.Lock()
    err_logged = [0]

    for k, v in OPTIMAL_GDAL_ENV.items():
        os.environ[k] = "TRUE" if v is True else ("FALSE" if v is False else str(v))

    z17_resume_dir = (out_root / f".{z17_fname}.partial") if (resume and z17_fname) else None
    hd_resume_dir = (out_root / f".{hd_fname}.partial") if (resume and hd_fname) else None

    z17_writer = (
        DirectPMTilesWriter(
            out_root / z17_fname,
            tile_type=TileType.WEBP,
            resume_dir=z17_resume_dir,
            min_free_gb=min_free_gb,
        )
        if z17_fname
        else None
    )
    hd_writer = (
        DirectPMTilesWriter(
            out_root / hd_fname,
            tile_type=TileType.WEBP,
            resume_dir=hd_resume_dir,
            min_free_gb=min_free_gb,
        )
        if hd_fname
        else None
    )

    # Skip super-tiles already committed in durable intra-part resume journal!
    already_done_units: set[int] = set()
    if z17_writer and hd_writer:
        already_done_units = z17_writer.completed_units & hd_writer.completed_units
    elif z17_writer:
        already_done_units = set(z17_writer.completed_units)
    elif hd_writer:
        already_done_units = set(hd_writer.completed_units)

    pending_work = [item for item in scheduled if item[0] not in already_done_units]

    http_errors = 0
    nodata_tiles = skipped_no_cog_tiles
    attempted_leaf_tiles = sum(item[1].child_count for item in scheduled)
    completed_units_count = len(already_done_units)

    def _process_one(unit_idx: int, entry: SuperTileWork, hits: list[CogAsset]):
        canvas, filled, had_err = _render_supertile_canvas(
            entry.px,
            entry.py,
            canvas_px,
            hits,
            vrt_pool,
            err_lock,
            err_logged,
            max_composite_cogs=4,
        )
        if not filled.any():
            n_leaf = entry.child_count
            return (unit_idx, [], [], n_leaf if had_err else 0, 0 if had_err else n_leaf)

        z17_rows, hd_rows = _slice_pyramid_tiles(
            entry,
            canvas,
            filled,
            build_z17=want_z17,
            build_hd=want_hd,
            hd_z_min=hd_z_min,
            hd_z_max=hd_z_max,
            z17_quality=quality,
            hd_quality=75,
            webp_method=0,
        )
        leaf_written = len(z17_rows) if want_z17 else sum(1 for r in hd_rows if r[0] == z_max)
        missing = max(0, entry.child_count - leaf_written)
        err_cnt = missing if (missing > 0 and had_err) else 0
        nd_cnt = missing if (missing > 0 and not had_err) else 0
        return (unit_idx, z17_rows, hd_rows, err_cnt, nd_cnt)

    # Zero-barrier continuous producer-consumer pipeline + Hilbert-order reorder buffer!
    work_iter = iter(pending_work)
    order_seq = [item[0] for item in pending_work]
    next_pos = 0
    reorder_buf: dict[int, tuple[list[tuple[int, int, int, bytes]], list[tuple[int, int, int, bytes]], int, int]] = {}

    try:
        with rasterio.Env(**OPTIMAL_GDAL_ENV):
            with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
                in_flight: set[concurrent.futures.Future] = set()

                def _fill_window() -> None:
                    while len(in_flight) < max_in_flight:
                        try:
                            u_idx, ent, hits = next(work_iter)
                        except StopIteration:
                            break
                        in_flight.add(ex.submit(_process_one, u_idx, ent, hits))

                _fill_window()
                while in_flight:
                    done_futs, in_flight = concurrent.futures.wait(
                        in_flight,
                        return_when=concurrent.futures.FIRST_COMPLETED,
                    )
                    for fut in done_futs:
                        u_idx, z17_rows, hd_rows, err_cnt, nd_cnt = fut.result()
                        reorder_buf[u_idx] = (z17_rows, hd_rows, err_cnt, nd_cnt)

                    # Drain contiguous Hilbert-ordered units straight into DirectPMTilesWriter!
                    while next_pos < len(order_seq) and order_seq[next_pos] in reorder_buf:
                        cur_uid = order_seq[next_pos]
                        z17_rows, hd_rows, err_cnt, nd_cnt = reorder_buf.pop(cur_uid)
                        http_errors += err_cnt
                        nodata_tiles += nd_cnt
                        if z17_writer is not None:
                            z17_writer.write_unit_batch(cur_uid, z17_rows)
                        if hd_writer is not None:
                            hd_writer.write_unit_batch(cur_uid, hd_rows)
                        next_pos += 1
                        completed_units_count += 1

                        if completed_units_count % 32 == 0:
                            enforce_disk_floor(out_root, min_free_gb=min_free_gb)

                    _fill_window()
    except Exception:
        if z17_writer is not None:
            z17_writer.close(cleanup=not resume)
        if hd_writer is not None:
            hd_writer.close(cleanup=not resume)
        raise
    finally:
        vrt_pool.close_all()

    # Enforce QA error-rate gate (< 2% HTTP error tile rate per ARCHITECTURE.md §6.1!)
    max_allowed_errors = max(16, int(attempted_leaf_tiles * 0.02))
    if http_errors > max_allowed_errors:
        if z17_writer is not None:
            z17_writer.close(cleanup=True)
        if hd_writer is not None:
            hd_writer.close(cleanup=True)
        raise RuntimeError(
            f"Aborting {st}/{rid} part {part_index}: http_errors={http_errors:,} > "
            f"2% QA limit ({max_allowed_errors:,}) across {attempted_leaf_tiles:,} leaf tiles."
        )

    elapsed_total = max(0.001, time.perf_counter() - t_start)
    artifacts_out: list[dict[str, Any]] = []
    checkpoints_out: list[dict[str, Any]] = []

    def _finalize_one(
        writer: DirectPMTilesWriter,
        lyr: str,
        fname: str,
        r2_key: str,
        route_obj: ImageryRoute,
        q_val: int,
    ) -> None:
        title_suffix = "Ultra-HD NAIP (z17)" if lyr == "z17" else f"HD Satellite (z{route_obj.z_min}-z{route_obj.z_max})"
        res: PMTilesWriteResult = writer.finalize(
            metadata={
                "name": f"{state_name} {region_title} {title_suffix}",
                "format": "webp",
                "type": "baselayer",
                "attribution": route_obj.attribution,
            },
            cleanup_resume_dir=True,
        )
        if res.size_bytes >= MAX_PART_BYTES_SOFT:
            raise RuntimeError(
                f"QA gate failed: {fname} size {res.size_bytes:,} B exceeds 3.5 GiB mobile limit."
            )
        verify = verify_sat_pmtiles(
            res.path,
            expected_min_zoom=res.min_zoom,
            expected_max_zoom=res.max_zoom,
            sample_limit=16,
        )
        if not verify["ok"]:
            safe_unlink(res.path)
            raise RuntimeError(f"PMTiles verification failed for {fname}: {verify['errors']}")

        tps = res.tile_count / elapsed_total
        mbps = (res.size_bytes / (1024.0 * 1024.0)) / elapsed_total
        # Truncated `--max-supertiles` or `--smoke-to-tmp` smoke builds MUST NEVER mark a ShardCheckpoint "completed"
        # or upload to drop-in `states/{st}/ready/` / `checkpoints/{st}/`!
        cp_status = "in_progress" if use_smoke_tmp else "completed"
        cp_note = (
            f"Truncated smoke cap ({len(part_supers)}/{full_part_supertiles} super-tiles); "
            f"not a complete production part."
            if is_truncated_smoke
            else ("Smoke build staged to tmp/smoke only." if use_smoke_tmp else None)
        )
        cp = _build_shard_checkpoint(
            shard_id=fname.removesuffix(".pmtiles"),
            state_code=st,
            region_id=rid,
            layer=lyr,
            part_index=part_index,
            part_total=part_total,
            status=cp_status,
            r2_key=r2_key,
            size_bytes=res.size_bytes,
            sha256=res.sha256,
            elapsed_sec=elapsed_total,
            tiles_per_sec=tps,
            mb_per_sec=mbps,
            error_message=cp_note,
        )
        ckpt_file = out_root / f"{fname.removesuffix('.pmtiles')}.checkpoint.json"
        ckpt_file.write_text(json.dumps(cp, indent=2) + "\n", encoding="utf-8")

        upload_info = None
        if upload_r2:
            upload_info = _try_upload_artifact(
                res.path, st, fname, cp, delete_local=cleanup, smoke_tmp_only=use_smoke_tmp
            )

        artifacts_out.append({
            "layer": lyr,
            "layerType": _schema_layer_type(lyr),
            "filename": fname,
            "path": str(res.path),
            "r2Key": r2_key,
            "sizeBytes": res.size_bytes,
            "sha256": res.sha256,
            "tileCount": res.tile_count,
            "minZoom": res.min_zoom,
            "maxZoom": res.max_zoom,
            "bbox": res.bbox,
            "clustered": res.clustered,
            "quality": q_val,
            "provider": route_obj.provider,
            "license": route_obj.license,
            "acquisitionYears": years,
            "cogCount": len(cogs),
            "resumedUnits": len(already_done_units),
            "httpErrors": http_errors,
            "nodataTiles": nodata_tiles,
            "elapsedSec": round(elapsed_total, 3),
            "tilesPerSec": round(tps, 2),
            "mbPerSec": round(mbps, 3),
            "verified": verify["ok"],
            "goPmtilesVerified": verify["go_pmtiles_verified"],
            "upload": upload_info,
        })
        checkpoints_out.append(cp)

    try:
        if z17_writer is not None and z17_fname and z17_r2_key and z17_route:
            _finalize_one(z17_writer, "z17", z17_fname, z17_r2_key, z17_route, quality)
        if hd_writer is not None and hd_fname and hd_r2_key and hd_route:
            _finalize_one(hd_writer, "hd", hd_fname, hd_r2_key, hd_route, 75)
    finally:
        # Ensure any unfinalized writer closes cleanly without leaking handles or destroying resume_dir.
        if z17_writer is not None and not z17_writer._finalized:
            z17_writer.close(cleanup=not resume)
        if hd_writer is not None and not hd_writer._finalized:
            hd_writer.close(cleanup=not resume)

    return {
        "status": "completed",
        "stateCode": st,
        "regionId": rid,
        "partIndex": part_index,
        "partTotal": part_total,
        "singlePassPyramid": bool(want_z17 and want_hd),
        "elapsedSec": round(elapsed_total, 3),
        "superTilesProcessed": len(pending_work),
        "superTilesResumed": len(already_done_units),
        "artifacts": artifacts_out,
        "checkpoints": checkpoints_out,
        "skipped": skipped_notices,
    }


__all__ = [
    "DEFAULT_MAX_TILES_PER_PART",
    "OPTIMAL_GDAL_ENV",
    "SAT_BASE_CLIP_MIN_ZOOM",
    "SuperTileWork",
    "ThreadLocalCogVrtPool",
    "build_sat_part",
    "count_sat_base_tiles",
    "downsample_2x2_masked",
    "enumerate_hilbert_supertiles",
    "enumerate_sat_base_tiles",
    "get_state_bboxes",
    "load_state_regions",
    "partition_supertiles",
    "plan_state_sat",
]
