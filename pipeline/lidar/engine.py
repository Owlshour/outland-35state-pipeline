"""Outland Maps 35-State High-Speed LiDAR & USGS 3DEP Terrain Acquisition Engine.

Implements the locked `eng-lidar` contract (`docs/ARCHITECTURE.md` §3.4 & §5.3):
  python -m pipeline.lidar.engine plan       --state <st> ...
  python -m pipeline.lidar.engine build-base --state <st> ...
  python -m pipeline.lidar.engine build-hd   --state <st> ...
  python -m pipeline.lidar.engine benchmark  --bbox w,s,e,n --out <json>

Output contract:
- Zero pre-rendered hillshade, slope, aspect, or contour PMTiles (100% client-side in engine.html).
- 512x512 RGB Lossless WebP (`VP8L`) Terrarium (`R*256 + G + B/256 - 32768`) in Hilbert-clustered
  PMTiles v3 with tight bounds headers.
- Base terrain: `{st}_terrain_z0_12.pmtiles` (z0-12).
- HD LiDAR/3DEP terrain: `{st}_terrain_hd_{6|7|8}-{x}-{y}.pmtiles` (<= 2,050,000,000 B; auto-split
  oversize z7 -> z8; NEVER z9; discard empty ocean blocks < 16,384 B).
"""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path
from typing import Any, Literal, Optional

from . import __version__
from .cog_3dep import CogBuildResult, build_terrarium_pmtiles_from_prd_tnm
from .geo import (
    PolygonClipper,
    block_to_z6_parent,
    bboxes_intersect,
    enumerate_z7_blocks,
    intersect_bboxes,
    parse_block_key,
    tile_bbox_ll,
    z7_to_z8_children,
)
from .guards import (
    DEFAULT_MIN_FREE_GB,
    MAX_LIDAR_BLOCK_BYTES,
    MIN_LIDAR_BLOCK_BYTES,
    STAGING_BUCKET,
    CheckpointStore,
    ManagedTempDir,
    build_artifact_record,
    build_shard_checkpoint,
    check_disk_free_space,
    compute_sha256,
    utc_now_iso,
    validate_staging_target,
    validate_state_code,
    write_shard_checkpoint_file,
)
from .mapterhorn import (
    extract_from_local_pmtiles,
    extract_mapterhorn_hd_block_smart,
    extract_remote_pmtiles,
)
from .sources import (
    MAPTERHORN_PLANET_URL,
    get_state_bboxes,
    load_lidar_catalog,
    load_state_entry,
    resolve_mapterhorn_planet_url,
    resolve_mapterhorn_z6_url,
)
from .terrarium import verify_terrarium_pmtiles

REPO_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_REGISTRY_PATH = REPO_ROOT / "catalog" / "registry_35states.json"
DEFAULT_LIDAR_CATALOG_PATH = REPO_ROOT / "catalog" / "sat_lidar_sources.json"


def _parse_bbox_str(raw: str) -> tuple[float, float, float, float]:
    parts = [float(x.strip()) for x in raw.split(",")]
    if len(parts) != 4:
        raise ValueError(f"Expected 4 comma-separated floats w,s,e,n, got: {raw!r}")
    w, s, e, n = parts
    if w >= e or s >= n or not (-180.0 <= w <= 180.0 and -180.0 <= e <= 180.0 and -90.0 <= s <= 90.0 and -90.0 <= n <= 90.0):
        raise ValueError(f"Invalid EPSG:4326 bbox: {raw!r}")
    return (w, s, e, n)


def _load_clipper(
    bboxes: list[tuple[float, float, float, float]],
    regions_geojson: Optional[Path | str] = None,
) -> Optional[PolygonClipper]:
    if regions_geojson is not None and Path(regions_geojson).exists():
        return PolygonClipper.from_file(regions_geojson, fallback_bboxes=bboxes)
    return None


def _get_r2_sync():
    from pipeline.orchestrator import r2_sync
    return r2_sync


def _maybe_upload_and_checkpoint(
    *,
    local_path: Path,
    r2_key: str,
    checkpoint: dict[str, Any],
    out_dir: Path,
    upload_r2: bool,
    cleanup: bool,
    dry_run: bool,
) -> dict[str, Any]:
    """Persist local ShardCheckpoint and optionally stream artifact + checkpoint to R2 staging."""
    validate_staging_target(STAGING_BUCKET, r2_key, operation="write")
    write_shard_checkpoint_file(out_dir / "checkpoints", checkpoint)
    upload_info: dict[str, Any] = {"uploaded": False, "r2_key": r2_key}
    if upload_r2:
        r2_sync = _get_r2_sync()
        up_res = r2_sync.upload_file(
            local_path,
            r2_key,
            verify_pmtiles=True,
            delete_local=cleanup,
            dry_run=dry_run,
        )
        r2_sync.write_checkpoint(checkpoint, dry_run=dry_run)
        upload_info = {
            "uploaded": not dry_run,
            "dry_run": dry_run,
            "r2_key": up_res.r2_key,
            "size_bytes": up_res.size_bytes,
            "sha256": up_res.sha256,
            "deleted_local": up_res.deleted_local,
            "throughput_mb_s": round(up_res.throughput_mb_s, 2),
        }
    return upload_info


# ---------------------------------------------------------------------------
# 1. plan_state_lidar(...)
# ---------------------------------------------------------------------------

def plan_state_lidar(
    state_code: str,
    *,
    registry_path: Path | str = DEFAULT_REGISTRY_PATH,
    lidar_catalog_path: Optional[Path | str] = DEFAULT_LIDAR_CATALOG_PATH,
    regions_geojson: Optional[Path | str] = None,
    source: Literal["mapterhorn", "prd-tnm", "auto"] = "mapterhorn",
    min_zoom: int = 13,
    max_zoom: int = 14,
    bbox_override: Optional[tuple[float, float, float, float]] = None,
) -> dict[str, Any]:
    """Plan polygon-clipped base (z0-12) and z7 HD LiDAR blocks (matrix-ready JSON)."""
    st = validate_state_code(state_code, allow_national=False)
    state_entry = load_state_entry(registry_path, st)
    lidar_cat = load_lidar_catalog(lidar_catalog_path)

    bboxes = [bbox_override] if bbox_override is not None else get_state_bboxes(state_entry)
    clipper = _load_clipper(bboxes, regions_geojson)
    z7_blocks = enumerate_z7_blocks(bboxes, clipper=clipper)

    regions = state_entry.get("regions") or []
    hd_blocks: list[dict[str, Any]] = []
    for bz, cx, cy in z7_blocks:
        block_key = f"{bz}-{cx}-{cy}"
        p6x, p6y = block_to_z6_parent(bz, cx, cy)
        tb = tile_bbox_ll(bz, cx, cy)
        # Clip block bbox to union of state bboxes
        clipped_parts = [c for c in (intersect_bboxes(tb, bb) for bb in bboxes) if c is not None]
        if not clipped_parts:
            continue
        cw = min(c[0] for c in clipped_parts)
        cs = min(c[1] for c in clipped_parts)
        ce = max(c[2] for c in clipped_parts)
        cn = max(c[3] for c in clipped_parts)
        rids = sorted(
            str(r["id"]) for r in regions
            if r.get("bbox") and bboxes_intersect(tb, r["bbox"])
        )
        fname = f"{st}_terrain_hd_{block_key}.pmtiles"
        r2_key = f"states/{st}/ready/{fname}"
        validate_staging_target(STAGING_BUCKET, r2_key, operation="write")
        hd_blocks.append({
            "shardId": f"terrain_hd_{block_key}",
            "blockKey": block_key,
            "parentZ6": f"6-{p6x}-{p6y}",
            "mapterhornUrl": resolve_mapterhorn_z6_url(p6x, p6y, lidar_cat),
            "bbox": [round(cw, 6), round(cs, 6), round(ce, 6), round(cn, 6)],
            "minZoom": int(min_zoom),
            "maxZoom": int(max_zoom),
            "filename": fname,
            "r2Key": r2_key,
            "regionIds": rids,
            "maxBlockBytes": MAX_LIDAR_BLOCK_BYTES,
            "autoSplitToZ8IfOversize": True,
        })

    base_fname = f"{st}_terrain_z0_12.pmtiles"
    base_r2_key = f"states/{st}/ready/{base_fname}"
    validate_staging_target(STAGING_BUCKET, base_r2_key, operation="write")

    return {
        "schemaVersion": "1.0.0",
        "generatedAtUtc": utc_now_iso(),
        "stateCode": st,
        "stateName": state_entry.get("name", st.upper()),
        "source": source,
        "polygonClipped": clipper is not None,
        "bboxes": [[round(v, 6) for v in b] for b in bboxes],
        "baseShard": {
            "shardId": "terrain_base_z0_12",
            "filename": base_fname,
            "r2Key": base_r2_key,
            "minZoom": 0,
            "maxZoom": 12,
            "mapterhornUrl": resolve_mapterhorn_planet_url(lidar_cat),
        },
        "hdBlockCount": len(hd_blocks),
        "blocks": hd_blocks,
        "hdBlocks": hd_blocks,
        "matrixBlockKeys": [b["blockKey"] for b in hd_blocks],
    }


# ---------------------------------------------------------------------------
# 2. build_terrain_base(...)
# ---------------------------------------------------------------------------

def build_terrain_base(
    state_code: str,
    *,
    out_dir: Path | str,
    registry_path: Path | str = DEFAULT_REGISTRY_PATH,
    lidar_catalog_path: Optional[Path | str] = DEFAULT_LIDAR_CATALOG_PATH,
    regions_geojson: Optional[Path | str] = None,
    us_cache: Optional[Path | str] = None,
    bbox_override: Optional[tuple[float, float, float, float]] = None,
    download_threads: int = 16,
    upload_r2: bool = False,
    cleanup: bool = False,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    resume: bool = True,
    dry_run: bool = False,
    use_go_pmtiles: bool = False,
) -> dict[str, Any]:
    """Extract and verify `{st}_terrain_z0_12.pmtiles` (512x512 VP8L Terrarium)."""
    st = validate_state_code(state_code, allow_national=False)
    out_root = Path(out_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    check_disk_free_space(out_root, min_free_gb=min_free_gb)

    state_entry = load_state_entry(registry_path, st)
    lidar_cat = load_lidar_catalog(lidar_catalog_path)
    bboxes = [bbox_override] if bbox_override is not None else get_state_bboxes(state_entry)
    clipper = _load_clipper(bboxes, regions_geojson)
    planet_url = resolve_mapterhorn_planet_url(lidar_cat)

    filename = f"{st}_terrain_z0_12.pmtiles"
    r2_key = f"states/{st}/ready/{filename}"
    validate_staging_target(STAGING_BUCKET, r2_key, operation="write")
    shard_id = "terrain_base_z0_12"
    final_path = out_root / filename
    ckpt_store = CheckpointStore(out_root / "lidar_checkpoint.json")

    if dry_run:
        return {
            "status": "dry_run",
            "stateCode": st,
            "shardId": shard_id,
            "filename": filename,
            "r2Key": r2_key,
            "sourceUrl": str(us_cache) if us_cache else planet_url,
            "bboxes": [list(b) for b in bboxes],
            "minZoom": 0,
            "maxZoom": 12,
        }

    # Idempotent resume check (R2 or local)
    if resume:
        if upload_r2:
            r2_sync = _get_r2_sync()
            existing = r2_sync.object_exists(r2_key, min_bytes=16_384)
            if existing is not None:
                cp = build_shard_checkpoint(
                    shard_id=shard_id,
                    state_code=st,
                    layer_type="terrain_base",
                    status="skipped_existing",
                    r2_key=r2_key,
                    size_bytes=existing["size_bytes"],
                    sha256=existing.get("sha256"),
                )
                write_shard_checkpoint_file(out_root / "checkpoints", cp)
                return {"status": "skipped_existing", "checkpoint": cp, "remote": existing}
        if ckpt_store.is_completed(shard_id) and final_path.exists():
            rec = ckpt_store.get_completed(shard_id) or {}
            if final_path.stat().st_size == rec.get("sizeBytes") and final_path.stat().st_size > 127:
                cp = build_shard_checkpoint(
                    shard_id=shard_id,
                    state_code=st,
                    layer_type="terrain_base",
                    status="skipped_existing",
                    r2_key=r2_key,
                    size_bytes=rec.get("sizeBytes"),
                    sha256=rec.get("sha256"),
                )
                return {"status": "skipped_existing", "checkpoint": cp, "localPath": str(final_path)}

    with ManagedTempDir(prefix=f"outland_{st}_base_", base_dir=out_root, min_free_gb=min_free_gb) as tmp_dir:
        tmp_out = tmp_dir / filename
        title = f"{state_entry.get('name', st.upper())} Base Terrain DEM (z0-z12)"
        if us_cache is not None and Path(us_cache).exists():
            res = extract_from_local_pmtiles(
                us_cache,
                tmp_out,
                bboxes=bboxes,
                min_zoom=0,
                max_zoom=12,
                name=title,
                clipper=clipper,
                min_free_gb=min_free_gb,
            )
            src_urls = [planet_url]
        else:
            res = extract_remote_pmtiles(
                planet_url,
                tmp_out,
                bboxes=bboxes,
                min_zoom=0,
                max_zoom=12,
                name=title,
                clipper=clipper,
                download_threads=download_threads,
                min_free_gb=min_free_gb,
                use_go_pmtiles_if_available=use_go_pmtiles,
                regions_geojson_path=Path(regions_geojson) if regions_geojson else None,
            )
            src_urls = [planet_url]

        if res.tile_count == 0 or not tmp_out.exists():
            raise RuntimeError(f"Zero base terrain tiles extracted for {st} (bboxes={bboxes})")

        qa = verify_terrarium_pmtiles(tmp_out, vertical_datum="EGM2008/NAVD88 (Mapterhorn)")
        sha_hex = compute_sha256(tmp_out)
        shutil.move(str(tmp_out), str(final_path))

    cp = build_shard_checkpoint(
        shard_id=shard_id,
        state_code=st,
        layer_type="terrain_base",
        status="completed",
        r2_key=r2_key,
        size_bytes=qa["file_size"],
        sha256=sha_hex,
        elapsed_sec=res.elapsed_sec,
        throughput_tiles_per_sec=res.throughput_tiles_s,
        throughput_mb_per_sec=res.throughput_mb_s,
    )
    upload_info = _maybe_upload_and_checkpoint(
        local_path=final_path,
        r2_key=r2_key,
        checkpoint=cp,
        out_dir=out_root,
        upload_r2=upload_r2,
        cleanup=cleanup,
        dry_run=dry_run,
    )
    ver_status = "verified_r2" if upload_info.get("uploaded") else "verified_local"
    artifact = build_artifact_record(
        state_code=st,
        layer_type="terrain_base",
        filename=filename,
        r2_key=r2_key,
        size_bytes=qa["file_size"],
        sha256=sha_hex,
        bbox=qa["bbox"],
        zoom_range=(qa["min_zoom"], qa["max_zoom"]),
        tile_count=qa["tile_count"],
        elevation_stats=qa["elevation_stats"],
        provider="mapterhorn",
        source_type="pmtiles_range_extract",
        source_urls=src_urls,
        license_name="CC BY 4.0 / US Federal Public Domain (USGS 3DEP via Mapterhorn)",
        verification_status=ver_status,
    )
    ckpt_store.mark_completed(
        shard_id,
        {
            "filename": filename,
            "r2Key": r2_key,
            "sizeBytes": qa["file_size"],
            "sha256": sha_hex,
            "tileCount": qa["tile_count"],
            "elevationStats": qa["elevation_stats"],
        },
    )
    return {
        "status": "completed",
        "localPath": None if upload_info.get("deleted_local") else str(final_path),
        "artifact": artifact,
        "checkpoint": cp,
        "qa": qa,
        "upload": upload_info,
        "metrics": {
            "elapsedSec": round(res.elapsed_sec, 3),
            "downloadedBytes": res.downloaded_bytes,
            "httpRequests": res.http_requests,
            "throughputMbPerSec": round(res.throughput_mb_s, 3),
            "throughputTilesPerSec": round(res.throughput_tiles_s, 2),
        },
    }


# ---------------------------------------------------------------------------
# 3. build_terrain_hd(...)
# ---------------------------------------------------------------------------

def build_terrain_hd(
    state_code: str,
    *,
    out_dir: Path | str,
    registry_path: Path | str = DEFAULT_REGISTRY_PATH,
    lidar_catalog_path: Optional[Path | str] = DEFAULT_LIDAR_CATALOG_PATH,
    regions_geojson: Optional[Path | str] = None,
    block: Optional[str] = None,
    blocks: Optional[str] = None,
    bbox_override: Optional[tuple[float, float, float, float]] = None,
    source: Literal["mapterhorn", "prd-tnm", "auto"] = "auto",
    min_zoom: int = 13,
    max_zoom: int = 14,
    download_threads: int = 16,
    upload_r2: bool = False,
    cleanup: bool = False,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    resume: bool = True,
    dry_run: bool = False,
    max_block_bytes: int = MAX_LIDAR_BLOCK_BYTES,
    min_block_bytes: Optional[int] = None,
    include_1m_cogs: bool = True,
) -> dict[str, Any]:
    """Build HD LiDAR/3DEP Terrarium PMTiles (`z13-14`, 512x512 VP8L, <=2.05 GB, NEVER z9)."""
    st = validate_state_code(state_code, allow_national=False)
    out_root = Path(out_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    check_disk_free_space(out_root, min_free_gb=min_free_gb)

    state_entry = load_state_entry(registry_path, st)
    lidar_cat = load_lidar_catalog(lidar_catalog_path)
    state_bboxes = [bbox_override] if bbox_override is not None else get_state_bboxes(state_entry)
    clipper = _load_clipper(state_bboxes, regions_geojson)
    eff_min_bytes = (
        int(min_block_bytes)
        if min_block_bytes is not None
        else (512 if bbox_override is not None else MIN_LIDAR_BLOCK_BYTES)
    )

    # Resolve target block keys (strictly z6, z7, or z8 — parse_block_key rejects z9+)
    target_blocks: list[tuple[int, int, int]] = []
    if block:
        target_blocks.append(parse_block_key(block))
    elif blocks and blocks.strip().lower() != "all":
        for tok in blocks.split(","):
            if tok.strip():
                target_blocks.append(parse_block_key(tok.strip()))
    else:
        target_blocks = enumerate_z7_blocks(state_bboxes, clipper=clipper)

    if not target_blocks:
        raise ValueError(f"No z6/z7/z8 blocks intersect state={st} bboxes={state_bboxes}")

    if dry_run:
        return {
            "status": "dry_run",
            "stateCode": st,
            "source": source,
            "minZoom": min_zoom,
            "maxZoom": max_zoom,
            "blocks": [f"{bz}-{bx}-{by}" for bz, bx, by in target_blocks],
            "bboxes": [list(b) for b in state_bboxes],
        }

    ckpt_store = CheckpointStore(out_root / "lidar_checkpoint.json")
    artifacts: list[dict[str, Any]] = []
    checkpoints: list[dict[str, Any]] = []
    skipped: list[str] = []
    r2_sync = _get_r2_sync() if upload_r2 else None
    vrt_cache_dir = out_root / ".vrt_cache"

    def _is_already_done(fname: str, shard_key: str) -> bool:
        if not resume:
            return False
        r2_key = f"states/{st}/ready/{fname}"
        if r2_sync is not None:
            if r2_sync.object_exists(r2_key, min_bytes=eff_min_bytes) is not None:
                return True
        if ckpt_store.is_completed(shard_key):
            fp = out_root / fname
            rec = ckpt_store.get_completed(shard_key) or {}
            if fp.exists() and fp.stat().st_size == rec.get("sizeBytes") and fp.stat().st_size >= eff_min_bytes:
                return True
        return False

    for bz, bx, by in target_blocks:
        bkey = f"{bz}-{bx}-{by}"
        fname_primary = f"{st}_terrain_hd_{bkey}.pmtiles"
        shard_primary = f"terrain_hd_{bkey}"

        if _is_already_done(fname_primary, shard_primary):
            skipped.append(fname_primary)
            cp = build_shard_checkpoint(
                shard_id=shard_primary,
                state_code=st,
                layer_type="terrain_hd",
                status="skipped_existing",
                r2_key=f"states/{st}/ready/{fname_primary}",
            )
            checkpoints.append(cp)
            continue

        # Fast-path resume check for z7 blocks previously split into z8 children:
        # if EVERY in-bounds z8 child is already completed, skip immediately (zero network, zero fallback!).
        if resume and bz == 7:
            in_bounds_z8: list[tuple[str, str, str]] = []
            for _, sx, sy in z7_to_z8_children(bx, by):
                cb = tile_bbox_ll(8, sx, sy)
                if any(bboxes_intersect(cb, sb) for sb in state_bboxes) and (
                    clipper is None or clipper.intersects_bbox(cb)
                ):
                    ck = f"8-{sx}-{sy}"
                    cfn = f"{st}_terrain_hd_{ck}.pmtiles"
                    in_bounds_z8.append((ck, cfn, f"terrain_hd_{ck}"))
            if in_bounds_z8 and all(_is_already_done(cfn, csid) for _, cfn, csid in in_bounds_z8):
                for ck, cfn, csid in in_bounds_z8:
                    skipped.append(cfn)
                    checkpoints.append(
                        build_shard_checkpoint(
                            shard_id=csid,
                            state_code=st,
                            layer_type="terrain_hd",
                            status="skipped_existing",
                            r2_key=f"states/{st}/ready/{cfn}",
                        )
                    )
                continue

        # Decide effective source:
        # - `mapterhorn`: fast drop-in z13-14 VP8L extraction
        # - `prd-tnm`: direct USGS 1m + 10m/5m COG Terrarium streaming
        # - `auto`: mapterhorn for z<=14 (falling back to prd-tnm ONLY when upstream has 0 tiles), prd-tnm for z>=15
        eff_source = source
        if eff_source == "auto":
            eff_source = "prd-tnm" if max_zoom >= 15 else "mapterhorn"

        produced: list[tuple[str, str, Path, str, str, list[str], str, float, int, int, float, float]] = []
        local_skipped: list[str] = []
        mh_stats: dict[str, Any] = {}
        # Tuple fields:
        # (block_key, filename, local_tmp_path, provider, source_type, urls, datum,
        #  elapsed_sec, dl_bytes, reqs, mb_s, tiles_s)

        with ManagedTempDir(prefix=f"outland_{st}_hd_{bkey}_", base_dir=out_root, min_free_gb=min_free_gb) as tmp_dir:
            if eff_source == "mapterhorn":
                p6x, p6y = block_to_z6_parent(bz, bx, by)
                src_url = resolve_mapterhorn_z6_url(p6x, p6y, lidar_cat)
                extracted = extract_mapterhorn_hd_block_smart(
                    state_code=st,
                    src_url=src_url,
                    bz=bz,
                    bx=bx,
                    by=by,
                    clip_bboxes=state_bboxes,
                    out_dir=tmp_dir,
                    min_zoom=min_zoom,
                    max_zoom=max_zoom,
                    clipper=clipper,
                    download_threads=download_threads,
                    min_free_gb=min_free_gb,
                    max_block_bytes=max_block_bytes,
                    min_block_bytes=eff_min_bytes,
                    skip_checker=lambda fn: _is_already_done(fn, f"terrain_hd_{fn.split('_terrain_hd_')[-1].removesuffix('.pmtiles')}"),
                    skipped_out=local_skipped,
                    stats_out=mh_stats,
                )
                for sfn in local_skipped:
                    skipped.append(sfn)
                    sbk = sfn.split("_terrain_hd_")[-1].removesuffix(".pmtiles")
                    checkpoints.append(
                        build_shard_checkpoint(
                            shard_id=f"terrain_hd_{sbk}",
                            state_code=st,
                            layer_type="terrain_hd",
                            status="skipped_existing",
                            r2_key=f"states/{st}/ready/{sfn}",
                        )
                    )
                for out_bkey, out_fname, eres in extracted:
                    produced.append((
                        out_bkey, out_fname, eres.output_path,
                        "mapterhorn", "pmtiles_range_extract", [src_url],
                        "EGM2008/NAVD88 (Mapterhorn)",
                        eres.elapsed_sec, eres.downloaded_bytes, eres.http_requests,
                        eres.throughput_mb_s, eres.throughput_tiles_s,
                    ))

                # Auto fallback to direct USGS prd-tnm COGs ONLY when Mapterhorn genuinely
                # had zero upstream coverage (NEVER when shards were skipped-existing on resume!).
                if (
                    source == "auto"
                    and not produced
                    and not local_skipped
                    and not mh_stats.get("had_upstream_tiles", False)
                ):
                    eff_source = "prd-tnm"

            if eff_source == "prd-tnm":
                tb = tile_bbox_ll(bz, bx, by)
                clipped_boxes = [c for c in (intersect_bboxes(tb, bb) for bb in state_bboxes) if c is not None]
                if clipped_boxes:
                    tmp_out = tmp_dir / fname_primary
                    cres: CogBuildResult = build_terrarium_pmtiles_from_prd_tnm(
                        state_code=st,
                        bboxes=clipped_boxes,
                        out_path=tmp_out,
                        min_zoom=min_zoom,
                        max_zoom=max_zoom,
                        tile_pixels=512,
                        clipper=clipper,
                        download_threads=download_threads,
                        min_free_gb=min_free_gb,
                        include_1m=include_1m_cogs,
                        cache_dir=vrt_cache_dir,
                        name=f"{state_entry.get('name', st.upper())} USGS 3DEP 1m/10m {bkey} (z{min_zoom}-z{max_zoom})",
                    )
                    if cres.tile_count > 0 and cres.file_size >= eff_min_bytes:
                        produced.append((
                            bkey, fname_primary, tmp_out,
                            "usgs_prd_tnm", "cog_s3_stream", cres.sources_used,
                            "NAVD88",
                            cres.elapsed_sec, cres.downloaded_bytes, cres.http_requests,
                            cres.throughput_mb_s, cres.throughput_tiles_s,
                        ))

            # Verify, hash, atomically move to out_root, upload (if requested), checkpoint!
            for (
                out_bkey, out_fname, tmp_file, provider, src_type, src_urls, datum,
                elapsed_s, dl_bytes, reqs, mb_s, tiles_s
            ) in produced:
                if tmp_file.stat().st_size > max_block_bytes:
                    raise RuntimeError(
                        f"Refusing oversize LiDAR block {out_fname}: "
                        f"{tmp_file.stat().st_size:,} > {max_block_bytes:,} bytes"
                    )
                qa = verify_terrarium_pmtiles(tmp_file, vertical_datum=datum)
                sha_hex = compute_sha256(tmp_file)
                final_path = out_root / out_fname
                shutil.move(str(tmp_file), str(final_path))

                r2_key = f"states/{st}/ready/{out_fname}"
                shard_id = f"terrain_hd_{out_bkey}"
                cp = build_shard_checkpoint(
                    shard_id=shard_id,
                    state_code=st,
                    layer_type="terrain_hd",
                    status="completed",
                    r2_key=r2_key,
                    size_bytes=qa["file_size"],
                    sha256=sha_hex,
                    elapsed_sec=elapsed_s,
                    throughput_tiles_per_sec=tiles_s,
                    throughput_mb_per_sec=mb_s,
                )
                upload_info = _maybe_upload_and_checkpoint(
                    local_path=final_path,
                    r2_key=r2_key,
                    checkpoint=cp,
                    out_dir=out_root,
                    upload_r2=upload_r2,
                    cleanup=cleanup,
                    dry_run=dry_run,
                )
                ver_status = "verified_r2" if upload_info.get("uploaded") else "verified_local"
                lic = (
                    "US Federal Public Domain (USGS 3DEP)"
                    if provider == "usgs_prd_tnm"
                    else "CC BY 4.0 / US Federal Public Domain (USGS 3DEP via Mapterhorn)"
                )
                art = build_artifact_record(
                    state_code=st,
                    layer_type="terrain_hd",
                    filename=out_fname,
                    r2_key=r2_key,
                    size_bytes=qa["file_size"],
                    sha256=sha_hex,
                    bbox=qa["bbox"],
                    zoom_range=(qa["min_zoom"], qa["max_zoom"]),
                    tile_count=qa["tile_count"],
                    elevation_stats=qa["elevation_stats"],
                    provider=provider,
                    source_type=src_type,
                    source_urls=src_urls or [MAPTERHORN_PLANET_URL],
                    license_name=lic,
                    block_key=out_bkey,
                    verification_status=ver_status,
                )
                ckpt_store.mark_completed(
                    shard_id,
                    {
                        "filename": out_fname,
                        "r2Key": r2_key,
                        "sizeBytes": qa["file_size"],
                        "sha256": sha_hex,
                        "tileCount": qa["tile_count"],
                        "elevationStats": qa["elevation_stats"],
                        "blockKey": out_bkey,
                    },
                )
                artifacts.append(art)
                checkpoints.append(cp)

    return {
        "status": "completed",
        "stateCode": st,
        "source": source,
        "builtCount": len(artifacts),
        "skippedCount": len(skipped),
        "skippedFiles": skipped,
        "artifacts": artifacts,
        "checkpoints": checkpoints,
    }


# ---------------------------------------------------------------------------
# 4. Head-to-Head Speedup Benchmark
# ---------------------------------------------------------------------------

def run_benchmark(
    bbox: tuple[float, float, float, float],
    *,
    out_json: Path | str,
    state_code: Optional[str] = None,
    zoom: int = 14,
    download_threads: int = 16,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
) -> dict[str, Any]:
    """Compare NEW parallel HTTP/2 Mapterhorn + USGS prd-tnm COG engine vs fair 15-state baselines."""
    w, s, e, n = bbox
    if state_code is None:
        mid_lon, mid_lat = 0.5 * (w + e), 0.5 * (s + n)
        if mid_lat > 50.0 or mid_lon < -130.0:
            state_code = "ak" if mid_lat > 45.0 else "hi"
        else:
            state_code = "vt" if mid_lon > -74.0 else "wa"
    st = validate_state_code(state_code, allow_national=False)
    out_path = Path(out_json)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    check_disk_free_space(out_path.parent, min_free_gb=min_free_gb)

    z7_blocks = enumerate_z7_blocks([bbox])
    if not z7_blocks:
        raise ValueError(f"BBox {bbox} covers no z7 block")
    bz, cx, cy = z7_blocks[0]
    p6x, p6y = block_to_z6_parent(bz, cx, cy)
    src_url = resolve_mapterhorn_z6_url(p6x, p6y)

    with ManagedTempDir(prefix="outland_lidar_bench_", base_dir=out_path.parent, min_free_gb=min_free_gb) as td:
        # 1. Fair live 4-thread coalesced baseline (mirrors real go-pmtiles --download-threads=4 coalescing)
        legacy_out = td / "legacy_coalesced_4t.pmtiles"
        legacy_res = extract_remote_pmtiles(
            src_url,
            legacy_out,
            bboxes=[bbox],
            min_zoom=zoom,
            max_zoom=zoom,
            name="Benchmark Fair Live 4t Coalesced",
            download_threads=4,
            min_free_gb=min_free_gb,
            coalesce=True,
            max_span=2 * 1024 * 1024,
        )

        # 2. NEW parallel coalesced Mapterhorn Range extractor (16 threads, 8 MiB Hilbert spans)
        new_mh_out = td / "new_mapterhorn_16t.pmtiles"
        new_mh_res = extract_remote_pmtiles(
            src_url,
            new_mh_out,
            bboxes=[bbox],
            min_zoom=zoom,
            max_zoom=zoom,
            name="Benchmark New Coalesced 16t",
            download_threads=download_threads,
            min_free_gb=min_free_gb,
            coalesce=True,
            max_span=8 * 1024 * 1024,
        )
        new_mh_qa = verify_terrarium_pmtiles(new_mh_out, vertical_datum="EGM2008/NAVD88 (Mapterhorn)")

        # 3. NEW direct USGS prd-tnm 1m + 10m COG -> 512x512 VP8L Terrarium PMTiles
        cog_out = td / "new_prd_tnm_cog.pmtiles"
        cw_span, ch_span = min(e - w, 0.04), min(n - s, 0.04)
        mx, my = 0.5 * (w + e), 0.5 * (s + n)
        cog_bbox = (mx - 0.5 * cw_span, my - 0.5 * ch_span, mx + 0.5 * cw_span, my + 0.5 * ch_span)
        cog_res = build_terrarium_pmtiles_from_prd_tnm(
            state_code=st,
            bboxes=[cog_bbox],
            out_path=cog_out,
            min_zoom=zoom,
            max_zoom=zoom,
            tile_pixels=512,
            download_threads=download_threads,
            min_free_gb=min_free_gb,
            include_1m=True,
            cache_dir=td / "vrt_cache",
        )
        cog_qa = verify_terrarium_pmtiles(cog_out, vertical_datum="NAVD88")

    # Empirical 15-state production baseline (docs/audit_sat_lidar.md §2.2):
    # Idaho 11.84 GiB (12 blocks) took 91 min via serial 1-runner GODEBUG=http2client=0 --download-threads=4 (~2.45 MB/s)
    audited_old_mb_s = 2.45
    speedup_vs_live_4t = round(new_mh_res.throughput_mb_s / max(0.001, legacy_res.throughput_mb_s), 2)
    speedup_vs_audited_15state = round(new_mh_res.throughput_mb_s / audited_old_mb_s, 2)
    matrix_4runner_speedup = round(speedup_vs_audited_15state * 4.0, 2)
    projected_id_old_min = 91.0
    projected_id_new_1runner_min = round((11.84 * 1024.0) / max(0.1, new_mh_res.throughput_mb_s) / 60.0, 2)
    projected_id_new_4runner_min = round(projected_id_new_1runner_min / 4.0, 2)

    report = {
        "benchmarkKind": "lidar_terrain_speedup",
        "generatedAtUtc": utc_now_iso(),
        "stateCode": st,
        "bbox": [round(v, 6) for v in bbox],
        "zoom": zoom,
        "downloadThreads": download_threads,
        # Fair headline fields for pipeline/ops/benchmark_runner.py (anchored to audited 15-state baseline)
        "legacy_mb_s": audited_old_mb_s,
        "new_mb_s": round(new_mh_res.throughput_mb_s, 3),
        "old_rate": f"{audited_old_mb_s:.2f} MB/s (audited 15-state serial 4t)",
        "new_rate": f"{new_mh_res.throughput_mb_s:.2f} MB/s (16t coalesced; {legacy_res.throughput_mb_s:.2f} MB/s @ 4t live)",
        "speedup_x": speedup_vs_audited_15state,
        "speedup_vs_audited_15state_x": speedup_vs_audited_15state,
        "speedup_vs_live_4t_coalesced_x": speedup_vs_live_4t,
        "matrix_4runner_speedup_x": matrix_4runner_speedup,
        "legacyLiveCoalesced4t": {
            "tileCount": legacy_res.tile_count,
            "fileSizeBytes": legacy_res.file_size,
            "downloadedBytes": legacy_res.downloaded_bytes,
            "httpRequests": legacy_res.http_requests,
            "elapsedSec": round(legacy_res.elapsed_sec, 3),
            "throughputMbPerSec": round(legacy_res.throughput_mb_s, 3),
            "throughputTilesPerSec": round(legacy_res.throughput_tiles_s, 2),
        },
        "legacyAudited15StateBaseline": {
            "reference": "Idaho 11.84 GiB (12 blocks) in 91 min via serial GODEBUG=http2client=0 --download-threads=4 (docs/audit_sat_lidar.md §2.2)",
            "sustainedMbPerSec": audited_old_mb_s,
            "idahoWallClockMin": projected_id_old_min,
        },
        "newMapterhornCoalesced": {
            "tileCount": new_mh_res.tile_count,
            "fileSizeBytes": new_mh_res.file_size,
            "downloadedBytes": new_mh_res.downloaded_bytes,
            "httpRequests": new_mh_res.http_requests,
            "elapsedSec": round(new_mh_res.elapsed_sec, 3),
            "throughputMbPerSec": round(new_mh_res.throughput_mb_s, 3),
            "throughputTilesPerSec": round(new_mh_res.throughput_tiles_s, 2),
            "elevationStats": new_mh_qa["elevation_stats"],
            "pmtilesVerified": True,
        },
        "newPrdTnmDirectCog": {
            "bbox": [round(v, 6) for v in cog_bbox],
            "tileCount": cog_res.tile_count,
            "fileSizeBytes": cog_res.file_size,
            "sourcesUsed": cog_res.sources_used,
            "downloadedBytes": cog_res.downloaded_bytes,
            "httpRequests": cog_res.http_requests,
            "elapsedSec": round(cog_res.elapsed_sec, 3),
            "throughputMbPerSec": round(cog_res.throughput_mb_s, 3),
            "throughputTilesPerSec": round(cog_res.throughput_tiles_s, 2),
            "elevationStats": cog_qa["elevation_stats"],
            "pmtilesVerified": True,
        },
        "speedupSummary": {
            "singleRunnerVsAudited15StateX": speedup_vs_audited_15state,
            "singleRunnerVsLive4tCoalescedX": speedup_vs_live_4t,
            "matrix4RunnerVsAudited15StateX": matrix_4runner_speedup,
            "projectedIdaho1RunnerMin": projected_id_new_1runner_min,
            "projectedIdaho4RunnerMatrixMin": projected_id_new_4runner_min,
        },
    }
    out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return report


# ---------------------------------------------------------------------------
# CLI Entrypoint (`docs/ARCHITECTURE.md` §5.3)
# ---------------------------------------------------------------------------

def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m pipeline.lidar.engine",
        description="Outland Maps 35-State High-Speed LiDAR & USGS 3DEP Terrain Acquisition Engine",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    sub = parser.add_subparsers(dest="command")

    # 1. plan
    p_plan = sub.add_parser("plan", help="Compute polygon-clipped base & z7 HD LiDAR blocks for a state")
    p_plan.add_argument("--state", required=True, help="Target 35-state lowercase code")
    p_plan.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY_PATH)
    p_plan.add_argument("--lidar-catalog", type=Path, default=DEFAULT_LIDAR_CATALOG_PATH)
    p_plan.add_argument("--regions-geojson", type=Path, default=None)
    p_plan.add_argument("--source", choices=["mapterhorn", "prd-tnm", "auto"], default="mapterhorn")
    p_plan.add_argument("--min-zoom", type=int, default=13)
    p_plan.add_argument("--max-zoom", type=int, default=14)
    p_plan.add_argument("--bbox", default=None, help="Optional override bbox w,s,e,n")
    p_plan.add_argument("--out", type=Path, default=None, help="Write plan JSON to file")

    # 2. build-base
    p_base = sub.add_parser("build-base", help="Extract & verify {st}_terrain_z0_12.pmtiles")
    p_base.add_argument("--state", required=True)
    p_base.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY_PATH)
    p_base.add_argument("--lidar-catalog", type=Path, default=DEFAULT_LIDAR_CATALOG_PATH)
    p_base.add_argument("--regions-geojson", type=Path, default=None)
    p_base.add_argument("--us-cache", type=Path, default=None)
    p_base.add_argument("--bbox", default=None)
    p_base.add_argument("--out-dir", type=Path, required=True)
    p_base.add_argument("--download-threads", type=int, default=16)
    p_base.add_argument("--upload-r2", action="store_true")
    p_base.add_argument("--cleanup", action="store_true")
    p_base.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)
    p_base.add_argument("--resume", action="store_true")
    p_base.add_argument("--dry-run", action="store_true")
    p_base.add_argument("--use-go-pmtiles", action="store_true")
    p_base.add_argument("--json-out", type=Path, default=None)

    # 3. build-hd
    p_hd = sub.add_parser("build-hd", help="Build z13-14 HD LiDAR/3DEP Terrarium PMTiles")
    p_hd.add_argument("--state", required=True)
    p_hd.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY_PATH)
    p_hd.add_argument("--lidar-catalog", type=Path, default=DEFAULT_LIDAR_CATALOG_PATH)
    p_hd.add_argument("--regions-geojson", type=Path, default=None)
    p_hd.add_argument("--block", default=None, help="Single block key e.g. 7-20-45 (NEVER z9)")
    p_hd.add_argument("--blocks", default=None, help="'all' or comma-separated block keys")
    p_hd.add_argument("--bbox", default=None, help="Optional bbox w,s,e,n")
    p_hd.add_argument("--source", choices=["mapterhorn", "prd-tnm", "auto"], default="auto")
    p_hd.add_argument("--min-zoom", type=int, default=13)
    p_hd.add_argument("--max-zoom", type=int, default=14)
    p_hd.add_argument("--out-dir", type=Path, required=True)
    p_hd.add_argument("--download-threads", type=int, default=16)
    p_hd.add_argument("--upload-r2", action="store_true")
    p_hd.add_argument("--cleanup", action="store_true")
    p_hd.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)
    p_hd.add_argument("--resume", action="store_true")
    p_hd.add_argument("--dry-run", action="store_true")
    p_hd.add_argument("--no-1m-cogs", action="store_true", help="Skip 1m TNM query and use 10m VRT only (for prd-tnm)")
    p_hd.add_argument("--json-out", type=Path, default=None)

    # 4. benchmark
    p_bench = sub.add_parser("benchmark", help="Run head-to-head LiDAR/3DEP throughput benchmark")
    p_bench.add_argument("--bbox", required=True, help="Test bbox w,s,e,n (EPSG:4326)")
    p_bench.add_argument("--out", type=Path, required=True, help="Output benchmark JSON path")
    p_bench.add_argument("--state", default=None, help="Optional 35-state code (auto-detected from bbox if omitted)")
    p_bench.add_argument("--zoom", type=int, default=14)
    p_bench.add_argument("--download-threads", type=int, default=16)
    p_bench.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)

    return parser


def _emit_json(data: dict[str, Any], out_path: Optional[Path] = None) -> None:
    text = json.dumps(data, indent=2) + "\n"
    if out_path is not None:
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(text, encoding="utf-8")
    print(text, end="", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    if not args.command:
        parser.print_help()
        return 0

    if args.command == "plan":
        plan = plan_state_lidar(
            args.state,
            registry_path=args.registry,
            lidar_catalog_path=args.lidar_catalog,
            regions_geojson=args.regions_geojson,
            source=args.source,
            min_zoom=args.min_zoom,
            max_zoom=args.max_zoom,
            bbox_override=_parse_bbox_str(args.bbox) if args.bbox else None,
        )
        _emit_json(plan, args.out)
        return 0

    if args.command == "build-base":
        res = build_terrain_base(
            args.state,
            out_dir=args.out_dir,
            registry_path=args.registry,
            lidar_catalog_path=args.lidar_catalog,
            regions_geojson=args.regions_geojson,
            us_cache=args.us_cache,
            bbox_override=_parse_bbox_str(args.bbox) if args.bbox else None,
            download_threads=args.download_threads,
            upload_r2=args.upload_r2,
            cleanup=args.cleanup,
            min_free_gb=args.min_free_gb,
            resume=args.resume,
            dry_run=args.dry_run,
            use_go_pmtiles=args.use_go_pmtiles,
        )
        _emit_json(res, args.json_out)
        return 0

    if args.command == "build-hd":
        res = build_terrain_hd(
            args.state,
            out_dir=args.out_dir,
            registry_path=args.registry,
            lidar_catalog_path=args.lidar_catalog,
            regions_geojson=args.regions_geojson,
            block=args.block,
            blocks=args.blocks,
            bbox_override=_parse_bbox_str(args.bbox) if args.bbox else None,
            source=args.source,
            min_zoom=args.min_zoom,
            max_zoom=args.max_zoom,
            download_threads=args.download_threads,
            upload_r2=args.upload_r2,
            cleanup=args.cleanup,
            min_free_gb=args.min_free_gb,
            resume=args.resume,
            dry_run=args.dry_run,
            include_1m_cogs=not args.no_1m_cogs,
        )
        _emit_json(res, args.json_out)
        return 0

    if args.command == "benchmark":
        res = run_benchmark(
            _parse_bbox_str(args.bbox),
            out_json=args.out,
            state_code=args.state,
            zoom=args.zoom,
            download_threads=args.download_threads,
            min_free_gb=args.min_free_gb,
        )
        _emit_json(res, None)
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
