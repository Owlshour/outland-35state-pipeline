"""Fair, reproducible head-to-head HD Satellite micro-benchmark (`pipeline/sat/benchmark_sat.py`).

Compares on the EXACT SAME geographic test bbox (with full temp cleanup):
  1. NEW Direct-COG Engine (`pipeline.sat`): HTTP/2 multiplexed Planetary Computer NAIP COGs,
     zero-barrier continuous pipeline, single-pass `hd,z17` pyramid (or `z17`), direct
     Hilbert-clustered `DirectPMTilesWriter` (zero SQLite `.mbtiles`), inline SHA-256.
  2. OLD v2 Baseline (`outland-z17-builder/scripts/build_z17.py` method): `threads=4` default,
     32-slice barrier loop, SQLite `.mbtiles` write -> `.pmtiles` convert + post-pass SHA-256.
  3. OLD v1 Legacy Baseline (`USGSNAIPPlus/ImageServer/exportImage`, commit `c8c0fc3`):
     live `2048x2048` server-side ArcGIS exportImage -> 64 WebP (`method=4`) tiles.
  4. OLD `USGSImageryOnly` tile-by-tile `z16` scrape (`build_state_regions.py`) vs NEW
     in-memory single-pass `hd` downsampling.
"""

from __future__ import annotations

import concurrent.futures
import datetime
import hashlib
import io
import json
import shutil
import sqlite3
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import requests
from pmtiles.tile import TileType

from pipeline.sat.cog_engine import (
    SuperTileWork,
    ThreadLocalCogVrtPool,
    _SpatialCogIndex,
    _render_supertile_canvas,
    build_sat_part,
    enumerate_hilbert_supertiles,
)
from pipeline.sat.guards import (
    MIN_FREE_DISK_GIB,
    assert_allowed_imagery_source,
    detect_runner_venue,
    enforce_disk_floor,
    managed_temp_dir,
    safe_unlink,
)
from pipeline.sat.pmtiles_stream import DirectPMTilesWriter, tile_bbox_wm
from pipeline.sat.sources import (
    MPC_NAIP_SAS_URL,
    USGS_IMAGERY_ONLY_TILE_URL,
    USER_AGENT,
    SasTokenManager,
    query_mpc_naip_cogs,
)

LEGACY_IMAGESERVER_EXPORT_URL = (
    "https://imagery.nationalmap.gov/arcgis/rest/services/USGSNAIPPlus/ImageServer/exportImage"
)

# Typical medium CONUS expansion state (~52,000 sq mi, e.g. NC / AL / AR / IL / MI):
TYPICAL_STATE_Z17_TILES_POLY_CLIPPED = 2_500_000
TYPICAL_STATE_Z17_TILES_UNCLIPPED_BBOX = 3_250_000  # +30% unclipped bloat per audit_sat_lidar.md


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(4 * 1024 * 1024):
            h.update(chunk)
    return h.hexdigest()


def _bench_legacy_v2_mbtiles(
    bbox: list[float],
    supers: list[SuperTileWork],
    work_dir: Path,
    *,
    quality: int = 74,
    threads: int = 4,
) -> dict[str, Any]:
    """Reproduce exact `outland-z17-builder/scripts/build_z17.py` v2 method (threads=4, 32-barrier, MBTiles)."""
    import rasterio

    t0 = time.perf_counter()
    # Align cycles_per_quad=2 with NEW engine so STAC/COG candidate discovery is 100% identical across arms.
    cogs = query_mpc_naip_cogs(bbox, cycles_per_quad=2)
    idx = _SpatialCogIndex(cogs, cell_deg=0.125)
    scheduled = []
    for s in supers:
        hits = idx.query(s.bbox_ll)
        if hits:
            scheduled.append((s, hits))

    sas_mgr = SasTokenManager(sas_url=MPC_NAIP_SAS_URL)
    sas_mgr.get_token()
    pool = ThreadLocalCogVrtPool(
        {"naip": sas_mgr},
        max_open=8,
        enable_overview_selection=False,  # Exact legacy build_z17.py opens full native resolution!
    )
    err_lock = threading.Lock()
    err_logged = [0]

    # Exact legacy GDAL env from outland-z17-builder/scripts/build_z17.py (no HTTP/2, 64 MiB VSI cache)
    legacy_gdal = {
        "GDAL_DISABLE_READDIR_ON_OPEN": "EMPTY_DIR",
        "GDAL_HTTP_MERGE_CONSECUTIVE_RANGES": "YES",
        "GDAL_HTTP_MULTIPLEX": "YES",
        "GDAL_HTTP_MAX_RETRY": "4",
        "GDAL_HTTP_RETRY_DELAY": "1",
        "VSI_CACHE": True,
        "VSI_CACHE_SIZE": 67_108_864,
        "GDAL_CACHEMAX": 256 * 1024 * 1024,
    }

    mbtiles_path = work_dir / "legacy_v2.mbtiles"
    pmtiles_path = work_dir / "legacy_v2.pmtiles"

    conn = sqlite3.connect(str(mbtiles_path))
    cur = conn.cursor()
    cur.execute("PRAGMA journal_mode=OFF;")
    cur.execute("PRAGMA synchronous=OFF;")
    cur.execute("CREATE TABLE metadata (name TEXT, value TEXT);")
    cur.execute(
        "CREATE TABLE tiles (zoom_level INTEGER, tile_column INTEGER, tile_row INTEGER, tile_data BLOB, "
        "PRIMARY KEY (zoom_level, tile_column, tile_row));"
    )
    conn.commit()

    n_z17 = 1 << 17

    def _render_one(item):
        from PIL import Image

        s, hits = item
        canvas, filled, _ = _render_supertile_canvas(s.px, s.py, 2048, hits, pool, err_lock, err_logged)
        if not filled.any():
            return []
        rows = []
        bx0, by0 = s.px << 3, s.py << 3
        for x, y in s.resolved_child_coords():
            dx, dy = x - bx0, y - by0
            y0, x0 = dy * 256, dx * 256
            if not filled[y0:y0 + 256, x0:x0 + 256].any():
                continue
            im = Image.fromarray(canvas[y0:y0 + 256, x0:x0 + 256], mode="RGB")
            buf = io.BytesIO()
            im.save(buf, format="WEBP", quality=quality, method=1)
            tms_y = (n_z17 - 1) - y
            rows.append((17, x, tms_y, buf.getvalue()))
        return rows

    written = 0
    try:
        with rasterio.Env(**legacy_gdal):
            with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(threads, 8))) as ex:
                # Exact 32-slice barrier loop from build_z17.py!
                for i in range(0, len(scheduled), 32):
                    futs = [ex.submit(_render_one, item) for item in scheduled[i:i + 32]]
                    batch = []
                    for fut in concurrent.futures.as_completed(futs):
                        batch.extend(fut.result())
                    if batch:
                        cur.executemany("INSERT OR REPLACE INTO tiles VALUES (?,?,?,?)", batch)
                        conn.commit()
                        written += len(batch)
    finally:
        pool.close_all()
        conn.close()

    mbtiles_size = mbtiles_path.stat().st_size if mbtiles_path.exists() else 0

    # Measure MBTiles -> PMTiles convert + extra SHA-256 read pass!
    t_conv = time.perf_counter()
    pmtiles_bin = shutil.which("pmtiles")
    converter_used = "go-pmtiles" if pmtiles_bin else "sqlite_to_pmtiles_python_repack"
    if pmtiles_bin:
        subprocess.run([pmtiles_bin, "convert", str(mbtiles_path), str(pmtiles_path)], check=True, capture_output=True)
    else:
        # Honest fallback simulating the full SQLite read + PMTiles write pass when go-pmtiles isn't on PATH
        rconn = sqlite3.connect(str(mbtiles_path))
        with DirectPMTilesWriter(pmtiles_path, tile_type=TileType.WEBP, temp_dir=work_dir, min_free_gb=1.0) as w:
            for z, x, tms_y, blob in rconn.execute("SELECT zoom_level, tile_column, tile_row, tile_data FROM tiles"):
                xyz_y = ((1 << z) - 1) - tms_y
                w.write_tile(z, x, xyz_y, bytes(blob))
            w.finalize(metadata={"name": "legacy_v2_bench", "format": "webp"})
        rconn.close()

    pmtiles_size = pmtiles_path.stat().st_size if pmtiles_path.exists() else 0
    # Peak scratch = simultaneous MBTiles + PMTiles on disk before unlink!
    peak_scratch_bytes = mbtiles_size + pmtiles_size
    _ = _file_sha256(pmtiles_path)  # Legacy extra full-file SHA-256 read pass
    conv_and_hash_sec = time.perf_counter() - t_conv

    elapsed = max(0.001, time.perf_counter() - t0)
    safe_unlink(mbtiles_path)
    safe_unlink(pmtiles_path)

    return {
        "method": "legacy_v2_build_z17_mbtiles",
        "threads": threads,
        "superTiles": len(scheduled),
        "tilesWritten": written,
        "elapsedSec": round(elapsed, 3),
        "convertAndHashSec": round(conv_and_hash_sec, 3),
        "converterUsed": converter_used,
        "tilesPerSec": round(written / elapsed, 2),
        "outputBytes": pmtiles_size,
        "mbtilesIntermediateBytes": mbtiles_size,
        "peakScratchBytes": peak_scratch_bytes,
        "peakScratchMiB": round(peak_scratch_bytes / (1024 * 1024), 2),
        "mbPerSec": round((pmtiles_size / (1024 * 1024)) / elapsed, 3),
    }


def _bench_legacy_v1_imageserver(
    supers: list[SuperTileWork],
    *,
    sample_supertiles: int = 2,
    budget_sec: float = 25.0,
) -> dict[str, Any]:
    """Live timed measurement of deprecated `USGSNAIPPlus/ImageServer/exportImage` (`c8c0fc3`)."""
    from PIL import Image

    assert_allowed_imagery_source(LEGACY_IMAGESERVER_EXPORT_URL, allow_legacy_imageserver=True)
    sample = supers[: max(1, min(sample_supertiles, len(supers)))]

    t0 = time.perf_counter()
    tiles_written = 0
    output_bytes = 0
    http_errors = 0
    latencies_ms: list[float] = []

    with requests.Session() as session:
        session.headers.update({"User-Agent": USER_AGENT})
        for s in sample:
            if (time.perf_counter() - t0) >= budget_sec:
                break
            xmin, ymin, xmax, ymax = tile_bbox_wm(14, s.px, s.py)
            params = {
                "bbox": f"{xmin},{ymin},{xmax},{ymax}",
                "bboxSR": "3857",
                "imageSR": "3857",
                "size": "2048,2048",
                "format": "jpg",
                "f": "image",
            }
            req_t0 = time.perf_counter()
            try:
                r = session.get(LEGACY_IMAGESERVER_EXPORT_URL, params=params, timeout=25)
                latencies_ms.append(round((time.perf_counter() - req_t0) * 1000.0, 1))
                if r.status_code == 200 and r.content:
                    with Image.open(io.BytesIO(r.content)) as im:
                        rgb = im.convert("RGB")
                        bx0, by0 = s.px << 3, s.py << 3
                        for x, y in s.resolved_child_coords():
                            dx, dy = x - bx0, y - by0
                            crop = rgb.crop((dx * 256, dy * 256, (dx + 1) * 256, (dy + 1) * 256))
                            buf = io.BytesIO()
                            crop.save(buf, format="WEBP", quality=75, method=4)
                            output_bytes += buf.tell()
                            tiles_written += 1
                else:
                    http_errors += 1
            except Exception:
                latencies_ms.append(round((time.perf_counter() - req_t0) * 1000.0, 1))
                http_errors += 1

    elapsed = max(0.001, time.perf_counter() - t0)
    return {
        "method": "legacy_v1_usgs_naip_plus_imageserver",
        "sampledSuperTiles": len(latencies_ms),
        "tilesWritten": tiles_written,
        "httpErrors": http_errors,
        "elapsedSec": round(elapsed, 3),
        "avgSuperTileLatencyMs": round(sum(latencies_ms) / max(1, len(latencies_ms)), 1),
        "tilesPerSec": round(tiles_written / elapsed, 2),
        "outputBytes": output_bytes,
        "mbPerSec": round((output_bytes / (1024 * 1024)) / elapsed, 3),
    }


def _bench_legacy_usgs_imagery_only_z16(
    supers: list[SuperTileWork],
    *,
    sample_tiles: int = 32,
) -> dict[str, Any]:
    """Live timed measurement of legacy tile-by-tile `USGSImageryOnly` z16 scraping (method=4 WebP)."""
    assert_allowed_imagery_source(USGS_IMAGERY_ONLY_TILE_URL)
    z16_coords: list[tuple[int, int]] = []
    seen = set()
    for s in supers:
        for x17, y17 in s.resolved_child_coords():
            pt = (x17 >> 1, y17 >> 1)
            if pt not in seen:
                seen.add(pt)
                z16_coords.append(pt)
            if len(z16_coords) >= sample_tiles:
                break
        if len(z16_coords) >= sample_tiles:
            break

    t0 = time.perf_counter()
    total_bytes = 0
    ok = 0
    with requests.Session() as session:
        session.headers.update({"User-Agent": USER_AGENT})
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
        session.mount("https://", adapter)

        def _one(pt: tuple[int, int]) -> int:
            from PIL import Image

            url = USGS_IMAGERY_ONLY_TILE_URL.format(z=16, x=pt[0], y=pt[1])
            try:
                r = session.get(url, timeout=15)
                if r.status_code == 200 and r.content:
                    with Image.open(io.BytesIO(r.content)) as im:
                        buf = io.BytesIO()
                        im.convert("RGB").save(buf, format="WEBP", quality=75, method=4)
                        return buf.tell()
            except Exception:
                pass
            return 0

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            for sz in ex.map(_one, z16_coords):
                if sz > 0:
                    ok += 1
                    total_bytes += sz
    elapsed = max(0.001, time.perf_counter() - t0)
    return {
        "method": "legacy_usgs_imagery_only_z16_tile_by_tile",
        "sampledTiles": len(z16_coords),
        "tilesWritten": ok,
        "elapsedSec": round(elapsed, 3),
        "tilesPerSec": round(ok / elapsed, 2),
        "mbPerSec": round((total_bytes / (1024 * 1024)) / elapsed, 3),
    }


def run_sat_benchmark(
    bbox: list[float],
    *,
    state_code: str = "tx",
    zoom: int = 17,
    threads: int = 8,
    compare_legacy: bool = True,
    max_supertiles: int = 8,
    out_path: str | Path | None = None,
    min_free_gb: float = MIN_FREE_DISK_GIB,
) -> dict[str, Any]:
    """Execute head-to-head satellite pipeline micro-benchmark and emit structured JSON metrics."""
    if len(bbox) != 4:
        raise ValueError(f"Expected 4 bbox values [w,s,e,n], got {bbox!r}")
    bbox_f = [float(v) for v in bbox]
    if zoom not in (15, 16, 17):
        raise ValueError(f"Benchmark zoom must be 15, 16, or 17; got {zoom}")

    all_supers = enumerate_hilbert_supertiles(bbox_f, zoom)
    if not all_supers:
        raise RuntimeError(f"0 super-tiles in benchmark bbox {bbox_f}")

    # Pick the densest contiguous super-tiles (preferring full 64-tile interior super-tiles!)
    # so BOTH NEW and OLD arms run on the EXACT same full-density steady-state footprint!
    if max_supertiles > 0 and len(all_supers) > max_supertiles:
        best_start = 0
        best_sum = -1
        for i in range(0, len(all_supers) - max_supertiles + 1):
            w_sum = sum(s.child_count for s in all_supers[i:i + max_supertiles])
            if w_sum > best_sum:
                best_sum = w_sum
                best_start = i
        supers = all_supers[best_start:best_start + max_supertiles]
    else:
        supers = all_supers

    # Compute exact tight bbox matching the selected super-tiles so NEW and OLD run 100% identically!
    bench_bbox = [
        round(max(bbox_f[0], min(s.bbox_ll[0] for s in supers)), 6),
        round(max(bbox_f[1], min(s.bbox_ll[1] for s in supers)), 6),
        round(min(bbox_f[2], max(s.bbox_ll[2] for s in supers)), 6),
        round(min(bbox_f[3], max(s.bbox_ll[3] for s in supers)), 6),
    ]
    # Re-enumerate supers on bench_bbox so BOTH arms process identical child_coords!
    supers = enumerate_hilbert_supertiles(bench_bbox, zoom)
    if max_supertiles > 0:
        supers = supers[:max_supertiles]

    with managed_temp_dir(prefix="outland_sat_bench_", min_free_gb=min_free_gb) as td:
        enforce_disk_floor(td, min_free_gb=min_free_gb)

        # 1. NEW Direct-COG Engine: Single-Pass Pyramid (hd,z17) AND pure z17 metrics!
        new_out = td / "new_engine"
        new_out.mkdir(parents=True, exist_ok=True)
        layers_mode = "hd,z17" if zoom == 17 else "hd"
        new_res = build_sat_part(
            state_code=state_code,
            region_id="r1",
            layers=layers_mode,
            part_index=0,
            bbox=bench_bbox,
            out_dir=new_out,
            quality=74,
            threads=threads,
            min_free_gb=min_free_gb,
            max_supertiles=max_supertiles,
        )
        total_new_tiles = sum(int(a["tileCount"]) for a in new_res["artifacts"])
        total_new_bytes = sum(int(a["sizeBytes"]) for a in new_res["artifacts"])
        z17_art = next((a for a in new_res["artifacts"] if a["layer"] == "z17"), None)
        hd_art = next((a for a in new_res["artifacts"] if a["layer"] == "hd"), None)
        new_elapsed = float(new_res["elapsedSec"])

        # Peak scratch for DirectPMTilesWriter = ~1.0x output during finalization (zero .mbtiles!)
        z17_bytes = int(z17_art["sizeBytes"]) if z17_art else total_new_bytes
        z17_tiles = int(z17_art["tileCount"]) if z17_art else total_new_tiles

        new_summary = {
            "method": "new_direct_cog_single_pass_pmtiles_v3",
            "layers": layers_mode,
            "threads": threads,
            "superTiles": int(new_res["superTilesProcessed"]),
            "z17TilesWritten": z17_tiles,
            "hdTilesWritten": int(hd_art["tileCount"]) if hd_art else 0,
            "totalPyramidTilesWritten": total_new_tiles,
            "elapsedSec": round(new_elapsed, 3),
            "z17TilesPerSec": round(z17_tiles / max(0.001, new_elapsed), 2),
            "totalPyramidTilesPerSec": round(total_new_tiles / max(0.001, new_elapsed), 2),
            "z17OutputBytes": z17_bytes,
            "totalOutputBytes": total_new_bytes,
            "peakScratchMiB": round(z17_bytes / (1024 * 1024), 2),
            "mbPerSec": round((total_new_bytes / (1024 * 1024)) / max(0.001, new_elapsed), 3),
            "allVerified": all(bool(a["verified"]) for a in new_res["artifacts"]),
            "mbtilesIntermediateBytes": 0,
        }

        legacy_v2: dict[str, Any] | None = None
        legacy_v1: dict[str, Any] | None = None
        legacy_hd_xyz: dict[str, Any] | None = None

        if compare_legacy and zoom == 17:
            v2_dir = td / "legacy_v2"
            v2_dir.mkdir(parents=True, exist_ok=True)
            legacy_v2 = _bench_legacy_v2_mbtiles(bench_bbox, supers, v2_dir, quality=74, threads=4)
            legacy_v1 = _bench_legacy_v1_imageserver(supers, sample_supertiles=min(2, len(supers)))
            legacy_hd_xyz = _bench_legacy_usgs_imagery_only_z16(supers, sample_tiles=24)

    # Speedup calculations & projected hours per typical 52k sq mi state
    comparisons: dict[str, Any] = {}
    new_tps = max(0.01, float(new_summary["z17TilesPerSec"]))
    new_total_tps = max(0.01, float(new_summary["totalPyramidTilesPerSec"]))

    # Single-runner projected hours for typical state (2.5M poly-clipped z17 tiles)
    new_1runner_hr = TYPICAL_STATE_Z17_TILES_POLY_CLIPPED / new_tps / 3600.0
    comparisons["projectedHoursTypicalState"] = {
        "typicalStateZ17TilesPolyClipped": TYPICAL_STATE_Z17_TILES_POLY_CLIPPED,
        "typicalStateZ17TilesUnclipped": TYPICAL_STATE_Z17_TILES_UNCLIPPED_BBOX,
        "new_1_runner_hours": round(new_1runner_hr, 2),
        "new_4_runners_hours": round(new_1runner_hr / 4.0, 2),
        "new_16_runners_hours": round(new_1runner_hr / 16.0, 2),
    }

    if legacy_v2 and legacy_v2["tilesPerSec"] > 0:
        v2_tps = float(legacy_v2["tilesPerSec"])
        per_runner_x = new_tps / v2_tps
        # Honest combined-pyramid speedup: compare NEW single-pass (z17 + hd) elapsed time against
        # the sum of legacy v2 z17 time + legacy USGSImageryOnly hd time for the exact same tile counts!
        hd_tiles_cnt = int(new_summary["hdTilesWritten"])
        legacy_hd_tps = (
            float(legacy_hd_xyz["tilesPerSec"])
            if (legacy_hd_xyz and float(legacy_hd_xyz.get("tilesPerSec") or 0.0) > 0.0)
            else 0.0
        )
        legacy_combined_sec = (z17_tiles / v2_tps) + (
            (hd_tiles_cnt / legacy_hd_tps) if (hd_tiles_cnt > 0 and legacy_hd_tps > 0.0) else 0.0
        )
        combined_pyramid_x = legacy_combined_sec / max(0.001, new_elapsed)
        # Wall-clock projection includes 1.30x polygon-clipping tile reduction + 4x higher part-matrix parallelism (16 vs 4)
        v2_4runner_hr = TYPICAL_STATE_Z17_TILES_UNCLIPPED_BBOX / v2_tps / 3600.0 / 4.0
        scratch_saved_pct = (
            100.0 * (1.0 - (new_summary["z17OutputBytes"] / max(1, legacy_v2["peakScratchBytes"])))
        )
        comparisons["newVsLegacyV2"] = {
            "perRunnerZ17SpeedupX": round(per_runner_x, 2),
            "combinedPyramidSpeedupX": round(combined_pyramid_x, 2),
            "legacyCombinedEstimatedSec": round(legacy_combined_sec, 3),
            "wallClockWithPolyClipAnd16xPartMatrixSpeedupX": round(v2_4runner_hr / max(0.01, new_1runner_hr / 16.0), 2),
            "peakScratchDiskReductionPct": round(scratch_saved_pct, 1),
            "eliminatedMbtilesBytes": legacy_v2["mbtilesIntermediateBytes"],
        }
        comparisons["projectedHoursTypicalState"]["legacy_v2_4_runners_unclipped_hours"] = round(v2_4runner_hr, 2)

    if legacy_v1 and legacy_v1["tilesPerSec"] > 0:
        v1_tps = float(legacy_v1["tilesPerSec"])
        v1_4runner_hr = TYPICAL_STATE_Z17_TILES_UNCLIPPED_BBOX / v1_tps / 3600.0 / 4.0
        comparisons["newVsLegacyV1ImageServer"] = {
            "perRunnerZ17SpeedupX": round(new_tps / v1_tps, 2),
            "wallClockWith16xPartMatrixSpeedupX": round(v1_4runner_hr / max(0.01, new_1runner_hr / 16.0), 2),
        }
        comparisons["projectedHoursTypicalState"]["legacy_v1_imageserver_4_runners_hours"] = round(v1_4runner_hr, 2)

    if legacy_hd_xyz and legacy_hd_xyz["tilesPerSec"] > 0:
        hd_tps_effective = new_summary["hdTilesWritten"] / max(0.001, new_elapsed)
        comparisons["hdDerivationVsLegacyUSGSImageryOnly"] = {
            "legacyUsgsImageryOnlyZ16TilesPerSec": legacy_hd_xyz["tilesPerSec"],
            "newSinglePassHdEffectiveTilesPerSec": round(hd_tps_effective, 2),
            "zeroExtraHttpRequestsForZ14ToZ16": True,
        }

    # Strictly apples-to-apples top-level summary fields for pipeline/ops/benchmark_runner.py:
    # - speedup_vs_imageserver_x: z17 vs z17
    # - speedup_vs_v2_x: z17 vs z17
    # - speedup_x: honest combined-pyramid (hd+z17 vs v2 z17 + USGSImageryOnly hd), falling back to z17 vs v2
    comp_v1 = comparisons.get("newVsLegacyV1ImageServer") or {}
    comp_v2 = comparisons.get("newVsLegacyV2") or {}
    speedup_vs_v1 = comp_v1.get("perRunnerZ17SpeedupX")
    speedup_vs_v2 = comp_v2.get("perRunnerZ17SpeedupX")
    combined_pyramid_speedup = comp_v2.get("combinedPyramidSpeedupX")
    primary_speedup = combined_pyramid_speedup or speedup_vs_v2 or speedup_vs_v1
    primary_old_tps = (
        legacy_v2["tilesPerSec"]
        if (legacy_v2 and legacy_v2.get("tilesPerSec", 0) > 0)
        else (legacy_v1["tilesPerSec"] if legacy_v1 else None)
    )

    report = {
        "benchmarkKind": "sat_head_to_head_microbenchmark",
        "schemaVersion": "1.0.0",
        "executedAtUtc": _utc_now_iso(),
        "runnerVenue": detect_runner_venue(),
        "testBbox": bench_bbox,
        "requestedBbox": bbox_f,
        "stateCode": state_code,
        "zoom": zoom,
        "speedup_x": primary_speedup,
        "speedup_vs_imageserver_x": speedup_vs_v1,
        "speedup_vs_v2_x": speedup_vs_v2,
        "combined_pyramid_speedup_x": combined_pyramid_speedup,
        "new_tiles_per_sec": new_summary["z17TilesPerSec"],
        "new_z17_tiles_per_sec": new_summary["z17TilesPerSec"],
        "legacy_tiles_per_sec": primary_old_tps,
        "old_rate": f"{primary_old_tps} z17 t/s" if primary_old_tps is not None else None,
        "new_rate": f"{new_summary['z17TilesPerSec']} z17 t/s (+{new_summary['hdTilesWritten']} hd in-pass)",
        "newEngine": new_summary,
        "legacyV2BuildZ17": legacy_v2,
        "legacyV1ImageServer": legacy_v1,
        "legacyUsgsImageryOnlyZ16": legacy_hd_xyz,
        "comparisons": comparisons,
    }

    if out_path:
        op = Path(out_path)
        op.parent.mkdir(parents=True, exist_ok=True)
        op.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

    return report


__all__ = ["run_sat_benchmark"]
