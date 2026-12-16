"""CLI entrypoint and head-to-head speedup benchmark for `pipeline.core` (`ARCHITECTURE.md` §5.1).

Subcommands:
  python -m pipeline.core.cli fetch-national ...
  python -m pipeline.core.cli build-state ...
  python -m pipeline.core.cli benchmark ...
  python -m pipeline.core.cli probe
"""

from __future__ import annotations

import argparse
import asyncio
import datetime
import json
import ssl
import sys
import tempfile
import time
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

from .arcgis_fast import harvest_arcgis_layer_async
from .config import (
    DEFAULT_MIN_FREE_GB,
    PROJECT_ROOT,
    USER_AGENT,
    CoreConfig,
    probe_capabilities,
    redact_secrets,
    validate_state_code,
)
from .national_bulk import fetch_national_async
from .schema import derive_projected_parcel_out_fields
from .state_harvester import ALL_CORE_LAYERS, build_state_core_async


def _parse_bbox(raw: str | None) -> tuple[float, float, float, float] | None:
    if not raw:
        return None
    parts = [float(x.strip()) for x in raw.split(",")]
    if len(parts) != 4:
        raise ValueError(f"Expected 4 comma-separated floats for --bbox, got {raw!r}")
    return (parts[0], parts[1], parts[2], parts[3])


def _legacy_serial_arcgis_fetch(
    layer_url: str,
    *,
    max_features: int = 12_000,
    page_size: int = 1000,
) -> tuple[int, float]:
    """Reproduce exact legacy `build_state_core.py` serial `urllib` + `outFields='*'` pagination."""
    ctx = ssl.create_default_context()

    def _get(url: str, params: dict[str, str]) -> dict[str, Any]:
        full = f"{url}?{urllib.parse.urlencode(params)}"
        req = urllib.request.Request(full, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=45, context=ctx) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))

    t0 = time.monotonic()
    meta = _get(layer_url, {"f": "json"})
    oid_field = meta.get("objectIdField") or "OBJECTID"
    for fld in meta.get("fields") or []:
        if fld.get("type") == "esriFieldTypeOID":
            oid_field = fld.get("name")
            break
    step = min(page_size, max(200, int(meta.get("maxRecordCount") or page_size)))
    last_oid = -1
    count = 0
    while count < max_features:
        q_where = f"({oid_field} > {last_oid})" if last_oid >= 0 else "1=1"
        params = {
            "where": q_where,
            "outFields": "*",
            "orderByFields": f"{oid_field} ASC",
            "resultRecordCount": str(step),
            "outSR": "4326",
            "geometryPrecision": "6",
            "f": "geojson",
        }
        try:
            feats = _get(f"{layer_url}/query", params).get("features") or []
        except Exception:
            params["f"] = "json"
            feats = _get(f"{layer_url}/query", params).get("features") or []
        if not feats:
            break
        max_seen = last_oid
        for f in feats:
            props = f.get("properties") or f.get("attributes") or {}
            oid_val = props.get(oid_field) or f.get("id")
            if oid_val is not None:
                try:
                    oi = int(oid_val)
                    if oi > max_seen:
                        max_seen = oi
                except (TypeError, ValueError):
                    pass
            count += 1
            if count >= max_features:
                break
        if len(feats) < step or max_seen <= last_oid:
            break
        last_oid = max_seen
    return count, max(0.001, time.monotonic() - t0)


async def run_core_benchmark_async(
    state_code: str,
    registry_path: Path,
    *,
    sample_features: int = 12_000,
    concurrency: int = 16,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
) -> dict[str, Any]:
    """Fair head-to-head timed micro-benchmark: NEW async parallel OID + column projection vs LEGACY serial urllib."""
    st = validate_state_code(state_code, allow_national=False)
    reg = json.loads(registry_path.read_text(encoding="utf-8"))
    cfg = reg[st]
    rest_urls = list(cfg.get("parcelUrls") or [])
    if not rest_urls:
        rest_urls = list(reg["de"]["parcelUrls"])
        bench_layer_state = "de"
        out_fields = derive_projected_parcel_out_fields(reg["de"])
    else:
        bench_layer_state = st
        out_fields = derive_projected_parcel_out_fields(cfg)

    layer_url = rest_urls[0]

    # 1. LEGACY baseline: serial urllib (no keep-alive) + outFields="*" on `sample_features`
    legacy_count, legacy_sec = await asyncio.to_thread(
        _legacy_serial_arcgis_fetch, layer_url, max_features=sample_features, page_size=1000
    )
    legacy_fps = legacy_count / legacy_sec

    # 2. NEW engine: pooled aiohttp + streaming async parallel OID slices + projected outFields
    with tempfile.TemporaryDirectory(prefix=f"outland_core_bench_{st}_") as td:
        out_jl = Path(td) / "new_parcels.geojsonl"
        new_stats = await harvest_arcgis_layer_async(
            layer_url,
            out_jl,
            out_fields=out_fields,
            concurrency=concurrency,
            max_features=sample_features,
            min_free_gb=min_free_gb,
        )

    speedup = new_stats.features_per_sec / max(0.001, legacy_fps)
    return {
        "benchmarkKind": "core_arcgis_parcel_harvest",
        "timestampUtc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "requestedState": st,
        "benchmarkedLayerState": bench_layer_state,
        "layerUrl": layer_url,
        "sampleTargetFeatures": sample_features,
        "speedup_x": round(speedup, 2),
        "speedupMultiplier": round(speedup, 2),
        "old_rate": f"{legacy_fps:.1f} feat/s",
        "new_rate": f"{new_stats.features_per_sec:.1f} feat/s",
        "legacyBaseline": {
            "method": "serial_urllib_no_keepalive_outFields_star",
            "featuresFetched": legacy_count,
            "elapsedSec": round(legacy_sec, 3),
            "featuresPerSec": round(legacy_fps, 1),
        },
        "newEngine": {
            "method": f"async_aiohttp_parallel_oid_{concurrency}x_projected_fields",
            "outFields": out_fields,
            "featuresFetched": new_stats.feature_count,
            "elapsedSec": round(new_stats.elapsed_sec, 3),
            "featuresPerSec": round(new_stats.features_per_sec, 1),
            "totalSlices": new_stats.total_slices,
            "failedSlices": new_stats.failed_slices,
        },
        "projected1MParcelsLegacyMin": round((1_000_000 / max(1.0, legacy_fps)) / 60.0, 2),
        "projected1MParcelsNewMin": round((1_000_000 / max(1.0, new_stats.features_per_sec)) / 60.0, 2),
    }


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="python -m pipeline.core.cli",
        description="Outland Maps 35-State Core & Vector Acquisition Engine",
    )
    sub = ap.add_subparsers(dest="command", required=True)

    # 1. fetch-national
    p_nat = sub.add_parser("fetch-national", help="Download & normalize Wave 0 national bulk bundle")
    p_nat.add_argument("--catalog", default=str(PROJECT_ROOT / "catalog" / "national_sources.json"))
    p_nat.add_argument("--work-dir", required=True)
    p_nat.add_argument("--out-dir", required=True)
    p_nat.add_argument("--only", default="all", help="Comma-separated subset (tiger,gnis,openfreemap,padus,usfws,wilderness,usfs,nifc,blm) or all")
    p_nat.add_argument("--include-combined-padus", action="store_true")
    p_nat.add_argument("--upload-r2", action="store_true")
    p_nat.add_argument("--no-cleanup", action="store_true")
    p_nat.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)
    p_nat.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True, help="Skip already-built national outputs (use --no-resume to force rebuild)")
    p_nat.add_argument("--dry-run", action="store_true")
    p_nat.add_argument("--json-out", default=None)

    # 2. build-state
    p_st = sub.add_parser("build-state", help="Build Core & Vector pack for a single 35-state target")
    p_st.add_argument("--state", required=True)
    p_st.add_argument("--registry", default=str(PROJECT_ROOT / "catalog" / "registry_35states.json"))
    p_st.add_argument("--national-catalog", default=str(PROJECT_ROOT / "catalog" / "national_sources.json"))
    p_st.add_argument("--national-dir", required=True, help="Local national bundle dir or r2://outland-35state-staging/national")
    p_st.add_argument("--work-dir", required=True)
    p_st.add_argument("--out-dir", required=True)
    p_st.add_argument("--layers", default="all", help="all or comma-separated subset of: regions,basemap,parcels,public_hunt,search_db")
    p_st.add_argument("--bbox", default=None, help="Optional micro-clip bbox w,s,e,n for smoke testing")
    p_st.add_argument("--max-parcel-features", type=int, default=None)
    p_st.add_argument("--concurrency", type=int, default=16)
    p_st.add_argument("--upload-r2", action="store_true")
    p_st.add_argument("--cleanup", action="store_true", default=False)
    p_st.add_argument("--no-pmtiles", action="store_true")
    p_st.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)
    p_st.add_argument("--resume", action=argparse.BooleanOptionalAction, default=True, help="Skip already-built state outputs (use --no-resume to force rebuild)")
    p_st.add_argument("--dry-run", action="store_true")
    p_st.add_argument("--json-out", default=None)

    # 3. benchmark
    p_bm = sub.add_parser("benchmark", help="Run timed head-to-head Core speedup benchmark")
    p_bm.add_argument("--state", required=True)
    p_bm.add_argument("--registry", default=str(PROJECT_ROOT / "catalog" / "registry_35states.json"))
    p_bm.add_argument("--sample-features", type=int, default=12000)
    p_bm.add_argument("--concurrency", type=int, default=16)
    p_bm.add_argument("--min-free-gb", type=float, default=DEFAULT_MIN_FREE_GB)
    p_bm.add_argument("--out", required=True)

    # 4. probe
    sub.add_parser("probe", help="Report local geospatial package & CLI capabilities")

    return ap


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)

    try:
        if args.command == "probe":
            print(json.dumps(probe_capabilities(), indent=2))
            return 0

        if args.command == "fetch-national":
            only_set = None if args.only.strip().lower() == "all" else {
                x.strip().lower() for x in args.only.split(",") if x.strip()
            }
            res = asyncio.run(
                fetch_national_async(
                    Path(args.catalog),
                    Path(args.work_dir),
                    Path(args.out_dir),
                    only=only_set,
                    upload_r2=args.upload_r2,
                    cleanup_raw=not args.no_cleanup,
                    min_free_gb=args.min_free_gb,
                    resume=args.resume,
                    dry_run=args.dry_run,
                    include_combined_padus=args.include_combined_padus,
                )
            )
            if args.json_out:
                Path(args.json_out).parent.mkdir(parents=True, exist_ok=True)
                Path(args.json_out).write_text(json.dumps(res, indent=2), encoding="utf-8")
            print(json.dumps(res, indent=2))
            return 0

        if args.command == "build-state":
            layers_set = (
                set(ALL_CORE_LAYERS)
                if args.layers.strip().lower() == "all"
                else {x.strip().lower() for x in args.layers.split(",") if x.strip()}
            )
            cfg = CoreConfig(
                work_dir=Path(args.work_dir),
                out_dir=Path(args.out_dir),
                national_cache_dir=Path(args.work_dir) / "national_cache",
                min_free_gb=args.min_free_gb,
                max_concurrency=args.concurrency,
                cleanup_temp=args.cleanup,
                build_pmtiles=not args.no_pmtiles,
                upload_r2=args.upload_r2,
                resume=args.resume,
                dry_run=args.dry_run,
                max_parcel_features=args.max_parcel_features,
                clip_bbox=_parse_bbox(args.bbox),
            )
            res = asyncio.run(
                build_state_core_async(
                    args.state,
                    Path(args.registry),
                    Path(args.national_catalog),
                    args.national_dir,
                    cfg,
                    layers=layers_set,
                )
            )
            if args.json_out:
                Path(args.json_out).parent.mkdir(parents=True, exist_ok=True)
                Path(args.json_out).write_text(json.dumps(res, indent=2), encoding="utf-8")
            print(json.dumps(res, indent=2))
            return 0 if res.get("dryRun") or res.get("qaPassed") else 2

        if args.command == "benchmark":
            res = asyncio.run(
                run_core_benchmark_async(
                    args.state,
                    Path(args.registry),
                    sample_features=args.sample_features,
                    concurrency=args.concurrency,
                    min_free_gb=args.min_free_gb,
                )
            )
            out_p = Path(args.out)
            out_p.parent.mkdir(parents=True, exist_ok=True)
            out_p.write_text(json.dumps(res, indent=2), encoding="utf-8")
            print(json.dumps(res, indent=2))
            return 0

        return 1
    except Exception as exc:
        print(f"[ERROR] {redact_secrets(str(exc))}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
