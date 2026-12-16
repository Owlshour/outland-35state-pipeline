"""Unified CLI entrypoint for Outland Maps 35-State HD Satellite Engine (`pipeline/sat/cli.py`).

Implements exact locked CLI contract in `docs/ARCHITECTURE.md` §5.2:
  - `python -m pipeline.sat.cli plan ...`
  - `python -m pipeline.sat.cli build-part ...`
  - `python -m pipeline.sat.cli benchmark ...`
  - `python -m pipeline.sat.cli verify <pmtiles_path>`
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from pipeline.sat.benchmark_sat import run_sat_benchmark
from pipeline.sat.cog_engine import (
    DEFAULT_MAX_TILES_PER_PART,
    build_sat_part,
    plan_state_sat,
)
from pipeline.sat.guards import MIN_FREE_DISK_GIB, redact_secrets
from pipeline.sat.pmtiles_stream import verify_sat_pmtiles


def _parse_bbox(raw: str) -> list[float]:
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if len(parts) != 4:
        raise argparse.ArgumentTypeError(f"Expected 4 comma-separated floats w,s,e,n; got {raw!r}")
    return [float(x) for x in parts]


def _emit_json(obj: dict, json_out: str | None = None) -> None:
    text = json.dumps(obj, indent=2) + "\n"
    if json_out:
        p = Path(json_out)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text, encoding="utf-8")
    print(text, end="", flush=True)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="python -m pipeline.sat.cli",
        description="Outland Maps 35-State High-Speed Direct-COG Satellite Acquisition Engine",
    )
    sub = ap.add_subparsers(dest="command", required=True)

    # --- subcommand: plan ---
    p_plan = sub.add_parser("plan", help="Plan polygon-clipped, part-sharded satellite builds for a state.")
    p_plan.add_argument("--state", required=True, help="2-letter target state code (35 expansion states only)")
    p_plan.add_argument("--registry", default="catalog/registry_35states.json", help="Path to merged 35-state registry JSON")
    p_plan.add_argument("--sat-catalog", default="catalog/sat_lidar_sources.json", help="Path to sat_lidar_sources.json")
    p_plan.add_argument("--regions-geojson", default=None, help="Optional 2-mile buffered state regions GeoJSON")
    p_plan.add_argument("--layers", default="hd,z17", help="Comma-separated subset of: sat_base,hd,z17")
    p_plan.add_argument("--max-tiles-per-part", type=int, default=DEFAULT_MAX_TILES_PER_PART)
    p_plan.add_argument("--prefer-state-cog", action="store_true", help="Opt-in KY/VT free S3 leaf-off COGs")
    p_plan.add_argument("--out", default=None, help="Write shard plan JSON to file")
    p_plan.add_argument("--json-out", default=None, help="Alias for --out")

    # --- subcommand: build-part ---
    p_build = sub.add_parser("build-part", help="Stream COGs directly into verified Hilbert-clustered PMTiles v3.")
    p_build.add_argument("--state", required=True, help="2-letter target state code (35 expansion states only)")
    p_build.add_argument("--region", default="r1", help="Region ID (r1..rN or statewide for sat_base)")
    p_build.add_argument("--layers", default="z17", help="Comma-separated subset of: sat_base,hd,z17")
    p_build.add_argument("--part-index", type=int, default=0, help="0-based shard part index")
    p_build.add_argument("--bbox", type=_parse_bbox, default=None, help="Optional explicit w,s,e,n bbox override")
    p_build.add_argument("--registry", default="catalog/registry_35states.json", help="Path to merged 35-state registry JSON")
    p_build.add_argument("--regions-geojson", default=None, help="Optional 2-mile buffered regions GeoJSON")
    p_build.add_argument("--sat-catalog", default="catalog/sat_lidar_sources.json", help="Path to sat_lidar_sources.json")
    p_build.add_argument("--out-dir", required=True, help="Output directory for PMTiles and checkpoint JSON")
    p_build.add_argument("--quality", type=int, default=74, help="WebP quality for z17 (default 74; z0-16 uses 75)")
    p_build.add_argument("--threads", type=int, default=8, help="Concurrent COG I/O + WebP workers (default 8)")
    p_build.add_argument("--max-tiles-per-part", type=int, default=DEFAULT_MAX_TILES_PER_PART)
    p_build.add_argument("--prefer-state-cog", action="store_true", help="Opt-in KY/VT leaf-off S3 COGs")
    p_build.add_argument("--upload-r2", action="store_true", help="Stream finished artifact to outland-35state-staging")
    p_build.add_argument("--cleanup", action="store_true", help="Delete local artifact after verified R2 upload")
    p_build.add_argument("--min-free-gb", type=float, default=MIN_FREE_DISK_GIB, help="Minimum free GiB safety floor")
    p_build.add_argument("--resume", action="store_true", help="Enable part-level and intra-part resumable journaling")
    p_build.add_argument("--dry-run", action="store_true", help="Plan and print shard summary without fetching imagery")
    p_build.add_argument("--max-supertiles", type=int, default=None, help="Optional cap on super-tiles (local smoke tests only; blocked from uploading to states/{st}/ready/)")
    p_build.add_argument("--smoke-to-tmp", action="store_true", help="Explicit opt-in to upload a --max-supertiles smoke archive to ephemeral tmp/smoke/{st}/")
    p_build.add_argument("--json-out", default=None, help="Write structured run result JSON")

    # --- subcommand: benchmark ---
    p_bench = sub.add_parser("benchmark", help="Run head-to-head micro-benchmark vs legacy USGSNAIPPlus & build_z17.py.")
    p_bench.add_argument("--bbox", type=_parse_bbox, required=True, help="Test bbox w,s,e,n (e.g. -97.80,30.20,-97.70,30.30)")
    p_bench.add_argument("--state", default="tx", help="Target state code for test bbox (default tx)")
    p_bench.add_argument("--zoom", type=int, default=17, help="Target zoom (default 17)")
    p_bench.add_argument("--threads", type=int, default=8, help="Workers for NEW engine (default 8)")
    p_bench.add_argument("--max-supertiles", type=int, default=8, help="Max z14 super-tiles per arm (default 8 = up to 512 z17 + 168 hd tiles)")
    p_bench.add_argument("--compare-legacy", action="store_true", help="Also run legacy v2 MBTiles & v1 ImageServer arms")
    p_bench.add_argument("--min-free-gb", type=float, default=MIN_FREE_DISK_GIB)
    p_bench.add_argument("--out", required=True, help="Path to write benchmark metrics JSON")

    # --- subcommand: verify ---
    p_ver = sub.add_parser("verify", help="Verify a satellite PMTiles v3 archive header and sampled WebP tiles.")
    p_ver.add_argument("path", help="Path to .pmtiles archive")
    p_ver.add_argument("--min-zoom", type=int, default=None)
    p_ver.add_argument("--max-zoom", type=int, default=None)
    p_ver.add_argument("--sample-limit", type=int, default=16)
    p_ver.add_argument("--json-out", default=None)

    return ap


def _normalize_argv(argv: list[str]) -> list[str]:
    """Attach negative-longitude values (`--bbox -97.8,30.2,...`) using `=` so argparse accepts them."""
    out: list[str] = []
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok == "--bbox" and (i + 1) < len(argv) and argv[i + 1].startswith("-"):
            out.append(f"--bbox={argv[i + 1]}")
            i += 2
            continue
        out.append(tok)
        i += 1
    return out


def main(argv: list[str] | None = None) -> int:
    ap = build_parser()
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    args = ap.parse_args(_normalize_argv(raw_argv))
    try:
        if args.command == "plan":
            out_file = args.out or args.json_out
            res = plan_state_sat(
                state_code=args.state,
                registry_path=args.registry,
                sat_catalog_path=args.sat_catalog,
                regions_geojson=args.regions_geojson,
                layers=args.layers,
                max_tiles_per_part=args.max_tiles_per_part,
                prefer_state_cog=args.prefer_state_cog,
                out_path=out_file,
            )
            _emit_json(res)
            return 0

        if args.command == "build-part":
            if args.max_supertiles is not None and args.upload_r2 and not args.smoke_to_tmp:
                raise ValueError(
                    "BLOCKED: --max-supertiles cannot be combined with --upload-r2 (truncated smoke builds "
                    "must never upload to states/{st}/ready/ or mark checkpoints completed). "
                    "Omit --upload-r2 for local smoke tests, or pass --smoke-to-tmp to stage under tmp/smoke/."
                )
            res = build_sat_part(
                state_code=args.state,
                region_id=args.region,
                layers=args.layers,
                part_index=args.part_index,
                bbox=args.bbox,
                registry_path=args.registry,
                regions_geojson=args.regions_geojson,
                sat_catalog_path=args.sat_catalog,
                out_dir=args.out_dir,
                quality=args.quality,
                threads=args.threads,
                max_tiles_per_part=args.max_tiles_per_part,
                prefer_state_cog=args.prefer_state_cog,
                upload_r2=args.upload_r2,
                cleanup=args.cleanup,
                min_free_gb=args.min_free_gb,
                resume=args.resume,
                dry_run=args.dry_run,
                max_supertiles=args.max_supertiles,
                smoke_to_tmp=args.smoke_to_tmp,
            )
            _emit_json(res, json_out=args.json_out)
            return 0

        if args.command == "benchmark":
            res = run_sat_benchmark(
                bbox=args.bbox,
                state_code=args.state,
                zoom=args.zoom,
                threads=args.threads,
                compare_legacy=args.compare_legacy,
                max_supertiles=args.max_supertiles,
                out_path=args.out,
                min_free_gb=args.min_free_gb,
            )
            _emit_json(res)
            return 0

        if args.command == "verify":
            res = verify_sat_pmtiles(
                args.path,
                expected_min_zoom=args.min_zoom,
                expected_max_zoom=args.max_zoom,
                sample_limit=args.sample_limit,
            )
            _emit_json(res, json_out=args.json_out)
            return 0 if res["ok"] else 2

        return 1
    except Exception as exc:
        print(f"[ERROR] {type(exc).__name__}: {redact_secrets(str(exc))}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
