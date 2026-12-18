#!/usr/bin/env python3
"""Refresh runs/state_progress.json directly from live R2 `outland-35state-staging` objects.

Guarantees `runs/state_progress.json` reflects exact real R2 bytes, object counts,
artifact keys, C: free space, and live progress metrics (never stale or fabricated).
"""
from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import progress_ledger as ledger
from pipeline.orchestrator import r2_sync

BUCKET = "outland-35state-staging"
STAGING_LIST_PREFIXES: tuple[str, ...] = ("national/", "states/", "checkpoints/", "benchmarks/")


REGISTRY_PATH = ROOT / "catalog" / "registry_35states.json"
LIDAR_CATALOG_PATH = ROOT / "catalog" / "sat_lidar_sources.json"


def is_lidar_state_complete(
    st: str,
    ready_names: set[str],
    *,
    registry_path: Path = REGISTRY_PATH,
    lidar_catalog_path: Path = LIDAR_CATALOG_PATH,
) -> bool:
    """Return True only when base terrain AND every planned HD LiDAR block (or its in-bounds z8 split) exist in ready/."""
    if f"{st}_terrain_z0_12.pmtiles" not in ready_names:
        return False
    from pipeline.lidar.engine import plan_state_lidar
    from pipeline.lidar.geo import bboxes_intersect, parse_block_key, tile_bbox_ll, z7_to_z8_children

    plan = plan_state_lidar(st, registry_path=registry_path, lidar_catalog_path=lidar_catalog_path)
    blocks = plan.get("blocks") or []
    if not blocks:
        return False
    state_bboxes = [tuple(float(v) for v in b) for b in (plan.get("bboxes") or [])]
    for blk in blocks:
        fname = str(blk.get("filename") or "")
        if fname and fname in ready_names:
            continue
        bkey = str(blk.get("blockKey") or "")
        if not bkey:
            return False
        bz, bx, by = parse_block_key(bkey)
        if bz != 7:
            return False
        in_bounds_z8 = [
            f"{st}_terrain_hd_8-{sx}-{sy}.pmtiles"
            for _, sx, sy in z7_to_z8_children(bx, by)
            if not state_bboxes or any(bboxes_intersect(tile_bbox_ll(8, sx, sy), sb) for sb in state_bboxes)
        ]
        if not in_bounds_z8 or not all(cfn in ready_names for cfn in in_bounds_z8):
            return False
    return True


def is_sat_state_complete(
    st: str,
    ready_names: set[str],
    *,
    registry_path: Path = REGISTRY_PATH,
) -> bool:
    """Return True only when sat_base AND every planned non-skipped HD/z17 shard exist in ready/."""
    if f"{st}_sat_base_z0_13.pmtiles" not in ready_names:
        return False
    from pipeline.sat.cog_engine import plan_state_sat

    layers = "hd" if st == "ak" else "hd,z17"
    plan = plan_state_sat(
        st,
        registry_path=registry_path,
        layers=layers,
        auto_load_regions_r2=False,
    )
    expected: set[str] = set()
    for s in (plan.get("shards") or []):
        if s.get("skipped_policy"):
            continue
        primary = str(s.get("filename") or "").strip()
        if primary:
            expected.add(primary)
        secondary = str(s.get("secondaryFilename") or "").strip()
        if secondary:
            expected.add(secondary)
    if not expected:
        return False
    return expected.issubset(ready_names)


def sync_from_r2(active_jobs: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    cur = ledger.load_ledger()
    cur["staging_target"] = f"r2://{BUCKET}/"

    objs: list[dict[str, Any]] = []
    for prefix in STAGING_LIST_PREFIXES:
        objs.extend(r2_sync.list_objects(prefix))
    now = datetime.now(timezone.utc).isoformat()

    # Reset dynamic buckets from ground-truth R2 listing while preserving notes/running states
    nat_map: dict[str, dict[str, Any]] = {}
    bench_objs: list[dict[str, Any]] = []
    state_buckets: dict[str, dict[str, dict[str, Any]]] = {
        st: {
            "core": {"bytes": 0, "objects": 0, "artifacts": []},
            "lidar": {"bytes": 0, "objects": 0, "artifacts": []},
            "sat": {"bytes": 0, "objects": 0, "artifacts": []},
        }
        for st in ledger.TARGET_35_STATES
    }
    checkpoint_counts: dict[str, int] = {}

    for o in objs:
        key = o["key"]
        size = int(o.get("size_bytes", o.get("size", 0)))
        parts = key.split("/")
        if not parts:
            continue

        top = parts[0]
        if top == "national":
            sub = parts[1] if len(parts) > 2 else "manifest"
            slot = nat_map.setdefault(sub, {"status": "completed", "bytes": 0, "objects": 0, "artifacts": [], "updated_at": now})
            slot["bytes"] += size
            slot["objects"] += 1
            slot["artifacts"].append(key)
        elif top == "benchmarks":
            bench_objs.append({"key": key, "size": size})
        elif top == "checkpoints":
            scope = parts[1] if len(parts) > 1 else "other"
            checkpoint_counts[scope] = checkpoint_counts.get(scope, 0) + 1
        elif top == "states" and len(parts) >= 3:
            st = parts[1].lower()
            if st not in state_buckets:
                continue
            fname = parts[-1]
            # Classify artifact into core, lidar, or sat
            if "_terrain_" in fname or "_lidar_" in fname:
                track = "lidar"
            elif "_sat_" in fname:
                track = "sat"
            else:
                track = "core"
            sb = state_buckets[st][track]
            sb["bytes"] += size
            sb["objects"] += 1
            sb["artifacts"].append(key)

    # Merge national
    if nat_map:
        for k, v in nat_map.items():
            cur.setdefault("national", {})[k] = v

    cur["benchmarks"] = {
        "objects": len(bench_objs),
        "bytes": sum(x["size"] for x in bench_objs),
        "artifacts": [x["key"] for x in bench_objs],
    }
    cur["checkpoints_in_r2"] = checkpoint_counts

    # Update states
    for st, tracks in state_buckets.items():
        st_slot = cur["states"][st]
        for tr in ("core", "lidar", "sat"):
            b = tracks[tr]["bytes"]
            n = tracks[tr]["objects"]
            arts = sorted(tracks[tr]["artifacts"])
            slot = st_slot[tr]
            slot["bytes"] = b
            slot["objects"] = n
            slot["artifacts"] = arts
            if n > 0:
                slot["updated_at"] = now
                ready_set = {a.rsplit("/", 1)[-1] for a in arts if "/ready/" in a}
                if tr == "core":
                    has_all_core = (
                        f"{st}_basemap.pmtiles" in ready_set
                        and f"{st}_public_hunt.pmtiles" in ready_set
                        and f"{st}_search.db" in ready_set
                    )
                    slot["status"] = "completed" if has_all_core else "in_progress"
                elif tr == "lidar":
                    slot["status"] = "completed" if is_lidar_state_complete(st, ready_set) else "in_progress"
                elif tr == "sat":
                    slot["status"] = "completed" if is_sat_state_complete(st, ready_set) else "in_progress"

    if active_jobs is not None:
        cur["active_jobs"] = active_jobs

    ledger.recompute_totals(cur)
    # Include benchmark & checkpoint bytes in grand total summary field for full transparency
    cur["totals"]["r2_total_objects_all_prefixes"] = len(objs)
    cur["totals"]["r2_total_bytes_all_prefixes"] = sum(int(o.get("size_bytes", o.get("size", 0))) for o in objs)
    cur["totals"]["r2_total_mib_all_prefixes"] = round(sum(int(o.get("size_bytes", o.get("size", 0))) for o in objs) / (1024 * 1024), 2)

    ledger._atomic_write_json(ledger.LEDGER_PATH, cur)
    return cur


if __name__ == "__main__":
    data = sync_from_r2()
    print(json.dumps({
        "updated_at": data["updated_at"],
        "disk_c_free_gb": data["disk_guard"]["current_free_gb"],
        "totals": data["totals"],
    }, indent=2))
