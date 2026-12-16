#!/usr/bin/env python3
"""Full-Throttle 40-Runner Highest-%-First Part-Level Priority Feeder for Outland 35-State Pipeline.

Guarantees BOTH:
  1. Strict priority order: >=95% states (WA, NC, LA, ME, MO, KY, TN) -> 90-95% (HI, ND) ->
     70-89% (IL, MI) -> ~50% mega-states (TX, CA, AK) get first dibs on every runner slot.
  2. 40/40 FULL SATURATION AT ALL TIMES:
     - Tracks exact in-flight (state, region, part_index) jobs rather than blocking an entire state
       when only 1 slow job remains from an earlier run.
     - Immediately retries any failed/missing parts on the new HTTP-502-resilient code without
       cancelling any in-progress jobs.
     - As soon as all missing parts of higher-priority states are in-flight, immediately fills
       ALL remaining runner slots across BOTH 20-runner GitHub accounts (OutlandMaps-Staging +
       Owlshour) with the next states (TX -> CA -> AK), splitting large states across both pools
       so both accounts stay pegged at 20/20 + 20/20 = 40/40 continuously.
"""
from __future__ import annotations

import json
import re
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
from pipeline.orchestrator import r2_sync
from pipeline.sat import plan_state_sat
from pipeline.sat.sources import MPC_NAIP_SAS_URL, _parse_sas_expiry_epoch
from pipeline.lidar.engine import plan_state_lidar

BUCKET = "outland-35state-staging"
# Target 21 per 20-runner account (20 active + 1 pre-queued buffer so runners never sit idle between jobs)
REPOS = [
    ("OutlandMaps-Staging/outland-35state-pipeline", 21),
    ("Owlshour/outland-35state-pipeline", 21),
]

PRIORITY_ORDER = [
    # Tier 1: >=95% + active near-done states
    "wa", "nc", "la", "me", "mo", "ky", "tn",
    # Tier 2: 90-95%
    "hi", "nd",
    # Tier 3: 70-89%
    "il", "mi",
    # Tier 4: ~50% mega-states (immediately fills any spare runners once Tiers 1-3 are all in-flight)
    "tx", "ca", "ak",
]
MEGA_STATES = {"tx", "ca", "ak"}

REG_PATH = ROOT / "catalog" / "registry_35states.json"
CAT_PATH = ROOT / "catalog" / "sat_lidar_sources.json"
TMP_GEO = Path(tempfile.gettempdir()) / "outland_tail_geo"

_GH_TOKEN: str | None = None
_PLAN_CACHE: dict[str, tuple[list[tuple[str, int, str]], list[str]]] = {}
_PLAN_CACHE_FILE = TMP_GEO / "plan_cache_v1.json"
_LAST_SAS_WARM: float = 0.0
# Track recently dispatched parts while GitHub's ~45s `plan` job boots so we never double-dispatch:
# (state, region, part_index) -> (dispatch_ts, repo)
_RECENT_PARTS: dict[tuple[str, str, int], tuple[float, str]] = {}
_RECENT_LIDAR: dict[str, float] = {}
_LIDAR_RETRIES: dict[str, int] = {}

PART_JOB_RE = re.compile(r"stage-sat-part\s*\(\s*([^,\s]+)\s*,\s*(\d+)\s*,")


def keep_mpc_naip_sas_warm(s3, now: float) -> None:
    """Refresh 45-min public anonymous NAIP SAS token in R2 every 15 min from clean residential IP."""
    global _LAST_SAS_WARM
    if now - _LAST_SAS_WARM < 900.0:
        return
    try:
        resp = requests.get(MPC_NAIP_SAS_URL, headers={"User-Agent": "OutlandMaps-35StateSatPipeline/1.0"}, timeout=15)
        if resp.status_code == 200:
            tok = str(resp.json()["token"]).lstrip("?")
            exp = _parse_sas_expiry_epoch(tok)
            body = json.dumps({"token": tok, "expires_at": exp, "updated_at": now}).encode("utf-8")
            s3.put_object(Bucket=BUCKET, Key="tmp/mpc_sas_cache/naip.json", Body=body, ContentType="application/json")
            _LAST_SAS_WARM = now
            rem_min = max(0.0, (exp - now) / 60.0)
            log(f"SAS-CACHE refreshed 45m NAIP token in R2 ({rem_min:.1f}m TTL) — 40 runners protected from HTTP 502!")
    except Exception as exc:
        log(f"WARN SAS-CACHE refresh failed: {exc}")


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"[{ts}] {msg}", flush=True)


def gh_token() -> str:
    global _GH_TOKEN
    if not _GH_TOKEN:
        _GH_TOKEN = subprocess.check_output(["gh", "auth", "token"], text=True).strip()
    return _GH_TOKEN


def gh_get(url: str) -> dict:
    r = requests.get(
        url,
        headers={
            "Authorization": f"Bearer {gh_token()}",
            "Accept": "application/vnd.github+json",
        },
        timeout=25,
    )
    r.raise_for_status()
    return r.json()


def gh_dispatch(repo: str, workflow: str, inputs: dict[str, str]) -> None:
    r = requests.post(
        f"https://api.github.com/repos/{repo}/actions/workflows/{workflow}/dispatches",
        headers={
            "Authorization": f"Bearer {gh_token()}",
            "Accept": "application/vnd.github+json",
        },
        json={"ref": "main", "inputs": inputs},
        timeout=25,
    )
    if r.status_code not in (200, 201, 204):
        raise RuntimeError(f"dispatch {workflow} on {repo} HTTP {r.status_code}: {r.text[:200]}")


def get_state_plan(s3, st: str) -> tuple[list[tuple[str, int, str]], list[str]]:
    TMP_GEO.mkdir(parents=True, exist_ok=True)
    if not _PLAN_CACHE and _PLAN_CACHE_FILE.exists():
        try:
            raw = json.loads(_PLAN_CACHE_FILE.read_text(encoding="utf-8"))
            for k, v in raw.items():
                _PLAN_CACHE[k] = ([(r, int(p), ly) for r, p, ly in v["sat"]], list(v["lid"]))
        except Exception:
            pass
    if st in _PLAN_CACHE:
        return _PLAN_CACHE[st]

    geo_path = TMP_GEO / f"{st}_regions_buffered.geojson"
    if not geo_path.exists():
        try:
            data = s3.get_object(Bucket=BUCKET, Key=f"states/{st}/regions/{st}_regions_buffered.geojson")["Body"].read()
            geo_path.write_bytes(data)
        except Exception:
            geo_path = None

    layers = "hd" if st == "ak" else "hd,z17"
    splan = plan_state_sat(
        state_code=st,
        registry_path=REG_PATH,
        sat_catalog_path=CAT_PATH,
        layers=layers,
        max_tiles_per_part=160000,
        regions_geojson=geo_path if (geo_path and geo_path.exists()) else None,
    )
    sat_parts: list[tuple[str, int, str]] = []
    for sh in (splan.get("parts") or splan.get("shards") or []):
        if sh.get("skipped_policy"):
            continue
        rid = str(sh.get("region") or sh.get("regionId") or "r1")
        pi = int(sh.get("part_index", sh.get("partIndex", 0)))
        ly = str(sh.get("layers") or layers)
        sat_parts.append((rid, pi, ly))

    lplan = plan_state_lidar(
        state_code=st,
        registry_path=REG_PATH,
        lidar_catalog_path=CAT_PATH,
        source="mapterhorn",
    )
    lblocks = [
        str(b.get("output_filename") or b.get("filename") or b.get("name") or b.get("artifact"))
        for b in (lplan.get("blocks") or lplan.get("hdBlocks") or [])
        if (b.get("output_filename") or b.get("filename") or b.get("name") or b.get("artifact"))
    ]
    _PLAN_CACHE[st] = (sat_parts, lblocks)
    try:
        dump = {k: {"sat": v[0], "lid": v[1]} for k, v in _PLAN_CACHE.items()}
        _PLAN_CACHE_FILE.write_text(json.dumps(dump), encoding="utf-8")
    except Exception:
        pass
    return _PLAN_CACHE[st]


def scan_state_missing(s3, st: str) -> tuple[list[tuple[str, int, str]], list[str], int]:
    sat_parts, lblocks = get_state_plan(s3, st)
    ready: set[str] = set()
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=f"states/{st}/ready/"):
        for o in page.get("Contents", []):
            if int(o.get("Size", 0)) >= 1024:
                ready.add(o["Key"].split("/")[-1])

    missing_parts: list[tuple[str, int, str]] = []
    for rid, pi, ly in sat_parts:
        hd_ok = (
            f"{st}_sat_{rid}_z14_16-part{pi:04d}.pmtiles" in ready
            or f"{st}_sat_{rid}_z14_15-part{pi:04d}.pmtiles" in ready
            or f"{st}_sat_{rid}_z14_16.pmtiles" in ready
            or f"{st}_sat_{rid}_z14_15.pmtiles" in ready
        )
        need_z17 = ("z17" in ly) and (st != "ak")
        z17_ok = (not need_z17) or (
            f"{st}_sat_{rid}_z17-part{pi:04d}.pmtiles" in ready
            or f"{st}_sat_{rid}_z17.pmtiles" in ready
        )
        if not (hd_ok and z17_ok):
            missing_parts.append((rid, pi, ly))

    miss_lidar = [f for f in lblocks if f not in ready]
    return missing_parts, miss_lidar, len(sat_parts)


def get_pool_state(now: float) -> tuple[dict[str, int], dict[str, int], set[tuple[str, str, int]], set[str]]:
    """Return (pool_active_running, pool_total_committed, active_sat_parts, active_lidar_states)."""
    pool_running: dict[str, int] = {}
    pool_committed: dict[str, int] = {}
    repo_has_queued_plan: dict[str, bool] = {}
    active_parts: set[tuple[str, str, int]] = set()
    active_lidar: set[str] = set()

    for repo, _ in REPOS:
        data = gh_get(f"https://api.github.com/repos/{repo}/actions/runs?per_page=40&exclude_pull_requests=true")
        runs = [r for r in data.get("workflow_runs", []) if r.get("status") != "completed"]
        running_cnt = 0
        committed_cnt = 0
        has_q_plan = False

        for r in runs:
            rid = int(r["id"])
            title = str(r.get("display_title") or "")
            wf = str(r.get("name") or "")
            jdata = gh_get(f"https://api.github.com/repos/{repo}/actions/runs/{rid}/jobs?per_page=100")
            jobs = jdata.get("jobs", [])

            st_code = ""
            if "Sat (" in title:
                cand = title.split("Sat (", 1)[1].split(",", 1)[0].strip().lower()
                if len(cand) == 2:
                    st_code = cand

            inp = 0
            que = 0
            if not jobs:
                has_q_plan = True
            for j in jobs:
                jst = j.get("status")
                if jst == "in_progress":
                    inp += 1
                elif jst in ("queued", "waiting", "pending"):
                    que += 1
                if jst != "completed":
                    jn = str(j.get("name") or "")
                    if jn == "plan":
                        has_q_plan = True
                    if st_code:
                        m = PART_JOB_RE.search(jn)
                        if m:
                            active_parts.add((st_code, m.group(1).strip(), int(m.group(2))))
                    if "LiDAR" in wf or "LiDAR" in title:
                        if "(" in jn:
                            cand = jn.split("(", 1)[1].split(",", 1)[0].strip().lower()
                            if len(cand) == 2:
                                active_lidar.add(cand)

            if ("LiDAR" in wf or "LiDAR" in title) and not jobs:
                active_lidar.add("__pending__")

            running_cnt += inp
            committed_cnt += (inp + que)

        repo_has_queued_plan[repo] = has_q_plan
        pool_running[repo] = running_cnt
        pool_committed[repo] = committed_cnt

    # Expire _RECENT_PARTS only once observed in active_parts, or after 20m if a plan is queued (4m otherwise)
    for part_key, (ts, r_repo) in list(_RECENT_PARTS.items()):
        if part_key in active_parts:
            del _RECENT_PARTS[part_key]
            continue
        ttl = 1200 if repo_has_queued_plan.get(r_repo, False) else 240
        if now - ts > ttl:
            del _RECENT_PARTS[part_key]
            continue
        if r_repo in pool_committed:
            pool_committed[r_repo] += 1

    return pool_running, pool_committed, active_parts, active_lidar


def run_once(s3) -> bool:
    now = time.time()
    keep_mpc_naip_sas_warm(s3, now)
    pool_running, pool_committed, active_parts, active_lidar = get_pool_state(now)

    # Effective in-flight set = live GitHub jobs + <4min recently dispatched parts
    in_flight_parts = set(active_parts) | set(_RECENT_PARTS.keys())

    status_bits: list[str] = []
    todo_lidar: list[str] = []
    todo_sat: list[tuple[str, list[tuple[str, int, str]]]] = []

    for st in PRIORITY_ORDER:
        missing_parts, miss_lid, tot_sat = scan_state_missing(s3, st)
        lid_actionable = bool(miss_lid) and _LIDAR_RETRIES.get(st, 0) < 1
        if not missing_parts and not lid_actionable:
            continue

        in_flight_n = sum(1 for r, p, _ in missing_parts if (st, r, p) in in_flight_parts)
        undispatched = [(r, p, ly) for (r, p, ly) in missing_parts if (st, r, p) not in in_flight_parts]
        status_bits.append(f"{st.upper()}(rem:{len(missing_parts)}/{tot_sat},run:{in_flight_n},lid:{len(miss_lid)})")

        if lid_actionable and st not in active_lidar and "__pending__" not in active_lidar:
            if now - _RECENT_LIDAR.get(st, 0) > 600:
                todo_lidar.append(st)
        if undispatched:
            todo_sat.append((st, undispatched))

    tot_run = sum(pool_running.values())
    tot_com = sum(pool_committed.values())
    pools_str = " | ".join(
        f"{r.split('/')[0]}={pool_running[r]}run/{pool_committed[r]}com" for r, _ in REPOS
    )
    log(f"POLL [{tot_run}/40 running, {tot_com}/42 committed]: {pools_str} | {' '.join(status_bits) or 'ALL 100% DONE!'}")

    if not status_bits:
        return True

    def pick_best_pool() -> tuple[str, int] | None:
        best_repo = None
        best_spare = 0
        for repo, cap in REPOS:
            spare = cap - pool_committed[repo]
            if spare > best_spare:
                best_repo = repo
                best_spare = spare
        return (best_repo, best_spare) if best_repo else None

    # 1. Dispatch Tier 1-3 LiDAR stragglers first if any
    tier13_lid = [st for st in todo_lidar if st not in MEGA_STATES]
    if tier13_lid:
        pick = pick_best_pool()
        if pick and pick[1] >= 2:
            repo, _ = pick
            batch_list = tier13_lid[:8]
            batch = ",".join(batch_list)
            gh_dispatch(repo, "stage-lidar.yml", {"states": batch, "include_base": "false", "resume": "true"})
            for st in batch_list:
                _RECENT_LIDAR[st] = now
                _LIDAR_RETRIES[st] = _LIDAR_RETRIES.get(st, 0) + 1
            pool_committed[repo] += min(8, len(batch_list))
            log(f"DISPATCHED [{repo.split('/')[0]}] stage-lidar.yml states={batch}")

    # 2. Fill ALL 40/40 runner slots strictly in PRIORITY_ORDER (WA..MI first, then IMMEDIATELY spill into TX..CA..AK!)
    for st, undispatched in todo_sat:
        layers = "hd" if st == "ak" else "hd,z17"
        idx = 0
        while idx < len(undispatched):
            pick = pick_best_pool()
            if not pick:
                break
            repo, spare = pick
            # Cap chunk to min(spare, 12) for smooth load balancing across both 20-runner accounts
            chunk_n = min(len(undispatched) - idx, spare, 12)
            if chunk_n <= 0:
                break
            chunk = undispatched[idx : idx + chunk_n]
            idx += chunk_n
            parts_arg = ",".join(f"{r}:{p}" for r, p, _ in chunk)
            gh_dispatch(
                repo,
                "stage-sat.yml",
                {
                    "state": st,
                    "layers": layers,
                    "regions": "all",
                    "parts": parts_arg,
                    "resume": "true",
                },
            )
            for r, p, _ in chunk:
                _RECENT_PARTS[(st, r, p)] = (now, repo)
            pool_committed[repo] += len(chunk)
            log(f"DISPATCHED [{repo.split('/')[0]}] stage-sat.yml state={st} parts={parts_arg} ({len(chunk)} runners)")

    # 3. If spare slots STILL remain (e.g., all sat parts are in-flight), dispatch Tier 4 mega-state LiDAR (TX/CA/AK)
    mega_lid = [st for st in todo_lidar if st in MEGA_STATES]
    if mega_lid:
        pick = pick_best_pool()
        if pick and pick[1] >= 4:
            repo, _ = pick
            batch_list = [st for st in ("tx", "ca") if st in mega_lid] or ["ak"]
            batch = ",".join(batch_list)
            gh_dispatch(repo, "stage-lidar.yml", {"states": batch, "include_base": "false", "resume": "true"})
            for st in batch_list:
                _RECENT_LIDAR[st] = now
                _LIDAR_RETRIES[st] = _LIDAR_RETRIES.get(st, 0) + 1
            pool_committed[repo] += 8
            log(f"DISPATCHED [{repo.split('/')[0]}] stage-lidar.yml states={batch} (Tier 4)")

    return False


def main() -> None:
    s3 = r2_sync.get_r2_client()
    log("Starting FULL-THROTTLE 40-runner part-level priority feeder (OutlandMaps-Staging 20 + Owlshour 20)...")
    while True:
        try:
            done = run_once(s3)
            if done:
                log("ALL PRIORITY STATES 100.0% COMPLETE IN R2! Exiting cleanly.")
                break
        except Exception as exc:
            log(f"WARN poll error: {exc}")
        time.sleep(45)


if __name__ == "__main__":
    main()
