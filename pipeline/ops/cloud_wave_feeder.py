#!/usr/bin/env python3
"""Slot-Aware, Ultra-Low-Quota Continuous Cloud Wave Feeder (Dedicated Org & Shared-Pool Safe).

Rate-Limit Engineering (< 80 GitHub REST calls/hr = < 1.6% of 5,000/hr budget):
- Checks GitHub's FREE `/rate_limit` endpoint (0 quota cost) before every poll cycle; if
  `core.remaining < 100`, makes ZERO GitHub API calls until `core.reset + 5s` while still
  refreshing R2 telemetry cleanly and preserving last-known-good runner snapshots.
- Uses direct HTTPS (`requests.Session`) with `ETag` / `If-None-Match` caching (`HTTP 304 Not
  Modified` costs 0 rate-limit points!) and `updated_at`-keyed per-run `/jobs` caching so unchanged
  runs and completed runs consume ZERO extra `/jobs` calls.
- Polls idle Owlshour prod repos (`MontanaFree`, `OutlandMaps-CrossPlatform`) only every 5th cycle
  (~7.5 min) with `ETag`, and stops polling legacy `Owlshour/outland-35state-pipeline` once its
  final drain job finishes.
- Default steady-state poll interval: `90s`.

Slot Isolation:
- Dedicated Org Mode (`OWNER != Owlshour`, e.g. `OutlandMaps-Staging/outland-35state-pipeline`):
  uses the org's separate 20-runner pool (`--target-runners 16` default, reserving 4 free org slots),
  reads static `strategy.max-parallel` directly from `.github/workflows/stage-*.yml`, and still
  monitors `Owlshour/outland-z17-builder` read-only (`queued=0` isolation proof).
"""
from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests

ROOT = Path(__file__).resolve().parents[2]
RUNS_DIR = ROOT / "runs"
FEEDER_LOG = RUNS_DIR / "cloud_wave_feeder.log"
PID_FILE = RUNS_DIR / "cloud_wave_feeder.pid"
STATUS_JSON = RUNS_DIR / "cloud_wave_feeder_status.json"

LEGACY_PERSONAL_OWNER = "owlshour"
LEGACY_DRAIN_REPO = "Owlshour/outland-35state-pipeline"
DEFAULT_PIPELINE_REPO = "OutlandMaps-Staging/outland-35state-pipeline"
OWLSHOUR_Z17_REPO = "Owlshour/outland-z17-builder"
OWLSHOUR_IDLE_REPOS = [
    "Owlshour/MontanaFree",
    "Owlshour/OutlandMaps-CrossPlatform",
]
OWLSHOUR_PROD_REPOS = [OWLSHOUR_Z17_REPO, *OWLSHOUR_IDLE_REPOS]
ACCOUNT_SLOT_CAP = 20
RATE_LIMIT_FLOOR = 100

WAVE_ORDER_35 = [
    "ri", "de", "vt", "nh", "ct", "hi", "me", "nd", "ne", "wv",
    "nj", "md", "ar", "ma", "ms", "wa", "mn", "pa", "nc", "ny",
    "ks", "ok", "mo", "la", "al", "sc", "ga", "ky", "tn", "il",
    "mi", "or", "ca", "tx", "ak",
]

if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from pipeline.ops import sync_ledger_from_r2 as r2_ledger
from pipeline.orchestrator import r2_sync

# --- Cached GitHub REST Client (ETag + updated_at diffing, zero secret logging) ---
_GH_TOKEN_CACHE: str | None = None
_GH_SESSION: requests.Session | None = None
_ETAG_CACHE: dict[str, tuple[str, Any]] = {}          # url -> (etag, parsed_json)
_JOBS_BY_RUN_CACHE: dict[tuple[str, int], tuple[str, dict[str, Any]]] = {}  # (repo, run_id) -> (updated_at, parsed_job_summary)
_RUN_SAT_STATE_CACHE: dict[tuple[str, int], str] = {}  # (repo, run_id) -> 2-letter state code from plan log
_EXTERNAL_REPO_CACHE: dict[str, tuple[int, int, list[dict[str, Any]]]] = {}
_LEGACY_DRAIN_FINISHED: bool = False
_API_CALLS_CHARGED: int = 0
_API_CALLS_304_SAVED: int = 0


def log(msg: str) -> None:
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    FEEDER_LOG.parent.mkdir(parents=True, exist_ok=True)
    with FEEDER_LOG.open("a", encoding="utf-8") as f:
        f.write(line + "\n")


def _get_gh_token() -> str:
    global _GH_TOKEN_CACHE
    if _GH_TOKEN_CACHE is not None:
        return _GH_TOKEN_CACHE
    env_tok = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN") or ""
    if env_tok.strip():
        _GH_TOKEN_CACHE = env_tok.strip()
        return _GH_TOKEN_CACHE
    proc = subprocess.run(["gh", "auth", "token"], capture_output=True, text=True)
    if proc.returncode != 0 or not proc.stdout.strip():
        raise RuntimeError("Could not obtain GitHub token via `gh auth token`")
    _GH_TOKEN_CACHE = proc.stdout.strip()
    return _GH_TOKEN_CACHE


def _get_session() -> requests.Session:
    global _GH_SESSION
    if _GH_SESSION is None:
        s = requests.Session()
        s.headers.update({
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28",
            "User-Agent": "outland-35state-cloud-feeder/1.2",
        })
        _GH_SESSION = s
    return _GH_SESSION


def check_gh_rate_limit() -> dict[str, Any]:
    """Call GitHub's FREE `/rate_limit` endpoint (0 quota cost)."""
    tok = _get_gh_token()
    s = _get_session()
    resp = s.get(
        "https://api.github.com/rate_limit",
        headers={"Authorization": f"Bearer {tok}"},
        timeout=15,
    )
    if resp.status_code != 200:
        raise RuntimeError(f"GET /rate_limit HTTP {resp.status_code}")
    core = resp.json().get("resources", {}).get("core", {})
    reset_epoch = int(core.get("reset", 0))
    return {
        "limit": int(core.get("limit", 5000)),
        "remaining": int(core.get("remaining", 0)),
        "used": int(core.get("used", 0)),
        "reset_epoch": reset_epoch,
        "reset_utc": datetime.fromtimestamp(reset_epoch, tz=timezone.utc).isoformat() if reset_epoch else None,
        "seconds_to_reset": max(0, reset_epoch - int(time.time())) if reset_epoch else 0,
    }


def _gh_get_cached(url: str) -> Any:
    """GET GitHub REST URL with `If-None-Match` ETag caching (HTTP 304 costs 0 rate-limit points)."""
    global _API_CALLS_CHARGED, _API_CALLS_304_SAVED
    tok = _get_gh_token()
    s = _get_session()
    headers = {"Authorization": f"Bearer {tok}"}
    cached = _ETAG_CACHE.get(url)
    if cached is not None:
        headers["If-None-Match"] = cached[0]

    resp = s.get(url, headers=headers, timeout=20)
    if resp.status_code == 304 and cached is not None:
        _API_CALLS_304_SAVED += 1
        return cached[1]
    if resp.status_code == 404:
        raise RuntimeError(f"HTTP 404: Not Found ({url})")
    if resp.status_code == 403 and "rate limit" in (resp.text or "").lower():
        raise RuntimeError(f"HTTP 403: GitHub API rate limit exceeded ({url})")
    if resp.status_code >= 400:
        raise RuntimeError(f"HTTP {resp.status_code} ({url})")

    _API_CALLS_CHARGED += 1
    data = resp.json()
    etag = resp.headers.get("ETag")
    if etag:
        _ETAG_CACHE[url] = (etag, data)
    return data


def read_workflow_static_max_parallel(root: Path = ROOT) -> dict[str, int]:
    """Read exact static `max-parallel: N` integers from `.github/workflows/stage-*.yml`."""
    defaults = {"core": 8, "lidar": 8, "sat": 8}
    mapping = {
        "core": root / ".github" / "workflows" / "stage-core.yml",
        "lidar": root / ".github" / "workflows" / "stage-lidar.yml",
        "sat": root / ".github" / "workflows" / "stage-sat.yml",
    }
    out: dict[str, int] = {}
    for key, path in mapping.items():
        val = defaults[key]
        if path.exists():
            txt = path.read_text(encoding="utf-8", errors="ignore")
            nums = [int(m) for m in re.findall(r"max-parallel:\s*(\d+)", txt)]
            if nums:
                val = max(nums)
        out[key] = max(1, min(val, ACCOUNT_SLOT_CAP))
    return out


def _workflow_slot_cap(workflow_name: str, wf_mp: dict[str, int] | None) -> int:
    """Return the maximum concurrent runners a single run of `workflow_name` can occupy."""
    if not wf_mp:
        return ACCOUNT_SLOT_CAP
    wf = str(workflow_name or "")
    if "Stage Waves 2-3" in wf:
        return max(1, min(int(wf_mp.get("sat", 8)), ACCOUNT_SLOT_CAP))
    if "Stage Wave 1C" in wf:
        # 1 optional stage-lidar-base job + up to max-parallel HD matrix jobs
        return max(1, min(int(wf_mp.get("lidar", 8)) + 1, ACCOUNT_SLOT_CAP))
    if "Stage Wave 1 —" in wf:
        return max(1, min(int(wf_mp.get("core", 8)), ACCOUNT_SLOT_CAP))
    return ACCOUNT_SLOT_CAP


def _resolve_sat_run_state(repo: str, run_id: int, plan_job_id: int | None) -> str | None:
    """Resolve the 2-letter state code of an active stage-sat run from its completed plan job log (cached)."""
    cache_key = (repo, run_id)
    if cache_key in _RUN_SAT_STATE_CACHE:
        return _RUN_SAT_STATE_CACHE[cache_key] or None
    if not plan_job_id:
        return None
    try:
        global _API_CALLS_CHARGED
        tok = _get_gh_token()
        s = _get_session()
        url = f"https://api.github.com/repos/{repo}/actions/jobs/{plan_job_id}/logs"
        resp = s.get(url, headers={"Authorization": f"Bearer {tok}"}, timeout=20)
        _API_CALLS_CHARGED += 1
        if resp.status_code == 200 and resp.text:
            m = re.search(r"Planned\s+\d+\s+part-level\s+satellite\s+jobs\s+for\s+([a-z]{2})\b", resp.text, re.IGNORECASE)
            if m:
                st = m.group(1).lower()
                _RUN_SAT_STATE_CACHE[cache_key] = st
                return st
    except Exception:
        pass
    return None


def count_repo_active_jobs(repo: str, wf_mp: dict[str, int] | None = None) -> tuple[int, int, list[dict[str, Any]]]:
    """Return (effective_active_slots, queued_only_jobs, active_run_summaries) for a repo.

    When `wf_mp` is supplied, each workflow run's counted slot usage is capped at its static
    `strategy.max-parallel` ceiling (`max(in_progress, min(unfinished, cap))`) so matrix-gated
    queued jobs inside an already-running 17-part satellite run do not falsely starve the org
    runner pool. Uses ETag-cached REST calls (`HTTP 304` = 0 rate-limit points).
    """
    runs_url = f"https://api.github.com/repos/{repo}/actions/runs?per_page=30&exclude_pull_requests=true"
    payload = _gh_get_cached(runs_url)
    all_runs = payload.get("workflow_runs") or []
    active_runs = [r for r in all_runs if r.get("status") != "completed"]

    # Prune completed run URLs from ETag cache to keep memory bounded
    if len(_ETAG_CACHE) > 400:
        active_id_strs = {f"/actions/runs/{int(r['id'])}/jobs" for r in active_runs}
        for url_k in list(_ETAG_CACHE.keys()):
            if f"/repos/{repo}/actions/runs/" in url_k and "/jobs" in url_k:
                if not any(tok in url_k for tok in active_id_strs):
                    _ETAG_CACHE.pop(url_k, None)

    total_jobs = 0
    queued_jobs = 0
    summaries: list[dict[str, Any]] = []

    for r in active_runs:
        rid = int(r["id"])
        wf_name = str(r.get("name") or "")
        disp_title = str(r.get("display_title") or "")
        jobs_url = f"https://api.github.com/repos/{repo}/actions/runs/{rid}/jobs?per_page=100"
        job_names: list[str] = []
        in_prog_j = 0
        unfinished_j = 0
        q_j = 0
        plan_job_id: int | None = None
        try:
            j_payload = _gh_get_cached(jobs_url)
            jobs = j_payload.get("jobs") or []
            for j in jobs:
                jname = str(j.get("name", ""))
                jst = j.get("status")
                if jname == "plan" and jst == "completed" and j.get("id"):
                    plan_job_id = int(j["id"])
                if jst == "in_progress":
                    in_prog_j += 1
                    unfinished_j += 1
                    job_names.append(jname)
                elif jst in ("queued", "waiting", "pending"):
                    unfinished_j += 1
                    q_j += 1
                    job_names.append(jname)
            if unfinished_j == 0 and len(jobs) == 0:
                # Run was just queued/started and GitHub hasn't materialized jobs yet
                unfinished_j = 1
                if r.get("status") == "queued":
                    q_j = 1
        except Exception:
            unfinished_j = 1
            q_j = 1 if r.get("status") == "queued" else 0

        if wf_mp is not None:
            run_cap = _workflow_slot_cap(wf_name, wf_mp)
            live_j = max(in_prog_j, min(unfinished_j, run_cap))
        else:
            live_j = unfinished_j

        total_jobs += live_j
        queued_jobs += q_j
        summaries.append({
            "repo": repo,
            "run_id": rid,
            "workflow": wf_name,
            "display_title": disp_title,
            "status": r.get("status"),
            "live_jobs": live_j,
            "in_progress_jobs": in_prog_j,
            "unfinished_jobs": unfinished_j,
            "queued_jobs": q_j,
            "plan_job_id": plan_job_id,
            "job_names": job_names,
            "url": r.get("html_url"),
        })

    return total_jobs, queued_jobs, summaries


def extract_in_flight_states(run_summaries: list[dict[str, Any]]) -> dict[str, set[str]]:
    """Parse active job names, run display_title, and cached sat plan logs to avoid duplicate dispatches."""
    inflight: dict[str, set[str]] = {"core": set(), "lidar": set(), "sat": set()}
    for r in run_summaries:
        wf = str(r.get("workflow") or "")
        disp = str(r.get("display_title") or "")
        sat_found_for_run = False
        m_disp_sat = re.search(r"Sat\s*\(([a-z]{2})\b", disp, re.IGNORECASE)
        if m_disp_sat:
            inflight["sat"].add(m_disp_sat.group(1).lower())
            sat_found_for_run = True
        for jn in r.get("job_names") or []:
            m_core = re.search(r"stage-core\s*\(([a-z]{2})\)", jn)
            if m_core:
                inflight["core"].add(m_core.group(1))
            m_lidar = re.search(r"stage-lidar(?:-base)?\s*\(([a-z]{2})\b", jn)
            if m_lidar:
                inflight["lidar"].add(m_lidar.group(1))
            m_sat = re.search(r"stage-sat(?:-part)?\s*\(([a-z]{2})\b", jn)
            if m_sat:
                inflight["sat"].add(m_sat.group(1))
                sat_found_for_run = True
        if "Waves 2-3" in wf and not sat_found_for_run:
            if r.get("repo") == LEGACY_DRAIN_REPO and r.get("run_id") == 46905691727:
                inflight["sat"].add("ri")
            else:
                resolved = _resolve_sat_run_state(
                    str(r.get("repo") or ""),
                    int(r.get("run_id") or 0),
                    r.get("plan_job_id"),
                )
                if resolved:
                    inflight["sat"].add(resolved)
    return inflight


def probe_slot_budget(
    pipeline_repo: str,
    target_runners: int,
    *,
    cycle_index: int = 0,
    wf_mp: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Compute exact pool capacity scoped strictly to `pipeline_repo`'s owner + low-quota Owlshour audit."""
    global _LEGACY_DRAIN_FINISHED
    target_owner = pipeline_repo.split("/", 1)[0]
    dedicated_org = target_owner.strip().lower() != LEGACY_PERSONAL_OWNER

    # Monitor Owlshour prod repos read-only with low-quota cadence:
    # - In Dedicated Org Mode: Owlshour/outland-z17-builder every 3rd cycle (~4.5 min), idle repos every 10th (~15 min)
    # - In Shared Mode: Owlshour/outland-z17-builder every cycle, idle repos every 5th cycle
    owlshour_prod_jobs = 0
    owlshour_prod_queued = 0
    owlshour_prod_runs: list[dict[str, Any]] = []
    for repo in OWLSHOUR_PROD_REPOS:
        try:
            if repo in OWLSHOUR_IDLE_REPOS:
                cadence = 10 if dedicated_org else 5
            else:
                cadence = 3 if dedicated_org else 1
            if cycle_index % cadence != 0 and repo in _EXTERNAL_REPO_CACHE:
                cnt, qcnt, sums = _EXTERNAL_REPO_CACHE[repo]
            else:
                cnt, qcnt, sums = count_repo_active_jobs(repo)
                _EXTERNAL_REPO_CACHE[repo] = (cnt, qcnt, sums)
            owlshour_prod_jobs += cnt
            owlshour_prod_queued += qcnt
            owlshour_prod_runs.extend(sums)
        except Exception as exc:
            log(f"WARN: external isolation probe error on {repo}: {exc}")
            if not dedicated_org:
                owlshour_prod_jobs += 4

    # Monitor legacy drain repo ONLY until all drain runs finish (0 calls afterward!)
    legacy_drain_jobs = 0
    legacy_drain_runs: list[dict[str, Any]] = []
    if dedicated_org and not _LEGACY_DRAIN_FINISHED:
        try:
            legacy_drain_jobs, _, legacy_drain_runs = count_repo_active_jobs(LEGACY_DRAIN_REPO)
            if legacy_drain_jobs == 0 and cycle_index > 0:
                _LEGACY_DRAIN_FINISHED = True
                log(f"Legacy drain complete on {LEGACY_DRAIN_REPO}; suspending further legacy polls.")
        except Exception as exc:
            log(f"WARN: legacy drain probe error on {LEGACY_DRAIN_REPO}: {exc}")

    # Query target pipeline repo's own active jobs (fail-closed if repo doesn't exist / unreachable)
    pipe_jobs = 0
    pipe_queued = 0
    pipe_runs: list[dict[str, Any]] = []
    target_repo_reachable = True
    try:
        pipe_jobs, pipe_queued, pipe_runs = count_repo_active_jobs(pipeline_repo, wf_mp=wf_mp)
    except Exception as exc:
        log(f"WARN: target repo probe error on {pipeline_repo}: {exc}")
        target_repo_reachable = False

    if dedicated_org:
        clamped_target = max(1, min(int(target_runners), ACCOUNT_SLOT_CAP))
        same_owner_other_jobs = 0
        reserved_headroom = max(0, ACCOUNT_SLOT_CAP - clamped_target)
        max_total_pipeline = clamped_target
    else:
        clamped_target = max(1, min(int(target_runners), ACCOUNT_SLOT_CAP - 2))
        same_owner_other_jobs = owlshour_prod_jobs
        reserved_headroom = 2 if same_owner_other_jobs >= 12 else 4
        max_total_pipeline = max(0, ACCOUNT_SLOT_CAP - same_owner_other_jobs - reserved_headroom)
        max_total_pipeline = min(max_total_pipeline, min(clamped_target, 8 if same_owner_other_jobs > 0 else 16))

    spare_for_dispatch = max(0, max_total_pipeline - pipe_jobs) if target_repo_reachable else 0

    return {
        "target_repo": pipeline_repo,
        "target_owner": target_owner,
        "target_repo_reachable": target_repo_reachable,
        "dedicated_org_pool": dedicated_org,
        "account_cap": ACCOUNT_SLOT_CAP,
        "target_runners": clamped_target,
        "other_repos_active_jobs": same_owner_other_jobs,
        "other_repos_active_runs": [] if dedicated_org else owlshour_prod_runs,
        "pipeline_active_jobs": pipe_jobs,
        "pipeline_queued_jobs": pipe_queued,
        "pipeline_active_runs": pipe_runs,
        "reserved_headroom": reserved_headroom,
        "max_pipeline_slots": max_total_pipeline,
        "spare_slots_for_dispatch": spare_for_dispatch,
        "external_owlshour_isolation": {
            "active_jobs": owlshour_prod_jobs,
            "queued_jobs": owlshour_prod_queued,
            "active_runs": owlshour_prod_runs,
            "isolated_pool": dedicated_org,
        },
        "legacy_drain": {
            "repo": LEGACY_DRAIN_REPO,
            "active_jobs": legacy_drain_jobs,
            "active_runs": legacy_drain_runs,
        },
    }


def dispatch_workflow(pipeline_repo: str, workflow: str, inputs: dict[str, str]) -> str:
    global _API_CALLS_CHARGED
    tok = _get_gh_token()
    s = _get_session()
    url = f"https://api.github.com/repos/{pipeline_repo}/actions/workflows/{workflow}/dispatches"
    resp = s.post(
        url,
        headers={"Authorization": f"Bearer {tok}"},
        json={"ref": "main", "inputs": inputs},
        timeout=20,
    )
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(f"dispatch {workflow} on {pipeline_repo} failed HTTP {resp.status_code}: {resp.text[:200]}")
    _API_CALLS_CHARGED += 1
    return f"https://github.com/{pipeline_repo}/actions/workflows/{workflow}"


def national_ready_in_r2() -> bool:
    has_padus = bool(r2_sync.object_exists("national/padus/padus_4_1_fee.parquet", min_bytes=100_000_000))
    has_manifest = bool(r2_sync.object_exists("national/national_manifest.json", min_bytes=100))
    return has_padus and has_manifest


def estimate_lidar_slots(state_code: str, wf_lidar_mp: int) -> tuple[bool, int]:
    has_base = bool(
        r2_sync.object_exists(f"states/{state_code}/ready/{state_code}_terrain_z0_12.pmtiles", min_bytes=100_000)
    )
    need_base = not has_base
    try:
        from pipeline.lidar.engine import plan_state_lidar

        plan = plan_state_lidar(
            state_code=state_code,
            registry_path=ROOT / "catalog" / "registry_35states.json",
            lidar_catalog_path=ROOT / "catalog" / "sat_lidar_sources.json",
            source="mapterhorn",
        )
        block_count = max(1, len(plan.get("blocks") or plan.get("hdBlocks") or []))
    except Exception as exc:
        log(f"WARN estimate_lidar_slots({state_code}) failed: {type(exc).__name__}: {exc}")
        block_count = wf_lidar_mp
    hd_slots = min(wf_lidar_mp, block_count)
    return need_base, hd_slots + (1 if need_base else 0)


def estimate_sat_slots(state_code: str, layers: str, wf_sat_mp: int) -> int:
    try:
        from pipeline.sat import plan_state_sat

        plan = plan_state_sat(
            state_code=state_code,
            registry_path=ROOT / "catalog" / "registry_35states.json",
            sat_catalog_path=ROOT / "catalog" / "sat_lidar_sources.json",
            layers=layers,
            max_tiles_per_part=160000,
        )
        parts = [s for s in (plan.get("shards") or []) if not s.get("skipped_policy")]
        part_count = max(1, len(parts))
    except Exception as exc:
        log(f"WARN estimate_sat_slots({state_code}, {layers}) failed: {type(exc).__name__}: {exc}")
        part_count = wf_sat_mp
    return min(wf_sat_mp, part_count)


def get_pending_states_from_r2(ledger_data: dict[str, Any]) -> dict[str, list[str]]:
    states_map = ledger_data.get("states", {})
    pending_core: list[str] = []
    pending_lidar: list[str] = []
    pending_sat: list[str] = []

    for st in WAVE_ORDER_35:
        info = states_map.get(st, {})
        core_arts = info.get("core", {}).get("artifacts", [])
        ready_names = {a.rsplit("/", 1)[-1] for a in core_arts if "/ready/" in a}
        has_core_base = (
            f"{st}_basemap.pmtiles" in ready_names
            and f"{st}_public_hunt.pmtiles" in ready_names
            and f"{st}_search.db" in ready_names
        )
        has_parcels_pm = f"{st}_parcels.pmtiles" in ready_names
        if not (has_core_base and has_parcels_pm):
            pending_core.append(st)

        if info.get("lidar", {}).get("status") != "completed":
            pending_lidar.append(st)

        if info.get("sat", {}).get("status") != "completed":
            pending_sat.append(st)

    return {
        "core": pending_core,
        "lidar": pending_lidar,
        "sat": pending_sat,
    }


def _load_existing_status() -> dict[str, Any]:
    if STATUS_JSON.exists():
        try:
            return json.loads(STATUS_JSON.read_text(encoding="utf-8"))
        except Exception:
            pass
    return {}


def _is_z17_final5_complete(status_url: str) -> tuple[bool, str]:
    """Fail-closed check against local Final-5 z17 tracker (http://127.0.0.1:8788/api/live).

    Returns `(True, reason)` ONLY when all 15/15 states are complete AND 0 parts & 0 runners remain.
    """
    if not status_url:
        return False, "no_status_url"
    try:
        resp = requests.get(status_url, timeout=5)
        if resp.status_code != 200:
            return False, f"http_{resp.status_code}"
        data = resp.json()
        fleet = data.get("fleet") or {}
        hero = data.get("hero") or {}
        st_done = int(fleet.get("states_done", 0))
        st_tot = int(fleet.get("states_total", 15))
        rem = int(hero.get("parts_remaining", 999))
        active = int(hero.get("active_runners", 999))
        states = data.get("states") or []
        all_states_complete = bool(states) and all(
            str(s.get("status") or "").lower() == "complete"
            and int(s.get("parts_remaining", 1)) == 0
            and bool(s.get("has_manifest"))
            for s in states
        )
        done = st_tot > 0 and st_done >= st_tot and rem == 0 and active == 0 and all_states_complete
        return done, f"{st_done}/{st_tot} states, {rem} rem, {active} active"
    except Exception as exc:
        return False, f"probe_err:{type(exc).__name__}"


def _dispatch_to_pool(
    *,
    target_repo: str,
    target_runs: list[dict[str, Any]],
    spare: int,
    dedicated_org_pool: bool,
    other_repos_active_jobs: int,
    nat_ok: bool,
    pending: dict[str, list[str]],
    inflight: dict[str, set[str]],
    recently_dispatched: dict[str, float],
    cooldown_sec: int,
    wf_mp: dict[str, int],
    max_dispatches: int,
    now_ts: float,
    pool_label: str,
) -> tuple[int, int]:
    """Dispatch Core/LiDAR/Sat work to a single GitHub Actions repo pool up to `spare` slots."""
    dispatched = 0
    active_wf_names = {r.get("workflow", "") for r in target_runs}

    # 1. Wave 0 National (primary pool only when not ready)
    if not nat_ok and dedicated_org_pool:
        if "Stage Wave 0" not in " ".join(active_wf_names) and spare >= 1:
            if now_ts - recently_dispatched.get("national", 0) > cooldown_sec:
                url = dispatch_workflow(target_repo, "stage-national.yml", {
                    "rebuild_tool_cache": "true",
                    "resume": "true",
                    "dry_run": "false",
                })
                recently_dispatched["national"] = now_ts
                dispatched += 1
                spare -= 1
                log(f"DISPATCHED [{pool_label}] stage-national.yml -> {url}")

    # 2. Wave 1 Core
    if nat_ok and pending["core"] and spare >= 1 and dispatched < max_dispatches:
        active_core_wf = sum(1 for r in target_runs if "Stage Wave 1 —" in (r.get("workflow") or ""))
        max_core_wf = 2 if dedicated_org_pool else 1
        if active_core_wf < max_core_wf:
            avail_core = [
                s for s in pending["core"]
                if s not in inflight["core"] and (now_ts - recently_dispatched.get(f"core:{s}", 0) > cooldown_sec)
            ]
            if avail_core:
                core_cap = wf_mp["core"]
                if dedicated_org_pool and spare >= 12 and pending["lidar"] and pending["sat"]:
                    core_cap = min(core_cap, 6)
                batch_sz = min(core_cap, spare, len(avail_core))
                batch = avail_core[:batch_sz]
                url = dispatch_workflow(target_repo, "stage-core.yml", {
                    "states": ",".join(batch),
                    "layers": "all",
                    "include_sat_base": "true",
                    "include_terrain_base": "true",
                    "max_parallel": str(batch_sz),
                    "resume": "true",
                    "dry_run": "false",
                })
                for s in batch:
                    recently_dispatched[f"core:{s}"] = now_ts
                    inflight["core"].add(s)
                dispatched += 1
                spare -= batch_sz
                log(f"DISPATCHED [{pool_label}] stage-core.yml states={','.join(batch)} real_slots={batch_sz} -> {url}")

    # 3. Wave 1C LiDAR
    if pending["lidar"] and spare >= 1 and dispatched < max_dispatches:
        active_lidar_wf = sum(1 for r in target_runs if "Stage Wave 1C" in (r.get("workflow") or ""))
        max_lidar_wf = 3 if dedicated_org_pool else 2
        if active_lidar_wf < max_lidar_wf:
            avail_lidar = [
                s for s in pending["lidar"]
                if s not in inflight["lidar"] and (now_ts - recently_dispatched.get(f"lidar:{s}", 0) > cooldown_sec)
            ]
            for st_lidar in avail_lidar[:6]:
                if active_lidar_wf >= max_lidar_wf or spare < 1 or dispatched >= max_dispatches:
                    break
                need_base, slot_cost = estimate_lidar_slots(st_lidar, wf_mp["lidar"])
                if spare >= slot_cost:
                    url = dispatch_workflow(target_repo, "stage-lidar.yml", {
                        "states": st_lidar,
                        "source": "mapterhorn",
                        "include_base": "true" if need_base else "false",
                        "max_parallel": str(wf_mp["lidar"]),
                        "download_threads": "16",
                        "resume": "true",
                        "dry_run": "false",
                    })
                    recently_dispatched[f"lidar:{st_lidar}"] = now_ts
                    inflight["lidar"].add(st_lidar)
                    active_lidar_wf += 1
                    dispatched += 1
                    spare -= slot_cost
                    log(f"DISPATCHED [{pool_label}] stage-lidar.yml state={st_lidar} include_base={need_base} real_slots={slot_cost} -> {url}")

    # 4. Waves 2-3 HD + z17 Sat
    if pending["sat"] and spare >= 1 and dispatched < max_dispatches:
        active_sat_count = sum(1 for r in target_runs if "Stage Waves 2-3" in (r.get("workflow") or ""))
        max_sat_wf = 4 if (dedicated_org_pool or other_repos_active_jobs == 0) else 2
        if active_sat_count < max_sat_wf:
            avail_sat = [
                s for s in pending["sat"]
                if s not in inflight["sat"] and (now_ts - recently_dispatched.get(f"sat:{s}", 0) > cooldown_sec)
            ]
            for st_sat in avail_sat[:12]:
                if active_sat_count >= max_sat_wf or spare < 1 or dispatched >= max_dispatches:
                    break
                layers = "hd" if st_sat == "ak" else "hd,z17"
                sat_slots = estimate_sat_slots(st_sat, layers, wf_mp["sat"])
                if spare >= min(sat_slots, 4):
                    url = dispatch_workflow(target_repo, "stage-sat.yml", {
                        "state": st_sat,
                        "layers": layers,
                        "regions": "all",
                        "max_tiles_per_part": "160000",
                        "threads": "8",
                        "max_parallel": str(wf_mp["sat"]),
                        "prefer_state_cog": "false",
                        "resume": "true",
                        "dry_run": "false",
                    })
                    recently_dispatched[f"sat:{st_sat}"] = now_ts
                    inflight["sat"].add(st_sat)
                    active_sat_count += 1
                    dispatched += 1
                    spare = max(0, spare - sat_slots)
                    log(f"DISPATCHED [{pool_label}] stage-sat.yml state={st_sat} layers={layers} real_slots={sat_slots} -> {url}")

    return dispatched, spare


def main() -> int:
    parser = argparse.ArgumentParser(description="Slot-aware, low-quota continuous cloud wave feeder for 35-state pipeline")
    parser.add_argument("--repo", default=DEFAULT_PIPELINE_REPO, help=f"Target GitHub repo (default: {DEFAULT_PIPELINE_REPO})")
    parser.add_argument("--target-runners", type=int, default=16, help="Max concurrent 35-state runners (default 16 on dedicated org; clamped <= 18)")
    parser.add_argument("--poll-seconds", type=int, default=90, help="Steady-state seconds between GitHub API checks (default 90s -> <80 calls/hr)")
    parser.add_argument("--rate-limit-floor", type=int, default=RATE_LIMIT_FLOOR, help="Back off cleanly when GitHub core.remaining < this floor (default 100)")
    parser.add_argument("--once", action="store_true", help="Run a single evaluation/dispatch pass and exit")
    parser.add_argument("--drain-only", action="store_true", help="Refresh telemetry & monitor drain runs without dispatching new workflows")
    parser.add_argument("--max-dispatches-per-pass", type=int, default=3, help="Max workflow dispatches per polling pass (default 3)")
    args = parser.parse_args()

    pipeline_repo = args.repo.strip()
    wf_mp = read_workflow_static_max_parallel(ROOT)
    PID_FILE.parent.mkdir(parents=True, exist_ok=True)
    PID_FILE.write_text(str(os.getpid()), encoding="utf-8")

    log(
        f"CLOUD WAVE FEEDER START pid={os.getpid()} | repo={pipeline_repo} | "
        f"target_runners={args.target_runners} | wf_max_parallel={wf_mp} | "
        f"drain_only={args.drain_only} | poll={args.poll_seconds}s | rate_limit_floor={args.rate_limit_floor}"
    )

    recently_dispatched: dict[str, float] = {}
    COOLDOWN_SEC = 1800
    cycle_index = 0
    started_ts = time.time()
    secondary_unlocked = False

    while True:
        try:
            charged_before = _API_CALLS_CHARGED
            saved_before = _API_CALLS_304_SAVED
            # Step 0: Check FREE GitHub /rate_limit endpoint BEFORE any charged API call!
            rl: dict[str, Any] = {}
            try:
                rl = check_gh_rate_limit()
            except Exception as exc:
                log(f"WARN: /rate_limit check failed: {exc}")

            remaining = int(rl.get("remaining", 5000)) if rl else 5000
            if rl and remaining < args.rate_limit_floor:
                wait_s = max(5, int(rl.get("seconds_to_reset", 0)) + 5)
                log(
                    f"RATE_LIMIT BACKOFF: core.remaining={remaining}/{rl.get('limit')} "
                    f"(< {args.rate_limit_floor}); zero GitHub REST calls until {rl.get('reset_utc')} "
                    f"({wait_s}s). Refreshing R2 telemetry only."
                )
                # Refresh R2 ledger cleanly while preserving last-known-good GitHub runner snapshot!
                prev = _load_existing_status()
                ledger_data = r2_ledger.sync_from_r2()
                pending = get_pending_states_from_r2(ledger_data)
                totals = ledger_data["totals"]
                backoff_status = dict(prev)
                backoff_status.update({
                    "schema_version": "1.2",
                    "status": "rate_limit_backoff",
                    "pid": os.getpid(),
                    "repo": pipeline_repo,
                    "owner": pipeline_repo.split("/", 1)[0],
                    "dedicated_org_pool": pipeline_repo.split("/", 1)[0].lower() != LEGACY_PERSONAL_OWNER,
                    "workflow_max_parallel": wf_mp,
                    "poll_seconds": args.poll_seconds,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                    "rate_limit": rl,
                    "api_efficiency": {
                        "charged_calls_last_pass": 0,
                        "etag_304_last_pass": 0,
                        "charged_calls_session": _API_CALLS_CHARGED,
                        "etag_304_saved_session": _API_CALLS_304_SAVED,
                        "cycles_completed": cycle_index,
                        "calls_per_hour_est": round(_API_CALLS_CHARGED / max(0.25, (time.time() - started_ts) / 3600.0), 1),
                    },
                    "pending_counts": {k: len(v) for k, v in pending.items()},
                    "next_queue": {k: v[:8] for k, v in pending.items()},
                    "dispatched_this_pass": 0,
                    "r2_totals": totals,
                    "disk_c_free_gb": ledger_data["disk_guard"]["current_free_gb"],
                })
                r2_ledger.ledger._atomic_write_json(STATUS_JSON, backoff_status)
                if args.once:
                    break
                # Sleep cleanly until reset (checking R2 periodically every poll_seconds if reset > poll_seconds)
                sleep_chunk = min(wait_s, max(60, args.poll_seconds))
                time.sleep(sleep_chunk)
                continue

            eff_target_runners = int(args.target_runners)
            eff_poll_seconds = int(args.poll_seconds)
            eff_exclude_states: set[str] = set()
            eff_priority_states: list[str] = []
            secondary_repo = ""
            secondary_target_runners = 17
            secondary_activate_after_z17_done = True
            secondary_force_enable = False
            z17_status_url = "http://127.0.0.1:8788/api/live"
            override_path = ROOT / "runs" / "feeder_override.json"
            if override_path.exists():
                try:
                    ov = json.loads(override_path.read_text(encoding="utf-8-sig"))
                    if isinstance(ov.get("target_runners"), (int, float)):
                        eff_target_runners = int(ov["target_runners"])
                    if isinstance(ov.get("poll_seconds"), (int, float)):
                        eff_poll_seconds = max(30, int(ov["poll_seconds"]))
                    if isinstance(ov.get("exclude_states"), list):
                        eff_exclude_states = {
                            str(s).strip().lower() for s in ov["exclude_states"] if str(s).strip()
                        }
                    if isinstance(ov.get("priority_states"), list):
                        eff_priority_states = [
                            str(s).strip().lower() for s in ov["priority_states"] if str(s).strip()
                        ]
                    if isinstance(ov.get("secondary_repo"), str):
                        secondary_repo = ov["secondary_repo"].strip()
                    if isinstance(ov.get("secondary_target_runners"), (int, float)):
                        secondary_target_runners = max(0, min(int(ov["secondary_target_runners"]), ACCOUNT_SLOT_CAP - 2))
                    if isinstance(ov.get("secondary_activate_after_z17_done"), bool):
                        secondary_activate_after_z17_done = ov["secondary_activate_after_z17_done"]
                    if isinstance(ov.get("secondary_force_enable"), bool):
                        secondary_force_enable = ov["secondary_force_enable"]
                    if isinstance(ov.get("z17_status_url"), str) and ov["z17_status_url"].strip():
                        z17_status_url = ov["z17_status_url"].strip()
                except Exception:
                    pass

            wf_mp = read_workflow_static_max_parallel(ROOT)
            budget = probe_slot_budget(pipeline_repo, eff_target_runners, cycle_index=cycle_index, wf_mp=wf_mp)
            cycle_index += 1

            # Evaluate secondary dual-pool readiness (auto-unlocks once Final-5 z17 reaches 15/15 LIVE!)
            sec_state_note = "disabled"
            sec_jobs = 0
            sec_queued = 0
            sec_max = 0
            sec_spare = 0
            sec_runs: list[dict[str, Any]] = []
            if secondary_repo and secondary_repo.lower() != pipeline_repo.lower() and secondary_target_runners > 0:
                if secondary_force_enable:
                    if not secondary_unlocked:
                        log(f"DUAL-POOL UNLOCKED (force): Engaging {secondary_repo} (target={secondary_target_runners})")
                    secondary_unlocked = True
                    sec_state_note = "active_forced"
                elif not secondary_activate_after_z17_done:
                    secondary_unlocked = True
                    sec_state_note = "active_always"
                else:
                    if not secondary_unlocked:
                        z17_done, z17_detail = _is_z17_final5_complete(z17_status_url)
                        owl_active = int(budget["external_owlshour_isolation"]["active_jobs"])
                        if z17_done and owl_active == 0:
                            secondary_unlocked = True
                            log(
                                f"DUAL-POOL UNLOCKED: Final-5 z17 verified COMPLETE ({z17_detail})! "
                                f"Engaging {secondary_repo} (target={secondary_target_runners}, combined={budget['max_pipeline_slots'] + secondary_target_runners}/40)!"
                            )
                            sec_state_note = "active_post_z17"
                        else:
                            sec_state_note = f"standby({z17_detail})"
                    else:
                        sec_state_note = "active_post_z17"

                if secondary_unlocked:
                    try:
                        sec_jobs, sec_queued, sec_runs = count_repo_active_jobs(secondary_repo, wf_mp=wf_mp)
                        owl_other = int(budget["external_owlshour_isolation"]["active_jobs"])
                        sec_max = max(0, min(secondary_target_runners, ACCOUNT_SLOT_CAP - owl_other - 2))
                        sec_spare = max(0, sec_max - sec_jobs)
                    except Exception as exc:
                        log(f"WARN: secondary repo probe error on {secondary_repo}: {exc}")
                        sec_state_note = f"probe_err:{type(exc).__name__}"
                        sec_spare = 0

            all_35_runs = list(budget["pipeline_active_runs"]) + list(sec_runs) + list(budget["legacy_drain"]["active_runs"])
            inflight = extract_in_flight_states(all_35_runs)

            active_summary = [
                {
                    "venue": "github_actions",
                    "repo": r["repo"],
                    "run_id": r["run_id"],
                    "workflow": r["workflow"],
                    "status": r["status"],
                    "live_jobs": r["live_jobs"],
                    "url": r["url"],
                    "legacy_drain": r["repo"] not in (pipeline_repo, secondary_repo),
                }
                for r in all_35_runs
            ]
            ledger_data = r2_ledger.sync_from_r2(active_jobs=active_summary)
            ledger_data["cloud_slot_guard"] = {
                "checked_at": datetime.now(timezone.utc).isoformat(),
                "repo": pipeline_repo,
                "owner": budget["target_owner"],
                "dedicated_org_pool": budget["dedicated_org_pool"],
                "account_slot_cap": budget["account_cap"],
                "target_runners": budget["target_runners"],
                "other_owlshour_repos_active_jobs": budget["external_owlshour_isolation"]["active_jobs"],
                "other_owlshour_repos_queued_jobs": budget["external_owlshour_isolation"]["queued_jobs"],
                "other_same_owner_active_jobs": budget["other_repos_active_jobs"],
                "pipeline_35state_active_jobs": budget["pipeline_active_jobs"] + sec_jobs,
                "legacy_drain_active_jobs": budget["legacy_drain"]["active_jobs"],
                "reserved_headroom": budget["reserved_headroom"],
                "max_pipeline_slots": budget["max_pipeline_slots"] + (sec_max if secondary_unlocked else 0),
                "spare_slots_for_dispatch": budget["spare_slots_for_dispatch"] + (sec_spare if secondary_unlocked else 0),
                "secondary_pool": {
                    "repo": secondary_repo or None,
                    "unlocked": secondary_unlocked,
                    "state": sec_state_note,
                    "active_jobs": sec_jobs,
                    "queued_jobs": sec_queued,
                    "max_slots": sec_max,
                    "spare_slots": sec_spare,
                },
                "rate_limit_remaining": rl.get("remaining") if rl else None,
                "feeder_pid": os.getpid(),
            }
            r2_ledger.ledger._atomic_write_json(r2_ledger.ledger.LEDGER_PATH, ledger_data)

            pending = get_pending_states_from_r2(ledger_data)
            if eff_exclude_states:
                pending = {
                    k: [s for s in v if s.lower() not in eff_exclude_states]
                    for k, v in pending.items()
                }
            if eff_priority_states:
                prio_rank = {s: idx for idx, s in enumerate(eff_priority_states)}
                pending = {
                    k: sorted(v, key=lambda s: (0, prio_rank[s.lower()]) if s.lower() in prio_rank else (1, 0))
                    for k, v in pending.items()
                }
            totals = ledger_data["totals"]
            pool_tag = f"ORG({budget['target_owner']})" if budget["dedicated_org_pool"] else "SHARED(Owlshour)"
            pool2_tag = (
                f"pool2={sec_jobs}/{sec_max}(spare={sec_spare})"
                if secondary_unlocked
                else f"pool2={sec_state_note}"
            )
            log(
                f"STATUS [{pool_tag}]: R2={totals.get('r2_total_objects_all_prefixes', 0)} objs "
                f"({totals.get('r2_total_mib_all_prefixes', 0)} MiB) | "
                f"pipe={budget['pipeline_active_jobs']}/{budget['max_pipeline_slots']} spare={budget['spare_slots_for_dispatch']} | "
                f"{pool2_tag} | "
                f"owlshour_15st={budget['external_owlshour_isolation']['active_jobs']}(q={budget['external_owlshour_isolation']['queued_jobs']}) | "
                f"gh_rl={rl.get('remaining', '?')}/{rl.get('limit', 5000)} (charged={_API_CALLS_CHARGED}, 304={_API_CALLS_304_SAVED}) | "
                f"pending: core={len(pending['core'])} lidar={len(pending['lidar'])} sat={len(pending['sat'])}"
            )

            spare = budget["spare_slots_for_dispatch"]
            now_ts = time.time()
            dispatched_this_pass = 0
            nat_ok = national_ready_in_r2()

            if not args.drain_only:
                d1, spare = _dispatch_to_pool(
                    target_repo=pipeline_repo,
                    target_runs=budget["pipeline_active_runs"],
                    spare=spare,
                    dedicated_org_pool=budget["dedicated_org_pool"],
                    other_repos_active_jobs=budget["other_repos_active_jobs"],
                    nat_ok=nat_ok,
                    pending=pending,
                    inflight=inflight,
                    recently_dispatched=recently_dispatched,
                    cooldown_sec=COOLDOWN_SEC,
                    wf_mp=wf_mp,
                    max_dispatches=args.max_dispatches_per_pass,
                    now_ts=now_ts,
                    pool_label=budget["target_owner"],
                )
                dispatched_this_pass += d1

                if secondary_unlocked and secondary_repo and sec_spare >= 1:
                    d2, sec_spare = _dispatch_to_pool(
                        target_repo=secondary_repo,
                        target_runs=sec_runs,
                        spare=sec_spare,
                        dedicated_org_pool=False,
                        other_repos_active_jobs=int(budget["external_owlshour_isolation"]["active_jobs"]),
                        nat_ok=nat_ok,
                        pending=pending,
                        inflight=inflight,
                        recently_dispatched=recently_dispatched,
                        cooldown_sec=COOLDOWN_SEC,
                        wf_mp=wf_mp,
                        max_dispatches=args.max_dispatches_per_pass,
                        now_ts=now_ts,
                        pool_label=secondary_repo.split("/", 1)[0],
                    )
                    dispatched_this_pass += d2

            if not pending["core"] and not pending["lidar"] and not pending["sat"]:
                log("ALL 35 STATES COMPLETE ACROSS CORE, LIDAR, AND SAT!")
                state_str = "completed"
            elif args.drain_only:
                state_str = "awaiting_org_cutover_drain_only"
            elif dispatched_this_pass > 0:
                state_str = "dispatching"
            elif spare == 0:
                state_str = "at_target_capacity" if budget["dedicated_org_pool"] else "throttled_headroom_guard"
            else:
                state_str = "monitoring"

            feeder_status = {
                "schema_version": "1.2",
                "status": state_str,
                "pid": os.getpid(),
                "repo": pipeline_repo,
                "owner": budget["target_owner"],
                "dedicated_org_pool": budget["dedicated_org_pool"],
                "workflow_max_parallel": wf_mp,
                "poll_seconds": args.poll_seconds,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "national_ready_in_r2": nat_ok,
                "rate_limit": rl,
                "api_efficiency": {
                    "charged_calls_last_pass": _API_CALLS_CHARGED - charged_before,
                    "etag_304_last_pass": _API_CALLS_304_SAVED - saved_before,
                    "charged_calls_session": _API_CALLS_CHARGED,
                    "etag_304_saved_session": _API_CALLS_304_SAVED,
                    "cycles_completed": cycle_index,
                    "calls_per_hour_est": round(_API_CALLS_CHARGED / max(0.25, (time.time() - started_ts) / 3600.0), 1),
                },
                "slot_budget": {
                    "account_cap": budget["account_cap"],
                    "target_runners": budget["target_runners"],
                    "other_repos_active_jobs": budget["other_repos_active_jobs"],
                    "pipeline_active_jobs": budget["pipeline_active_jobs"],
                    "pipeline_queued_jobs": budget["pipeline_queued_jobs"],
                    "reserved_headroom": budget["reserved_headroom"],
                    "max_pipeline_slots": budget["max_pipeline_slots"],
                    "spare_slots_for_dispatch": budget["spare_slots_for_dispatch"],
                    "other_repos_active_runs": budget["other_repos_active_runs"],
                    "pipeline_active_runs": budget["pipeline_active_runs"],
                },
                "external_owlshour_isolation": budget["external_owlshour_isolation"],
                "secondary_pool": {
                    "repo": secondary_repo or None,
                    "unlocked": secondary_unlocked,
                    "state": sec_state_note,
                    "active_jobs": sec_jobs,
                    "queued_jobs": sec_queued,
                    "max_slots": sec_max,
                    "spare_slots": sec_spare,
                },
                "legacy_drain": budget["legacy_drain"],
                "inflight_states": {k: sorted(v) for k, v in inflight.items()},
                "pending_counts": {
                    "core": len(pending["core"]),
                    "lidar": len(pending["lidar"]),
                    "sat": len(pending["sat"]),
                },
                "next_queue": {
                    "core": pending["core"][:8],
                    "lidar": pending["lidar"][:8],
                    "sat": pending["sat"][:8],
                },
                "dispatched_this_pass": dispatched_this_pass,
                "recent_dispatch_keys": sorted(
                    k for k, ts in recently_dispatched.items() if now_ts - ts <= COOLDOWN_SEC
                ),
                "r2_totals": totals,
                "disk_c_free_gb": ledger_data["disk_guard"]["current_free_gb"],
            }
            r2_ledger.ledger._atomic_write_json(STATUS_JSON, feeder_status)

            if state_str == "completed":
                break

        except Exception as exc:
            log(f"ERROR in feeder pass: {exc}")

        if args.once:
            break
        time.sleep(eff_poll_seconds)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
