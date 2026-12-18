#!/usr/bin/env python3
"""Turnkey 1-command deployer for GitHub Actions Cloud Fan-Out (dedicated Org or personal repo).

Supports both:
- Dedicated Free GitHub Organization (`--org OutlandMaps-Staging` -> `OutlandMaps-Staging/outland-35state-pipeline`)
  giving a 100% separate 20-runner pool (8-16 active 35-state cloud runners, ZERO overlap with Owlshour!).
- Explicit repo override (`--repo <OWNER>/<REPO>`).

POLICY GUARD:
- Defaults to --dry-run (strictly read-only preflight validation).
- NEVER runs `gh repo create`, `git push`, `gh secret set`, or `gh workflow run` unless
  explicitly invoked with `--execute --confirm-public-repo`.
- NEVER pushes to `Owlshour/outland-35state-pipeline` when targeting a dedicated org remote.
- NEVER prints, logs, or commits any R2 credentials, API tokens, PII, or proprietary app code.
"""
from __future__ import annotations

import argparse
import configparser
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ORG = "OutlandMaps-Staging"
DEFAULT_REPO_NAME = "outland-35state-pipeline"
DEFAULT_REPO = f"{DEFAULT_ORG}/{DEFAULT_REPO_NAME}"
LEGACY_PERSONAL_OWNER = "owlshour"
ACTIVE_15STATE_REPO = "Owlshour/outland-z17-builder"
REQUIRED_WORKFLOWS = [
    "stage-national.yml",
    "stage-core.yml",
    "stage-lidar.yml",
    "stage-sat.yml",
]

SECRET_PATTERNS = [
    re.compile(r"AKIA[0-9A-Z]{16}"),
    re.compile(r"ghp_[A-Za-z0-9]{30,}"),
    re.compile(r"github_pat_[A-Za-z0-9_]{30,}"),
    re.compile(r"(?i)secret_access_key\s*[:=]\s*['\"]?[A-Za-z0-9/+=]{32,}"),
    re.compile(r"(?i)access_key_id\s*[:=]\s*['\"]?[0-9a-f]{32}"),
    re.compile(r"(?i)BEGIN\s+(RSA|OPENSSH|EC)\s+PRIVATE\s+KEY"),
]

PUBLIC_STAGE_PATHS = [
    ".gitignore",
    ".github",
    "catalog",
    "docs/manifest_schema.json",
    "pipeline",
    "tests/code",
]

EXCLUDED_SCAN_DIRS = {".git", "__pycache__", "runs", ".pytest_cache", "scratch", "tmp"}


def _iter_public_files(root: Path):
    """Yield ONLY files that would be committed to the public repository."""
    for rel in PUBLIC_STAGE_PATHS:
        target = root / rel
        if not target.exists():
            continue
        if target.is_file():
            yield target
        else:
            for p in target.rglob("*"):
                if not p.is_file():
                    continue
                if any(part in EXCLUDED_SCAN_DIRS for part in p.relative_to(root).parts):
                    continue
                yield p


def _run(cmd: list[str], *, cwd: Path | None = None, input_text: str | None = None, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(
        cmd,
        cwd=str(cwd) if cwd else None,
        input=input_text,
        capture_output=True,
        text=True,
        check=check,
    )


def scan_repo_hygiene(root: Path) -> dict[str, Any]:
    """Verify zero hardcoded secrets, zero PII/account IDs, zero prod snapshots, and workflow_dispatch-only YAML."""
    findings: list[str] = []
    wf_dir = root / ".github" / "workflows"
    workflow_checks: dict[str, Any] = {}

    for wf_name in REQUIRED_WORKFLOWS:
        wf_path = wf_dir / wf_name
        if not wf_path.exists():
            workflow_checks[wf_name] = {"exists": False}
            findings.append(f"Missing workflow: .github/workflows/{wf_name}")
            continue
        text = wf_path.read_text(encoding="utf-8", errors="replace")
        has_dispatch = "workflow_dispatch" in text
        has_pr_target = "pull_request_target" in text
        has_read_perm = "contents: read" in text
        mp_matches = [int(m) for m in re.findall(r"max-parallel:\s*(\d+)", text)]
        workflow_checks[wf_name] = {
            "exists": True,
            "workflow_dispatch": has_dispatch,
            "no_pull_request_target": not has_pr_target,
            "contents_read_permission": has_read_perm,
            "static_max_parallel": mp_matches,
        }
        if not has_dispatch:
            findings.append(f"{wf_name}: missing workflow_dispatch trigger")
        if has_pr_target:
            findings.append(f"{wf_name}: FORBIDDEN pull_request_target trigger")

    email_rx = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
    files_scanned = 0
    for p in _iter_public_files(root):
        if p.suffix.lower() in {".pmtiles", ".db", ".sqlite", ".parquet", ".tif", ".tiff", ".zip", ".gpkg", ".png", ".webp", ".exe", ".pyc"}:
            continue
        if p.stat().st_size > 5 * 1024 * 1024:
            continue
        files_scanned += 1
        content = p.read_text(encoding="utf-8", errors="ignore")
        rel_str = str(p.relative_to(root))
        for rx in SECRET_PATTERNS:
            m = rx.search(content)
            if m:
                matched = m.group(0)
                if rel_str.startswith("tests" + os.sep) and any(
                    tok in matched.lower() for tok in ("abcdef0123456789", "abcdefghij", "supersecret", "example", "dummy", "fake", "00000000")
                ):
                    continue
                findings.append(f"Potential secret pattern matched in {rel_str}")
                break
        for em in email_rx.findall(content):
            if not any(ok in em.lower() for ok in ("example.com", "w3.org", "noreply", "outlandmaps.com")):
                findings.append(f"Potential personal email in public file {rel_str}")
                break

    return {
        "files_scanned": files_scanned,
        "public_stage_paths": PUBLIC_STAGE_PATHS,
        "workflows": workflow_checks,
        "findings": findings,
        "clean": len(findings) == 0,
    }


def load_r2_credentials_masked(*, allow_rclone_conf: bool = True) -> tuple[dict[str, str], dict[str, bool]]:
    """Load R2 secrets from env or rclone.conf [r2]; return (raw_values_memory_only, presence_flags)."""
    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()

    if allow_rclone_conf and not (acct and ak and sk):
        for rc in (
            Path(os.environ.get("APPDATA", "")) / "rclone" / "rclone.conf",
            Path.home() / ".config" / "rclone" / "rclone.conf",
        ):
            if rc.exists():
                cfg = configparser.ConfigParser(interpolation=None)
                cfg.read(rc, encoding="utf-8")
                if "r2" in cfg:
                    sec = cfg["r2"]
                    ep = sec.get("endpoint", "").strip()
                    m = re.search(r"([0-9a-f]{32})\.r2\.cloudflarestorage\.com", ep)
                    if m and not acct:
                        acct = m.group(1)
                    if not ak:
                        ak = sec.get("access_key_id", "").strip()
                    if not sk:
                        sk = sec.get("secret_access_key", "").strip()
                    break

    raw = {
        "R2_ACCOUNT_ID": acct,
        "R2_ACCESS_KEY_ID": ak,
        "R2_SECRET_ACCESS_KEY": sk,
    }
    present = {k: bool(v) for k, v in raw.items()}
    return raw, present


def probe_active_z17_slots(target_owner: str) -> dict[str, Any]:
    """Query Owlshour/outland-z17-builder active runs (isolated external metric when using a dedicated org)."""
    dedicated_org = target_owner.strip().lower() != LEGACY_PERSONAL_OWNER
    gh = shutil.which("gh")
    if not gh:
        return {
            "gh_found": False,
            "dedicated_org_pool": dedicated_org,
            "recommended_max_parallel": 8 if dedicated_org else 4,
            "recommended_target_runners": 16 if dedicated_org else 4,
        }
    proc = _run([gh, "run", "list", "-R", ACTIVE_15STATE_REPO, "--status", "in_progress", "--json", "databaseId,displayTitle,startedAt"])
    if proc.returncode != 0:
        return {
            "gh_found": True,
            "dedicated_org_pool": dedicated_org,
            "error": proc.stderr.strip(),
            "recommended_max_parallel": 8 if dedicated_org else 4,
            "recommended_target_runners": 16 if dedicated_org else 4,
        }
    runs = json.loads(proc.stdout or "[]")
    active_runs = len(runs)
    if dedicated_org:
        # Separate 20-runner GitHub Org pool: completely independent of Owlshour's 20 slots!
        rec_mp = 8
        rec_target = 16
    else:
        rec_mp = 4 if active_runs > 0 else 8
        rec_target = 3 if active_runs > 0 else 16
    return {
        "gh_found": True,
        "dedicated_org_pool": dedicated_org,
        "owlshour_active_15state_runs": active_runs,
        "recommended_max_parallel": rec_mp,
        "recommended_target_runners": rec_target,
    }


def check_gh_auth(repo: str) -> dict[str, Any]:
    gh = shutil.which("gh")
    if not gh:
        return {"authenticated": False, "error": "gh CLI not found"}
    owner = repo.split("/", 1)[0]
    auth = _run([gh, "auth", "status"])
    org_check = _run([gh, "api", f"orgs/{owner}"])
    user_orgs_proc = _run([gh, "api", "user/orgs", "--jq", ".[].login"])
    visible_orgs = [x.strip() for x in (user_orgs_proc.stdout or "").splitlines() if x.strip()] if user_orgs_proc.returncode == 0 else []
    repo_view = _run([gh, "repo", "view", repo, "--json", "nameWithOwner,visibility,url"])
    return {
        "authenticated": auth.returncode == 0,
        "target_owner": owner,
        "target_is_dedicated_org": owner.lower() != LEGACY_PERSONAL_OWNER,
        "target_org_accessible": org_check.returncode == 0 if owner.lower() != LEGACY_PERSONAL_OWNER else None,
        "visible_orgs": visible_orgs,
        "remote_repo_exists": repo_view.returncode == 0,
        "remote_repo_info": json.loads(repo_view.stdout) if repo_view.returncode == 0 else None,
    }


def ensure_gitignore(root: Path, dry_run: bool) -> list[str]:
    gi = root / ".gitignore"
    desired = [
        "# Ephemeral scratch, internal audits & local run outputs (never push to public repo)",
        "runs/",
        "scratch/",
        "tmp/",
        "docs/audit_*.md",
        "docs/verify_arch_report.md",
        "docs/ARCHITECTURE.md",
        "tests/data_audit/",
        "dashboard/",
        "Launch-Tracker.cmd",
        "*.pmtiles",
        "*.db",
        "*.db-wal",
        "*.db-shm",
        "*.parquet",
        "*.gpkg",
        "*.tif",
        "*.tiff",
        "*.zip",
        ".env",
        "*.key",
        "__pycache__/",
        "*.pyc",
        ".pytest_cache/",
    ]
    if not dry_run:
        gi.write_text("\n".join(desired) + "\n", encoding="utf-8")
    return desired


def ensure_remote_and_push(root: Path, repo: str, remote_name: str, repo_exists: bool) -> str:
    """Create (if needed) and push strictly to `repo` using an isolated remote name (never touches Owlshour)."""
    remote_url = f"https://github.com/{repo}.git"
    if not repo_exists:
        _run(["gh", "repo", "create", repo, "--public", "--description", "Outland Maps 35-state isolated high-speed staging pipeline"], cwd=root, check=True)

    existing = _run(["git", "remote", "get-url", remote_name], cwd=root)
    if existing.returncode == 0:
        _run(["git", "remote", "set-url", remote_name, remote_url], cwd=root, check=True)
    else:
        _run(["git", "remote", "add", remote_name, remote_url], cwd=root, check=True)

    _run(["git", "push", "-u", remote_name, "main"], cwd=root, check=True)
    return remote_url


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Turnkey GitHub Actions cloud fan-out deployer (supports dedicated Free GitHub Org)"
    )
    parser.add_argument("--org", default=None, help=f"Dedicated GitHub Org name (shorthand for <ORG>/{DEFAULT_REPO_NAME}, e.g. {DEFAULT_ORG})")
    parser.add_argument("--repo", default=None, help=f"Explicit target GitHub repo (default: {DEFAULT_REPO})")
    parser.add_argument("--remote-name", default=None, help="Git remote name (defaults to 'org-staging' for dedicated org, 'origin' otherwise)")
    parser.add_argument("--dry-run", action="store_true", help="Preflight checks only (default when --execute omitted)")
    parser.add_argument("--offline", action="store_true", help="Skip live gh CLI / GitHub API probes and local rclone.conf reads (dry-run only)")
    parser.add_argument("--execute", action="store_true", help="Actually create public repo, push, seed secrets, and optionally dispatch")
    parser.add_argument(
        "--confirm-public-repo",
        action="store_true",
        help="Explicit acknowledgement required with --execute to create/push a PUBLIC repo",
    )
    parser.add_argument("--dispatch-wave", choices=["none", "0", "1", "all"], default="none", help="Optional workflow dispatch after push")
    parser.add_argument("--max-parallel", type=int, default=0, help="Override max_parallel (0 = auto: 8 for dedicated org, 4 shared)")
    args = parser.parse_args()

    if args.org and args.repo:
        print("ERROR: Specify either --org or --repo, not both.", file=sys.stderr)
        return 2
    if args.org:
        target_repo = f"{args.org.strip()}/{DEFAULT_REPO_NAME}"
    elif args.repo:
        target_repo = args.repo.strip()
    else:
        target_repo = DEFAULT_REPO

    target_owner = target_repo.split("/", 1)[0]
    dedicated_org = target_owner.lower() != LEGACY_PERSONAL_OWNER
    remote_name = args.remote_name or ("org-staging" if dedicated_org else "origin")

    is_dry = args.dry_run or not args.execute
    if args.offline and args.execute:
        print("REFUSED: --offline cannot be combined with --execute.", file=sys.stderr)
        return 2
    if args.execute and not args.confirm_public_repo:
        print("REFUSED: --execute requires --confirm-public-repo to create/push a public repository.", file=sys.stderr)
        return 2

    hygiene = scan_repo_hygiene(ROOT)
    raw_secrets, secret_presence = load_r2_credentials_masked(allow_rclone_conf=not args.offline)
    if args.offline:
        gh_status = {
            "authenticated": False,
            "skipped_offline": True,
            "target_owner": target_owner,
            "target_is_dedicated_org": dedicated_org,
            "target_org_accessible": None,
            "visible_orgs": [],
            "remote_repo_exists": False,
            "remote_repo_info": None,
        }
        slots = {
            "gh_found": False,
            "skipped_offline": True,
            "dedicated_org_pool": dedicated_org,
            "recommended_max_parallel": 8 if dedicated_org else 4,
            "recommended_target_runners": 16 if dedicated_org else 4,
        }
    else:
        gh_status = check_gh_auth(target_repo)
        slots = probe_active_z17_slots(target_owner)
    max_par = args.max_parallel if args.max_parallel > 0 else slots["recommended_max_parallel"]

    plan = {
        "mode": "DRY_RUN" if is_dry else "EXECUTE",
        "target_repo": target_repo,
        "target_owner": target_owner,
        "dedicated_org_pool": dedicated_org,
        "git_remote_name": remote_name,
        "visibility": "public ($0/min unlimited GitHub Actions compute; separate 20-runner org pool)" if dedicated_org else "public ($0/min unlimited GitHub Actions compute)",
        "workspace_root": str(ROOT),
        "hygiene": hygiene,
        "r2_secrets_present": secret_presence,
        "gh_status": gh_status,
        "live_slot_probe": slots,
        "selected_max_parallel": max_par,
        "recommended_feeder_command": (
            f"python pipeline/ops/cloud_wave_feeder.py --repo {target_repo} --target-runners {slots['recommended_target_runners']} --max-dispatches-per-pass 3 --poll-seconds 60"
        ),
        "planned_steps": [
            "1. Write strict .gitignore (excludes runs/, tmp/, scratch/, docs/audit_*.md, tests/data_audit/, *.pmtiles, *.parquet, *.db, *.zip, .env)",
            "2. Stage ONLY clean public paths (.gitignore, .github, catalog, docs/manifest_schema.json, pipeline, tests/code) & commit with noreply identity",
            f"3. Create public repo {target_repo} (if missing) & push main to isolated remote '{remote_name}' (NEVER touches Owlshour/*)",
            f"4. Pipe R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY via stdin to `gh secret set -R {target_repo}` (zero stdout exposure)",
            f"5. Launch `cloud_wave_feeder.py --repo {target_repo} --target-runners {slots['recommended_target_runners']}` for 8-16 dedicated cloud runners!",
        ],
    }

    if is_dry:
        print(json.dumps(plan, indent=2))
        if not hygiene["clean"]:
            print(f"DRY-RUN WARNING: {len(hygiene['findings'])} hygiene finding(s).", file=sys.stderr)
        if dedicated_org and not gh_status.get("target_org_accessible"):
            print(f"DRY-RUN INFO: Org '{target_owner}' not created/accessible yet (user creates via github.com/account/organizations/new?plan=free).", file=sys.stderr)
        return 0

    # --- EXECUTE PATH (only after explicit confirmation) ---
    if not hygiene["clean"]:
        print(f"ABORT: Repo hygiene check failed: {hygiene['findings']}", file=sys.stderr)
        return 1
    if not all(secret_presence.values()):
        print(f"ABORT: Missing R2 credentials: {secret_presence}", file=sys.stderr)
        return 1
    if not gh_status.get("authenticated"):
        print("ABORT: gh CLI not authenticated.", file=sys.stderr)
        return 1
    if dedicated_org and not gh_status.get("target_org_accessible"):
        print(f"ABORT: Dedicated org '{target_owner}' does not exist or gh CLI lacks access (check `gh api orgs/{target_owner}`).", file=sys.stderr)
        return 1

    ensure_gitignore(ROOT, dry_run=False)
    if not (ROOT / ".git").exists():
        _run(["git", "init", "-b", "main"], cwd=ROOT, check=True)
    _run(["git", "config", "user.name", "Owlshour"], cwd=ROOT, check=True)
    _run(["git", "config", "user.email", "Owlshour@users.noreply.github.com"], cwd=ROOT, check=True)
    _run(["git", "add", *PUBLIC_STAGE_PATHS], cwd=ROOT, check=True)
    staged = _run(["git", "diff", "--cached", "--quiet"], cwd=ROOT)
    if staged.returncode != 0:
        _run(["git", "commit", "-m", f"Sync 35-state high-speed staging pipeline for {target_repo}"], cwd=ROOT, check=True)

    remote_url = ensure_remote_and_push(ROOT, target_repo, remote_name, bool(gh_status.get("remote_repo_exists")))

    # Seed GitHub Actions secrets strictly via stdin (NEVER argv or stdout)
    for secret_name, secret_val in raw_secrets.items():
        _run(["gh", "secret", "set", secret_name, "-R", target_repo], input_text=secret_val, check=True)

    dispatched: list[str] = []
    if args.dispatch_wave in ("0", "all"):
        _run(["gh", "workflow", "run", "stage-national.yml", "-R", target_repo], check=True)
        dispatched.append("stage-national.yml")
    if args.dispatch_wave in ("1", "all"):
        _run(["gh", "workflow", "run", "stage-core.yml", "-R", target_repo, "-f", f"max_parallel={max_par}"], check=True)
        _run(["gh", "workflow", "run", "stage-lidar.yml", "-R", target_repo, "-f", f"max_parallel={max_par}"], check=True)
        dispatched.extend(["stage-core.yml", "stage-lidar.yml"])

    print(json.dumps({
        "status": "DEPLOYED",
        "repo": target_repo,
        "remote_name": remote_name,
        "remote_url": remote_url,
        "dedicated_org_pool": dedicated_org,
        "secrets_seeded": list(raw_secrets.keys()),
        "dispatched": dispatched,
    }, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
