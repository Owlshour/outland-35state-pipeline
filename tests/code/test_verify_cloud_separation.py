"""Independent Cloud Fan-Out & Strict Separation Verifier (`verify-code`, Phase 2 Gate B).

Audits `Owlshour/outland-35state-pipeline` after Gate B approval:
  1. Remote GitHub repo tree hygiene: zero secrets/credentials, zero `runs/`, zero binary data artifacts.
  2. Remote `.github/workflows/stage-*.yml` fetched verbatim from GitHub: `workflow_dispatch`-only,
     `permissions: contents: read`, strict `outland-35state-staging` isolation, zero hardcoded secrets.
  3. GitHub Actions secrets/variables scope: staging-only names, zero prod-bucket overrides.
  4. Runner headroom & zero-interference check across `Owlshour/outland-z17-builder`,
     `Owlshour/MontanaFree`, `Owlshour/OutlandMaps-CrossPlatform`, and `Owlshour/outland-35state-pipeline`.
  5. Green (`conclusion=success`) `ubuntu-latest` cloud runs + public log secret/SAS leak audit.
  6. Local repo full safety audit (`pipeline/` + `.github/` = 0 errors, 0 warnings) and `C:` free space.

NEVER prints or logs raw credential values. Writes ONLY inside `tests/code/` (or temp dirs).
"""

from __future__ import annotations

import base64
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.code import validators  # noqa: E402

NEW_REPO = "Owlshour/outland-35state-pipeline"
EXISTING_REPOS = (
    "Owlshour/outland-z17-builder",
    "Owlshour/MontanaFree",
    "Owlshour/OutlandMaps-CrossPlatform",
)
FORBIDDEN_TREE_PREFIXES = ("runs/", "tmp/", ".venv/", "venv/")
FORBIDDEN_TREE_EXTENSIONS = (
    ".pmtiles",
    ".mbtiles",
    ".parquet",
    ".db",
    ".sqlite",
    ".gpkg",
    ".tif",
    ".tiff",
    ".geojsonl",
    ".zip",
    ".gz",
    ".tar",
    ".pem",
    ".key",
    ".p12",
    ".pfx",
    ".env",
    ".conf",
)
FORBIDDEN_TREE_NAMES = {
    ".env",
    ".env.local",
    ".env.prod",
    "rclone.conf",
    "id_rsa",
    "id_ed25519",
    "credentials.json",
    "secrets.json",
}
PROD_15_BUCKET_RE = re.compile(
    r"outland-(?:mt|id|wy|co|nm|ut|wi|az|nv|sd|ia|in|oh|fl|va)-packs",
    re.IGNORECASE,
)
RAW_SECRET_LOG_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("Azure SAS sig=", re.compile(r"[?&]sig=[A-Za-z0-9%+/=_-]{16,}")),
    ("AWS Access Key", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("GitHub PAT", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b")),
    ("Private Key PEM", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
)


def _gh_json(args: list[str], *, check: bool = True) -> Any:
    proc = subprocess.run(
        ["gh", *args],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=45,
    )
    if check and proc.returncode != 0:
        raise RuntimeError(f"`gh {' '.join(args)}` failed (rc={proc.returncode}): {proc.stderr.strip()}")
    if proc.returncode != 0:
        return None
    txt = proc.stdout.strip()
    return json.loads(txt) if txt else None


def _gh_text(args: list[str], *, timeout: int = 60) -> tuple[int, str, str]:
    proc = subprocess.run(
        ["gh", *args],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )
    return proc.returncode, proc.stdout, proc.stderr


class TestCloudRepoSeparationAndHygiene(unittest.TestCase):
    def test_01_local_full_safety_and_disk_floor(self) -> None:
        p_res = validators.scan_directory_safety(REPO_ROOT / "pipeline")
        self.assertTrue(p_res.ok, f"pipeline/ safety errors: {p_res.errors}")
        self.assertEqual(p_res.warnings, [], f"pipeline/ safety warnings: {p_res.warnings}")

        w_res = validators.scan_directory_safety(REPO_ROOT / ".github")
        self.assertTrue(w_res.ok, f".github/ safety errors: {w_res.errors}")
        self.assertEqual(w_res.warnings, [], f".github/ safety warnings: {w_res.warnings}")

        usage = shutil.disk_usage("C:\\" if os.name == "nt" else "/")
        free_gib = usage.free / (1024**3)
        self.assertGreaterEqual(free_gib, 15.0, f"Local C: free space {free_gib:.2f} GiB < 15.0 GiB hard floor!")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_02_remote_repo_exists_and_tree_is_clean(self) -> None:
        repo = _gh_json(["repo", "view", NEW_REPO, "--json", "name,owner,isPrivate,defaultBranchRef,url"])
        self.assertIsNotNone(repo)
        self.assertEqual(repo["name"], "outland-35state-pipeline")
        branch = (repo.get("defaultBranchRef") or {}).get("name") or "main"

        tree_resp = _gh_json(["api", f"repos/{NEW_REPO}/git/trees/{branch}?recursive=1"])
        self.assertFalse(tree_resp.get("truncated", False), "Remote repo tree unexpectedly truncated")
        blobs = [item for item in (tree_resp.get("tree") or []) if item.get("type") == "blob"]
        paths = [str(item["path"]) for item in blobs]
        self.assertGreater(len(paths), 20, f"Unexpectedly few files committed to {NEW_REPO}: {len(paths)}")

        bad_files: list[str] = []
        oversized_files: list[str] = []
        for item in blobs:
            p = str(item["path"])
            low = p.lower()
            base = low.rsplit("/", 1)[-1]
            size = int(item.get("size") or 0)
            if any(low.startswith(pref) for pref in FORBIDDEN_TREE_PREFIXES):
                bad_files.append(f"forbidden prefix: {p}")
            if base in FORBIDDEN_TREE_NAMES or base.startswith(".env."):
                bad_files.append(f"forbidden credential file: {p}")
            if any(low.endswith(ext) for ext in FORBIDDEN_TREE_EXTENSIONS):
                bad_files.append(f"forbidden binary/data ext: {p}")
            if size > 5 * 1024 * 1024:
                oversized_files.append(f"{p} ({size:,} B)")

        self.assertEqual(bad_files, [], f"Hygiene violations in remote {NEW_REPO}: {bad_files}")
        self.assertEqual(oversized_files, [], f"Oversized files committed to remote {NEW_REPO}: {oversized_files}")

        # Required workflows must be live on remote
        expected_wfs = {
            ".github/workflows/stage-national.yml",
            ".github/workflows/stage-core.yml",
            ".github/workflows/stage-lidar.yml",
            ".github/workflows/stage-sat.yml",
        }
        missing_wfs = expected_wfs - set(paths)
        self.assertEqual(missing_wfs, set(), f"Missing remote workflows: {missing_wfs}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_03_remote_workflows_live_validation(self) -> None:
        from ruamel.yaml import YAML

        wfs = (
            ".github/workflows/stage-national.yml",
            ".github/workflows/stage-core.yml",
            ".github/workflows/stage-lidar.yml",
            ".github/workflows/stage-sat.yml",
        )
        yaml = YAML(typ="safe")
        with tempfile.TemporaryDirectory(prefix="verify_remote_wfs_") as td:
            td_path = Path(td)
            for wf in wfs:
                data = _gh_json(["api", f"repos/{NEW_REPO}/contents/{wf}"])
                raw = base64.b64decode(data["content"]).decode("utf-8")
                local_copy = td_path / Path(wf).name
                local_copy.write_text(raw, encoding="utf-8")

                v_wf = validators.validate_gha_workflow(local_copy)
                self.assertTrue(v_wf.ok, f"Remote {wf} failed GHA workflow validation: {v_wf.errors}")
                # Ensure zero references to any of the 15 prod buckets
                self.assertIsNone(
                    PROD_15_BUCKET_RE.search(raw),
                    f"Remote {wf} references a 15-state production bucket!",
                )
                # Ensure static integer max-parallel matches dedicated-pool workflow limits and pinned ubuntu-24.04
                expected_mp_caps = {
                    ".github/workflows/stage-national.yml": {},
                    ".github/workflows/stage-core.yml": {"stage-core": 8},
                    ".github/workflows/stage-lidar.yml": {"stage-lidar-base": 8, "stage-lidar": 12},
                    ".github/workflows/stage-sat.yml": {"stage-sat-part": 20},
                }
                wf_caps = expected_mp_caps.get(wf, {})
                doc = yaml.load(raw)
                for jname, jbody in (doc.get("jobs") or {}).items():
                    if not isinstance(jbody, dict):
                        continue
                    self.assertEqual(
                        jbody.get("runs-on"),
                        "ubuntu-24.04",
                        f"Remote {wf} job {jname} expected runs-on: ubuntu-24.04, got {jbody.get('runs-on')!r}",
                    )
                    strat = jbody.get("strategy")
                    if isinstance(strat, dict) and "max-parallel" in strat:
                        mp = strat["max-parallel"]
                        self.assertIsInstance(
                            mp,
                            int,
                            f"Remote {wf} job {jname} strategy.max-parallel must be static int, got {mp!r}",
                        )
                        cap = wf_caps.get(jname, 20)
                        self.assertGreaterEqual(mp, 1, f"Remote {wf} job {jname} max-parallel={mp} < 1")
                        self.assertLessEqual(mp, cap, f"Remote {wf} job {jname} max-parallel={mp} > {cap}")

            v_safe = validators.scan_directory_safety(td_path)
            self.assertTrue(v_safe.ok, f"Remote workflows failed safety scan: {v_safe.errors}")
            self.assertEqual(v_safe.warnings, [], f"Remote workflows safety warnings: {v_safe.warnings}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_04_secrets_and_variables_isolation(self) -> None:
        secrets = _gh_json(["secret", "list", "-R", NEW_REPO, "--json", "name"]) or []
        names = {str(s["name"]) for s in secrets}
        for req in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
            self.assertIn(req, names, f"Missing required Actions secret {req} on {NEW_REPO}")

        forbidden_secret_substrings = ("PROD", "WORKER", "OUTLAND_MT", "OUTLAND_CO", "OUTLAND_WY", "PACKS")
        for n in names:
            up = n.upper()
            for bad in forbidden_secret_substrings:
                self.assertNotIn(bad, up, f"Suspicious prod-scoped secret {n!r} on {NEW_REPO}")

        vars_list = _gh_json(["variable", "list", "-R", NEW_REPO, "--json", "name,value"], check=False) or []
        for v in vars_list:
            vn = str(v.get("name", ""))
            vv = str(v.get("value", ""))
            if "BUCKET" in vn.upper():
                self.assertEqual(
                    vv,
                    "outland-35state-staging",
                    f"Variable {vn} must strictly equal 'outland-35state-staging', got {vv!r}",
                )
            self.assertIsNone(PROD_15_BUCKET_RE.search(vv), f"Variable {vn} references a prod bucket!")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_05_runner_headroom_and_zero_interference(self) -> None:
        # Count active (in_progress + queued) jobs across ALL existing repos + new repo!
        active_by_repo: dict[str, int] = {}
        new_active_jobs = 0
        existing_active_jobs = 0

        for repo in (*EXISTING_REPOS, NEW_REPO):
            runs = _gh_json(
                ["run", "list", "-R", repo, "--limit", "30", "--json", "databaseId,status,conclusion,workflowName"],
                check=False,
            ) or []
            active_runs = [r for r in runs if r.get("status") in ("in_progress", "queued", "waiting", "pending")]
            # Count active jobs inside active runs (accurate for matrix fan-outs!)
            job_cnt = 0
            for r in active_runs:
                rid = r["databaseId"]
                jdata = _gh_json(["api", f"repos/{repo}/actions/runs/{rid}/jobs?per_page=100"], check=False) or {}
                jobs = jdata.get("jobs") or []
                job_cnt += sum(1 for j in jobs if j.get("status") in ("in_progress", "queued", "waiting", "pending"))
            active_by_repo[repo] = job_cnt
            if repo == NEW_REPO:
                new_active_jobs = job_cnt
            else:
                existing_active_jobs += job_cnt

        # If existing repos have active jobs, new repo must stay strictly conservative (never starve existing 15-state pool!)
        total_active = new_active_jobs + existing_active_jobs
        if existing_active_jobs > 0:
            self.assertLessEqual(
                total_active,
                20,
                f"Runner pool oversubscribed while existing repos active! active_by_repo={active_by_repo}",
            )
            self.assertLessEqual(
                new_active_jobs,
                8,
                f"New 35-state repo running too many concurrent jobs ({new_active_jobs}) while existing repos "
                f"have {existing_active_jobs} active jobs! active_by_repo={active_by_repo}",
            )

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_06_green_ubuntu_runs_and_public_log_secret_audit(self) -> None:
        runs = _gh_json(
            ["run", "list", "-R", NEW_REPO, "--limit", "30", "--json", "databaseId,status,conclusion,workflowName,url"],
        ) or []
        succeeded = [r for r in runs if r.get("conclusion") == "success"]
        self.assertGreaterEqual(
            len(succeeded),
            1,
            f"Expected at least 1 green (conclusion=success) ubuntu-latest run on {NEW_REPO}; found runs={runs[:10]}",
        )

        # Audit public logs of up to 3 recent completed runs for ZERO leaked secrets or SAS tokens!
        completed = [r for r in runs if r.get("status") == "completed"][:3]
        leaks: list[str] = []
        for r in completed:
            rid = str(r["databaseId"])
            rc, out, _ = _gh_text(["run", "view", rid, "-R", NEW_REPO, "--log"], timeout=90)
            if rc != 0 or not out:
                continue
            for label, pat in RAW_SECRET_LOG_PATTERNS:
                if pat.search(out):
                    leaks.append(f"run {rid} ({r.get('workflowName')}): matched {label}")
            # Also verify zero prod-15 bucket write URLs in logs
            if PROD_15_BUCKET_RE.search(out):
                leaks.append(f"run {rid} ({r.get('workflowName')}): referenced prod-15 bucket name")

        self.assertEqual(leaks, [], f"Public GitHub Actions log secret/isolation leaks detected: {leaks}")

    def test_07_cloud_wave_feeder_static_max_parallel_guard(self) -> None:
        """Verify cloud_wave_feeder.py accounts for static max-parallel: 4 in GHA workflows!

        Because GHA ignores inputs.max_parallel and runs up to 4 concurrent matrix jobs per
        workflow, dispatching a 4-state stage-core batch OR a multi-shard stage-lidar/stage-sat
        workflow when spare < 4 would oversubscribe the 20-slot pool while outland-z17-builder
        is active.
        """
        src = (REPO_ROOT / "pipeline" / "ops" / "cloud_wave_feeder.py").read_text(encoding="utf-8")
        # 1) Core batch size must be bounded by `spare` (not blindly min(4, len(avail_core)))!
        self.assertNotIn(
            "batch_sz = min(4, len(avail_core))",
            src,
            "HEADROOM OVERSHOOT BUG in cloud_wave_feeder.py:268: stage-core.yml has static "
            "max-parallel: 4 (ignores inputs.max_parallel), so batch_sz = min(4, len(avail_core)) "
            "launches 4 simultaneous runners even when spare == 2, eating reserved headroom!",
        )
        # 2) LiDAR & Sat workflows (static max-parallel: 4) must NOT dispatch multi-job matrices when spare < 4
        #    while existing repos are active (or must deduct actual worst-case matrix concurrency, not fake mp=2)!
        lidar_block = src[src.find("# 3. Feed Wave 1C LiDAR"):src.find("# 4. Feed Waves 2-3")]
        self.assertNotIn(
            'if pending["lidar"] and spare >= 2',
            lidar_block,
            "HEADROOM OVERSHOOT BUG in cloud_wave_feeder.py:287: stage-lidar.yml has static "
            "max-parallel: 4 (ignores inputs.max_parallel), so dispatching 2 states when spare == 2 "
            "can launch 4 concurrent z7 block runners and starve outland-z17-builder!",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
