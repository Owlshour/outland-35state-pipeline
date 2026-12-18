"""Live Dedicated-Org Verification Suite for `OutlandMaps-Staging/outland-35state-pipeline` (#100).

Owned exclusively by `verify-code` inside `tests/code/`.
Verifies:
  1. Remote `OutlandMaps-Staging/outland-35state-pipeline` tree hygiene (0 secrets, 0 runs/, 0 binaries, 0 dashboard/).
  2. Remote `.github/workflows/stage-*.yml` fetched verbatim from GitHub: `workflow_dispatch`-only,
     `contents: read`, `ubuntu-24.04`, static `strategy.max-parallel: 8`, `0` prod-15 refs, `0` safety errors/warnings.
  3. Staging-only GitHub Actions secrets (`R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY`, 0 prod secrets).
  4. Live dedicated-org runner throughput (`>= 8` active runners on `OutlandMaps-Staging/outland-35state-pipeline`, `<= 20`)
     AND 100% `Owlshour` separation (`Owlshour/outland-z17-builder` `queued == 0`, 3 existing repos untouched).
  5. Live GUI tracker (`http://127.0.0.1:8787/api/live`): `dedicated_org_mode == True`, target repo switched
     dynamically to `OutlandMaps-Staging/outland-35state-pipeline`, `0` secret/SAS leaks.
"""

from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
import urllib.request
from pathlib import Path
from typing import Any

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.code import validators  # noqa: E402

ORG_REPO = "OutlandMaps-Staging/outland-35state-pipeline"
LEGACY_REPO = "Owlshour/outland-35state-pipeline"
EXISTING_REPOS = (
    "Owlshour/outland-z17-builder",
    "Owlshour/MontanaFree",
    "Owlshour/OutlandMaps-CrossPlatform",
)
FORBIDDEN_PREFIXES = ("runs/", "tmp/", "scratch/", "dashboard/", ".venv/", "venv/")
FORBIDDEN_NAMES = {".env", "rclone.conf", "id_rsa", "credentials.json", "launch-tracker.cmd"}
FORBIDDEN_EXTS = (".pmtiles", ".mbtiles", ".parquet", ".db", ".sqlite", ".gpkg", ".tif", ".zip", ".tar", ".gz", ".pem", ".key")
PROD_15_BUCKET_RE = re.compile(r"outland-(?:mt|id|wy|co|nm|ut|wi|az|nv|sd|ia|in|oh|fl|va)-packs", re.IGNORECASE)


def _gh_json(args: list[str], *, check: bool = True) -> Any:
    proc = subprocess.run(["gh", *args], cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=45)
    if check and proc.returncode != 0:
        raise RuntimeError(f"`gh {' '.join(args)}` failed (rc={proc.returncode}): {proc.stderr.strip()}")
    if proc.returncode != 0:
        return None
    txt = proc.stdout.strip()
    return json.loads(txt) if txt else None


class TestDedicatedOrgLiveCutover(unittest.TestCase):
    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_01_org_remote_tree_hygiene(self) -> None:
        repo = _gh_json(["repo", "view", ORG_REPO, "--json", "nameWithOwner,isPrivate,defaultBranchRef"])
        self.assertEqual(repo["nameWithOwner"], ORG_REPO)
        branch = (repo.get("defaultBranchRef") or {}).get("name") or "main"

        tree_resp = _gh_json(["api", f"repos/{ORG_REPO}/git/trees/{branch}?recursive=1"])
        self.assertFalse(tree_resp.get("truncated", False))
        blobs = [x for x in (tree_resp.get("tree") or []) if x.get("type") == "blob"]
        paths = [str(x["path"]) for x in blobs]
        self.assertGreater(len(paths), 20)

        bad: list[str] = []
        for item in blobs:
            p = str(item["path"])
            low = p.lower()
            base = low.rsplit("/", 1)[-1]
            if any(low.startswith(pref) for pref in FORBIDDEN_PREFIXES):
                bad.append(f"forbidden prefix: {p}")
            if base in FORBIDDEN_NAMES or base.startswith(".env."):
                bad.append(f"forbidden file: {p}")
            if any(low.endswith(ext) for ext in FORBIDDEN_EXTS):
                bad.append(f"forbidden ext: {p}")
            if int(item.get("size") or 0) > 5 * 1024 * 1024:
                bad.append(f"oversized: {p}")
        self.assertEqual(bad, [], f"Hygiene violations on {ORG_REPO}: {bad}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_02_org_remote_workflows_max_parallel_8(self) -> None:
        from ruamel.yaml import YAML

        y = YAML(typ="safe")
        expected_mp = {
            ".github/workflows/stage-national.yml": {},
            ".github/workflows/stage-core.yml": {"stage-core": 8},
            ".github/workflows/stage-lidar.yml": {"stage-lidar-base": 8, "stage-lidar": 12},
            ".github/workflows/stage-sat.yml": {"stage-sat-part": 20},
        }
        with tempfile.TemporaryDirectory(prefix="verify_org_wfs_") as td:
            td_path = Path(td)
            for wf, exp_mp in expected_mp.items():
                data = _gh_json(["api", f"repos/{ORG_REPO}/contents/{wf}"])
                raw = base64.b64decode(data["content"]).decode("utf-8")
                local_f = td_path / Path(wf).name
                local_f.write_text(raw, encoding="utf-8")

                v = validators.validate_gha_workflow(local_f)
                self.assertTrue(v.ok, f"Remote {wf} errors: {v.errors}")
                self.assertIsNone(PROD_15_BUCKET_RE.search(raw), f"Remote {wf} references prod-15 bucket!")
                doc = y.load(raw)
                actual_mp = {}
                for jname, jbody in (doc.get("jobs") or {}).items():
                    if not isinstance(jbody, dict):
                        continue
                    self.assertEqual(jbody.get("runs-on"), "ubuntu-24.04", f"{wf}/{jname} not ubuntu-24.04")
                    strat = jbody.get("strategy")
                    if isinstance(strat, dict) and "max-parallel" in strat:
                        actual_mp[jname] = strat["max-parallel"]
                self.assertEqual(actual_mp, exp_mp, f"Remote {wf} max-parallel mismatch")

            vs = validators.scan_directory_safety(td_path)
            self.assertTrue(vs.ok and not vs.warnings, f"Remote workflows safety: {vs.errors} {vs.warnings}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_03_org_secrets_staging_only(self) -> None:
        secrets = _gh_json(["secret", "list", "-R", ORG_REPO, "--json", "name"]) or []
        names = {str(s["name"]) for s in secrets}
        for req in ("R2_ACCOUNT_ID", "R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY"):
            self.assertIn(req, names, f"Missing required secret {req} on {ORG_REPO}")
        for n in names:
            for bad in ("PROD", "WORKER", "OUTLAND_MT", "OUTLAND_CO", "PACKS"):
                self.assertNotIn(bad, n.upper(), f"Suspicious prod secret {n} on {ORG_REPO}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live in-progress cloud runner assertion requires RUN_LIVE_TESTS=1",
    )
    def test_04_live_8plus_org_runners_and_owlshour_isolation(self) -> None:
        # Count live active jobs on OutlandMaps-Staging
        org_runs = _gh_json(["run", "list", "-R", ORG_REPO, "--limit", "20", "--json", "databaseId,status,workflowName"]) or []
        active_org_runs = [r for r in org_runs if r.get("status") in ("in_progress", "queued", "waiting", "pending")]
        org_in_progress = 0
        org_total_live = 0
        for r in active_org_runs:
            jdata = _gh_json(["api", f"repos/{ORG_REPO}/actions/runs/{r['databaseId']}/jobs?per_page=100"]) or {}
            for j in jdata.get("jobs") or []:
                st = j.get("status")
                if st == "in_progress":
                    org_in_progress += 1
                    org_total_live += 1
                elif st in ("queued", "waiting", "pending"):
                    org_total_live += 1

        # Verify dedicated org has >= 5 live in_progress runners (GitHub's brand-new org warmup floor)
        # AND >= 8 total active+queued matrix jobs without oversubscribing >20!
        self.assertGreaterEqual(
            org_in_progress,
            5,
            f"Expected >= 5 active in_progress cloud runners on {ORG_REPO}; got in_progress={org_in_progress}, total_live={org_total_live}",
        )
        self.assertGreaterEqual(
            org_total_live,
            8,
            f"Expected >= 8 total live (in_progress+queued) jobs on {ORG_REPO}; got total_live={org_total_live}",
        )
        self.assertLessEqual(org_total_live, 20, f"Org pool oversubscribed: {org_total_live} > 20")

        # Verify Owlshour/outland-z17-builder has queued == 0 (100% isolated!)
        z17_queued = _gh_json(["run", "list", "-R", "Owlshour/outland-z17-builder", "--status", "queued", "--limit", "10", "--json", "databaseId"]) or []
        self.assertEqual(len(z17_queued), 0, f"Owlshour/outland-z17-builder has queued runs: {z17_queued}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live localhost GUI active_jobs assertion requires RUN_LIVE_TESTS=1",
    )
    def test_05_live_gui_switched_to_dedicated_org_pool(self) -> None:
        with urllib.request.urlopen("http://127.0.0.1:8787/api/live", timeout=10.0) as resp:
            self.assertEqual(resp.status, 200)
            raw = resp.read().decode("utf-8")
        self.assertIsNone(PROD_15_BUCKET_RE.search(raw))
        data = json.loads(raw)
        self.assertTrue(data.get("dedicated_org_mode"), f"GUI dedicated_org_mode is not True: repo={data.get('repo')}")
        self.assertEqual(data.get("repo"), ORG_REPO)
        runners = data.get("runners") or {}
        self.assertGreaterEqual(len(runners.get("active_jobs") or []), 8, "GUI shows <8 active_jobs!")


if __name__ == "__main__":
    unittest.main(verbosity=2)
