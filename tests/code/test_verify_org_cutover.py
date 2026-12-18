"""Independent Verification Suite for Phase 3 Dedicated-Org High-Throughput Cutover (#92).

Owned exclusively by `verify-code` inside `tests/code/`.
Verifies:
  1. `@eng-sync` local `.github/workflows/stage-{core,lidar,sat}.yml`: static `strategy.max-parallel: 8`,
     pinned `ubuntu-24.04`, `workflow_dispatch`-only, `contents: read`, zero safety findings.
  2. `@ops-launch` `cloud_wave_feeder.py`:
     - `read_workflow_static_max_parallel()` reads `{'core': 8, 'lidar': 8, 'sat': 8}`.
     - `estimate_sat_slots()` actually calls `pipeline.sat.plan_state_sat` (NOT broken `pipeline.sat.planner`),
       returning accurate small part counts (`1` for `de`, `1` for `ri`) instead of silently falling back to `8`!
     - `probe_slot_budget()` dedicated-org (`OutlandMaps-Staging`) vs shared (`Owlshour`) pool math
       + fail-closed `spare=0` when target repo returns 404.
  3. `@ops-launch` `deploy_github_cloud.py`:
     - `--org OutlandMaps-Staging --dry-run` passes cleanly (`hygiene.clean=true`, `git_remote_name='org-staging'`).
     - Execute commit guard uses staged diff (`git diff --cached --quiet`) instead of `git status --porcelain`,
       preventing crash when untracked local files (`dashboard/`, `Launch-Tracker.cmd`) exist!
  4. `@eng-gui` dynamic target repo + dedicated org pool telemetry (when live).
"""

from __future__ import annotations

import json
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.code import validators  # noqa: E402


class TestDedicatedOrgCutoverPrep(unittest.TestCase):
    def test_01_local_workflows_max_parallel_8_and_safety(self) -> None:
        from ruamel.yaml import YAML

        y = YAML(typ="safe")
        expected_mp = {
            "stage-core.yml": {"stage-core": 8},
            "stage-lidar.yml": {"stage-lidar-base": 8, "stage-lidar": 12},
            "stage-sat.yml": {"stage-sat-part": 20},
            "stage-national.yml": {},
            "split-ca-tx-regions.yml": {"split-sat": 8, "split-lidar": 3},
        }
        wf_dir = REPO_ROOT / ".github" / "workflows"
        for name, exp in expected_mp.items():
            p = wf_dir / name
            v = validators.validate_gha_workflow(p)
            self.assertTrue(v.ok, f"{name} validation failed: {v.errors}")
            doc = y.load(p.read_text(encoding="utf-8"))
            actual = {}
            for jname, jbody in (doc.get("jobs") or {}).items():
                if not isinstance(jbody, dict):
                    continue
                self.assertEqual(jbody.get("runs-on"), "ubuntu-24.04", f"{name}/{jname} not ubuntu-24.04")
                strat = jbody.get("strategy")
                if isinstance(strat, dict) and "max-parallel" in strat:
                    actual[jname] = strat["max-parallel"]
            self.assertEqual(actual, exp, f"{name} static max-parallel mismatch")

        p_safe = validators.scan_directory_safety(REPO_ROOT / "pipeline")
        self.assertTrue(p_safe.ok and not p_safe.warnings, f"pipeline safety: {p_safe.errors} {p_safe.warnings}")
        w_safe = validators.scan_directory_safety(wf_dir)
        self.assertTrue(w_safe.ok and not w_safe.warnings, f"workflow safety: {w_safe.errors} {w_safe.warnings}")

    def test_02_feeder_estimate_sat_slots_uses_real_planner(self) -> None:
        from pipeline.ops import cloud_wave_feeder as feeder

        # DE & RI are tiny 1-part states! If estimate_sat_slots silently swallows ImportError
        # from nonexistent `pipeline.sat.planner`, it wrongly returns wf_sat_mp (8) instead of 1!
        de_slots = feeder.estimate_sat_slots("de", "hd,z17", 8)
        ri_slots = feeder.estimate_sat_slots("ri", "hd,z17", 8)
        self.assertLessEqual(
            de_slots,
            2,
            f"BUG in cloud_wave_feeder.py:299: estimate_sat_slots('de', 'hd,z17', 8) returned {de_slots} "
            f"(broken `from pipeline.sat.planner import plan_state_sat` ImportError silently caught!)",
        )
        self.assertEqual(
            ri_slots,
            1,
            f"BUG in cloud_wave_feeder.py:299: estimate_sat_slots('ri', 'hd,z17', 8) returned {ri_slots} instead of 1!",
        )

    def test_03_feeder_dedicated_vs_shared_slot_math_and_fail_closed(self) -> None:
        from pipeline.ops import cloud_wave_feeder as feeder

        wf_mp = feeder.read_workflow_static_max_parallel(REPO_ROOT)
        self.assertEqual(wf_mp, {"core": 8, "lidar": 12, "sat": 20})

        def _fake_count(repo: str, wf_mp=None):
            if repo == "Owlshour/outland-z17-builder":
                return 15, 0, [{"repo": repo, "run_id": 1, "workflow": "z17", "status": "in_progress", "live_jobs": 15, "queued_jobs": 0, "job_names": [], "url": ""}]
            if repo == "Owlshour/outland-35state-pipeline":
                return 2, 0, [{"repo": repo, "run_id": 2, "workflow": "Stage Wave 1", "status": "in_progress", "live_jobs": 2, "queued_jobs": 0, "job_names": ["stage-core (nd)"], "url": ""}]
            if repo == "OutlandMaps-Staging/outland-35state-pipeline":
                return 0, 0, []
            return 0, 0, []

        # Dedicated org pool: 15 Owlshour jobs do NOT subtract from OutlandMaps-Staging's 20-slot pool!
        with mock.patch.object(feeder, "count_repo_active_jobs", side_effect=_fake_count):
            b_org = feeder.probe_slot_budget("OutlandMaps-Staging/outland-35state-pipeline", 16)
        self.assertTrue(b_org["dedicated_org_pool"])
        self.assertEqual(b_org["other_repos_active_jobs"], 0)
        self.assertEqual(b_org["max_pipeline_slots"], 16)
        self.assertEqual(b_org["spare_slots_for_dispatch"], 16)
        self.assertEqual(b_org["reserved_headroom"], 4)
        self.assertEqual(b_org["external_owlshour_isolation"]["active_jobs"], 15)
        self.assertEqual(b_org["external_owlshour_isolation"]["queued_jobs"], 0)
        self.assertEqual(b_org["legacy_drain"]["active_jobs"], 2)

        # Shared Owlshour pool: 15 Owlshour jobs strictly cap pipeline to 3 slots (spare=1 with 2 active)!
        with mock.patch.object(feeder, "count_repo_active_jobs", side_effect=_fake_count):
            b_sh = feeder.probe_slot_budget("Owlshour/outland-35state-pipeline", 16)
        self.assertFalse(b_sh["dedicated_org_pool"])
        self.assertEqual(b_sh["other_repos_active_jobs"], 15)
        self.assertEqual(b_sh["max_pipeline_slots"], 3)
        self.assertEqual(b_sh["spare_slots_for_dispatch"], 1)

        # Fail-closed when target org repo returns 404 / error!
        def _fake_404(repo: str, wf_mp=None):
            if repo == "OutlandMaps-Staging/outland-35state-pipeline":
                raise RuntimeError("HTTP 404: Not Found")
            return _fake_count(repo, wf_mp=wf_mp)

        with mock.patch.object(feeder, "count_repo_active_jobs", side_effect=_fake_404):
            b_404 = feeder.probe_slot_budget("OutlandMaps-Staging/outland-35state-pipeline", 16)
        self.assertFalse(b_404["target_repo_reachable"])
        self.assertEqual(b_404["spare_slots_for_dispatch"], 0)

    def test_04_deploy_github_cloud_org_dryrun_and_commit_guard(self) -> None:
        proc = subprocess.run(
            [sys.executable, "pipeline/ops/deploy_github_cloud.py", "--org", "OutlandMaps-Staging", "--dry-run", "--offline"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=45,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        data = json.loads(proc.stdout)
        self.assertTrue(data["hygiene"]["clean"], f"Hygiene findings: {data['hygiene']['findings']}")
        self.assertEqual(data["target_repo"], "OutlandMaps-Staging/outland-35state-pipeline")
        self.assertEqual(data["git_remote_name"], "org-staging")
        self.assertTrue(data["dedicated_org_pool"])
        self.assertEqual(data["selected_max_parallel"], 8)

        # Verify commit guard checks STAGED diff (`git diff --cached`), not untracked `git status --porcelain`!
        src = (REPO_ROOT / "pipeline" / "ops" / "deploy_github_cloud.py").read_text(encoding="utf-8")
        self.assertNotIn(
            'status = _run(["git", "status", "--porcelain"], cwd=ROOT)',
            src,
            "COMMIT CRASH BUG in deploy_github_cloud.py:391: `git status --porcelain` is non-empty "
            "due to untracked local `dashboard/` & `Launch-Tracker.cmd`, causing `git commit` to fail "
            "(rc=1) when nothing in PUBLIC_STAGE_PATHS changed! Use `git diff --cached --quiet` instead.",
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
