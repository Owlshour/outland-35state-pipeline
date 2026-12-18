"""Independent Security, Isolation & Live API Verification Suite for `eng-gui` (`dashboard/`).

Owned exclusively by `verify-code` inside `tests/code/`.
Verifies:
  1. Static safety scan across `dashboard/` (0 errors, 0 warnings, zero secrets, zero prod-15 writes).
  2. Strict loopback-only bind enforcement (`0.0.0.0` rejected in `server.py` and `watchdog.py`).
  3. Live server health, watchdog PID alive, and zero secret/SAS leakage across all HTTP endpoints.
  4. Path-traversal protection on `/static/*` and prod-15 state rejection (`404`) on `/api/state/<st>`.
  5. Live `/api/live` payload schema & accuracy (all 35 target states, AK z17 policy flag, Wave 0,
     isolation gauge, `C:` disk floor telemetry, 100% local static assets).
  6. Live `/api/stream` SSE push verification.
"""

from __future__ import annotations

import json
import os
import re
import sys
import unittest
import urllib.error
import urllib.request
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.code import validators  # noqa: E402

BASE_URL = "http://127.0.0.1:8787"
DASHBOARD_DIR = REPO_ROOT / "dashboard"

RAW_SECRET_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("Azure SAS sig=", re.compile(r"[?&]sig=[A-Za-z0-9%+/=_-]{16,}")),
    ("AWS Access Key", re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("GitHub PAT", re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9]{20,}\b|\bgithub_pat_[A-Za-z0-9_]{20,}\b")),
    ("Private Key PEM", re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----")),
    ("R2 Secret Key Field", re.compile(r'(?i)"(?:secret_access_key|R2_SECRET_ACCESS_KEY|access_key_id)"\s*:\s*"[^"]{12,}"')),
)
PROD_15_BUCKET_RE = re.compile(
    r"outland-(?:mt|id|wy|co|nm|ut|wi|az|nv|sd|ia|in|oh|fl|va)-packs",
    re.IGNORECASE,
)


def _http_get(path: str, *, timeout: float = 10.0) -> tuple[int, dict[str, str], bytes]:
    url = BASE_URL + path
    req = urllib.request.Request(url, headers={"Accept": "*/*"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers.items()), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers.items()), exc.read()


@unittest.skipUnless(DASHBOARD_DIR.is_dir(), "gitignored local dashboard/ directory is absent")
class TestGuiTrackerVerification(unittest.TestCase):
    def test_01_static_safety_and_readonly_r2(self) -> None:
        res = validators.scan_directory_safety(DASHBOARD_DIR)
        self.assertTrue(res.ok, f"dashboard/ safety errors: {res.errors}")
        self.assertEqual(res.warnings, [], f"dashboard/ safety warnings: {res.warnings}")

        # Verify strictly read-only R2 usage across dashboard/*.py
        for py in DASHBOARD_DIR.glob("*.py"):
            src = py.read_text(encoding="utf-8")
            for forbidden_call in ("put_object(", "upload_file(", "delete_object(", "delete_objects("):
                self.assertNotIn(
                    forbidden_call,
                    src,
                    f"dashboard/{py.name} must be strictly read-only on R2; found {forbidden_call}",
                )

        # Verify Launch-Tracker.cmd (gitignored local launcher) if present
        launcher = REPO_ROOT / "Launch-Tracker.cmd"
        if launcher.exists():
            ltxt = launcher.read_text(encoding="utf-8")
            self.assertIn("http://127.0.0.1:8787", ltxt)
            self.assertIn("--app=", ltxt)

    def test_02_loopback_only_bind_enforcement(self) -> None:
        from dashboard.server import run_server
        from dashboard.watchdog import run_watchdog_loop

        for bad_host in ("0.0.0.0", "::", "192.168.1.50"):
            with self.assertRaises(ValueError, msg=f"server.py accepted non-loopback host {bad_host}"):
                run_server(host=bad_host, port=18787)
            with self.assertRaises(ValueError, msg=f"watchdog.py accepted non-loopback host {bad_host}"):
                run_watchdog_loop(host=bad_host, port=18787)

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_03_live_health_and_watchdog_running(self) -> None:
        status, _, body = _http_get("/api/health")
        self.assertEqual(status, 200, f"/api/health returned HTTP {status}")
        data = json.loads(body.decode("utf-8"))
        self.assertTrue(data.get("ok"), f"Health not ok: {data}")
        self.assertTrue(data.get("r2_ok"), f"R2 collector not healthy: {data}")
        self.assertIsInstance(data.get("pid"), int)

        from dashboard.watchdog import get_status

        wd = get_status()
        self.assertTrue(wd["watchdog_alive"], f"Watchdog not alive: {wd}")
        self.assertTrue(wd["server_healthy"], f"Server not healthy via watchdog: {wd}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_04_security_path_traversal_and_prod15_rejection(self) -> None:
        # Path traversal attempts must NEVER return 200
        for bad_path in (
            "/static/../server.py",
            "/static/..%2fserver.py",
            "/static/../../runs/state_progress.json",
            "/static/../../catalog/registry_35states.json",
        ):
            st, _, _ = _http_get(bad_path)
            self.assertIn(st, (400, 404), f"Path traversal {bad_path} returned unexpected HTTP {st}!")

        # All 15 existing production states must be rejected with 404
        for prod_st in ("mt", "id", "wy", "co", "nm", "ut", "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va"):
            st, _, _ = _http_get(f"/api/state/{prod_st}")
            self.assertEqual(st, 404, f"Prod-15 state /api/state/{prod_st} returned HTTP {st} instead of 404!")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_05_live_snapshot_html_assets_and_zero_secret_leaks(self) -> None:
        # 1) HTML & local static assets
        st_idx, _, b_idx = _http_get("/")
        self.assertEqual(st_idx, 200)
        html = b_idx.decode("utf-8")
        # 100% local assets: no external CDN script/stylesheet tags
        self.assertNotRegex(html, r'(?i)<script[^>]+src=["\']https?://')
        self.assertNotRegex(html, r'(?i)<link[^>]+href=["\']https?://')

        for asset in ("/static/styles.css", "/static/app.js", "/static/favicon.svg"):
            sa, _, ba = _http_get(asset)
            self.assertEqual(sa, 200, f"Static asset {asset} failed with HTTP {sa}")
            self.assertGreater(len(ba), 50)

        # 2) /api/live payload checks
        st_live, _, b_live = _http_get("/api/live")
        self.assertEqual(st_live, 200)
        live_text = b_live.decode("utf-8")
        live = json.loads(live_text)

        states = live.get("states") or []
        self.assertEqual(len(states), 35, f"Expected 35 states in /api/live, got {len(states)}")
        state_codes = {s["code"] for s in states}
        self.assertNotIn("mt", state_codes)
        self.assertIn("ak", state_codes)
        self.assertIn("tx", state_codes)

        # Verify AK z17 policy cap cleanly flagged
        ak = next(s for s in states if s["code"] == "ak")
        ak_z17 = (ak.get("tracks") or {}).get("sat_z17") or {}
        self.assertTrue(ak_z17.get("na"), f"AK must have tracks.sat_z17.na=True (z15 cap policy): {ak_z17}")
        self.assertIn("z15", str(ak_z17.get("policy_note") or ""))

        # Verify /api/state/ri returns detailed R2 files
        st_ri, _, b_ri = _http_get("/api/state/ri")
        self.assertEqual(st_ri, 200)
        ri = json.loads(b_ri.decode("utf-8"))
        self.assertEqual(ri.get("code"), "ri")
        self.assertGreater(len(ri.get("files") or []), 0, "RI state detail should list live R2 files")

        # 3) Zero secrets/SAS/prod-15 buckets across all responses!
        for label, text in (
            ("GET /", html),
            ("GET /api/live", live_text),
            ("GET /api/state/ri", b_ri.decode("utf-8")),
        ):
            for pat_name, pat in RAW_SECRET_PATTERNS:
                self.assertIsNone(pat.search(text), f"Secret pattern {pat_name} leaked in {label}!")
            self.assertIsNone(PROD_15_BUCKET_RE.search(text), f"Prod-15 bucket name leaked in {label}!")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_06_live_sse_stream_pushes_snapshot(self) -> None:
        req = urllib.request.Request(BASE_URL + "/api/stream", headers={"Accept": "text/event-stream"})
        with urllib.request.urlopen(req, timeout=8.0) as resp:
            self.assertEqual(resp.status, 200)
            ctype = resp.headers.get("Content-Type", "")
            self.assertIn("text/event-stream", ctype)
            saw_event = False
            saw_data = False
            for _ in range(25):
                line = resp.readline().decode("utf-8", errors="replace").strip()
                if line.startswith("event: snapshot"):
                    saw_event = True
                if line.startswith("data: "):
                    payload = json.loads(line[len("data: "):])
                    self.assertEqual(len(payload.get("states") or []), 35)
                    saw_data = True
                    break
            self.assertTrue(saw_event and saw_data, "SSE /api/stream did not deliver a valid snapshot frame!")


if __name__ == "__main__":
    unittest.main(verbosity=2)
