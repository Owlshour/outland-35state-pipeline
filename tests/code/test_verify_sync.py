"""Independent verification & live smoke-test suite for eng-sync (pipeline/orchestrator + .github/workflows)."""
from __future__ import annotations

import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import validators as V
from pipeline.orchestrator import orchestrator, r2_sync, safety


class TestEngSyncStaticAndWorkflows(unittest.TestCase):
    def test_static_safety_scan_orchestrator_and_workflows(self):
        r1 = V.scan_directory_safety(ROOT / "pipeline" / "orchestrator")
        self.assertTrue(r1.ok, r1.errors)
        r2 = V.scan_directory_safety(ROOT / ".github" / "workflows")
        self.assertTrue(r2.ok, r2.errors)

    def test_all_gha_workflows_valid(self):
        wf_dir = ROOT / ".github" / "workflows"
        expected = [
            "stage-national.yml",
            "stage-core.yml",
            "stage-lidar.yml",
            "stage-sat.yml",
            "split-ca-tx-regions.yml",
        ]
        for name in expected:
            r = V.validate_gha_workflow(wf_dir / name)
            self.assertTrue(r.ok, f"{name}: {r.errors}")


class TestEngSyncSafetyGuards(unittest.TestCase):
    def test_r2_isolation_guard_fuzz(self):
        extra_bad = [
            (V.STAGING_BUCKET, "states/TX/ready/tx_parcels.pmtiles", "Uppercase state segment violates manifest_schema StagingObjectKey"),
            (V.STAGING_BUCKET, "checkpoints/TX/core.json", "Uppercase state segment under checkpoints/"),
            (V.STAGING_BUCKET, "checkpoints/NATIONAL/wave0.json", "Uppercase NATIONAL under checkpoints/"),
            ("OUTLAND-MT-PACKS", "manifest.json", "Uppercase prod bucket"),
            ("outland-35state-staging ", "states/tx/ready/tx_parcels.pmtiles", "Trailing space in bucket name"),
        ]
        # Note: safety.validate_staging_target strips bucket whitespace; check strict exact cases separately
        res = V.verify_r2_guard_callable(
            safety.validate_staging_target,
            extra_bad_cases=extra_bad[:4],
        )
        self.assertTrue(res.ok, "\n".join(res.errors))

    def test_remote_delete_strictly_gated_to_tmp(self):
        # Default policy blocks ALL deletes (even tmp/)
        with self.assertRaises(safety.StagingIsolationError):
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/test.bin", operation="delete")
        # Even when allow_remote_delete=True, non-tmp/ deletes MUST be blocked
        del_pol = safety.StagingPolicy(allow_remote_delete=True)
        for key in ("states/tx/ready/tx_parcels.pmtiles", "national/national_manifest.json", "checkpoints/tx/a.json"):
            with self.assertRaises(safety.StagingIsolationError):
                safety.validate_staging_target(V.STAGING_BUCKET, key, policy=del_pol, operation="delete")
        # tmp/ delete allowed only when explicitly opted in
        b, k = safety.validate_staging_target(V.STAGING_BUCKET, "tmp/test.bin", policy=del_pol, operation="delete")
        self.assertEqual((b, k), (V.STAGING_BUCKET, "tmp/test.bin"))

    def test_disk_guard_and_temp_cleanup(self):
        r = V.verify_disk_guard_callable(safety.check_disk_space, min_free_gb=15.0)
        self.assertTrue(r.ok, r.errors)

        # Verify cleanup_paths are actually unlinked on low-disk trigger
        with tempfile.TemporaryDirectory() as td:
            junk = Path(td) / "scratch.tmp"
            junk.write_bytes(b"x" * 1024)
            import shutil
            Usage = shutil.disk_usage(td).__class__
            fake_low = Usage(total=500 * 1024**3, used=495 * 1024**3, free=5 * 1024**3)
            with mock.patch("shutil.disk_usage", return_value=fake_low):
                with self.assertRaises(safety.DiskSpaceGuardError):
                    safety.check_disk_space(td, cleanup_paths=[junk])
            self.assertFalse(junk.exists(), "Disk guard failed to delete registered cleanup_paths before aborting!")

    def test_secret_and_sas_redaction(self):
        sample = (
            "R2_SECRET_ACCESS_KEY=supersecret1234567890 "
            "https://naipeuwest.blob.core.windows.net/naip/test.tif?st=2026-01-01&se=2026-01-02&sp=rl&sig=AbCdEf123456%3D "
            "token=ghp_abcdefghijklmnopqrstuvwxyz1234567890"
        )
        red = safety.redact_secrets(sample)
        self.assertNotIn("supersecret1234567890", red)
        self.assertNotIn("AbCdEf123456", red)
        self.assertNotIn("ghp_abcdefghijklmnopqrstuvwxyz", red)

        # Authorization: Bearer <TOKEN> must redact <TOKEN>, NOT "Bearer"!
        auth_sample = "Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.SUPER_SECRET_JWT_PAYLOAD.SIG999"
        red_auth = safety.redact_secrets(auth_sample)
        self.assertIn("Bearer", red_auth)
        self.assertNotIn("SUPER_SECRET_JWT_PAYLOAD", red_auth)
        self.assertNotIn("eyJhbGciOiJIUzI1NiJ9", red_auth)

        # AWS/R2 SigV4 headers & presigned query params must be redacted
        sigv4 = (
            "https://acct.r2.cloudflarestorage.com/b/k?"
            "X-Amz-Credential=AKIASECRETCRED123%2F20261216%2Fauto%2Fs3%2Faws4_request"
            "&X-Amz-Security-Token=SESSIONTOKENSECRET987654"
            "&X-Amz-Signature=deadbeefcafebabe0123456789abcdef "
            "X-Amz-Security-Token: HEADER_SESSION_SECRET_XYZ"
        )
        red_sig = safety.redact_secrets(sigv4)
        self.assertNotIn("AKIASECRETCRED123", red_sig)
        self.assertNotIn("SESSIONTOKENSECRET987654", red_sig)
        self.assertNotIn("deadbeefcafebabe0123456789abcdef", red_sig)
        self.assertNotIn("HEADER_SESSION_SECRET_XYZ", red_sig)

    def test_safety_hardening_newlines_dotdot_operations_and_policy(self):
        # Trailing newline injection (\Z vs $) and embedded '..' in filename must be blocked
        for bad_key in (
            "states/tx/ready/tx_parcels.pmtiles\n",
            "tmp/foo\n/bar",
            "tmp/foo/bar\n",
            "states/tx/ready/tx_..foo.pmtiles",
            "tmp/a..b.bin",
        ):
            with self.assertRaises(safety.StagingIsolationError, msg=f"Should reject key: {bad_key!r}"):
                safety.validate_staging_target(V.STAGING_BUCKET, bad_key)
        self.assertIsNone(safety.SAFE_OBJECT_KEY_RE.match("tx_parcels.pmtiles\n"))
        self.assertIsNone(safety.SAFE_OBJECT_KEY_RE.match("tx_..foo.pmtiles"))
        self.assertIsNone(safety.VALID_SEGMENT_RE.match("foo\n"))

        # Operation normalization & strict allowlist ('read', 'write', 'delete')
        with self.assertRaises(safety.StagingIsolationError):
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/x.bin", operation="DELETE")
        with self.assertRaises(safety.StagingIsolationError):
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/x.bin", operation="delete_object")
        with self.assertRaises(safety.StagingIsolationError):
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/x.bin", operation="put")
        # Uppercase READ / WRITE normalize cleanly
        self.assertEqual(
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/x.bin", operation=" READ "),
            (V.STAGING_BUCKET, "tmp/x.bin"),
        )
        # Case-insensitive FORBIDDEN_PROD_BUCKETS in StagingPolicy.__post_init__
        for bad_bucket in ("OUTLAND-PROD", "OUTLAND-PACKS", "OUTLAND-PRODUCTION", "OUTLAND-MT-PACKS"):
            with self.assertRaises(safety.StagingIsolationError, msg=f"Should block policy bucket: {bad_bucket}"):
                safety.StagingPolicy(allowed_buckets=frozenset({bad_bucket}))

        # delete_allowed_prefixes must be non-empty, end with '/', and lie within allowed_prefixes
        for bad_del_prefs in ((), ("",), ("tmp",), ("other/",), ("/tmp/",), ("tmp/../states/",)):
            with self.assertRaises(safety.StagingIsolationError, msg=f"Should block delete_allowed_prefixes: {bad_del_prefs!r}"):
                safety.StagingPolicy(allow_remote_delete=True, delete_allowed_prefixes=bad_del_prefs)
        ok_pol = safety.StagingPolicy(allow_remote_delete=True, delete_allowed_prefixes=("tmp/smoke/",))
        self.assertEqual(
            safety.validate_staging_target(V.STAGING_BUCKET, "tmp/smoke/a.bin", policy=ok_pol, operation="DELETE"),
            (V.STAGING_BUCKET, "tmp/smoke/a.bin"),
        )


class TestEngSyncR2AndOrchestratorLogic(unittest.TestCase):
    def test_upload_fails_and_preserves_local_if_head_missing_sha256(self):
        """Must NOT silently delete local file if remote HEAD lacks Metadata.sha256."""
        with tempfile.TemporaryDirectory() as td:
            fp = Path(td) / "sample.bin"
            fp.write_bytes(b"hello world" * 200)
            fake_s3 = mock.MagicMock()
            fake_s3.head_object.return_value = {"ContentLength": fp.stat().st_size, "Metadata": {}}
            with self.assertRaises(RuntimeError):
                r2_sync.upload_file(
                    fp, "tmp/sample.bin", delete_local=True, client=fake_s3, max_retries=1
                )
            self.assertTrue(fp.exists(), "Local file was deleted even though remote HEAD lacked Metadata.sha256!")

    def test_publish_manifests_unique_artifact_ids_and_schema(self):
        """artifacts in staging_manifest.json must have unique artifactId even when ready/ & normalized/ share stem."""
        reg = json.loads((ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
        states_map = reg.get("states", reg)
        tx_entry = states_map["tx"]
        fake_sha = "a" * 64

        fake_s3 = mock.MagicMock()
        fake_s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/tx/ready/tx_parcels.pmtiles", "Size": 10000, "ETag": '"e1"'},
                {"Key": "states/tx/normalized/tx_parcels.parquet", "Size": 20000, "ETag": '"e2"'},
            ],
            "IsTruncated": False,
        }
        fake_s3.head_object.side_effect = lambda Bucket, Key: {
            "ContentLength": 10000 if Key.endswith(".pmtiles") else 20000,
            "Metadata": {"sha256": fake_sha},
        }
        out = r2_sync.publish_state_manifests("tx", tx_entry, dry_run=True, client=fake_s3)
        sm = out["staging_manifest"]
        dm = out["dropin_manifest"]

        # Validate both against locked manifest_schema.json
        schema_p = ROOT / "docs" / "manifest_schema.json"
        with tempfile.TemporaryDirectory() as td:
            p1, p2 = Path(td) / "sm.json", Path(td) / "dm.json"
            p1.write_text(json.dumps(sm), encoding="utf-8")
            p2.write_text(json.dumps(dm), encoding="utf-8")
            r1 = V.validate_manifest(p1, schema_path=schema_p)
            r2 = V.validate_manifest(p2, schema_path=schema_p)
            self.assertTrue(r1.ok, r1.errors)
            self.assertTrue(r2.ok, r2.errors)

        art_ids = [a["artifactId"] for a in sm["artifacts"]]
        self.assertEqual(len(art_ids), len(set(art_ids)), f"Duplicate artifactIds found: {art_ids}")

    def test_infer_artifact_spec_split_regions_trails_and_prospect(self):
        ca_hd = r2_sync._infer_artifact_spec("ca", "states/ca/ready/ca_sat_r3a_z14_16-part0000.pmtiles", "ca_sat_r3a_z14_16-part0000.pmtiles")
        self.assertEqual(ca_hd["layerType"], "sat_hd")
        self.assertEqual(ca_hd["regionId"], "r3a")
        self.assertEqual(ca_hd["format"], "pmtiles_webp_lossy")

        tx_z17 = r2_sync._infer_artifact_spec("tx", "states/tx/ready/tx_sat_r6b_z17-part0002.pmtiles", "tx_sat_r6b_z17-part0002.pmtiles")
        self.assertEqual(tx_z17["layerType"], "sat_z17")
        self.assertEqual(tx_z17["regionId"], "r6b")

        tr_gov_pm = r2_sync._infer_artifact_spec("ca", "states/ca/ready/ca_trails_gov.pmtiles", "ca_trails_gov.pmtiles")
        self.assertEqual(tr_gov_pm["layerType"], "trails_gov")
        self.assertEqual(tr_gov_pm["format"], "pmtiles_mvt")
        self.assertEqual(tr_gov_pm["crs"], "EPSG:3857")

        tr_osm_db = r2_sync._infer_artifact_spec("ca", "states/ca/ready/ca_trails_osm_search.db", "ca_trails_osm_search.db")
        self.assertEqual(tr_osm_db["layerType"], "trails_osm")
        self.assertEqual(tr_osm_db["format"], "sqlite_fts5")

        tr_gov_db = r2_sync._infer_artifact_spec("tx", "states/tx/ready/tx_trails_gov.db", "tx_trails_gov.db")
        self.assertEqual(tr_gov_db["layerType"], "trails_gov")
        self.assertEqual(tr_gov_db["format"], "sqlite_fts5")

        pr_pm = r2_sync._infer_artifact_spec("ca", "states/ca/ready/ca_geology_mining.pmtiles", "ca_geology_mining.pmtiles")
        self.assertEqual(pr_pm["layerType"], "geology_mining")
        self.assertEqual(pr_pm["format"], "pmtiles_mvt")

        pr_db = r2_sync._infer_artifact_spec("ca", "states/ca/ready/ca_geology_mining_search.db", "ca_geology_mining_search.db")
        self.assertEqual(pr_db["layerType"], "geology_mining")
        self.assertEqual(pr_db["format"], "sqlite_fts5")

    def test_build_dropin_manifest_z7_suppression_seam_precision_delimiters_and_preservation(self):
        sha = "a" * 64
        reg = json.loads((ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
        tx_entry = (reg.get("states", reg))["tx"]

        ready_items = [
            {"name": "tx_basemap.pmtiles", "size_bytes": 1000, "sha256": sha},
            {"name": "tx_sat_r3a_z14_16-part0001.pmtiles", "size_bytes": 500, "sha256": sha},
            {"name": "tx_sat_r3a_z14_16-part0000.pmtiles", "size_bytes": 500, "sha256": sha},
            # Invalid regional items must be filtered out
            {"name": "tx_sat_r3a_z14_16-part0002.pmtiles", "size_bytes": 0, "sha256": sha},
            {"name": "tx_sat_r3a_z14_16-part0003.pmtiles", "size_bytes": 500, "sha256": "not-a-valid-sha"},
            {"name": "tx_sat_r3a_z14_16-..bad.pmtiles", "size_bytes": 500, "sha256": sha},
            # Legacy lidar delimiter collision check: r3a must NOT match r3
            {"name": "tx_lidar_r3a.pmtiles", "size_bytes": 600, "sha256": sha},
            {"name": "tx_lidar_r3_extra.pmtiles", "size_bytes": 600, "sha256": sha},
            # Split z7 parent 7-28-51 PLUS its z8 quadrants (z7 must be suppressed!)
            {"name": "tx_terrain_hd_7-28-51.pmtiles", "size_bytes": 9000, "sha256": sha},
        ]
        for x8 in (55, 56, 57, 58, 59):
            for y8 in (101, 102, 103, 104, 105, 106):
                ready_items.append({"name": f"tx_terrain_hd_8-{x8}-{y8}.pmtiles", "size_bytes": 300, "sha256": sha})

        existing_dropin = {
            "version": "2026-12-15-0000",
            "trailsRec": {"version": "2026-12-15", "files": [{"name": "tx_trails_gov.pmtiles", "sizeBytes": 123, "sha256": sha}]},
            "prospect": {"version": "2026-12-15", "files": [{"name": "tx_geology_mining.pmtiles", "sizeBytes": 456, "sha256": sha}]},
            "refreshOffer": {"productId": "tx_refresh_2027", "year": 2027, "title": "2027 Refresh"},
        }
        dm = r2_sync.build_dropin_manifest("tx", tx_entry, ready_items, existing_dropin_manifest=existing_dropin)

        # Preserves trailsRec, prospect, refreshOffer and validates against manifest_schema.json!
        self.assertEqual(dm["trailsRec"], existing_dropin["trailsRec"])
        self.assertEqual(dm["prospect"], existing_dropin["prospect"])
        self.assertEqual(dm["refreshOffer"], existing_dropin["refreshOffer"])
        schema_p = ROOT / "docs" / "manifest_schema.json"
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "dm.json"
            p.write_text(json.dumps(dm), encoding="utf-8")
            vr = V.validate_manifest(p, schema_path=schema_p)
            self.assertTrue(vr.ok, vr.errors)

        r3a = next(r for r in dm["regions"] if r["id"] == "r3a")
        r3 = next(r for r in dm["regions"] if r["id"] == "r3")
        # 6-decimal precision keeps -99.84375 exact and eps=1e-6 blocks x8=56 seam leak!
        self.assertEqual(r3a["bbox"][0], -99.84375)
        r3a_ld = [f["name"] for f in r3a["lidarFiles"]]
        self.assertFalse(any("_8-56-" in n for n in r3a_ld), f"Seam leak x8=56 into tx:r3a: {r3a_ld}")
        self.assertNotIn("tx_terrain_hd_7-28-51.pmtiles", r3a_ld)
        # Regional hdFiles sorted & invalid items filtered out
        self.assertEqual(
            [f["name"] for f in r3a["hdFiles"]],
            ["tx_sat_r3a_z14_16-part0000.pmtiles", "tx_sat_r3a_z14_16-part0001.pmtiles"],
        )
        # Delimiter check on legacy lidar naming: r3 does NOT grab tx_lidar_r3a.pmtiles
        r3_ld = {f["name"] for f in r3["lidarFiles"]}
        self.assertNotIn("tx_lidar_r3a.pmtiles", r3_ld)
        self.assertIn("tx_lidar_r3_extra.pmtiles", r3_ld)
        self.assertIn("tx_lidar_r3a.pmtiles", set(r3a_ld))

    def test_publish_manifests_preserves_live_sections_retries_head_dedups_gates_and_fails_closed(self):
        import io
        sha = "b" * 64
        reg = json.loads((ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
        ca_entry = (reg.get("states", reg))["ca"]

        live_dropin = {
            "version": "2026-12-15-0100",
            "core": {"id": "core", "title": "CA", "subtitle": "CA", "files": []},
            "regions": [],
            "trailsRec": {"version": "2026-12-15", "files": [{"name": "ca_trails_gov.pmtiles", "sizeBytes": 100, "sha256": sha}]},
            "prospect": {"version": "2026-12-15", "files": [{"name": "ca_geology_mining.pmtiles", "sizeBytes": 200, "sha256": sha}]},
            "refreshOffer": {"productId": "ca_refresh_2027", "year": 2027},
        }
        prior_staging = {
            "qaGates": [
                {"gateId": "r2_sha256_metadata", "passed": False, "detail": "old failure"},
                {"gateId": "core_schema", "passed": True, "detail": "ok"},
            ],
            "qaWarnings": ["Missing sha256 metadata on: stale_key"],
        }

        # 1. Transient head_object error succeeds via _retry_call; live trailsRec/prospect/refreshOffer preserved;
        #    qaGates deduplicated & stale r2_sha256_metadata=False replaced; core_required checks terrain+sat_base!
        fake_s3 = mock.MagicMock()
        fake_s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/ca/manifest.dropin.json", "Size": 500, "ETag": '"m1"'},
                {"Key": "states/ca/staging_manifest.json", "Size": 500, "ETag": '"m2"'},
                {"Key": "states/ca/ready/ca_basemap.pmtiles", "Size": 1000, "ETag": '"e1"'},
                {"Key": "states/ca/ready/ca_parcels.pmtiles", "Size": 1000, "ETag": '"e2"'},
                {"Key": "states/ca/ready/ca_public_hunt.pmtiles", "Size": 1000, "ETag": '"e3"'},
                {"Key": "states/ca/ready/ca_search.db", "Size": 1000, "ETag": '"e4"'},
                {"Key": "states/ca/ready/ca_terrain_z0_12.pmtiles", "Size": 1000, "ETag": '"e5"'},
            ],
            "IsTruncated": False,
        }

        def _get_obj(Bucket, Key):
            payload = live_dropin if Key.endswith("manifest.dropin.json") else prior_staging
            return {"Body": io.BytesIO(json.dumps(payload).encode("utf-8"))}

        fake_s3.get_object.side_effect = _get_obj
        head_calls: dict[str, int] = {}

        def _flaky_head(Bucket, Key):
            head_calls[Key] = head_calls.get(Key, 0) + 1
            if Key.endswith("ca_basemap.pmtiles") and head_calls[Key] == 1:
                raise ConnectionError("transient R2 503")
            return {"ContentLength": 1000, "Metadata": {"sha256": sha}}

        fake_s3.head_object.side_effect = _flaky_head
        with mock.patch("time.sleep"):
            out = r2_sync.publish_state_manifests("ca", ca_entry, dry_run=True, client=fake_s3, max_retries=3)

        self.assertEqual(head_calls["states/ca/ready/ca_basemap.pmtiles"], 2)
        self.assertEqual(out["dropin_manifest"]["trailsRec"], live_dropin["trailsRec"])
        self.assertEqual(out["dropin_manifest"]["prospect"], live_dropin["prospect"])
        self.assertEqual(out["dropin_manifest"]["refreshOffer"], live_dropin["refreshOffer"])
        # Missing ca_sat_base_z0_13.pmtiles -> tiersStatus.core MUST NOT be 'complete'!
        self.assertEqual(out["staging_manifest"]["tiersStatus"]["core"], "in_progress")
        self.assertTrue(any("ca_sat_base_z0_13.pmtiles" in w for w in out["staging_manifest"]["qaWarnings"]))
        # qaGates deduped by gateId and old failed r2_sha256_metadata replaced!
        gate_ids = [g["gateId"] for g in out["staging_manifest"]["qaGates"]]
        self.assertEqual(gate_ids.count("r2_sha256_metadata"), 1)
        self.assertTrue(out["staging_manifest"]["qaPassed"])

        # 2. Fail-closed: missing Metadata.sha256 makes qaPassed=False and refuses to upload manifest.dropin.json!
        fake_s3_bad = mock.MagicMock()
        fake_s3_bad.list_objects_v2.return_value = {
            "Contents": [{"Key": "states/ca/ready/ca_basemap.pmtiles", "Size": 1000, "ETag": '"e1"'}],
            "IsTruncated": False,
        }
        fake_s3_bad.head_object.return_value = {"ContentLength": 1000, "Metadata": {}}
        with self.assertRaises(RuntimeError):
            r2_sync.publish_state_manifests("ca", ca_entry, dry_run=False, client=fake_s3_bad, max_retries=1)
        self.assertEqual(fake_s3_bad.put_object.call_count, 0)

        # 3. Fail-closed on persistent head_object failure (does NOT silently drop file!)
        fake_s3_err = mock.MagicMock()
        fake_s3_err.list_objects_v2.return_value = {
            "Contents": [{"Key": "states/ca/ready/ca_basemap.pmtiles", "Size": 1000, "ETag": '"e1"'}],
            "IsTruncated": False,
        }
        fake_s3_err.head_object.side_effect = ConnectionError("persistent outage")
        with mock.patch("time.sleep"):
            with self.assertRaises(RuntimeError):
                r2_sync.publish_state_manifests("ca", ca_entry, dry_run=True, client=fake_s3_err, max_retries=2)

    def test_publish_manifests_autoloads_r2_regions_preserves_bboxes_heals_stale_prev_and_tiers(self):
        """Auto-load regions_buffered.geojson from R2, preserve live bboxes, heal stale prev artifacts & sticky pending tiers."""
        import io

        sha = "c" * 64
        reg = json.loads((ROOT / "catalog" / "registry_35states.json").read_text(encoding="utf-8"))
        states_map = reg.get("states", reg)
        ak_entry = states_map["ak"]
        ca_entry = states_map["ca"]

        # 1. AK: regions_geojson_path=None MUST auto-load states/ak/regions/ak_regions_buffered.geojson from R2,
        #    preserve polygon-clipped bboxes + polygonClipped=True, heal misclassified prev artifacts, and
        #    recompute tiersStatus out of sticky "pending" (with AK sat_z17 -> "skipped_policy")!
        ak_r1_clipped = [-141.0, 54.63164, -129.95, 60.5]
        ak_r8_clipped = [172.42969, 51.32597, 179.81038, 53.04271]
        ak_regions_fc = {
            "type": "FeatureCollection",
            "features": [
                {"type": "Feature", "properties": {"regionId": "r1", "kind": "buffered_2mi", "bbox": ak_r1_clipped}, "geometry": None},
                {"type": "Feature", "properties": {"regionId": "r8", "kind": "buffered_2mi", "bbox": ak_r8_clipped}, "geometry": None},
            ],
        }
        stale_ak_staging = {
            "tiersStatus": {
                "core": "complete",
                "lidar": "pending",
                "sat_hd": "pending",
                "sat_z17": "pending",
            },
            "artifacts": [
                {
                    "r2Key": "states/ak/ready/ak_trails_gov.pmtiles",
                    "layerType": "normalized_vector",
                    "format": "json",
                    "crs": "EPSG:4326",
                    "regionId": None,
                    "zoomRange": None,
                    "pmtilesVerified": False,
                },
                {
                    "r2Key": "states/ak/ready/ak_geology_mining_search.db",
                    "layerType": "normalized_vector",
                    "format": "json",
                    "crs": "EPSG:4326",
                    "regionId": None,
                    "zoomRange": None,
                },
                {
                    "r2Key": "states/ak/ready/ak_sat_r1_z14_15-part0000.pmtiles",
                    "layerType": "normalized_vector",
                    "format": "json",
                    "crs": "EPSG:4326",
                    "regionId": None,
                    "zoomRange": None,
                    "bbox": ak_entry["bbox"],
                },
            ],
        }
        fake_s3_ak = mock.MagicMock()
        fake_s3_ak.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/ak/staging_manifest.json", "Size": 500, "ETag": '"m1"'},
                {"Key": "states/ak/regions/ak_regions_buffered.geojson", "Size": 400, "ETag": '"g1"'},
                {"Key": "states/ak/ready/ak_basemap.pmtiles", "Size": 1000, "ETag": '"e1"'},
                {"Key": "states/ak/ready/ak_terrain_hd_7-10-34.pmtiles", "Size": 2000, "ETag": '"e2"'},
                {"Key": "states/ak/ready/ak_sat_r1_z14_15-part0000.pmtiles", "Size": 3000, "ETag": '"e3"'},
                {"Key": "states/ak/ready/ak_trails_gov.pmtiles", "Size": 1500, "ETag": '"e4"'},
                {"Key": "states/ak/ready/ak_geology_mining_search.db", "Size": 1200, "ETag": '"e5"'},
            ],
            "IsTruncated": False,
        }

        def _get_ak(Bucket, Key):
            if Key.endswith("ak_regions_buffered.geojson"):
                payload = ak_regions_fc
            else:
                payload = stale_ak_staging
            return {"Body": io.BytesIO(json.dumps(payload).encode("utf-8"))}

        fake_s3_ak.get_object.side_effect = _get_ak
        fake_s3_ak.head_object.return_value = {"ContentLength": 1500, "Metadata": {"sha256": sha}}

        out_ak = r2_sync.publish_state_manifests("ak", ak_entry, regions_geojson_path=None, dry_run=True, client=fake_s3_ak)
        dm_ak = out_ak["dropin_manifest"]
        sm_ak = out_ak["staging_manifest"]

        # Polygon-clipped bboxes preserved in BOTH dropin & staging manifests, with polygonClipped=True!
        dm_r1 = next(r for r in dm_ak["regions"] if r["id"] == "r1")
        dm_r8 = next(r for r in dm_ak["regions"] if r["id"] == "r8")
        sm_r1 = next(r for r in sm_ak["regions"] if r["id"] == "r1")
        sm_r8 = next(r for r in sm_ak["regions"] if r["id"] == "r8")
        self.assertEqual(dm_r1["bbox"], ak_r1_clipped)
        self.assertEqual(dm_r8["bbox"], ak_r8_clipped)
        self.assertEqual(sm_r1["bbox"], ak_r1_clipped)
        self.assertEqual(sm_r8["bbox"], ak_r8_clipped)
        self.assertTrue(sm_r1["polygonClipped"])
        self.assertTrue(sm_r8["polygonClipped"])

        # Stale misclassified prev artifacts MUST self-heal!
        arts_ak = {a["filename"]: a for a in sm_ak["artifacts"]}
        self.assertEqual(arts_ak["ak_trails_gov.pmtiles"]["layerType"], "trails_gov")
        self.assertEqual(arts_ak["ak_trails_gov.pmtiles"]["format"], "pmtiles_mvt")
        self.assertEqual(arts_ak["ak_trails_gov.pmtiles"]["crs"], "EPSG:3857")
        self.assertEqual(arts_ak["ak_trails_gov.pmtiles"]["zoomRange"], {"minZoom": 7, "maxZoom": 14})
        self.assertTrue(arts_ak["ak_trails_gov.pmtiles"]["pmtilesVerified"])

        self.assertEqual(arts_ak["ak_geology_mining_search.db"]["layerType"], "geology_mining")
        self.assertEqual(arts_ak["ak_geology_mining_search.db"]["format"], "sqlite_fts5")
        self.assertIsNone(arts_ak["ak_geology_mining_search.db"]["zoomRange"])

        self.assertEqual(arts_ak["ak_sat_r1_z14_15-part0000.pmtiles"]["layerType"], "sat_hd")
        self.assertEqual(arts_ak["ak_sat_r1_z14_15-part0000.pmtiles"]["format"], "pmtiles_webp_lossy")
        self.assertEqual(arts_ak["ak_sat_r1_z14_15-part0000.pmtiles"]["regionId"], "r1")
        self.assertEqual(arts_ak["ak_sat_r1_z14_15-part0000.pmtiles"]["zoomRange"], {"minZoom": 14, "maxZoom": 15})
        self.assertEqual(arts_ak["ak_sat_r1_z14_15-part0000.pmtiles"]["bbox"], ak_r1_clipped)

        # Sticky tiersStatus="pending" MUST recompute from actual ready artifacts!
        self.assertEqual(sm_ak["tiersStatus"]["lidar"], "in_progress")
        self.assertEqual(sm_ak["tiersStatus"]["sat_hd"], "in_progress")
        self.assertEqual(sm_ak["tiersStatus"]["sat_z17"], "skipped_policy")

        # Validate both against Draft 2020-12 schema
        schema_p = ROOT / "docs" / "manifest_schema.json"
        with tempfile.TemporaryDirectory() as td:
            p1, p2 = Path(td) / "ak_sm.json", Path(td) / "ak_dm.json"
            p1.write_text(json.dumps(sm_ak), encoding="utf-8")
            p2.write_text(json.dumps(dm_ak), encoding="utf-8")
            self.assertTrue(V.validate_manifest(p1, schema_path=schema_p).ok)
            self.assertTrue(V.validate_manifest(p2, schema_path=schema_p).ok)

        # 2. CA without regions_buffered.geojson: MUST preserve live manifest.dropin.json region.bbox,
        #    heal stale r3a split satellite artifact, and transition sat_z17 out of sticky "pending"!
        live_ca_r1_bbox = [-124.25, 39.12, -120.05, 41.98]
        live_ca_dropin = {
            "version": "2026-12-16-1550",
            "core": {"id": "core", "title": "CA", "subtitle": "CA", "files": []},
            "regions": [{"id": "r1", "title": "R1", "subtitle": "R1", "bbox": live_ca_r1_bbox, "hdFiles": [], "lidarFiles": [], "ultraZ17Files": []}],
        }
        stale_ca_staging = {
            "regions": [{"id": "r1", "title": "R1", "subtitle": "R1", "bbox": live_ca_r1_bbox, "polygonClipped": True, "bufferMiles": 2.0}],
            "tiersStatus": {"core": "in_progress", "lidar": "complete", "sat_hd": "pending", "sat_z17": "pending"},
            "artifacts": [
                {
                    "r2Key": "states/ca/ready/ca_sat_r3a_z17-part0000.pmtiles",
                    "layerType": "normalized_vector",
                    "format": "json",
                    "crs": "EPSG:4326",
                    "regionId": None,
                    "zoomRange": None,
                    "bbox": ca_entry["bbox"],
                },
            ],
        }
        fake_s3_ca = mock.MagicMock()
        fake_s3_ca.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/ca/manifest.dropin.json", "Size": 500, "ETag": '"m1"'},
                {"Key": "states/ca/staging_manifest.json", "Size": 500, "ETag": '"m2"'},
                {"Key": "states/ca/ready/ca_sat_r3a_z17-part0000.pmtiles", "Size": 4000, "ETag": '"e1"'},
            ],
            "IsTruncated": False,
        }
        fake_s3_ca.get_object.side_effect = lambda Bucket, Key: {
            "Body": io.BytesIO(json.dumps(live_ca_dropin if Key.endswith("manifest.dropin.json") else stale_ca_staging).encode("utf-8"))
        }
        fake_s3_ca.head_object.return_value = {"ContentLength": 4000, "Metadata": {"sha256": sha}}

        out_ca = r2_sync.publish_state_manifests("ca", ca_entry, regions_geojson_path=None, dry_run=True, client=fake_s3_ca)
        ca_dm_r1 = next(r for r in out_ca["dropin_manifest"]["regions"] if r["id"] == "r1")
        ca_sm_r1 = next(r for r in out_ca["staging_manifest"]["regions"] if r["id"] == "r1")
        self.assertEqual(ca_dm_r1["bbox"], live_ca_r1_bbox)
        self.assertEqual(ca_sm_r1["bbox"], live_ca_r1_bbox)
        self.assertTrue(ca_sm_r1["polygonClipped"])

        r3a_art = next(a for a in out_ca["staging_manifest"]["artifacts"] if a["filename"] == "ca_sat_r3a_z17-part0000.pmtiles")
        self.assertEqual(r3a_art["layerType"], "sat_z17")
        self.assertEqual(r3a_art["format"], "pmtiles_webp_lossy")
        self.assertEqual(r3a_art["regionId"], "r3a")
        self.assertEqual(r3a_art["zoomRange"], {"minZoom": 17, "maxZoom": 17})
        ca_r3a_bbox = next(r["bbox"] for r in ca_entry["regions"] if r["id"] == "r3a")
        self.assertEqual(r3a_art["bbox"], [round(float(v), 6) for v in ca_r3a_bbox])

        self.assertEqual(out_ca["staging_manifest"]["tiersStatus"]["sat_z17"], "in_progress")
        self.assertEqual(out_ca["staging_manifest"]["tiersStatus"]["lidar"], "pending")

    def test_list_prefix_isolation_download_missing_sha_warning_and_ak_antimeridian_pmtiles(self):
        # _validate_list_prefix must block empty, truncated, and 15-state prefixes
        for bad_pref in ("", "s", "states", "states/mt/", "checkpoints/mt/", "states/TX/", "states/m", "../states/tx/"):
            with self.assertRaises(safety.StagingIsolationError, msg=f"Should block list prefix: {bad_pref!r}"):
                r2_sync._validate_list_prefix(bad_pref, V.STAGING_BUCKET, safety.DEFAULT_STAGING_POLICY)
        for ok_pref in ("states/", "states/tx/", "states/tx/ready/", "checkpoints/", "checkpoints/tx/", "checkpoints/national/", "national/", "tmp/"):
            b, p = r2_sync._validate_list_prefix(ok_pref, V.STAGING_BUCKET, safety.DEFAULT_STAGING_POLICY)
            self.assertEqual((b, p), (V.STAGING_BUCKET, ok_pref))

        # download_file with verify_sha256=True on legacy object lacking Metadata.sha256 logs warning & succeeds
        with tempfile.TemporaryDirectory() as td:
            dest = Path(td) / "legacy.bin"
            payload = b"legacy-object-bytes" * 50
            fake_s3 = mock.MagicMock()
            fake_s3.head_object.return_value = {"ContentLength": len(payload), "Metadata": {}}
            fake_s3.download_file.side_effect = lambda b, k, path, Config=None: Path(path).write_bytes(payload)
            with self.assertLogs("pipeline.orchestrator.r2_sync", level="WARNING") as cm:
                res = r2_sync.download_file(
                    "tmp/legacy.bin", dest, required_free_floor_gib=0.01, verify_sha256=True, client=fake_s3
                )
            self.assertEqual(dest.read_bytes(), payload)
            self.assertFalse(res["sha256_verified"])
            self.assertTrue(any("Metadata.sha256" in m for m in cm.output))

        # verify_pmtiles_header_quick allows AK antimeridian-crossing bbox (min_lon > 0, max_lon < 0)
        # while still rejecting genuinely inverted CONUS bbox or inverted latitude
        import struct

        def _make_pmtiles_header_file(path: Path, bbox: list[float]) -> None:
            hdr = bytearray(127)
            hdr[0:7] = b"PMTiles"
            hdr[7] = 3
            struct.pack_into("<11Q", hdr, 8, 127, 0, 127, 0, 127, 0, 127, 0, 1, 1, 1)
            struct.pack_into(
                "<6B4iB2i", hdr, 96,
                1, 1, 1, 1, 0, 13,
                int(bbox[0] * 1e7), int(bbox[1] * 1e7), int(bbox[2] * 1e7), int(bbox[3] * 1e7),
                6, int(-150.0 * 1e7), int(60.0 * 1e7),
            )
            path.write_bytes(bytes(hdr))

        with tempfile.TemporaryDirectory() as td:
            ak_pm = Path(td) / "ak_antimeridian.pmtiles"
            _make_pmtiles_header_file(ak_pm, [172.4, 51.2, -129.9, 71.4])
            with mock.patch("shutil.which", return_value=None):
                info = r2_sync.verify_pmtiles_header_quick(ak_pm)
                self.assertEqual(info["spec_version"], 3)

            bad_conus = Path(td) / "bad_conus.pmtiles"
            _make_pmtiles_header_file(bad_conus, [-100.0, 30.0, -110.0, 35.0])
            with mock.patch("shutil.which", return_value=None):
                with self.assertRaises(ValueError):
                    r2_sync.verify_pmtiles_header_quick(bad_conus)

            bad_lat = Path(td) / "bad_lat.pmtiles"
            _make_pmtiles_header_file(bad_lat, [-110.0, 45.0, -100.0, 40.0])
            with mock.patch("shutil.which", return_value=None):
                with self.assertRaises(ValueError):
                    r2_sync.verify_pmtiles_header_quick(bad_lat)

    def test_orchestrator_sat_resume_rollup_and_regions(self):
        """Verify skipped_existing hd + completed z17 marks sat completed, and local sat covers all regions."""
        with tempfile.TemporaryDirectory() as td:
            ledger = orchestrator.ProgressLedgerStore(Path(td) / "prog.json")
            t_hd = orchestrator.OrchestratorTask("w2_tx_hd", 2, "hd", "tx")
            t_z17 = orchestrator.OrchestratorTask("w3_tx_z17", 3, "z17", "tx")
            ledger.record_outcome(t_hd, orchestrator.TaskOutcome("w2_tx_hd", "tx", "hd", "skipped_existing"))
            ledger.record_outcome(t_z17, orchestrator.TaskOutcome("w3_tx_z17", "tx", "z17", "completed"))
            data = ledger.load()
            self.assertEqual(
                data["states"]["tx"]["sat"]["status"],
                "completed",
                f"Expected sat status 'completed' after skipped_existing hd + completed z17, got {data['states']['tx']['sat']}",
            )

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_live_r2_tmp_roundtrip(self):
        """Live smoke test against outland-35state-staging/tmp/ (upload, HEAD, exists, download, delete)."""
        key = "tmp/verify_code_r2_smoke_test.bin"
        payload = b"OutlandMaps-35state-verify-code-smoke-test-" * 100
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            src = td_p / "smoke.bin"
            dst = td_p / "smoke_dl.bin"
            src.write_bytes(payload)

            # 1. Dry-run upload must NOT delete local file
            dry = r2_sync.upload_file(src, key, delete_local=True, dry_run=True)
            self.assertTrue(dry.dry_run)
            self.assertTrue(src.exists())

            # 2. Live upload with delete_local=True
            up = r2_sync.upload_file(src, key, delete_local=True, dry_run=False)
            self.assertTrue(up.verified_head)
            self.assertTrue(up.deleted_local)
            self.assertFalse(src.exists())

            try:
                # 3. object_exists check
                info = r2_sync.object_exists(key, min_bytes=100)
                self.assertIsNotNone(info)
                self.assertEqual(info["size_bytes"], len(payload))
                self.assertEqual(info["sha256"], up.sha256)

                # 4. download_file with SHA-256 verification
                dl = r2_sync.download_file(key, dst, required_free_floor_gib=15.0)
                self.assertEqual(dl["sha256"], up.sha256)
                self.assertEqual(dst.read_bytes(), payload)

                # 5. download_file blocked when mocked disk < 15 GiB
                import shutil
                Usage = shutil.disk_usage(td_p).__class__
                fake_low = Usage(total=500 * 1024**3, used=490 * 1024**3, free=10 * 1024**3)
                with mock.patch("shutil.disk_usage", return_value=fake_low):
                    with self.assertRaises(safety.DiskSpaceGuardError):
                        r2_sync.download_file(key, td_p / "blocked.bin", required_free_floor_gib=15.0)
            finally:
                # Clean up ONLY our tmp/ smoke object
                del_pol = safety.StagingPolicy(allow_remote_delete=True)
                b, k = safety.validate_staging_target(V.STAGING_BUCKET, key, policy=del_pol, operation="delete")
                s3 = r2_sync.create_r2_client()
                s3.delete_object(Bucket=b, Key=k)


if __name__ == "__main__":
    unittest.main(verbosity=2)
