"""Independent code review, safety, unit, and live micro-integration test suite for `eng-sat` (`pipeline/sat/`).

Owned exclusively by `verify-code` inside `tests/code/`.
Tests:
  1. Static safety scan across `pipeline/sat/` (zero secrets, zero prod buckets, zero forbidden sources).
  2. Required ARCHITECTURE.md §5.2 Python exports & CLI subcommands.
  3. Safety guards: prod-15 state rejection, R2 prefix isolation, forbidden requester-pays & commercial
     EULA URL blocking, SAS token redaction, and <15 GiB disk-floor enforcement + temp cleanup.
  4. Planner (`plan_state_sat`) across CONUS (`de`, `tx`), HI (Big Island NAIP vs outer islands
     `skipped_policy`), AK (`z14-15` cap + antimeridian `r8` + `z17` `skipped_policy`), and
     cross-module compatibility with `pipeline/orchestrator/orchestrator.py` and `.github/workflows/stage-sat.yml`.
  5. `DirectPMTilesWriter` + `verify_sat_pmtiles`: Hilbert clustering, torn-journal resume,
     tight max-zoom bbox on multi-zoom archives, finalize failure resume preservation, and stride sampling.
  6. Live micro-integration smoke tests:
     - CONUS single-pass `hd,z17` (VT/TX small bbox) + independent `validators.validate_pmtiles` (`VP8`, `256x256`,
       `clustered=True`, zero all-black, tight bbox) + `Draft202012Validator` on `ShardCheckpoint` + `--resume`!
     - Live `sat_base` (`z0-13`) small bbox check (inspecting header bbox tightness & tile validity).
     - Live AK `aws_sentinel_cogs` (`z14-15`) small bbox check (no requester-pays, valid `VP8` WebP).
  7. Live benchmark run (`python -m pipeline.sat.cli benchmark ... --compare-legacy`) verifying CLI contract,
     zero errors, and fairness of reported speedup metrics.
"""

from __future__ import annotations

import io
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
from PIL import Image
from pmtiles.tile import TileType

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from tests.code import validators  # noqa: E402

SAT_DIR = REPO_ROOT / "pipeline" / "sat"
REGISTRY_PATH = REPO_ROOT / "catalog" / "registry_35states.json"
SAT_CATALOG_PATH = REPO_ROOT / "catalog" / "sat_lidar_sources.json"


def _make_webp_tile(seed: int = 42, quality: int = 74, lossless: bool = False) -> bytes:
    rng = np.random.default_rng(seed)
    arr = rng.integers(30, 220, size=(256, 256, 3), dtype=np.uint8)
    buf = io.BytesIO()
    Image.fromarray(arr, mode="RGB").save(buf, format="WEBP", quality=quality, lossless=lossless, method=1)
    return buf.getvalue()


class TestSatStaticAndExports(unittest.TestCase):
    def test_01_static_safety_scan(self) -> None:
        res = validators.scan_directory_safety(SAT_DIR)
        self.assertTrue(res.ok, f"Safety errors in pipeline/sat/: {res.errors}")
        self.assertEqual(res.warnings, [], f"Safety warnings in pipeline/sat/: {res.warnings}")

    def test_02_required_exports_and_cli_help(self) -> None:
        import pipeline.sat as sat_pkg

        for name in ("plan_state_sat", "build_sat_part", "DirectPMTilesWriter"):
            self.assertTrue(hasattr(sat_pkg, name), f"Missing required export pipeline.sat.{name}")

        proc = subprocess.run(
            [sys.executable, "-m", "pipeline.sat.cli", "--help"],
            cwd=str(REPO_ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        for sub in ("plan", "build-part", "benchmark", "verify"):
            self.assertIn(sub, proc.stdout)


class TestSatSafetyGuards(unittest.TestCase):
    def test_03_r2_isolation_and_prod15_block(self) -> None:
        from pipeline.sat.guards import (
            EXISTING_15_STATES,
            StagingIsolationError,
            validate_sat_checkpoint_key,
            validate_sat_r2_key,
        )

        # Valid 35-state staging keys
        b, k = validate_sat_r2_key("tx", "tx_sat_r1_z17-part0000.pmtiles")
        self.assertEqual(b, "outland-35state-staging")
        self.assertEqual(k, "states/tx/ready/tx_sat_r1_z17-part0000.pmtiles")

        b2, k2 = validate_sat_checkpoint_key("tx", "tx_sat_r1_z17-part0000")
        self.assertEqual(b2, "outland-35state-staging")
        self.assertEqual(k2, "checkpoints/tx/tx_sat_r1_z17-part0000.json")

        # All 15 prod states must be rejected (lower & upper)
        for st in EXISTING_15_STATES:
            with self.assertRaises((StagingIsolationError, ValueError)):
                validate_sat_r2_key(st, f"{st}_sat_r1_z17.pmtiles")
            with self.assertRaises((StagingIsolationError, ValueError)):
                validate_sat_r2_key(st.upper(), f"{st}_sat_r1_z17.pmtiles")

        # Prod bucket must be rejected
        for bad_bucket in ("outland-mt-packs", "outland-co-packs", "outland-tx-packs"):
            with self.assertRaises(StagingIsolationError):
                validate_sat_r2_key("tx", "tx_sat_r1_z17.pmtiles", bucket=bad_bucket)

        # Path traversal rejected
        with self.assertRaises(StagingIsolationError):
            validate_sat_r2_key("tx", "../../outland-mt-packs/mt_sat.pmtiles")

    def test_04_forbidden_imagery_and_sas_redaction(self) -> None:
        from pipeline.sat.guards import (
            ForbiddenImagerySourceError,
            assert_allowed_imagery_source,
            redact_secrets,
        )

        forbidden_urls = [
            "s3://naip-analytic/tx/2022/100cm/rgbir/m_3009742_ne.tif",
            "https://naip-visualization.s3.us-west-2.amazonaws.com/foo.tif",
            "https://naip-source.s3.amazonaws.com/foo.tif",
            "s3://sentinel-s2-l2a/tiles/6/V/UN/2024/7/1/0/TCI.jp2",
            "https://geodata.hawaii.gov/arcgis/rest/services/Imagery/Vivid_2022/ImageServer",
            "https://geodata.hawaii.gov/arcgis/rest/services/Imagery/Vivid_2020/ImageServer",
            "https://geodata.hawaii.gov/arcgis/rest/services/Imagery/WV2_2018/ImageServer",
            "https://gis.dnr.alaska.gov/terrapixel/cubeserv/OIM_BDL",
            "https://coast.noaa.gov/arcgis/rest/services/CoastalImagery/ImageServer",
            "https://imagery.nationalmap.gov/arcgis/rest/services/USGSNAIPPlus/ImageServer/exportImage",
        ]
        for u in forbidden_urls:
            with self.assertRaises(ForbiddenImagerySourceError, msg=f"Failed to block forbidden URL: {u}"):
                assert_allowed_imagery_source(u)

        # Allowed URLs must pass
        allowed_urls = [
            "https://planetarycomputer.microsoft.com/api/stac/v1/search",
            "https://naipeuwest.blob.core.windows.net/naip/v002/tx/2022/tx_060cm_2022/30097/m_3009742_ne_14_060_20220512.tif",
            "https://sentinel-cogs.s3.us-west-2.amazonaws.com/sentinel-s2-l2a-cogs/6/V/UN/2024/7/S2A_6VUN_20240715_0_L2A/TCI.tif",
            "https://vtopendata-prd.s3.us-east-2.amazonaws.com/Imagery/2023_15cm_LeafOFF_4Band.tif",
            "https://basemap.nationalmap.gov/arcgis/rest/services/USGSImageryOnly/MapServer/tile/10/300/200",
        ]
        for u in allowed_urls:
            self.assertEqual(assert_allowed_imagery_source(u), u)

        # SAS signature redaction
        sample_sas = "https://naipeuwest.blob.core.windows.net/naip/foo.tif?st=2026-01-01&se=2026-01-02&sig=AbCdEfGhIjKlMnOpQrStUvWxYz123456%3D"
        red = redact_secrets(sample_sas)
        self.assertNotIn("AbCdEfGhIjKlMnOpQrStUvWxYz123456", red)

    def test_05_disk_guard_aborts_and_cleans_temp(self) -> None:
        from pipeline.sat.guards import DiskSpaceGuardError, enforce_disk_floor

        with tempfile.TemporaryDirectory(prefix="verify_sat_disk_") as td:
            scratch = Path(td) / "scratch_to_clean"
            scratch.mkdir()
            (scratch / "temp.bin").write_bytes(b"0" * 1024)

            fake_usage = shutil._ntuple_diskusage(
                total=500 * 1024**3,
                used=492 * 1024**3,
                free=8 * 1024**3,  # 8 GiB < 15 GiB floor
            )
            with mock.patch("shutil.disk_usage", return_value=fake_usage):
                with self.assertRaises(DiskSpaceGuardError):
                    enforce_disk_floor(td, min_free_gb=15.0, cleanup_paths=[scratch])
            self.assertFalse(scratch.exists(), "Disk guard failed to clean up scratch before aborting!")


class TestSatPlannerAndCrossModule(unittest.TestCase):
    def test_06_plan_hi_ak_de_and_orchestrator_compat(self) -> None:
        from pipeline.sat import plan_state_sat

        # HI: r4 (Big Island) gets mpc_naip hd,z17; r1-r3 outer islands skip z17 by policy and use xyz fallback for hd
        hi_plan = plan_state_sat("hi", registry_path=REGISTRY_PATH, layers="hd,z17")
        self.assertEqual(hi_plan["stateCode"], "hi")
        r4_shards = [s for s in hi_plan["shards"] if s.get("regionId") == "r4" and not s.get("skipped_policy")]
        self.assertTrue(len(r4_shards) >= 1)
        self.assertEqual(r4_shards[0]["provider"], "mpc_naip")
        self.assertEqual(r4_shards[0]["layers"], "hd,z17")
        # Outer islands r1, r2, r3 must have skipped_policy for z17 and NOT use Maxar
        skipped_rids = {p["regionId"] for p in hi_plan["skippedPolicies"]}
        self.assertEqual(skipped_rids, {"r1", "r2", "r3"})
        for s in hi_plan["shards"]:
            self.assertNotIn("vivid", json.dumps(s).lower())
            self.assertNotIn("maxar", json.dumps(s).lower())

        # AK hd: z14-15 capped, r8 antimeridian included, aws_sentinel_cogs
        ak_hd = plan_state_sat("ak", registry_path=REGISTRY_PATH, layers="hd")
        rids = {s["regionId"] for s in ak_hd["shards"] if not s.get("skipped_policy")}
        self.assertIn("r8", rids, "AK antimeridian region r8 missing from hd plan!")
        for s in ak_hd["shards"]:
            if not s.get("skipped_policy"):
                self.assertEqual(s["provider"], "aws_sentinel_cogs")
                self.assertEqual(s["zoomRange"], {"minZoom": 14, "maxZoom": 15})

        # AK z17: verify compatibility with BOTH stage-sat.yml AND orchestrator.py!
        ak_z17 = plan_state_sat("ak", registry_path=REGISTRY_PATH, layers="z17")
        self.assertEqual(len(ak_z17["skippedPolicies"]), 8)

        # Simulate orchestrator.py:696-716 parsing ak_z17 plan JSON!
        raw_shards = ak_z17.get("parts") or ak_z17.get("shards") or []
        runnable = []
        skipped_count = 0
        for s in raw_shards:
            if not isinstance(s, dict):
                continue
            rid = str(s.get("region") or s.get("regionId") or "")
            if not rid:
                continue
            if s.get("skipped_policy"):
                skipped_count += 1
                continue
            runnable.append(s)
        all_skipped_by_policy = (len(runnable) == 0 and skipped_count > 0)
        self.assertTrue(
            all_skipped_by_policy,
            "CROSS-MODULE BUG: plan_state_sat('ak', layers='z17') omits skipped_policy entries from "
            "'shards', causing orchestrator.py:715 to crash with '0 runnable shards' instead of "
            "marking ak/z17 as skipped_policy!",
        )

        # Also verify plan["matrix"] excludes skipped_policy entries so stage-sat.yml won't launch them
        self.assertEqual(ak_z17["matrix"], [])

    def test_06b_ak_sat_base_antimeridian_and_polygon_clipping(self) -> None:
        from shapely.geometry import box as box_fn
        from shapely.ops import unary_union
        from pipeline.sat.cog_engine import (
            SAT_BASE_CLIP_MIN_ZOOM,
            build_sat_part,
            count_sat_base_tiles,
            enumerate_sat_base_tiles,
            get_state_bboxes,
            plan_state_sat,
        )
        from pipeline.sat.pmtiles_stream import DirectPMTilesWriter, lat2y, lon2x, verify_sat_pmtiles
        from pipeline.orchestrator import r2_sync

        # 1. get_state_bboxes('ak') MUST include BOTH Western Hemisphere and Western Aleutians r8 (antimeridianBbox)
        ak_bboxes = get_state_bboxes("ak", registry_path=REGISTRY_PATH)
        self.assertEqual(len(ak_bboxes), 2, f"Expected 2 AK bboxes (main + antimeridianBbox), got {ak_bboxes}")
        self.assertLess(ak_bboxes[0][2], 0.0)
        self.assertGreater(ak_bboxes[1][0], 170.0)
        self.assertAlmostEqual(ak_bboxes[1][0], 172.35, places=2)

        # 2. Unclipped enumeration covers Western Aleutians r8 (Attu Island ~172.95E, 52.88N) with zero duplicates
        attu_z6 = (6, lon2x(172.95, 6), lat2y(52.88, 6))
        attu_z10 = (10, lon2x(172.95, 10), lat2y(52.88, 10))
        attu_z13 = (13, lon2x(172.95, 13), lat2y(52.88, 13))
        ocean_z8 = (8, lon2x(-172.0, 8), lat2y(56.0, 8))
        ocean_z10 = (10, lon2x(-172.0, 10), lat2y(56.0, 10))
        ocean_z13 = (13, lon2x(-172.0, 13), lat2y(56.0, 13))
        anch_z13 = (13, lon2x(-149.9, 13), lat2y(61.2, 13))

        unclipped_cnt = count_sat_base_tiles(ak_bboxes, z_min=0, z_max=13)
        self.assertGreater(unclipped_cnt, 1_500_000)

        # 3. Polygon-clipped AK sat_base (z0..z8 rectangular overview, z9..z13 clipped to buffered regions)
        #    Synthetic GeoJSON with mainland r2 polygon + Western Aleutians r8 island polygon (excluding open ocean!)
        r2_poly = box_fn(-151.0, 60.5, -148.5, 62.0)
        r8_poly = box_fn(172.7, 52.7, 173.4, 53.05)
        fc = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {"regionId": "r2", "kind": "buffered_2mi", "bbox": list(r2_poly.bounds)},
                    "geometry": r2_poly.__geo_interface__,
                },
                {
                    "type": "Feature",
                    "properties": {"regionId": "r8", "kind": "buffered_2mi", "bbox": list(r8_poly.bounds)},
                    "geometry": r8_poly.__geo_interface__,
                },
            ],
        }
        clip_geom = unary_union([r2_poly, r8_poly])
        clipped_jobs = enumerate_sat_base_tiles(
            ak_bboxes,
            z_min=0,
            z_max=13,
            clip_geom=clip_geom,
            clip_min_zoom=SAT_BASE_CLIP_MIN_ZOOM,
        )
        clipped_set = set(clipped_jobs)
        # Zero duplicate tiles across hemispheres/zooms and exact parity with count_sat_base_tiles()
        self.assertEqual(len(clipped_jobs), len(clipped_set))
        self.assertEqual(
            len(clipped_jobs),
            count_sat_base_tiles(ak_bboxes, z_min=0, z_max=13, clip_geom=clip_geom, clip_min_zoom=SAT_BASE_CLIP_MIN_ZOOM),
        )
        # Massive ocean-tile pruning vs unclipped 1.53M
        self.assertLess(len(clipped_jobs), 50_000)
        # z0..z8 stay rectangular (ocean overview tile kept + r8 z6 kept)
        self.assertIn(ocean_z8, clipped_set)
        self.assertIn(attu_z6, clipped_set)
        # z9..z13 drop open Bering Sea ocean while keeping 100% of mainland r2 and Western Aleutians r8!
        self.assertNotIn(ocean_z10, clipped_set)
        self.assertNotIn(ocean_z13, clipped_set)
        self.assertIn(anch_z13, clipped_set)
        self.assertIn(attu_z10, clipped_set)
        self.assertIn(attu_z13, clipped_set)

        # 4. plan_state_sat() + build_sat_part(dry_run=True) with explicit --regions-geojson AND R2 auto-load
        with tempfile.TemporaryDirectory(prefix="verify_ak_sat_base_") as td:
            geo_path = Path(td) / "ak_regions_buffered.geojson"
            geo_path.write_text(json.dumps(fc), encoding="utf-8")

            plan = plan_state_sat(
                "ak",
                registry_path=REGISTRY_PATH,
                regions_geojson=geo_path,
                layers="sat_base",
                auto_load_regions_r2=False,
            )
            self.assertEqual(len(plan["shards"]), 1)
            sh = plan["shards"][0]
            self.assertTrue(sh["polygonClipped"])
            self.assertEqual(len(sh["bboxes"]), 2)
            # Note: load_state_regions keeps registry r1,r3..r7 without geom + r2,r8 with geom
            self.assertLess(sh["estimatedTiles"], unclipped_cnt)

            dry_explicit = build_sat_part(
                "ak",
                "statewide",
                layers="sat_base",
                registry_path=REGISTRY_PATH,
                regions_geojson=geo_path,
                out_dir=td,
                dry_run=True,
                min_free_gb=1.0,
                auto_load_regions_r2=False,
            )
            self.assertTrue(dry_explicit["polygonClipped"])
            self.assertEqual(dry_explicit["plannedTiles"], sh["estimatedTiles"])
            self.assertEqual(len(dry_explicit["bboxes"]), 2)

            # Auto-load states/ak/regions/ak_regions_buffered.geojson from R2 when regions_geojson is omitted
            with mock.patch("pipeline.orchestrator.r2_sync.read_json_object", return_value=fc) as m_read:
                dry_auto = build_sat_part(
                    "ak",
                    "statewide",
                    layers="sat_base",
                    registry_path=REGISTRY_PATH,
                    regions_geojson=None,
                    out_dir=td,
                    dry_run=True,
                    min_free_gb=1.0,
                    auto_load_regions_r2=True,
                )
            m_read.assert_called_once()
            self.assertEqual(m_read.call_args[0][0], "states/ak/regions/ak_regions_buffered.geojson")
            self.assertTrue(dry_auto["polygonClipped"])
            self.assertEqual(dry_auto["plannedTiles"], dry_explicit["plannedTiles"])

            # 5. PMTiles writer + verifier accept dual-hemisphere AK archive (mainland + r8 Attu)
            ak_pm = Path(td) / "ak_sat_base_z0_13.pmtiles"
            tile_b = _make_webp_tile(77)
            with DirectPMTilesWriter(ak_pm, tile_type=TileType.WEBP, min_free_gb=1.0) as w:
                w.write_tile(0, 0, 0, tile_b)
                w.write_tile(*attu_z6, tile_b)
                w.write_tile(*anch_z13, tile_b)
                w.write_tile(*attu_z13, tile_b)
                w.finalize(metadata={"name": "AK Dual Hemisphere Test", "format": "webp"})
            sv = verify_sat_pmtiles(ak_pm, expected_min_zoom=0, expected_max_zoom=13, run_go_pmtiles=False)
            self.assertTrue(sv["ok"], sv["errors"])
            with mock.patch("shutil.which", return_value=None):
                hdr_info = r2_sync.verify_pmtiles_header_quick(ak_pm)
                self.assertEqual(hdr_info["addressed_tiles"], 4)


class TestDirectPMTilesWriterAndVerifier(unittest.TestCase):
    def test_07a_multizoom_tight_bbox(self) -> None:
        from pipeline.sat.pmtiles_stream import DirectPMTilesWriter

        with tempfile.TemporaryDirectory(prefix="verify_sat_pmt_bbox_") as td:
            out_base = Path(td) / "de_sat_base_test.pmtiles"
            tile_bytes = _make_webp_tile(101)
            with DirectPMTilesWriter(out_base, tile_type=TileType.WEBP, min_free_gb=1.0) as w:
                # z0/0/0 covers the whole world, while z13 tiles are strictly in Delaware (~-75.5, 39.1)
                w.write_tile(0, 0, 0, tile_bytes)
                w.write_tile(13, 2376, 3113, tile_bytes)
                w.write_tile(13, 2377, 3113, tile_bytes)
                res = w.finalize(metadata={"name": "DE Base Test", "format": "webp"})

            lon_span = res.bbox[2] - res.bbox[0]
            self.assertLess(
                lon_span,
                2.0,
                f"Multi-zoom header bbox inflated to world ({res.bbox}) because z0/0/0 was unioned "
                f"instead of using tight max_zoom bounds!",
            )

    def test_07b_torn_journal_resume(self) -> None:
        from pipeline.sat.pmtiles_stream import DirectPMTilesWriter

        with tempfile.TemporaryDirectory(prefix="verify_sat_pmt_res_") as td:
            td_path = Path(td)
            out_res = td_path / "resume_test.pmtiles"
            rdir = td_path / ".resume_test.partial"
            w1 = DirectPMTilesWriter(out_res, tile_type=TileType.WEBP, resume_dir=rdir, min_free_gb=1.0)
            w1.write_unit_batch(0, [(17, 39100, 47400, _make_webp_tile(1)), (17, 39101, 47400, _make_webp_tile(2))])
            w1.close(cleanup=False)
            # Append a simulated torn/truncated journal line (power loss mid-write)
            with (rdir / "journal.jsonl").open("a", encoding="utf-8") as jf:
                jf.write('{"u":1,"t":[[17,9999')
            w2 = DirectPMTilesWriter(out_res, tile_type=TileType.WEBP, resume_dir=rdir, min_free_gb=1.0)
            self.assertEqual(w2.completed_units, {0})
            w2.write_unit_batch(1, [(17, 39102, 47400, _make_webp_tile(3))])
            res2 = w2.finalize(metadata={"name": "Resume Test", "format": "webp"}, cleanup_resume_dir=True)
            self.assertEqual(res2.tile_count, 3)
            self.assertFalse(rdir.exists(), "resume_dir should be cleaned after successful finalize")

            vres = validators.validate_pmtiles(
                out_res,
                expected_min_zoom=17,
                expected_max_zoom=17,
                expected_tile_type="webp",
                expected_webp_codec="VP8",
                expected_image_size=(256, 256),
                require_clustered=True,
                reject_all_black=True,
            )
            self.assertTrue(vres.ok, f"Resumed PMTiles failed validator: {vres.errors}")

    def test_07c_finalize_failure_preserves_resume(self) -> None:
        from pipeline.sat.pmtiles_stream import DirectPMTilesWriter

        with tempfile.TemporaryDirectory(prefix="verify_sat_pmt_fail_") as td:
            td_path = Path(td)
            out_fail = td_path / "fail_finalize.pmtiles"
            rdir_fail = td_path / ".fail_finalize.partial"
            w3 = DirectPMTilesWriter(out_fail, tile_type=TileType.WEBP, resume_dir=rdir_fail, min_free_gb=1.0)
            w3.write_unit_batch(0, [(17, 39100, 47400, _make_webp_tile(11))])
            with mock.patch("os.replace", side_effect=OSError("simulated disk full on atomic rename")):
                with self.assertRaises(OSError):
                    w3.finalize(metadata={"name": "Fail Test"}, cleanup_resume_dir=True)
            self.assertTrue(
                rdir_fail.exists() and (rdir_fail / "z17.tiles.bin").exists() and (rdir_fail / "journal.jsonl").exists(),
                "DATA LOSS BUG: DirectPMTilesWriter.finalize() deleted resume_dir / z17.tiles.bin even though finalize failed!",
            )

    def test_07d_verify_sat_pmtiles_stride(self) -> None:
        from pipeline.sat.pmtiles_stream import DirectPMTilesWriter, verify_sat_pmtiles

        with tempfile.TemporaryDirectory(prefix="verify_sat_pmt_stride_") as td:
            out_stride = Path(td) / "stride_test.pmtiles"
            good_tile = _make_webp_tile(55)
            black_tile = Image.new("RGB", (256, 256), (0, 0, 0))
            bbuf = io.BytesIO()
            black_tile.save(bbuf, format="WEBP", quality=74, method=1)
            black_bytes = bbuf.getvalue()
            with DirectPMTilesWriter(out_stride, tile_type=TileType.WEBP, min_free_gb=1.0) as ws:
                for i in range(40):
                    # First 20 tiles valid, last 20 tiles all-black!
                    ws.write_tile(17, 39100 + i, 47400, good_tile if i < 20 else black_bytes)
                ws.finalize(metadata={"name": "Stride Test", "format": "webp"})
            sv = verify_sat_pmtiles(out_stride, sample_limit=8, run_go_pmtiles=False)
            self.assertFalse(
                sv["ok"],
                "BUG in verify_sat_pmtiles() stride loop (pmtiles_stream.py:726): failed to sample past "
                "first 8 tiles and missed 20 all-black tiles in the second half of the archive!",
            )


class TestSatLiveMicroIntegration(unittest.TestCase):
    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_08_live_conus_single_pass_hd_z17_and_resume(self) -> None:
        from pipeline.sat import build_sat_part

        with tempfile.TemporaryDirectory(prefix="verify_sat_live_conus_") as td:
            out_dir = Path(td)
            # Tiny 1-supertile VT/CONUS NAIP bbox
            bbox = [-72.60, 44.24, -72.56, 44.28]
            res = build_sat_part(
                state_code="vt",
                region_id="r1",
                layers="hd,z17",
                bbox=bbox,
                out_dir=out_dir,
                threads=4,
                max_supertiles=1,
                resume=True,
                min_free_gb=15.0,
            )
            self.assertEqual(res["status"], "completed")
            self.assertTrue(res["singlePassPyramid"])
            self.assertEqual(len(res["artifacts"]), 2)
            self.assertEqual(len(res["checkpoints"]), 2)

            by_layer = {a["layer"]: a for a in res["artifacts"]}
            self.assertIn("z17", by_layer)
            self.assertIn("hd", by_layer)

            # Independently validate BOTH PMTiles with our validators.py!
            v_z17 = validators.validate_pmtiles(
                by_layer["z17"]["path"],
                expected_min_zoom=17,
                expected_max_zoom=17,
                expected_tile_type="webp",
                expected_webp_codec="VP8",
                expected_image_size=(256, 256),
                require_clustered=True,
                reject_all_black=True,
            )
            self.assertTrue(v_z17.ok, f"z17 PMTiles validation errors: {v_z17.errors}")

            v_hd = validators.validate_pmtiles(
                by_layer["hd"]["path"],
                expected_min_zoom=14,
                expected_max_zoom=16,
                expected_tile_type="webp",
                expected_webp_codec="VP8",
                expected_image_size=(256, 256),
                require_clustered=True,
                reject_all_black=True,
            )
            self.assertTrue(v_hd.ok, f"hd PMTiles validation errors: {v_hd.errors}")

            # Validate BOTH emitted ShardCheckpoints against docs/manifest_schema.json Draft 2020-12!
            for cp in res["checkpoints"]:
                cp_file = out_dir / f"{cp['shardId']}.checkpoint.json"
                self.assertTrue(cp_file.exists())
                mv = validators.validate_manifest(cp_file)
                self.assertTrue(mv.ok, f"ShardCheckpoint schema errors: {mv.errors}")

            # Verify --resume returns skipped_existing immediately!
            res_again = build_sat_part(
                state_code="vt",
                region_id="r1",
                layers="hd,z17",
                bbox=bbox,
                out_dir=out_dir,
                threads=4,
                max_supertiles=1,
                resume=True,
                min_free_gb=15.0,
            )
            self.assertEqual(res_again["status"], "skipped_existing")

            # Verify --resume --upload-r2 MUST NOT skip upload if remote object is missing!
            with mock.patch("pipeline.sat.cog_engine._try_r2_object_exists", return_value=None):
                with mock.patch("pipeline.sat.cog_engine._try_upload_artifact") as mock_up:
                    mock_up.return_value = {"uploaded": True}
                    res_up = build_sat_part(
                        state_code="vt",
                        region_id="r1",
                        layers="hd,z17",
                        bbox=bbox,
                        out_dir=out_dir,
                        threads=4,
                        max_supertiles=1,
                        resume=True,
                        upload_r2=True,
                        min_free_gb=15.0,
                    )
                    self.assertTrue(
                        mock_up.called,
                        "RESUME+UPLOAD BUG: build_sat_part(resume=True, upload_r2=True) skipped "
                        "R2 upload when local files existed even though remote R2 object was MISSING!",
                    )

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_09_live_ak_sentinel2_z14_15(self) -> None:
        from pipeline.sat import build_sat_part

        with tempfile.TemporaryDirectory(prefix="verify_sat_live_ak_") as td:
            out_dir = Path(td)
            # Tiny bbox near Anchorage, AK
            ak_bbox = [-149.95, 61.18, -149.85, 61.24]
            res = build_sat_part(
                state_code="ak",
                region_id="r2",
                layers="hd,z17",
                bbox=ak_bbox,
                out_dir=out_dir,
                threads=4,
                max_supertiles=1,
                min_free_gb=15.0,
            )
            self.assertEqual(res["status"], "completed")
            # z17 must be skipped_policy, hd must be aws_sentinel_cogs z14-15!
            self.assertTrue(any(s["layer"] == "z17" and s["status"] == "skipped_policy" for s in res["skipped"]))
            self.assertEqual(len(res["artifacts"]), 1)
            art = res["artifacts"][0]
            self.assertEqual(art["layer"], "hd")
            self.assertEqual(art["provider"], "aws_sentinel_cogs")
            self.assertEqual(art["minZoom"], 14)
            self.assertEqual(art["maxZoom"], 15)

            v_ak = validators.validate_pmtiles(
                art["path"],
                expected_min_zoom=14,
                expected_max_zoom=15,
                expected_tile_type="webp",
                expected_webp_codec="VP8",
                expected_image_size=(256, 256),
                require_clustered=True,
                reject_all_black=True,
            )
            self.assertTrue(v_ak.ok, f"AK Sentinel-2 PMTiles validation errors: {v_ak.errors}")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_10_live_benchmark_cli_and_fairness(self) -> None:
        with tempfile.TemporaryDirectory(prefix="verify_sat_bench_") as td:
            out_json = Path(td) / "bench_sat.json"
            # Exact invocation used by pipeline/ops/benchmark_runner.py (with max-supertiles=2 for fast CI check)
            cmd = [
                sys.executable,
                "-m",
                "pipeline.sat.cli",
                "benchmark",
                "--bbox",
                "-72.60,44.24,-72.56,44.28",
                "--zoom",
                "17",
                "--max-supertiles",
                "2",
                "--compare-legacy",
                "--out",
                str(out_json),
            ]
            proc = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=180)
            self.assertEqual(proc.returncode, 0, f"Benchmark CLI failed:\nSTDOUT:{proc.stdout}\nSTDERR:{proc.stderr}")
            self.assertTrue(out_json.exists())
            data = json.loads(out_json.read_text(encoding="utf-8"))

            # Verify zero SAS tokens leaked in JSON or stdout/stderr
            combined = proc.stdout + proc.stderr + out_json.read_text(encoding="utf-8")
            self.assertNotIn("sig=", combined, "Raw SAS token leaked in benchmark output!")
            self.assertTrue(data["newEngine"]["allVerified"])
            self.assertEqual(data["newEngine"]["mbtilesIntermediateBytes"], 0)
            self.assertGreater(data["newEngine"]["z17TilesPerSec"], 0)

            # Fairness check: headline speedup_vs_imageserver_x and speedup_vs_v2_x must NOT
            # divide (z17+hd) tile count by legacy (z17-only) tile rate (apples-to-oranges)!
            comp_v1 = data["comparisons"].get("newVsLegacyV1ImageServer") or {}
            comp_v2 = data["comparisons"].get("newVsLegacyV2") or {}
            if comp_v1:
                self.assertEqual(
                    data["speedup_vs_imageserver_x"],
                    comp_v1["perRunnerZ17SpeedupX"],
                    f"BENCHMARK FAIRNESS BUG: top-level speedup_vs_imageserver_x ({data['speedup_vs_imageserver_x']}) "
                    f"uses totalPyramid (z17+hd) divided by z17-only legacy v1 instead of apples-to-apples "
                    f"perRunnerZ17SpeedupX ({comp_v1['perRunnerZ17SpeedupX']})!",
                )
            if comp_v2:
                self.assertEqual(
                    data["speedup_vs_v2_x"],
                    comp_v2["perRunnerZ17SpeedupX"],
                    f"BENCHMARK FAIRNESS BUG: top-level speedup_vs_v2_x ({data['speedup_vs_v2_x']}) "
                    f"uses totalPyramid (z17+hd) divided by z17-only legacy v2 instead of apples-to-apples "
                    f"perRunnerZ17SpeedupX ({comp_v2['perRunnerZ17SpeedupX']})!",
                )


if __name__ == "__main__":
    unittest.main(verbosity=2)
