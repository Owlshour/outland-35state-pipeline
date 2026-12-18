"""Independent verification & live smoke-test suite for eng-lidar (pipeline/lidar/)."""
from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import validators as V
import pipeline.lidar as lidar_pkg
from pipeline.lidar import cog_3dep, engine, geo, guards, mapterhorn, sources, terrarium


class TestEngLidarStaticAndGuards(unittest.TestCase):
    def test_static_safety_scan(self):
        res = V.scan_directory_safety(ROOT / "pipeline" / "lidar")
        self.assertTrue(res.ok, res.errors)

    def test_required_exports(self):
        for name in (
            "plan_state_lidar",
            "build_terrain_base",
            "build_terrain_hd",
            "encode_terrarium_rgb",
            "decode_terrarium_rgb",
        ):
            self.assertTrue(hasattr(lidar_pkg, name), f"Missing required export: {name}")

    def test_prod15_z9_requester_pays_and_mpc_blocks(self):
        # Prod 15 states rejected
        for st in ("mt", "id", "wy", "co", "va"):
            with self.assertRaises(guards.StagingIsolationError):
                engine.plan_state_lidar(st)
        # z9 blocks strictly rejected
        for bad_bk in ("9-100-200", "5-10-10", "10-0-0"):
            with self.assertRaises(ValueError):
                geo.parse_block_key(bad_bk)
        # Requester-pays S3 traps rejected
        for bad_url in (
            "s3://usgs-lidar/Projects/test.tif",
            "https://usgs-lidar.s3.amazonaws.com/x.tif",
            "s3://naip-analytic/tx/file.tif",
        ):
            with self.assertRaises(ValueError):
                sources.assert_allowed_source_url(bad_url)
        # Frozen MPC bare-earth collections blocked
        for bad_col in ("3dep-lidar-dtm", "3dep-seamless"):
            with self.assertRaises(ValueError):
                sources.query_mpc_supplementary_lidar((-122.9, 47.0, -122.8, 47.1), collections=(bad_col,))

    def test_disk_guard_behavior(self):
        res = V.verify_disk_guard_callable(guards.check_disk_free_space, min_free_gb=15.0)
        self.assertTrue(res.ok, res.errors)

    def test_terrarium_vp8l_roundtrip_and_nodata_rejection(self):
        elev = np.array([[-86.0, 0.0], [1542.375, 6190.5]], dtype=np.float32)
        webp = terrarium.encode_terrarium_webp(elev)
        self.assertEqual(V.detect_webp_codec(webp), "VP8L")
        decoded = terrarium.decode_terrarium_bytes(webp)
        self.assertLess(float(np.max(np.abs(decoded - elev))), 0.01)

        # Unmasked -9999 sentinel fails elevation validator
        bad_grid = np.full((64, 64), -9999.0, dtype=np.float32)
        rep = terrarium.validate_elevation_grid(bad_grid)
        self.assertFalse(rep.valid)

    def test_plan_ak_antimeridian_and_hi(self):
        ak = engine.plan_state_lidar("ak")
        self.assertGreater(ak["hdBlockCount"], 50)
        xs = {int(b["blockKey"].split("-")[1]) for b in ak["blocks"]}
        self.assertIn(0, xs, "AK plan missing west-hemisphere Aleutian block x=0")
        self.assertIn(127, xs, "AK plan missing east-hemisphere antimeridian Aleutian block x=127")
        for b in ak["blocks"]:
            self.assertTrue(b["blockKey"].startswith(("6-", "7-", "8-")))

        hi = engine.plan_state_lidar("hi")
        self.assertGreater(hi["hdBlockCount"], 0)


class TestEngLidarConcurrencyAndResumeBugs(unittest.TestCase):
    def test_remote_cog_reader_concurrent_open_no_duplicate_ifds(self):
        """Concurrent sample_lonlat_grid calls on the same RemoteCOGReader must NOT duplicate self.ifds."""
        import struct
        item = sources.ElevationSourceItem(
            item_id="fake", source_kind="tnm_13as_cog",
            href="https://prd-tnm.s3.amazonaws.com/fake.tif",
            bbox=(-73.0, 44.0, -72.0, 45.0), resolution_m=10.0,
        )
        rdr = cog_3dep.RemoteCOGReader(item)

        # Build a minimal valid tiled float32 Classic TIFF header in memory
        pixel_scale = struct.pack("<3d", 0.01, 0.01, 0.0)
        tiepoint = struct.pack("<6d", 0.0, 0.0, 0.0, -73.0, 45.0, 0.0)
        geokeys = struct.pack("<12H", 1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4269)
        tile_raw = np.full((16, 16), 250.0, dtype="<f4").tobytes()
        entries = sorted([
            (256, 4, 1, 16), (257, 4, 1, 16), (258, 3, 1, 32), (259, 3, 1, 1),
            (277, 3, 1, 1), (322, 4, 1, 16), (323, 4, 1, 16), (339, 3, 1, 3),
            (324, 4, 1, "DATA"), (325, 4, 1, len(tile_raw)),
            (33550, 12, 3, pixel_scale), (33922, 12, 6, tiepoint), (34735, 3, 12, geokeys),
        ])
        ifd_off = 8
        ifd_sz = 2 + len(entries) * 12 + 4
        extra_off = ifd_off + ifd_sz
        extra_tot = sum(len(v) for _, _, _, v in entries if isinstance(v, bytes))
        data_off = extra_off + extra_tot
        buf = bytearray(b"II" + struct.pack("<HIH", 42, ifd_off, len(entries)))
        cur = extra_off
        extras = bytearray()
        for t, dt, cnt, val in entries:
            if val == "DATA":
                val = data_off
            if isinstance(val, bytes):
                buf.extend(struct.pack("<HHII", t, dt, cnt, cur))
                extras.extend(val)
                cur += len(val)
            else:
                buf.extend(struct.pack("<HHII", t, dt, cnt, int(val)))
        buf.extend(struct.pack("<I", 0))
        buf.extend(extras)
        buf.extend(tile_raw)
        tiff_bytes = bytes(buf)

        fetch_calls = 0
        async def fake_fetch(session, sem, offset, length, retries=3):
            nonlocal fetch_calls
            fetch_calls += 1
            await asyncio.sleep(0.01)  # Yield so concurrent coroutines race into open()
            return tiff_bytes[offset:offset + length]

        rdr._fetch_range = fake_fetch  # type: ignore[method-assign]

        async def _run():
            sem = asyncio.Semaphore(8)
            await asyncio.gather(*(rdr.open(None, sem) for _ in range(8)))  # type: ignore[arg-type]

        asyncio.run(_run())
        self.assertEqual(len(rdr.ifds), 1, f"Concurrent open() duplicated IFDs: got {len(rdr.ifds)} instead of 1 (fetches={fetch_calls})")

    def test_build_hd_auto_resume_does_not_fallback_to_prd_tnm_when_z8_children_already_done(self):
        """If a z7 block's z8 children already exist on resume, source='auto' MUST NOT rebuild via prd-tnm."""
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            # Simulate Mapterhorn returning [] because all z8 children were skipped_existing
            with (
                mock.patch.object(engine, "extract_mapterhorn_hd_block_smart", return_value=[]),
                mock.patch.object(engine, "build_terrarium_pmtiles_from_prd_tnm") as mock_tnm,
            ):
                # Pre-populate 4 completed z8 children in CheckpointStore + files on disk
                ckpt = guards.CheckpointStore(td_p / "lidar_checkpoint.json")
                for _, sx, sy in geo.z7_to_z8_children(20, 45):
                    fn = f"wa_terrain_hd_8-{sx}-{sy}.pmtiles"
                    fp = td_p / fn
                    fp.write_bytes(b"X" * 20_000)
                    ckpt.mark_completed(f"terrain_hd_8-{sx}-{sy}", {"sizeBytes": 20_000})

                engine.build_terrain_hd(
                    "wa", out_dir=td_p, block="7-20-45", source="auto", resume=True,
                )
                self.assertEqual(
                    mock_tnm.call_count, 0,
                    "build_terrain_hd(source='auto', resume=True) falsely fell back to prd-tnm when z8 children were already done!",
                )


class TestEngLidarLiveSmoke(unittest.TestCase):
    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_live_ri_base_and_resume(self):
        """Live Mapterhorn RI build-base + independent VP8L/Terrarium/schema verification + resume skip."""
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            res = engine.build_terrain_base("ri", out_dir=td_p, download_threads=16, resume=True)
            self.assertEqual(res["status"], "completed")
            pm = Path(res["localPath"])
            self.assertTrue(pm.exists())

            # Independent verification via tests/code/validators.py
            vr = V.validate_pmtiles(
                pm,
                expected_tile_type="webp",
                expected_webp_codec="VP8L",
                expected_image_size=(512, 512),
                require_clustered=True,
                expected_min_zoom=0,
                expected_max_zoom=12,
                expected_bbox=[-71.95, 41.10, -71.05, 42.05],
                terrain_encoding="terrarium",
                elevation_range_m=(-100.0, 6250.0),
            )
            self.assertTrue(vr.ok, vr.errors)

            # Validate emitted ShardCheckpoint against locked manifest_schema.json
            cp_file = td_p / "checkpoints" / "terrain_base_z0_12.json"
            mr = V.validate_manifest(cp_file, schema_path=ROOT / "docs" / "manifest_schema.json")
            self.assertTrue(mr.ok, mr.errors)

            # Resume-after-completion must skip cleanly without re-downloading
            res2 = engine.build_terrain_base("ri", out_dir=td_p, download_threads=16, resume=True)
            self.assertEqual(res2["status"], "skipped_existing")

    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_live_vt_prd_tnm_1m_cog_and_benchmark_fairness(self):
        """Live USGS prd-tnm 1m/10m COG build on Vermont default bbox + benchmark fairness audit."""
        vt_bbox = (-72.62, 44.24, -72.57, 44.28)
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            res = engine.build_terrain_hd(
                "vt",
                out_dir=td_p,
                bbox_override=vt_bbox,
                source="prd-tnm",
                min_zoom=14,
                max_zoom=14,
                download_threads=12,
                resume=True,
            )
            self.assertEqual(res["status"], "completed")
            self.assertGreaterEqual(res["builtCount"], 1)
            art = res["artifacts"][0]
            pm = td_p / art["filename"]
            vr = V.validate_pmtiles(
                pm,
                expected_tile_type="webp",
                expected_webp_codec="VP8L",
                expected_image_size=(512, 512),
                require_clustered=True,
                expected_min_zoom=14,
                expected_max_zoom=14,
                expected_bbox=list(vt_bbox),
                terrain_encoding="terrarium",
                elevation_range_m=(50.0, 1500.0),  # Montpelier VT ~150m-600m
            )
            self.assertTrue(vr.ok, vr.errors)
            # Verify 1m COG was actually used (not silently dropped due to EPSG:6347!)
            used = art["provenance"]["urls"]
            has_1m = any("/1m/" in u or "1m" in u.lower() for u in used)
            print(f"[VT prd-tnm sources_used ({len(used)}): {used[:3]}, has_1m={has_1m}]")
            self.assertTrue(has_1m, f"Expected 1m USGS 3DEP COG to be used for VT, got only: {used}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
