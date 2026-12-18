"""Offline regression & behavioral unit tests for Pass 3 P1 fixes in `outland-35state-pipeline`.

All tests are 100% offline (zero live network, R2, or GitHub calls) and verify:
  - P1-1: KY Turkey Bay OHV Area coords [-88.07, 36.75] are INCLUDED in `normalize_usfs_ohv_feature`
          (both trail & road) while STILL EXCLUDED in `normalize_usfs_mtb_feature`.
  - P1-2: `sync_ledger_from_r2.is_sat_state_complete()` requires BOTH `s["filename"]` and
          `s["secondaryFilename"]` (when non-empty) across all 35 states.
  - AK/HI sat_base root-cause fix: `_fetch_xyz_tiles_async()` bottom-up synthesizes missing mid-zoom
          parent tiles when upstream `USGSImageryOnly` returns HTTP 404 (AK z9-z11 cascade from z12;
          HI z9 partial coastal tiles from z10 + z8 ocean ancestor), keeps open ocean omitted,
          preserves `DirectPMTilesWriter` bucket append offsets, and passes `verify_sat_pmtiles` +
          real `pmtiles verify`.
  - Bonus hygiene: `deploy_github_cloud.py --dry-run --offline` runs strictly offline without `gh`
          CLI calls and refuses `--offline --execute`.
"""
from __future__ import annotations

import asyncio
import io
import json
import mmap
import re
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
from PIL import Image
from pmtiles.reader import Reader
from pmtiles.tile import TileType

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.core import vector_tiler
from pipeline.ops import progress_ledger, sync_ledger_from_r2
from pipeline.sat import cog_engine, pmtiles_stream
from pipeline.trails_rec.gov_builder import normalize_usfs_mtb_feature, normalize_usfs_ohv_feature

REGISTRY_PATH = ROOT / "catalog" / "registry_35states.json"


def _png_bytes(rgb: tuple[int, int, int], *, size: int = 256) -> bytes:
    arr = np.empty((size, size, 3), dtype=np.uint8)
    arr[:, :, 0] = rgb[0]
    arr[:, :, 1] = rgb[1]
    arr[:, :, 2] = rgb[2]
    buf = io.BytesIO()
    Image.fromarray(arr, mode="RGB").save(buf, format="PNG")
    return buf.getvalue()


def _rgba_half_land_png_bytes(land_rgb: tuple[int, int, int], *, size: int = 256) -> bytes:
    arr = np.zeros((size, size, 4), dtype=np.uint8)
    # Left half is opaque island land; right half is transparent ocean (0,0,0,0)
    arr[:, : size // 2, 0] = land_rgb[0]
    arr[:, : size // 2, 1] = land_rgb[1]
    arr[:, : size // 2, 2] = land_rgb[2]
    arr[:, : size // 2, 3] = 255
    buf = io.BytesIO()
    Image.fromarray(arr, mode="RGBA").save(buf, format="PNG")
    return buf.getvalue()


def _rgba_blank_png_bytes(*, size: int = 256) -> bytes:
    arr = np.zeros((size, size, 4), dtype=np.uint8)
    buf = io.BytesIO()
    Image.fromarray(arr, mode="RGBA").save(buf, format="PNG")
    return buf.getvalue()


class _FakeAioResp:
    def __init__(self, status: int, body: bytes = b"") -> None:
        self.status = status
        self._body = body

    async def read(self) -> bytes:
        return self._body

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class _FakeAioSession:
    """In-memory mock for `aiohttp.ClientSession` matching `/tile/{z}/{y}/{x}` URLs."""

    _RX = re.compile(r"/tile/(\d+)/(\d+)/(\d+)$")

    def __init__(self, tile_table: dict[tuple[int, int, int], tuple[int, bytes]]) -> None:
        self._tile_table = tile_table
        self.requested: list[tuple[int, int, int]] = []

    def get(self, url: str):
        m = self._RX.search(url)
        if not m:
            return _FakeAioResp(404)
        z, y, x = int(m.group(1)), int(m.group(2)), int(m.group(3))
        self.requested.append((z, x, y))
        status, body = self._tile_table.get((z, x, y), (404, b""))
        return _FakeAioResp(status, body)

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False


class TestPass3Fixes(unittest.TestCase):
    def test_p1_1_ky_turkey_bay_included_in_ohv_still_excluded_in_mtb(self) -> None:
        tb_ohv_trail = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-88.07, 36.75], [-88.06, 36.76]]},
            "properties": {
                "NAME": "Turkey Bay Trail 1",
                "ID": "TB-01",
                "ATV": "open",
                "SEASONAL": "yearlong",
                "ADMINORG": "0860",
            },
        }
        tb_ohv_road = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-88.07, 36.75], [-88.05, 36.755]]},
            "properties": {
                "NAME": "Turkey Bay Road 167",
                "ID": "167",
                "PASSENGER": "open",
                "SEASONAL": "yearlong",
                "ADMINORG": "0860",
            },
        }
        tb_mtb = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-88.07, 36.75], [-88.06, 36.76]]},
            "properties": {
                "TRAIL_NAME": "Turkey Bay Connector",
                "TRAIL_TYPE": "TERRA",
                "BICYCLE_MANAGED": "01/01-12/31",
                "SEGMENT_LENGTH": 1.1,
            },
        }
        outside_ky_ohv = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-84.50, 37.80], [-84.49, 37.81]]},
            "properties": {
                "NAME": "Daniel Boone Trail 1",
                "ID": "DB-01",
                "ATV": "open",
                "SEASONAL": "yearlong",
                "ADMINORG": "0802",
            },
        }
        outside_ky_mtb = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-84.50, 37.80], [-84.49, 37.81]]},
            "properties": {
                "TRAIL_NAME": "Daniel Boone Singletrack",
                "TRAIL_TYPE": "TERRA",
                "BICYCLE_MANAGED": "01/01-12/31",
                "SEGMENT_LENGTH": 1.5,
            },
        }

        # Turkey Bay OHV features MUST be included for KY (both trail & road)
        res_trail = normalize_usfs_ohv_feature(tb_ohv_trail, route_type="trail", state_code="ky")
        self.assertIsNotNone(res_trail)
        assert res_trail is not None
        self.assertEqual(res_trail["properties"]["name"], "Turkey Bay Trail 1")
        self.assertEqual(res_trail["properties"]["vehicleClass"], "atv_50")
        self.assertEqual(res_trail["properties"]["stateCode"], "ky")

        res_road = normalize_usfs_ohv_feature(tb_ohv_road, route_type="road", state_code="ky")
        self.assertIsNotNone(res_road)
        assert res_road is not None
        self.assertEqual(res_road["properties"]["stateCode"], "ky")

        # Turkey Bay MTB feature MUST remain hard-excluded for KY (W4L2-04 preserved)
        self.assertIsNone(normalize_usfs_mtb_feature(tb_mtb, state_code="ky"))

        # Outside Turkey Bay in KY remains included in both OHV & MTB
        self.assertIsNotNone(normalize_usfs_ohv_feature(outside_ky_ohv, route_type="trail", state_code="ky"))
        self.assertIsNotNone(normalize_usfs_mtb_feature(outside_ky_mtb, state_code="ky"))

    def test_p1_2_is_sat_state_complete_requires_secondary_filename_all_35_states(self) -> None:
        # Targeted checks for RI (1 shard), DE (2 shards), HI (mixed outer-island HD + Big Island hd,z17), AK (HD only)
        for st in ("ri", "de", "hi"):
            plan = cog_engine.plan_state_sat(st, registry_path=REGISTRY_PATH, layers="hd,z17", auto_load_regions_r2=False)
            primaries = {s["filename"] for s in plan["shards"] if not s.get("skipped_policy") and s.get("filename")}
            secondaries = {
                s["secondaryFilename"]
                for s in plan["shards"]
                if not s.get("skipped_policy") and s.get("secondaryFilename")
            }
            self.assertTrue(primaries, f"{st} should have primary sat shards")
            self.assertTrue(secondaries, f"{st} should have secondaryFilename z14_16 HD shards")
            sat_base = f"{st}_sat_base_z0_13.pmtiles"

            # sat_base + all z17 primaries ONLY (missing all z14_16 secondaries) MUST return False!
            self.assertFalse(
                sync_ledger_from_r2.is_sat_state_complete(st, {sat_base, *primaries}, registry_path=REGISTRY_PATH),
                f"{st} wrongly marked sat complete while missing secondaryFilename shards: {sorted(secondaries)}",
            )

            # Missing even 1 secondaryFilename shard MUST return False!
            drop_one = sorted(secondaries)[0]
            partial_sec = secondaries - {drop_one}
            self.assertFalse(
                sync_ledger_from_r2.is_sat_state_complete(
                    st, {sat_base, *primaries, *partial_sec}, registry_path=REGISTRY_PATH
                ),
                f"{st} wrongly marked sat complete while missing {drop_one}",
            )

            # Missing sat_base even with all primaries + secondaries MUST return False!
            self.assertFalse(
                sync_ledger_from_r2.is_sat_state_complete(st, primaries | secondaries, registry_path=REGISTRY_PATH)
            )

            # Complete once sat_base + ALL primaries + ALL secondaries exist!
            self.assertTrue(
                sync_ledger_from_r2.is_sat_state_complete(
                    st, {sat_base, *primaries, *secondaries}, registry_path=REGISTRY_PATH
                )
            )

        # Full 35-state sweep: 34/35 states have secondaryFilename shards and must reject primary-only ready sets
        states_with_secondary = 0
        for st in progress_ledger.TARGET_35_STATES:
            layers = "hd" if st == "ak" else "hd,z17"
            plan = cog_engine.plan_state_sat(st, registry_path=REGISTRY_PATH, layers=layers, auto_load_regions_r2=False)
            primaries = {s["filename"] for s in plan["shards"] if not s.get("skipped_policy") and s.get("filename")}
            secondaries = {
                s["secondaryFilename"]
                for s in plan["shards"]
                if not s.get("skipped_policy") and s.get("secondaryFilename")
            }
            sat_base = f"{st}_sat_base_z0_13.pmtiles"
            if secondaries:
                states_with_secondary += 1
                self.assertFalse(
                    sync_ledger_from_r2.is_sat_state_complete(st, {sat_base, *primaries}, registry_path=REGISTRY_PATH),
                    f"{st} must not be complete without secondaryFilename shards",
                )
            else:
                self.assertEqual(st, "ak")
            self.assertTrue(
                sync_ledger_from_r2.is_sat_state_complete(
                    st, {sat_base, *primaries, *secondaries}, registry_path=REGISTRY_PATH
                ),
                f"{st} should be complete with sat_base + all primary & secondary shards",
            )
        self.assertEqual(states_with_secondary, 34)

    def test_sat_base_midzoom_404_parent_backfill_ak_cascade_and_hi_coastal(self) -> None:
        pmtiles_bin = vector_tiler.find_pmtiles_bin()
        url_tpl = "https://basemap.nationalmap.gov/arcgis/rest/services/USGSImageryOnly/MapServer/tile/{z}/{y}/{x}"

        with tempfile.TemporaryDirectory(prefix="test_sat_base_backfill_") as td:
            td_p = Path(td)

            # --- Case A: AK Anchorage z9-z11 HTTP 404 cascade backfilled bottom-up from z12 ---
            # Anchorage hierarchy:
            #   z8 (21, 72)   -> HTTP 200
            #   z9 (42, 145)  -> HTTP 404 (plus Juneau z9 (64, 153) -> HTTP 200 so z9 bucket is mixed!)
            #   z10 (85, 290) -> HTTP 404
            #   z11 (171, 580)-> HTTP 404
            #   z12 (342..343, 1160..1161) -> HTTP 200 (4 crisp green/brown land tiles)
            # Plus Bering Sea open ocean (9, 11, 160) & descendants -> ALL 404 (must stay omitted!)
            land_png = _png_bytes((68, 128, 82))
            juneau_png = _png_bytes((90, 110, 130))
            ak_tiles: dict[tuple[int, int, int], tuple[int, bytes]] = {
                (8, 21, 72): (200, land_png),
                (9, 64, 153): (200, juneau_png),
                (12, 342, 1160): (200, land_png),
                (12, 343, 1160): (200, land_png),
                (12, 342, 1161): (200, land_png),
                (12, 343, 1161): (200, land_png),
            }
            ak_jobs = [
                (8, 21, 72),
                (9, 42, 145),
                (9, 64, 153),
                (9, 11, 160),  # open ocean: 0 children -> must NOT be synthesized
                (10, 85, 290),
                (10, 22, 320),
                (11, 171, 580),
                (12, 342, 1160),
                (12, 343, 1160),
                (12, 342, 1161),
                (12, 343, 1161),
            ]
            ak_out = td_p / "ak_sat_base_z0_13.pmtiles"
            fake_ak_sess = _FakeAioSession(ak_tiles)

            with (
                mock.patch("pipeline.sat.pmtiles_stream.enforce_disk_floor"),
                mock.patch("aiohttp.ClientSession", return_value=fake_ak_sess),
            ):
                with pmtiles_stream.DirectPMTilesWriter(ak_out, tile_type=TileType.WEBP, min_free_gb=0.0) as writer:
                    written, http_errs, nodata_404 = asyncio.run(
                        cog_engine._fetch_xyz_tiles_async(url_tpl, ak_jobs, writer, quality=75, concurrency=8)
                    )
                    res = writer.finalize(metadata={"name": "AK sat_base test", "format": "webp"})

            self.assertEqual(http_errs, 0)
            # 6 fetched + 3 backfilled (z11, z10, z9 for Anchorage) = 9 written; 2 ocean 404s remain nodata
            self.assertEqual(written, 9)
            self.assertEqual(nodata_404, 2)
            self.assertEqual(res.tile_count, 9)
            self.assertTrue(res.clustered)

            with ak_out.open("rb") as fh:
                mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                try:
                    reader = Reader(lambda off, length, _m=mm: _m[off : off + length])
                    for tz, tx, ty in ((9, 42, 145), (10, 85, 290), (11, 171, 580), (9, 64, 153), (12, 342, 1161)):
                        raw = reader.get(tz, tx, ty)
                        self.assertIsNotNone(raw, f"Expected tile ({tz}, {tx}, {ty}) to be present in AK archive")
                        assert raw is not None
                        with Image.open(io.BytesIO(raw)) as im:
                            self.assertEqual(im.size, (256, 256))
                            arr = np.asarray(im.convert("RGB"), dtype=np.uint8)
                            self.assertGreater(float(arr.mean()), 20.0)
                    # Open ocean tiles with 0 children MUST remain absent
                    self.assertIsNone(reader.get(9, 11, 160))
                    self.assertIsNone(reader.get(10, 22, 320))
                finally:
                    mm.close()

            v_ak = pmtiles_stream.verify_sat_pmtiles(
                ak_out, expected_min_zoom=8, expected_max_zoom=12, run_go_pmtiles=bool(pmtiles_bin)
            )
            self.assertTrue(v_ak["ok"], f"AK sat_base verify failed: {v_ak['errors']}")

            # --- Case B: HI Honolulu z9 HTTP 404 backfilled from partial z10 coastal RGBA children + z8 ocean ancestor ---
            ocean_blue_png = _png_bytes((20, 60, 120))
            oahu_coast_png = _rgba_half_land_png_bytes((70, 150, 60))
            oahu_land_png = _png_bytes((80, 160, 70))
            blank_ocean_png = _rgba_blank_png_bytes()

            hi_tiles: dict[tuple[int, int, int], tuple[int, bytes]] = {
                (8, 15, 112): (200, ocean_blue_png),
                (9, 31, 224): (404, b""),
                (10, 62, 448): (200, oahu_coast_png),  # NW: half green land, half transparent ocean
                (10, 63, 448): (200, blank_ocean_png), # NE: all-transparent ocean -> filtered as blank 404!
                (10, 62, 449): (200, oahu_land_png),   # SW: green land
                (10, 63, 449): (200, oahu_land_png),   # SE: green land
            }
            hi_jobs = [
                (8, 15, 112),
                (9, 31, 224),
                (10, 62, 448),
                (10, 63, 448),
                (10, 62, 449),
                (10, 63, 449),
            ]
            hi_out = td_p / "hi_sat_base_z0_13.pmtiles"
            fake_hi_sess = _FakeAioSession(hi_tiles)

            with (
                mock.patch("pipeline.sat.pmtiles_stream.enforce_disk_floor"),
                mock.patch("aiohttp.ClientSession", return_value=fake_hi_sess),
            ):
                with pmtiles_stream.DirectPMTilesWriter(hi_out, tile_type=TileType.WEBP, min_free_gb=0.0) as writer:
                    written_hi, errs_hi, nodata_hi = asyncio.run(
                        cog_engine._fetch_xyz_tiles_async(url_tpl, hi_jobs, writer, quality=75, concurrency=8)
                    )
                    res_hi = writer.finalize(metadata={"name": "HI sat_base test", "format": "webp"})

            self.assertEqual(errs_hi, 0)
            # 4 fetched (z8 + 3 non-blank z10) + 1 synthesized z9 = 5 written; 1 blank z10 remains nodata
            self.assertEqual(written_hi, 5)
            self.assertEqual(nodata_hi, 1)
            self.assertEqual(res_hi.tile_count, 5)

            with hi_out.open("rb") as fh:
                mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                try:
                    reader = Reader(lambda off, length, _m=mm: _m[off : off + length])
                    z9_raw = reader.get(9, 31, 224)
                    self.assertIsNotNone(z9_raw, "HI Honolulu z9 tile (9, 31, 224) must be synthesized!")
                    assert z9_raw is not None
                    with Image.open(io.BytesIO(z9_raw)) as im:
                        arr = np.asarray(im.convert("RGB"), dtype=np.uint8)
                finally:
                    mm.close()
                # NE quadrant (missing child (10, 63, 448)) must inherit blue ocean from z8 (B > R and not black!)
                ne_quad = arr[16:112, 144:240]
                self.assertGreater(float(ne_quad[:, :, 2].mean()), 80.0, "Missing NE ocean quadrant should inherit z8 blue")
                self.assertGreater(float(ne_quad[:, :, 2].mean()), float(ne_quad[:, :, 0].mean()) + 40.0)
                # SW quadrant (present green land child (10, 62, 449)) must retain crisp green z10 land!
                sw_quad = arr[144:240, 16:112]
                self.assertGreater(float(sw_quad[:, :, 1].mean()), 120.0, "Present SW land quadrant should keep z10 green")
                self.assertGreater(float(sw_quad[:, :, 1].mean()), float(sw_quad[:, :, 2].mean()) + 40.0)

            v_hi = pmtiles_stream.verify_sat_pmtiles(
                hi_out, expected_min_zoom=8, expected_max_zoom=10, run_go_pmtiles=bool(pmtiles_bin)
            )
            self.assertTrue(v_hi["ok"], f"HI sat_base verify failed: {v_hi['errors']}")

    def test_direct_pmtiles_writer_read_bucket_tile_preserves_append_offset(self) -> None:
        with tempfile.TemporaryDirectory(prefix="test_bucket_read_") as td:
            out_pm = Path(td) / "bucket_io.pmtiles"
            p1 = b"RIFF0001WEBPVP8_TILE_ONE_PAYLOAD"
            p2 = b"RIFF0002WEBPVP8_TILE_TWO_PAYLOAD"
            p3 = b"RIFF0003WEBPVP8_TILE_THREE_PAYLOAD"
            with mock.patch("pipeline.sat.pmtiles_stream.enforce_disk_floor"):
                with pmtiles_stream.DirectPMTilesWriter(out_pm, tile_type=TileType.WEBP, min_free_gb=0.0) as w:
                    t1 = w.write_tile(10, 5, 6, p1)
                    w.write_tile(10, 6, 6, p2)
                    tmap = w.get_bucket_tile_map(10)
                    off1, len1 = tmap[t1]
                    # Read back first tile mid-stream, then append a third tile to the SAME zoom bucket
                    self.assertEqual(w.read_bucket_tile(10, off1, len1), p1)
                    w.write_tile(10, 7, 6, p3)
                    w.finalize()

            with out_pm.open("rb") as fh:
                mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                try:
                    reader = Reader(lambda off, length: mm[off : off + length])
                    self.assertEqual(reader.get(10, 5, 6), p1)
                    self.assertEqual(reader.get(10, 6, 6), p2)
                    self.assertEqual(reader.get(10, 7, 6), p3)
                finally:
                    mm.close()

    def test_deploy_github_cloud_offline_mode_and_execute_guard(self) -> None:
        proc_ok = subprocess.run(
            [sys.executable, "pipeline/ops/deploy_github_cloud.py", "--org", "OutlandMaps-Staging", "--dry-run", "--offline"],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc_ok.returncode, 0, proc_ok.stderr)
        data = json.loads(proc_ok.stdout)
        self.assertTrue(data["gh_status"].get("skipped_offline"))
        self.assertTrue(data["live_slot_probe"].get("skipped_offline"))
        self.assertEqual(data["selected_max_parallel"], 8)

        proc_bad = subprocess.run(
            [
                sys.executable,
                "pipeline/ops/deploy_github_cloud.py",
                "--org",
                "OutlandMaps-Staging",
                "--execute",
                "--confirm-public-repo",
                "--offline",
            ],
            cwd=str(ROOT),
            capture_output=True,
            text=True,
            timeout=30,
        )
        self.assertEqual(proc_bad.returncode, 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
