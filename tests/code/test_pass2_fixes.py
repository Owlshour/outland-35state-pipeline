"""Offline regression & behavioral unit tests for Pass 2 P0/P1/P2 fixes in `outland-35state-pipeline`.

All tests are 100% offline (zero live network, R2, or GitHub calls) and verify:
  - P0-1: tippecanoe temp output ends literally in `.tmp.pmtiles` across all 3 vector compilers
  - P0-2: Alaska `_harvest_public_hunt` does not raise TypeError when `eff_bbox` is None
  - P0-3: All 4 antimeridian PMTiles writers emit `min_lon_e7 < max_lon_e7`, keep mainland
          `center_lon` (~-152 deg), and pass real `pmtiles verify` (rc=0)
  - P1-1: `sync_ledger_from_r2.sync_from_r2()` iterates allowlisted prefixes (never `""`)
  - P1-2: Multipart Range downloader rejects HTTP 200 / mismatched `Content-Range` for `start > 0`
          and cleanly falls back to single-stream download without corrupting data
  - P1-3: `arcgis_fast` parses each response using its own `req_fmt` despite concurrent `use_esri_json` flips
  - P1-4: Remaining live R2 manifest writers (`mt_prospect_builder`, `split_region_pmtiles`,
          `heal_parcel_gov_flags`) use conditional `IfMatch` CAS + 412 retry preserving concurrent writes
  - P2:   `.github/workflows/stage-{core,lidar,national,sat}.yml` use `sed -n '1p'` + `test -n "$PMTILES_URL"`
"""
from __future__ import annotations

import argparse
import asyncio
import gzip
import hashlib
import io
import json
import mmap
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from pmtiles.reader import Reader
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from shapely.geometry import MultiPolygon, box, mapping

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.core import arcgis_fast, download, heal_parcel_gov_flags, state_harvester, vector_tiler
from pipeline.lidar import terrarium
from pipeline.ops import split_region_pmtiles, sync_ledger_from_r2
from pipeline.orchestrator import r2_sync
from pipeline.prospect import mt_prospect_builder
from pipeline.sat import pmtiles_stream
from pipeline.trails_rec import common_trails
from tests.code import validators

REGISTRY_PATH = ROOT / "catalog" / "registry_35states.json"


class _FakePreconditionFailed(Exception):
    def __init__(self) -> None:
        super().__init__("PreconditionFailed")
        self.response = {
            "Error": {
                "Code": "PreconditionFailed",
                "Message": "At least one of the pre-conditions you specified did not hold",
            },
            "ResponseMetadata": {"HTTPStatusCode": 412},
        }


def _make_tiny_mvt_pmtiles(path: Path, tiles: list[tuple[int, int, int, bytes]], bbox: list[float]) -> None:
    with path.open("wb") as fh:
        w = PMTilesWriter(fh)
        for tid, data in sorted((zxy_to_tileid(z, x, y), d) for (z, x, y, d) in tiles):
            w.write_tile(tid, data)
        w.finalize(
            {
                "tile_type": TileType.MVT,
                "tile_compression": Compression.GZIP,
                "min_zoom": min(t[0] for t in tiles),
                "max_zoom": max(t[0] for t in tiles),
                "min_lon_e7": int(round(bbox[0] * 1e7)),
                "min_lat_e7": int(round(bbox[1] * 1e7)),
                "max_lon_e7": int(round(bbox[2] * 1e7)),
                "max_lat_e7": int(round(bbox[3] * 1e7)),
                "center_zoom": min(t[0] for t in tiles),
                "center_lon_e7": int(round(((bbox[0] + bbox[2]) * 0.5) * 1e7)),
                "center_lat_e7": int(round(((bbox[1] + bbox[3]) * 0.5) * 1e7)),
            },
            {"format": "pbf", "vector_layers": [{"id": "water", "minzoom": 0, "maxzoom": 14, "fields": {}}]},
        )


class TestPass2P0Fixes(unittest.TestCase):
    def test_p0_1_tippecanoe_temp_path_ends_in_tmp_pmtiles_all_three_compilers(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            gj = td_p / "layer.geojsonl"
            gj.write_text(
                json.dumps({
                    "type": "Feature",
                    "properties": {"id": "1"},
                    "geometry": mapping(box(-100.0, 40.0, -99.5, 40.5)),
                }) + "\n",
                encoding="utf-8",
            )
            seen_o_args: list[tuple[str, Path]] = []

            def _ok_tippe(cmd, **kw):
                if cmd[0] == "/usr/local/bin/tippecanoe":
                    o_arg = cmd[cmd.index("-o") + 1]
                    seen_o_args.append((o_arg, Path(o_arg)))
                    Path(o_arg).write_bytes(b"PMTiles\x03FAKE_VALID_PMTILES")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            # 1. compile_parcels_pmtiles
            out_parcels = td_p / "de_parcels.pmtiles"
            with (
                mock.patch("pipeline.core.vector_tiler.assert_disk_space"),
                mock.patch("pipeline.core.vector_tiler.find_tippecanoe_bin", return_value="/usr/local/bin/tippecanoe"),
                mock.patch("pipeline.core.vector_tiler.find_pmtiles_bin", return_value=None),
                mock.patch("subprocess.run", side_effect=_ok_tippe),
            ):
                vector_tiler.compile_parcels_pmtiles(gj, out_parcels, feature_count=5)
            self.assertTrue(out_parcels.exists())

            # 2. compile_public_hunt_pmtiles
            out_hunt = td_p / "de_public_hunt.pmtiles"
            with (
                mock.patch("pipeline.core.vector_tiler.assert_disk_space"),
                mock.patch("pipeline.core.vector_tiler.find_tippecanoe_bin", return_value="/usr/local/bin/tippecanoe"),
                mock.patch("pipeline.core.vector_tiler.find_pmtiles_bin", return_value=None),
                mock.patch("subprocess.run", side_effect=_ok_tippe),
            ):
                vector_tiler.compile_public_hunt_pmtiles({"public_lands": gj}, out_hunt)
            self.assertTrue(out_hunt.exists())

            # 3. compile_trails_pmtiles
            out_trails = td_p / "de_trails_gov.pmtiles"
            feats = {
                "ohv_trails": [
                    {
                        "type": "Feature",
                        "properties": {"name": "Trail 1"},
                        "geometry": {"type": "LineString", "coordinates": [[-75.5, 39.1], [-75.4, 39.2]]},
                    }
                ]
            }
            with (
                mock.patch("pipeline.trails_rec.common_trails.ensure_free_disk"),
                mock.patch("pipeline.trails_rec.common_trails.find_tippecanoe_bin", return_value="/usr/local/bin/tippecanoe"),
                mock.patch("pipeline.trails_rec.common_trails.find_pmtiles_bin", return_value=None),
                mock.patch("subprocess.run", side_effect=_ok_tippe),
            ):
                common_trails.compile_trails_pmtiles(feats, out_trails, work_dir=td_p / "work")
            self.assertTrue(out_trails.exists())

            self.assertEqual(len(seen_o_args), 3)
            expected_outs = [out_parcels, out_hunt, out_trails]
            for (o_str, o_path), final_out in zip(seen_o_args, expected_outs):
                self.assertTrue(o_str.endswith(".tmp.pmtiles"), f"tippecanoe -o must end in .tmp.pmtiles, got {o_str!r}")
                self.assertNotEqual(o_path, final_out)
                self.assertFalse(o_path.exists(), f"Temp tippecanoe output left behind: {o_path}")

    def test_p0_2_ak_harvest_public_hunt_handles_none_eff_bbox(self) -> None:
        reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
        ak_cfg = reg.get("states", reg)["ak"]
        self.assertTrue(ak_cfg.get("antimeridianBbox"))

        captured_fallback: list[list[float] | None] = []

        def _fake_compile_hunt(layer_paths, out_pmtiles, *, fallback_bbox=None, min_free_gb=15.0):
            captured_fallback.append(fallback_bbox)
            return {"backend": "mock", "pmtiles_verified": True}

        ak_poly = MultiPolygon([box(-179.99, 51.0, -129.9, 71.6), box(172.0, 51.0, 179.99, 55.5)])
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            nat_dir = td_p / "nat"
            work_dir = td_p / "work"
            norm_dir = td_p / "norm"
            ready_dir = td_p / "ready"
            for d in (nat_dir, work_dir, norm_dir, ready_dir):
                d.mkdir(parents=True, exist_ok=True)
            with (
                mock.patch(
                    "pipeline.core.state_harvester._fetch_bulk_or_rest_features",
                    new=mock.AsyncMock(return_value=([], [])),
                ),
                mock.patch(
                    "pipeline.core.state_harvester.compile_public_hunt_pmtiles",
                    side_effect=_fake_compile_hunt,
                ),
            ):
                res = asyncio.run(
                    state_harvester._harvest_public_hunt(
                        "ak",
                        ak_cfg,
                        nat_dir,
                        ak_poly,
                        work_dir,
                        norm_dir,
                        ready_dir,
                        clip_bbox=None,
                        build_pmtiles=True,
                    )
                )
        self.assertEqual(len(captured_fallback), 1)
        self.assertEqual(captured_fallback[0], list(ak_cfg["bbox"]))
        self.assertEqual(res["compile_info"]["backend"], "mock")

    def test_p0_3_all_four_antimeridian_writers_pass_real_pmtiles_verify(self) -> None:
        pmtiles_bin = vector_tiler.find_pmtiles_bin()
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            archives: list[tuple[str, Path]] = []

            # 1. state_harvester._merge_pmtiles_archives (AK mainland + Western Aleutians)
            main_pm = td_p / "ak_main.pmtiles"
            anti_pm = td_p / "ak_anti.pmtiles"
            merged_pm = td_p / "ak_basemap.pmtiles"
            _make_tiny_mvt_pmtiles(
                main_pm,
                [(6, x, 18, gzip.compress(f"m{x}".encode())) for x in (3, 4, 5, 6, 7)],
                [-163.125, 55.7, -135.0, 61.6],
            )
            _make_tiny_mvt_pmtiles(
                anti_pm,
                [(6, 62, 20, gzip.compress(b"attu"))],
                [168.75, 51.6, 174.375, 55.7],
            )
            state_harvester._merge_pmtiles_archives([main_pm, anti_pm], merged_pm)
            archives.append(("state_harvester._merge_pmtiles_archives", merged_pm))

            # 2. pmtiles_stream.DirectPMTilesWriter (sat)
            sat_pm = td_p / "ak_sat_base.pmtiles"
            with mock.patch("pipeline.sat.pmtiles_stream.enforce_disk_floor"):
                with pmtiles_stream.DirectPMTilesWriter(sat_pm, min_free_gb=0.0) as w:
                    for x in (3, 4, 5, 6, 7):
                        w.write_tile(6, x, 18, b"RIFF1234WEBPVP8 ")
                    w.write_tile(6, 62, 20, b"RIFF1234WEBPVP8 ")
                    w.finalize()
            archives.append(("pmtiles_stream.DirectPMTilesWriter", sat_pm))

            # 3. terrarium.DirectTerrariumPMTilesWriter (lidar)
            ter_pm = td_p / "ak_terrain.pmtiles"
            coords = sorted((zxy_to_tileid(6, x, y), 6, x, y) for (x, y) in [(3, 18), (4, 18), (5, 18), (6, 18), (7, 18), (62, 20)])
            with terrarium.DirectTerrariumPMTilesWriter(ter_pm, name="ak_terrain") as tw:
                for tid, z, x, y in coords:
                    tw.write_tile_by_id(tid, z, x, y, b"RIFF1234WEBPVP8L")
                tw.finalize()
            archives.append(("terrarium.DirectTerrariumPMTilesWriter", ter_pm))

            # 4. common_trails.compile_trails_pmtiles (trails_rec)
            tr_pm = td_p / "ak_trails_rec.pmtiles"
            tr_feats = {
                "ohv_trails": [
                    {
                        "type": "Feature",
                        "properties": {"name": f"Mainland {i}"},
                        "geometry": {"type": "LineString", "coordinates": [[-153.0 + i * 0.4, 61.5], [-152.7 + i * 0.4, 61.6]]},
                    }
                    for i in range(6)
                ] + [
                    {
                        "type": "Feature",
                        "properties": {"name": "Attu Island"},
                        "geometry": {"type": "LineString", "coordinates": [[173.1, 52.8], [173.2, 52.9]]},
                    }
                ]
            }
            with (
                mock.patch("pipeline.trails_rec.common_trails.ensure_free_disk"),
                mock.patch("pipeline.trails_rec.common_trails.find_tippecanoe_bin", return_value=None),
            ):
                common_trails.compile_trails_pmtiles(tr_feats, tr_pm, min_zoom=7, max_zoom=7)
            archives.append(("common_trails.compile_trails_pmtiles", tr_pm))

            for label, pm_path in archives:
                with pm_path.open("rb") as fh:
                    mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                    try:
                        hdr = Reader(lambda off, length, _m=mm: _m[off : off + length]).header()
                    finally:
                        mm.close()
                self.assertEqual(hdr["min_lon_e7"], -1800000000, f"{label}: min_lon_e7={hdr['min_lon_e7']}")
                self.assertEqual(hdr["max_lon_e7"], 1800000000, f"{label}: max_lon_e7={hdr['max_lon_e7']}")
                self.assertLess(hdr["min_lon_e7"], hdr["max_lon_e7"], f"{label}: min_lon_e7 >= max_lon_e7")
                self.assertLess(hdr["center_lon_e7"] / 1e7, -140.0, f"{label}: center_lon not over AK mainland: {hdr['center_lon_e7'] / 1e7}")
                if pmtiles_bin:
                    proc = subprocess.run([pmtiles_bin, "verify", str(pm_path)], capture_output=True, text=True)
                    self.assertEqual(
                        proc.returncode,
                        0,
                        f"Real `pmtiles verify` FAILED for {label} ({pm_path.name}): {proc.stderr or proc.stdout}",
                    )


class TestPass2P1AndP2Fixes(unittest.TestCase):
    def test_p1_1_sync_ledger_from_r2_iterates_allowlisted_prefixes_never_empty(self) -> None:
        seen_prefixes: list[str] = []
        fake_s3 = mock.MagicMock()

        def _list_v2(**kw):
            pref = kw.get("Prefix", "")
            seen_prefixes.append(pref)
            if pref == "national/":
                return {"Contents": [{"Key": "national/tiger/us_states.parquet", "Size": 1000, "ETag": '"n1"'}], "IsTruncated": False}
            if pref == "states/":
                return {"Contents": [{"Key": "states/de/ready/de_basemap.pmtiles", "Size": 2000, "ETag": '"s1"'}], "IsTruncated": False}
            if pref == "checkpoints/":
                return {"Contents": [{"Key": "checkpoints/de/core.json", "Size": 300, "ETag": '"c1"'}], "IsTruncated": False}
            if pref == "benchmarks/":
                return {"Contents": [{"Key": "benchmarks/run1.json", "Size": 400, "ETag": '"b1"'}], "IsTruncated": False}
            return {"Contents": [], "IsTruncated": False}

        fake_s3.list_objects_v2.side_effect = _list_v2
        base_ledger = {
            "states": {
                st: {
                    "core": {"status": "pending", "bytes": 0, "objects": 0, "artifacts": []},
                    "lidar": {"status": "pending", "bytes": 0, "objects": 0, "artifacts": []},
                    "sat": {"status": "pending", "bytes": 0, "objects": 0, "artifacts": []},
                }
                for st in sync_ledger_from_r2.ledger.TARGET_35_STATES
            },
            "totals": {},
        }

        with (
            mock.patch.object(r2_sync, "create_r2_client", return_value=fake_s3),
            mock.patch.object(sync_ledger_from_r2.ledger, "load_ledger", return_value=base_ledger),
            mock.patch.object(sync_ledger_from_r2.ledger, "recompute_totals"),
            mock.patch.object(sync_ledger_from_r2.ledger, "_atomic_write_json"),
        ):
            out = sync_ledger_from_r2.sync_from_r2()

        self.assertNotIn("", seen_prefixes)
        self.assertEqual(seen_prefixes, ["national/", "states/", "checkpoints/", "benchmarks/"])
        self.assertEqual(out["totals"]["r2_total_objects_all_prefixes"], 4)
        self.assertEqual(out["totals"]["r2_total_bytes_all_prefixes"], 3700)
        self.assertEqual(out["states"]["de"]["core"]["objects"], 1)
        self.assertEqual(out["checkpoints_in_r2"], {"de": 1})
        self.assertEqual(out["benchmarks"]["objects"], 1)

    def test_p1_2_multipart_range_rejects_http200_and_bad_content_range_and_falls_back(self) -> None:
        class _FakeContent:
            def __init__(self, data: bytes) -> None:
                self._data = data

            async def iter_chunked(self, _n: int):
                yield self._data

        class _FakeResp:
            def __init__(self, status: int, data: bytes, headers: dict[str, str] | None = None) -> None:
                self.status = status
                self.headers = headers or {}
                self.content = _FakeContent(data)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class _FakeSession:
            def __init__(self, handler) -> None:
                self._handler = handler

            def get(self, url, headers=None, **kw):
                return self._handler(url, headers or {})

        full_payload = (b"A" * 512) + (b"B" * 512)
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            part = td_p / "chunk.part"
            part.write_bytes(b"\x00" * 1024)

            # 1. Server returns HTTP 200 on start=512 -> MUST raise _RangeUnsupportedError and NOT overwrite bytes 512..1023 with A's!
            sess_200 = _FakeSession(lambda _u, _h: _FakeResp(200, full_payload))
            with self.assertRaises(download._RangeUnsupportedError):
                asyncio.run(download._download_range_chunk(sess_200, "https://example.com/f.bin", part, 512, 1023, 3, 10.0))
            self.assertEqual(part.read_bytes()[512:], b"\x00" * 512)

            # 2. Server returns HTTP 206 with mismatched Content-Range -> MUST raise _RangeUnsupportedError!
            sess_bad_cr = _FakeSession(lambda _u, _h: _FakeResp(206, b"A" * 512, {"Content-Range": "bytes 0-511/1024"}))
            with self.assertRaises(download._RangeUnsupportedError):
                asyncio.run(download._download_range_chunk(sess_bad_cr, "https://example.com/f.bin", part, 512, 1023, 3, 10.0))
            self.assertEqual(part.read_bytes()[512:], b"\x00" * 512)

            # 3. Server returns HTTP 206 with missing Content-Range -> MUST raise _RangeUnsupportedError!
            sess_no_cr = _FakeSession(lambda _u, _h: _FakeResp(206, b"B" * 512, {}))
            with self.assertRaises(download._RangeUnsupportedError):
                asyncio.run(download._download_range_chunk(sess_no_cr, "https://example.com/f.bin", part, 512, 1023, 3, 10.0))

            # 4. Server returns HTTP 206 with matching Content-Range -> succeeds cleanly!
            sess_ok = _FakeSession(lambda _u, _h: _FakeResp(206, b"B" * 512, {"Content-Range": "bytes 512-1023/1024"}))
            n_written = asyncio.run(download._download_range_chunk(sess_ok, "https://example.com/f.bin", part, 512, 1023, 3, 10.0))
            self.assertEqual(n_written, 512)
            self.assertEqual(part.read_bytes()[512:], b"B" * 512)

            # 5. End-to-end download_file_async: server ignores Range (returns HTTP 200 on every GET) ->
            #    multipart aborts & falls back to single-stream download, yielding byte-exact payload!
            dest = td_p / "fallback.bin"
            fake_session = _FakeSession(lambda _u, _h: _FakeResp(200, full_payload))

            class _FakeClientSessionCM:
                def __init__(self, *args, **kwargs) -> None:
                    pass

                async def __aenter__(self):
                    return fake_session

                async def __aexit__(self, *args):
                    return False

            with (
                mock.patch("pipeline.core.download.assert_disk_space"),
                mock.patch("pipeline.core.download.get_free_disk_gb", return_value=100.0),
                mock.patch("pipeline.core.download.probe_url", new=mock.AsyncMock(return_value=(1024, True, None))),
                mock.patch("shutil.which", return_value=None),
                mock.patch("aiohttp.ClientSession", _FakeClientSessionCM),
            ):
                res = asyncio.run(
                    download.download_file_async(
                        "https://example.com/no_range_honor.bin",
                        dest,
                        connections=2,
                        min_multipart_bytes=100,
                        chunk_bytes=512,
                    )
                )
            self.assertEqual(res.method, "aiohttp-stream-range-fallback")
            self.assertEqual(dest.read_bytes(), full_payload)
            self.assertFalse(dest.with_suffix(".bin.mp.part").exists())

    def test_p1_3_arcgis_fast_req_fmt_async_race_preserves_geojson_and_retries(self) -> None:
        # Scenario A: Worker 1 starts with f="geojson" and yields; Worker 2 fails "geojson",
        # flips shared `use_esri_json = True`, and succeeds with f="json"; Worker 1 then
        # resumes with a valid GeoJSON response and MUST parse it as GeoJSON (NOT esri_to_geojson -> [])!
        async def _run_race() -> tuple[arcgis_fast.HarvestStats, list[dict]]:
            w2_flipped = asyncio.Event()

            async def _fake_get_json(session, url, params, timeout_sec=60.0, max_retries=4):
                if "query" not in url:
                    return {
                        "objectIdField": "OBJECTID",
                        "maxRecordCount": 200,
                        "fields": [{"name": "OBJECTID", "type": "esriFieldTypeOID"}],
                    }
                if "outStatistics" in params:
                    return {"features": [{"attributes": {"min_oid": 1, "max_oid": 400, "cnt_oid": 400}}]}
                where = params.get("where", "")
                fmt = params.get("f")
                if "OBJECTID <= 200" in where:
                    # Slice 1: wait until Slice 2 has flipped shared use_esri_json = True!
                    await w2_flipped.wait()
                    self.assertEqual(fmt, "geojson")
                    return {
                        "type": "FeatureCollection",
                        "features": [
                            {"type": "Feature", "properties": {"OBJECTID": 1, "name": "S1A"}, "geometry": {"type": "Point", "coordinates": [-100.0, 40.0]}},
                            {"type": "Feature", "properties": {"OBJECTID": 2, "name": "S1B"}, "geometry": {"type": "Point", "coordinates": [-100.1, 40.1]}},
                        ],
                    }
                # Slice 2: fail geojson -> trigger EsriJSON fallback -> signal Worker 1
                if fmt == "geojson":
                    raise RuntimeError("GeoJSON unsupported on slice 2")
                w2_flipped.set()
                return {
                    "features": [
                        {"attributes": {"OBJECTID": 201, "name": "S2A"}, "geometry": {"x": -101.0, "y": 41.0}},
                        {"attributes": {"OBJECTID": 202, "name": "S2B"}, "geometry": {"x": -101.1, "y": 41.1}},
                    ]
                }

            with tempfile.TemporaryDirectory() as td:
                out_gj = Path(td) / "race.geojsonl"
                with (
                    mock.patch("pipeline.core.arcgis_fast._get_json", side_effect=_fake_get_json),
                    mock.patch("pipeline.core.arcgis_fast.assert_disk_space"),
                ):
                    stats = await arcgis_fast.harvest_arcgis_layer_async(
                        "https://example.gov/arcgis/rest/services/Race/MapServer/0",
                        out_gj,
                        concurrency=2,
                        min_free_gb=1.0,
                    )
                feats = [json.loads(line) for line in out_gj.read_text(encoding="utf-8").splitlines() if line.strip()]
                return stats, feats

        stats, feats = asyncio.run(_run_race())
        self.assertEqual(stats.failed_slices, 0)
        self.assertEqual(stats.feature_count, 4)
        names = {f["properties"]["name"] for f in feats}
        self.assertEqual(names, {"S1A", "S1B", "S2A", "S2B"})

        # Scenario B: BOTH workers start with f="geojson"; Worker 2 fails first & sets use_esri_json=True,
        # then Worker 1's in-flight f="geojson" ALSO fails -> Worker 1 MUST still retry with f="json"!
        async def _run_dual_fail() -> arcgis_fast.HarvestStats:
            both_started = asyncio.Event()
            started = 0

            async def _fake_get_json(session, url, params, timeout_sec=60.0, max_retries=4):
                nonlocal started
                if "query" not in url:
                    return {"objectIdField": "OBJECTID", "maxRecordCount": 200, "fields": [{"name": "OBJECTID", "type": "esriFieldTypeOID"}]}
                if "outStatistics" in params:
                    return {"features": [{"attributes": {"min_oid": 1, "max_oid": 400, "cnt_oid": 400}}]}
                if params.get("f") == "geojson":
                    started += 1
                    if started >= 2:
                        both_started.set()
                    await both_started.wait()
                    raise RuntimeError("GeoJSON unsupported")
                oid = 1 if "OBJECTID <= 200" in params.get("where", "") else 201
                return {"features": [{"attributes": {"OBJECTID": oid}, "geometry": {"x": -100.0, "y": 40.0}}]}

            with tempfile.TemporaryDirectory() as td:
                out_gj = Path(td) / "dual_fail.geojsonl"
                with (
                    mock.patch("pipeline.core.arcgis_fast._get_json", side_effect=_fake_get_json),
                    mock.patch("pipeline.core.arcgis_fast.assert_disk_space"),
                ):
                    return await arcgis_fast.harvest_arcgis_layer_async(
                        "https://example.gov/arcgis/rest/services/DualFail/MapServer/0",
                        out_gj,
                        concurrency=2,
                        min_free_gb=1.0,
                    )

        stats_b = asyncio.run(_run_dual_fail())
        self.assertEqual(stats_b.failed_slices, 0)
        self.assertEqual(stats_b.feature_count, 2)

    def test_p1_4_r2_cas_if_match_412_retry_remaining_three_writers(self) -> None:
        sha = "d" * 64

        # 1. mt_prospect_builder.publish_mt_prospect_to_r2
        mt_store = {
            "etag": '"mt-v1"',
            "body": json.dumps({"version": "1", "core": {"files": []}, "regions": []}).encode("utf-8"),
        }
        mt_if_matches: list[str | None] = []
        mt_s3 = mock.MagicMock()
        mt_s3.get_object.side_effect = lambda Bucket, Key: {"Body": io.BytesIO(mt_store["body"]), "ETag": mt_store["etag"]}

        def _mt_put(Bucket, Key, Body, ContentType=None, Metadata=None, IfMatch=None):
            mt_if_matches.append(IfMatch)
            if len(mt_if_matches) == 1:
                mt_store["etag"] = '"mt-v2"'
                mt_store["body"] = json.dumps({
                    "version": "2",
                    "core": {"files": []},
                    "regions": [],
                    "trailsRec": {"version": "2026-12-18", "files": [{"name": "mt_trails_gov.pmtiles", "sizeBytes": 99, "sha256": sha}]},
                }).encode("utf-8")
                raise _FakePreconditionFailed()
            mt_store["body"] = Body
            return {}

        mt_s3.put_object.side_effect = _mt_put
        with (
            mock.patch("time.sleep"),
            mock.patch(
                "pipeline.prospect.mt_prospect_builder.upload_to_state_r2",
                side_effect=[
                    {"name": "mt_geology_mining.pmtiles", "sizeBytes": 123, "sha256": sha},
                    {"name": "mt_geology_mining_search.db", "sizeBytes": 456, "sha256": sha},
                ],
            ),
        ):
            mt_prospect_builder.publish_mt_prospect_to_r2(
                Path("mt_geology_mining.pmtiles"),
                Path("mt_geology_mining_search.db"),
                {"historicMines": 10},
                verify_cdn=False,
                client=mt_s3,
            )
        self.assertEqual(mt_if_matches, ['"mt-v1"', '"mt-v2"'])
        mt_final = json.loads(mt_store["body"].decode("utf-8"))
        self.assertIn("trailsRec", mt_final)
        self.assertIn("prospect", mt_final)

        # 2. split_region_pmtiles.cmd_publish_manifest
        split_v1 = {
            "version": "v1",
            "core": {"id": "core", "files": [{"name": "ca_basemap.pmtiles", "sizeBytes": 100, "sha256": sha}]},
            "regions": [
                {"id": "r1", "title": "R1", "subtitle": "R1", "bbox": [-124.25, 39.12, -120.05, 41.98], "hdFiles": [], "lidarFiles": [], "ultraZ17Files": []},
                {"id": "r3", "title": "R3", "subtitle": "R3", "bbox": [-123.8591, 37.2, -117.7, 39.5], "hdFiles": [{"name": "ca_sat_r3_z14_16-part0000.pmtiles", "sizeBytes": 100, "sha256": sha}], "lidarFiles": [], "ultraZ17Files": []},
                {"id": "r5", "title": "R5", "subtitle": "R5", "bbox": [-121.45, 35.15, -115.65, 37.55], "hdFiles": [{"name": "ca_sat_r5_z14_16-part0000.pmtiles", "sizeBytes": 100, "sha256": sha}], "lidarFiles": [], "ultraZ17Files": []},
            ],
        }
        split_v2 = {
            **split_v1,
            "trailsRec": {"version": "2026-12-18", "files": [{"name": "ca_trails_gov.pmtiles", "sizeBytes": 50, "sha256": sha}]},
            "prospect": {"version": "2026-12-18", "files": [{"name": "ca_geology_mining.pmtiles", "sizeBytes": 60, "sha256": sha}]},
        }
        split_ready_names = [
            "ca_sat_r3a_z14_16-part0000.pmtiles", "ca_sat_r3a_z17-part0000.pmtiles",
            "ca_sat_r3b_z14_16-part0000.pmtiles", "ca_sat_r3b_z17-part0000.pmtiles",
            "ca_sat_r5a_z14_16-part0000.pmtiles", "ca_sat_r5a_z17-part0000.pmtiles",
            "ca_sat_r5b_z14_16-part0000.pmtiles", "ca_sat_r5b_z17-part0000.pmtiles",
            "ca_terrain_hd_8-40-97.pmtiles", "ca_terrain_hd_8-41-97.pmtiles",
            "ca_terrain_hd_8-42-97.pmtiles", "ca_terrain_hd_8-42-98.pmtiles",
            "ca_terrain_hd_8-43-99.pmtiles", "ca_terrain_hd_8-43-100.pmtiles",
            "ca_terrain_hd_8-44-99.pmtiles", "ca_terrain_hd_8-44-100.pmtiles",
        ]
        split_store = {
            "states/ca/manifest.dropin.json": {"etag": '"sp-v1"', "body": json.dumps(split_v1).encode("utf-8")},
        }
        split_if_matches: list[str | None] = []
        split_s3 = mock.MagicMock()

        def _sp_get(Bucket, Key):
            rec = split_store[Key]
            return {"Body": io.BytesIO(rec["body"]), "ETag": rec["etag"]}

        def _sp_put(Bucket, Key, Body, ContentType=None, Metadata=None, IfMatch=None):
            if Key == "states/ca/manifest.dropin.json":
                split_if_matches.append(IfMatch)
                if len(split_if_matches) == 1:
                    split_store[Key] = {"etag": '"sp-v2"', "body": json.dumps(split_v2).encode("utf-8")}
                    raise _FakePreconditionFailed()
            split_store[Key] = {"etag": '"sp-new"', "body": Body}
            return {}

        def _sp_head(Bucket, Key):
            if Key in split_store:
                b = split_store[Key]["body"]
                return {"ContentLength": len(b), "Metadata": {"sha256": hashlib.sha256(b).hexdigest()}}
            return {"ContentLength": 100, "Metadata": {"sha256": sha}}

        split_s3.get_object.side_effect = _sp_get
        split_s3.put_object.side_effect = _sp_put
        split_s3.head_object.side_effect = _sp_head

        pub_ns = argparse.Namespace(state="ca", dry_run=False)
        with (
            mock.patch("time.sleep"),
            mock.patch.object(split_region_pmtiles.r2_sync, "create_r2_client", return_value=split_s3),
            mock.patch.object(
                split_region_pmtiles.r2_sync,
                "list_objects",
                return_value=[{"key": f"states/ca/ready/{n}", "name": n, "size_bytes": 100} for n in split_ready_names],
            ),
            mock.patch.object(split_region_pmtiles.r2_sync, "object_exists", return_value={"size_bytes": 100}),
        ):
            rc = split_region_pmtiles.cmd_publish_manifest(pub_ns)
        self.assertEqual(rc, 0)
        self.assertEqual(split_if_matches, ['"sp-v1"', '"sp-v2"'])
        sp_final = json.loads(split_store["states/ca/manifest.dropin.json"]["body"].decode("utf-8"))
        self.assertIn("trailsRec", sp_final)
        self.assertIn("prospect", sp_final)

        # 3. heal_parcel_gov_flags.upload_r2_pmtiles_and_patch_manifest
        with tempfile.TemporaryDirectory() as td:
            healed_pm = Path(td) / "wy_parcels.pmtiles"
            healed_pm.write_bytes(b"PMTiles\x03HEALED_WY_PARCELS_DATA")
            new_sz = healed_pm.stat().st_size
            new_sha = hashlib.sha256(healed_pm.read_bytes()).hexdigest()

            heal_store = {
                "etag": '"h-v1"',
                "body": json.dumps({
                    "version": "1",
                    "core": {
                        "files": [
                            {"name": "wy_basemap.pmtiles", "sizeBytes": 100, "sha256": sha},
                            {"name": "wy_parcels.pmtiles", "sizeBytes": 50, "sha256": "0" * 64},
                        ]
                    },
                    "regions": [],
                }).encode("utf-8"),
            }
            heal_if_matches: list[str | None] = []
            heal_s3 = mock.MagicMock()
            heal_s3.get_object.side_effect = lambda Bucket, Key: {"Body": io.BytesIO(heal_store["body"]), "ETag": heal_store["etag"]}
            heal_s3.head_object.return_value = {"ContentLength": new_sz}

            def _heal_put(Bucket, Key, Body, ContentType=None, Metadata=None, IfMatch=None):
                heal_if_matches.append(IfMatch)
                if len(heal_if_matches) == 1:
                    heal_store["etag"] = '"h-v2"'
                    heal_store["body"] = json.dumps({
                        "version": "2",
                        "core": {
                            "files": [
                                {"name": "wy_basemap.pmtiles", "sizeBytes": 100, "sha256": sha},
                                {"name": "wy_parcels.pmtiles", "sizeBytes": 50, "sha256": "0" * 64},
                            ]
                        },
                        "regions": [],
                        "prospect": {"version": "2026-12-18", "files": [{"name": "wy_geology_mining.pmtiles", "sizeBytes": 77, "sha256": sha}]},
                    }).encode("utf-8")
                    raise _FakePreconditionFailed()
                heal_store["body"] = Body
                return {}

            heal_s3.put_object.side_effect = _heal_put
            with mock.patch("time.sleep"):
                res_heal = heal_parcel_gov_flags.upload_r2_pmtiles_and_patch_manifest(
                    "wy", healed_pm, dry_run=False, verify_cdn=False, client=heal_s3
                )
            self.assertEqual(res_heal["new_size"], new_sz)
            self.assertEqual(res_heal["new_sha"], new_sha)
            self.assertEqual(heal_if_matches, ['"h-v1"', '"h-v2"'])
            heal_final = json.loads(heal_store["body"].decode("utf-8"))
            self.assertIn("prospect", heal_final)
            wy_p = next(f for f in heal_final["core"]["files"] if f["name"] == "wy_parcels.pmtiles")
            self.assertEqual(wy_p["sizeBytes"], new_sz)
            self.assertEqual(wy_p["sha256"], new_sha)

    def test_p2_stage_workflows_avoid_sigpipe_head_on_pmtiles_url(self) -> None:
        wf_dir = ROOT / ".github" / "workflows"
        for wf_name in ("stage-core.yml", "stage-lidar.yml", "stage-national.yml", "stage-sat.yml"):
            wf_path = wf_dir / wf_name
            txt = wf_path.read_text(encoding="utf-8")
            self.assertNotIn("| head -n 1)", txt, f"{wf_name} still pipes PMTILES_URL through head -n 1 (SIGPIPE 141 risk)")
            self.assertIn("| sed -n '1p')", txt, f"{wf_name} missing sed -n '1p'")
            self.assertIn('test -n "$PMTILES_URL"', txt, f"{wf_name} missing empty-URL guard")
            vr = validators.validate_gha_workflow(wf_path)
            self.assertTrue(vr.ok, f"{wf_name} failed GHA validation: {vr.errors}")


if __name__ == "__main__":
    unittest.main(verbosity=2)
