"""Regression & behavioral unit tests for Pass 1 P0/P1 fixes in `outland-35state-pipeline`.

All tests are 100% offline (zero live network, R2, or GitHub calls) and exercise real
production code paths for PY-P0-1..4, PY-P1-1..10, and PY-P1-13.
"""
from __future__ import annotations

import asyncio
import gzip
import hashlib
import http.client
import io
import json
import math
import mmap
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

import numpy as np
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from shapely.geometry import MultiPolygon, box, mapping

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from pipeline.core import arcgis_fast, download, national_bulk, state_harvester, vector_tiler
from pipeline.core.schema import write_geoparquet
from pipeline.lidar import cog_3dep, geo as lidar_geo, sources as lidar_sources, terrarium
from pipeline.ops import sync_ledger_from_r2
from pipeline.orchestrator import r2_sync
from pipeline.prospect import state_prospect_builder
from pipeline.sat import cog_engine, pmtiles_stream, sources as sat_sources
from pipeline.trails_rec import common_trails

REGISTRY_PATH = ROOT / "catalog" / "registry_35states.json"
DASHBOARD_DIR = ROOT / "dashboard"


class _FakePreconditionFailed(Exception):
    def __init__(self) -> None:
        super().__init__("PreconditionFailed")
        self.response = {
            "Error": {"Code": "PreconditionFailed", "Message": "At least one of the pre-conditions you specified did not hold"},
            "ResponseMetadata": {"HTTPStatusCode": 412},
        }


def _make_tiny_pmtiles(path: Path, tiles: list[tuple[int, int, int, bytes]], bbox: list[float]) -> None:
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


class TestPass1P0Fixes(unittest.TestCase):
    def test_p0_1_core_manifest_delegation_preserves_live_sections_and_tiers(self) -> None:
        reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
        ca_entry = reg.get("states", reg)["ca"]
        sha = "a" * 64

        live_dropin = {
            "version": "2026-12-15-0000",
            "core": {"id": "core", "title": "CA", "subtitle": "CA", "files": []},
            "regions": [
                {"id": "r1", "title": "R1", "subtitle": "R1", "bbox": [-124.25, 39.12, -120.05, 41.98], "hdFiles": [], "lidarFiles": [], "ultraZ17Files": []},
            ],
            "trailsRec": {"version": "2026-12-15", "files": [{"name": "ca_trails_gov.pmtiles", "sizeBytes": 123, "sha256": sha}]},
            "prospect": {"version": "2026-12-15", "files": [{"name": "ca_geology_mining.pmtiles", "sizeBytes": 456, "sha256": sha}]},
            "refreshOffer": {"productId": "ca_refresh_2027", "year": 2027, "title": "2027 Refresh"},
        }
        live_staging = {
            "tiersStatus": {"core": "complete", "lidar": "complete", "sat_hd": "complete", "sat_z17": "complete"},
            "qaGates": [{"gateId": "lidar_qa", "passed": True, "detail": "ok"}],
            "artifacts": [
                {"r2Key": "states/ca/ready/ca_sat_r1_z14_16-part0000.pmtiles", "tileCount": 999},
            ],
        }
        fresh_core_sm = {
            "tiersStatus": {"core": "complete", "lidar": "pending", "sat_hd": "pending", "sat_z17": "pending"},
            "parcelCoverage": {"tier": "NONE", "featureCount": 0, "sourceType": "none"},
            "publicHuntLayerCounts": {"public_lands": 42},
            "searchDbStats": {"totalRows": 5000, "gnisIncluded": True},
            "qaGates": [{"gateId": "core_basemap", "passed": True, "detail": "ok"}],
            "qaWarnings": [],
            "artifacts": [
                {"r2Key": "states/ca/ready/ca_basemap.pmtiles", "tileCount": 1234},
            ],
        }

        fake_s3 = mock.MagicMock()
        fake_s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/ca/manifest.dropin.json", "Size": 500, "ETag": '"d1"'},
                {"Key": "states/ca/staging_manifest.json", "Size": 500, "ETag": '"s1"'},
                {"Key": "states/ca/ready/ca_basemap.pmtiles", "Size": 5000, "ETag": '"e1"'},
                {"Key": "states/ca/ready/ca_sat_r1_z14_16-part0000.pmtiles", "Size": 9000, "ETag": '"e2"'},
                {"Key": "states/ca/ready/ca_sat_r1_z17-part0000.pmtiles", "Size": 8000, "ETag": '"e3"'},
                {"Key": "states/ca/ready/ca_terrain_hd_7-20-48.pmtiles", "Size": 7000, "ETag": '"e4"'},
            ],
            "IsTruncated": False,
        }
        fake_s3.get_object.side_effect = lambda Bucket, Key: {
            "Body": io.BytesIO(json.dumps(live_dropin if Key.endswith("manifest.dropin.json") else live_staging).encode("utf-8")),
            "ETag": '"d1"' if Key.endswith("manifest.dropin.json") else '"s1"',
        }
        fake_s3.head_object.return_value = {"ContentLength": 5000, "Metadata": {"sha256": sha}}

        out = r2_sync.publish_state_manifests(
            "ca",
            ca_entry,
            core_staging_metadata=fresh_core_sm,
            dry_run=True,
            client=fake_s3,
        )
        dm = out["dropin_manifest"]
        sm = out["staging_manifest"]

        # Must preserve trailsRec, prospect, refreshOffer, regions hd/lidar/z17, AND non-core tiersStatus!
        self.assertEqual(dm["trailsRec"], live_dropin["trailsRec"])
        self.assertEqual(dm["prospect"], live_dropin["prospect"])
        self.assertEqual(dm["refreshOffer"], live_dropin["refreshOffer"])
        r1 = next(r for r in dm["regions"] if r["id"] == "r1")
        self.assertEqual(len(r1["hdFiles"]), 1)
        self.assertEqual(len(r1["ultraZ17Files"]), 1)
        self.assertEqual(sm["tiersStatus"]["lidar"], "complete")
        self.assertEqual(sm["tiersStatus"]["sat_hd"], "complete")
        self.assertEqual(sm["tiersStatus"]["sat_z17"], "complete")
        # Fresh Core stats & artifact metadata preserved too
        self.assertEqual(sm["parcelCoverage"], fresh_core_sm["parcelCoverage"])
        self.assertEqual(sm["publicHuntLayerCounts"], fresh_core_sm["publicHuntLayerCounts"])
        self.assertEqual(sm["searchDbStats"], fresh_core_sm["searchDbStats"])
        bm_art = next(a for a in sm["artifacts"] if a["filename"] == "ca_basemap.pmtiles")
        self.assertEqual(bm_art["tileCount"], 1234)
        # Verify state_harvester.py no longer uploads raw manifest.dropin.json / staging_manifest.json directly
        harvester_src = (ROOT / "pipeline" / "core" / "state_harvester.py").read_text(encoding="utf-8")
        self.assertIn("r2_sync.publish_state_manifests(", harvester_src)
        self.assertNotIn('(dm_path, f"states/{st}/manifest.dropin.json")', harvester_src)

    def test_p0_2_stac_post_pagination_merges_and_respects_merge_false(self) -> None:
        seen_bodies: list[dict] = []

        class _Resp:
            def __init__(self, payload: dict) -> None:
                self.status_code = 200
                self._payload = payload

            def json(self) -> dict:
                return self._payload

        responses = [
            _Resp({
                "features": [{"id": "f1"}],
                "links": [{"rel": "next", "method": "POST", "href": sat_sources.MPC_STAC_SEARCH_URL, "merge": True, "body": {"token": "next:p2"}}],
            }),
            _Resp({
                "features": [{"id": "f2"}],
                "links": [{"rel": "next", "method": "POST", "href": sat_sources.MPC_STAC_SEARCH_URL, "merge": False, "body": {"collections": ["naip"], "token": "next:p3"}}],
            }),
            _Resp({"features": [{"id": "f3"}], "links": []}),
        ]

        def _fake_post(self_sess, url, json=None, timeout=None):
            seen_bodies.append(dict(json or {}))
            return responses[len(seen_bodies) - 1]

        init_body = {"collections": ["naip"], "bbox": [-115.0, 45.0, -114.0, 46.0], "limit": 1000}
        with mock.patch("requests.Session.post", new=_fake_post):
            feats = sat_sources._stac_search_pages(sat_sources.MPC_STAC_SEARCH_URL, init_body)

        self.assertEqual([f["id"] for f in feats], ["f1", "f2", "f3"])
        # Page 2 MUST preserve collections/bbox/limit and merge token
        self.assertEqual(seen_bodies[1]["collections"], ["naip"])
        self.assertEqual(seen_bodies[1]["bbox"], [-115.0, 45.0, -114.0, 46.0])
        self.assertEqual(seen_bodies[1]["token"], "next:p2")
        # Page 3 had merge=False so bbox must be replaced
        self.assertNotIn("bbox", seen_bodies[2])
        self.assertEqual(seen_bodies[2]["token"], "next:p3")

    def test_p0_3_download_http416_multipart_cleanup_aria2_sha256_and_202_counter(self) -> None:
        # 1. _download_single_stream: HTTP 416 with unknown remote_len deletes stale .part & restarts at byte 0
        #    AND HTTP 202 polls do NOT consume error_attempts!
        payload = b"real-valid-data-payload" * 20

        class _FakeContent:
            def __init__(self, data: bytes) -> None:
                self._data = data

            async def iter_chunked(self, _n: int):
                yield self._data

        class _FakeResp:
            def __init__(self, status: int, data: bytes = b"", headers: dict | None = None) -> None:
                self.status = status
                self.headers = headers or {}
                self.content = _FakeContent(data)

            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

        class _FakeSession:
            def __init__(self, steps: list) -> None:
                self._steps = list(steps)
                self.calls: list[dict] = []

            def get(self, url, headers=None, **kw):
                self.calls.append(dict(headers or {}))
                step = self._steps.pop(0)
                if isinstance(step, Exception):
                    raise step
                return step

        with tempfile.TemporaryDirectory() as td:
            part = Path(td) / "test.bin.part"
            part.write_bytes(b"\x00" * len(payload))
            sess = _FakeSession([
                _FakeResp(416),
                _FakeResp(200, payload),
            ])
            with mock.patch("pipeline.core.download.assert_disk_space"), mock.patch("asyncio.sleep", new=mock.AsyncMock()):
                written = asyncio.run(
                    download._download_single_stream(
                        sess,
                        "https://example.com/file.bin",
                        part,
                        supports_ranges=True,
                        avoid_range=False,
                        min_free_gb=1.0,
                        max_retries=2,
                        timeout_sec=10.0,
                        remote_len=None,
                    )
                )
            self.assertEqual(written, len(payload))
            self.assertEqual(part.read_bytes(), payload)
            self.assertIn("Range", sess.calls[0])
            self.assertNotIn("Range", sess.calls[1])

            # 2. HTTP 202 polls tracked separately from error_attempts (5x 202 + 1x error + 200 OK with max_retries=2)
            part2 = Path(td) / "hub.bin.part"
            sess2 = _FakeSession([
                _FakeResp(202),
                _FakeResp(202),
                _FakeResp(202),
                _FakeResp(202),
                _FakeResp(202),
                RuntimeError("transient reset"),
                _FakeResp(200, payload),
            ])
            with mock.patch("pipeline.core.download.assert_disk_space"), mock.patch("asyncio.sleep", new=mock.AsyncMock()):
                written2 = asyncio.run(
                    download._download_single_stream(
                        sess2,
                        "https://hub.arcgis.com/api/download/v1/items/x/gpkg",
                        part2,
                        supports_ranges=False,
                        avoid_range=True,
                        min_free_gb=1.0,
                        max_retries=2,
                        timeout_sec=10.0,
                        poll_202_max=10,
                    )
                )
            self.assertEqual(written2, len(payload))
            self.assertEqual(part2.read_bytes(), payload)

            # 3. aria2c backend passes custom headers and enforces expected_sha256!
            dest_aria = Path(td) / "aria_test.bin"
            captured_cmd: list[str] = []

            def _fake_aria_run(cmd, **kw):
                captured_cmd.extend(cmd)
                out_idx = cmd.index("--out") + 1
                dir_idx = cmd.index("--dir") + 1
                (Path(cmd[dir_idx]) / cmd[out_idx]).write_bytes(b"corrupt-aria-data")
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                mock.patch("pipeline.core.download.assert_disk_space"),
                mock.patch("pipeline.core.download.probe_url", new=mock.AsyncMock(return_value=(17, True, {}))),
                mock.patch("shutil.which", return_value="/usr/bin/aria2c"),
                mock.patch("subprocess.run", side_effect=_fake_aria_run),
            ):
                with self.assertRaises(RuntimeError) as ctx:
                    asyncio.run(
                        download.download_file_async(
                            "https://example.com/big.bin",
                            dest_aria,
                            connections=4,
                            min_multipart_bytes=1,
                            extra_headers={"X-Custom-Token": "abc123"},
                            expected_sha256="0" * 64,
                        )
                    )
                self.assertIn("SHA256 mismatch", str(ctx.exception))
                self.assertFalse(dest_aria.exists())
                self.assertIn("--header=X-Custom-Token: abc123", captured_cmd)

            # 4. Multipart failure MUST unlink pre-allocated NUL .mp.part file!
            dest_mp = Path(td) / "mp_fail.bin"
            with (
                mock.patch("pipeline.core.download.assert_disk_space"),
                mock.patch("pipeline.core.download.get_free_disk_gb", return_value=100.0),
                mock.patch("pipeline.core.download.probe_url", new=mock.AsyncMock(return_value=(1024, True, {}))),
                mock.patch("shutil.which", return_value=None),
                mock.patch("pipeline.core.download._download_range_chunk", new=mock.AsyncMock(side_effect=RuntimeError("chunk fail"))),
            ):
                with self.assertRaises(RuntimeError):
                    asyncio.run(
                        download.download_file_async(
                            "https://example.com/mp.bin",
                            dest_mp,
                            connections=4,
                            min_multipart_bytes=100,
                            chunk_bytes=512,
                        )
                    )
            self.assertFalse(dest_mp.with_suffix(".bin.mp.part").exists())
            self.assertFalse(dest_mp.with_suffix(".bin.part").exists())

    def test_p0_4_r2_cas_if_match_and_412_retry_across_all_writers(self) -> None:
        # 1. r2_sync.publish_state_manifests retries on 412 and preserves concurrent writer's trailsRec
        reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
        ri_entry = reg.get("states", reg)["ri"]
        sha = "c" * 64

        state_store = {
            "states/ri/manifest.dropin.json": {
                "etag": '"etag-v1"',
                "body": json.dumps({"version": "v1", "core": {"id": "core", "title": "RI", "subtitle": "RI", "files": []}, "regions": []}).encode("utf-8"),
            },
            "states/ri/staging_manifest.json": {
                "etag": '"sm-v1"',
                "body": json.dumps({"tiersStatus": {"core": "complete", "lidar": "pending", "sat_hd": "pending", "sat_z17": "pending"}}).encode("utf-8"),
            },
        }
        put_if_matches: list[str | None] = []
        dropin_puts = 0

        fake_s3 = mock.MagicMock()
        fake_s3.list_objects_v2.return_value = {
            "Contents": [
                {"Key": "states/ri/manifest.dropin.json", "Size": 200, "ETag": '"etag-v1"'},
                {"Key": "states/ri/staging_manifest.json", "Size": 200, "ETag": '"sm-v1"'},
                {"Key": "states/ri/ready/ri_basemap.pmtiles", "Size": 2000, "ETag": '"b1"'},
            ],
            "IsTruncated": False,
        }

        def _get_obj(Bucket, Key):
            rec = state_store[Key]
            return {"Body": io.BytesIO(rec["body"]), "ETag": rec["etag"]}

        def _put_obj(Bucket, Key, Body, ContentType=None, Metadata=None, IfMatch=None):
            nonlocal dropin_puts
            if Key == "states/ri/manifest.dropin.json":
                put_if_matches.append(IfMatch)
                dropin_puts += 1
                if dropin_puts == 1:
                    # Simulate concurrent trailsRec writer landing between GET and PUT!
                    state_store[Key] = {
                        "etag": '"etag-v2"',
                        "body": json.dumps({
                            "version": "v2",
                            "core": {"id": "core", "title": "RI", "subtitle": "RI", "files": []},
                            "regions": [],
                            "trailsRec": {"version": "2026-12-18", "files": [{"name": "ri_trails_gov.pmtiles", "sizeBytes": 50, "sha256": sha}]},
                        }).encode("utf-8"),
                    }
                    raise _FakePreconditionFailed()
            state_store[Key] = {"etag": '"etag-new"', "body": Body, "sha": (Metadata or {}).get("sha256")}
            return {}

        def _head_obj(Bucket, Key):
            if Key in state_store:
                b = state_store[Key]["body"]
                return {"ContentLength": len(b), "Metadata": {"sha256": hashlib.sha256(b).hexdigest()}}
            return {"ContentLength": 2000, "Metadata": {"sha256": sha}}

        fake_s3.get_object.side_effect = _get_obj
        fake_s3.put_object.side_effect = _put_obj
        fake_s3.head_object.side_effect = _head_obj

        with mock.patch("time.sleep"):
            out = r2_sync.publish_state_manifests("ri", ri_entry, dry_run=False, client=fake_s3)
        self.assertEqual(put_if_matches, ['"etag-v1"', '"etag-v2"'])
        self.assertIn("trailsRec", out["dropin_manifest"])

        # 2. common_trails.update_state_manifest_trails_rec retries on 412 preserving concurrent prospect update
        trails_store = {
            "etag": '"t-v1"',
            "body": json.dumps({"version": "1", "core": {"files": []}, "regions": []}).encode("utf-8"),
        }
        trails_if_matches: list[str | None] = []
        trails_s3 = mock.MagicMock()
        trails_s3.get_object.side_effect = lambda Bucket, Key: {"Body": io.BytesIO(trails_store["body"]), "ETag": trails_store["etag"]}

        def _trails_put(Bucket, Key, Body, ContentType=None, Metadata=None, IfMatch=None):
            trails_if_matches.append(IfMatch)
            if len(trails_if_matches) == 1:
                trails_store["etag"] = '"t-v2"'
                trails_store["body"] = json.dumps({"version": "2", "core": {"files": []}, "regions": [], "prospect": {"version": "2026-12-18", "files": []}}).encode("utf-8")
                raise _FakePreconditionFailed()
            trails_store["body"] = Body
            return {}

        trails_s3.put_object.side_effect = _trails_put
        gov_s = {"pmtiles": {"name": "ri_trails_gov.pmtiles", "sizeBytes": 100, "sha256": sha}, "searchDb": {"name": "ri_trails_gov_search.db", "sizeBytes": 100, "sha256": sha}}
        osm_s = {"pmtiles": {"name": "ri_trails_osm.pmtiles", "sizeBytes": 100, "sha256": sha}, "searchDb": {"name": "ri_trails_osm_search.db", "sizeBytes": 100, "sha256": sha}}
        with mock.patch("time.sleep"):
            common_trails.publish_trails_manifest_for_state("ri", gov_s, osm_s, verify_cdn=False, client=trails_s3)
        self.assertEqual(trails_if_matches, ['"t-v1"', '"t-v2"'])
        final_trails_m = json.loads(trails_store["body"].decode("utf-8"))
        self.assertIn("prospect", final_trails_m)
        self.assertIn("trailsRec", final_trails_m)

        # 3. state_prospect_builder.publish_state_prospect_to_r2 retries on 412 preserving concurrent trailsRec update
        pros_store = {
            "etag": '"p-v1"',
            "body": json.dumps({"version": "1", "core": {"files": []}, "regions": []}).encode("utf-8"),
        }
        pros_if_matches: list[str | None] = []
        pros_s3 = mock.MagicMock()
        pros_s3.get_object.side_effect = lambda Bucket, Key: {"Body": io.BytesIO(pros_store["body"]), "ETag": pros_store["etag"]}

        def _pros_put(Bucket, Key, Body, ContentType=None, Metadata=None, IfMatch=None):
            pros_if_matches.append(IfMatch)
            if len(pros_if_matches) == 1:
                pros_store["etag"] = '"p-v2"'
                pros_store["body"] = json.dumps({"version": "2", "core": {"files": []}, "regions": [], "trailsRec": {"version": "2026-12-18", "files": []}}).encode("utf-8")
                raise _FakePreconditionFailed()
            pros_store["body"] = Body
            return {}

        pros_s3.put_object.side_effect = _pros_put
        with (
            mock.patch("time.sleep"),
            mock.patch(
                "pipeline.prospect.state_prospect_builder.upload_to_state_r2",
                side_effect=[
                    {"name": "ak_geology_mining.pmtiles", "sizeBytes": 100, "sha256": sha},
                    {"name": "ak_geology_mining_search.db", "sizeBytes": 100, "sha256": sha},
                ],
            ),
        ):
            state_prospect_builder.publish_state_prospect_to_r2(
                "ak", Path("dummy.pmtiles"), Path("dummy.db"), {"historicMines": 1}, verify_cdn=False, client=pros_s3
            )
        self.assertEqual(pros_if_matches, ['"p-v1"', '"p-v2"'])
        final_pros_m = json.loads(pros_store["body"].decode("utf-8"))
        self.assertIn("trailsRec", final_pros_m)
        self.assertIn("prospect", final_pros_m)


class TestPass1P1Fixes(unittest.TestCase):
    def test_p1_1_alaska_albers_utm_zone1_and_cog_bbox_antimeridian(self) -> None:
        # Alaska Albers Attu Island (+173.0, 52.8) must match unwrapped (-187.0, 52.8) and round-trip!
        x_pos, y_pos = lidar_geo.lonlat_to_alaska_albers(np.array([173.0]), np.array([52.8]))
        x_unw, y_unw = lidar_geo.lonlat_to_alaska_albers(np.array([-187.0]), np.array([52.8]))
        self.assertAlmostEqual(float(x_pos[0]), float(x_unw[0]), places=3)
        self.assertAlmostEqual(float(y_pos[0]), float(y_unw[0]), places=3)
        lo_inv, la_inv = lidar_geo.alaska_albers_to_lonlat_scalar(float(x_pos[0]), float(y_pos[0]))
        self.assertAlmostEqual(lo_inv, 173.0, places=4)
        self.assertAlmostEqual(la_inv, 52.8, places=4)

        # UTM Zone 1 (+179.5, 52.0) must NOT explode to 1.29e9 m
        e_utm, n_utm = lidar_geo.lonlat_to_utm(np.array([179.5]), np.array([52.0]), zone=1)
        self.assertGreater(float(e_utm[0]), 100_000.0)
        self.assertLess(float(e_utm[0]), 500_000.0)
        lo_u, la_u = lidar_geo.utm_to_lonlat_scalar(float(e_utm[0]), float(n_utm[0]), zone=1)
        self.assertAlmostEqual(lo_u, 179.5, places=4)
        self.assertAlmostEqual(la_u, 52.0, places=4)

        # RemoteCOGReader._compute_bbox_4326 handles both Attu (+173) and antimeridian-straddling COG
        dummy_item = lidar_sources.ElevationSourceItem(
            item_id="ak_test", source_kind="ak_ifsar_cog", href="https://prd-tnm.s3.amazonaws.com/test.tif",
            bbox=(172.0, 51.0, 174.0, 53.0), resolution_m=5.0, crs="EPSG:3338",
        )
        rdr = cog_3dep.RemoteCOGReader(dummy_item)
        rdr.is_geographic = False
        rdr.is_alaska_albers = True
        rdr._compute_bbox_4326(1000, 1000, float(x_pos[0]) - 5000.0, float(y_pos[0]) + 5000.0, 10.0, 10.0)
        self.assertGreater(rdr.bbox_4326[0], 172.0)
        self.assertLess(rdr.bbox_4326[2], 174.0)
        self.assertTrue(lidar_geo.bboxes_intersect(rdr.bbox_4326, (172.35, 51.15, 179.99, 53.2)))

        # Straddling ±180° in Alaska Albers
        x_180, y_180 = lidar_geo.lonlat_to_alaska_albers(np.array([180.0]), np.array([52.0]))
        rdr._compute_bbox_4326(1000, 1000, float(x_180[0]) - 50_000.0, float(y_180[0]) + 50_000.0, 100.0, 100.0)
        # RFC 7946 shortest-arc: min_lon > 0 > max_lon
        self.assertGreater(rdr.bbox_4326[0], 175.0)
        self.assertLess(rdr.bbox_4326[2], -175.0)
        self.assertTrue(lidar_geo.bboxes_intersect(rdr.bbox_4326, (179.5, 51.5, 180.0, 52.5)))
        self.assertTrue(lidar_geo.bboxes_intersect(rdr.bbox_4326, (-180.0, 51.5, -179.5, 52.5)))
        self.assertFalse(lidar_geo.bboxes_intersect(rdr.bbox_4326, (-110.0, 51.5, -100.0, 52.5)))

    def test_p1_2_ak_antimeridian_basemap_merge_and_national_clip(self) -> None:
        reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
        ak_cfg = reg.get("states", reg)["ak"]

        # 1. extract_state_basemap extracts BOTH mainland & antimeridianBbox and merges them cleanly
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            nat_dir = td_p / "nat"
            (nat_dir / "openfreemap").mkdir(parents=True)
            (nat_dir / "openfreemap" / "us_ofm_version.json").write_text(
                json.dumps({"pinnedVersion": "2026", "tilesUrl": "https://tiles.openfreemap.org/planet.pmtiles"}),
                encoding="utf-8",
            )
            out_pm = td_p / "ak_basemap.pmtiles"
            seen_bboxes: list[str] = []

            def _fake_subproc(cmd, **kw):
                if len(cmd) >= 2 and cmd[1] == "extract":
                    out_file = Path(cmd[3])
                    bb_arg = next(a for a in cmd if a.startswith("--bbox="))
                    seen_bboxes.append(bb_arg)
                    if ".main." in out_file.name:
                        # Mainland AK tiles around -150 deg (z6 x=5, y=18)
                        _make_tiny_pmtiles(
                            out_file,
                            [(6, 4, 18, gzip.compress(b"main1")), (6, 5, 18, gzip.compress(b"main2")), (6, 6, 18, gzip.compress(b"main3"))],
                            [-157.5, 55.7, -140.6, 61.6],
                        )
                    else:
                        # Western Aleutians tile around +174 deg (z6 x=62, y=20)
                        _make_tiny_pmtiles(
                            out_file,
                            [(6, 62, 20, gzip.compress(b"attu1"))],
                            [168.75, 51.6, 174.375, 55.7],
                        )
                return subprocess.CompletedProcess(cmd, 0, "", "")

            with (
                mock.patch("pipeline.core.state_harvester.assert_disk_space"),
                mock.patch("pipeline.core.state_harvester.find_pmtiles_bin", return_value="/usr/local/bin/pmtiles"),
                mock.patch("subprocess.run", side_effect=_fake_subproc),
            ):
                res = state_harvester.extract_state_basemap(
                    "ak", ak_cfg, {}, nat_dir, None, out_pm, resume=False
                )
            self.assertEqual(len(seen_bboxes), 2)
            self.assertTrue(any("172." in b for b in seen_bboxes))
            # Merged archive has all 4 tiles & shortest-arc antimeridian header
            with out_pm.open("rb") as fh:
                mm = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                try:
                    src = lambda off, length, _m=mm: _m[off : off + length]
                    tiles = list(all_tiles(src))
                    hdr = Reader(src).header()
                finally:
                    mm.close()
            self.assertEqual(len(tiles), 4)
            # PMTiles header bounds MUST satisfy min_lon_e7 < max_lon_e7 (-180..180 for antimeridian)
            # while keeping mainland-weighted center_lon (~-150 deg, not 0 deg Greenwich)
            self.assertEqual(hdr["min_lon_e7"], -1800000000)
            self.assertEqual(hdr["max_lon_e7"], 1800000000)
            self.assertLess(hdr["min_lon_e7"], hdr["max_lon_e7"])
            self.assertLess(hdr["center_lon_e7"] / 1e7, -140.0)
            pmtiles_bin = vector_tiler.find_pmtiles_bin()
            if pmtiles_bin:
                proc = subprocess.run([pmtiles_bin, "verify", str(out_pm)], capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"pmtiles verify failed on merged AK basemap: {proc.stderr or proc.stdout}")

            # 2. clip_geoparquet_to_geometry with extra_bboxes preserves Western Aleutian (+173 deg) features!
            pq_path = td_p / "wilderness.parquet"
            feats = [
                {"type": "Feature", "properties": {"NAME": "Denali"}, "geometry": mapping(box(-151.0, 63.0, -150.5, 63.5))},
                {"type": "Feature", "properties": {"NAME": "Aleutian Islands"}, "geometry": mapping(box(173.0, 52.5, 173.5, 53.0))},
                {"type": "Feature", "properties": {"NAME": "Bob Marshall MT"}, "geometry": mapping(box(-113.5, 47.5, -113.0, 48.0))},
            ]
            write_geoparquet(feats, pq_path)
            ak_poly = MultiPolygon([box(-179.99, 51.0, -129.9, 71.6), box(172.0, 51.0, 179.99, 55.5)])
            kept = national_bulk.clip_geoparquet_to_geometry(
                pq_path,
                ak_poly,
                bbox_4=None,
                extra_bboxes=[tuple(ak_cfg["bbox"]), tuple(ak_cfg["antimeridianBbox"])],
            )
            names = {f["properties"]["NAME"] for f in kept}
            self.assertEqual(names, {"Denali", "Aleutian Islands"})

    def test_p1_3_antimeridian_sentinel2_spatial_index_and_bbox_intersects(self) -> None:
        s2_cog = sat_sources.CogAsset(
            id="S2A_antimeridian",
            quad_key="01UCP",
            href="https://sentinel-cogs.s3.us-west-2.amazonaws.com/test.tif",
            bbox=[179.5, 51.5, -179.3, 52.5],
            year=2025,
            dt="2025-07-01T00:00:00Z",
            gsd=10.0,
            provider="aws_sentinel2",
        )
        self.assertTrue(sat_sources.bbox_intersects(s2_cog.bbox, [179.6, 51.6, 179.9, 52.0]))
        self.assertTrue(sat_sources.bbox_intersects(s2_cog.bbox, [-179.9, 51.6, -179.4, 52.0]))
        self.assertFalse(sat_sources.bbox_intersects(s2_cog.bbox, [-100.0, 51.6, -99.0, 52.0]))

        idx = cog_engine._SpatialCogIndex([s2_cog])
        self.assertEqual([c.id for c in idx.query((179.6, 51.6, 179.9, 52.0))], ["S2A_antimeridian"])
        self.assertEqual([c.id for c in idx.query((-179.9, 51.6, -179.4, 52.0))], ["S2A_antimeridian"])
        self.assertEqual(idx.query((-100.0, 51.6, -99.0, 52.0)), [])

    def test_p1_4_antimeridian_pmtiles_headers_shortest_arc_and_mainland_center(self) -> None:
        pmtiles_bin = vector_tiler.find_pmtiles_bin()
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            # 1. DirectPMTilesWriter (sat)
            sat_pm = td_p / "ak_sat.pmtiles"
            with mock.patch("pipeline.sat.pmtiles_stream.enforce_disk_floor"):
                with pmtiles_stream.DirectPMTilesWriter(sat_pm, min_free_gb=0.0) as w:
                    for x in (4, 5, 6, 7):
                        w.write_tile(6, x, 18, b"RIFF1234WEBPVP8 ")
                    w.write_tile(6, 62, 20, b"RIFF1234WEBPVP8 ")
                    res = w.finalize()
            self.assertEqual(res.bbox[0], -180.0)
            self.assertEqual(res.bbox[2], 180.0)
            self.assertLess(res.bbox[0], res.bbox[2])
            hdr_sat = pmtiles_stream.parse_pmtiles_v3_header(sat_pm)
            self.assertLess(hdr_sat["center"][0], -140.0)
            if pmtiles_bin:
                proc = subprocess.run([pmtiles_bin, "verify", str(sat_pm)], capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"pmtiles verify failed on AK sat: {proc.stderr or proc.stdout}")

            # 2. DirectTerrariumPMTilesWriter (lidar)
            ter_pm = td_p / "ak_ter.pmtiles"
            tile_coords = sorted((zxy_to_tileid(6, x, y), 6, x, y) for (x, y) in [(4, 18), (5, 18), (6, 18), (7, 18), (62, 20)])
            with terrarium.DirectTerrariumPMTilesWriter(ter_pm, name="ak_ter") as tw:
                for tid, z, x, y in tile_coords:
                    tw.write_tile_by_id(tid, z, x, y, b"RIFF1234WEBPVP8L")
                summary = tw.finalize()
            self.assertEqual(summary["bbox"][0], -180.0)
            self.assertEqual(summary["bbox"][2], 180.0)
            self.assertLess(summary["bbox"][0], summary["bbox"][2])
            with ter_pm.open("rb") as fh:
                mm_t = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                try:
                    thdr = Reader(lambda off, length, _m=mm_t: _m[off : off + length]).header()
                finally:
                    mm_t.close()
            self.assertLess(thdr["min_lon_e7"], thdr["max_lon_e7"])
            self.assertLess(thdr["center_lon_e7"] / 1e7, -140.0)
            if pmtiles_bin:
                proc = subprocess.run([pmtiles_bin, "verify", str(ter_pm)], capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"pmtiles verify failed on AK terrain: {proc.stderr or proc.stdout}")

            # 3. compile_trails_pmtiles (trails_rec)
            tr_pm = td_p / "ak_trails.pmtiles"
            layer_feats = {
                "ohv_trails": [
                    {"type": "Feature", "properties": {"name": f"Main {i}"}, "geometry": {"type": "LineString", "coordinates": [[-152.0 + i * 0.5, 61.5], [-151.8 + i * 0.5, 61.6]]}}
                    for i in range(6)
                ] + [
                    {"type": "Feature", "properties": {"name": "Attu"}, "geometry": {"type": "LineString", "coordinates": [[173.1, 52.8], [173.2, 52.9]]}},
                ],
            }
            with (
                mock.patch("pipeline.trails_rec.common_trails.ensure_free_disk"),
                mock.patch("pipeline.trails_rec.common_trails.find_tippecanoe_bin", return_value=None),
            ):
                tr_res = common_trails.compile_trails_pmtiles(layer_feats, tr_pm, min_zoom=7, max_zoom=7)
            self.assertEqual(tr_res["bbox"][0], -180.0)
            self.assertEqual(tr_res["bbox"][2], 180.0)
            self.assertLess(tr_res["bbox"][0], tr_res["bbox"][2])
            with tr_pm.open("rb") as fh:
                mm_tr = mmap.mmap(fh.fileno(), 0, access=mmap.ACCESS_READ)
                try:
                    tr_hdr = Reader(lambda off, length, _m=mm_tr: _m[off : off + length]).header()
                finally:
                    mm_tr.close()
            self.assertLess(tr_hdr["min_lon_e7"], tr_hdr["max_lon_e7"])
            self.assertLess(tr_hdr["center_lon_e7"] / 1e7, -140.0)
            if pmtiles_bin:
                proc = subprocess.run([pmtiles_bin, "verify", str(tr_pm)], capture_output=True, text=True)
                self.assertEqual(proc.returncode, 0, f"pmtiles verify failed on AK trails: {proc.stderr or proc.stdout}")

    def test_p1_5_sas_token_manager_force_refresh_r2_cache(self) -> None:
        mgr = sat_sources.SasTokenManager()
        mgr._token = "OLD_REVOKED_TOKEN"
        mgr._expires_at = 9999999999.0

        # Case 1: R2 cache has a DIFFERENT fresh token -> force=True MUST accept it without calling MPC!
        def _cache_new(now: float) -> str:
            mgr._token = "NEW_R2_TOKEN"
            mgr._fetched_at = now
            mgr._expires_at = now + 2400.0
            return "NEW_R2_TOKEN"

        with (
            mock.patch.object(mgr, "_try_load_r2_cache", side_effect=_cache_new),
            mock.patch("requests.get", side_effect=AssertionError("Should not call MPC when R2 cache has newer token")),
        ):
            tok = mgr.get_token(force=True)
        self.assertEqual(tok, "NEW_R2_TOKEN")

        # Case 2: R2 cache STILL has the SAME revoked token -> force=True MUST reject it (even on retry fallback)
        # and fetch a fresh token from MPC!
        mgr._token = "STALE_TOK"
        calls = {"mpc": 0}

        def _cache_stale(now: float) -> str:
            mgr._token = "STALE_TOK"
            mgr._fetched_at = now
            mgr._expires_at = now + 2400.0
            return "STALE_TOK"

        class _Resp:
            def __init__(self, status: int, token: str = "") -> None:
                self.status_code = status
                self.headers: dict[str, str] = {}
                self._tok = token

            def json(self) -> dict:
                return {"token": self._tok}

        def _fake_get(url, **kw):
            calls["mpc"] += 1
            if calls["mpc"] <= 2:
                return _Resp(502)
            return _Resp(200, "FRESH_MPC_TOKEN&se=2099-01-01T00:00:00Z")

        with (
            mock.patch.object(mgr, "_try_load_r2_cache", side_effect=_cache_stale),
            mock.patch.object(mgr, "_try_save_r2_cache"),
            mock.patch("requests.get", side_effect=_fake_get),
            mock.patch("time.sleep"),
        ):
            tok2 = mgr.get_token(force=True)
        self.assertEqual(tok2, "FRESH_MPC_TOKEN&se=2099-01-01T00:00:00Z")
        self.assertEqual(calls["mpc"], 3)

    def test_p1_6_tnm_1m_dem_offset_pagination(self) -> None:
        seen_urls: list[str] = []

        def _fake_http(url: str, **kw) -> bytes:
            seen_urls.append(url)
            if "offset=160" in url:
                start, count = 160, 20
            elif "offset=80" in url:
                start, count = 80, 80
            else:
                start, count = 0, 80
            items = [
                {
                    "sourceId": f"dem_{i:04d}",
                    "downloadURL": f"https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/1m/Projects/p/TIFF/dem_{i:04d}.tif",
                    "boundingBox": {"minX": -73.0, "minY": 44.0, "maxX": -72.9, "maxY": 44.1},
                    "publicationDate": "2024-05-01",
                }
                for i in range(start, start + count)
            ]
            return json.dumps({"total": 180, "items": items}).encode("utf-8")

        with mock.patch("pipeline.lidar.sources._http_get_bytes", side_effect=_fake_http):
            cogs = lidar_sources.query_tnm_cogs((-73.0, 44.0, -72.0, 45.0), max_items=80)
        self.assertEqual(len(cogs), 180)
        self.assertEqual(len(seen_urls), 3)
        self.assertIn("offset=80", seen_urls[1])
        self.assertIn("offset=160", seen_urls[2])

    def test_p1_7_arcgis_exceeded_transfer_limit_continues_pagination(self) -> None:
        page_calls = {"n": 0}

        async def _fake_get_json(session, url, params, timeout_sec=60.0):
            if params.get("returnIdsOnly") == "true":
                return {"objectIds": [1, 2, 3, 4, 5]}
            if "query" not in url:
                return {"objectIdField": "OBJECTID", "maxRecordCount": 1000, "fields": [{"name": "OBJECTID", "type": "esriFieldTypeOID"}]}
            page_calls["n"] += 1
            if page_calls["n"] == 1:
                return {
                    "type": "FeatureCollection",
                    "properties": {"exceededTransferLimit": True},
                    "features": [
                        {"type": "Feature", "properties": {"OBJECTID": 1}, "geometry": {"type": "Point", "coordinates": [-100.0, 40.0]}},
                        {"type": "Feature", "properties": {"OBJECTID": 2}, "geometry": {"type": "Point", "coordinates": [-100.1, 40.1]}},
                    ],
                }
            return {
                "type": "FeatureCollection",
                "properties": {"exceededTransferLimit": False},
                "features": [
                    {"type": "Feature", "properties": {"OBJECTID": 3}, "geometry": {"type": "Point", "coordinates": [-100.2, 40.2]}},
                    {"type": "Feature", "properties": {"OBJECTID": 4}, "geometry": {"type": "Point", "coordinates": [-100.3, 40.3]}},
                ],
            }

        with tempfile.TemporaryDirectory() as td:
            out_gj = Path(td) / "out.geojsonl"
            with (
                mock.patch("pipeline.core.arcgis_fast._get_json", side_effect=_fake_get_json),
                mock.patch("pipeline.core.arcgis_fast.assert_disk_space"),
            ):
                stats = asyncio.run(
                    arcgis_fast.harvest_arcgis_layer_async(
                        "https://example.gov/arcgis/rest/services/Test/MapServer/0",
                        out_gj,
                        concurrency=1,
                        min_free_gb=1.0,
                    )
                )
            self.assertEqual(stats.feature_count, 4)
            self.assertEqual(page_calls["n"], 2)

    def test_p1_8_vector_tiler_budget_overflow_and_atomic_tippecanoe(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            gj = td_p / "parcels.geojsonl"
            gj.write_text(
                json.dumps({
                    "type": "Feature",
                    "properties": {"parcelId": "1"},
                    "geometry": mapping(box(-100.0, 40.0, -99.0, 41.0)),
                }) + "\n",
                encoding="utf-8",
            )
            out_pm = td_p / "test.pmtiles"

            # 1. Pure-Python tiler raises RuntimeError on max_tiles_budget overflow (no silent truncation)
            with mock.patch("pipeline.core.vector_tiler.assert_disk_space"):
                with self.assertRaises(RuntimeError) as ctx:
                    vector_tiler.build_vector_pmtiles_python(
                        {"parcels": gj}, out_pm, min_zoom=10, max_zoom=14, max_tiles_budget=5
                    )
            self.assertIn("max_tiles_budget", str(ctx.exception))

            # 2. Tippecanoe writes to .<stem>.tmp.pmtiles (ends in .pmtiles so tippecanoe emits PMTiles v3!)
            #    and atomically replaces on success; preserves existing file on failure
            out_pm.write_bytes(b"ORIGINAL_GOOD_ARCHIVE")
            seen_out_args: list[str] = []

            def _fail_tippe(cmd, **kw):
                o_arg = cmd[cmd.index("-o") + 1]
                seen_out_args.append(o_arg)
                Path(o_arg).write_bytes(b"PARTIAL_CORRUPT")
                raise subprocess.CalledProcessError(1, cmd)

            with (
                mock.patch("pipeline.core.vector_tiler.assert_disk_space"),
                mock.patch("pipeline.core.vector_tiler.find_tippecanoe_bin", return_value="/usr/local/bin/tippecanoe"),
                mock.patch("pipeline.core.vector_tiler.find_pmtiles_bin", return_value=None),
                mock.patch("subprocess.run", side_effect=_fail_tippe),
            ):
                with self.assertRaises(subprocess.CalledProcessError):
                    vector_tiler.compile_parcels_pmtiles(gj, out_pm, feature_count=10)
            self.assertTrue(seen_out_args[0].endswith(".tmp.pmtiles"))
            self.assertNotEqual(Path(seen_out_args[0]), out_pm)
            self.assertFalse(out_pm.with_name(f".{out_pm.stem}.tmp.pmtiles").exists())
            self.assertEqual(out_pm.read_bytes(), b"ORIGINAL_GOOD_ARCHIVE")

    def test_p1_9_sync_ledger_checks_full_planned_lidar_and_sat_shards(self) -> None:
        # VT has >1 planned LiDAR z7 blocks and >1 planned Sat shards
        from pipeline.lidar.engine import plan_state_lidar

        vt_lidar = plan_state_lidar("vt")
        all_lidar_files = {b["filename"] for b in vt_lidar["blocks"]}
        self.assertGreaterEqual(len(all_lidar_files), 2)
        first_blk = next(iter(all_lidar_files))
        # Only 1 of N blocks MUST NOT mark completed!
        self.assertFalse(sync_ledger_from_r2.is_lidar_state_complete("vt", {"vt_terrain_z0_12.pmtiles", first_blk}))
        # All blocks + base -> completed!
        self.assertTrue(sync_ledger_from_r2.is_lidar_state_complete("vt", {"vt_terrain_z0_12.pmtiles", *all_lidar_files}))

        # Sat: single shard or missing secondaryFilename (z14_16 HD) MUST NOT mark completed
        vt_sat = cog_engine.plan_state_sat("vt", registry_path=REGISTRY_PATH, layers="hd,z17", auto_load_regions_r2=False)
        primary_sat_files = {s["filename"] for s in vt_sat["shards"] if not s.get("skipped_policy") and s.get("filename")}
        secondary_sat_files = {
            s["secondaryFilename"] for s in vt_sat["shards"] if not s.get("skipped_policy") and s.get("secondaryFilename")
        }
        all_sat_files = primary_sat_files | secondary_sat_files
        self.assertGreaterEqual(len(primary_sat_files), 2)
        self.assertGreaterEqual(len(secondary_sat_files), 2)
        one_sat = next(iter(primary_sat_files))
        self.assertFalse(sync_ledger_from_r2.is_sat_state_complete("vt", {"vt_sat_base_z0_13.pmtiles", one_sat}))
        # All z17 primary files WITHOUT z14_16 secondaryFilename shards MUST NOT mark completed!
        self.assertFalse(sync_ledger_from_r2.is_sat_state_complete("vt", {"vt_sat_base_z0_13.pmtiles", *primary_sat_files}))
        self.assertTrue(sync_ledger_from_r2.is_sat_state_complete("vt", {"vt_sat_base_z0_13.pmtiles", *all_sat_files}))

    def test_p1_10_legacy_ca_tx_corridors_skipped_in_plan_kept_in_r2_sync(self) -> None:
        reg = json.loads(REGISTRY_PATH.read_text(encoding="utf-8"))
        states_map = reg.get("states", reg)
        ca_regs = {r["id"]: r for r in states_map["ca"]["regions"]}
        tx_regs = {r["id"]: r for r in states_map["tx"]["regions"]}
        self.assertTrue(ca_regs["r3"].get("legacy"))
        self.assertTrue(ca_regs["r5"].get("legacy"))
        self.assertFalse(ca_regs["r3a"].get("legacy", False))
        self.assertTrue(tx_regs["r3"].get("legacy"))
        self.assertTrue(tx_regs["r6"].get("legacy"))
        self.assertFalse(tx_regs["r6a"].get("legacy", False))

        ca_plan = cog_engine.plan_state_sat("ca", registry_path=REGISTRY_PATH, layers="hd", auto_load_regions_r2=False)
        ca_planned_rids = {s["regionId"] for s in ca_plan["shards"]}
        self.assertNotIn("r3", ca_planned_rids)
        self.assertNotIn("r5", ca_planned_rids)
        self.assertTrue({"r1", "r2", "r3a", "r3b", "r4", "r5a", "r5b", "r6"}.issubset(ca_planned_rids))

        tx_plan = cog_engine.plan_state_sat("tx", registry_path=REGISTRY_PATH, layers="hd", auto_load_regions_r2=False)
        tx_planned_rids = {s["regionId"] for s in tx_plan["shards"]}
        self.assertNotIn("r3", tx_planned_rids)
        self.assertNotIn("r6", tx_planned_rids)
        self.assertTrue({"r3a", "r3b", "r6a", "r6b"}.issubset(tx_planned_rids))

        # r2_sync.build_dropin_manifest MUST still retain legacy corridors in manifests
        ca_dm = r2_sync.build_dropin_manifest("ca", states_map["ca"], [])
        ca_dm_rids = {r["id"] for r in ca_dm["regions"]}
        self.assertIn("r3", ca_dm_rids)
        self.assertIn("r5", ca_dm_rids)

    @unittest.skipUnless(DASHBOARD_DIR.is_dir(), "gitignored local dashboard/ directory is absent")
    def test_p1_13_dashboard_host_origin_href_and_atomic_watchdog(self) -> None:
        from dashboard import server as dash_server, watchdog as dash_watchdog

        self.assertTrue(dash_server.is_valid_loopback_host("127.0.0.1:8787"))
        self.assertTrue(dash_server.is_valid_loopback_host("localhost:8787"))
        self.assertTrue(dash_server.is_valid_loopback_host("[::1]:8787"))
        self.assertFalse(dash_server.is_valid_loopback_host("evil.example:8787"))

        self.assertTrue(dash_server.is_valid_same_origin("http://127.0.0.1:8787", "127.0.0.1:8787", 8787))
        self.assertFalse(dash_server.is_valid_same_origin("https://evil.example", "127.0.0.1:8787", 8787))
        self.assertFalse(dash_server.is_valid_same_origin("null", "127.0.0.1:8787", 8787))
        self.assertFalse(dash_server.is_valid_same_origin("http://127.0.0.1:9999", "127.0.0.1:8787", 8787))

        # Spin up ephemeral loopback TrackerHTTPServer to verify live HTTP 403 / 200 on POST /api/refresh
        fake_collector = mock.MagicMock()
        fake_collector.trigger_refresh.return_value = True
        httpd = dash_server.TrackerHTTPServer(("127.0.0.1", 0), dash_server.TrackerRequestHandler, collector=fake_collector)
        port = httpd.server_address[1]
        t = threading.Thread(target=httpd.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        t.start()
        try:
            # Foreign Origin -> 403
            c1 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c1.request("POST", "/api/refresh", headers={"Host": f"127.0.0.1:{port}", "Origin": "https://evil.com"})
            r1 = c1.getresponse()
            r1.read()
            c1.close()
            self.assertEqual(r1.status, 403)

            # DNS-rebound Host -> 403
            c2 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c2.request("POST", "/api/refresh", headers={"Host": f"evil.com:{port}"})
            r2 = c2.getresponse()
            r2.read()
            c2.close()
            self.assertEqual(r2.status, 403)

            # Same-origin loopback -> 200
            c3 = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            c3.request("POST", "/api/refresh", headers={"Host": f"127.0.0.1:{port}", "Origin": f"http://127.0.0.1:{port}"})
            r3 = c3.getresponse()
            r3.read()
            c3.close()
            self.assertEqual(r3.status, 200)
        finally:
            httpd.shutdown()
            httpd.server_close()

        # Verify app.js guards href with safeHttpsUrl
        app_js = (DASHBOARD_DIR / "static" / "app.js").read_text(encoding="utf-8")
        self.assertIn("function safeHttpsUrl(", app_js)
        self.assertNotIn('href="${escHtml(j.html_url)}"', app_js)
        self.assertNotIn('href="${escHtml(r.html_url)}"', app_js)

        # Verify atomic watchdog write leaves no temp files
        with tempfile.TemporaryDirectory() as td:
            target = Path(td) / "watchdog.json"
            with mock.patch.object(dash_watchdog, "WATCHDOG_STATE_FILE", target), mock.patch.object(dash_watchdog, "is_startup_installed", return_value=False):
                dash_watchdog._write_watchdog_state(
                    host="127.0.0.1", port=8787, server_pid=1234, restarts=0, status="running", started_at_utc="2026-12-18T00:00:00Z"
                )
            self.assertTrue(target.exists())
            parsed = json.loads(target.read_text(encoding="utf-8"))
            self.assertEqual(parsed["server_pid"], 1234)
            self.assertEqual(list(Path(td).glob("*.tmp")), [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
