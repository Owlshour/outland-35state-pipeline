"""Unit tests for lossless PMTiles v3 region splitting, z7->z8 LiDAR slicing, and OTA manifest publishing."""

from __future__ import annotations

import mmap
import tempfile
import unittest
from pathlib import Path

from pmtiles.reader import all_tiles
from pmtiles.tile import Compression, TileType

from pipeline.ops.split_region_pmtiles import (
    SPLIT_CATALOG,
    build_updated_manifest,
    open_pmtiles_source,
    split_local_lidar_z7_to_z8,
    split_local_sat_parts,
)
from pipeline.orchestrator.safety import STAGING_BUCKET, validate_staging_target
from pipeline.sat.pmtiles_stream import DirectPMTilesWriter, lat2y, lon2x


class TestSplitRegionPmtiles(unittest.TestCase):
    def test_lossless_sat_split_and_seam_overlap(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            src = work / "ca_sat_r3_z14_16-part0000.pmtiles"
            # Write tiles west of seam (-122.0), right on seam (-120.9375), and east of seam (-119.5)
            z = 14
            pts = [
                ("west", -122.4, 38.0, b"WEBP_WEST_TILE_PAYLOAD_1"),
                ("seam", -120.9375, 38.5, b"WEBP_SEAM_TILE_PAYLOAD_2"),
                ("east", -119.9, 39.0, b"WEBP_EAST_TILE_PAYLOAD_3"),
            ]
            with DirectPMTilesWriter(src, tile_type=TileType.WEBP, min_free_gb=1.0) as w:
                for _, lon, lat, payload in pts:
                    w.write_tile(z, lon2x(lon, z), lat2y(lat, z), payload)
                w.finalize(metadata={"name": "ca_sat_r3_z14_16-part0000", "format": "webp"})

            out = split_local_sat_parts(
                state="ca",
                source_paths=[src],
                targets=SPLIT_CATALOG["ca"]["sat_splits"]["r3"],
                layer="hd",
                work_dir=work,
                upload_to_r2=False,
                min_free_gb=1.0,
            )
            self.assertEqual(len(out["r3a"]), 1)
            self.assertEqual(len(out["r3b"]), 1)

            def read_payloads(fname: str) -> set[bytes]:
                with open_pmtiles_source(work / fname) as src:
                    return {data for _, data in all_tiles(src)}

            west_payloads = read_payloads(out["r3a"][0]["name"])
            east_payloads = read_payloads(out["r3b"][0]["name"])
            self.assertIn(b"WEBP_WEST_TILE_PAYLOAD_1", west_payloads)
            self.assertNotIn(b"WEBP_EAST_TILE_PAYLOAD_3", west_payloads)
            self.assertIn(b"WEBP_EAST_TILE_PAYLOAD_3", east_payloads)
            self.assertNotIn(b"WEBP_WEST_TILE_PAYLOAD_1", east_payloads)
            # Seam tile must appear in BOTH sub-regions so zero seam gap exists!
            self.assertIn(b"WEBP_SEAM_TILE_PAYLOAD_2", west_payloads)
            self.assertIn(b"WEBP_SEAM_TILE_PAYLOAD_2", east_payloads)

    def test_lossless_lidar_z7_to_z8_quadrants(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            src = work / "tx_terrain_hd_7-28-51.pmtiles"
            # Put one z13 tile inside each of the 4 z8 quadrants of (7, 28, 51):
            # (8, 56, 102), (8, 57, 102), (8, 56, 103), (8, 57, 103)
            z = 13
            shift = z - 8
            quads = [(56, 102), (57, 102), (56, 103), (57, 103)]
            with DirectPMTilesWriter(src, tile_type=TileType.PNG, min_free_gb=1.0) as w:
                for qx, qy in quads:
                    w.write_tile(z, (qx << shift) + 1, (qy << shift) + 1, f"PNG_{qx}_{qy}".encode())
                w.finalize(metadata={"name": "tx_terrain_hd_7-28-51", "format": "png"})

            res = split_local_lidar_z7_to_z8(
                state="tx",
                z7_path=src,
                work_dir=work,
                upload_to_r2=False,
                min_free_gb=1.0,
            )
            self.assertEqual(len(res), 4)
            names = {r["name"] for r in res}
            self.assertEqual(
                names,
                {
                    "tx_terrain_hd_8-56-102.pmtiles",
                    "tx_terrain_hd_8-57-102.pmtiles",
                    "tx_terrain_hd_8-56-103.pmtiles",
                    "tx_terrain_hd_8-57-103.pmtiles",
                },
            )
            for r in res:
                self.assertEqual(r["tileCount"], 1)

    def test_manifest_preserves_trails_prospect_and_disjoint_bundles(self) -> None:
        sha = "a" * 64
        existing = {
            "version": "2026-12-14",
            "core": {"id": "core", "files": [{"name": "ca_basemap.pmtiles", "sizeBytes": 100, "sha256": sha}]},
            "trailsRec": {"version": "2026-12-14", "files": [{"name": "ca_trails_gov.pmtiles", "sizeBytes": 50, "sha256": sha}]},
            "prospect": {"version": "2026-12-14", "files": [{"name": "ca_geology_mining.pmtiles", "sizeBytes": 75, "sha256": sha}]},
            "regions": [
                {
                    "id": rid,
                    "title": f"Region {rid}",
                    "subtitle": "Orig",
                    "bbox": [-124.0, 32.5, -114.0, 42.0],
                    "hdFiles": [{"name": f"ca_sat_{rid}_z14_16-part0000.pmtiles", "sizeBytes": 1000, "sha256": sha}],
                    "lidarFiles": [{"name": "ca_terrain_hd_7-21-48.pmtiles", "sizeBytes": 500, "sha256": sha}],
                    "ultraZ17Files": [{"name": f"ca_sat_{rid}_z17-part0000.pmtiles", "sizeBytes": 2000, "sha256": sha}],
                }
                for rid in ("r1", "r2", "r3", "r4", "r5", "r6")
            ],
        }
        ready_index = {}
        for tid in ("r3a", "r3b", "r5a", "r5b"):
            ready_index[f"ca_sat_{tid}_z14_16-part0000.pmtiles"] = {"sizeBytes": 400, "sha256": sha}
            ready_index[f"ca_sat_{tid}_z17-part0000.pmtiles"] = {"sizeBytes": 800, "sha256": sha}
        # Existing CA LiDAR + split z8 quadrants covering all 4 CA sub-regions
        for lname in (
            "ca_terrain_hd_7-19-48.pmtiles",
            "ca_terrain_hd_7-20-49.pmtiles",
            "ca_terrain_hd_8-40-97.pmtiles",
            "ca_terrain_hd_8-41-97.pmtiles",
            "ca_terrain_hd_8-42-97.pmtiles",
            "ca_terrain_hd_8-42-98.pmtiles",
            "ca_terrain_hd_8-43-99.pmtiles",
            "ca_terrain_hd_8-43-100.pmtiles",
            "ca_terrain_hd_8-44-99.pmtiles",
            "ca_terrain_hd_8-44-100.pmtiles",
            "ca_terrain_hd_7-21-48.pmtiles",
            "ca_terrain_hd_7-22-49.pmtiles",
        ):
            ready_index[lname] = {"sizeBytes": 300, "sha256": sha}

        updated = build_updated_manifest(
            state="ca",
            existing_manifest=existing,
            ready_file_index=ready_index,
            spec=SPLIT_CATALOG["ca"],
        )
        self.assertEqual(updated["trailsRec"], existing["trailsRec"])
        self.assertEqual(updated["prospect"], existing["prospect"])
        self.assertEqual([r["id"] for r in updated["regions"]], SPLIT_CATALOG["ca"]["region_order"])
        r3_bundle = next(r for r in updated["regions"] if r["id"] == "r3")
        self.assertIn("Full Corridor", r3_bundle["title"])
        # r3b must NOT pull split z7 parent ca_terrain_hd_7-21-48 when z8 child 8-42-97 exists!
        r3b = next(r for r in updated["regions"] if r["id"] == "r3b")
        r3b_lidar_names = {f["name"] for f in r3b["lidarFiles"]}
        self.assertIn("ca_terrain_hd_8-42-97.pmtiles", r3b_lidar_names)
        self.assertNotIn("ca_terrain_hd_7-21-48.pmtiles", r3b_lidar_names)

    def test_tx_five_decimal_seam_never_leaks_west_lidar_column(self) -> None:
        sha = "b" * 64
        existing = {
            "version": "2026-12-14",
            "core": {"id": "core", "files": [{"name": "tx_basemap.pmtiles", "sizeBytes": 100, "sha256": sha}]},
            "trailsRec": {"version": "2026-12-14", "files": [{"name": "tx_trails_gov.pmtiles", "sizeBytes": 50, "sha256": sha}]},
            "regions": [
                {
                    "id": rid,
                    "title": f"Region {rid}",
                    "subtitle": "Orig",
                    "bbox": [-106.0, 26.0, -94.0, 36.0],
                    "hdFiles": [{"name": f"tx_sat_{rid}_z14_16-part0000.pmtiles", "sizeBytes": 1000, "sha256": sha}],
                    "lidarFiles": [{"name": "tx_terrain_hd_7-28-51.pmtiles", "sizeBytes": 500, "sha256": sha}],
                    "ultraZ17Files": [{"name": f"tx_sat_{rid}_z17-part0000.pmtiles", "sizeBytes": 2000, "sha256": sha}],
                }
                for rid in ("r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8")
            ],
        }
        ready_index = {}
        for tid in ("r3a", "r3b", "r6a", "r6b"):
            ready_index[f"tx_sat_{tid}_z14_16-part0000.pmtiles"] = {"sizeBytes": 400, "sha256": sha}
            ready_index[f"tx_sat_{tid}_z17-part0000.pmtiles"] = {"sizeBytes": 800, "sha256": sha}
        for x8 in (55, 56, 57, 58, 59):
            for y8 in (101, 102, 103, 104, 105, 106):
                ready_index[f"tx_terrain_hd_8-{x8}-{y8}.pmtiles"] = {"sizeBytes": 300, "sha256": sha}

        updated = build_updated_manifest(
            state="tx",
            existing_manifest=existing,
            ready_file_index=ready_index,
            spec=SPLIT_CATALOG["tx"],
        )
        r3a = next(r for r in updated["regions"] if r["id"] == "r3a")
        r6a = next(r for r in updated["regions"] if r["id"] == "r6a")
        self.assertEqual(r3a["bbox"][0], -99.84375)
        self.assertEqual(r6a["bbox"][0], -99.84375)
        r3a_lidar = {f["name"] for f in r3a["lidarFiles"]}
        r6a_lidar = {f["name"] for f in r6a["lidarFiles"]}
        self.assertFalse(any("_8-56-" in n for n in r3a_lidar), f"r3a leaked x8=56: {sorted(r3a_lidar)}")
        self.assertFalse(any("_8-56-" in n for n in r6a_lidar), f"r6a leaked x8=56: {sorted(r6a_lidar)}")
        self.assertEqual(len(r3a_lidar), 8)
        self.assertEqual(len(r6a_lidar), 9)

    def test_all_r2_keys_pass_staging_safety_policy(self) -> None:
        for st, spec in SPLIT_CATALOG.items():
            validate_staging_target(STAGING_BUCKET, f"states/{st}/manifest.dropin.json", operation="write")
            validate_staging_target(
                STAGING_BUCKET,
                f"checkpoints/{st}/manifest.dropin.pre_split_backup.json",
                operation="write",
            )
            for z7 in spec["lidar_z7_to_split"]:
                validate_staging_target(STAGING_BUCKET, f"states/{st}/ready/{st}_terrain_hd_{z7}.pmtiles", operation="read")
                _, x7, y7 = map(int, z7.split("-"))
                for dx in (0, 1):
                    for dy in (0, 1):
                        validate_staging_target(
                            STAGING_BUCKET,
                            f"states/{st}/ready/{st}_terrain_hd_8-{x7*2+dx}-{y7*2+dy}.pmtiles",
                            operation="write",
                        )
            for _src_rid, targets in spec["sat_splits"].items():
                for t in targets:
                    tid = t["id"]
                    for tag in ("z14_16", "z17"):
                        validate_staging_target(
                            STAGING_BUCKET,
                            f"states/{st}/ready/{st}_sat_{tid}_{tag}-part0000.pmtiles",
                            operation="write",
                        )


if __name__ == "__main__":
    unittest.main()
