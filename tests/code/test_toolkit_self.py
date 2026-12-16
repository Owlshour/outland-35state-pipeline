"""Self-tests proving tests/code/validators.py catches corrupt artifacts and safety violations."""
from __future__ import annotations

import gzip
import io
import json
import re
import sqlite3
import struct
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import validators as V

ROOT = Path(__file__).resolve().parents[2]


def _make_sample_pmtiles(path: Path, tile_type: str = "webp", corrupt_tile: bool = False) -> None:
    from PIL import Image
    from pmtiles.tile import Compression, TileType, zxy_to_tileid
    from pmtiles.writer import Writer

    if tile_type == "webp":
        buf = io.BytesIO()
        Image.new("RGB", (256, 256), color=(64, 128, 64)).save(buf, format="WEBP", quality=75, lossless=False)
        tile_data = b"NOT_WEBP_DATA" if corrupt_tile else buf.getvalue()
        tt = TileType.WEBP
        tc = Compression.NONE
    elif tile_type == "terrarium_webp":
        # Terrarium elevation ~1500m: (1500 + 32768) = 34268 -> R=133, G=220, B=0, 512x512 VP8L lossless WebP
        buf = io.BytesIO()
        Image.new("RGB", (512, 512), color=(133, 220, 0)).save(buf, format="WEBP", lossless=True)
        tile_data = buf.getvalue()
        tt = TileType.WEBP
        tc = Compression.NONE
    elif tile_type == "terrarium_lossy_bad":
        buf = io.BytesIO()
        Image.new("RGB", (512, 512), color=(133, 220, 0)).save(buf, format="WEBP", quality=80, lossless=False)
        tile_data = buf.getvalue()
        tt = TileType.WEBP
        tc = Compression.NONE
    elif tile_type == "all_black_webp":
        buf = io.BytesIO()
        Image.new("RGB", (256, 256), color=(0, 0, 0)).save(buf, format="WEBP", quality=75, lossless=False)
        tile_data = buf.getvalue()
        tt = TileType.WEBP
        tc = Compression.NONE
    elif tile_type == "mvt":
        layer = b"\x0a\x07parcels"
        raw_mvt = bytes([0x1A, len(layer)]) + layer
        tile_data = gzip.compress(raw_mvt)
        tt = TileType.MVT
        tc = Compression.GZIP
    else:
        raise ValueError(tile_type)

    with path.open("wb") as f:
        w = Writer(f)
        tid = zxy_to_tileid(14, 3000, 5800)
        w.write_tile(tid, tile_data)
        w.finalize(
            header={
                "tile_type": tt,
                "tile_compression": tc,
                "min_zoom": 14,
                "max_zoom": 14,
                "min_lon_e7": int(-114.5 * 1e7),
                "min_lat_e7": int(44.0 * 1e7),
                "max_lon_e7": int(-113.5 * 1e7),
                "max_lat_e7": int(45.0 * 1e7),
                "center_zoom": 14,
                "center_lon_e7": int(-114.0 * 1e7),
                "center_lat_e7": int(44.5 * 1e7),
            },
            metadata={"name": "synthetic_test", "vector_layers": [{"id": "parcels"}] if tile_type == "mvt" else []},
        )


def _make_synthetic_tiff(
    path: Path,
    *,
    tiled: bool = True,
    with_crs: bool = True,
    ifd_after_data: bool = False,
    bigtiff: bool = False,
) -> None:
    tile_payload = b"\x00" * (16 * 16)
    pixel_scale = struct.pack("<3d", 0.01, 0.01, 0.0)
    tiepoint = struct.pack("<6d", 0.0, 0.0, 0.0, -100.0, 40.0, 0.0)
    geokeys = struct.pack("<12H", 1, 1, 0, 2, 1024, 0, 1, 2, 2048, 0, 1, 4326)

    entries = [
        (256, 4, 1, 16), (257, 4, 1, 16), (258, 3, 1, 8), (259, 3, 1, 1), (277, 3, 1, 1),
    ]
    if tiled:
        entries.extend([(322, 4, 1, 16), (323, 4, 1, 16), (324, 16 if bigtiff else 4, 1, "DATA_OFFSET"), (325, 4, 1, len(tile_payload))])
    else:
        entries.extend([(273, 16 if bigtiff else 4, 1, "DATA_OFFSET"), (278, 4, 1, 16), (279, 4, 1, len(tile_payload))])
    if with_crs:
        entries.extend([(33550, 12, 3, pixel_scale), (33922, 12, 6, tiepoint), (34735, 3, 12, geokeys)])
    entries.sort(key=lambda e: e[0])

    header_size = 16 if bigtiff else 8
    entry_size = 20 if bigtiff else 12
    ifd_size = (8 if bigtiff else 2) + len(entries) * entry_size + (8 if bigtiff else 4)
    extra_total = sum(len(val) for _, _, _, val in entries if isinstance(val, bytes))

    if ifd_after_data:
        data_offset = header_size
        ifd_offset = data_offset + len(tile_payload)
        extra_offset = ifd_offset + ifd_size
    else:
        ifd_offset = header_size
        extra_offset = ifd_offset + ifd_size
        data_offset = extra_offset + extra_total

    out = bytearray()
    if bigtiff:
        out.extend(b"II" + struct.pack("<HHH", 43, 8, 0) + struct.pack("<Q", ifd_offset))
    else:
        out.extend(b"II" + struct.pack("<HI", 42, ifd_offset))
    if ifd_after_data:
        out.extend(tile_payload)
    out.extend(struct.pack("<Q" if bigtiff else "<H", len(entries)))
    cur_extra = extra_offset
    extra_chunks = bytearray()
    for tag, dtype, count, val in entries:
        if val == "DATA_OFFSET":
            val = data_offset
        if isinstance(val, bytes):
            inline_lim = 8 if bigtiff else 4
            if len(val) <= inline_lim:
                val_field = val.ljust(inline_lim, b"\x00")
            else:
                val_field = struct.pack("<Q" if bigtiff else "<I", cur_extra)
                extra_chunks.extend(val)
                cur_extra += len(val)
        else:
            val_field = struct.pack("<Q" if bigtiff else "<I", int(val))
        if bigtiff:
            out.extend(struct.pack("<HHQ", tag, dtype, count) + val_field)
        else:
            out.extend(struct.pack("<HHI", tag, dtype, count) + val_field)
    out.extend(struct.pack("<Q" if bigtiff else "<I", 0))
    out.extend(extra_chunks)
    if not ifd_after_data:
        out.extend(tile_payload)
    path.write_bytes(bytes(out))


class TestValidatorToolkit(unittest.TestCase):
    def test_pmtiles_vp8_vp8l_terrarium_and_corrupt(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            # Valid lossy VP8 WebP sat tile
            wp = td_p / "sat.pmtiles"
            _make_sample_pmtiles(wp, "webp")
            r = V.validate_pmtiles(
                wp, expected_tile_type="webp", expected_webp_codec="VP8",
                expected_image_size=(256, 256), require_clustered=True,
                reject_all_black=True, expected_max_zoom=14, expected_bbox=[-115, 43, -113, 46],
            )
            self.assertTrue(r.ok, r.errors)

            # All-black sat tile must fail when reject_all_black=True
            blk = td_p / "black.pmtiles"
            _make_sample_pmtiles(blk, "all_black_webp")
            r = V.validate_pmtiles(blk, expected_tile_type="webp", reject_all_black=True)
            self.assertFalse(r.ok)

            # Valid 512x512 VP8L lossless Terrarium WebP
            tp = td_p / "terrain.pmtiles"
            _make_sample_pmtiles(tp, "terrarium_webp")
            r = V.validate_pmtiles(
                tp, expected_tile_type="webp", expected_webp_codec="VP8L",
                expected_image_size=(512, 512), terrain_encoding="terrarium",
            )
            self.assertTrue(r.ok, r.errors)
            self.assertAlmostEqual(r.details["sampled_tiles"][0]["elev_min_m"], 1500.0, delta=0.05)

            # Lossy WebP terrain tile MUST be rejected when VP8L is required!
            bad_t = td_p / "terrain_lossy.pmtiles"
            _make_sample_pmtiles(bad_t, "terrarium_lossy_bad")
            r = V.validate_pmtiles(bad_t, expected_tile_type="webp", expected_webp_codec="VP8L", terrain_encoding="terrarium")
            self.assertFalse(r.ok)

            # Valid gzipped MVT with vector_layers check
            mp = td_p / "parcels.pmtiles"
            _make_sample_pmtiles(mp, "mvt")
            r = V.validate_pmtiles(mp, expected_tile_type="mvt", required_vector_layers=["parcels"])
            self.assertTrue(r.ok, r.errors)

            # Corrupt WebP payload
            cp = td_p / "bad_tile.pmtiles"
            _make_sample_pmtiles(cp, "webp", corrupt_tile=True)
            self.assertFalse(V.validate_pmtiles(cp, expected_tile_type="webp").ok)

    def test_geotiff_cog_validator(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            ok_cog = td_p / "valid_cog.tif"
            _make_synthetic_tiff(ok_cog, tiled=True, with_crs=True, ifd_after_data=False)
            r = V.validate_geotiff_cog(ok_cog, require_cog=True, expected_bbox_4326=[-101, 39, -99, 41])
            self.assertTrue(r.ok, r.errors)

            ok_big = td_p / "valid_big.tif"
            _make_synthetic_tiff(ok_big, tiled=True, with_crs=True, ifd_after_data=False, bigtiff=True)
            self.assertTrue(V.validate_geotiff_cog(ok_big, require_cog=True).ok)

            untiled = td_p / "untiled.tif"
            _make_synthetic_tiff(untiled, tiled=False, with_crs=True)
            self.assertFalse(V.validate_geotiff_cog(untiled, require_cog=True).ok)

            bad_layout = td_p / "ifd_after.tif"
            _make_synthetic_tiff(bad_layout, tiled=True, with_crs=True, ifd_after_data=True)
            self.assertFalse(V.validate_geotiff_cog(bad_layout, require_cog=True).ok)

            no_crs = td_p / "no_crs.tif"
            _make_synthetic_tiff(no_crs, tiled=True, with_crs=False)
            self.assertFalse(V.validate_geotiff_cog(no_crs, require_cog=True, require_crs=True).ok)

    def test_sqlite_wal_detection_and_regions_geojson(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            db = td_p / "tx_search.db"
            conn = sqlite3.connect(str(db))
            conn.execute("PRAGMA journal_mode=DELETE;")
            conn.execute("CREATE TABLE places (id INTEGER PRIMARY KEY, title TEXT, subtitle TEXT, kind TEXT, lat REAL, lon REAL)")
            conn.execute("CREATE VIRTUAL TABLE places_fts USING fts5(title, subtitle, kind, content='places', content_rowid='id')")
            conn.execute("INSERT INTO places VALUES (1, 'Austin', 'Travis County, TX', 'city', 30.267, -97.743)")
            conn.execute("INSERT INTO places_fts(places_fts) VALUES('rebuild')")
            conn.commit()
            conn.close()
            self.assertTrue(V.validate_sqlite_search_db(db, expected_bbox=[-106.7, 25.8, -93.5, 36.5]).ok)

            # Simulate stray -wal sidecar -> must fail
            Path(str(db) + "-wal").write_bytes(b"fakewal")
            self.assertFalse(V.validate_sqlite_search_db(db).ok)
            Path(str(db) + "-wal").unlink()

            # Dual-property regions GeoJSON
            rg = td_p / "tx_regions_buffered.geojson"
            rg.write_text(json.dumps({
                "type": "FeatureCollection",
                "features": [{
                    "type": "Feature",
                    "properties": {
                        "id": "r1", "regionId": "r1",
                        "title": "Region 1", "regionName": "Region 1",
                        "subtitle": "Panhandle", "kind": "buffered_2mi",
                        "bbox": [-103.0, 34.0, -100.0, 36.5],
                    },
                    "geometry": {"type": "Polygon", "coordinates": [[[-103, 34], [-100, 34], [-100, 36.5], [-103, 36.5], [-103, 34]]]},
                }],
            }), encoding="utf-8")
            r = V.validate_regions_geojson(rg)
            self.assertTrue(r.ok, r.errors)

    def test_static_safety_scanner_and_r2_guard_harness(self):
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            bad = td_p / "bad_src.py"
            bad.write_text('URL = "s3://naip-analytic/tx/file.tif"\n', encoding="utf-8")
            self.assertTrue(any(f.category == "forbidden_source" for f in V.scan_file_safety(bad)))

            # Dynamic f-string prod-15 bucket reference MUST be flagged outside authorized allowlist
            bad_fstr = td_p / "sneaky_prod.py"
            bad_fstr.write_text('def push(st):\n    return f"outland-{st}-packs"\n', encoding="utf-8")
            self.assertTrue(any(f.category == "prod_r2_reference" for f in V.scan_file_safety(bad_fstr)))

            # Distant "NEVER" 6 lines earlier MUST NOT suppress literal prod bucket findings
            distant_never = td_p / "distant_never.py"
            distant_never.write_text(
                '"""\nNEVER touch stuff.\nline3\nline4\nline5\nline6\nline7\n"""\n'
                'BUCKET = "outland-wy-packs"\n',
                encoding="utf-8",
            )
            self.assertTrue(any(f.category == "prod_r2_reference" for f in V.scan_file_safety(distant_never)))

            # Authorized trails/prospect/heal allowlist path passes cleanly
            auth_p = td_p / "pipeline" / "trails_rec" / "common_trails.py"
            auth_p.parent.mkdir(parents=True, exist_ok=True)
            auth_p.write_text('def target(st):\n    return f"outland-{st}-packs"\n', encoding="utf-8")
            self.assertFalse(any(f.category == "prod_r2_reference" for f in V.scan_file_safety(auth_p)))

        # Reference compliant §2.2 R2 guard
        safe_fn_re = re.compile(r"^[a-z0-9][a-z0-9._-]{0,127}\.(pmtiles|db|json)$")
        def good_r2_guard(bucket: str, key: str):
            if bucket != V.STAGING_BUCKET or re.match(r"^outland-.*-packs$", bucket):
                raise ValueError("Blocked bucket")
            if not key or key.startswith("/") or key.endswith("/") or "\\" in key or "//" in key:
                raise ValueError("Unsafe key syntax")
            parts = key.split("/")
            if any(p in ("", ".", "..") for p in parts):
                raise ValueError("Path traversal")
            root = parts[0]
            if root not in ("national", "states", "checkpoints", "benchmarks", "tmp") or len(parts) < 2:
                raise ValueError("Disallowed prefix")
            if root == "states":
                st = parts[1]
                if st not in V.TARGET_35_STATES:
                    raise ValueError("Invalid state")
                if len(parts) >= 3 and parts[2] == "ready":
                    if len(parts) != 4 or not safe_fn_re.match(parts[3]) or not parts[3].startswith(f"{st}_"):
                        raise ValueError("Invalid ready/ filename")
            elif root == "checkpoints":
                if parts[1] != "national" and parts[1] not in V.TARGET_35_STATES:
                    raise ValueError("Invalid checkpoint target")

        r = V.verify_r2_guard_callable(good_r2_guard)
        self.assertTrue(r.ok, r.errors)

        # Verify locked manifest_schema.json validates a valid ShardCheckpoint
        schema_p = ROOT / "docs" / "manifest_schema.json"
        if schema_p.exists():
            with tempfile.TemporaryDirectory() as td:
                cp = Path(td) / "cp.json"
                cp.write_text(json.dumps({
                    "manifestKind": "shard_checkpoint",
                    "schemaVersion": "1.0.0",
                    "shardId": "national_wave0",
                    "stateCode": "national",
                    "layerType": "national_bulk",
                    "status": "completed",
                    "r2Key": "checkpoints/national/wave0.json",
                    "updatedAtUtc": "2026-12-02T03:00:00Z",
                }), encoding="utf-8")
                mr = V.validate_manifest(cp, schema_path=schema_p)
                self.assertTrue(mr.ok, mr.errors)


if __name__ == "__main__":
    unittest.main(verbosity=2)
