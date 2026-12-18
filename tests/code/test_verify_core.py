"""Independent verification & live smoke-test suite for eng-core (pipeline/core/)."""
from __future__ import annotations

import asyncio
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
import pipeline.core as core_pkg
from pipeline.core import arcgis_fast, cli, config, download, national_bulk, schema, state_harvester


class TestEngCoreStaticAndSafety(unittest.TestCase):
    def test_static_safety_scan(self):
        res = V.scan_directory_safety(ROOT / "pipeline" / "core")
        self.assertTrue(res.ok, res.errors)

    def test_required_exports(self):
        for name in ("fetch_national", "build_state_core", "CoreConfig", "probe_capabilities"):
            self.assertTrue(hasattr(core_pkg, name), f"Missing required export: {name}")

    def test_prod15_states_rejected_and_disk_guard(self):
        for st in ("mt", "id", "wy", "co", "fl", "va"):
            with self.assertRaises(config.StagingIsolationError):
                config.validate_state_code(st)
        r = V.verify_disk_guard_callable(config.assert_disk_space, min_free_gb=15.0)
        self.assertTrue(r.ok, r.errors)

    def test_cohort_download_and_schema_rules(self):
        # ArcGIS Hub v1/v3 MUST avoid Range
        self.assertTrue(download.must_avoid_range("https://hub.arcgis.com/api/download/v1/items/abc/gpkg"))
        self.assertTrue(download.must_avoid_range("https://hub.arcgis.com/api/v3/datasets/xyz/downloads/data"))
        self.assertTrue(download.must_avoid_range("https://example.com/a.zip", accept_ranges=False))
        self.assertFalse(download.must_avoid_range("https://s3.amazonaws.com/bucket/file.parquet"))

        # Multi-URL normalization (MS 2-part list)
        self.assertEqual(download.normalize_url_list(["https://a", "https://b"]), ["https://a", "https://b"])
        self.assertEqual(download.normalize_url_list("https://a"), ["https://a"])
        self.assertEqual(download.normalize_url_list(None), [])

        # NC lowercase aliases
        props, bb = schema.normalize_parcel_properties(
            {"ownname": "JANE DOE", "siteadd": "100 MAIN ST", "mailadd": "PO BOX 1", "parno": "NC-99", "gisacres": 42.5},
            {"type": "Polygon", "coordinates": [[[-79, 35], [-78.9, 35], [-78.9, 35.1], [-79, 35.1], [-79, 35]]]},
            state_upper="NC",
            fallback_id="NC-1",
        )
        self.assertEqual(props["ownerName"], "JANE DOE")
        self.assertEqual(props["parcelId"], "NC-99")
        self.assertEqual(props["situsAddress"], "100 MAIN ST")
        self.assertEqual(props["mailingAddress"], "PO BOX 1")
        self.assertEqual(props["stateCode"], "NC")

        # SC Closed / PAD-US XA easement filter
        self.assertIsNone(schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [[[-80, 34], [-79.9, 34], [-79.9, 34.1], [-80, 34]]]}, "properties": {"Pub_Access": "Closed", "Unit_Nm": "Private Easement"}},
            state_name="South Carolina",
        ))
        self.assertIsNone(schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": {"type": "Polygon", "coordinates": [[[-80, 34], [-79.9, 34], [-79.9, 34.1], [-80, 34]]]}, "properties": {"Pub_Access": "XA", "Mang_Name": "NGO"}},
            state_name="South Carolina",
        ))

        # DATA-02 regression: Private individual landowners & non-public entities MUST NEVER leak into public_lands
        hi_poly = {"type": "Polygon", "coordinates": [[[-155.5, 19.6], [-155.4, 19.6], [-155.4, 19.7], [-155.5, 19.7], [-155.5, 19.6]]]}
        for bad_owner in ("AKI THOMAS G", "TAVARES JOSEPH JR", "REED DORIS M ETAL", "KAMEHAMEHA SCHOOLS", "PARKER RANCH", "US POSTAL SERVICE", "ROAD", "HART", "NORTH SHORE VISTAS"):
            self.assertIsNone(
                schema.normalize_public_land_feature(
                    {"type": "Feature", "geometry": hi_poly, "properties": {"OWNER": bad_owner}},
                    state_name="Hawaii",
                    agency_override="AUTO",
                ),
                f"Private/non-public owner leaked into public_lands: {bad_owner}",
            )
        # Valid HI public agencies pass and normalize cleanly
        hi_ok = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": hi_poly, "properties": {"OWNER": "SOFH DLNR", "Unit_Nm": "Puu Waawaa Forest Reserve"}},
            state_name="Hawaii",
            agency_override="AUTO",
        )
        self.assertIsNotNone(hi_ok)
        self.assertEqual(hi_ok["properties"]["agencyCode"], "DLNR")
        self.assertEqual(hi_ok["properties"]["unitName"], "Puu Waawaa Forest Reserve")

        # USFS trails geodesic lengthMiles populated
        tr = schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-122.0, 47.0], [-122.0, 47.05]]},
            "properties": {"TRAIL_NAME": "Ridge Trail", "TRAIL_NO": "101"},
        })
        self.assertIsNotNone(tr)
        self.assertGreater(tr["properties"]["lengthMiles"], 3.0)

        # Polygon access -> Point centroid (mt_fwp_access)
        acc = schema.normalize_access_feature({
            "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [[[-90, 45], [-89.9, 45], [-89.9, 45.1], [-90, 45.1], [-90, 45]]]},
            "properties": {"WMA_NAME": "North Marsh WMA"},
        }, agency="MNDNR")
        self.assertIsNotNone(acc)
        self.assertEqual(acc["geometry"]["type"], "Point")

        # Wilderness lowercase wildernessname
        w = schema.normalize_wilderness_feature({
            "type": "Feature",
            "geometry": {"type": "Polygon", "coordinates": [[[-120, 44], [-119.9, 44], [-119.9, 44.1], [-120, 44]]]},
            "properties": {"NAME": "Three Sisters Wilderness", "ACRES": 281190},
        })
        self.assertIsNotNone(w)
        self.assertEqual(w["properties"]["wildernessname"], "Three Sisters Wilderness")

    def test_usfs_mvum_road_and_trail_schema_normalization(self):
        line_geom = {"type": "LineString", "coordinates": [[-114.0, 46.8], [-113.98, 46.82]]}

        # 1. Real USFS Trans_MVUM_Road: highway-legal seasonal road
        road_hwy = schema.normalize_mvum_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "ID": "2148020",
                "NAME": "NO NAME",
                "SYMBOL": "4",
                "MVUM_SYMBOL_NAME": "Roads open to highway legal vehicles only, Seasonal",
                "SEASONAL": "seasonal",
                "OPERATIONALMAINTLEVEL": "2 - HIGH CLEARANCE VEHICLES",
                "SURFACETYPE": "NAT - NATIVE MATERIAL",
                "SYSTEM": "NFSR - NATIONAL FOREST SYSTEM ROAD",
                "PASSENGERVEHICLE": "open",
                "PASSENGERVEHICLE_DATESOPEN": "04/01-11/30",
                "HIGHCLEARANCEVEHICLE": "open",
                "HIGHCLEARANCEVEHICLE_DATESOPEN": "04/01-11/30",
                "TRUCK": "open",
                "TRUCK_DATESOPEN": "04/01-11/30",
                "BUS": "open",
                "BUS_DATESOPEN": "04/01-11/30",
                "MOTORHOME": "open",
                "MOTORHOME_DATESOPEN": "04/01-11/30",
                "E_BIKE_CLASS1": "open",
            },
        })
        self.assertIsNotNone(road_hwy)
        rp = road_hwy["properties"]
        self.assertEqual(rp["roadName"], "FR 2148020")
        self.assertEqual(rp["routeType"], "road")
        self.assertEqual(rp["designation"], "Roads open to highway legal vehicles only, Seasonal")
        self.assertEqual(rp["vehicleClass"], "highway_4x4")
        self.assertTrue(rp["seasonal"])
        self.assertEqual(rp["datesOpen"], "04/01-11/30")
        self.assertEqual(rp["seasonalNote"], "04/01-11/30")
        self.assertEqual(rp["maintLevel"], "2 - HIGH CLEARANCE VEHICLES")
        self.assertEqual(rp["surface"], "NAT - NATIVE MATERIAL")
        self.assertIn("High Clearance", rp["allowedVehicles"])
        self.assertTrue(rp["ebikeAllowed"])
        # Idempotent on re-normalization from Parquet
        self.assertEqual(schema.normalize_mvum_feature(road_hwy), road_hwy)

        # 2. Real USFS Trans_MVUM_Trail: unnamed 50" ATV trail MUST NEVER be prefixed "FR {id}"!
        atv_trail = schema.normalize_mvum_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "ID": "731",
                "SYMBOL": "8",
                "MVUM_SYMBOL_NAME": 'Trails open to vehicles 50" or less in width, Seasonal',
                "SEASONAL": "seasonal",
                "TRAILSYSTEM": "NFST - NATIONAL FOREST SYSTEM TRAIL",
                "ATV": "open",
                "ATV_DATESOPEN": "05/15-11/30",
                "MOTORCYCLE": "open",
                "MOTORCYCLE_DATESOPEN": "05/15-11/30",
                "OTHERWHEELED_OHV": "open",
                "OTHERWHEELED_OHV_DATESOPEN": "05/15-11/30",
            },
        })
        self.assertIsNotNone(atv_trail)
        ap = atv_trail["properties"]
        self.assertEqual(ap["routeType"], "trail")
        self.assertEqual(ap["roadName"], "Trail 731")
        self.assertFalse(ap["roadName"].startswith("FR "))
        self.assertEqual(ap["vehicleClass"], "atv_50")
        self.assertEqual(ap["trailWidth"], '<=50"')
        self.assertEqual(ap["designation"], 'Trails open to vehicles 50" or less in width, Seasonal')
        self.assertTrue(ap["seasonal"])
        self.assertEqual(ap["datesOpen"], "05/15-11/30")
        self.assertEqual(schema.normalize_mvum_feature(atv_trail), atv_trail)

        # 3. Real USFS Trans_MVUM_Trail: single-track motorcycle trail
        moto_trail = schema.normalize_mvum_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "ID": "691",
                "SYMBOL": "10",
                "MVUM_SYMBOL_NAME": "Trails open to motorcycles, Seasonal",
                "SEASONAL": "seasonal",
                "TRAILSYSTEM": "NFST - NATIONAL FOREST SYSTEM TRAIL",
                "MOTORCYCLE": "open",
                "MOTORCYCLE_DATESOPEN": "06/16-12/31",
            },
        })
        mp = moto_trail["properties"]
        self.assertEqual(mp["routeType"], "trail")
        self.assertEqual(mp["roadName"], "Trail 691")
        self.assertEqual(mp["vehicleClass"], "moto_singletrack")
        self.assertEqual(mp["trailWidth"], "Singletrack")
        self.assertEqual(mp["datesOpen"], "06/16-12/31")
        self.assertTrue(mp["seasonal"])

        # 4. Special Designation >50" UTV/SxS trail + split seasonal windows & alias field names
        utv_trail = schema.normalize_mvum_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "ID": "404",
                "NAME": "PAIUTE CONNECTOR",
                "SYMBOL": "12",
                "MVUM_SYMBOL_NAME": "Special Designation, Seasonal",
                "SEASONAL": "seasonal",
                "TRAILSYSTEM": "NFST - NATIONAL FOREST SYSTEM TRAIL",
                "WHEELED_OHV_GT50_DATESOPEN": "05/01-11/15",
                "ATV_DATESOPEN": "05/01-11/15",
                "MOTORCYCLE_DATESOPEN": "06/01-10/31",
            },
        })
        up = utv_trail["properties"]
        self.assertEqual(up["routeType"], "trail")
        self.assertEqual(up["roadName"], "PAIUTE CONNECTOR")
        self.assertEqual(up["vehicleClass"], "utv_sxs")
        self.assertEqual(up["trailWidth"], '>50"')
        self.assertIn("05/01-11/15", up["datesOpen"])
        self.assertIn("06/01-10/31", up["datesOpen"])
        self.assertTrue(up["seasonal"])

        # 5. All-vehicles yearlong road (fallback SYMBOL_NAME & PASSENGERCAR_DATESOPEN alias)
        all_road = schema.normalize_mvum_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "ID": "102",
                "NAME": "GOLD CREEK RD",
                "SYMBOL": "1",
                "SYMBOL_NAME": "Roads open to all Vehicles, Yearlong",
                "SEASONAL": "yearlong",
                "OPER_MAINT_LEVEL": "3 - SUITABLE FOR PASSENGER CARS",
                "PASSENGERCAR_DATESOPEN": "01/01-12/31",
                "ATV_DATESOPEN": "01/01-12/31",
            },
        })
        arp = all_road["properties"]
        self.assertEqual(arp["vehicleClass"], "all_vehicles")
        self.assertFalse(arp["seasonal"])
        self.assertEqual(arp["datesOpen"], "01/01-12/31")
        self.assertEqual(arp["seasonalNote"], "Yearlong")
        self.assertEqual(arp["maintLevel"], "3 - SUITABLE FOR PASSENGER CARS")

    def test_usfs_trail_terra_filter_and_attributes(self):
        line_geom = {"type": "LineString", "coordinates": [[-114.0, 46.8], [-113.98, 46.82]]}

        # Non-TERRA snow & water trails MUST be excluded from standard hiking/biking layer
        self.assertIsNone(schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {"TRAIL_NAME": "SARDINE SNOWMOBILE", "TRAIL_TYPE": "SNOW", "SNOW_MOTORIZED": "Y"},
        }))
        self.assertIsNone(schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {"TRAIL_NAME": "RIVER CANOE ROUTE", "TRAIL_TYPE": "WATER", "WATER_MOTORIZED": "N"},
        }))

        # TERRA bike-legal singletrack with e-bike restriction
        bike_tr = schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "TRAIL_NAME": "BIG SPRINGS",
                "TRAIL_NO": "610",
                "TRAIL_TYPE": "TERRA",
                "TRAIL_CLASS": "3",
                "TRAIL_SURFACE": "NATIVE MATERIAL",
                "TYPICAL_TREAD_WIDTH": "TW03 - 18-24 INCHES",
                "TYPICAL_TRAIL_GRADE": "TG05 - +12-20%",
                "TERRA_MOTORIZED": "N",
                "ALLOWED_TERRA_USE": "321",
                "BICYCLE_MANAGED": "01/01-12/31",
                "E_BIKE_CLASS1_RESTRICTED": "01/01-12/31",
                "SEGMENT_LENGTH": 2.45,
            },
        })
        self.assertIsNotNone(bike_tr)
        bp = bike_tr["properties"]
        self.assertEqual(bp["trailType"], "TERRA")
        self.assertEqual(bp["allowedTerraUse"], "321")
        self.assertTrue(bp["bikeLegal"])
        self.assertEqual(bp["bicycleAllowed"], "01/01-12/31")
        self.assertEqual(bp["surface"], "NATIVE MATERIAL")
        self.assertEqual(bp["treadWidth"], "TW03 - 18-24 INCHES")
        self.assertEqual(bp["trailGrade"], "TG05 - +12-20%")
        self.assertEqual(bp["ebike"], "restricted")
        self.assertFalse(bp["ebikeAllowed"])
        self.assertFalse(bp["motorized"])
        self.assertEqual(bp["lengthMiles"], 2.45)
        self.assertEqual(schema.normalize_trail_feature(bike_tr), bike_tr)

        # Yearlong BICYCLE_RESTRICTED overrides to bikeLegal=False; E_BIKE_CLASS1_MANAGED -> ebikeAllowed=True
        wild_tr = schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "TRAIL_NAME": "WILDERNESS FOOTPATH",
                "TRAIL_TYPE": "TERRA",
                "ALLOWED_TERRA_USE": "21",
                "BICYCLE_RESTRICTED": "01/01-12/31",
                "TERRA_MOTORIZED": "N",
            },
        })
        self.assertFalse(wild_tr["properties"]["bikeLegal"])
        self.assertEqual(wild_tr["properties"]["bicycleAllowed"], "no")

        ebike_tr = schema.normalize_trail_feature({
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "TRAIL_NAME": "EBIKE LOOP",
                "TRAIL_TYPE": "TERRA",
                "BICYCLE_ALLOWED": "YES",
                "E_BIKE_CLASS1_MANAGED": "05/01-11/01",
                "TERRA_MOTORIZED": "Y",
            },
        })
        self.assertTrue(ebike_tr["properties"]["bikeLegal"])
        self.assertTrue(ebike_tr["properties"]["ebikeAllowed"])
        self.assertEqual(ebike_tr["properties"]["ebike"], "class1")
        self.assertTrue(ebike_tr["properties"]["motorized"])


class TestEngCoreContractAndBugChecks(unittest.TestCase):
    def test_r2_national_sync_includes_mvum_trails(self):
        """_sync_national_from_r2_if_needed MUST pull edw_mvum_trails.parquet (used at state_harvester.py:991)."""
        seen_keys: list[str] = []
        with tempfile.TemporaryDirectory() as td:
            with mock.patch("pipeline.orchestrator.r2_sync.object_exists") as m_ex:
                def _rec(key, **kw):
                    seen_keys.append(key)
                    return None
                m_ex.side_effect = _rec
                state_harvester._sync_national_from_r2_if_needed(
                    "r2://outland-35state-staging/national",
                    Path(td),
                    "wa",
                    min_free_gb=15.0,
                )
        self.assertIn(
            "national/usfs/edw_mvum_trails.parquet",
            seen_keys,
            f"_sync_national_from_r2_if_needed omitted national/usfs/edw_mvum_trails.parquet! Pulled: {seen_keys}",
        )

    def test_mi_adventure_guide_catalog_clean_and_strips_removed_pins(self):
        """R3-01 / DATA-16 regression: catalog/mi_adventure_guide.json has 63 clean Adam DiPietro pins,
        and merge_adventure_guide_into_pmtiles strips removed pins from tiles even when no remaining pin sits in that tile."""
        import gzip
        import json
        from pmtiles.reader import MmapSource, Reader, all_tiles
        from pmtiles.tile import Compression, TileType, zxy_to_tileid
        from pmtiles.writer import Writer as PMTilesWriter
        from pipeline.core.inject_mi_adventure_guide import merge_adventure_guide_into_pmtiles

        cat_path = Path(__file__).resolve().parents[2] / "catalog" / "mi_adventure_guide.json"
        fc = json.loads(cat_path.read_text(encoding="utf-8"))
        self.assertEqual(len(fc["features"]), 63)
        for feat in fc["features"]:
            p = feat["properties"]
            self.assertIn("Adam DiPietro", str(p.get("sourceCredit", "")))
            self.assertNotIn("restrict", str(p.get("accessLevel", "")).lower())
            self.assertNotIn("665th", str(p.get("title", "")).lower())
            self.assertNotEqual(str(p.get("id", "")), "mi-up-40-baltic-mine-stella-cheese")
            if str(p.get("id", "")) == "mi-up-46c-lake-mine-spring":
                self.assertEqual(str(p.get("guideSection", "")), "General Cool Places")
                self.assertEqual(str(p.get("secondaryCoords", "")).strip(), "")
            if str(p.get("id", "")) in ("mi-up-26-mesnard-mine", "mi-up-36-the-dredger"):
                self.assertIn("right-of-way", str(p.get("directions", "")).lower())
                self.assertIn("private", str(p.get("warning", "")).lower())
                self.assertNotIn("water tunnels", str(p.get("directions", "")).lower())

        # All 50 state adventure guides in catalog/: 2,097 pins, 50/50 states have WATERFALL, ok-ag-38 purged
        cat_dir = Path(__file__).resolve().parents[2] / "catalog"
        guide_files = sorted(cat_dir.glob("*_adventure_guide.json"))
        self.assertEqual(len(guide_files), 50)
        total_pins = 0
        for gf in guide_files:
            g = json.loads(gf.read_text(encoding="utf-8"))
            feats = g["features"]
            self.assertEqual(g["metadata"]["pinCount"], len(feats), gf.name)
            total_pins += len(feats)
            wf_count = sum(1 for f in feats if f["properties"]["category"] == "WATERFALL")
            self.assertGreaterEqual(wf_count, 1, f"{gf.name} missing WATERFALL spot")
            if gf.name == "nv_adventure_guide.json":
                self.assertEqual(len(feats), 45)
                self.assertGreaterEqual(wf_count, 2)
                nv_ids = {f["properties"]["id"] for f in feats}
                self.assertIn("nv-ag-46-kings-canyon-waterfall", nv_ids)
                self.assertIn("nv-ag-47-hunter-creek-falls", nv_ids)
            if gf.name == "ok_adventure_guide.json":
                self.assertEqual(len(feats), 37)
                ok_ids = {f["properties"]["id"] for f in feats}
                self.assertNotIn("ok-ag-38-camp-nichols-fort-ruins", ok_ids)
            if gf.name == "sd_adventure_guide.json":
                sd24 = next(f["properties"] for f in feats if f["properties"]["id"] == "sd-ag-24-scenic-badlands-ghost-town")
                self.assertIn("right-of-way", sd24["directions"].lower())
                self.assertIn("private", sd24["warning"].lower())
        self.assertEqual(total_pins, 2097)

        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as td:
            work = Path(td)
            src_pm = work / "base.pmtiles"
            mid_pm = work / "with_two.pmtiles"
            dst_pm = work / "with_one.pmtiles"
            # Build minimal valid PMTiles with a dummy public_lands tile at z10 covering Keweenaw
            with src_pm.open("wb") as fh:
                w = PMTilesWriter(fh)
                w.write_tile(zxy_to_tileid(10, 261, 358), gzip.compress(b""))
                w.finalize(
                    {
                        "tile_type": TileType.MVT,
                        "tile_compression": Compression.GZIP,
                        "min_zoom": 10,
                        "max_zoom": 12,
                        "min_lon_e7": -905000000,
                        "min_lat_e7": 416000000,
                        "max_lon_e7": -821000000,
                        "max_lat_e7": 484000000,
                        "center_zoom": 10,
                        "center_lon_e7": -880000000,
                        "center_lat_e7": 473000000,
                    },
                    {"vector_layers": [{"id": "public_lands", "minzoom": 10, "maxzoom": 12, "fields": {}}]},
                )
            g2 = work / "g2.json"
            g2.write_text(json.dumps({
                "type": "FeatureCollection",
                "features": [
                    {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-87.91165, 47.397083]},
                     "properties": {"id": "keep-1", "title": "Bare Bluff", "sourceCredit": "Adam DiPietro"}},
                    {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-88.17375, 47.37273]},
                     "properties": {"id": "drop-665", "title": "665th Air Force Radar Station", "accessLevel": "Private / Restricted"}},
                ],
            }), encoding="utf-8")
            g1 = work / "g1.json"
            g1.write_text(json.dumps({
                "type": "FeatureCollection",
                "features": [
                    {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-87.91165, 47.397083]},
                     "properties": {"id": "keep-1", "title": "Bare Bluff", "sourceCredit": "Adam DiPietro"}},
                ],
            }), encoding="utf-8")
            merge_adventure_guide_into_pmtiles(src_pm, g2, mid_pm)
            merge_adventure_guide_into_pmtiles(mid_pm, g1, dst_pm)
            with dst_pm.open("rb") as fh:
                ms = MmapSource(fh)
                try:
                    for _, tb in all_tiles(ms):
                        dec = gzip.decompress(tb)
                        self.assertNotIn(b"665th", dec)
                finally:
                    if getattr(ms, "mmap", None) is not None:
                        ms.mmap.close()

    def test_rest_parcel_slice_failure_over_2pct_fails_qa_and_preserves_resume_file(self):
        """When REST harvest raises >2% slice failure, QA-CORE-PARCELS MUST fail AND partial .geojsonl must stay for resume."""
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            work_dir = td_p / "work"
            norm_dir = td_p / "norm"
            ready_dir = td_p / "ready"
            for d in (work_dir, norm_dir, ready_dir):
                d.mkdir()
            fake_cfg = {
                "name": "Delaware",
                "bbox": [-75.8, 38.4, -75.0, 39.8],
                "parcelUrls": ["https://example.gov/ArcGIS/rest/services/Parcels/MapServer/0"],
            }

            async def fake_fail_harvest(url, out_jl, **kw):
                Path(out_jl).write_text('{"type":"Feature"}\n', encoding="utf-8")
                Path(str(out_jl) + ".ckpt.json").write_text('{"done_slices":["1:100"]}', encoding="utf-8")
                raise RuntimeError("ArcGIS harvest error rate too high: 15/100 slices failed (limit 2%)")

            with mock.patch.object(state_harvester, "harvest_arcgis_layer_async", side_effect=fake_fail_harvest):
                res = asyncio.run(
                    state_harvester._harvest_state_parcels(
                        "de", fake_cfg, work_dir, norm_dir, ready_dir, cleanup_temp=True, build_pmtiles=False
                    )
                )
            # Partial tmp_jl MUST NOT be deleted on failure (breaks .ckpt.json resume!)
            partial_jl = work_dir / "de_parcels_rest_0.geojsonl"
            self.assertTrue(partial_jl.exists(), "Partial REST .geojsonl was deleted in finally: on harvest failure, breaking resume!")
            # AND sliceFailureRatePct MUST reflect failure (>2.0) so QA-CORE-PARCELS fails!
            qa_ok, gates, _ = state_harvester.run_core_qa_gates(
                "de",
                requested_layers={"parcels"},
                basemap_info=None,
                parcels_info=res,
                public_hunt_info=None,
                search_stats=None,
                search_db_path=None,
            )
            self.assertFalse(qa_ok, f"QA-CORE-PARCELS falsely PASSED after >2% REST harvest failure! gates={gates}")


class TestEngCoreLiveSmoke(unittest.TestCase):
    @unittest.skipUnless(
        os.environ.get("RUN_LIVE_TESTS") == "1",
        "Live external/R2/GitHub/GUI test; set RUN_LIVE_TESTS=1 to run",
    )
    def test_live_de_core_micro_smoke_and_independent_validation(self):
        """Real E2E micro-smoke test: fetch-national (openfreemap,tiger,gnis) + build-state DE small bbox."""
        with tempfile.TemporaryDirectory() as td:
            td_p = Path(td)
            nat_work = td_p / "nat_work"
            nat_out = td_p / "nat_out"
            st_work = td_p / "st_work"
            st_out = td_p / "st_out"

            nat_man = national_bulk.fetch_national(
                ROOT / "catalog" / "national_sources.json",
                nat_work,
                nat_out,
                only={"openfreemap", "tiger", "gnis"},
                upload_r2=False,
                cleanup_raw=True,
                min_free_gb=15.0,
            )
            self.assertEqual(nat_man["manifestKind"], "national_manifest")
            # Validate national_manifest.json against Draft 2020-12 schema
            nm_res = V.validate_manifest(nat_out / "national_manifest.json", schema_path=ROOT / "docs" / "manifest_schema.json")
            self.assertTrue(nm_res.ok, nm_res.errors)
            # Verify all 35 buffered polygons created
            polys = list((nat_out / "tiger" / "state_polys").glob("*_buffered_2mi.geojson"))
            self.assertEqual(len(polys), 35, f"Expected 35 state polygons, found {len(polys)}")

            # Build Delaware micro-bbox (Dover area)
            cfg = config.CoreConfig(
                work_dir=st_work,
                out_dir=st_out,
                national_cache_dir=nat_out,
                min_free_gb=15.0,
                max_concurrency=8,
                cleanup_temp=True,
                build_pmtiles=True,
                upload_r2=False,
                resume=True,
                max_parcel_features=200,
                clip_bbox=(-75.58, 39.12, -75.48, 39.20),
            )
            st_man = state_harvester.build_state_core(
                "de",
                ROOT / "catalog" / "registry_35states.json",
                ROOT / "catalog" / "national_sources.json",
                nat_out,
                cfg,
            )
            self.assertTrue(st_man["qaPassed"], f"DE Core QA failed: {st_man['qaGates']}")

            st_root = st_out / "states" / "de"
            # 1. Validate staging_manifest.json & manifest.dropin.json against locked schema
            for mfile in ("staging_manifest.json", "manifest.dropin.json"):
                mr = V.validate_manifest(st_root / mfile, schema_path=ROOT / "docs" / "manifest_schema.json")
                self.assertTrue(mr.ok, f"{mfile}: {mr.errors}")

            # 2. Validate dual-property de_regions_buffered.geojson
            rr = V.validate_regions_geojson(st_root / "regions" / "de_regions_buffered.geojson")
            self.assertTrue(rr.ok, rr.errors)

            # 3. Independently validate all 3 PMTiles (basemap, parcels, public_hunt)
            bm_r = V.validate_pmtiles(
                st_root / "ready" / "de_basemap.pmtiles",
                expected_tile_type="mvt",
                expected_min_zoom=0,
                max_zoom_at_least=14,
                expected_bbox=[-75.6, 39.1, -75.4, 39.25],
                required_vector_layers=["transportation", "place"],
            )
            self.assertTrue(bm_r.ok, f"basemap: {bm_r.errors}")

            pc_r = V.validate_pmtiles(
                st_root / "ready" / "de_parcels.pmtiles",
                expected_tile_type="mvt",
                expected_min_zoom=10,
                expected_max_zoom=14,
                require_clustered=True,
                expected_bbox=[-75.6, 39.1, -75.4, 39.25],
                required_vector_layers=["parcels"],
            )
            self.assertTrue(pc_r.ok, f"parcels: {pc_r.errors}")

            ph_r = V.validate_pmtiles(
                st_root / "ready" / "de_public_hunt.pmtiles",
                expected_tile_type="mvt",
                expected_min_zoom=5,
                expected_max_zoom=13,
                require_clustered=True,
                required_vector_layers=V.PUBLIC_HUNT_LEGACY_LAYERS,
            )
            self.assertTrue(ph_r.ok, f"public_hunt: {ph_r.errors}")

            # 4. Independently validate de_search.db (SQLite FTS5, journal_mode=DELETE, >=1000 rows)
            db_r = V.validate_sqlite_search_db(
                st_root / "ready" / "de_search.db",
                min_rows=1000,
                expected_bbox=[-75.8, 38.4, -75.0, 39.8],
                require_no_wal=True,
            )
            self.assertTrue(db_r.ok, f"search.db: {db_r.errors}")

            # 5. Independently validate normalized GeoParquets
            pq_r = V.validate_parquet(
                st_root / "normalized" / "de_parcels.parquet",
                required_columns=["parcelId", "ownerName", "isGov", "stateCode", "bbox", "geometry"],
                min_rows=10,
                require_geoparquet=True,
            )
            self.assertTrue(pq_r.ok, f"de_parcels.parquet: {pq_r.errors}")

    def test_wave3_public_lands_normalization_and_parcel_gov_heal(self):
        from pipeline.core.heal_parcel_gov_flags import (
            AZ_COUNTY_MAP,
            is_eligible_for_gov_heal,
            is_redacted_owner,
            is_unambiguous_gov_owner,
        )

        poly = {"type": "Polygon", "coordinates": [[[-111.0, 34.0], [-110.9, 34.0], [-110.9, 34.1], [-111.0, 34.1], [-111.0, 34.0]]]}

        # W3L1-01 / W3L3-05 / W3L1-04 / W3L3-03 / W3L2-04 agency normalizations
        trib = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "TRIB", "Unit_Nm": "Navajo Nation"}}, state_name="Arizona")
        self.assertEqual(trib["properties"]["agencyCode"], "TRIBAL")

        usace = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "USACE", "Unit_Nm": "Raystown Recreation Area"}}, state_name="Pennsylvania")
        self.assertEqual(usace["properties"]["agencyCode"], "USACE")

        wadnr = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "DNRUPLANDS", "Unit_Nm": "Tiger Mountain State Forest"}}, state_name="Washington")
        self.assertEqual(wadnr["properties"]["agencyCode"], "WADNR")

        nf_fix = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "STATE", "Unit_Nm": "Chattahoochee National Forest"}}, state_name="Georgia")
        self.assertEqual(nf_fix["properties"]["agencyCode"], "USFS")

        for drop_ag in ("NGO", "TNC", "JNT", "RWD", "PVT_NGO"):
            self.assertIsNone(
                schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": drop_ag, "Unit_Nm": "Private Conservation Easement"}}, state_name="Texas"),
                f"Should drop non-public agency {drop_ag}",
            )

        # W3L1-02 / W3L2-01 parcel gov healer rules
        self.assertTrue(is_redacted_owner("001-000165-00"))
        self.assertTrue(is_eligible_for_gov_heal({"isGov": False, "ownerName": "001-000165-00"}, state_code="az"))
        self.assertTrue(is_unambiguous_gov_owner("US GOVERNMENT"))
        self.assertTrue(is_unambiguous_gov_owner("UNITED STATES OF AMERICA"))
        self.assertTrue(is_unambiguous_gov_owner("STATE OF WISCONSIN"))
        self.assertTrue(is_unambiguous_gov_owner("USDA FOREST SERVICE"))
        # Must NEVER flip genuine private landowners!
        for priv in ("SMITH FAMILY TRUST", "JOHN DOE", "US BANK NA", "WISCONSIN LUMBER LLC", "PARKER RANCH INC"):
            self.assertFalse(is_unambiguous_gov_owner(priv), f"Must NOT match unambiguous gov: {priv}")
            self.assertFalse(is_eligible_for_gov_heal({"isGov": False, "ownerName": priv}, state_code="wi"))
        self.assertEqual(len(AZ_COUNTY_MAP), 15)
        self.assertEqual(AZ_COUNTY_MAP["11"], "Pinal")

    def test_wave4_public_lands_gmu_and_parcel_guards(self):
        from pipeline.core.heal_parcel_gov_flags import VERIFIED_PUB_AGENCIES, is_unambiguous_gov_owner

        poly = {"type": "Polygon", "coordinates": [[[-100.4, 44.4], [-100.3, 44.4], [-100.3, 44.5], [-100.4, 44.5], [-100.4, 44.4]]]}

        # W4L1-01 / W4L2-01: DOD USACE civil-works reservoirs -> USACE + "Oaha"->"Oahe"; Fort Knox stays DOD
        oahe = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "DOD", "Unit_Nm": "Oaha Recreation Area"}}, state_name="South Dakota")
        self.assertEqual(oahe["properties"]["agencyCode"], "USACE")
        self.assertEqual(oahe["properties"]["unitName"], "Oahe Recreation Area")

        knox = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "DOD", "Unit_Nm": "Fort Knox"}}, state_name="Kentucky")
        self.assertEqual(knox["properties"]["agencyCode"], "DOD")

        # W4L3-04 / W4L1-08: MD/ME/CT/KS normalizations & XML/private stripping
        nps_md = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "USPARKSERV", "Unit_Nm": "Antietam"}}, state_name="Maryland")
        self.assertEqual(nps_md["properties"]["agencyCode"], "NPS")
        usfws_md = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "USFW", "Unit_Nm": "Blackwater NWR"}}, state_name="Maryland")
        self.assertEqual(usfws_md["properties"]["agencyCode"], "USFWS")
        patapsco = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "MDDNR", "Des_Tp": "SP", "Unit_Nm": "Patapsco Valley State Park"}}, state_name="Maryland")
        self.assertEqual(patapsco["properties"]["agencyCode"], "SPR")
        baxter = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "MEBPL", "Unit_Nm": "Baxter State Park"}}, state_name="Maine")
        self.assertEqual(baxter["properties"]["agencyCode"], "SPR")
        ct_xml = schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": "CTDEEP", "Unit_Nm": "<ArcGIS Type=\"Editing\"><ArrayOfPropertySet/>"}}, state_name="Connecticut")
        self.assertNotIn("<ArcGIS", ct_xml["properties"]["unitName"])
        for bad_ag in ("GIRLSCOUTCOUNCIL", "DUCKSUNLIMITED", "FEDEASEM", "SPLIT"):
            self.assertIsNone(schema.normalize_public_land_feature({"type": "Feature", "geometry": poly, "properties": {"Mang_Name": bad_ag, "Unit_Nm": "Private Tract"}}, state_name="Kansas"))

        # W4L3-05 / W4L2-06: RI DeerMU & LA Area_ID GMU parsing
        ri_g = schema.normalize_gmu_feature({"type": "Feature", "geometry": poly, "properties": {"DeerMU": 2, "TWNCODE": "BU"}}, unit_label="DMZ")
        self.assertEqual(ri_g["properties"]["districtNumber"], "2")
        la_g = schema.normalize_gmu_feature({"type": "Feature", "geometry": poly, "properties": {"OBJECTID": 15, "Area_ID": 2}}, unit_label="Area")
        self.assertEqual(la_g["properties"]["districtNumber"], "2")

        # Wave-4 agencies in heal_parcel_gov_flags + MS USA/DEPT OF INT explicit gov rule
        for ag in ("SDGFP", "NDGF", "IADNR", "CTDEEP", "MEBPL", "NJDEP", "DNREC", "MDDNR"):
            self.assertIn(ag, VERIFIED_PUB_AGENCIES)
        self.assertTrue(is_unambiguous_gov_owner("USA/DEPT OF INT(US F & W SERV)"))
        self.assertTrue(is_unambiguous_gov_owner("STATE OF SOUTH DAKOTA"))

    def test_w5l3_01_md_state_parks_vs_wma_and_anti_obscure_guard(self):
        """W5L3-01 regression: MD DNR State Parks (DNRName/DESIG/Maryland Park Service) MUST normalize to
        SPR with proper names, private CREP/CE easements MUST be dropped, genuine WMAs/State Forests MUST
        stay green MDDNR, and generic MDDNR polygons MUST NEVER obscure official SPR State Parks."""
        from pipeline.core.heal_parcel_gov_flags import is_generic_gov_owner, pick_clean_owner_name

        patapsco_poly = {"type": "Polygon", "coordinates": [[[-76.76, 39.21], [-76.74, 39.21], [-76.74, 39.23], [-76.76, 39.23], [-76.76, 39.21]]]}
        wma_poly = {"type": "Polygon", "coordinates": [[[-77.41, 39.07], [-77.38, 39.07], [-77.38, 39.09], [-77.41, 39.09], [-77.41, 39.07]]]}

        # 1. MD_ProtectedLands FeatureServer/0 State Parks -> SPR + clean humanized full name
        pvsp = schema.normalize_public_land_feature(
            {
                "type": "Feature",
                "geometry": patapsco_poly,
                "properties": {
                    "DNRType": "DNR Owned Property",
                    "DNRName": "PATAPSCO VALLEY SP",
                    "ManagedBy": "Maryland Park Service",
                    "DESIG": "SP",
                    "LandIntere": "OWN",
                },
            },
            state_name="Maryland",
            agency_override="MDDNR",
        )
        self.assertIsNotNone(pvsp)
        self.assertEqual(pvsp["properties"]["agencyCode"], "SPR")
        self.assertEqual(pvsp["properties"]["unitName"], "Patapsco Valley State Park")

        # Leading-space DESIG=' SP' (Bohemia River SP) & SP-B (South Mountain SB) & NEA (Sang Run SP)
        bohemia = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": patapsco_poly, "properties": {"DNRType": "DNR Owned Property", "DNRName": "BOHEMIA RIVER SP", "ManagedBy": "Maryland Park Service", "DESIG": " SP"}},
            state_name="Maryland", agency_override="MDDNR",
        )
        self.assertEqual(bohemia["properties"]["agencyCode"], "SPR")
        self.assertEqual(bohemia["properties"]["unitName"], "Bohemia River State Park")

        sb = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": patapsco_poly, "properties": {"DNRType": "DNR Owned Property", "DNRName": "SOUTH MOUNTAIN SB", "ManagedBy": "Maryland Park Service", "DESIG": "SP-B"}},
            state_name="Maryland", agency_override="MDDNR",
        )
        self.assertEqual(sb["properties"]["agencyCode"], "SPR")
        self.assertEqual(sb["properties"]["unitName"], "South Mountain State Battlefield")

        # 2. Genuine MD WMAs & State Forests MUST stay green MDDNR with real names!
        mckee = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": wma_poly, "properties": {"DNRType": "DNR Owned Property", "DNRName": "MCKEE BESHERS WMA", "ManagedBy": "Wildlife and Heritage Service", "DESIG": "WMA"}},
            state_name="Maryland", agency_override="MDDNR",
        )
        self.assertEqual(mckee["properties"]["agencyCode"], "MDDNR")
        self.assertEqual(mckee["properties"]["unitName"], "McKee-Beshers WMA")

        millington = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": wma_poly, "properties": {"DNRType": "DNR Owned Property", "DNRName": "MILLINGTON WMA", "ManagedBy": "Wildlife and Heritage Service", "DESIG": "WMA"}},
            state_name="Maryland", agency_override="MDDNR",
        )
        self.assertEqual(millington["properties"]["agencyCode"], "MDDNR")
        self.assertEqual(millington["properties"]["unitName"], "Millington WMA")

        dans = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": wma_poly, "properties": {"DNRType": "DNR Owned Property", "DNRName": "DANS MOUNTAIN WMA", "ManagedBy": "Wildlife and Heritage Service", "DESIG": "WMA"}},
            state_name="Maryland", agency_override="MDDNR",
        )
        self.assertEqual(dans["properties"]["agencyCode"], "MDDNR")
        self.assertEqual(dans["properties"]["unitName"], "Dans Mountain WMA")

        # Upstream quirk: 'SAVAGE RIVER SF\t' mis-tagged DESIG='SP' MUST remain MDDNR State Forest!
        savage_quirk = schema.normalize_public_land_feature(
            {"type": "Feature", "geometry": wma_poly, "properties": {"DNRType": "DNR Owned Property", "DNRName": "SAVAGE RIVER SF\t", "ManagedBy": "Maryland Park Service", "DESIG": "SP"}},
            state_name="Maryland", agency_override="MDDNR",
        )
        self.assertEqual(savage_quirk["properties"]["agencyCode"], "MDDNR")
        self.assertEqual(savage_quirk["properties"]["unitName"], "Savage River State Forest")

        # 3. Private MD DNR Conservation Easements (CREP / Forest Legacy / CEDNR) MUST be rejected!
        for bad_ce in (
            {"DNRType": "DNR Conservation Easement - CREP", "DNRName": "CREP - Central", "DESIG": "CREP", "LandIntere": "CE"},
            {"DNRType": "DNR Conservation Easement - Forest Legacy", "DNRName": "BSA Oest Forest Legacy Easement", "DESIG": "CEDNR", "LandIntere": "CE"},
            {"DNRType": "DNR Conservation Easement - Other", "DNRName": "MISCELLANEOUS PROPERTIES - Central Region", "DESIG": "UNDESIGNATED", "LandIntere": "CE"},
        ):
            self.assertIsNone(
                schema.normalize_public_land_feature({"type": "Feature", "geometry": patapsco_poly, "properties": bad_ce}, state_name="Maryland", agency_override="MDDNR"),
                f"Private conservation easement leaked into public_lands: {bad_ce}",
            )

        # 4. Spatial anti-obscure guard: generic MDDNR overlapping Patapsco SPR is dropped; genuine WMA kept; SPR sorted last!
        generic_overlap = {"type": "Feature", "geometry": patapsco_poly, "properties": {"agencyCode": "MDDNR", "unitName": "Maryland MDDNR Land"}}
        wildland_overlap = {"type": "Feature", "geometry": patapsco_poly, "properties": {"agencyCode": "MDDNR", "unitName": "Patapsco Wildland"}}
        cleaned = schema.suppress_generic_overlaps_on_state_parks([pvsp, generic_overlap, wildland_overlap, mckee])
        self.assertEqual(len(cleaned), 2)
        self.assertEqual(cleaned[0]["properties"], {"agencyCode": "MDDNR", "unitName": "McKee-Beshers WMA"})
        self.assertEqual(cleaned[1]["properties"], {"agencyCode": "SPR", "unitName": "Patapsco Valley State Park"})

        # 5. Parcel gov healer prefers named SPR over generic MDDNR and recognizes generic gov owners
        best = pick_clean_owner_name(
            {("MDDNR", "Maryland MDDNR Land"): 100.0, ("SPR", "Patapsco Valley State Park"): 80.0},
            "md",
            existing_owner="Maryland DNR",
        )
        self.assertEqual(best, "Patapsco Valley State Park")
        self.assertTrue(is_generic_gov_owner("Maryland DNR"))
        self.assertTrue(is_generic_gov_owner("Maryland MDDNR Land"))
        self.assertFalse(is_generic_gov_owner("Patapsco Valley State Park"))
        self.assertFalse(is_generic_gov_owner("McKee-Beshers WMA"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
