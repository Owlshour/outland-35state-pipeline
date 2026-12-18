"""Unit & integration tests for Phase 1 Public-Domain Trails & Riding Destinations ETL (`gov_builder`).

Verifies:
1. Shared data contract for all 4 layers (`mtb_trails`, `ohv_trails`, `ohv_open_areas`, `riding_destinations`).
2. Zero ODbL / OpenStreetMap contamination.
3. Zero banned agencies/datasets (CA CSP, MN DNR, ID IDPR, VA DCR, CO CPW, WV HMT lines, OKDOT,
   IA ISU GISF, MA DCR ORV, NY MAPPWD, MD STATUS=5, AK RS 2477, mine shafts/adits).
4. Zero fabricated IMBA difficulty ratings on federal trails.
5. NWPS Wilderness spatial clipping (inside dropped, partial exterior clipped cleanly).
6. Curated 50-state `ohv_parks_directory.json` completeness & private-park access/fee tagging.
7. End-to-end PMTiles v3 (z7–z14) validation + SQLite FTS5 `places`/`places_fts` integrity & queries.
8. Exact 50-state R2 bucket/key routing & manifest protection.
"""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from shapely.geometry import Polygon, shape
from shapely.strtree import STRtree

from pipeline.trails_rec.common_trails import (
    ALL_50_STATES,
    CANONICAL_VEHICLE_CLASSES,
    EXPANSION_35_STATES,
    PROD_15_STATES,
    r2_target_for_state,
)
from pipeline.trails_rec.gov_builder import (
    DEFAULT_OHV_DIRECTORY_PATH,
    compile_single_state_gov,
    deduplicate_destinations,
    is_banned_gov_feature,
    load_curated_ohv_destinations,
    normalize_blm_mtb_feature,
    normalize_blm_ohv_feature,
    normalize_blm_open_area_feature,
    normalize_nps_mtb_feature,
    normalize_usfs_mtb_feature,
    normalize_usfs_ohv_feature,
    normalize_usfs_rec_site,
    parse_usfs_grade_pct,
    strip_clean_text,
)
from tests.code.validators import validate_pmtiles


class TestTrailsGovETL(unittest.TestCase):
    def setUp(self) -> None:
        # Synthetic NWPS Wilderness square: [-114.0, 46.0] to [-113.5, 46.5]
        self.wilderness_poly = Polygon([
            (-114.0, 46.0),
            (-113.5, 46.0),
            (-113.5, 46.5),
            (-114.0, 46.5),
            (-114.0, 46.0),
        ])
        self.w_geoms = [self.wilderness_poly]
        self.w_tree = STRtree(self.w_geoms)

    def test_usfs_mtb_filters_non_terra_and_clips_wilderness(self) -> None:
        # 1. Snow trail MUST be dropped
        snow_feat = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-114.5, 46.2], [-114.4, 46.2]]},
            "properties": {
                "TRAIL_NAME": "Snowmobile Loop",
                "TRAIL_TYPE": "SNOW",
                "ALLOWED_TERRA_USE": "321",
                "TRAIL_SURFACE": "SNOW",
            },
        }
        self.assertIsNone(
            normalize_usfs_mtb_feature(snow_feat, state_code="mt", wilderness_geoms=self.w_geoms, wilderness_tree=self.w_tree)
        )

        # 2. Hiker-only trail (no bike code '3') MUST be dropped
        hike_only = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-114.5, 46.2], [-114.4, 46.2]]},
            "properties": {
                "TRAIL_NAME": "Hiker Only Ridge",
                "TRAIL_TYPE": "TERRA",
                "ALLOWED_TERRA_USE": "21",
                "TRAIL_SURFACE": "NAT",
            },
        }
        self.assertIsNone(
            normalize_usfs_mtb_feature(hike_only, state_code="mt", wilderness_geoms=self.w_geoms, wilderness_tree=self.w_tree)
        )

        # 3. Trail completely inside NWPS Wilderness MUST be dropped even if bike-tagged
        inside_wild = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-113.9, 46.2], [-113.6, 46.2]]},
            "properties": {
                "TRAIL_NAME": "Illegal Wilderness Bike",
                "TRAIL_TYPE": "TERRA",
                "ALLOWED_TERRA_USE": "321",
                "BICYCLE_MANAGED": "01/01-12/31",
                "TRAIL_SURFACE": "NAT",
            },
        }
        self.assertIsNone(
            normalize_usfs_mtb_feature(inside_wild, state_code="mt", wilderness_geoms=self.w_geoms, wilderness_tree=self.w_tree)
        )

        # 4. Trail crossing Wilderness boundary MUST be clipped strictly outside Wilderness
        crossing = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-114.3, 46.25], [-113.7, 46.25]]},
            "properties": {
                "TRAIL_NAME": "Rattlesnake Singletrack",
                "TRAIL_TYPE": "TERRA",
                "ALLOWED_TERRA_USE": "321",
                "BICYCLE_MANAGED": "05/15-11/15",
                "TRAIL_SURFACE": "NAT",
                "TYPICAL_TRAIL_GRADE": "TG04 - 8-12%",
                "E_BIKE_CLASS1_MANAGED": "05/15-11/15",
                "ADMIN_ORG": "011603",
            },
        }
        res = normalize_usfs_mtb_feature(
            crossing,
            state_code="mt",
            forest_name_map={"0116": "Lolo National Forest"},
            wilderness_geoms=self.w_geoms,
            wilderness_tree=self.w_tree,
        )
        self.assertIsNotNone(res)
        assert res is not None
        clipped_shp = shape(res["geometry"])
        # Clipped geometry must not penetrate interior of Wilderness
        self.assertEqual(clipped_shp.intersection(self.wilderness_poly).length, 0.0)
        p = res["properties"]
        self.assertEqual(p["name"], "Rattlesnake Singletrack")
        self.assertEqual(p["trailSystem"], "Lolo National Forest")
        self.assertEqual(p["difficulty"], "unrated")
        self.assertEqual(p["difficultySource"], "unrated")
        self.assertTrue(p["ebikeAllowed"])
        self.assertEqual(p["maxGradePct"], 12.0)
        self.assertEqual(p["agency"], "USFS")
        self.assertEqual(p["source"], "usfs")
        self.assertEqual(p["sourceLicense"], "Public Domain")
        self.assertEqual(p["stateCode"], "mt")

    def test_blm_and_nps_mtb_exclusions_and_unrated_honesty(self) -> None:
        # BLM non-mechanized MUST be dropped
        blm_nonmech = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-109.5, 38.6], [-109.4, 38.6]]},
            "properties": {
                "ROUTE_PRMRY_NM": "Foot Only Arch",
                "PLAN_ASSET_CLASS": "Transportation System - Trail",
                "PLAN_MODE_TRNSPRT": "Non-Mechanized",
                "PLAN_OHV_ROUTE_DSGNTN": "LIMITED",
            },
        }
        self.assertIsNone(normalize_blm_mtb_feature(blm_nonmech, state_code="ut"))

        # BLM valid bike-legal L4 trail
        blm_bike = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-109.5, 38.6], [-109.45, 38.62]]},
            "properties": {
                "ROUTE_PRMRY_NM": "Navajo Rocks Loop",
                "PLAN_ASSET_CLASS": "Transportation System - Trail",
                "PLAN_MODE_TRNSPRT": "Non-Motorized",
                "PLAN_ALLOW_MODE_TRNSPRT": "MECH_BIKE",
                "OBSRVE_SRFCE_TYPE": "NATURAL",
                "OHV_DSGNTN_LIM_EXPLAIN": "See https://www.mtbproject.com/trail/12345 for details",
            },
        }
        res_blm = normalize_blm_mtb_feature(blm_bike, state_code="ut")
        self.assertIsNotNone(res_blm)
        assert res_blm is not None
        self.assertEqual(res_blm["properties"]["difficulty"], "unrated")
        self.assertEqual(res_blm["properties"]["sourceLicense"], "Public Domain")
        self.assertNotIn("mtbproject.com", res_blm["properties"]["legalNote"].lower())

        # NPS bike-legal unpaved vs paved/non-bike
        nps_hike = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-81.08, 38.06], [-81.07, 38.07]]},
            "properties": {"TRLNAME": "Footpath", "TRLUSE": "Hiker/Pedestrian", "TRLSURFACE": "Native"},
        }
        self.assertIsNone(normalize_nps_mtb_feature(nps_hike, state_code="wv"))

        nps_paved = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-81.08, 38.06], [-81.07, 38.07]]},
            "properties": {"TRLNAME": "Visitor Sidewalk", "TRLUSE": "Bicycle; Hiker", "TRLSURFACE": "Asphalt"},
        }
        self.assertIsNone(normalize_nps_mtb_feature(nps_paved, state_code="wv"))

        nps_ok = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-81.08, 38.06], [-81.07, 38.07]]},
            "properties": {
                "TRLNAME": "Arrowhead Trail",
                "TRLUSE": "Bicycle; Hiker/Pedestrian",
                "TRLSURFACE": "Native Material",
                "TRLSTATUS": "Maintained",
                "UNITNAME": "New River Gorge National Park",
            },
        }
        res_nps = normalize_nps_mtb_feature(nps_ok, state_code="wv")
        self.assertIsNotNone(res_nps)
        assert res_nps is not None
        self.assertEqual(res_nps["properties"]["agency"], "NPS")
        self.assertEqual(res_nps["properties"]["difficulty"], "unrated")

    def test_usfs_mvum_and_blm_gtlf_five_vehicle_classes(self) -> None:
        # USFS MVUM 50" ATV Trail (must NOT be named "FR ..." and MUST preserve datesOpen)
        usfs_atv = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-114.5, 46.8], [-114.45, 46.82]]},
            "properties": {
                "ID": "214B",
                "NAME": "NO NAME",
                "SYMBOL": "8",
                "MVUM_SYMBOL_NAME": 'Trails open to vehicles 50" or less in width, Seasonal',
                "ATV": "open",
                "ATV_DATESOPEN": "06/15-10/15",
                "MOTORCYCLE": "open",
                "MOTORCYCLE_DATESOPEN": "06/15-10/15",
                "FORESTNAME": "Lolo National Forest",
                "ADMINORG": "011603",
            },
        }
        r_atv = normalize_usfs_ohv_feature(
            usfs_atv,
            route_type="trail",
            state_code="mt",
            trail_enrich_map={("214B", "0116"): {"surface": "NAT", "maxGradePct": 15.0}},
            wilderness_geoms=self.w_geoms,
            wilderness_tree=self.w_tree,
        )
        self.assertIsNotNone(r_atv)
        assert r_atv is not None
        p = r_atv["properties"]
        self.assertEqual(p["vehicleClass"], "atv_50")
        self.assertEqual(p["routeType"], "trail")
        self.assertFalse(p["name"].startswith("FR "))
        self.assertEqual(p["datesOpen"], "06/15-10/15")
        self.assertTrue(p["seasonal"])
        self.assertEqual(p["surface"], "Native Dirt")
        self.assertEqual(p["maxGradePct"], 15.0)
        self.assertEqual(p["source"], "usfs_mvum")
        self.assertEqual(p["sourceLicense"], "Public Domain")

        # BLM GTLF across all 5 classes + typo fix + closed exclusion
        blm_cases = [
            ("MTC_ONLY", "MOTORIZED SINGLE TRACK", "trail", "moto_singletrack"),
            ("MTC_ATV_ONLY", "ATV", "trail", "atv_50"),
            ("MTC_ATV_UTV_ONLY", "UTV", "trail", "utv_sxs"),
            ("STRT_LGL_VEH", "4WD HIGH CLEARANCE / SPECIALIZED", "road", "highway_4x4"),
            ("ALL_MOTO_VEH", "4WD LOW", "road", "all_vehicles"),
        ]
        for allow_mode, use_cls, rtype, expected_vc in blm_cases:
            feat = {
                "type": "Feature",
                "geometry": {"type": "LineString", "coordinates": [[-109.6, 38.5], [-109.55, 38.52]]},
                "properties": {
                    "ROUTE_PRMRY_NM": f"Route {expected_vc}",
                    "PLAN_ASSET_CLASS": "Transportation System - Trail" if rtype == "trail" else "Transportation System - Primitive Road",
                    "PLAN_OHV_ROUTE_DSGNTN": "LIMITED",
                    "OHV_ROUTE_DSGNTN_LIM": "LIMITED BY TYPE OF VEHICL AND SEASON",
                    "OHV_DSGNTN_LIM_EXPLAIN": "Open May 1 - Nov 30",
                    "PLAN_ALLOW_MODE_TRNSPRT": allow_mode,
                    "OBSRVE_ROUTE_USE_CLASS": use_cls,
                    "PLAN_SEASON_RSTRCT_CODE": "YES",
                    "OBSRVE_SRFCE_TYPE": "NATURAL",
                },
            }
            out = normalize_blm_ohv_feature(feat, default_route_type=rtype, is_limited=True, state_code="ut")
            self.assertIsNotNone(out)
            assert out is not None
            op = out["properties"]
            self.assertEqual(op["vehicleClass"], expected_vc)
            self.assertIn(op["vehicleClass"], CANONICAL_VEHICLE_CLASSES)
            self.assertIn("Vehicle", op["designation"])
            self.assertNotIn("VEHICL ", op["designation"])
            self.assertTrue(op["seasonal"])
            self.assertEqual(op["source"], "blm_gtlf")
            self.assertEqual(op["sourceLicense"], "Public Domain")

        # BLM CLOSED & Linear Disturbance & Impassable MUST be dropped
        for bad_props in (
            {"PLAN_OHV_ROUTE_DSGNTN": "CLOSED", "PLAN_ASSET_CLASS": "Transportation System - Road"},
            {"PLAN_OHV_ROUTE_DSGNTN": "OPEN", "PLAN_ASSET_CLASS": "Linear Disturbance"},
            {"PLAN_OHV_ROUTE_DSGNTN": "OPEN", "PLAN_ASSET_CLASS": "Not Assessed"},
            {"PLAN_OHV_ROUTE_DSGNTN": "OPEN", "OBSRVE_ROUTE_USE_CLASS": "IMPASSABLE"},
        ):
            bad_feat = {
                "type": "Feature",
                "geometry": {"type": "LineString", "coordinates": [[-109.6, 38.5], [-109.55, 38.52]]},
                "properties": bad_props,
            }
            self.assertIsNone(normalize_blm_ohv_feature(bad_feat, default_route_type="road", is_limited=False, state_code="ut"))

    def test_zero_odbl_and_banned_agencies_and_mine_hazards(self) -> None:
        # ODbL contamination must fail guard
        self.assertTrue(is_banned_gov_feature("mtb_trails", {"source": "osm", "sourceLicense": "ODbL 1.0", "name": "Trail"}))
        self.assertTrue(is_banned_gov_feature("riding_destinations", {"source": "OpenStreetMap", "sourceLicense": "ODbL", "name": "Peak"}))

        # Banned agencies on trail line layers must fail guard
        banned_samples = [
            {"agency": "CA State Parks", "source": "ca_csp", "name": "SVRA Loop"},
            {"agency": "Minnesota DNR", "source": "trans_ohv_trails_mn", "name": "Soo Line"},
            {"agency": "IDPR", "source": "idaho_recreation_trails", "name": "IDPR Route"},
            {"agency": "Virginia DCR", "source": "vdcr", "name": "SP Trail"},
            {"agency": "Colorado Parks and Wildlife", "source": "cotrex", "name": "COTREX Trail"},
            {"agency": "Hatfield-McCoy", "source": "trailsheaven", "name": "Bearwallow Trail 12"},
            {"agency": "OKDOT", "source": "okdot", "name": "OK Trail"},
            {"agency": "ISU GISF", "source": "isu gisf", "name": "IA Trail"},
            {"agency": "MA DCR ORV", "source": "ma dcr orv", "name": "Fire Road"},
            {"agency": "NYSDEC", "source": "mappwd", "name": "MAPPWD Access"},
            {"agency": "MD DNR", "status": "5", "name": "Illegal Social Trail"},
            {"agency": "AK DNR", "source": "rs 2477", "name": "Disputed Track"},
        ]
        for props in banned_samples:
            self.assertTrue(is_banned_gov_feature("ohv_trails", props), f"Should reject banned sample: {props}")
            self.assertTrue(is_banned_gov_feature("mtb_trails", props), f"Should reject banned sample: {props}")

        # Mine shafts / adits MUST be blocked on ALL layers
        self.assertTrue(is_banned_gov_feature("riding_destinations", {"name": "Old Silver Mine Shaft", "sourceLicense": "Public Domain"}))
        self.assertTrue(is_banned_gov_feature("riding_destinations", {"name": "Canyon Adit", "sourceLicense": "Public Domain"}))

        # Valid Federal Public Domain passes cleanly
        self.assertFalse(is_banned_gov_feature("ohv_trails", {"name": "Pipestone Trail 12", "agency": "USFS", "source": "usfs_mvum", "sourceLicense": "Public Domain"}))

    def test_curated_ohv_directory_covers_all_50_states(self) -> None:
        self.assertTrue(DEFAULT_OHV_DIRECTORY_PATH.is_file())
        by_state = load_curated_ohv_destinations(DEFAULT_OHV_DIRECTORY_PATH)
        self.assertEqual(set(by_state.keys()), set(ALL_50_STATES))
        total = sum(len(v) for v in by_state.values())
        self.assertGreaterEqual(total, 200, f"Expected >=200 curated POIs across 50 states, got {total}")

        private_count = 0
        for st, feats in by_state.items():
            self.assertGreaterEqual(len(feats), 3, f"State {st} has fewer than 3 curated POIs")
            for f in feats:
                self.assertEqual(f["geometry"]["type"], "Point")
                p = f["properties"]
                self.assertIn(p["accessType"], ("public_free", "public_fee", "private_commercial"))
                self.assertTrue(p["feeNote"])
                self.assertFalse(is_banned_gov_feature("riding_destinations", p))
                if p["accessType"] == "private_commercial":
                    private_count += 1
        self.assertGreaterEqual(private_count, 35)

    def test_r2_routing_and_manifest_guard(self) -> None:
        for st in PROD_15_STATES:
            b, k = r2_target_for_state(st, f"{st}_trails_gov.pmtiles")
            self.assertEqual(b, f"outland-{st}-packs")
            self.assertEqual(k, f"{st}_trails_gov.pmtiles")
        for st in EXPANSION_35_STATES:
            b, k = r2_target_for_state(st, f"{st}_trails_gov.pmtiles")
            self.assertEqual(b, "outland-35state-staging")
            self.assertEqual(k, f"states/{st}/ready/{st}_trails_gov.pmtiles")
        with self.assertRaises(ValueError):
            r2_target_for_state("mt", "manifest.json")

    def test_end_to_end_pmtiles_and_sqlite_fts5_integrity(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            by_st = root / "by_state" / "ut"
            by_st.mkdir(parents=True)
            out_dir = root / "out"

            mtb_feat = normalize_blm_mtb_feature(
                {
                    "type": "Feature",
                    "geometry": {"type": "LineString", "coordinates": [[-109.55, 38.60], [-109.50, 38.63]]},
                    "properties": {"ROUTE_PRMRY_NM": "Slickrock Practice Loop", "PLAN_ASSET_CLASS": "Transportation System - Trail", "PLAN_MODE_TRNSPRT": "Non-Motorized"},
                },
                state_code="ut",
            )
            ohv_feat = normalize_blm_ohv_feature(
                {
                    "type": "Feature",
                    "geometry": {"type": "LineString", "coordinates": [[-109.54, 38.57], [-109.49, 38.59]]},
                    "properties": {"ROUTE_PRMRY_NM": "Hells Revenge", "PLAN_ASSET_CLASS": "Transportation System - Primitive Road", "PLAN_OHV_ROUTE_DSGNTN": "OPEN", "PLAN_ALLOW_MODE_TRNSPRT": "ALL_MOTO_VEH", "OBSRVE_ROUTE_USE_CLASS": "4WD HIGH CLEARANCE / SPECIALIZED"},
                },
                default_route_type="road",
                is_limited=False,
                state_code="ut",
            )
            oa_feat = normalize_blm_open_area_feature(
                {
                    "type": "Feature",
                    "geometry": {"type": "Polygon", "coordinates": [[[-112.35, 39.70], [-112.28, 39.70], [-112.28, 39.75], [-112.35, 39.75], [-112.35, 39.70]]]},
                    "properties": {"FET_NAME": "Little Sahara Recreation Site", "FET_SUBTYPE": "OHV Designated Area", "GIS_ACRES": 60000.0},
                },
                state_code="ut",
            )
            dests = deduplicate_destinations(load_curated_ohv_destinations()["ut"])

            for lname, items in (
                ("mtb_trails", [mtb_feat]),
                ("ohv_trails", [ohv_feat]),
                ("ohv_open_areas", [oa_feat]),
                ("riding_destinations", dests),
            ):
                with (by_st / f"{lname}.geojsonl").open("w", encoding="utf-8") as fh:
                    for it in items:
                        assert it is not None
                        fh.write(json.dumps(it) + "\n")

            info = compile_single_state_gov("ut", root / "by_state", out_dir, fallback_bbox=[-114.0, 37.0, -109.0, 42.0])
            pm_path = Path(info["pmtiles_path"])
            db_path = Path(info["search_db_path"])
            self.assertTrue(pm_path.is_file())
            self.assertTrue(db_path.is_file())

            # Validate PMTiles v3 archive
            vr = validate_pmtiles(
                pm_path,
                expected_tile_type="mvt",
                expected_min_zoom=7,
                expected_max_zoom=14,
                require_clustered=True,
                required_vector_layers=("mtb_trails", "ohv_trails", "ohv_open_areas", "riding_destinations"),
            )
            self.assertTrue(vr.ok, f"PMTiles validation failed: {vr.errors}")

            # Validate SQLite FTS5 exact DDL, integrity_check, and live MATCH queries
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                ic = conn.execute("PRAGMA integrity_check;").fetchone()
                self.assertEqual(ic[0], "ok")
                jm = conn.execute("PRAGMA journal_mode;").fetchone()
                self.assertEqual(str(jm[0]).lower(), "delete")
                cols = [r[1] for r in conn.execute("PRAGMA table_info(places);").fetchall()]
                self.assertEqual(cols, ["id", "title", "subtitle", "kind", "lat", "lon"])

                # FTS5 MATCH queries across all indexed entity types
                for q, expected_kind in (
                    ('"Slickrock"*', "MTB_TRAIL"),
                    ('"Hells"*', "OHV_TRAIL"),
                    ('"Sahara"*', "OHV_OPEN_AREA"),
                    ('"Paiute"*', "OHV_STAGING"),
                ):
                    hits = conn.execute(
                        "SELECT p.title, p.kind FROM places_fts f JOIN places p ON p.id = f.rowid WHERE places_fts MATCH ?",
                        (q,),
                    ).fetchall()
                    self.assertTrue(any(k == expected_kind for _, k in hits), f"Query {q} missing kind {expected_kind}; got {hits}")
            finally:
                conn.close()

    def test_helper_parsers(self) -> None:
        from pipeline.trails_rec.common_trails import sanitize_trail_text, write_trails_search_db

        self.assertEqual(parse_usfs_grade_pct("TG04 - 8-12%"), 12.0)
        self.assertEqual(parse_usfs_grade_pct("TG05 - +12-20%"), 20.0)
        self.assertEqual(parse_usfs_grade_pct("TG06 - >20%"), 25.0)
        self.assertIsNone(parse_usfs_grade_pct(""))
        self.assertNotIn("<b>", strip_clean_text("<b>Hello</b> https://www.mtbproject.com/trail/1"))
        self.assertNotIn("mtbproject", strip_clean_text("See https://www.mtbproject.com/trail/1 for info"))

        # DATA-10 regression: strip embedded ESRI <Null> / <None> tokens & reject sentinel-only titles
        self.assertEqual(sanitize_trail_text("<Null> <Null> <Null>"), "")
        self.assertEqual(sanitize_trail_text("Lower San Rafael <Null>"), "Lower San Rafael")
        self.assertEqual(sanitize_trail_text("NONE"), "")
        self.assertEqual(sanitize_trail_text("NULL"), "")
        self.assertEqual(sanitize_trail_text("   "), "")

        blm_null = normalize_blm_ohv_feature(
            {
                "type": "Feature",
                "geometry": {"type": "LineString", "coordinates": [[-110.5, 38.8], [-110.45, 38.82]]},
                "properties": {
                    "ROUTE_PRMRY_NM": "Lower San Rafael <Null>",
                    "ROUTE_PLAN_ID": "<Null>",
                    "PLAN_ASSET_CLASS": "Transportation System - Primitive Road",
                    "PLAN_OHV_ROUTE_DSGNTN": "OPEN",
                    "PLAN_ALLOW_MODE_TRNSPRT": "ALL_MOTO_VEH",
                },
            },
            default_route_type="road",
            is_limited=False,
            state_code="ut",
        )
        self.assertIsNotNone(blm_null)
        assert blm_null is not None
        self.assertEqual(blm_null["properties"]["name"], "Lower San Rafael")
        self.assertEqual(blm_null["properties"]["routeId"], "")

        # DATA-10 + DATA-11 regression in write_trails_search_db: strip <Null> & spatially clip OOB coords
        with tempfile.TemporaryDirectory() as td:
            dbp = Path(td) / "test_gov_search.db"
            ut_box = Polygon([(-114.1, 36.9), (-109.0, 36.9), (-109.0, 42.1), (-114.1, 42.1), (-114.1, 36.9)])
            summary = write_trails_search_db(
                dbp,
                [
                    ("<Null> <Null> <Null>", "BLM", "OHV_TRAIL", 38.8, -110.5),
                    ("None", "BLM", "OHV_TRAIL", 38.8, -110.5),
                    ("Lower San Rafael <Null>", "BLM • UT", "OHV_TRAIL", 38.8, -110.5),
                    ("Pacific Ocean Bug Campground", "USFS • CA", "CAMPGROUND", 31.14, -120.75),
                ],
                state_geom=ut_box,
            )
            self.assertEqual(summary["totalRows"], 1)
            conn = sqlite3.connect(f"file:{dbp}?mode=ro", uri=True)
            try:
                rows = conn.execute("SELECT title FROM places").fetchall()
                self.assertEqual(rows, [("Lower San Rafael",)])
            finally:
                conn.close()

    def test_wave3_mtb_ohv_poi_safety_and_subtitles(self) -> None:
        from pipeline.trails_rec.gov_builder import (
            build_search_rows_for_gov_layers,
            normalize_usfs_rec_site,
        )

        line_geom = {"type": "LineString", "coordinates": [[-83.90, 34.70], [-83.88, 34.72]]}

        # W3L3-01 / W3L2-02: USFS BICYCLE_ACCPT_DISC-only trails MUST be rejected from mtb_trails
        disc_only = {
            "type": "Feature",
            "geometry": line_geom,
            "properties": {
                "TRAIL_NAME": "GENERIC FOOTPATH",
                "TRAIL_TYPE": "TERRA",
                "BICYCLE_ACCPT_DISC": "01/01-12/31",
                "SEGMENT_LENGTH": 1.2,
            },
        }
        self.assertIsNone(normalize_usfs_mtb_feature(disc_only, state_code="ga"))

        # Hard-excluded non-MTB trails even when BICYCLE_ACCPT is set
        for bad_nm in (
            "Appalachian National Scenic Trail",
            "Pacific Crest Trail",
            "Superior Hiking Trail",
            "Northwoods Snowmobile Trail",
            "Pine Creek Hunter Walking Trail",
            "Big Fork HWT",
            "Cades Cove Horse Trail",
            "Cedar Bog Boardwalk",
            "Kawishiwi Lake Portage",
            "Kentuck ATV Loop 1",
        ):
            bad_feat = {
                "type": "Feature",
                "geometry": line_geom,
                "properties": {
                    "TRAIL_NAME": bad_nm,
                    "TRAIL_TYPE": "TERRA",
                    "BICYCLE_ACCPT": "01/01-12/31",
                    "SEGMENT_LENGTH": 2.0,
                },
            }
            self.assertIsNone(normalize_usfs_mtb_feature(bad_feat, state_code="ga"), f"Should reject MTB: {bad_nm}")

        # Genuine bike-managed trails (including geographic "Dead Horse" name) MUST pass
        for ok_nm in ("Pinhoti Trail", "Dead Horse Rim Trail"):
            ok_feat = {
                "type": "Feature",
                "geometry": line_geom,
                "properties": {
                    "TRAIL_NAME": ok_nm,
                    "TRAIL_TYPE": "TERRA",
                    "BICYCLE_MANAGED": "01/01-12/31",
                    "SEGMENT_LENGTH": 3.5,
                },
            }
            res = normalize_usfs_mtb_feature(ok_feat, state_code="ga")
            self.assertIsNotNone(res, f"Should accept MTB: {ok_nm}")

        # W3L2-07: OHV_TRAIL search subtitle MUST include forestName so forest searches match
        ohv_ozark = normalize_usfs_ohv_feature(
            {
                "type": "Feature",
                "geometry": {"type": "LineString", "coordinates": [[-93.2, 35.7], [-93.15, 35.72]]},
                "properties": {
                    "ID": "1204",
                    "NAME": "MILL CREEK ROAD",
                    "SYMBOL": "1",
                    "MVUM_SYMBOL_NAME": "Roads open to all vehicles, Yearlong",
                    "FORESTNAME": "Ozark-St. Francis National Forests",
                },
            },
            route_type="road",
            state_code="ar",
        )
        assert ohv_ozark is not None
        rows = build_search_rows_for_gov_layers("ar", {"mtb_trails": [], "ohv_trails": [ohv_ozark], "ohv_open_areas": [], "riding_destinations": []})
        self.assertEqual(len(rows), 1)
        self.assertIn("Ozark-St. Francis National Forests", rows[0][1])
        self.assertEqual(rows[0][2], "OHV_TRAIL")

        # W3L2-03 / W3L3-09: Ranger Districts, Visitor Centers, BWCA Entry Points blocked from OHV_STAGING;
        # Horse trailheads blocked from MTB_TRAILHEAD
        for bad_site in ("Chattooga River Ranger District Office", "Lake Superior Visitor Center", "Farm Lake Entry Point BWCA"):
            r_site = normalize_usfs_rec_site(
                {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-91.6, 47.9]}, "properties": {"RECAREA_NAME": bad_site, "MARKERACTIVITY": "OHV Riding"}},
                state_code="mn",
            )
            if r_site is not None:
                self.assertNotEqual(r_site["properties"]["category"], "ohv_staging")

        horse_th = normalize_usfs_rec_site(
            {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-83.8, 35.6]}, "properties": {"RECAREA_NAME": "Cades Cove Horse Trail Trailhead", "MARKERACTIVITY": "Bicycling"}},
            state_code="tn",
        )
        if horse_th is not None:
            self.assertNotEqual(horse_th["properties"]["category"], "mtb_trailhead")

        # W3L3-07: Curated Kentuck ORV (AL) and Beasley Knob (GA) exact verified coordinates
        curated = load_curated_ohv_destinations(DEFAULT_OHV_DIRECTORY_PATH)
        al_kentuck = [f for f in curated["al"] if "kentuck" in f["properties"]["name"].lower()]
        ga_beasley = [f for f in curated["ga"] if "beasley" in f["properties"]["name"].lower()]
        self.assertEqual(len(al_kentuck), 1)
        self.assertEqual(len(ga_beasley), 1)
        self.assertAlmostEqual(al_kentuck[0]["geometry"]["coordinates"][1], 33.53166, places=3)
        self.assertAlmostEqual(ga_beasley[0]["geometry"]["coordinates"][1], 34.89662, places=3)

        # Dedupe same-name ohv_park + ohv_staging within 250m and prefer public_fee over public_free
        d1 = {
            "type": "Feature", "geometry": {"type": "Point", "coordinates": [-85.8530, 33.5317]},
            "properties": {"name": "Kentuck ORV Trailhead", "category": "ohv_staging", "accessType": "public_fee", "feeNote": "$5/day", "score": 80, "tier": 1},
        }
        d2 = {
            "type": "Feature", "geometry": {"type": "Point", "coordinates": [-85.8532, 33.5318]},
            "properties": {"name": "Kentuck ORV Trailhead", "category": "trailhead", "accessType": "public_free", "feeNote": "Public Free", "score": 85, "tier": 1},
        }
        deduped = deduplicate_destinations([d1, d2])
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0]["properties"]["accessType"], "public_fee")

    def test_wave4_mtb_ohv_poi_hardening_and_curated_coords(self) -> None:
        from pipeline.trails_rec.common_trails import sanitize_trail_text

        line_geom = {"type": "LineString", "coordinates": [[-81.70, 34.48], [-81.68, 34.50]]}

        # W4L3-02 / W4L1-06 / W4L2-04: Hard-exclude ME AT/WMNF/ITS, SC Foothills/Chattooga/Willis Knob,
        # MO Chadwick motorized, KY Turkey Bay motorized, LA Foot/Nature/Horse trails from mtb_trails
        for bad_nm, st, moto in (
            ("MAHOOSUC", "me", False),
            ("ALBANY MOUNTAIN", "me", False),
            ("International Appalachian Trail", "me", False),
            ("Snowmobile ITS 82", "me", False),
            ("FOOTHILLS", "sc", False),
            ("CHATTOOGA RIVER TRAIL", "sc", False),
            ("WILLIS KNOB HORSE TRAIL", "sc", False),
            ("CHADWICK 106", "mo", True),
            ("SALINE BAYOU FOOT TRAIL", "la", False),
            ("STUART LAKE NATURE TRAIL", "la", False),
            ("GUM SPRINGS HORSE TRAIL", "la", False),
            ("Narragansett Trail", "ri", False),
        ):
            feat = {
                "type": "Feature",
                "geometry": line_geom,
                "properties": {
                    "TRAIL_NAME": bad_nm,
                    "TRAIL_TYPE": "TERRA",
                    "BICYCLE_MANAGED": "01/01-12/31",
                    "TERRA_MOTORIZED": "Y" if moto else "N",
                    "SEGMENT_LENGTH": 2.5,
                },
            }
            self.assertIsNone(normalize_usfs_mtb_feature(feat, state_code=st), f"Should exclude Gov MTB: {bad_nm}")

        # W4L2-04: KY Turkey Bay OHV bbox hard-excluded from mtb_trails even if TERRA_MOTORIZED='N',
        # but MUST remain INCLUDED in ohv_trails (Pass 3 P1-1 regression guard)!
        tb_feat = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-88.07, 36.75], [-88.05, 36.77]]},
            "properties": {"TRAIL_NAME": "3204", "TRAIL_TYPE": "TERRA", "BICYCLE_MANAGED": "01/01-12/31", "SEGMENT_LENGTH": 1.2},
        }
        self.assertIsNone(normalize_usfs_mtb_feature(tb_feat, state_code="ky"))
        tb_ohv_feat = {
            "type": "Feature",
            "geometry": {"type": "LineString", "coordinates": [[-88.07, 36.75], [-88.06, 36.76]]},
            "properties": {"NAME": "Turkey Bay Trail 1", "ID": "TB-01", "ATV": "open", "SEASONAL": "yearlong", "ADMINORG": "0860"},
        }
        tb_ohv_res = normalize_usfs_ohv_feature(tb_ohv_feat, route_type="trail", state_code="ky")
        self.assertIsNotNone(tb_ohv_res)
        assert tb_ohv_res is not None
        self.assertEqual(tb_ohv_res["properties"]["vehicleClass"], "atv_50")

        # W4L1-10 / W4L2-10 / W4L3-09: Unbalanced parens fixed; Saylorville/boat landings/Ranger Districts/MS Rattle Snake Bay blocked from OHV_STAGING
        self.assertEqual(sanitize_trail_text("Sutton Bluff Atv 11 Th (Ohv Staging Area"), "Sutton Bluff Atv 11 Th (Ohv Staging Area)")
        for bad_ohv_site in ("Lake View Recreation Area", "CHERRY GLEN CAMPGROUND", "WATER VALLEY LANDING", "Enoree Ranger District", "Francis Marion National Forest"):
            r_site = normalize_usfs_rec_site(
                {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-93.7, 41.7]}, "properties": {"RECAREA_NAME": bad_ohv_site, "MARKERACTIVITY": "OHV Riding"}},
                state_code="ia",
            )
            if r_site is not None:
                self.assertNotEqual(r_site["properties"]["category"], "ohv_staging")
        self.assertIsNone(
            normalize_usfs_rec_site(
                {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-88.92417, 31.16530]}, "properties": {"RECAREA_NAME": "Rattle Snake Bay", "SITE_TYPE": "OHV STAGING"}},
                state_code="ms",
            )
        )

        # W4L3-09 / W4L3-12: Exact curated coordinates for SC Enoree, SC FATS, CT Rockland Preserve
        curated = load_curated_ohv_destinations(DEFAULT_OHV_DIRECTORY_PATH)
        sc_enoree = [f for f in curated["sc"] if "enoree" in f["properties"]["name"].lower()]
        sc_fats = [f for f in curated["sc"] if "fats" in f["properties"]["name"].lower()]
        ct_rock = [f for f in curated["ct"] if "rockland" in f["properties"]["name"].lower()]
        self.assertAlmostEqual(sc_enoree[0]["geometry"]["coordinates"][1], 34.48259, places=3)
        self.assertAlmostEqual(sc_fats[0]["geometry"]["coordinates"][1], 33.60795, places=3)
        self.assertAlmostEqual(ct_rock[0]["geometry"]["coordinates"][1], 41.4250, places=3)

    def test_p1_p2_morrison_wy_allowed_vehicles_offices_tbd_federal_and_exact_borders(self) -> None:
        import zipfile
        from pipeline.trails_rec.gov_builder import (
            normalize_blm_rec_site,
            normalize_gov_agency_operator,
            parse_ridb_zip_to_destinations,
        )

        # 1. Morrison Jeep Trail reassigned cleanly from MT to WY at Clarks Fork lower trailhead (44.8462, -109.3145)
        curated = load_curated_ohv_destinations(DEFAULT_OHV_DIRECTORY_PATH)
        self.assertFalse(any("morrison" in f["properties"]["name"].lower() for f in curated["mt"]))
        wy_morrison = [f for f in curated["wy"] if "morrison" in f["properties"]["name"].lower()]
        self.assertEqual(len(wy_morrison), 1)
        self.assertAlmostEqual(wy_morrison[0]["geometry"]["coordinates"][1], 44.8462, places=4)
        self.assertAlmostEqual(wy_morrison[0]["geometry"]["coordinates"][0], -109.3145, places=4)

        # 2. Structured allowedVehicles populated on curated OHV parks (not duplicated into description!)
        ut_sh = [f for f in curated["ut"] if "sand hollow" in f["properties"]["name"].lower()]
        self.assertEqual(len(ut_sh), 1)
        self.assertEqual(ut_sh[0]["properties"].get("allowedVehicles"), 'Full-Size 4x4, SxS/UTV, 50" ATV, Moto')
        self.assertNotIn("Allowed:", ut_sh[0]["properties"].get("description", ""))
        self.assertEqual(wy_morrison[0]["properties"].get("allowedVehicles"), "4x4, Full-Size 4x4")

        # 3. Admin offices (Ranger District, Ranger Station, Visitor Center, Headquarters) excluded across USFS & BLM
        for bad_nm in (
            "Sulphur Ranger District, near Winter Park & Granby",
            "Parks Ranger District",
            "Yampa Ranger District",
            "Fairview Ranger Station",
            "Buckhorn Ranger Station",
            "Pompeys Pillar National Monument and Visitor Center",
            "Arctic Interagency Visitor Center",
            "Park Headquarters",
        ):
            self.assertIsNone(
                normalize_usfs_rec_site(
                    {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-106.0, 40.0]}, "properties": {"RECAREA_NAME": bad_nm, "SITE_TYPE": "TRAILHEAD", "MARKERACTIVITY": "OHV Riding"}},
                    state_code="co",
                ),
                f"USFS should exclude office: {bad_nm}",
            )
            self.assertIsNone(
                normalize_blm_rec_site(
                    {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-106.0, 40.0]}, "properties": {"RecAreaName": bad_nm}},
                    layer_kind="trailhead",
                    state_code="co",
                ),
                f"BLM should exclude office: {bad_nm}",
            )

        # 4. Literal "TBD" trails excluded across USFS & BLM
        line_geom = {"type": "LineString", "coordinates": [[-105.56, 40.08], [-105.54, 40.09]]}
        for bad_t in ("TBD", "tbd", "TBD 1"):
            self.assertIsNone(
                normalize_usfs_mtb_feature(
                    {"type": "Feature", "geometry": line_geom, "properties": {"TRAIL_NAME": bad_t, "TRAIL_TYPE": "TERRA", "BICYCLE_MANAGED": "01/01-12/31", "SEGMENT_LENGTH": 1.1}},
                    state_code="co",
                )
            )
            self.assertIsNone(
                normalize_blm_ohv_feature(
                    {"type": "Feature", "geometry": line_geom, "properties": {"ROUTE_PRMRY_NM": bad_t, "PLAN_ASSET_CLASS": "Transportation System - Road", "PLAN_OHV_ROUTE_DSGNTN": "OPEN", "PLAN_ALLOW_MODE_TRNSPRT": "ALL_MOTO_VEH"}},
                    default_route_type="road",
                    is_limited=False,
                    state_code="co",
                )
            )

        # 5. Raw "FEDERAL" agency/operator strings mapped cleanly (never emitted raw)
        self.assertEqual(normalize_gov_agency_operator("FEDERAL", "FEDERAL", name="Arapaho National Forest Camp"), ("USFS", "USDA Forest Service"))
        self.assertEqual(normalize_gov_agency_operator("FEDERAL", "FEDERAL", name="BLM Moab Trailhead"), ("BLM", "Bureau of Land Management"))
        self.assertEqual(normalize_gov_agency_operator("FEDERAL", "FEDERAL", name="Generic Backcountry Site"), ("Federal Public Land", "Federal Public Land"))

        # 6. Exact state polygon containment in RIDB parser + office exclusion + raw FEDERAL cleanup
        with tempfile.TemporaryDirectory() as td:
            zpath = Path(td) / "ridb.zip"
            co_poly = Polygon([(-109.05, 37.0), (-102.05, 37.0), (-102.05, 41.0), (-109.05, 41.0), (-109.05, 37.0)])
            wy_poly = Polygon([(-111.05, 41.0), (-104.05, 41.0), (-104.05, 45.0), (-111.05, 45.0), (-111.05, 41.0)])
            fl_poly = Polygon([(-87.6, 24.5), (-80.0, 24.5), (-80.0, 30.7), (-87.6, 30.7), (-87.6, 24.5)])
            ga_poly = Polygon([(-85.6, 30.7), (-80.8, 30.7), (-80.8, 35.0), (-85.6, 35.0), (-85.6, 30.7)])
            state_polys = {
                "co": {"geom": co_poly, "buffered": co_poly.buffer(0.02)},
                "wy": {"geom": wy_poly, "buffered": wy_poly.buffer(0.02)},
                "fl": {"geom": fl_poly, "buffered": fl_poly.buffer(0.02)},
                "ga": {"geom": ga_poly, "buffered": ga_poly.buffer(0.02)},
            }
            with zipfile.ZipFile(zpath, "w") as zf:
                zf.writestr("Organizations_API_v1.csv", "OrgID,OrgAbbrevName,OrgName\n1,FEDERAL,FEDERAL\n")
                zf.writestr("FacilityAddresses_API_v1.csv", "FacilityID,AddressStateCode\n10,FL\n11,CO\n12,CO\n13,CO\n")
                zf.writestr(
                    "Facilities_API_v1.csv",
                    "FacilityID,ParentOrgID,FacilityName,FacilityTypeDescription,FacilityLatitude,FacilityLongitude,Enabled,Reservable,FacilityDescription,FacilityUseFeeDescription,Keywords,FacilityEmail\n"
                    "10,1,Hales Landing Park,Campground,30.84761,-84.66019,true,true,Lake Seminole camp,,camping,\n"
                    "11,1,Purgatory Gulch Trailhead,Trailhead,41.13336,-106.77625,true,false,Trailhead,,hiking,\n"
                    "12,1,Sulphur Ranger District,Facility,40.08,-105.94,true,false,OHV office,,ohv,\n"
                    "13,1,Stillwater Campground,Campground,40.20,-105.87,true,true,Arapaho camp,,camping,\n",
                )
            ridb = parse_ridb_zip_to_destinations(zpath, state_polys)
            # Hales Landing (30.84761 in GA) MUST route to GA, NOT FL!
            self.assertEqual([f["properties"]["name"] for f in ridb["fl"]], [])
            self.assertEqual([f["properties"]["name"] for f in ridb["ga"]], ["Hales Landing Park"])
            # Purgatory Gulch (41.13336 in WY) MUST route to WY, NOT CO! Sulphur Ranger District dropped!
            self.assertEqual([f["properties"]["name"] for f in ridb["wy"]], ["Purgatory Gulch Trailhead"])
            self.assertEqual([f["properties"]["name"] for f in ridb["co"]], ["Stillwater Campground"])
            # Raw FEDERAL agency/operator MUST NOT appear!
            self.assertNotEqual(ridb["co"][0]["properties"]["agency"].upper(), "FEDERAL")
            self.assertNotEqual(ridb["co"][0]["properties"]["operator"].upper(), "FEDERAL")
            self.assertEqual(ridb["co"][0]["properties"]["agency"], "Federal Public Land")


if __name__ == "__main__":
    unittest.main()
