"""Unit and end-to-end PBF integration tests for Pure-ODbL OSM Trails ETL (`osm_builder.py`)."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import osmium
from shapely.geometry import LineString, Polygon, mapping, shape

from pipeline.trails_rec.common_trails import (
    CANONICAL_MTB_DIFFICULTIES,
    CANONICAL_VEHICLE_CLASSES,
    r2_target_for_state,
)
from pipeline.trails_rec.osm_builder import (
    apply_spatial_masks,
    build_osm_search_rows,
    build_state_osm_pack,
    classify_mtb_way,
    classify_ohv_way,
    classify_poi_tags,
    enrich_and_dedupe_pois,
    extract_osm_from_pbf,
    is_osm_nps_tags,
    is_osm_wilderness_tags,
    parse_mtb_difficulty,
)
from tests.code.validators import validate_pmtiles


class TestMtbClassificationAndHardExclusions(unittest.TestCase):
    def test_hard_exclusions_dropped(self) -> None:
        banned_cases = [
            # Golf cart paths / courses (even if bicycle=yes or mtb:scale:imba set!)
            {"highway": "path", "golf": "cartpath", "bicycle": "yes", "surface": "dirt"},
            {"highway": "path", "leisure": "golf_course", "mtb:scale:imba": "1", "surface": "dirt"},
            {"highway": "path", "golf_cart": "yes", "bicycle": "designated", "surface": "gravel"},
            # Paved surfaces
            {"highway": "path", "bicycle": "designated", "surface": "asphalt"},
            {"highway": "path", "bicycle": "yes", "surface": "concrete"},
            {"highway": "path", "mtb:scale:imba": "0", "surface": "paved"},
            {"highway": "path", "mtb:scale": "1", "surface": "paving_stones"},
            {"highway": "track", "mtb": "designated", "surface": "cobblestone"},
            # Informal / social rogue paths
            {"highway": "path", "bicycle": "yes", "informal": "yes", "surface": "dirt"},
            {"highway": "path", "mtb:scale:imba": "2", "informal": "yes", "surface": "dirt"},
            {"highway": "path", "bicycle": "designated", "trail_visibility": "bad", "surface": "dirt"},
            # Bike banned / dismount / private
            {"highway": "path", "bicycle": "no", "surface": "dirt"},
            {"highway": "path", "bicycle": "dismount", "surface": "dirt"},
            {"highway": "path", "bicycle": "private", "surface": "dirt"},
            {"highway": "path", "mtb": "no", "mtb:scale:imba": "1", "surface": "dirt"},
            # Restricted / private access
            {"highway": "path", "bicycle": "yes", "access": "private", "surface": "dirt"},
            {"highway": "path", "mtb:scale:imba": "1", "access": "no", "surface": "dirt"},
            {"highway": "path", "bicycle": "designated", "access": "customers", "surface": "dirt"},
            {"highway": "path", "bicycle": "designated", "access": "permissive_private", "surface": "dirt"},
            # Urban footways / sidewalks / cycleways without mtb:scale* or route=mtb
            {"highway": "footway", "bicycle": "yes", "surface": "dirt"},
            {"highway": "sidewalk", "bicycle": "designated", "surface": "gravel"},
            {"highway": "cycleway", "bicycle": "designated", "surface": "gravel"},
            # Untagged path (no bicycle=yes/designated, no mtb, no scale, no rel)
            {"highway": "path", "surface": "dirt", "name": "Deer Track"},
            # Unreviewed TIGER track without explicit MTB scale
            {"highway": "track", "bicycle": "yes", "tiger:reviewed": "no", "surface": "dirt"},
        ]
        for tags in banned_cases:
            with self.subTest(tags=tags):
                self.assertIsNone(classify_mtb_way(tags, state_code="co"))

    def test_cycleway_with_explicit_mtb_scale_and_unpaved_kept(self) -> None:
        ok = classify_mtb_way(
            {"highway": "cycleway", "mtb:scale:imba": "2", "surface": "dirt", "name": "Dirt Flow"},
            state_code="co",
        )
        self.assertIsNotNone(ok)
        assert ok is not None
        self.assertEqual(ok["difficulty"], "blue")
        self.assertEqual(ok["difficultySource"], "osm_imba")
        self.assertEqual(ok["sourceLicense"], "ODbL 1.0")
        self.assertEqual(ok["source"], "osm")
        self.assertEqual(ok["agency"], "OpenStreetMap")

        # Same cycleway with paved surface MUST be dropped!
        self.assertIsNone(
            classify_mtb_way(
                {"highway": "cycleway", "mtb:scale:imba": "1", "surface": "asphalt"},
                state_code="co",
            )
        )

    def test_imba_and_sts_difficulty_mapping_and_zero_fabrication(self) -> None:
        # Official OSM Wiki IMBA mapping (W3L3-08 fix: no +1 tier inflation!)
        self.assertEqual(parse_mtb_difficulty({"mtb:scale:imba": "0"}), ("green", "osm_imba"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale:imba": "1"}), ("green", "osm_imba"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale:imba": "2"}), ("blue", "osm_imba"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale:imba": "3"}), ("black", "osm_imba"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale:imba": "4"}), ("double_black", "osm_imba"))

        # Exact STS fallback mapping aligned with OSM Wiki
        self.assertEqual(parse_mtb_difficulty({"mtb:scale": "0"}), ("green", "osm_scale"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale": "1+"}), ("green", "osm_scale"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale": "2-"}), ("blue", "osm_scale"))
        self.assertEqual(parse_mtb_difficulty({"mtb:scale": "3"}), ("black", "osm_scale"))
        for v in ("4", "5", "6"):
            self.assertEqual(parse_mtb_difficulty({"mtb:scale": v}), ("double_black", "osm_scale"))

        # Priority: IMBA overrides STS
        self.assertEqual(
            parse_mtb_difficulty({"mtb:scale:imba": "2", "mtb:scale": "4"}),
            ("blue", "osm_imba"),
        )

        # ZERO fabrication: steep/scary named unrated trail stays strictly "unrated"!
        unrated = classify_mtb_way(
            {
                "highway": "path",
                "bicycle": "designated",
                "surface": "rock",
                "incline": "-22%",
                "sac_scale": "demanding_mountain_hiking",
                "name": "Double Black Extreme Chute",
            },
            state_code="mt",
        )
        self.assertIsNotNone(unrated)
        assert unrated is not None
        self.assertEqual(unrated["difficulty"], "unrated")
        self.assertEqual(unrated["difficultySource"], "unrated")
        self.assertIn(unrated["difficulty"], CANONICAL_MTB_DIFFICULTIES)

    def test_direction_and_ebike_and_route_mtb_relation(self) -> None:
        dh = classify_mtb_way(
            {
                "highway": "path",
                "mtb:scale:imba": "2",
                "oneway:bicycle": "-1",
                "incline": "down",
                "e-bike": "class1",
                "surface": "dirt",
                "name": "Jump Line",
            },
            rel_info={"trailSystem": "Bentonville Slaughter Pen", "imba": "", "scale": ""},
            state_code="ar",
        )
        assert dh is not None
        self.assertEqual(dh["direction"], "downhill_only")
        self.assertTrue(dh["_reverse"])
        self.assertTrue(dh["ebikeAllowed"])
        self.assertEqual(dh["trailSystem"], "Bentonville Slaughter Pen")
        self.assertEqual(dh["stateCode"], "ar")


class TestOhvTrespassGateAndVehicleClasses(unittest.TestCase):
    def test_zero_unfiltered_tracks_and_trespass_hard_exclusions(self) -> None:
        banned_cases = [
            # Unfiltered highway=track (NO explicit OHV intent) — MUST DROP!
            {"highway": "track", "surface": "dirt", "tracktype": "grade4", "name": "Ranch Road"},
            {"highway": "track", "surface": "gravel", "motor_vehicle": "yes"},
            # Unreviewed 2007 TIGER line — MUST DROP even with 4wd_only / atv!
            {"highway": "track", "4wd_only": "yes", "tiger:reviewed": "no", "surface": "dirt"},
            {"highway": "track", "atv": "designated", "tiger:reviewed": "no", "surface": "dirt"},
            # Private / restricted / forestry / agricultural / permissive / customers access
            {"highway": "track", "atv": "yes", "access": "private", "surface": "dirt"},
            {"highway": "track", "4wd_only": "yes", "access": "no", "surface": "dirt"},
            {"highway": "track", "atv": "designated", "access": "forestry", "surface": "dirt"},
            {"highway": "track", "4wd_only": "yes", "access": "agricultural", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "access": "permissive", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "access": "customers", "surface": "dirt"},
            {"highway": "track", "4wd_only": "yes", "motor_vehicle": "private", "surface": "dirt"},
            # Paved surface or highway road
            {"highway": "track", "atv": "yes", "surface": "asphalt"},
            {"highway": "residential", "4wd_only": "yes", "surface": "dirt"},
            # Copyrighted/leased WV Hatfield-McCoy lines excluded (ASCII, Unicode en-dash/em-dash, HMRRA & WV HMT systems)
            {"highway": "track", "atv": "designated", "name": "Hatfield-McCoy Trail 12", "surface": "dirt"},
            {"highway": "track", "atv": "designated", "name": "BUF-#14-Easy", "operator": "Hatfield\u2013McCoy Regional Recreation Authority", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Trail 7", "operator": "Hatfield\u2014McCoy Trails", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Connector", "operator": "HMRRA", "surface": "dirt"},
            {"highway": "track", "atv": "designated", "name": "Rockhouse Trail", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Buffalo Mountain Trail 19", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Pinnacle Creek Spur", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Bearwallow Loop", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Devil Anse Trail", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Ivy Branch Trail 3", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Pocahontas Trail System Loop", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "Indian Ridge Trail System (Med)", "surface": "dirt"},
            {"highway": "track", "atv": "yes", "name": "BW-#15-Easy", "surface": "dirt"},
            {"highway": "track", "ohv": "yes", "name": "BH-EASY", "surface": "dirt"},
        ]
        for tags in banned_cases:
            with self.subTest(tags=tags):
                self.assertIsNone(classify_ohv_way(tags, state_code="wv"))

    def test_hatfield_mccoy_unicode_dash_and_wv_scope(self) -> None:
        """R4-02 regression: Unicode en-dash Hatfield–McCoy dropped on BOTH MTB & OHV; non-WV Rockhouse allowed."""
        # BUF-#14-Easy tagged bicycle=yes with Unicode en-dash operator MUST drop from mtb_trails too!
        self.assertIsNone(
            classify_mtb_way(
                {
                    "highway": "path",
                    "bicycle": "yes",
                    "name": "BUF-#14-Easy",
                    "operator": "Hatfield\u2013McCoy Regional Recreation Authority",
                    "surface": "dirt",
                },
                state_code="wv",
            )
        )
        # Non-HMT WV OHV road stays included
        wv_ok = classify_ohv_way(
            {"highway": "track", "4wd_only": "yes", "name": "McKendree Road", "surface": "dirt"},
            state_code="wv",
        )
        self.assertIsNotNone(wv_ok)
        # Non-WV "Rockhouse Trail" (e.g., Utah) is NOT falsely blocked by WV HMT system rule
        ut_ok = classify_ohv_way(
            {"highway": "track", "atv": "designated", "name": "Rockhouse Trail", "surface": "dirt"},
            state_code="ut",
        )
        self.assertIsNotNone(ut_ok)

    def test_five_canonical_vehicle_classes(self) -> None:
        # 1. highway_4x4
        r1 = classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "rock", "name": "Black Bear"}, state_code="co")
        assert r1 is not None
        self.assertEqual(r1["vehicleClass"], "highway_4x4")
        self.assertEqual(r1["routeType"], "road")

        # 2. all_vehicles
        r2 = classify_ohv_way(
            {"highway": "track", "motor_vehicle": "designated", "surface": "dirt", "name": "Forest Spur"},
            state_code="mt",
        )
        assert r2 is not None
        self.assertEqual(r2["vehicleClass"], "all_vehicles")

        # 3. utv_sxs
        r3 = classify_ohv_way(
            {"highway": "track", "atv": "designated", "maxwidth": '64"', "surface": "dirt", "name": "Side-by-Side Loop"},
            state_code="ut",
        )
        assert r3 is not None
        self.assertEqual(r3["vehicleClass"], "utv_sxs")

        # 4. atv_50
        r4 = classify_ohv_way(
            {"highway": "path", "atv": "designated", "maxwidth": '50"', "surface": "dirt", "name": "Pipestone 50"},
            state_code="mt",
        )
        assert r4 is not None
        self.assertEqual(r4["vehicleClass"], "atv_50")
        self.assertEqual(r4["routeType"], "trail")

        # 5. moto_singletrack
        r5 = classify_ohv_way(
            {"highway": "path", "motorcycle": "designated", "atv": "no", "surface": "dirt", "name": "Singletrack 42"},
            state_code="id",
        )
        assert r5 is not None
        self.assertEqual(r5["vehicleClass"], "moto_singletrack")
        self.assertEqual(r5["routeType"], "trail")

        for rec in (r1, r2, r3, r4, r5):
            self.assertIn(rec["vehicleClass"], CANONICAL_VEHICLE_CLASSES)
            self.assertEqual(rec["source"], "osm")
            self.assertEqual(rec["agency"], "OpenStreetMap")
            self.assertEqual(rec["sourceLicense"], "ODbL 1.0")


class TestPoiExclusionsAndSpatialMasks(unittest.TestCase):
    def test_hazard_mines_and_private_pois_hard_excluded(self) -> None:
        banned = [
            {"man_made": "adit", "name": "Old Silver Adit", "tourism": "viewpoint"},
            {"man_made": "mineshaft", "name": "Deep Shaft", "highway": "trailhead"},
            {"historic": "mine", "name": "Copper Mine", "tourism": "viewpoint"},
            {"tourism": "viewpoint", "name": "Collapsed Mill", "abandoned": "yes"},
            {"tourism": "viewpoint", "name": "Stone Ruins", "ruins": "yes"},
            {"tourism": "camp_site", "name": "Backyard Tent", "access": "private"},
            {"tourism": "camp_site", "name": "Members Only", "access": "customers"},
            {"natural": "hot_spring", "name": "Private Resort Pool", "access": "no"},
            {"tourism": "camp_pitch", "name": "Site 14"},
            {"amenity": "bench", "name": "Park Bench"},
        ]
        for tags in banned:
            with self.subTest(tags=tags):
                self.assertIsNone(classify_poi_tags(tags, state_code="mt"))

    def test_valid_natural_pois_and_categories(self) -> None:
        # Untagged OSM POIs MUST emit accessType="unknown" (never green "public_free" without explicit fee=no!)
        wf = classify_poi_tags({"waterway": "waterfall", "name": "Morrell Falls"}, state_code="mt")
        assert wf is not None
        self.assertEqual(wf["category"], "waterfall")
        self.assertEqual(wf["accessType"], "unknown")
        self.assertEqual(wf["sourceLicense"], "ODbL 1.0")

        wf_free = classify_poi_tags({"waterway": "waterfall", "name": "Morrell Falls", "fee": "no"}, state_code="mt")
        assert wf_free is not None
        self.assertEqual(wf_free["accessType"], "public_free")

        hs = classify_poi_tags({"natural": "hot_spring", "name": "Jerry Johnson Hot Springs"}, state_code="id")
        assert hs is not None
        self.assertEqual(hs["category"], "hot_spring")
        self.assertEqual(hs["accessType"], "unknown")
        self.assertTrue(len(hs["description"]) > 10)

        cg = classify_poi_tags(
            {"tourism": "camp_site", "name": "Pine Creek Campground", "fee": "yes", "caravans": "yes"},
            state_code="co",
        )
        assert cg is not None
        self.assertEqual(cg["category"], "campground")
        self.assertEqual(cg["accessType"], "public_fee")
        self.assertTrue(cg["trailerParking"])
        self.assertTrue(cg["camping"])

    def test_wilderness_and_nps_spatial_clipping(self) -> None:
        wild_poly = Polygon([(-114.0, 47.0), (-113.8, 47.0), (-113.8, 47.2), (-114.0, 47.2)])
        nps_poly = Polygon([(-113.5, 47.0), (-113.3, 47.0), (-113.3, 47.2), (-113.5, 47.2)])

        # Tag detectors
        self.assertTrue(is_osm_wilderness_tags({"boundary": "protected_area", "protect_class": "1b"}))
        self.assertTrue(is_osm_wilderness_tags({"leisure": "nature_reserve", "name": "Bob Marshall Wilderness"}))
        self.assertFalse(is_osm_wilderness_tags({"leisure": "nature_reserve", "name": "Knoxville Urban Wilderness"}))
        self.assertTrue(is_osm_nps_tags({"boundary": "national_park", "name": "Glacier National Park"}))
        self.assertFalse(is_osm_nps_tags({"boundary": "national_park", "name": "Brown County State Park"}))

        mtb_in = [
            # Completely inside Wilderness -> MUST DROP
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-113.95, 47.05), (-113.85, 47.15)])),
                "properties": classify_mtb_way({"highway": "path", "mtb:scale:imba": "1", "surface": "dirt"}, state_code="mt"),
            },
            # Crossing Wilderness border -> MUST CLIP strictly outside Wilderness
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-114.10, 47.10), (-113.90, 47.10)])),
                "properties": classify_mtb_way({"highway": "path", "bicycle": "yes", "surface": "dirt", "name": "Border Trail"}, state_code="mt"),
            },
            # Inside NPS with ONLY bicycle=yes (not designated, no mtb:scale*) -> MUST DROP
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-113.45, 47.05), (-113.35, 47.15)])),
                "properties": classify_mtb_way({"highway": "path", "bicycle": "yes", "surface": "dirt", "name": "NPS Backcountry Trail"}, state_code="mt"),
            },
            # Inside NPS with explicit bicycle=designated -> KEPT
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-113.45, 47.06), (-113.35, 47.16)])),
                "properties": classify_mtb_way({"highway": "path", "bicycle": "designated", "surface": "gravel", "name": "NPS Designated Bike"}, state_code="mt"),
            },
        ]
        ohv_in = [
            # Unlicensed ATV inside NPS -> MUST DROP
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-113.45, 47.05), (-113.35, 47.15)])),
                "properties": classify_ohv_way({"highway": "path", "atv": "designated", "surface": "dirt"}, state_code="mt"),
            },
            # Street-legal 4WD road inside NPS -> KEPT
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-113.45, 47.07), (-113.35, 47.17)])),
                "properties": classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "dirt", "name": "White Rim"}, state_code="ut"),
            },
        ]

        c_mtb, c_ohv, _ = apply_spatial_masks(
            mtb_in, ohv_in, [], wilderness_polys=[wild_poly], nps_polys=[nps_poly]
        )
        names_mtb = [f["properties"]["name"] for f in c_mtb]
        self.assertEqual(names_mtb, ["Border Trail", "NPS Designated Bike"])
        # Clipped Border Trail must have ZERO interior overlap with Wilderness
        clipped_geom = shape(c_mtb[0]["geometry"])
        self.assertLess(clipped_geom.intersection(wild_poly).length, 1e-6)
        # Internal keys stripped
        for f in c_mtb:
            self.assertFalse(any(k.startswith("_") for k in f["properties"]))

        names_ohv = [f["properties"]["name"] for f in c_ohv]
        self.assertEqual(names_ohv, ["White Rim"])


class TestEndToEndSyntheticPbfAndArtifacts(unittest.TestCase):
    def test_synthetic_pbf_to_pmtiles_and_fts5_search_db(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tdir = Path(tmp)
            pbf = tdir / "synthetic.osm.pbf"

            # Build a real synthetic .osm.pbf with valid & banned features
            writer = osmium.SimpleWriter(str(pbf))
            nodes = [
                # Valid MTB IMBA Blue singletrack (outside Wilderness)
                (1, -114.05, 46.85), (2, -114.04, 46.86),
                # Unrated bike-legal dirt path
                (3, -114.03, 46.85), (4, -114.02, 46.86),
                # Golf cart path (MUST DROP)
                (5, -114.06, 46.85), (6, -114.06, 46.86),
                # Paved greenway (MUST DROP)
                (7, -114.07, 46.85), (8, -114.07, 46.86),
                # Unfiltered highway=track (MUST DROP)
                (9, -114.08, 46.85), (10, -114.08, 46.86),
                # TIGER unreviewed 4wd_only (MUST DROP)
                (11, -114.09, 46.85), (12, -114.09, 46.86),
                # Valid 50" ATV trail
                (13, -114.01, 46.85), (14, -114.00, 46.86),
                # OSM Wilderness polygon ring (46.90..46.95, -114.10..-114.00)
                (20, -114.10, 46.90), (21, -114.00, 46.90), (22, -114.00, 46.95), (23, -114.10, 46.95),
                # Trail INSIDE Wilderness (MUST DROP)
                (24, -114.06, 46.91), (25, -114.04, 46.94),
            ]
            for nid, lon, lat in nodes:
                writer.add_node(osmium.osm.mutable.Node(id=nid, location=(lon, lat)))

            # Valid & banned POI nodes
            writer.add_node(
                osmium.osm.mutable.Node(
                    id=100, location=(-114.05, 46.85),
                    tags={"highway": "trailhead", "name": "Rattlesnake Trailhead"},
                )
            )
            writer.add_node(
                osmium.osm.mutable.Node(
                    id=101, location=(-114.02, 46.87),
                    tags={"waterway": "waterfall", "name": "Lolo Falls"},
                )
            )
            writer.add_node(
                osmium.osm.mutable.Node(
                    id=102, location=(-114.03, 46.87),
                    tags={"man_made": "adit", "tourism": "viewpoint", "name": "Hazard Mine Adit"},
                )
            )
            writer.add_node(
                osmium.osm.mutable.Node(
                    id=103, location=(-114.04, 46.87),
                    tags={"tourism": "camp_site", "access": "private", "name": "Private Backyard Camp"},
                )
            )

            # Ways
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=201, nodes=[1, 2],
                    tags={"highway": "path", "mtb:scale:imba": "1", "surface": "dirt", "name": "Woods Gulch"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=202, nodes=[3, 4],
                    tags={"highway": "path", "bicycle": "yes", "surface": "dirt", "name": "Unrated Ridge"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=203, nodes=[5, 6],
                    tags={"highway": "path", "golf": "cartpath", "bicycle": "yes", "name": "Hole 9 Cartpath"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=204, nodes=[7, 8],
                    tags={"highway": "path", "bicycle": "designated", "surface": "asphalt", "name": "Paved Path"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=205, nodes=[9, 10],
                    tags={"highway": "track", "surface": "dirt", "name": "Unfiltered Track"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=206, nodes=[11, 12],
                    tags={"highway": "track", "4wd_only": "yes", "tiger:reviewed": "no", "name": "TIGER Track"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=207, nodes=[13, 14],
                    tags={"highway": "path", "atv": "designated", "maxwidth": '50"', "surface": "dirt", "name": "ATV Loop 50"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=208, nodes=[20, 21, 22, 23, 20],
                    tags={"boundary": "protected_area", "protect_class": "1b", "name": "Test Wilderness"},
                )
            )
            writer.add_way(
                osmium.osm.mutable.Way(
                    id=209, nodes=[24, 25],
                    tags={"highway": "path", "mtb:scale:imba": "2", "surface": "dirt", "name": "Illegal Wilderness Trail"},
                )
            )
            writer.close()

            extracted = extract_osm_from_pbf(pbf, state_code="mt")
            out_dir = tdir / "out"
            stats_dir = tdir / "stats"
            stats = build_state_osm_pack(
                "mt",
                extracted["mtb_trails"],
                extracted["ohv_trails"],
                extracted["riding_destinations"],
                wilderness_polys=extracted["osm_wilderness_polys"],
                nps_polys=extracted["osm_nps_polys"],
                out_dir=out_dir,
                stats_dir=stats_dir,
                upload=False,
                delete_local_after_upload=False,
            )

            # Verify exact surviving feature counts (all banned & wilderness features eliminated!)
            self.assertEqual(stats["state"], "mt")
            self.assertEqual(stats["mtbSegments"], 2)
            self.assertEqual(stats["mtbRatedSegments"], 1)  # Only Woods Gulch rated; Unrated Ridge stays unrated!
            self.assertEqual(stats["ohvSegments"], 1)       # Only ATV Loop 50 survives!
            self.assertEqual(stats["destinationCount"], 2)  # Trailhead + Waterfall; mine & private camp dropped!
            self.assertIn(stats["mtbTier"], ("A", "B", "C"))

            # Verify PMTiles v3 binary validity
            pm_path = out_dir / "mt" / "mt_trails_osm.pmtiles"
            self.assertTrue(pm_path.is_file())
            vres = validate_pmtiles(
                pm_path,
                expected_tile_type="mvt",
                require_clustered=True,
                expected_min_zoom=7,
                expected_max_zoom=14,
                required_vector_layers=("mtb_trails", "ohv_trails", "riding_destinations"),
            )
            self.assertTrue(vres.ok, f"PMTiles validation errors: {vres.errors}")

            # Verify SQLite FTS5 integrity & pure-ODbL rows
            db_path = out_dir / "mt" / "mt_trails_osm_search.db"
            self.assertTrue(db_path.is_file())
            self.assertFalse(db_path.with_name(db_path.name + "-wal").exists())
            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                self.assertEqual(conn.execute("PRAGMA integrity_check;").fetchone()[0], "ok")
                rows = conn.execute("SELECT title, kind FROM places ORDER BY title").fetchall()
                titles = {r[0] for r in rows}
                kinds = dict(rows)
                self.assertIn("Woods Gulch", titles)
                self.assertIn("Unrated Ridge", titles)
                self.assertIn("ATV Loop 50", titles)
                self.assertIn("Lolo Falls", titles)
                self.assertIn("Rattlesnake Trailhead", titles)
                # Trailhead next to Woods Gulch auto-upgraded to MTB_TRAILHEAD!
                self.assertEqual(kinds["Rattlesnake Trailhead"], "MTB_TRAILHEAD")
                self.assertEqual(kinds["Lolo Falls"], "WATERFALL")
                self.assertEqual(kinds["Woods Gulch"], "MTB_TRAIL")
                self.assertEqual(kinds["ATV Loop 50"], "OHV_TRAIL")
                # Banned items strictly absent
                for forbidden in ("Hole 9 Cartpath", "Paved Path", "Unfiltered Track", "TIGER Track", "Illegal Wilderness Trail", "Hazard Mine Adit", "Private Backyard Camp"):
                    self.assertNotIn(forbidden, titles)
                # FTS5 MATCH works
                fts_hits = conn.execute(
                    "SELECT p.title FROM places p JOIN places_fts f ON p.id = f.rowid WHERE places_fts MATCH 'Woods'"
                ).fetchall()
                self.assertEqual([h[0] for h in fts_hits], ["Woods Gulch"])
            finally:
                conn.close()

            # Verify stats JSON contract
            stats_path = stats_dir / "mt_osm.json"
            self.assertTrue(stats_path.is_file())
            loaded = json.loads(stats_path.read_text(encoding="utf-8"))
            for key in ("state", "pmtiles", "searchDb", "mtbSegments", "mtbRatedSegments", "ohvSegments", "destinationCount", "mtbTier"):
                self.assertIn(key, loaded)
            self.assertEqual(loaded["pmtiles"]["name"], "mt_trails_osm.pmtiles")
            self.assertEqual(loaded["searchDb"]["name"], "mt_trails_osm_search.db")
            self.assertEqual(len(loaded["pmtiles"]["sha256"]), 64)
            self.assertEqual(len(loaded["searchDb"]["sha256"]), 64)

    def test_r2_routing_matches_worker_contract(self) -> None:
        self.assertEqual(r2_target_for_state("mt", "mt_trails_osm.pmtiles"), ("outland-mt-packs", "mt_trails_osm.pmtiles"))
        self.assertEqual(r2_target_for_state("co", "co_trails_osm_search.db"), ("outland-co-packs", "co_trails_osm_search.db"))
        self.assertEqual(
            r2_target_for_state("ca", "ca_trails_osm.pmtiles"),
            ("outland-35state-staging", "states/ca/ready/ca_trails_osm.pmtiles"),
        )

    def test_wave3_imba_scale_exclusions_and_poi_hygiene(self) -> None:
        from pipeline.trails_rec.osm_builder import (
            build_osm_search_rows,
            is_osm_non_ohv_state_park_tags,
        )

        # W3L3-08: Exact non-inflated IMBA & STS scale mapping (Blankets Creek / Hydro Loop / Phil's Trail)
        for imba_v, expected in (("0", "green"), ("1", "green"), ("2", "blue"), ("3", "black"), ("4", "double_black")):
            r = classify_mtb_way({"highway": "path", "mtb:scale:imba": imba_v, "surface": "dirt", "name": "Blankets Loop"}, state_code="ga")
            assert r is not None
            self.assertEqual(r["difficulty"], expected, f"IMBA {imba_v} should be {expected}")
        for sts_v, expected in (("0", "green"), ("1", "green"), ("2", "blue"), ("3", "black"), ("4", "double_black")):
            r = classify_mtb_way({"highway": "path", "mtb:scale": sts_v, "surface": "dirt", "name": "Hydro Loop"}, state_code="pa")
            assert r is not None
            self.assertEqual(r["difficulty"], expected, f"STS {sts_v} should be {expected}")

        # W3L3-01 / W3L2-02: Hard-exclude AT/PCT/SHT/Snowmobile/Boardwalk/Horse/junk from OSM MTB
        for bad_nm in (
            "Appalachian Trail",
            "Pacific Crest Trail",
            "Superior Hiking Trail",
            "Pine Snowmobile Trail",
            "Swamp Boardwalk",
            "Horse Trail",
            "xxx",
            "XYZ",
        ):
            self.assertIsNone(
                classify_mtb_way({"highway": "path", "bicycle": "yes", "surface": "dirt", "name": bad_nm}, state_code="ga"),
                f"Should exclude MTB: {bad_nm}",
            )

        # W3L3-04 / W3L2-03: Hard-exclude Cemetery, Snowmobile, TX Rancherias, NY Letchworth SP OHV
        for bad_ohv in ("Oak Hill Cemetery Road", "North Snowmobile Corridor", "Rancherias Loop"):
            self.assertIsNone(
                classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "dirt", "name": bad_ohv}, state_code="tx"),
                f"Should exclude OHV: {bad_ohv}",
            )
        self.assertTrue(is_osm_non_ohv_state_park_tags({"boundary": "protected_area", "name": "Letchworth State Park"}))
        self.assertTrue(is_osm_non_ohv_state_park_tags({"leisure": "park", "name": "Big Bend Ranch State Park"}))
        self.assertFalse(is_osm_non_ohv_state_park_tags({"boundary": "protected_area", "name": "Hollister Hills SVRA"}))

        sp_poly = Polygon([(-78.05, 42.55), (-77.95, 42.55), (-77.95, 42.65), (-78.05, 42.65)])
        ohv_in_sp = [{
            "type": "Feature",
            "geometry": mapping(LineString([(-78.02, 42.58), (-77.98, 42.62)])),
            "properties": classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "dirt", "name": "Letchworth Gorge Track"}, state_code="ny"),
        }]
        _, c_ohv, _ = apply_spatial_masks([], ohv_in_sp, [], wilderness_polys=[], nps_polys=[], non_ohv_state_park_polys=[sp_poly])
        self.assertEqual(c_ohv, [])

        # W3L3-09 / W3L3-10: Reject generic unnamed POIs, junk names, BWCA OHV_STAGING, Horse MTB_TRAILHEAD
        self.assertIsNone(classify_poi_tags({"highway": "trailhead"}, state_code="pa"))
        self.assertIsNone(classify_poi_tags({"highway": "trailhead", "name": "Trailhead"}, state_code="pa"))
        self.assertIsNone(classify_poi_tags({"tourism": "viewpoint", "name": "xxx"}, state_code="ga"))
        bwca_poi = classify_poi_tags({"highway": "trailhead", "atv": "yes", "name": "Farm Lake BWCA Entry Point 31"}, state_code="mn")
        if bwca_poi is not None:
            self.assertNotEqual(bwca_poi["category"], "ohv_staging")
        horse_poi = classify_poi_tags({"highway": "trailhead", "bicycle": "designated", "name": "Cades Cove Horse Trail Trailhead"}, state_code="tn")
        if horse_poi is not None:
            self.assertNotEqual(horse_poi["category"], "mtb_trailhead")

        # Length-weighted dominant difficulty in search rows
        segs = [
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-84.5, 34.1), (-84.49, 34.11)])),
                "properties": {"name": "Mosquito Flats", "difficulty": "green", "lengthMi": 1.8, "stateCode": "ga"},
            },
            {
                "type": "Feature",
                "geometry": mapping(LineString([(-84.49, 34.11), (-84.489, 34.111)])),
                "properties": {"name": "Mosquito Flats", "difficulty": "black", "lengthMi": 0.1, "stateCode": "ga"},
            },
        ]
        srows = build_osm_search_rows(segs, [], [])
        self.assertEqual(len(srows), 1)
        self.assertIn("Green", srows[0][1])

    def test_wave4_trnp_baxter_its_ct_nj_and_poi_hardening(self) -> None:
        from pipeline.trails_rec.osm_builder import is_osm_strict_no_bike_park_tags

        # W4L1-02 & W4L3-02: Strict bike-ban parks (TRNP & Baxter SP) override bicycle=designated!
        self.assertTrue(is_osm_strict_no_bike_park_tags({"boundary": "protected_area", "name": "Baxter State Park"}))
        self.assertTrue(is_osm_strict_no_bike_park_tags({"boundary": "national_park", "name": "Theodore Roosevelt National Park"}))
        trnp_poly = Polygon([(-103.6, 46.9), (-103.4, 46.9), (-103.4, 47.0), (-103.6, 47.0)])
        mdh = {
            "type": "Feature",
            "geometry": mapping(LineString([(-103.55, 46.94), (-103.50, 46.96)])),
            "properties": classify_mtb_way({"highway": "path", "bicycle": "designated", "surface": "dirt", "name": "Maah Daah Hey Trail"}, state_code="nd"),
        }
        c_mtb, _, _ = apply_spatial_masks([mdh], [], [], wilderness_polys=[trnp_poly], nps_polys=[])
        self.assertEqual(c_mtb, [])

        # W4L3-02 / W4L3-06 / W4L2-04 / W4L3-09: Exclude ME ITS snowmobile, IAT, Narragansett, Kiawah Boardwalk,
        # closed trails, horse trails plural, ATV trails, and suppress raw rwn/lwn network codes
        for bad_mtb in (
            "Snowmobile ITS 82", "ITS 89", "International Appalachian Trail", "Narragansett Trail",
            "Boardwalk 14", "Stoner Road (closed)", "Ladder (To be closed)",
            "Choctaw Creek Park Horse Trails", "Collie Ridge Trail", "ATV Trail",
        ):
            self.assertIsNone(
                classify_mtb_way({"highway": "path", "bicycle": "yes", "surface": "dirt", "name": bad_mtb}, state_code="me"),
                f"Should exclude OSM MTB: {bad_mtb}",
            )
        rwn_ok = classify_mtb_way({"highway": "path", "bicycle": "yes", "surface": "dirt", "name": "Palmetto Trail", "network": "rwn"}, state_code="sc")
        assert rwn_ok is not None
        self.assertEqual(rwn_ok["trailSystem"], "")

        # W4L3-06: CT Pachaug Enduro -> moto_singletrack (never atv_50); NJ Wharton SF -> highway_4x4 (never all_vehicles);
        # ME ITS 92 & NJ Worthington Yellow Trail & OK Admin Road excluded from OHV
        ct_pachaug = classify_ohv_way({"highway": "path", "atv": "yes", "motorcycle": "yes", "surface": "dirt", "name": "Pachaug Enduro Trail"}, state_code="ct")
        assert ct_pachaug is not None
        self.assertEqual(ct_pachaug["vehicleClass"], "moto_singletrack")

        nj_wharton = classify_ohv_way({"highway": "track", "ohv": "yes", "surface": "sand", "name": "County Line Road"}, state_code="nj")
        assert nj_wharton is not None
        self.assertEqual(nj_wharton["vehicleClass"], "highway_4x4")

        self.assertIsNone(classify_ohv_way({"highway": "track", "atv": "yes", "surface": "dirt", "name": "Snowmobile ITS 92"}, state_code="me"))
        self.assertIsNone(classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "dirt", "name": "Yellow Trail"}, state_code="nj"))
        self.assertIsNone(classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "dirt", "name": "Picture Canyon Admin Road"}, state_code="ok"))

        # W4L2-04 / W4L2-12 / W4L2-13: Equestrian staging NOT OHV_STAGING; hot spring hiking trail NOT HOT_SPRING; radio/TV tower NOT OVERLOOK
        kiwanis = classify_poi_tags({"highway": "trailhead", "name": "Camp Kiwanis Equestrian Staging Area Trail Access"}, state_code="il")
        if kiwanis is not None:
            self.assertNotEqual(kiwanis["category"], "ohv_staging")
        self.assertIsNone(classify_poi_tags({"natural": "hot_spring", "name": "Hot spring hiking trails"}, state_code="la"))
        self.assertIsNone(classify_poi_tags({"tourism": "viewpoint", "man_made": "tower", "name": "WEBQ-AM (Harrisburg)"}, state_code="il"))
        self.assertIsNone(classify_poi_tags({"tourism": "viewpoint", "name": "WSILTV 3 (Harrisburg) Tower"}, state_code="il"))

    def test_p0_p1_commercial_military_offices_sanctuary_and_exact_borders(self) -> None:
        # 1. Military, trailer/mobile-home, youth/scout, casino & commercial KOA/Jellystone/RV resorts MUST be excluded
        excluded_pois = [
            {"tourism": "camp_site", "name": "Fam Camp", "operator": "Dover Air Force Base"},
            {"tourism": "camp_site", "name": "Peregrine Pines Family Camp", "operator": "Air Force Academy"},
            {"tourism": "camp_site", "name": "AFB Campground"},
            {"tourism": "camp_site", "name": "Base Camp", "landuse": "military"},
            {"tourism": "camp_site", "name": "Navy Recreation Camp"},
            {"tourism": "camp_site", "name": "Marine Corps Camp"},
            {"tourism": "camp_site", "name": "Lazy Days Trailer Park"},
            {"tourism": "camp_site", "name": "Shady Pines Mobile Home Park"},
            {"tourism": "camp_site", "name": "Long Term Camp", "permanent_camping": "only"},
            {"tourism": "camp_site", "name": "Lums Pond Youth Camping"},
            {"tourism": "camp_site", "name": "Peters Scout Camp", "operator": "Delaware Forest Service"},
            {"tourism": "camp_site", "name": "YMCA Camp Roger", "operator": "YMCA"},
            {"tourism": "camp_site", "name": "Camp Fife", "operator": "Boy Scouts of America"},
            {"tourism": "camp_site", "name": "Whitlash 4-H Campground"},
            {"tourism": "camp_site", "name": "Singing Hills Girlscout Camp"},
            {"tourism": "camp_site", "name": "Kewadin RV Park (Kewadin Casino)"},
            {"tourism": "camp_site", "name": "West Glacier KOA"},
            {"tourism": "camp_site", "name": "Yellowstone Park KOA", "brand": "KOA"},
            {"tourism": "camp_site", "name": "Jellystone Park"},
            {"tourism": "camp_site", "name": "Sun Outdoors North Moab"},
            {"tourism": "camp_site", "name": "The River's Edge RV Resort"},
            {"tourism": "camp_site", "name": "Alpen Rose RV Park"},
            {"tourism": "camp_site", "name": "Sourdough Campground & RV Park"},
            {"tourism": "camp_site", "name": "Country Oaks Campground & Rv"},
            {"tourism": "camp_site", "name": "Sula Resort"},
            {"natural": "hot_spring", "name": "Hot Springs"},
            {"natural": "hot_spring", "name": "Joyful Journey Hot Springs", "operator": "Joyful Journey Hot Springs Spa"},
            # Non-recreation offices / city halls / visitor centers / headquarters / ranger districts
            {"tourism": "viewpoint", "name": "Buffalo City Hall Observation Deck"},
            {"tourism": "camp_site", "name": "Tahquamenon Falls Visitor Center"},
            {"tourism": "camp_site", "name": "Park Headquarters"},
            {"highway": "trailhead", "name": "Sulphur Ranger District"},
            {"tourism": "viewpoint", "name": "Fairview Ranger Station"},
            {"tourism": "viewpoint", "name": "Municipal Roof", "amenity": "townhall"},
        ]
        for tags in excluded_pois:
            with self.subTest(excluded=tags):
                self.assertIsNone(classify_poi_tags(tags, state_code="de"))

        # 2. Legitimate public campgrounds (incl. USACE & benign words like Sparrow/Lodgepole/Mariner) KEPT with unknown fee when untagged!
        for ok_tags in (
            {"tourism": "camp_site", "name": "Devils Creek Campground", "operator": "US Army Corps of Engineers"},
            {"tourism": "camp_site", "name": "Sparrow Rapids Campground", "operator": "United States Forest Service"},
            {"tourism": "camp_site", "name": "Lodgepole Campground", "operator": "US Forest Service"},
            {"tourism": "camp_site", "name": "Mariner Park"},
            {"tourism": "camp_site", "name": "Cape Henlopen State Park Campground"},
        ):
            res = classify_poi_tags(ok_tags, state_code="mt")
            self.assertIsNotNone(res, f"Should keep legitimate campground: {ok_tags}")
            assert res is not None
            self.assertEqual(res["accessType"], "unknown")

        # 3. Foot-only Nature Sanctuaries (Estivant Pines / Michigan Nature Association / motor_vehicle=no) MUST NEVER become OHV_STAGING!
        # Bare generic "Trailhead" with Michigan Nature Association is dropped completely:
        self.assertIsNone(
            classify_poi_tags({"highway": "trailhead", "name": "Trailhead", "operator": "Michigan Nature Association"}, state_code="mi")
        )
        # Named Estivant Pines Sanctuary Trailhead & generic foot-only trailhead next to an OHV road stay trailhead (trailerParking=False):
        estivant_props = classify_poi_tags(
            {"highway": "trailhead", "name": "Estivant Pines Sanctuary Trailhead", "operator": "Michigan Nature Association"},
            state_code="mi",
        )
        foot_only_props = classify_poi_tags(
            {"highway": "trailhead", "name": "Pine Ridge Trailhead", "foot": "yes", "motor_vehicle": "no"},
            state_code="mi",
        )
        assert estivant_props is not None and foot_only_props is not None
        self.assertEqual(estivant_props["category"], "trailhead")
        self.assertFalse(estivant_props["trailerParking"])
        self.assertEqual(foot_only_props["category"], "trailhead")
        self.assertFalse(foot_only_props["trailerParking"])

        nearby_ohv = [{
            "type": "Feature",
            "geometry": mapping(LineString([(-87.8780, 47.4455), (-87.8770, 47.4465)])),
            "properties": classify_ohv_way({"highway": "track", "4wd_only": "yes", "surface": "dirt", "name": "Burma Road"}, state_code="mi"),
        }]
        pois_in = [
            {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-87.87761, 47.44565]}, "properties": estivant_props},
            {"type": "Feature", "geometry": {"type": "Point", "coordinates": [-87.87750, 47.44580]}, "properties": foot_only_props},
        ]
        _, c_ohv, c_pois = apply_spatial_masks([], nearby_ohv, pois_in, wilderness_polys=[], nps_polys=[])
        enriched = enrich_and_dedupe_pois(c_pois, [], c_ohv)
        self.assertEqual(len(enriched), 2)
        for pf in enriched:
            self.assertEqual(pf["properties"]["category"], "trailhead")
            self.assertFalse(pf["properties"]["trailerParking"])
            self.assertFalse(any(k.startswith("_") for k in pf["properties"]))

        # 4. Exact state polygon containment: AK drops BC Canada POIs; HI drops Nihoa Island NWR (lat>22.3 / lon<-160.3)
        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            ak_poly = Polygon([(-131.5, 55.0), (-130.1, 55.0), (-130.1, 56.2), (-131.5, 56.2), (-131.5, 55.0)])
            ak_pois = [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-130.5, 55.5]},
                    "properties": classify_poi_tags({"tourism": "viewpoint", "name": "Ketchikan Overlook"}, state_code="ak"),
                },
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-129.9023, 56.04848]},
                    "properties": classify_poi_tags({"tourism": "camp_site", "name": "Clements Lake Recreation Site"}, state_code="ak"),
                },
            ]
            ak_stats = build_state_osm_pack(
                "ak", [], [], ak_pois,
                wilderness_polys=[], nps_polys=[],
                state_geom=ak_poly,
                out_dir=tdir / "out", stats_dir=tdir / "stats",
                upload=False, delete_local_after_upload=False,
            )
            self.assertEqual(ak_stats["destinationCount"], 1)
            conn = sqlite3.connect(str(tdir / "out" / "ak" / "ak_trails_osm_search.db"))
            try:
                titles = [r[0] for r in conn.execute("SELECT title FROM places").fetchall()]
                self.assertEqual(titles, ["Ketchikan Overlook"])
            finally:
                conn.close()

            hi_pois = [
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-159.65, 22.17]},
                    "properties": classify_poi_tags({"tourism": "viewpoint", "name": "Kalalau Lookout"}, state_code="hi"),
                },
                {
                    "type": "Feature",
                    "geometry": {"type": "Point", "coordinates": [-161.92745, 23.06277]},
                    "properties": classify_poi_tags({"tourism": "viewpoint", "name": "Lookout Platform"}, state_code="hi"),
                },
            ]
            hi_stats = build_state_osm_pack(
                "hi", [], [], hi_pois,
                wilderness_polys=[], nps_polys=[],
                out_dir=tdir / "out", stats_dir=tdir / "stats",
                upload=False, delete_local_after_upload=False,
            )
            self.assertEqual(hi_stats["destinationCount"], 1)
            conn = sqlite3.connect(str(tdir / "out" / "hi" / "hi_trails_osm_search.db"))
            try:
                titles = [r[0] for r in conn.execute("SELECT title FROM places").fetchall()]
                self.assertEqual(titles, ["Kalalau Lookout"])
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
