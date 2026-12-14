"""Unit tests for Montana Prospect Mode ETL (`pipeline.prospect.mt_prospect_builder`)."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

from pipeline.prospect.mt_prospect_builder import (
    build_assay_summary,
    classify_lithology,
    compute_top_commodity_and_badge,
    format_plss_legal,
    is_true_locatable_mineral_withdrawal,
    parse_ngdb_qualified_float,
    write_prospect_search_and_assay_db,
)
from pipeline.prospect.state_prospect_builder import (
    BLM_OFFICE_BY_STATE,
    STATE_FIPS,
    classify_sgmc_generalize,
    manifest_r2_target_for_state,
    parse_state_list,
    safe_query_bbox_for_state,
)


class TestProspectBuilder(unittest.TestCase):
    def test_parse_ngdb_qualified_float_rejects_below_detection_and_sentinels(self):
        self.assertEqual(parse_ngdb_qualified_float("4.25", ""), (4.25, False))
        self.assertEqual(parse_ngdb_qualified_float("10.0", "NULL"), (10.0, False))
        self.assertEqual(parse_ngdb_qualified_float("20000", ">"), (20000.0, True))
        self.assertEqual(parse_ngdb_qualified_float("50000", "G"), (50000.0, True))
        # Reject below-detection qualifiers (<, L, N) and interference (H, B)
        self.assertEqual(parse_ngdb_qualified_float("0.05", "<"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("2.0", "L"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("10.0", "N"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("5.0", "H"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("-8", ""), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("0", ""), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("NULL", ""), (None, False))

    def test_format_plss_legal_formats_blm_aliquots(self):
        raw = "MT 20 0040N 0070W 003 A SESW|MT 20 0040N 0070W 003 A NESW"
        self.assertEqual(format_plss_legal(raw), "T4N R7W Sec 3 (SESW, NESW)")

    def test_commodity_ranking_and_summary_formatting(self):
        m = {"au_ppm": 4.2, "ag_ppm": 142.0, "cu_pct": 1.84, "fe_pct": 6.5}
        top_c, badge, tier = compute_top_commodity_and_badge(m)
        self.assertEqual(top_c, "Au")
        self.assertEqual(badge, "Au 4.2g/t")
        self.assertEqual(tier, 1)
        summary = build_assay_summary(m)
        self.assertIn("Au 4.20 ppm", summary)
        self.assertIn("oz/t", summary)
        self.assertIn("Cu 1.84%", summary)
        self.assertIn("Ag 142.0 ppm", summary)

    def test_classify_lithology_recognizes_montana_geology(self):
        self.assertEqual(classify_lithology("quartz monzonite", "Boulder Batholith", "Kb"), "IGNEOUS_INTRUSIVE")
        self.assertEqual(classify_lithology("peridotite and norite", "Stillwater Complex", "As"), "ULTRAMAFIC")
        self.assertEqual(classify_lithology("alluvial gravel", "Quaternary Alluvium", "Qa"), "ALLUVIAL_PLACER")
        self.assertEqual(classify_lithology("argillite and quartzite", "Belt Supergroup", "Yms"), "METAMORPHIC")

    def test_is_true_locatable_mineral_withdrawal_filters_forest_reserve_status_records(self):
        # Historical 1897 Organic Act National Forest boundary proclamation is OPEN to 1872 Mining Law entry
        self.assertFalse(
            is_true_locatable_mineral_withdrawal({
                "CSE_DISP": "Status Record",
                "SEG_MIN": None,
                "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            })
        )
        # Explicitly open to metalliferous mining
        self.assertFalse(
            is_true_locatable_mineral_withdrawal({
                "CSE_DISP": "Authorized",
                "SEG_MIN": "CLSD-EXCP METALIFRUS MNG",
                "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            })
        )
        # Surface-only closure with SEG_MIN=NONE
        self.assertFalse(
            is_true_locatable_mineral_withdrawal({
                "CSE_DISP": "Authorized",
                "SEG_MIN": "NONE",
                "BLM_PROD": "POWER SITE RESERVATION WITHDRAWAL",
            })
        )
        # Genuine mineral withdrawal (e.g. Emigrant Crevice / Paradise Valley)
        self.assertTrue(
            is_true_locatable_mineral_withdrawal({
                "CSE_DISP": "Authorized",
                "SEG_MIN": "LOCATABLE MINERALS",
                "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            })
        )
        # Statutory Wilderness & National Park closures stay closed even on Status Record
        self.assertTrue(
            is_true_locatable_mineral_withdrawal({
                "CSE_DISP": "Status Record",
                "SEG_MIN": None,
                "BLM_PROD": "FOREST SERVICE WILDERNESS DESIGNATION WITHDRAWAL",
            })
        )
        self.assertTrue(
            is_true_locatable_mineral_withdrawal({
                "CSE_DISP": "Status Record",
                "SEG_MIN": None,
                "BLM_PROD": "NATIONAL PARKS WITHDRAWAL",
            })
        )

    def test_50_state_generalization_registry_routing_and_ak_antimeridian_guard(self):
        # All 50 US states registered with valid 2-digit FIPS
        self.assertEqual(len(STATE_FIPS), 50)
        self.assertEqual(STATE_FIPS["mt"], "30")
        self.assertEqual(STATE_FIPS["ak"], "02")
        self.assertEqual(STATE_FIPS["nv"], "32")

        # Multi-state BLM administrative office mapping
        self.assertEqual(BLM_OFFICE_BY_STATE["sd"], "MT")
        self.assertEqual(BLM_OFFICE_BY_STATE["wa"], "OR")
        self.assertEqual(BLM_OFFICE_BY_STATE["nv"], "NV")
        self.assertEqual(BLM_OFFICE_BY_STATE["ak"], "AK")

        # Alaska antimeridian bbox must NEVER wrap to +180° globe-wide query
        ak_bbox = safe_query_bbox_for_state("ak", None)
        self.assertLess(ak_bbox[0], -170.0)
        self.assertLess(ak_bbox[2], -125.0)

        # SGMC GENERALIZE mapping
        self.assertEqual(classify_sgmc_generalize("Igneous, intrusive", "", "", ""), "IGNEOUS_INTRUSIVE")
        self.assertEqual(classify_sgmc_generalize("Igneous, volcanic", "", "", ""), "IGNEOUS_VOLCANIC")
        self.assertEqual(classify_sgmc_generalize("Unconsolidated, alluvium", "", "", ""), "ALLUVIAL_PLACER")
        self.assertEqual(classify_sgmc_generalize("Metamorphic, undifferentiated", "", "", ""), "METAMORPHIC")

        # 50-state R2 manifest routing: prod-15 write manifest.json; expansion-35 write states/{st}/manifest.dropin.json
        b_id, k_id = manifest_r2_target_for_state("id")
        self.assertEqual(b_id, "outland-id-packs")
        self.assertEqual(k_id, "manifest.json")
        b_ak, k_ak = manifest_r2_target_for_state("ak")
        self.assertEqual(b_ak, "outland-35state-staging")
        self.assertEqual(k_ak, "states/ak/manifest.dropin.json")
        b_ca, k_ca = manifest_r2_target_for_state("ca")
        self.assertEqual(b_ca, "outland-35state-staging")
        self.assertEqual(k_ca, "states/ca/manifest.dropin.json")

        # Presets parse cleanly
        self.assertEqual(len(parse_state_list("wave1")), 6)
        self.assertEqual(len(parse_state_list("wave2")), 6)
        self.assertEqual(len(parse_state_list("west")), 12)
        self.assertEqual(len(parse_state_list("all50")), 50)

    def test_write_prospect_search_and_assay_db_creates_fts5_and_spatial_table(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mt_geology_mining_search.db"
            search_rows = [
                ("Montreal Star (MT102155340)", "Active BLM Lode Claim • T4N R7W Sec 3", "MINING_CLAIM", 46.1234, -112.4567),
                ("Butte Mining District", "Montana Hard Rock Mining District", "MINING_DISTRICT", 46.0130, -112.5348),
            ]
            assays = [
                {
                    "lab_id": "MT_LAB_1",
                    "lat": 46.1235,
                    "lon": -112.4566,
                    "medium": "Rock",
                    "rock_type": "Quartz Vein",
                    "date_str": "1994",
                    "source": "USGS NGDB Rock",
                    "top_comm": "Au",
                    "metrics": {"au_ppm": 3.5, "cu_pct": 1.25},
                    "summary": "Au 3.50 ppm (0.10 oz/t) • Cu 1.25%",
                }
            ]
            res = write_prospect_search_and_assay_db(db_path, search_rows, assays)
            self.assertTrue(res["readOnlyVerified"])
            self.assertEqual(res["geochem_assay_rows"], 1)
            self.assertEqual(res["search_place_rows"], 2)

            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                hits = conn.execute("SELECT title, kind FROM places_fts WHERE places_fts MATCH 'montreal*'").fetchall()
                self.assertEqual(len(hits), 1)
                self.assertEqual(hits[0][1], "MINING_CLAIM")
                geochem = conn.execute(
                    "SELECT lab_id, au_ppm, cu_pct, summary FROM geochem_assays WHERE lat BETWEEN 46.1 AND 46.2"
                ).fetchall()
                self.assertEqual(len(geochem), 1)
                self.assertEqual(geochem[0][0], "MT_LAB_1")
                self.assertAlmostEqual(geochem[0][1], 3.5, places=4)
                self.assertAlmostEqual(geochem[0][2], 1.25, places=4)
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
