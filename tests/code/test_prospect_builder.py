"""Unit tests for 50-state & Montana Prospect Mode ETL (`pipeline.prospect.*`)."""

from __future__ import annotations

import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from shapely.geometry import LineString, Point, Polygon, box, mapping
from shapely.prepared import prep
from shapely.strtree import STRtree

from pipeline.prospect.mt_prospect_builder import (
    _safe_round_pos,
    backfill_geology_with_sgmc,
    build_assay_summary,
    classify_lithology,
    clean_generalize_unit_name,
    clean_geology_age,
    clean_ut_trscombo,
    clip_geom_to_state,
    cluster_blm_claims,
    compute_top_commodity_and_badge,
    decode_fgdc_geologic_code,
    enrich_polygon_with_spatial_geology,
    format_plss_legal,
    infer_age_from_unit_code,
    is_true_locatable_mineral_withdrawal,
    load_nps_statutory_withdrawals,
    load_padus_statutory_withdrawals,
    parse_ngdb_qualified_float,
    subtract_active_leases_from_trust,
    write_prospect_search_and_assay_db,
)
from pipeline.prospect.state_prospect_builder import (
    BLM_OFFICE_BY_STATE,
    STATE_EXTRA_ARCGIS,
    STATE_FIPS,
    build_state_extra_features,
    classify_sgmc_generalize,
    cluster_ak_state_claims,
    load_ak_usgs_geology,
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
        self.assertEqual(parse_ngdb_qualified_float("0.05", "<"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("2.0", "L"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("10.0", "N"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("5.0", "H"), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("-8", ""), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("0", ""), (None, False))
        self.assertEqual(parse_ngdb_qualified_float("NULL", ""), (None, False))

    def test_format_plss_legal_handles_aliquots_empty_aliquots_and_none_literals(self):
        raw = "MT 20 0040N 0070W 003 A SESW|MT 20 0040N 0070W 003 A NESW"
        self.assertEqual(format_plss_legal(raw), "T4N R7W Sec 3 (SESW, NESW)")
        # Empty aliquot must NOT fall back to raw CSE_META (AK/CA bug)
        self.assertEqual(format_plss_legal("AK 12 0700S 0870E 027"), "T70S R87E Sec 27")
        self.assertEqual(format_plss_legal("CA 21 0370N 0040W 016"), "T37N R4W Sec 16")
        self.assertEqual(
            format_plss_legal("AK 12 0040N 0190E 025 |AK 12 0040N 0190E 026"),
            "T4N R19E Sec 25; T4N R19E Sec 26",
        )
        # Literal "None" aliquot must be stripped (WA/AZ bug)
        self.assertEqual(format_plss_legal("OR 33 0210N 0170E 035 A None"), "T21N R17E Sec 35")
        self.assertNotIn("None", format_plss_legal("OR 33 0210N 0170E 035 A None"))
        # Sectionless PLSS (CA106735106 repro from #502) must decode cleanly instead of raw CSE_META
        self.assertEqual(format_plss_legal("CA 21 0400N 0110W"), "T40N R11W")
        self.assertEqual(format_plss_legal("CA 21 0400N 0110W|CA 21 0400N 0120W"), "T40N R11W; T40N R12W")

    def test_clean_ut_trscombo_fixes_float_plss(self):
        self.assertEqual(clean_ut_trscombo("T43.0S R12.0W Section 32.0SL"), "T43S R12W Sec 32")
        self.assertEqual(clean_ut_trscombo("T37.0S R11.0W Section 1.0SL"), "T37S R11W Sec 1")
        self.assertEqual(clean_ut_trscombo("T4.5S R12.0W Section 5.0UB"), "T4.5S R12W Sec 5")

    def test_commodity_ranking_summary_top_first_and_no_zero_rounding(self):
        m = {"au_ppm": 4.2, "ag_ppm": 142.0, "cu_pct": 1.84, "fe_pct": 6.5}
        top_c, badge, tier = compute_top_commodity_and_badge(m)
        self.assertEqual(top_c, "Au")
        self.assertEqual(badge, "Au 4.2g/t")
        self.assertEqual(tier, 1)
        summary = build_assay_summary(m, top_commodity=top_c)
        self.assertTrue(summary.startswith("Au 4.20 ppm"))
        self.assertIn("oz/t", summary)
        self.assertIn("Cu 1.84%", summary)
        self.assertIn("Ag 142.0 ppm", summary)

        # CO D140475 repro: REE 27.55% MUST appear FIRST even with 7 other trace elements present
        d140475 = {
            "au_ppm": 0.002, "ag_ppm": 1.0, "cu_pct": 0.01, "pb_pct": 0.01,
            "zn_pct": 0.01, "cr_pct": 0.01, "ni_pct": 0.01, "mo_ppm": 5.0,
            "ree_ppm": 275500.0,
        }
        top_ree, badge_ree, tier_ree = compute_top_commodity_and_badge(d140475)
        self.assertEqual(top_ree, "REE")
        self.assertEqual(tier_ree, 1)
        self.assertIn("27.55%", badge_ree)
        summ_ree = build_assay_summary(d140475, top_commodity=top_ree)
        self.assertTrue(summ_ree.startswith("REE 27.55%"), f"Expected REE first, got: {summ_ree}")

        # Zero-rounding repros: 0.5 ppb Au, 0.4 ppb Pt/Pd, 0.04 ppm Cr, 0.03% Fe must NEVER emit 0 ppb / 0.0 ppm / 0.0%
        trace_m = {"au_ppm": 0.0005, "pt_pd_ppb": 0.4, "cr_pct": 0.000004, "cu_pct": 0.000003, "fe_pct": 0.03}
        tc, tb, _ = compute_top_commodity_and_badge(trace_m)
        self.assertEqual(tc, "Au")
        self.assertNotIn("0ppb", tb)
        self.assertIn("0.5ppb", tb)
        ts = build_assay_summary(trace_m, top_commodity=tc)
        for bad_tok in ("Au 0 ppb", "Pt/Pd 0 ppb", "Cr 0.0 ppm", "Cu 0.0 ppm", "Fe 0.0%"):
            self.assertNotIn(bad_tok, ts)
        self.assertIn("Au 0.5 ppb", ts)
        self.assertIn("Pt/Pd 0.4 ppb", ts)
        self.assertIn("Fe 0.03%", ts)

        # Positive rounding helper must never truncate positive trace metals to exact 0.0
        self.assertGreater(_safe_round_pos(0.000004, 5), 0.0)
        self.assertIsNone(_safe_round_pos(0.0, 5))

    def test_classify_lithology_recognizes_montana_geology(self):
        self.assertEqual(classify_lithology("quartz monzonite", "Boulder Batholith", "Kb"), "IGNEOUS_INTRUSIVE")
        self.assertEqual(classify_lithology("peridotite and norite", "Stillwater Complex", "As"), "ULTRAMAFIC")
        self.assertEqual(classify_lithology("alluvial gravel", "Quaternary Alluvium", "Qa"), "ALLUVIAL_PLACER")
        self.assertEqual(classify_lithology("argillite and quartzite", "Belt Supergroup", "Yms"), "METAMORPHIC")

    def test_is_true_locatable_mineral_withdrawal_overhaul(self):
        # 1. Historic MT & CO Indian Treaty land-cession Status Records MUST BE EXCLUDED
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMTAA 100746",
            "LEG_CSE_NR": "MTMTAA 100746",
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "INDIAN RESERVATION WITHDRAWAL",
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMTAA 100807",
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "INDIAN RESERVATION WITHDRAWAL",
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "COC    057152  05",
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "INDIAN RESERVATION WITHDRAWAL",
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "COC    057152  16",
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "INDIAN RESERVATION WITHDRAWAL",
        }))

        # 2. Organic Act National Forest establishment proclamations (NM Carson/Gila/Cibola/Santa Fe, NV Inyo) MUST BE EXCLUDED
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NMNM106052620",
            "LEG_CSE_NR": "NMNMAA 025018",
            "CSE_NAME": "CARSON NF",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "LOCATABLE MINERALS",
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            "RCRD_ACRS": 1483682.0,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NMNM106237792",
            "LEG_CSE_NR": "NMNMAA 026006",
            "CSE_NAME": "GILA NF",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "ALL MINERALS",
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            "RCRD_ACRS": 2745806.0,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVNV106237217",
            "LEG_CSE_NR": "NVN   0054595",
            "CSE_NAME": "INYO NATL FOREST",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "ALL MINERALS",
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            "RCRD_ACRS": 76087.0,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
        }))

        # 3. Explicitly open metalliferous, power sites with SEG_MIN=NONE, and AK opening orders MUST BE EXCLUDED
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_DISP": "Authorized",
            "SEG_MIN": "CLSD-EXCP METALIFRUS MNG",
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_DISP": "Authorized",
            "SEG_MIN": "NONE",
            "BLM_PROD": "POWER SITE RESERVATION WITHDRAWAL",
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_DISP": "Interim",
            "SEG_MIN": "ALL MINERALS",
            "CSE_NAME": "SEWARD PENINSULA OPENING ORDER",
            "BLM_PROD": "BLM MISCELLANEOUS WITHDRAWAL",
        }))

        # 4. Real statutory closures WITH SEG_MIN='NONE' (NV Devils Hole NM, NV Desert NWR, CA W&S Rivers) MUST BE KEPT
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVNV106282855",
            "CSE_NAME": "DEVILS HOLE",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "NONE",
            "BLM_PROD": "NATIONAL PARKS SERVICE NATIONAL MONUMENT WITHDRAWAL",
            "RCRD_ACRS": 40.0,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "CACA106275920",
            "CSE_NAME": "BAUTISTA CREEK",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "NONE",
            "BLM_PROD": "FOREST SERVICE WILD AND SCENIC RIVER WITHDRAWAL",
            "RCRD_ACRS": 1.0,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "CACA106275916",
            "CSE_NAME": "FULLER MILL CREEK",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "NONE",
            "BLM_PROD": "FOREST SERVICE WILD AND SCENIC RIVER WITHDRAWAL",
            "RCRD_ACRS": 1.0,
        }))

        # 5. Real targeted National Forest withdrawals, Wilderness, Parks & Active Tribal Reservations MUST BE KEPT
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMT106270174",
            "LEG_CSE_NR": "MTM    109072",
            "CSE_NAME": "Emigrant Crevice Withdrawal",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "LOCATABLE MINERALS,LEASEABLE MINERALS",
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            "RCRD_ACRS": 30370.0,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "FOREST SERVICE WILDERNESS DESIGNATION WITHDRAWAL",
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_DISP": "Status Record",
            "SEG_MIN": None,
            "BLM_PROD": "NATIONAL PARKS WITHDRAWAL",
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NMNM106203999",
            "CSE_NAME": "NAVAJO TREATY",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "ALL MINERALS",
            "BLM_PROD": "INDIAN RESERVATION WITHDRAWAL",
            "RCRD_ACRS": 2442820.0,
        }))

    def test_fgdc_geologic_code_decoder_and_age_cleaner(self):
        # MT MBMG direct FGDC glyphs
        self.assertEqual(decode_fgdc_geologic_code("_pf"), "Cpf")
        self.assertEqual(decode_fgdc_geologic_code("^td"), "Trtd")
        self.assertEqual(decode_fgdc_geologic_code("O_s"), "OCs")
        self.assertEqual(decode_fgdc_geologic_code("D_mr"), "DCmr")
        self.assertEqual(decode_fgdc_geologic_code("*Ma"), "IPMa")
        self.assertEqual(decode_fgdc_geologic_code("=gq"), "pCgq")
        # AK direct FGDC fallback
        self.assertEqual(decode_fgdc_geologic_code("|<yqs"), "PzPxyqs")
        self.assertEqual(decode_fgdc_geologic_code("J^ob"), "JTrob")
        self.assertEqual(decode_fgdc_geologic_code("^*eg"), "TrIPeg")
        # SGMC_LABEL-assisted decoding (AZ mojibake, ID Triassic '_', WY/CO/NM)
        self.assertEqual(decode_fgdc_geologic_code("?Â¬", sgmc_label="MZPZ;0"), "MzPz")
        self.assertEqual(decode_fgdc_geologic_code("M?", sgmc_label="MCA;0"), "MC")
        self.assertEqual(decode_fgdc_geologic_code("?c", sgmc_label="TRc;0"), "Trc")
        self.assertEqual(decode_fgdc_geologic_code("T_Psd", sgmc_label="TRPsd;0"), "TrPsd")
        self.assertEqual(decode_fgdc_geologic_code("JT_sv", sgmc_label="JTRsv;0"), "JTrsv")
        self.assertEqual(decode_fgdc_geologic_code("PP_s", sgmc_label="PPAs;0"), "PIPs")
        self.assertEqual(decode_fgdc_geologic_code("J@n", sgmc_label="JTRn;0"), "JTrn")
        self.assertEqual(decode_fgdc_geologic_code("!W", sgmc_label="PRW;0"), "pCW")
        self.assertEqual(decode_fgdc_geologic_code("P&M", sgmc_label="PPAM;0"), "PIPM")
        self.assertEqual(decode_fgdc_geologic_code("Twg [NONE ON MAP]"), "Twg")

        # Raw pipe-delimited SGMC ages
        self.assertEqual(clean_geology_age("Phanerozoic | Mesozoic | Jurassic"), "Jurassic")
        self.assertEqual(clean_geology_age("Phanerozoic | Mesozoic Cenozoic | Cretaceous Tertiary"), "Cretaceous–Tertiary")
        self.assertEqual(
            clean_geology_age("Phanerozoic | Mesozoic | Triassic-Early Triassic-Middle(?) Triassic-Late"),
            "Triassic",
        )
        self.assertEqual(clean_geology_age("Phanerozoic | Mesozoic | Cretaceous-Late"), "Late Cretaceous")
        self.assertEqual(
            clean_geology_age("Phanerozoic | Paleozoic | Carboniferous Pennsylvanian Permian"),
            "Pennsylvanian–Permian",
        )
        self.assertEqual(
            clean_geology_age("Phanerozoic | Cenozoic | Quaternary | Pleistocene [Upper Wisconsin]"),
            "Pleistocene",
        )
        self.assertEqual(clean_geology_age("Proterozoic | Paleoproterozoic"), "Paleoproterozoic")

        # Unit-code age inference & generalize fallback
        self.assertEqual(infer_age_from_unit_code("Msp"), "Mississippian")
        self.assertEqual(infer_age_from_unit_code("Qgdy"), "Quaternary")
        self.assertEqual(infer_age_from_unit_code("MDmt"), "Mississippian–Devonian")
        self.assertEqual(infer_age_from_unit_code("Yms"), "Mesoproterozoic")
        self.assertEqual(clean_generalize_unit_name("Metamorphic and Sedimentary, undifferentiated"), "Metamorphic & Sedimentary Rocks")

    def test_state_extra_arcgis_configs_and_filters(self):
        # Verify authoritative endpoints & server-side filters
        self.assertIn("name <> ''", STATE_EXTRA_ARCGIS["az"]["az_asld_mineral_leases"]["where"])
        self.assertEqual(STATE_EXTRA_ARCGIS["id"]["id_idl_endowment"]["where"], "OWNERTYPE = 'Beneficiary: IDL Endowment'")
        self.assertEqual(STATE_EXTRA_ARCGIS["ut"]["ut_sitla_mineral_own"]["where"], "otherown = 1")
        self.assertTrue(STATE_EXTRA_ARCGIS["nm"]["nm_slo_active_leases"]["url"].endswith("/MapServer/1"))
        self.assertIn("Salt Water Disposal", STATE_EXTRA_ARCGIS["nm"]["nm_slo_active_leases"]["where"])
        self.assertTrue(STATE_EXTRA_ARCGIS["ak"]["ak_dnr_mineral_orders"]["url"].endswith("/FeatureServer/1"))

        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            poly_a = mapping(box(-112.5, 34.0, -112.4, 34.1))
            poly_b = mapping(box(-112.3, 34.0, -112.2, 34.1))
            st_geom = box(-115.0, 31.0, -109.0, 37.0)
            st_prep = prep(st_geom)

            # AZ: blank-name unleased tract must be excluded; named lease kept + indexed as STATE_MINERAL_LEASE
            az_l = tdir / "az_leases.geojsonl"
            az_l.write_text(
                json.dumps({"type": "Feature", "geometry": poly_a, "properties": {"name": "", "openstatus": ">", "acres": 640}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": poly_b, "properties": {"name": "011-098925-00", "accountname": "Asarco LLC", "township": 16, "townshipdirection": "S", "range": 12, "rangedirection": "E", "section": 36, "legaldescription": "None", "acres": 40}}) + "\n",
                encoding="utf-8",
            )
            res_az = build_state_extra_features(
                "az", {"az_asld_mineral_leases": az_l}, st_prep,
                [], [], None, [], [], None, [], [], None, [], [], None, state_geom=st_geom,
            )
            self.assertEqual(res_az["active_state_lease_count"], 1)
            self.assertEqual(res_az["leases"][0]["properties"]["agreementNo"], "011-098925-00")
            self.assertEqual(res_az["leases"][0]["properties"]["plssLegal"], "T16S R12E Sec 36")
            self.assertEqual(res_az["search_rows"][0][2], "STATE_MINERAL_LEASE")

            # UT: otherown=0 excluded, float PLSS cleaned, search kind = STATE_MINERAL_LEASE
            ut_own = tdir / "ut_own.geojsonl"
            ut_own.write_text(
                json.dumps({"type": "Feature", "geometry": poly_a, "properties": {"otherown": 0, "trscombo": "T43.0S R12.0W Section 32.0SL", "minownacres": 40}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": poly_b, "properties": {"otherown": 1, "trscombo": "T43.0S R12.0W Section 32.0SL", "legalown": "E2", "minownacres": 80}}) + "\n",
                encoding="utf-8",
            )
            ut_con = tdir / "ut_con.geojsonl"
            ut_con.write_text(
                json.dumps({"type": "Feature", "geometry": poly_b, "properties": {"label": "ML 851", "customer_name": "Utah Mining Co", "app_descr": "METALLIFEROUS", "lseacres": 80}}) + "\n",
                encoding="utf-8",
            )
            res_ut = build_state_extra_features(
                "ut", {"ut_sitla_mineral_own": ut_own, "ut_sitla_mineral_contracts": ut_con}, st_prep,
                [], [], None, [], [], None, [], [], None, [], [], None, state_geom=st_geom,
            )
            self.assertEqual(res_ut["state_trust_count"], 1)
            self.assertEqual(res_ut["leases"][0]["properties"]["plssLegal"], "T43S R12W Sec 32 E2")
            self.assertEqual(res_ut["search_rows"][0][2], "STATE_MINERAL_LEASE")

            # NM: Salt Water Disposal & Water excluded; General Mining kept
            nm_l = tdir / "nm_leases.geojsonl"
            nm_l.write_text(
                json.dumps({"type": "Feature", "geometry": poly_a, "properties": {"UNIQUEKEY": "SW001", "LEASE_TYPE": "Salt Water Disposal", "OGRID_NAM": "Midstream", "LSE_ACRG": 5}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": poly_a, "properties": {"UNIQUEKEY": "W001", "LEASE_TYPE": "Water", "OGRID_NAM": "Water Co", "LSE_ACRG": 5}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": poly_b, "properties": {"UNIQUEKEY": "GM001", "LEASE_TYPE": "General Mining", "OGRID_NAM": "Copper Corp", "LSE_ACRG": 160}}) + "\n",
                encoding="utf-8",
            )
            res_nm = build_state_extra_features(
                "nm", {"nm_slo_active_leases": nm_l}, st_prep,
                [], [], None, [], [], None, [], [], None, [], [], None, state_geom=st_geom,
            )
            self.assertEqual(res_nm["active_state_lease_count"], 1)
            self.assertIn("General Mining", res_nm["leases"][0]["properties"]["title"])

            # ID: Other State Agency excluded; IDL Endowment kept
            id_o = tdir / "id_own.geojsonl"
            id_o.write_text(
                json.dumps({"type": "Feature", "geometry": poly_a, "properties": {"OWNERTYPE": "Beneficiary: Other State Agency", "PARCELID": "P1", "GISACRES": 40}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": poly_b, "properties": {"OWNERTYPE": "Beneficiary: IDL Endowment", "PARCELID": "P2", "GISACRES": 160}}) + "\n",
                encoding="utf-8",
            )
            res_id = build_state_extra_features(
                "id", {"id_idl_endowment": id_o}, st_prep,
                [], [], None, [], [], None, [], [], None, [], [], None, state_geom=st_geom,
            )
            self.assertEqual(res_id["state_trust_count"], 1)
            self.assertEqual(res_id["leases"][0]["properties"]["tractId"], "P2")

            # AK: Mineral Order polygons kept, polylines rejected; AK geology LEGEND clean ASCII & antimeridian clipped
            ak_geom = box(-179.5, 51.0, -129.5, 71.6)
            ak_prep = prep(ak_geom)
            ak_ord = tdir / "ak_orders.geojsonl"
            ak_ord.write_text(
                json.dumps({"type": "Feature", "geometry": mapping(LineString([(-150.0, 64.0), (-149.5, 64.5)])), "properties": {"CASE_ID": "MCO 1", "LANDSTATUS": "CL"}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": mapping(box(-150.0, 64.0, -149.8, 64.2)), "properties": {"CASE_ID": "MCO 2", "LANDSTATUS": "CL"}}) + "\n",
                encoding="utf-8",
            )
            res_ak = build_state_extra_features(
                "ak", {"ak_dnr_mineral_orders": ak_ord}, ak_prep,
                [], [], None, [], [], None, [], [], None, [], [], None, state_geom=ak_geom,
            )
            self.assertEqual(len(res_ak["extra_withdrawals"]), 1)
            self.assertEqual(res_ak["extra_withdrawals"][0]["properties"]["serialNo"], "MCO 2")

            ak_geo = tdir / "ak_geo.geojsonl"
            ak_geo.write_text(
                # Eastern Hemisphere Aleutian polygon (+173° E) MUST BE DROPPED
                json.dumps({"type": "Feature", "geometry": mapping(box(172.8, 52.7, 173.4, 53.0)), "properties": {"STATE_LABEL": "Qal", "STATE_UNITNAME": "Alluvium", "AGE_RANGE": "Quaternary", "LEGEND": "Qal - Alluvium"}}) + "\n"
                # Western Hemisphere FGDC glyph polygon -> clean ASCII from LEGEND
                + json.dumps({"type": "Feature", "geometry": mapping(box(-163.0, 68.0, -162.8, 68.2)), "properties": {"STATE_LABEL": "^*eg", "STATE_UNITNAME": "Etivluk Group", "AGE_RANGE": "Triassic to Pennsylvanian", "LEGEND": "TrIPeg - Etivluk Group chert and shale"}}) + "\n",
                encoding="utf-8",
            )
            ak_feats, _, _ = load_ak_usgs_geology(ak_geo, ak_prep, state_geom=ak_geom)
            self.assertEqual(len(ak_feats), 1)
            self.assertEqual(ak_feats[0]["properties"]["unitCode"], "TrIPeg")
            self.assertLess(ak_feats[0]["geometry"].bounds[2], 0.0)

    def test_subtract_active_leases_from_trust_and_emit_ordering(self):
        # Trust tract 1 fully covered by active lease -> dropped; trust tract 2 half covered -> geometrically subtracted
        trust1 = {"type": "Feature", "geometry": box(-112.0, 34.0, -111.9, 34.1), "properties": {"leaseStatus": "AVAILABLE_STATE_TRUST", "acres": 100.0}}
        trust2 = {"type": "Feature", "geometry": box(-111.8, 34.0, -111.6, 34.1), "properties": {"leaseStatus": "AVAILABLE_STATE_TRUST", "acres": 200.0}}
        active_ops = {"type": "Feature", "geometry": box(-111.5, 34.0, -111.4, 34.1), "properties": {"leaseStatus": "ACTIVE_OPS", "acres": 40.0}}
        active1 = {"type": "Feature", "geometry": box(-112.0, 34.0, -111.9, 34.1), "properties": {"leaseStatus": "ACTIVE_LEASE", "acres": 100.0}}
        active2 = {"type": "Feature", "geometry": box(-111.8, 34.0, -111.7, 34.1), "properties": {"leaseStatus": "ACTIVE_LEASE", "acres": 100.0}}

        # Deliberately pass active leases/ops BEFORE trust to verify output ordering
        out = subtract_active_leases_from_trust([active1, active_ops, trust1, trust2, active2])
        statuses = [f["properties"]["leaseStatus"] for f in out]
        # AVAILABLE_STATE_TRUST MUST come before ACTIVE_OPS and ACTIVE_LEASE
        self.assertEqual(statuses, ["AVAILABLE_STATE_TRUST", "ACTIVE_OPS", "ACTIVE_LEASE", "ACTIVE_LEASE"])
        remaining_trust = out[0]
        # Zero area overlap with any active lease
        self.assertAlmostEqual(remaining_trust["geometry"].intersection(active2["geometry"]).area, 0.0, places=9)
        self.assertAlmostEqual(remaining_trust["properties"]["acres"], 100.0, places=1)

    def test_clip_geom_to_state_fixes_sd_leak_and_ak_antimeridian(self):
        sd_box = box(-104.06, 42.48, -96.44, 45.95)
        sd_prep = prep(sd_box)
        # Claim leaking 7 degrees west into WY/ID (MT105826879 repro)
        leaking_claim = box(-111.38, 44.0, -103.8, 44.2)
        clipped = clip_geom_to_state(leaking_claim, sd_box, sd_prep)
        self.assertIsNotNone(clipped)
        self.assertGreaterEqual(clipped.bounds[0], -104.061)
        self.assertLessEqual(clipped.bounds[2], -96.439)

        # AK antimeridian clip
        ak_box = box(-179.5, 51.0, -129.5, 71.6)
        ak_prep = prep(ak_box)
        self.assertIsNone(clip_geom_to_state(box(173.0, 52.8, 173.5, 53.0), ak_box, ak_prep, is_ak=True))
        west_edge = clip_geom_to_state(box(-179.9, 51.5, -179.1, 52.0), ak_box, ak_prep, is_ak=True)
        self.assertIsNotNone(west_edge)
        self.assertGreaterEqual(west_edge.bounds[0], -179.501)
        self.assertLess(west_edge.bounds[2], 0.0)

    def test_enrich_polygon_boundary_distance_singular_plural_and_critical_metals(self):
        # Wide polygon (~6 miles wide along lon) with 1 assay 0.35 mi east of its eastern boundary (~3.3 mi from centroid!)
        poly = box(-112.10, 46.00, -112.00, 46.05)
        rep = poly.representative_point()
        assay_pt = Point(-111.993, 46.025)
        assay_rec = {
            "metrics": {
                "cr_pct": 1.25,
                "ni_pct": 0.45,
                "li_ppm": 320.0,
                "w_ppm": 180.0,
            }
        }
        enrich = enrich_polygon_with_spatial_geology(
            poly, rep,
            [assay_pt], [assay_rec], STRtree([assay_pt]),
            [], [], None,
            [], [], None,
            [], [], None,
        )
        self.assertEqual(enrich["assayCount1Mi"], 1)
        self.assertEqual(enrich["assayCountIn"], 0)
        # Boundary distance must be <= 1.0 mi (NOT ~3.3 mi from centroid!)
        self.assertLessEqual(enrich["nearestAssayMi"], 1.0)
        # Singular "1 USGS assay" (NOT "1 USGS assays")
        self.assertIn("Within 1 mi (1 USGS assay):", enrich["assaySummary"])
        # Critical metals baked onto claim polygon
        self.assertAlmostEqual(enrich["crMaxPct"], 1.25, places=4)
        self.assertAlmostEqual(enrich["niMaxPct"], 0.45, places=4)
        self.assertAlmostEqual(enrich["liMaxPpm"], 320.0, places=2)
        self.assertAlmostEqual(enrich["wMaxPpm"], 180.0, places=2)

    def test_50_state_generalization_registry_routing_and_ak_antimeridian_guard(self):
        self.assertEqual(len(STATE_FIPS), 50)
        self.assertEqual(STATE_FIPS["mt"], "30")
        self.assertEqual(STATE_FIPS["ak"], "02")
        self.assertEqual(STATE_FIPS["nv"], "32")
        self.assertEqual(BLM_OFFICE_BY_STATE["sd"], "MT")
        self.assertEqual(BLM_OFFICE_BY_STATE["wa"], "OR")
        self.assertEqual(BLM_OFFICE_BY_STATE["nv"], "NV")
        self.assertEqual(BLM_OFFICE_BY_STATE["ak"], "AK")

        ak_bbox = safe_query_bbox_for_state("ak", None)
        self.assertEqual(ak_bbox, (-179.5, 51.0, -129.5, 71.6))
        self.assertLess(ak_bbox[0], ak_bbox[2])
        self.assertLess(ak_bbox[2], 0.0)

        self.assertEqual(classify_sgmc_generalize("Igneous, intrusive", "", "", ""), "IGNEOUS_INTRUSIVE")
        self.assertEqual(classify_sgmc_generalize("Igneous, volcanic", "", "", ""), "IGNEOUS_VOLCANIC")
        self.assertEqual(classify_sgmc_generalize("Unconsolidated, alluvium", "", "", ""), "ALLUVIAL_PLACER")
        self.assertEqual(classify_sgmc_generalize("Metamorphic, undifferentiated", "", "", ""), "METAMORPHIC")

        b_id, k_id = manifest_r2_target_for_state("id")
        self.assertEqual((b_id, k_id), ("outland-id-packs", "manifest.json"))
        b_ak, k_ak = manifest_r2_target_for_state("ak")
        self.assertEqual((b_ak, k_ak), ("outland-35state-staging", "states/ak/manifest.dropin.json"))
        b_ca, k_ca = manifest_r2_target_for_state("ca")
        self.assertEqual((b_ca, k_ca), ("outland-35state-staging", "states/ca/manifest.dropin.json"))

        self.assertEqual(len(parse_state_list("wave1")), 6)
        self.assertEqual(len(parse_state_list("wave2")), 6)
        self.assertEqual(len(parse_state_list("west")), 12)
        self.assertEqual(len(parse_state_list("all50")), 50)

    def test_write_prospect_search_and_assay_db_has_fts_prefix_kind_index_and_no_zero_cols(self):
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "mt_geology_mining_search.db"
            search_rows = [
                ("Montreal Star (MT102155340)", "Active BLM Lode Claim • T4N R7W Sec 3", "MINING_CLAIM", 46.1234, -112.4567),
                ("Butte Mining District", "Montana Hard Rock Mining District", "MINING_DISTRICT", 46.0130, -112.5348),
                ("UT SITLA Lease ML 851", "Active UT SITLA Lease", "STATE_MINERAL_LEASE", 38.5123, -110.9876),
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
                    "metrics": {"au_ppm": 3.5, "cu_pct": 1.25, "cr_pct": 0.000004, "ni_pct": 0.000002},
                    "summary": "Au 3.50 ppm (0.10 oz/t) • Cu 1.25%",
                }
            ]
            res = write_prospect_search_and_assay_db(db_path, search_rows, assays)
            self.assertTrue(res["readOnlyVerified"])
            self.assertEqual(res["geochem_assay_rows"], 1)
            self.assertEqual(res["search_place_rows"], 3)

            conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
            try:
                # Verify FTS5 prefix='2 3' DDL & idx_places_kind index
                fts_sql = conn.execute(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name='places_fts'"
                ).fetchone()[0]
                self.assertIn("prefix='2 3'", fts_sql)
                idx_names = {
                    r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='index'").fetchall()
                }
                self.assertIn("idx_places_kind", idx_names)
                self.assertIn("idx_geochem_lat_lon", idx_names)

                hits = conn.execute("SELECT title, kind FROM places_fts WHERE places_fts MATCH 'montreal*'").fetchall()
                self.assertEqual(len(hits), 1)
                self.assertEqual(hits[0][1], "MINING_CLAIM")

                # Verify trace cr_pct/ni_pct are NEVER truncated to exact 0.0
                geochem = conn.execute(
                    "SELECT lab_id, au_ppm, cu_pct, cr_pct, ni_pct FROM geochem_assays WHERE lat BETWEEN 46.1 AND 46.2"
                ).fetchall()
                self.assertEqual(len(geochem), 1)
                self.assertEqual(geochem[0][0], "MT_LAB_1")
                self.assertAlmostEqual(geochem[0][1], 3.5, places=4)
                self.assertAlmostEqual(geochem[0][2], 1.25, places=4)
                self.assertGreater(geochem[0][3], 0.0)
                self.assertGreater(geochem[0][4], 0.0)
            finally:
                conn.close()

    def test_cluster_blm_and_ak_claims_clip_and_index_all_rows(self):
        with tempfile.TemporaryDirectory() as td:
            tdir = Path(td)
            # BLM claim leaking outside SD border must be clipped strictly to SD
            sd_geom = box(-104.06, 42.48, -96.44, 45.95)
            sd_prep = prep(sd_geom)
            blm_path = tdir / "blm.geojsonl"
            blm_path.write_text(
                json.dumps({
                    "type": "Feature",
                    "geometry": mapping(box(-111.38, 44.0, -103.90, 44.1)),
                    "properties": {
                        "CSE_NAME": "VCC 22",
                        "CSE_NR": "MT105826879",
                        "BLM_PROD": "LODE CLAIM",
                        "CSE_META": "SD 07 0050N 0010E 012 A None",
                        "RCRD_ACRS": 20.66,
                    },
                }) + "\n",
                encoding="utf-8",
            )
            clusters, srows = cluster_blm_claims(blm_path, "ACTIVE", sd_prep, state_geom=sd_geom)
            self.assertEqual(len(clusters), 1)
            self.assertGreaterEqual(clusters[0]["geom"].bounds[0], -104.061)
            self.assertEqual(clusters[0]["plssLegal"], "T5N R1E Sec 12")
            self.assertNotIn("None", clusters[0]["plssLegal"])
            self.assertEqual(len(srows), 1)

            # AK DNR state claims: verify no 25k truncation cap in source & clean indexing of R77 (ADL 744609)
            ak_geom = box(-179.5, 51.0, -129.5, 71.6)
            ak_prep = prep(ak_geom)
            ak_path = tdir / "ak_claims.geojsonl"
            ak_path.write_text(
                json.dumps({
                    "type": "Feature",
                    "geometry": mapping(box(-150.40, 65.97, -150.38, 65.99)),
                    "properties": {
                        "CLAIM_NAME": "R77",
                        "CASE_ID": "ADL 744609",
                        "CSTMRNM": "Placer Gold LLC",
                        "RFRNCMTRSC": "F015N012W10",
                        "TOT_ACRES": 40.0,
                    },
                }) + "\n",
                encoding="utf-8",
            )
            ak_clusters, ak_rows = cluster_ak_state_claims(ak_path, ak_prep, state_geom=ak_geom)
            self.assertEqual(ak_clusters[0]["claimCount"], 1)
            self.assertEqual(len(ak_rows), 1)
            self.assertEqual(ak_rows[0][0], "R77 (ADL 744609)")
            self.assertEqual(ak_rows[0][2], "MINING_CLAIM")

    def test_is_true_locatable_mineral_withdrawal_excludes_pending_bloated_and_non_locatable(self):
        # 1. UT Lisbon Valley false positive: UTUT105861977 (Pending 164.7k ac BLM Misc / cancelled Bears Ears swap)
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "UTUT105861977",
            "LEG_CSE_NR": "UTU    096094",
            "CSE_NAME": None,
            "CSE_DISP": "Pending",
            "CSE_TYPE_NR": "231170",
            "SEG_MIN": "ALL MINERALS",
            "SEG_SUR": "SURFACE ESTATE CLOSED",
            "BLM_PROD": "BLM MISCELLANEOUS WITHDRAWAL",
            "RCRD_ACRS": 164748.708,
            "QLTY": "15",
            "Shape__Area": 0.07245708125939199,
        }))

        # 2. MT Elkhorn false positive: MTMT106244299 (MTM 001171 bloated 4.7x whole-section Freeform RENDER placeholder)
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMT106244299",
            "LEG_CSE_NR": "MTM    001171",
            "CSE_NAME": None,
            "CSE_DISP": "Authorized",
            "CSE_TYPE_NR": "232113",
            "SEG_MIN": "LOCATABLE MINERALS",
            "SEG_SUR": "NONE",
            "BLM_PROD": "FOREST SERVICE NATIONAL FORESTS WITHDRAWAL",
            "RCRD_ACRS": 1791.32,
            "QLTY": "15: Map to entire section Freeform (RENDER)\n, 7 intersecting parts",
            "Shape__Area": 0.003976367843449104,
        }))

        # 3. Non-locatable statutory classes: Oil Shale (EO 5327), Power Site (30 U.S.C. 621), FERC hydro
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "UTUT106051016",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "LEASEABLE MINERALS,LOCATABLE MINERALS",
            "BLM_PROD": "OIL SHALE WITHDRAWAL",
            "RCRD_ACRS": 1.0,
            "Shape__Area": 1.319365239231279,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMT106007916",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "LOCATABLE MINERALS",
            "BLM_PROD": "POWER SITE CLASSIFICATION WITHDRAWAL",
            "RCRD_ACRS": 26168.0,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMT105910120",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "LOCATABLE MINERALS",
            "BLM_PROD": "FEDERAL ENERGY REGULATORY COMMISSION WITHDRAWAL",
            "CSE_NAME": "GIBSON DAM HYDRO",
            "RCRD_ACRS": 68.5,
            "QLTY": "15: Only township found , Map to entire section Freeform (RENDER)",
            "Shape__Area": 0.0076,
        }))

        # 4. Genuine hardrock closures MUST remain True: Cooke City PLO, Rocky Mtn Front, Pending Canyonlands NP
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMT106207567",
            "LEG_CSE_NR": "MTM    092256",
            "CSE_NAME": None,
            "CSE_DISP": "Authorized",
            "CSE_TYPE_NR": "232170",
            "SEG_MIN": "ALL MINERALS",
            "SEG_SUR": "SURFACE ESTATE CLOSED",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "RCRD_ACRS": 26223.0,
            "QLTY": "15: Map to entire FRSTDIVNO",
            "Shape__Area": 0.013050676781530246,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "MTMT106129586",
            "LEG_CSE_NR": "MTM    097291",
            "CSE_NAME": "RKY MTN FRONT LEGIS",
            "CSE_DISP": "Authorized",
            "SEG_MIN": "ALL MINERALS",
            "BLM_PROD": "BLM MONTANA ROCKY MOUNTAIN FRONT WITHDRAWAL",
            "RCRD_ACRS": 1.0,
            "QLTY": "15: Map to entire section Freeform (RENDER)",
            "Shape__Area": 0.29,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "UTUT106237915",
            "CSE_NAME": "CANYONLANDS NATL PK",
            "CSE_DISP": "Pending",
            "SEG_MIN": "ALL MINERALS",
            "BLM_PROD": "NATIONAL PARKS WITHDRAWAL",
            "RCRD_ACRS": 337258.0,
        }))

    def test_load_nps_statutory_withdrawals_clips_cross_border_parks_and_filters_types(self):
        with tempfile.TemporaryDirectory() as td:
            nps_path = Path(td) / "nps_park_boundaries.geojsonl"
            mt_geom = box(-116.06, 45.00, -104.03, 49.01)
            mt_prep = prep(mt_geom)
            # Cross-border Yellowstone NP spanning WY (44.1..45.0) + MT strip (45.0..45.10)
            yell_poly = mapping(box(-111.10, 44.10, -109.80, 45.10))
            libi_poly = mapping(box(-107.45, 45.55, -107.40, 45.58))
            trail_poly = mapping(box(-114.00, 46.00, -113.50, 46.50))
            nps_path.write_text(
                json.dumps({
                    "type": "Feature",
                    "geometry": yell_poly,
                    "properties": {
                        "UNIT_CODE": "YELL",
                        "UNIT_NAME": "Yellowstone National Park",
                        "UNIT_TYPE": "National Parks",
                        "STATE": "ID-MT-WY",
                        "Status": "Official",
                    },
                }) + "\n"
                + json.dumps({
                    "type": "Feature",
                    "geometry": libi_poly,
                    "properties": {
                        "UNIT_CODE": "LIBI",
                        "UNIT_NAME": "Little Bighorn Battlefield National Monument",
                        "UNIT_TYPE": "National Monuments",
                        "STATE": "MT",
                        "Status": "Official",
                    },
                }) + "\n"
                + json.dumps({
                    "type": "Feature",
                    "geometry": trail_poly,
                    "properties": {
                        "UNIT_CODE": "CDT",
                        "UNIT_NAME": "Continental Divide National Scenic Trail",
                        "UNIT_TYPE": "National Scenic Trails",
                        "STATE": "MT",
                        "Status": "Official",
                    },
                }) + "\n",
                encoding="utf-8",
            )
            feats = load_nps_statutory_withdrawals(nps_path, mt_geom, mt_prep)
            self.assertEqual(len(feats), 2)
            by_code = {f["properties"]["serialNo"]: f for f in feats}
            self.assertIn("NPS-YELL", by_code)
            self.assertIn("NPS-LIBI", by_code)
            yell = by_code["NPS-YELL"]
            # Must cover Yellowstone NP inside Montana (45.018, -110.71) and be clipped strictly to >= 45.00 N
            self.assertTrue(yell["geometry"].contains(Point(-110.71, 45.018)))
            self.assertGreaterEqual(yell["geometry"].bounds[1], 44.999)
            self.assertEqual(yell["properties"]["status"], "WITHDRAWN")
            self.assertEqual(yell["properties"]["prodType"], "National Park")
            self.assertEqual(yell["properties"]["source"], "NPS Unit Boundaries")
            self.assertGreater(yell["properties"]["acres"], 1000.0)
            self.assertEqual(by_code["NPS-LIBI"]["properties"]["prodType"], "National Monument")

    def test_backfill_geology_with_sgmc_fills_quad_holes_without_overlapping_mbmg(self):
        # MBMG 1:100k stops sharply at -113.00 deg (leaving Bannack 45.161, -112.997 uncovered)
        mbmg_poly = box(-113.50, 45.00, -113.00, 45.50)
        mbmg_props = {
            "unitCode": "Qal",
            "unitName": "Alluvium",
            "age": "Quaternary",
            "lithology": "Alluvial gravel",
            "lithClass": "ALLUVIAL_PLACER",
            "source": "MBMG 1:100k",
        }
        mbmg_feats = [{"type": "Feature", "geometry": mbmg_poly, "properties": mbmg_props}]

        # SGMC covers both sides of -113.00 deg seam + a separate uncovered Troy quad
        sgmc_seam = {
            "type": "Feature",
            "geometry": box(-113.20, 45.10, -112.80, 45.30),
            "properties": {
                "unitCode": "Ts",
                "unitName": "Tertiary sedimentary rocks, undifferentiated",
                "age": "Tertiary",
                "lithology": "medium-grained mixed clastic",
                "lithClass": "SEDIMENTARY",
                "source": "USGS SGMC",
            },
        }
        sgmc_covered = {
            "type": "Feature",
            "geometry": box(-113.40, 45.10, -113.10, 45.30),
            "properties": {
                "unitCode": "Qal",
                "unitName": "Alluvium",
                "age": "Quaternary",
                "lithology": "Alluvium",
                "lithClass": "ALLUVIAL_PLACER",
                "source": "USGS SGMC",
            },
        }
        sgmc_troy = {
            "type": "Feature",
            "geometry": box(-116.00, 48.20, -115.60, 48.35),
            "properties": {
                "unitCode": "Yr",
                "unitName": "Revett Formation",
                "age": "Mesoproterozoic",
                "lithology": "Quartzite",
                "lithClass": "METAMORPHIC",
                "source": "USGS SGMC",
            },
        }

        merged, geoms, props, added = backfill_geology_with_sgmc(
            mbmg_feats, [mbmg_poly], [mbmg_props], [sgmc_seam, sgmc_covered, sgmc_troy]
        )
        # 1 original MBMG + 2 SGMC (seam clipped to east of -113.00 + Troy full; fully covered dropped)
        self.assertEqual(added, 2)
        self.assertEqual(len(merged), 3)
        self.assertEqual(props[0]["source"], "MBMG 1:100k")
        # Backfilled seam polygon must cover Bannack (-112.997, 45.161) and have ZERO overlap with MBMG
        sgmc_out = [f for f in merged if f["properties"]["source"] == "USGS SGMC"]
        bannack_hits = [f for f in sgmc_out if f["geometry"].contains(Point(-112.997, 45.161))]
        self.assertEqual(len(bannack_hits), 1)
        self.assertEqual(bannack_hits[0]["properties"]["unitCode"], "Ts")
        self.assertAlmostEqual(bannack_hits[0]["geometry"].intersection(mbmg_poly).area, 0.0, places=9)
        # Troy & Cabinet Mtns must be covered by clean decoded SGMC
        troy_hits = [f for f in sgmc_out if f["geometry"].contains(Point(-115.88, 48.27))]
        self.assertEqual(len(troy_hits), 1)
        self.assertEqual(troy_hits[0]["properties"]["unitCode"], "Yr")
        self.assertEqual(clean_generalize_unit_name("Metamorphic, sedimentary clastic"), "Metasedimentary Rocks")

    def test_is_true_locatable_mineral_withdrawal_502_western_defects_and_active_closures(self):
        # 1. Expired non-statutory FLPMA `Interim` segregations MUST BE EXCLUDED
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVNV105892456",
            "LEG_CSE_NR": "NVN    093666",
            "CSE_DISP": "Interim",
            "BLM_PROD": "BLM MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 2797399.0,
            "Shape__Area": 1.96,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "CACA106254166",
            "CSE_DISP": "Interim",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 44575.0,
            "Shape__Area": 0.0237,
        }))

        # 2. Dissolved 1985 NWF Lawsuit injunction (Lujan v. NWF, 1990) MUST BE EXCLUDED
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "CACA106069648",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "NATIONAL WILDLIFE FEDERATION LAWSUIT WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 67471.376,
            "Shape__Area": 0.0281,
        }))

        # 3. Historic revoked WWII Military & superseded NPS Monument `Status Record` (`0 ac`) MUST BE EXCLUDED
        for nr, prod in (
            ("NVN   0040230", "DEPARTMENT OF NAVY WITHDRAWAL"),
            ("NVN   0054515  01", "DEPARTMENT OF DEFENSE MISCELLANEOUS WITHDRAWAL"),
            ("NMNM   052335  03", "DEPARTMENT OF ARMY WITHDRAWAL"),
            ("NVN   0051741", "NATIONAL PARKS SERVICE NATIONAL MONUMENT WITHDRAWAL"),
            ("CACAAA 161336", "NATIONAL PARKS SERVICE NATIONAL MONUMENT WITHDRAWAL"),
            ("CALA  0102641", "DEPARTMENT OF NAVY WITHDRAWAL"),
        ):
            self.assertFalse(is_true_locatable_mineral_withdrawal({
                "CSE_NR": nr,
                "CSE_DISP": "Status Record",
                "BLM_PROD": prod,
                "SEG_MIN": None,
                "RCRD_ACRS": None,
            }), f"Expected historic Status Record {nr} ({prod}) to be False")

        # 4. Bloated non-statutory MLRS placeholders (OR Bohemia 2900x, CO Alma 3.9x, CO Park Creek 425x, CO Weminuche 1.9x)
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "OROR105925480",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 0.22,
            "QLTY": "8.3: Map to entire section Freeform (RENDER)",
            "Shape__Area": 0.000287,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "COCO106213733",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 666.0,
            "QLTY": "8.3: aliquot 36 sections retrieved",
            "Shape__Area": 0.001179,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "COCO106142991",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 100.0,
            "QLTY": "15: 1 intersecting parts",
            "Shape__Area": 0.01934,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "COCO105947773",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 808.98,
            "QLTY": "8.3: Map to entire section Freeform (RENDER)",
            "Shape__Area": 0.0007014,
        }))
        self.assertFalse(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "OROR106142445",
            "CSE_DISP": "Pending",
            "BLM_PROD": "FOREST SERVICE MISCELLANEOUS WITHDRAWAL",
            "SEG_MIN": "LOCATABLE MINERALS",
            "RCRD_ACRS": 82829.35,
        }))

        # 5. Active Military Ranges, active PLOs (PLO 7737, PLO 7424, Cooke City), Sheldon NWR MUST BE KEPT
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVNV105990184",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "DEPARTMENT OF AIR FORCE WITHDRAWAL",
            "SEG_MIN": "ALL MINERALS,LOCATABLE MINERALS",
            "RCRD_ACRS": 3032031.2,
            "Shape__Area": 1.252,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVNV106236331",
            "CSE_DISP": "Interim",
            "BLM_PROD": "DEPARTMENT OF AIR FORCE WITHDRAWAL",
            "CSE_NAME": "NELLIS AFB",
            "SEG_MIN": "ALL MINERALS",
            "RCRD_ACRS": 301507.0,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVNV105996999",
            "CSE_DISP": "Authorized",
            "BLM_PROD": "BLM SPECIAL DESIGNATION WITHDRAWAL",
            "SEG_MIN": "ALL MINERALS",
            "RCRD_ACRS": 1029907.8,
            "Shape__Area": 0.4018,
        }))
        self.assertTrue(is_true_locatable_mineral_withdrawal({
            "CSE_NR": "NVN   0051742",
            "CSE_DISP": "Status Record",
            "BLM_PROD": "FISH AND WILDLIFE SERVICE NATIONAL REFUGE SYSTEM WITHDRAWAL",
            "SEG_MIN": None,
        }))

    def test_load_padus_statutory_withdrawals_keeps_wa_nm_np_and_excludes_wsa_and_dups(self):
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "padus.geojsonl"
            st_geom = box(-125.0, 35.0, -104.0, 49.0)
            st_prep = prep(st_geom)
            p.write_text(
                json.dumps({"type": "Feature", "geometry": mapping(box(-122.25, 46.15, -122.10, 46.25)), "properties": {"Unit_Nm": "Mount St. Helens National Volcanic Monument", "Des_Tp": "NM", "Mang_Name": "USFS"}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": mapping(box(-109.70, 43.00, -109.50, 43.10)), "properties": {"Unit_Nm": "Bridger Wilderness", "Des_Tp": "WA", "Mang_Name": "USFS"}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": mapping(box(-110.00, 37.50, -109.70, 37.70)), "properties": {"Unit_Nm": "Bears Ears National Monument", "Des_Tp": "NM", "Mang_Name": "BLM"}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": mapping(box(-115.60, 40.40, -115.40, 40.60)), "properties": {"Unit_Nm": "Open WSA", "Des_Tp": "WSA", "Mang_Name": "BLM"}}) + "\n"
                + json.dumps({"type": "Feature", "geometry": mapping(box(-111.00, 44.40, -110.50, 44.80)), "properties": {"Unit_Nm": "Yellowstone National Park", "Des_Tp": "NP", "Mang_Name": "NPS"}}) + "\n",
                encoding="utf-8",
            )
            feats = load_padus_statutory_withdrawals(p, st_geom, st_prep, skip_nps_names={"Yellowstone National Park"})
            # Keeps Mount St. Helens NVM, Bridger Wilderness, Bears Ears NM; skips open WSA & duplicate NPS YELL
            self.assertEqual(len(feats), 3)
            by_name = {f["properties"]["caseName"]: f["properties"] for f in feats}
            self.assertEqual(by_name["Mount St. Helens National Volcanic Monument"]["prodType"], "National Volcanic Monument")
            self.assertEqual(by_name["Mount St. Helens National Volcanic Monument"]["source"], "USGS PAD-US (USFS)")
            self.assertEqual(by_name["Bridger Wilderness"]["prodType"], "Wilderness Area")
            self.assertEqual(by_name["Bears Ears National Monument"]["source"], "USGS PAD-US (BLM)")


if __name__ == "__main__":
    unittest.main()
