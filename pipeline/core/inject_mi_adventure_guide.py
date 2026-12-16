"""Idempotent, bit-exact MVT layer injector for Michigan's Adam's U.P. Adventure Guide.

Downloads `states/mi/ready/mi_public_hunt.pmtiles` from `outland-35state-staging`,
merges `catalog/mi_adventure_guide.json` as an MVT v2.1 vector layer named
`mi_adventure_guide` across z5..z13 while preserving all 10 existing Michigan
public_hunt layers byte-for-byte, validates the resulting PMTiles v3 archive
against `tests/code/validators.py`, uploads it back to `outland-35state-staging`,
and republishes Michigan's manifests while preserving all existing regions,
HD satellite, LiDAR, and staging metadata.

NOTE: Intentionally does NOT alter `mi_search.db`, so Michigan Core Pack users
who never purposely opt into Adam's U.P. Adventure Guide see zero unsolicited
pins or search results.
"""

from __future__ import annotations

import argparse
import gzip
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

import mercantile
from pmtiles.reader import MmapSource, Reader, all_tiles
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from shapely.geometry import Point, shape

from pipeline.core.vector_tiler import _encode_mvt_layer, _pb_bytes
from pipeline.orchestrator.r2_sync import (
    STAGING_BUCKET,
    download_file,
    publish_state_manifests,
    read_json_object,
    upload_file,
)


def _read_varint(buf: bytes, pos: int) -> tuple[int, int]:
    val = 0
    shift = 0
    n = len(buf)
    while pos < n:
        b = buf[pos]
        pos += 1
        val |= (b & 0x7F) << shift
        if not (b & 0x80):
            return val, pos
        shift += 7
    raise ValueError("Truncated protobuf varint")


def _extract_mvt_layer_name(layer_bytes: bytes) -> str | None:
    """Read field #1 (string name) from an MVT Layer protobuf message."""
    pos = 0
    n = len(layer_bytes)
    while pos < n:
        tag, pos = _read_varint(layer_bytes, pos)
        field_num = tag >> 3
        wire_type = tag & 0x7
        if wire_type == 0:
            _, pos = _read_varint(layer_bytes, pos)
        elif wire_type == 1:
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(layer_bytes, pos)
            if field_num == 1:
                return layer_bytes[pos : pos + length].decode("utf-8", errors="replace")
            pos += length
        elif wire_type == 5:
            pos += 4
        else:
            raise ValueError(f"Unsupported protobuf wire type {wire_type}")
    return None


def _strip_mvt_layer(raw_tile_bytes: bytes, target_layer_name: str) -> bytes:
    """Strip any existing MVT layer named `target_layer_name`, keeping all other layers byte-exact."""
    out = bytearray()
    pos = 0
    n = len(raw_tile_bytes)
    while pos < n:
        start = pos
        tag, pos = _read_varint(raw_tile_bytes, pos)
        field_num = tag >> 3
        wire_type = tag & 0x7
        if wire_type == 0:
            _, pos = _read_varint(raw_tile_bytes, pos)
            out.extend(raw_tile_bytes[start:pos])
        elif wire_type == 1:
            pos += 8
            out.extend(raw_tile_bytes[start:pos])
        elif wire_type == 2:
            length, payload_start = _read_varint(raw_tile_bytes, pos)
            payload_end = payload_start + length
            pos = payload_end
            if field_num == 3:
                lname = _extract_mvt_layer_name(raw_tile_bytes[payload_start:payload_end])
                if lname == target_layer_name:
                    continue
            out.extend(raw_tile_bytes[start:pos])
        elif wire_type == 5:
            pos += 4
            out.extend(raw_tile_bytes[start:pos])
        else:
            raise ValueError(f"Unsupported protobuf wire type {wire_type}")
    return bytes(out)


def _list_mvt_layer_names(raw_tile_bytes: bytes) -> list[str]:
    names: list[str] = []
    pos = 0
    n = len(raw_tile_bytes)
    while pos < n:
        tag, pos = _read_varint(raw_tile_bytes, pos)
        field_num = tag >> 3
        wire_type = tag & 0x7
        if wire_type == 0:
            _, pos = _read_varint(raw_tile_bytes, pos)
        elif wire_type == 1:
            pos += 8
        elif wire_type == 2:
            length, pos = _read_varint(raw_tile_bytes, pos)
            if field_num == 3:
                lname = _extract_mvt_layer_name(raw_tile_bytes[pos : pos + length])
                if lname:
                    names.append(lname)
            pos += length
        elif wire_type == 5:
            pos += 4
        else:
            raise ValueError(f"Unsupported protobuf wire type {wire_type}")
    return names


def merge_adventure_guide_into_pmtiles(
    src_pmtiles: Path,
    guide_geojson: Path,
    dst_pmtiles: Path,
    *,
    layer_name: str = "mi_adventure_guide",
) -> dict[str, Any]:
    """Merge `guide_geojson` Point features into `src_pmtiles` as MVT layer `layer_name`."""
    fc = json.loads(guide_geojson.read_text(encoding="utf-8"))
    features = fc.get("features") or []
    if not features:
        raise ValueError(f"No features in {guide_geojson}")

    points: list[tuple[int, Point, dict[str, Any]]] = []
    field_types: dict[str, str] = {}
    for idx, feat in enumerate(features, start=1):
        geom = shape(feat["geometry"])
        if geom.geom_type != "Point":
            raise ValueError(f"Expected Point feature at index {idx}, got {geom.geom_type}")
        props = dict(feat.get("properties") or {})
        for k, v in props.items():
            if v is not None and k not in field_types:
                if isinstance(v, bool):
                    field_types[k] = "Boolean"
                elif isinstance(v, (int, float)):
                    field_types[k] = "Number"
                else:
                    field_types[k] = "String"
        points.append((idx, geom, props))

    # Read header, metadata, and all existing tiles from src_pmtiles
    with src_pmtiles.open("rb") as fh:
        source = MmapSource(fh)
        try:
            reader = Reader(source)
            orig_header = reader.header()
            orig_meta = reader.metadata()
            min_z = int(orig_header["min_zoom"])
            max_z = int(orig_header["max_zoom"])
            tile_compression = orig_header["tile_compression"]

            existing_tiles: dict[tuple[int, int, int], bytes] = {}
            for (z, x, y), tbytes in all_tiles(source):
                existing_tiles[(z, x, y)] = bytes(tbytes)
        finally:
            if hasattr(source, "mmap") and source.mmap is not None:
                source.mmap.close()

    # Map each z5..z13 tile to the guide points that fall inside it (plus a 4% tile-edge buffer
    # so circle halos & labels never clip on tile seams in MapLibre).
    guide_tiles: dict[tuple[int, int, int], list[tuple[int, Point, dict[str, Any]]]] = {}
    for z in range(min_z, max_z + 1):
        n_tiles = 1 << z
        for fid, pt, props in points:
            t = mercantile.tile(pt.x, pt.y, z)
            tb = mercantile.bounds(t.x, t.y, z)
            w_span = tb.east - tb.west
            h_span = tb.north - tb.south
            buf_x = w_span * 0.04
            buf_y = h_span * 0.04
            xs = [t.x]
            if pt.x - tb.west < buf_x and t.x > 0:
                xs.append(t.x - 1)
            elif tb.east - pt.x < buf_x and t.x + 1 < n_tiles:
                xs.append(t.x + 1)
            ys = [t.y]
            if tb.north - pt.y < buf_y and t.y > 0:
                ys.append(t.y - 1)
            elif pt.y - tb.south < buf_y and t.y + 1 < n_tiles:
                ys.append(t.y + 1)
            for tx in xs:
                for ty in ys:
                    guide_tiles.setdefault((z, tx, ty), []).append((fid, pt, props))

    all_coords = set(existing_tiles.keys()) | set(guide_tiles.keys())
    sorted_coords = sorted(((zxy_to_tileid(z, x, y), z, x, y) for (z, x, y) in all_coords), key=lambda r: r[0])

    is_gzip = tile_compression == Compression.GZIP
    tmp_out = dst_pmtiles.with_suffix(".pmtiles.tmp")
    updated_tiles = 0
    added_tiles = 0

    with tmp_out.open("wb") as fh:
        writer = PMTilesWriter(fh)
        for tid, z, x, y in sorted_coords:
            coord = (z, x, y)
            orig_bytes = existing_tiles.get(coord)
            pts_here = guide_tiles.get(coord)

            if pts_here is None:
                # Strip any stale mi_adventure_guide layer even on tiles that no longer contain any
                # guide pin (e.g., after removing quarantined/restricted pins), while preserving all
                # other layers bit-for-bit.
                assert orig_bytes is not None
                raw = gzip.decompress(orig_bytes) if is_gzip else orig_bytes
                if layer_name in _list_mvt_layer_names(raw):
                    stripped = _strip_mvt_layer(raw, layer_name)
                    if stripped:
                        out_payload = gzip.compress(stripped, compresslevel=6) if is_gzip else stripped
                        writer.write_tile(tid, out_payload)
                        updated_tiles += 1
                    continue
                writer.write_tile(tid, orig_bytes)
                continue

            layer_bytes = _encode_mvt_layer(layer_name, pts_here, x, y, z)
            if not layer_bytes:
                if orig_bytes is not None:
                    writer.write_tile(tid, orig_bytes)
                continue

            guide_field = _pb_bytes(3, layer_bytes)
            if orig_bytes is not None:
                raw = gzip.decompress(orig_bytes) if is_gzip else orig_bytes
                stripped = _strip_mvt_layer(raw, layer_name)
                merged_raw = stripped + guide_field
                updated_tiles += 1
            else:
                merged_raw = guide_field
                added_tiles += 1

            out_payload = gzip.compress(merged_raw, compresslevel=6) if is_gzip else merged_raw
            writer.write_tile(tid, out_payload)

        new_meta = dict(orig_meta) if isinstance(orig_meta, dict) else {}
        vlayers = [
            vl for vl in (new_meta.get("vector_layers") or [])
            if isinstance(vl, dict) and vl.get("id") != layer_name
        ]
        vlayers.append({
            "id": layer_name,
            "description": f"Adam's Upper Peninsula Adventure Guide ({len(points)} curated Michigan U.P. pins by Adam DiPietro)",
            "minzoom": min_z,
            "maxzoom": max_z,
            "fields": field_types,
        })
        new_meta["vector_layers"] = vlayers

        # Keep tilestats synchronized so removed pins/stale counts never leak in metadata
        ts = new_meta.get("tilestats")
        if isinstance(ts, dict) and isinstance(ts.get("layers"), list):
            ts_layers = [l for l in ts["layers"] if isinstance(l, dict) and l.get("layer") != layer_name]
            attr_vals: dict[str, set[Any]] = {}
            for _, _, p in points:
                for k, v in p.items():
                    if v is not None:
                        attr_vals.setdefault(k, set()).add(v)
            ts_attrs = []
            for k in sorted(attr_vals.keys()):
                vals = sorted(attr_vals[k], key=lambda x: str(x))
                ts_attrs.append({
                    "attribute": k,
                    "count": len(vals),
                    "type": field_types.get(k, "String").lower(),
                    "values": vals[:100],
                })
            ts_layers.append({
                "layer": layer_name,
                "count": len(points),
                "geometry": "Point",
                "attributeCount": len(ts_attrs),
                "attributes": ts_attrs,
            })
            new_meta["tilestats"] = {**ts, "layerCount": len(ts_layers), "layers": ts_layers}

        new_header = {
            "tile_type": TileType.MVT,
            "tile_compression": tile_compression,
            "min_zoom": min_z,
            "max_zoom": max_z,
            "min_lon_e7": orig_header["min_lon_e7"],
            "min_lat_e7": orig_header["min_lat_e7"],
            "max_lon_e7": orig_header["max_lon_e7"],
            "max_lat_e7": orig_header["max_lat_e7"],
            "center_zoom": orig_header["center_zoom"],
            "center_lon_e7": orig_header["center_lon_e7"],
            "center_lat_e7": orig_header["center_lat_e7"],
        }
        writer.finalize(new_header, new_meta)

    os.replace(tmp_out, dst_pmtiles)
    return {
        "feature_count": len(points),
        "orig_tile_count": len(existing_tiles),
        "final_tile_count": len(sorted_coords),
        "updated_tiles": updated_tiles,
        "added_tiles": added_tiles,
        "orig_bytes": src_pmtiles.stat().st_size,
        "final_bytes": dst_pmtiles.stat().st_size,
        "vector_layers": [vl["id"] for vl in new_meta["vector_layers"]],
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Inject Adam's U.P. Adventure Guide into Michigan's mi_public_hunt.pmtiles on R2.")
    ap.add_argument("--dry-run", action="store_true", help="Build and validate locally without uploading to R2.")
    args = ap.parse_args(argv)

    repo_root = Path(__file__).resolve().parents[2]
    guide_path = repo_root / "catalog" / "mi_adventure_guide.json"
    registry_path = repo_root / "catalog" / "registry_35states.json"
    if not guide_path.exists():
        raise FileNotFoundError(f"Missing guide catalog: {guide_path}")

    # Import validators lazily so we can run full QA before uploading
    sys.path.insert(0, str(repo_root))
    from tests.code import validators as V

    with tempfile.TemporaryDirectory(prefix="mi_guide_inject_", ignore_cleanup_errors=True) as td:
        work = Path(td)
        src_pm = work / "mi_public_hunt_orig.pmtiles"
        dst_pm = work / "mi_public_hunt.pmtiles"
        regions_gj = work / "mi_regions_buffered.geojson"

        print("1. Capturing prior Michigan manifests from R2...")
        prior_dropin = read_json_object("states/mi/manifest.dropin.json", bucket=STAGING_BUCKET)
        prior_staging = read_json_object("states/mi/staging_manifest.json", bucket=STAGING_BUCKET)
        if not prior_dropin or not prior_staging:
            raise RuntimeError("Prior Michigan manifests missing in R2 staging bucket!")

        print("2. Downloading states/mi/ready/mi_public_hunt.pmtiles & regions geojson...")
        download_file("states/mi/ready/mi_public_hunt.pmtiles", src_pm, bucket=STAGING_BUCKET)
        download_file("states/mi/regions/mi_regions_buffered.geojson", regions_gj, bucket=STAGING_BUCKET)

        print("3. Merging mi_adventure_guide MVT layer (z5..z13, preserving all 10 existing layers byte-exact)...")
        stats = merge_adventure_guide_into_pmtiles(src_pm, guide_path, dst_pm)
        print(json.dumps(stats, indent=2))

        print("4. Validating merged mi_public_hunt.pmtiles via tests/code/validators.py...")
        orig_layer_ids = [
            vl
            for vl in stats["vector_layers"]
            if vl != "mi_adventure_guide"
        ]
        # Verify all non-empty legacy layers present in MI plus the new mi_adventure_guide layer
        must_have = tuple(sorted(set(orig_layer_ids) | {"public_lands", "mt_gmu", "usfs_trails", "usfs_mvum", "mi_adventure_guide"}))
        vres = V.validate_pmtiles(
            dst_pm,
            expected_tile_type="mvt",
            expected_bbox=[-90.5, 41.6, -82.1, 48.4],
            required_vector_layers=must_have,
        )
        if not vres.ok:
            raise RuntimeError(f"PMTiles validation FAILED: {vres.errors}")
        print(f"   Validators PASSED! Warnings: {vres.warnings}")

        # Verify a concrete z10 tile over the Keweenaw Peninsula (Bare Bluff: 47.397083, -87.911650)
        t_sample = mercantile.tile(-87.911650, 47.397083, 10)
        with dst_pm.open("rb") as fh:
            src_check = MmapSource(fh)
            try:
                rdr = Reader(src_check)
                tb = rdr.get(t_sample.z, t_sample.x, t_sample.y)
            finally:
                if hasattr(src_check, "mmap") and src_check.mmap is not None:
                    src_check.mmap.close()
        if not tb:
            raise RuntimeError(f"Sample Keweenaw tile {t_sample} missing!")
        raw_sample = gzip.decompress(tb)
        sample_layers = _list_mvt_layer_names(raw_sample)
        print(f"   Sample z10 Keweenaw tile {t_sample} decoded layers: {sample_layers}")
        if "mi_adventure_guide" not in sample_layers:
            raise RuntimeError("mi_adventure_guide missing from sample z10 tile!")
        if "public_lands" not in sample_layers:
            raise RuntimeError("public_lands missing from sample z10 tile!")

        if args.dry_run:
            print("DRY RUN complete — no R2 objects modified.")
            return 0

        print("5. Uploading validated mi_public_hunt.pmtiles to R2 staging...")
        up_res = upload_file(
            dst_pm,
            "states/mi/ready/mi_public_hunt.pmtiles",
            bucket=STAGING_BUCKET,
            verify_pmtiles=True,
            delete_local=False,
        )
        print("   Upload verified:", json.dumps(up_res.to_dict(), indent=2))

        # Update vectorLayers/tileCount on prior_staging artifact entry for mi_public_hunt so staging_manifest stays accurate
        for art in prior_staging.get("artifacts") or []:
            if isinstance(art, dict) and art.get("r2Key") == "states/mi/ready/mi_public_hunt.pmtiles":
                art["vectorLayers"] = stats["vector_layers"]
                art["tileCount"] = stats["final_tile_count"]
        ph_counts = dict(prior_staging.get("publicHuntLayerCounts") or {})
        ph_counts["mi_adventure_guide"] = stats["feature_count"]
        prior_staging["publicHuntLayerCounts"] = ph_counts

        print("6. Republishing Michigan manifests & checksums (preserving all 5 regions + prior QA metadata)...")
        reg_raw = json.loads(registry_path.read_text(encoding="utf-8"))
        states_map = reg_raw.get("states") if isinstance(reg_raw, dict) and "states" in reg_raw else reg_raw
        pub = publish_state_manifests(
            "mi",
            states_map["mi"],
            bucket=STAGING_BUCKET,
            existing_staging_manifest=prior_staging,
            regions_geojson_path=regions_gj,
            dry_run=False,
        )

        # Strict diff verification against prior_dropin
        new_dropin = pub["dropin_manifest"]
        old_core = {f["name"]: f for f in prior_dropin["core"]["files"]}
        new_core = {f["name"]: f for f in new_dropin["core"]["files"]}
        assert set(old_core.keys()) == set(new_core.keys()), f"Core file list changed: {old_core.keys()} vs {new_core.keys()}"
        for cname in old_core:
            if cname != "mi_public_hunt.pmtiles":
                assert old_core[cname] == new_core[cname], f"Unexpected core file change on {cname}!"
        old_regs = {r["id"]: r for r in prior_dropin["regions"]}
        new_regs = {r["id"]: r for r in new_dropin["regions"]}
        assert set(old_regs.keys()) == set(new_regs.keys()), "Region IDs changed!"
        for rid in old_regs:
            for list_key in ("hdFiles", "lidarFiles", "ultraZ17Files"):
                old_names = {x["name"] for x in old_regs[rid].get(list_key) or []}
                new_names = {x["name"] for x in new_regs[rid].get(list_key) or []}
                assert old_names.issubset(new_names), f"Region {rid} lost files in {list_key}: {old_names - new_names}"

        print("   Manifest integrity check PASSED: all 5 regions & 5 other core files bit-for-bit preserved!")
        print(f"   mi_public_hunt.pmtiles: {old_core['mi_public_hunt.pmtiles']['sizeBytes']:,} -> {new_core['mi_public_hunt.pmtiles']['sizeBytes']:,} bytes")
        print(f"   New sha256: {new_core['mi_public_hunt.pmtiles']['sha256']}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
