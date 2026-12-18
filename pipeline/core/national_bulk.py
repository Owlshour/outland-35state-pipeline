"""Wave 0 National Bulk Downloader, GeoParquet Normalizer, and Fast 35-State Spatial Splitter.

Downloads the verified national bulk bundle ONCE from `catalog/national_sources.json`
(`3.58 GiB` across 14 files), normalizes federal vectors into EPSG:4326 Zstd GeoParquet,
builds 2-mile buffered TIGER 2025 state clip polygons (`tiger/state_polys/{st}_buffered_2mi.geojson`)
for all 35 target states (handling Alaska antimeridian cleanly), pins OpenFreeMap planet version,
emits schema-validated `national_manifest.json`, and provides fast per-state spatial clipping.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import re
import shutil
import urllib.request
import zipfile
from pathlib import Path
from typing import Any, Callable, Iterator

import pyarrow as pa
import pyarrow.parquet as pq
import pyogrio
from shapely import force_2d, from_wkb
from shapely.geometry import MultiPolygon, Polygon, box, mapping, shape
from shapely.prepared import prep

from .config import (
    DEFAULT_MANIFEST_SCHEMA,
    DEFAULT_MIN_FREE_GB,
    STAGING_BUCKET,
    TARGET_35_STATES,
    USER_AGENT,
    assert_disk_space,
    validate_staging_target,
    validate_state_code,
)
from .download import compute_sha256, download_file_async
from .schema import (
    normalize_burn_feature,
    normalize_mvum_feature,
    normalize_public_land_feature,
    normalize_trail_feature,
    normalize_wilderness_feature,
    parse_gnis_zip_for_states,
    read_geoparquet_features,
    write_geoparquet,
)

# USPS 2-letter <-> FIPS mapping for Census TIGER 2025 state filtering
STATE_TO_FIPS: dict[str, str] = {
    "ak": "02", "al": "01", "ar": "05", "ca": "06", "ct": "09", "de": "10", "ga": "13",
    "hi": "15", "il": "17", "ks": "20", "ky": "21", "la": "22", "ma": "25", "md": "24",
    "me": "23", "mi": "26", "mn": "27", "mo": "29", "ms": "28", "nc": "37", "nd": "38",
    "ne": "31", "nh": "33", "nj": "34", "ny": "36", "ok": "40", "or": "41", "pa": "42",
    "ri": "44", "sc": "45", "tn": "47", "tx": "48", "vt": "50", "wa": "53", "wv": "54",
}
FIPS_TO_STATE: dict[str, str] = {v: k for k, v in STATE_TO_FIPS.items()}

US_BBOX_4: list[float] = [-180.0, 18.0, 180.0, 72.0]


def _utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def resolve_openfreemap_version(catalog: dict[str, Any]) -> tuple[str, str]:
    """Resolve and pin OpenFreeMap planet version (live lookup w/ catalog verified fallback)."""
    ofm_cfg = catalog["datasets"]["planet_pmtiles_extract"]["sources"]["openfreemap_planet_weekly"]
    fallback_ver = str(ofm_cfg.get("verifiedVersion") or "20261122_124456_pt")
    disc_url = ofm_cfg.get("discoveryMetadataUrl") or "https://tiles.openfreemap.org/planet"
    tmpl = ofm_cfg.get("urlTemplate") or "https://btrfs.openfreemap.com/areas/planet/{version}/tiles.pmtiles"

    try:
        req = urllib.request.Request(disc_url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=20) as resp:
            body = resp.read().decode("utf-8", errors="replace")
        m = re.search(r"([0-9]{8}_[0-9]{6}_pt)", body)
        if m:
            ver = m.group(1)
            return ver, tmpl.format(version=ver)
    except Exception:
        pass
    return fallback_ver, tmpl.format(version=fallback_ver)


def _open_vector_source_path(src_path: Path, scratch_dir: Path) -> tuple[str, Path | None]:
    """Return a GDAL/pyogrio-readable dataset path for `.gpkg`, `.shp.zip`, or `.gdb.zip`."""
    low = src_path.name.lower()
    if low.endswith(".gpkg") or low.endswith(".geojson") or low.endswith(".shp"):
        return str(src_path), None

    if low.endswith(".zip"):
        with zipfile.ZipFile(src_path, "r") as zf:
            names = zf.namelist()
            uncompressed_total = sum(info.file_size for info in zf.infolist())
        # Check for nested .gdb directory inside ZIP.
        # Large or fragmented (.freelist) FileGDBs suffer catastrophic O(N^2) zlib re-inflation
        # when OpenFileGDB seeks non-sequentially through `.gdbtable` via `/vsizip/`.
        # Extract to local NVMe scratch whenever >= 50 MB or a `.freelist` is present (and disk allows).
        gdb_dirs = sorted({
            m.group(1)
            for n in names
            if not n.startswith("__MACOSX")
            and (m := re.search(r"(.+?\.gdb)/", n, flags=re.IGNORECASE))
        })
        if gdb_dirs:
            has_freelist = any(n.lower().endswith(".freelist") for n in names)
            prefer_extract = has_freelist or src_path.stat().st_size >= 50 * 1024 * 1024
            if prefer_extract:
                try:
                    assert_disk_space(
                        scratch_dir,
                        required_extra_bytes=uncompressed_total,
                        context=f"extract {src_path.name}",
                    )
                    ex_dir = scratch_dir / f"ex_{src_path.stem}"
                    if ex_dir.exists():
                        shutil.rmtree(ex_dir, ignore_errors=True)
                    ex_dir.mkdir(parents=True, exist_ok=True)
                    with zipfile.ZipFile(src_path, "r") as zf:
                        zf.extractall(ex_dir)
                    target_gdb = ex_dir / gdb_dirs[0]
                    if not target_gdb.is_dir():
                        for p in ex_dir.rglob("*.gdb"):
                            if p.is_dir():
                                target_gdb = p
                                break
                    print(
                        f"[national_bulk] extracted {src_path.name} ({uncompressed_total / 1e6:.1f} MB) -> {target_gdb.name} (local NVMe, avoiding /vsizip/ DEFLATE seeks)",
                        flush=True,
                    )
                    return str(target_gdb), ex_dir
                except Exception as exc:
                    print(
                        f"[national_bulk] local extract skipped for {src_path.name} ({exc}); falling back to /vsizip/",
                        flush=True,
                    )
            vsi_cand = f"/vsizip/{src_path.as_posix()}/{gdb_dirs[0]}"
            try:
                if len(pyogrio.list_layers(vsi_cand)) > 0:
                    return vsi_cand, None
            except Exception:
                pass
            # Fallback to bounded temp extraction with strict disk guard
            assert_disk_space(
                scratch_dir,
                required_extra_bytes=uncompressed_total,
                context=f"extract {src_path.name}",
            )
            ex_dir = scratch_dir / f"ex_{src_path.stem}"
            if ex_dir.exists():
                shutil.rmtree(ex_dir, ignore_errors=True)
            ex_dir.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(src_path, "r") as zf:
                zf.extractall(ex_dir)
            for p in ex_dir.rglob("*.gdb"):
                if p.is_dir():
                    return str(p), ex_dir
            return str(ex_dir / gdb_dirs[0]), ex_dir

        # Check for nested .gpkg inside ZIP
        gpkgs = [n for n in names if n.lower().endswith(".gpkg")]
        if gpkgs:
            vsi_gpkg = f"/vsizip/{src_path.as_posix()}/{gpkgs[0]}"
            try:
                if len(pyogrio.list_layers(vsi_gpkg)) > 0:
                    return vsi_gpkg, None
            except Exception:
                pass
            assert_disk_space(
                scratch_dir,
                required_extra_bytes=uncompressed_total,
                context=f"extract {src_path.name}",
            )
            ex_dir = scratch_dir / f"ex_{src_path.stem}"
            ex_dir.mkdir(parents=True, exist_ok=True)
            with zipfile.ZipFile(src_path, "r") as zf:
                zf.extract(gpkgs[0], ex_dir)
            return str(ex_dir / gpkgs[0]), ex_dir

        # Shapefile ZIP -> read directly via /vsizip/ (zero extraction disk overhead!)
        shps = [n for n in names if n.lower().endswith(".shp") and not n.startswith("__MACOSX")]
        if len(shps) == 1:
            return f"/vsizip/{src_path.as_posix()}/{shps[0]}", None
        return f"/vsizip/{src_path.as_posix()}", None

    return str(src_path), None


def _is_geographic_lonlat_crs(crs_str: str | None) -> bool:
    if not crs_str:
        return True
    up = str(crs_str).upper()
    return any(tok in up for tok in ("4326", "4269", "CRS84", "WGS 84", "WGS84", "NAD83")) and (
        "PROJCS" not in up and "UTM" not in up and "LAMBERT" not in up and "ALBERS" not in up and "MERCATOR" not in up and "STATEPLANE" not in up and "TRANSVERSE" not in up
    )


def _resolve_arrow_geom_col(meta: dict[str, Any], col_names: list[str]) -> str:
    geom_col = meta.get("geometry_name") or "wkb_geometry"
    if geom_col not in col_names:
        for cand in ("wkb_geometry", "geometry", "SHAPE", "geom"):
            if cand in col_names:
                return cand
    return geom_col


def _iter_arrow_batch_features_4326(
    batch: Any,
    geom_col: str,
    transformer: Callable[[Any], Any] | None,
    batch_reprojector: Callable[[Any], Any] | None = None,
) -> Iterator[dict[str, Any]]:
    """Convert one Arrow RecordBatch or Table into EPSG:4326 GeoJSON feature dicts.

    Uses vectorized C-speed `shapely.from_wkb` + `shapely.force_2d` + `shapely.transform`
    across the entire 25k-row batch (~100x faster than per-polygon `shapely.ops.transform`
    on large projected FGDBs like Maryland, New Jersey, and Texas).
    """
    if batch.num_rows == 0:
        return
    import numpy as np
    import shapely

    col_names = batch.schema.names if hasattr(batch, "schema") else batch.column_names
    wkb_list = batch[geom_col].to_pylist()
    prop_cols = [c for c in col_names if c != geom_col]
    py_cols = {c: batch[c].to_pylist() for c in prop_cols}

    valid_idxs = [i for i, w in enumerate(wkb_list) if w]
    if not valid_idxs:
        return

    try:
        wkbs_arr = [wkb_list[i] for i in valid_idxs]
        geoms = shapely.from_wkb(wkbs_arr, on_invalid="ignore")
        geoms = shapely.force_2d(geoms)
        if batch_reprojector is not None:
            geoms = batch_reprojector(geoms)
        elif transformer is not None:
            geoms = np.array(
                [transformer(g) if (g is not None and not g.is_empty) else None for g in geoms],
                dtype=object,
            )
    except Exception:
        # Safe row-by-row fallback for malformed WKB batches
        for i in valid_idxs:
            try:
                shp = force_2d(from_wkb(wkb_list[i]))
                if shp.is_empty:
                    continue
                if transformer is not None:
                    shp = transformer(shp)
                    if shp is None or shp.is_empty:
                        continue
                props = {c: py_cols[c][i] for c in prop_cols if py_cols[c][i] is not None}
                yield {"type": "Feature", "geometry": mapping(shp), "properties": props}
            except Exception:
                continue
        return

    for idx_pos, orig_i in enumerate(valid_idxs):
        shp = geoms[idx_pos]
        if shp is None:
            continue
        try:
            if shp.is_empty:
                continue
            props = {c: py_cols[c][orig_i] for c in prop_cols if py_cols[c][orig_i] is not None}
            yield {"type": "Feature", "geometry": mapping(shp), "properties": props}
        except Exception:
            continue


def iter_vector_features_4326(
    src_path: Path,
    *,
    scratch_dir: Path,
    layer: str | None = None,
    prefer_geometry: str | None = None,
    bbox_4326: tuple[float, float, float, float] | None = None,
    columns: list[str] | None = None,
    max_features: int | None = None,
    batch_size: int = 25_000,
) -> Iterator[dict[str, Any]]:
    """Stream any OGR vector dataset (FGDB/GPKG/SHP/GeoJSON/ZIP) in bounded Arrow batches.

    Uses `pyogrio.open_arrow(..., batch_size=25_000, use_pyarrow=True)` so massive
    statewide parcel FileGDBs (WA/NY/NJ/MD/PA/TX/CA, 3M-6M polygons) stay under ~150 MiB RAM
    instead of loading the entire table + Python feature dicts into memory at once.
    """
    ds_path, cleanup_dir = _open_vector_source_path(src_path, scratch_dir)
    try:
        layers = pyogrio.list_layers(ds_path)
        if layer is None and len(layers) > 0:
            spatial = [(str(row[0]), str(row[1] or "")) for row in layers if row[1] not in (None, "None", "")]
            if prefer_geometry and spatial:
                pref_low = prefer_geometry.lower()
                matched = [nm for nm, gt in spatial if pref_low in gt.lower()]
                layer = matched[0] if matched else spatial[0][0]
            else:
                layer = spatial[0][0] if spatial else str(layers[0][0])

        info = pyogrio.read_info(ds_path, layer=layer)
        src_crs = info.get("crs")
        raw_fields = info.get("fields")
        avail_fields = [str(f) for f in raw_fields] if raw_fields is not None else []
        use_cols = None
        if columns:
            avail_map = {f.lower(): f for f in avail_fields}
            seen_lc: set[str] = set()
            matched: list[str] = []
            for c in columns:
                lc = c.lower()
                if lc in avail_map and lc not in seen_lc:
                    seen_lc.add(lc)
                    matched.append(avail_map[lc])
            use_cols = matched if matched else None

        needs_reproject = not _is_geographic_lonlat_crs(src_crs)
        read_kwargs: dict[str, Any] = {
            "layer": layer,
            "columns": use_cols,
        }
        if bbox_4326 and not needs_reproject:
            read_kwargs["bbox"] = bbox_4326

        batch_reprojector: Callable[[Any], Any] | None = None
        transformer: Callable[[Any], Any] | None = None
        if needs_reproject:
            batch_reprojector, transformer = _make_reprojectors(str(src_crs))
            if batch_reprojector is None and transformer is None:
                raise RuntimeError(
                    f"Cannot reproject {src_path.name} ({str(src_crs)[:120]}) -> EPSG:4326: "
                    "neither pyproj nor duckdb spatial could initialize a CRS reprojector"
                )
            mode = "vectorized-pyproj" if batch_reprojector is not None else "row-fallback"
            print(
                f"[national_bulk] reprojecting {src_path.name} ({str(src_crs)[:80]}) -> EPSG:4326 via {mode}",
                flush=True,
            )
        yielded = 0
        eff_batch = max(1, int(batch_size))
        if max_features is not None and max_features > 0:
            eff_batch = min(eff_batch, max_features)

        if hasattr(pyogrio, "open_arrow"):
            with pyogrio.open_arrow(
                ds_path,
                batch_size=eff_batch,
                use_pyarrow=True,
                **read_kwargs,
            ) as (meta, reader):
                geom_col = _resolve_arrow_geom_col(meta, list(reader.schema.names))
                for batch in reader:
                    for feat in _iter_arrow_batch_features_4326(batch, geom_col, transformer, batch_reprojector):
                        yield feat
                        yielded += 1
                        if max_features is not None and yielded >= max_features:
                            return
        else:
            # Chunked read_arrow fallback if running on an older pyogrio without open_arrow
            offset = 0
            while True:
                remaining = (max_features - yielded) if (max_features is not None and max_features > 0) else eff_batch
                if remaining <= 0:
                    return
                chunk_limit = min(eff_batch, remaining)
                chunk_kwargs = {**read_kwargs, "skip_features": offset, "max_features": chunk_limit}
                meta, arrow_tbl = pyogrio.read_arrow(ds_path, **chunk_kwargs)
                if arrow_tbl.num_rows == 0:
                    return
                geom_col = _resolve_arrow_geom_col(meta, list(arrow_tbl.column_names))
                for feat in _iter_arrow_batch_features_4326(arrow_tbl, geom_col, transformer, batch_reprojector):
                    yield feat
                    yielded += 1
                    if max_features is not None and yielded >= max_features:
                        return
                offset += arrow_tbl.num_rows
                if arrow_tbl.num_rows < chunk_limit:
                    return
    finally:
        if cleanup_dir and cleanup_dir.exists():
            shutil.rmtree(cleanup_dir, ignore_errors=True)


def read_vector_features_4326(
    src_path: Path,
    *,
    scratch_dir: Path,
    layer: str | None = None,
    prefer_geometry: str | None = None,
    bbox_4326: tuple[float, float, float, float] | None = None,
    columns: list[str] | None = None,
    max_features: int | None = None,
) -> list[dict[str, Any]]:
    """Read any OGR vector dataset (FGDB/GPKG/SHP/GeoJSON/ZIP) reprojected to EPSG:4326 via pyogrio."""
    return list(
        iter_vector_features_4326(
            src_path,
            scratch_dir=scratch_dir,
            layer=layer,
            prefer_geometry=prefer_geometry,
            bbox_4326=bbox_4326,
            columns=columns,
            max_features=max_features,
        )
    )


def _make_batch_reprojector(src_crs_str: str) -> Callable[[Any], Any] | None:
    """Create a vectorized C-speed Shapely+pyproj batch reprojector (`src_crs_str` -> EPSG:4326)."""
    batch_fn, _ = _make_reprojectors(src_crs_str)
    return batch_fn


def _make_reprojectors(
    src_crs_str: str,
) -> tuple[Callable[[Any], Any] | None, Callable[[Any], Any] | None]:
    """Return `(batch_reprojector, row_reprojector)` sharing one `pyproj.Transformer`.

    Keeping `row_reprojector` populated alongside `batch_reprojector` ensures that
    if a batch ever falls back to row-by-row processing, geometries are still
    reprojected to EPSG:4326 instead of being emitted in source meters/feet.
    """
    try:
        import numpy as np
        import pyproj
        import shapely
        from shapely.ops import transform as shp_transform

        try:
            crs_obj = pyproj.CRS.from_user_input(src_crs_str)
        except Exception:
            crs_obj = pyproj.CRS.from_wkt(src_crs_str)
        tr = pyproj.Transformer.from_crs(crs_obj, "EPSG:4326", always_xy=True)
        if hasattr(shapely, "transform"):
            def _vec_xy(xy: np.ndarray) -> np.ndarray:
                if xy.size == 0:
                    return xy
                x, y = tr.transform(xy[:, 0], xy[:, 1])
                return np.column_stack((x, y))

            return (
                (lambda geoms: shapely.transform(geoms, _vec_xy)),
                (lambda g: shapely.transform(g, _vec_xy)),
            )
        return None, (lambda g: shp_transform(tr.transform, g))
    except Exception:
        return None, _make_reprojector(src_crs_str)


def _make_reprojector(src_crs_str: str) -> Callable[[Any], Any]:
    """Create a Shapely geometry reprojector from `src_crs_str` -> EPSG:4326 (pyproj or DuckDB Spatial).

    Fails closed with `RuntimeError` if neither backend can construct a valid CRS
    transformer, preventing projected meters/feet from ever being emitted as EPSG:4326.
    """
    pyproj_err: Exception | None = None
    try:
        import pyproj
        from shapely.ops import transform as shp_transform

        try:
            crs_obj = pyproj.CRS.from_user_input(src_crs_str)
        except Exception:
            crs_obj = pyproj.CRS.from_wkt(src_crs_str)
        tr = pyproj.Transformer.from_crs(crs_obj, "EPSG:4326", always_xy=True)
        return lambda g: shp_transform(tr.transform, g)
    except Exception as exc:
        pyproj_err = exc

    # Fallback via DuckDB Spatial ST_Transform
    duckdb_err: Exception | None = None
    try:
        import duckdb

        con = duckdb.connect(":memory:")
        con.execute("INSTALL spatial; LOAD spatial;")
        # Eagerly validate CRS string so invalid/unsupported projections fail immediately
        probe = con.execute(
            "SELECT ST_AsWKB(ST_Transform(ST_Point(0, 0), ?, 'EPSG:4326', always_xy := true))",
            [src_crs_str],
        ).fetchone()
        if not probe or not probe[0]:
            raise RuntimeError("DuckDB ST_Transform returned empty geometry during CRS validation")

        def _duck_tr(g):
            row = con.execute(
                "SELECT ST_AsWKB(ST_Transform(ST_GeomFromWKB(?), ?, 'EPSG:4326', always_xy := true))",
                [g.wkb, src_crs_str],
            ).fetchone()
            if not row or not row[0]:
                raise RuntimeError(
                    f"DuckDB ST_Transform returned empty geometry reprojecting {src_crs_str[:120]!r} -> EPSG:4326"
                )
            return from_wkb(bytes(row[0]))

        return _duck_tr
    except Exception as exc:
        duckdb_err = exc

    raise RuntimeError(
        f"Cannot reproject non-EPSG:4326 CRS {src_crs_str[:120]!r} -> EPSG:4326: "
        f"neither pyproj ({type(pyproj_err).__name__}: {pyproj_err}) nor "
        f"duckdb spatial ({type(duckdb_err).__name__}: {duckdb_err}) could initialize a reprojector."
    ) from duckdb_err


def _split_ak_antimeridian_polygon(geom) -> dict[str, Any]:
    """Ensure Alaska polygon rings stay strictly within [-180, 180] with no antimeridian wrap lines."""
    west_box = box(-179.99, 51.0, -129.9, 71.6)
    east_box = box(172.0, 51.0, 179.99, 55.5)
    parts: list[Polygon] = []
    for clip_b in (west_box, east_box):
        inter = geom.intersection(clip_b)
        if inter.is_empty:
            continue
        if inter.geom_type == "Polygon":
            parts.append(inter)
        elif inter.geom_type == "MultiPolygon":
            parts.extend(inter.geoms)
    if not parts:
        return mapping(geom)
    return mapping(MultiPolygon(parts) if len(parts) > 1 else parts[0])


def build_state_buffered_polygons(
    cb_state_zip: Path,
    out_polys_dir: Path,
    *,
    scratch_dir: Path,
    buffer_deg: float = 0.032,  # ~2 miles at mid-latitudes
) -> dict[str, Path]:
    """Generate 2-mile buffered GeoJSON clip polygons (UTF-8 no BOM) for all 35 target states."""
    out_polys_dir.mkdir(parents=True, exist_ok=True)
    feats = read_vector_features_4326(cb_state_zip, scratch_dir=scratch_dir)
    written: dict[str, Path] = {}

    for f in feats:
        p = f.get("properties") or {}
        stusps = str(p.get("STUSPS") or p.get("STATE_ABBR") or "").strip().lower()
        if not stusps:
            fp = str(p.get("STATEFP") or "").strip().zfill(2)
            stusps = FIPS_TO_STATE.get(fp, "")
        if stusps not in TARGET_35_STATES:
            continue

        shp = shape(f["geometry"])
        if not shp.is_valid:
            shp = shp.buffer(0)
        # Buffer by ~2 miles (~0.032 deg) and simplify slightly for compact `pmtiles extract --region`
        buffered = shp.buffer(buffer_deg).simplify(0.002, preserve_topology=True)
        if stusps == "ak":
            geom_json = _split_ak_antimeridian_polygon(buffered)
        else:
            geom_json = mapping(buffered)

        b = shape(geom_json).bounds
        fc = {
            "type": "FeatureCollection",
            "features": [
                {
                    "type": "Feature",
                    "properties": {
                        "stateCode": stusps,
                        "kind": "buffered_2mi",
                        "bbox": [round(b[0], 5), round(b[1], 5), round(b[2], 5), round(b[3], 5)],
                    },
                    "geometry": geom_json,
                }
            ],
        }
        out_path = out_polys_dir / f"{stusps}_buffered_2mi.geojson"
        # UTF-8 without BOM (strictly required by `go-pmtiles --region`)
        out_path.write_text(json.dumps(fc, separators=(",", ":")), encoding="utf-8")
        written[stusps] = out_path
    return written


def _artifact_record(
    *,
    artifact_id: str,
    r2_key: str,
    local_path: Path,
    fmt: str,
    layer_type: str,
    provider: str,
    source_type: str,
    urls: list[str],
    license_str: str,
    bbox: list[float] | None = None,
    feature_count: int | None = None,
    dataset_version: str | None = None,
    verified_r2: bool = False,
) -> dict[str, Any]:
    validate_staging_target(STAGING_BUCKET, r2_key)
    sz = local_path.stat().st_size
    sha = compute_sha256(local_path)
    now = _utc_now_iso()
    return {
        "artifactId": artifact_id,
        "stateCode": "national",
        "regionId": None,
        "blockKey": None,
        "layerType": layer_type,
        "format": fmt,
        "dropInReady": False,
        "r2Bucket": STAGING_BUCKET,
        "r2Key": r2_key,
        "filename": local_path.name,
        "sizeBytes": sz,
        "sha256": sha,
        "bbox": bbox or US_BBOX_4,
        "crs": "EPSG:4326",
        "verticalDatum": None,
        "zoomRange": None,
        "tileCount": None,
        "featureCount": feature_count,
        "vectorLayers": None,
        "rasterStats": None,
        "elevationStats": None,
        "pmtilesVerified": None,
        "provenance": {
            "provider": provider,
            "sourceType": source_type,
            "urls": urls,
            "license": license_str,
            "datasetVersion": dataset_version,
            "fetchedAtUtc": now,
            "notes": None,
        },
        "verificationStatus": "verified_r2" if verified_r2 else "verified_local",
        "verifiedAtUtc": now,
        "createdAtUtc": now,
    }


def _maybe_upload_national(local_path: Path, r2_key: str, upload_r2: bool, delete_local: bool = False) -> bool:
    if not upload_r2:
        return False
    validate_staging_target(STAGING_BUCKET, r2_key)
    from pipeline.orchestrator import r2_sync

    r2_sync.upload_file(local_path, r2_key, verify_pmtiles=False, delete_local=delete_local)
    return True


async def fetch_national_async(
    catalog_path: Path,
    work_dir: Path,
    out_dir: Path,
    *,
    only: set[str] | None = None,
    upload_r2: bool = False,
    cleanup_raw: bool = True,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    resume: bool = True,
    dry_run: bool = False,
    include_combined_padus: bool = False,
) -> dict[str, Any]:
    """Download & normalize Wave 0 national bulk bundle -> `out_dir/` + `national_manifest.json`."""
    catalog = json.loads(Path(catalog_path).read_text(encoding="utf-8"))
    ds = catalog["datasets"]
    work_dir = Path(work_dir)
    out_dir = Path(out_dir)
    work_dir.mkdir(parents=True, exist_ok=True)
    out_dir.mkdir(parents=True, exist_ok=True)
    assert_disk_space(out_dir, min_free_gb=min_free_gb, context="fetch-national preflight")

    groups = only or {"tiger", "gnis", "openfreemap", "padus", "usfws", "wilderness", "usfs", "nifc", "blm"}
    ofm_ver, ofm_url = resolve_openfreemap_version(catalog)

    if dry_run:
        plan = {
            "dryRun": True,
            "groups": sorted(groups),
            "openFreeMapPinnedVersion": ofm_ver,
            "openFreeMapUrl": ofm_url,
            "outDir": str(out_dir),
            "r2Bucket": STAGING_BUCKET,
            "r2Prefix": "national/",
        }
        return plan

    artifacts: list[dict[str, Any]] = []
    raw_dir = work_dir / "national_raw"
    raw_dir.mkdir(parents=True, exist_ok=True)

    # 1. OpenFreeMap pinned version metadata
    if "openfreemap" in groups:
        ofm_path = out_dir / "openfreemap" / "us_ofm_version.json"
        ofm_path.parent.mkdir(parents=True, exist_ok=True)
        ofm_path.write_text(
            json.dumps(
                {
                    "pinnedVersion": ofm_ver,
                    "tilesUrl": ofm_url,
                    "tileSchema": "OpenMapTiles 3.16.0",
                    "pinnedAtUtc": _utc_now_iso(),
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        r2_key = "national/openfreemap/us_ofm_version.json"
        up = _maybe_upload_national(ofm_path, r2_key, upload_r2)
        artifacts.append(
            _artifact_record(
                artifact_id="national_ofm_version",
                r2_key=r2_key,
                local_path=ofm_path,
                fmt="json",
                layer_type="national_bulk",
                provider="openfreemap",
                source_type="pmtiles_range_extract",
                urls=[ofm_url],
                license_str="ODbL/OpenFreeMap",
                dataset_version=ofm_ver,
                verified_r2=up,
            )
        )

    # 2. Census TIGER/Line 2025 states + counties + CB 500k + 35-state 2-mile clip polygons
    if "tiger" in groups:
        tiger_files = ds["census_tiger_boundaries"]["files"]
        tiger_dir = out_dir / "tiger"
        tiger_dir.mkdir(parents=True, exist_ok=True)
        for key, fname, art_id in [
            ("cb_2025_states_500k", "cb_2025_us_state_500k.zip", "national_cb_2025_states_500k"),
            ("tiger_2025_states", "tl_2025_us_state.zip", "national_tiger_2025_states"),
            ("tiger_2025_counties", "tl_2025_us_county.zip", "national_tiger_2025_counties"),
        ]:
            url = tiger_files[key]["url"]
            dest = tiger_dir / fname
            await download_file_async(url, dest, min_free_gb=min_free_gb)
            r2_key = f"national/tiger/{fname}"
            up = _maybe_upload_national(dest, r2_key, upload_r2)
            artifacts.append(
                _artifact_record(
                    artifact_id=art_id,
                    r2_key=r2_key,
                    local_path=dest,
                    fmt="shapefile_zip",
                    layer_type="national_bulk",
                    provider="census_tiger",
                    source_type="bulk_shp_zip",
                    urls=[url],
                    license_str="US Federal Public Domain",
                    dataset_version="2025",
                    verified_r2=up,
                )
            )
        polys_dir = tiger_dir / "state_polys"
        state_polys = build_state_buffered_polygons(
            tiger_dir / "cb_2025_us_state_500k.zip",
            polys_dir,
            scratch_dir=work_dir,
        )
        for st, ppath in sorted(state_polys.items()):
            r2_key = f"national/tiger/state_polys/{ppath.name}"
            up = _maybe_upload_national(ppath, r2_key, upload_r2)
            artifacts.append(
                _artifact_record(
                    artifact_id=f"national_state_poly_{st}",
                    r2_key=r2_key,
                    local_path=ppath,
                    fmt="geojson",
                    layer_type="regions_geojson",
                    provider="census_tiger",
                    source_type="bulk_shp_zip",
                    urls=[tiger_files["cb_2025_states_500k"]["url"]],
                    license_str="US Federal Public Domain",
                    dataset_version="2025",
                    feature_count=1,
                    verified_r2=up,
                )
            )

    # 3. USGS GNIS Domestic Names -> normalized national parquet (partitioned/filterable by state_alpha)
    if "gnis" in groups:
        gnis_url = ds["usgs_gnis_names"]["files"]["domestic_names_allstates_text"]["url"]
        gnis_zip = raw_dir / "DomesticNames_AllStates_Text.zip"
        gnis_out = out_dir / "gnis" / "gnis_domestic_names.parquet"
        gnis_out.parent.mkdir(parents=True, exist_ok=True)
        if not (resume and gnis_out.exists() and gnis_out.stat().st_size > 10_000):
            await download_file_async(gnis_url, gnis_zip, min_free_gb=min_free_gb)
            target_upper = {s.upper() for s in TARGET_35_STATES}
            rows = parse_gnis_zip_for_states(gnis_zip, target_states_upper=target_upper)
            tbl = pa.table(
                {
                    "state_alpha": pa.array([r["state_alpha"] for r in rows], type=pa.string()),
                    "title": pa.array([r["title"] for r in rows], type=pa.string()),
                    "subtitle": pa.array([r["subtitle"] for r in rows], type=pa.string()),
                    "kind": pa.array([r["kind"] for r in rows], type=pa.string()),
                    "lat": pa.array([r["lat"] for r in rows], type=pa.float64()),
                    "lon": pa.array([r["lon"] for r in rows], type=pa.float64()),
                }
            )
            pq.write_table(tbl, gnis_out, compression="zstd")
            if cleanup_raw:
                gnis_zip.unlink(missing_ok=True)
        gnis_rows = pq.ParquetFile(gnis_out).metadata.num_rows
        r2_key = "national/gnis/gnis_domestic_names.parquet"
        up = _maybe_upload_national(gnis_out, r2_key, upload_r2)
        artifacts.append(
            _artifact_record(
                artifact_id="national_gnis_domestic_names",
                r2_key=r2_key,
                local_path=gnis_out,
                fmt="geoparquet",
                layer_type="national_bulk",
                provider="usgs_gnis",
                source_type="bulk_text_zip",
                urls=[gnis_url],
                license_str="US Federal Public Domain",
                feature_count=gnis_rows,
                verified_r2=up,
            )
        )

    # 4. PAD-US 4.1 GeoParquet (fee primary + optional combined)
    if "padus" in groups:
        pad_files = ds["pad_us"]["files"]
        pad_dir = out_dir / "padus"
        pad_dir.mkdir(parents=True, exist_ok=True)
        pad_targets = [("fee_parquet", "padus_4_1_fee.parquet", "national_padus_4_1_fee")]
        if include_combined_padus:
            pad_targets.append(("combined_parquet", "padus_4_1_combined.parquet", "national_padus_4_1_combined"))
        for k, fname, art_id in pad_targets:
            url = pad_files[k]["url"]
            dest = pad_dir / fname
            await download_file_async(url, dest, connections=8, min_free_gb=min_free_gb)
            cnt = pq.ParquetFile(dest).metadata.num_rows
            r2_key = f"national/padus/{fname}"
            up = _maybe_upload_national(dest, r2_key, upload_r2)
            artifacts.append(
                _artifact_record(
                    artifact_id=art_id,
                    r2_key=r2_key,
                    local_path=dest,
                    fmt="geoparquet",
                    layer_type="national_bulk",
                    provider="usgs_padus_4_1",
                    source_type="bulk_geoparquet",
                    urls=[url],
                    license_str="US Federal Public Domain",
                    dataset_version="4.1",
                    feature_count=cnt,
                    verified_r2=up,
                )
            )

    # 5. NWPS All-4-Agency Wilderness + USFWS NWR Boundaries
    if "wilderness" in groups:
        w_url = ds["usfws_and_wilderness"]["files"]["nwps_wilderness_all_agencies_shp"]["url"]
        w_zip = raw_dir / "Wilderness_Areas.zip"
        w_out = out_dir / "usfws" / "nwps_wilderness.parquet"
        w_out.parent.mkdir(parents=True, exist_ok=True)
        if not (resume and w_out.exists() and w_out.stat().st_size > 4096):
            await download_file_async(w_url, w_zip, min_free_gb=min_free_gb)
            raw_feats = read_vector_features_4326(w_zip, scratch_dir=work_dir)
            norm = [nf for f in raw_feats if (nf := normalize_wilderness_feature(f)) is not None]
            write_geoparquet(
                norm,
                w_out,
                columns_schema=[("wildernessname", pa.string()), ("gis_acres", pa.float64())],
            )
            if cleanup_raw:
                w_zip.unlink(missing_ok=True)
        cnt = pq.ParquetFile(w_out).metadata.num_rows
        r2_key = "national/usfws/nwps_wilderness.parquet"
        up = _maybe_upload_national(w_out, r2_key, upload_r2)
        artifacts.append(
            _artifact_record(
                artifact_id="national_nwps_wilderness",
                r2_key=r2_key,
                local_path=w_out,
                fmt="geoparquet",
                layer_type="national_bulk",
                provider="nwps_wilderness_connect",
                source_type="bulk_shp_zip",
                urls=[w_url],
                license_str="US Federal Public Domain",
                feature_count=cnt,
                verified_r2=up,
            )
        )

    if "usfws" in groups:
        fws_url = ds["usfws_and_wilderness"]["files"]["usfws_nwr_boundaries_gpkg"]["url"]
        fws_out = out_dir / "usfws" / "fws_nwr.gpkg"
        fws_out.parent.mkdir(parents=True, exist_ok=True)
        await download_file_async(fws_url, fws_out, accept_ranges=False, min_free_gb=min_free_gb)
        r2_key = "national/usfws/fws_nwr.gpkg"
        up = _maybe_upload_national(fws_out, r2_key, upload_r2)
        artifacts.append(
            _artifact_record(
                artifact_id="national_usfws_nwr",
                r2_key=r2_key,
                local_path=fws_out,
                fmt="geopackage",
                layer_type="national_bulk",
                provider="usfws_nwr",
                source_type="bulk_gpkg",
                urls=[fws_url],
                license_str="US Federal Public Domain",
                verified_r2=up,
            )
        )

    # 6. USFS EDW National Trails, MVUM Roads, MVUM Trails, Admin Forests
    if "usfs" in groups:
        usfs_files = ds["usfs_edw"]["files"]
        usfs_dir = out_dir / "usfs"
        usfs_dir.mkdir(parents=True, exist_ok=True)
        mvum_col_schema = [
            ("roadId", pa.string()),
            ("roadName", pa.string()),
            ("designation", pa.string()),
            ("routeType", pa.string()),
            ("vehicleClass", pa.string()),
            ("allowedVehicles", pa.string()),
            ("seasonal", pa.bool_()),
            ("datesOpen", pa.string()),
            ("seasonalNote", pa.string()),
            ("surface", pa.string()),
            ("maintLevel", pa.string()),
            ("trailWidth", pa.string()),
            ("ebikeAllowed", pa.bool_()),
        ]
        usfs_jobs = [
            (
                "trails_nfs_gdb",
                "edw_trails.parquet",
                "national_usfs_edw_trails",
                normalize_trail_feature,
                [
                    ("trailName", pa.string()),
                    ("trailNumber", pa.string()),
                    ("trailClass", pa.string()),
                    ("trailType", pa.string()),
                    ("motorized", pa.bool_()),
                    ("lengthMiles", pa.float64()),
                    ("allowedTerraUse", pa.string()),
                    ("allowedUse", pa.string()),
                    ("bikeLegal", pa.bool_()),
                    ("bicycleAllowed", pa.string()),
                    ("surface", pa.string()),
                    ("treadWidth", pa.string()),
                    ("trailWidth", pa.string()),
                    ("trailGrade", pa.string()),
                    ("ebike", pa.string()),
                    ("ebikeAllowed", pa.bool_()),
                ],
            ),
            (
                "mvum_roads_gdb",
                "edw_mvum_roads.parquet",
                "national_usfs_edw_mvum_roads",
                lambda ft: normalize_mvum_feature(ft, route_type="road"),
                mvum_col_schema,
            ),
            (
                "mvum_trails_gdb",
                "edw_mvum_trails.parquet",
                "national_usfs_edw_mvum_trails",
                lambda ft: normalize_mvum_feature(ft, route_type="trail"),
                mvum_col_schema,
            ),
            (
                "admin_forest_gdb",
                "edw_forests.parquet",
                "national_usfs_edw_forests",
                lambda ft: normalize_public_land_feature(ft, state_name="US", agency_override="USFS"),
                [("agencyCode", pa.string()), ("unitName", pa.string())],
            ),
        ]
        for fk, out_name, art_id, norm_fn, col_schema in usfs_jobs:
            url = usfs_files[fk]["url"]
            zip_dest = raw_dir / f"{fk}.gdb.zip"
            pq_out = usfs_dir / out_name
            if not (resume and pq_out.exists() and pq_out.stat().st_size > 4096):
                await download_file_async(url, zip_dest, connections=4, min_free_gb=min_free_gb)
                raw_feats = read_vector_features_4326(zip_dest, scratch_dir=work_dir)
                norm = [nf for f in raw_feats if (nf := norm_fn(f)) is not None]
                write_geoparquet(norm, pq_out, columns_schema=col_schema)
                if cleanup_raw:
                    zip_dest.unlink(missing_ok=True)
            cnt = pq.ParquetFile(pq_out).metadata.num_rows
            r2_key = f"national/usfs/{out_name}"
            up = _maybe_upload_national(pq_out, r2_key, upload_r2)
            artifacts.append(
                _artifact_record(
                    artifact_id=art_id,
                    r2_key=r2_key,
                    local_path=pq_out,
                    fmt="geoparquet",
                    layer_type="national_bulk",
                    provider="usfs_edw",
                    source_type="bulk_gdb",
                    urls=[url],
                    license_str="US Federal Public Domain",
                    feature_count=cnt,
                    verified_r2=up,
                )
            )

    # 7. NIFC Wildfire Perimeters >= 2000 & >= 25 ac
    if "nifc" in groups:
        nifc_url = ds["nifc_wildfire_perimeters_bonus"]["files"]["interagency_fire_perimeters_all_years_shp"]["url"]
        nifc_zip = raw_dir / "nifc_perimeters.zip"
        nifc_out = out_dir / "nifc" / "fire_perimeters_2000plus.parquet"
        nifc_out.parent.mkdir(parents=True, exist_ok=True)
        if not (resume and nifc_out.exists() and nifc_out.stat().st_size > 4096):
            await download_file_async(nifc_url, nifc_zip, accept_ranges=False, min_free_gb=min_free_gb)
            raw_feats = read_vector_features_4326(nifc_zip, scratch_dir=work_dir)
            norm = [nf for f in raw_feats if (nf := normalize_burn_feature(f)) is not None]
            write_geoparquet(
                norm,
                nifc_out,
                columns_schema=[
                    ("fireName", pa.string()),
                    ("fireYear", pa.int32()),
                    ("acres", pa.int32()),
                    ("burnBand", pa.string()),
                    ("label", pa.string()),
                ],
            )
            if cleanup_raw:
                nifc_zip.unlink(missing_ok=True)
        cnt = pq.ParquetFile(nifc_out).metadata.num_rows
        r2_key = "national/nifc/fire_perimeters_2000plus.parquet"
        up = _maybe_upload_national(nifc_out, r2_key, upload_r2)
        artifacts.append(
            _artifact_record(
                artifact_id="national_nifc_burns_2000plus",
                r2_key=r2_key,
                local_path=nifc_out,
                fmt="geoparquet",
                layer_type="national_bulk",
                provider="nifc",
                source_type="bulk_shp_zip",
                urls=[nifc_url],
                license_str="US Federal Public Domain",
                feature_count=cnt,
                verified_r2=up,
            )
        )

    # 8. BLM National SMA FileGDB ZIP (official .gov federal ownership cross-check)
    if "blm" in groups:
        blm_url = ds["blm_sma"]["files"]["national_sma_gdb"]["url"]
        blm_out = out_dir / "blm" / "SMA_WM.gdb.zip"
        blm_out.parent.mkdir(parents=True, exist_ok=True)
        await download_file_async(blm_url, blm_out, connections=8, min_free_gb=min_free_gb)
        r2_key = "national/blm/SMA_WM.gdb.zip"
        up = _maybe_upload_national(blm_out, r2_key, upload_r2)
        artifacts.append(
            _artifact_record(
                artifact_id="national_blm_sma_gdb",
                r2_key=r2_key,
                local_path=blm_out,
                fmt="filegdb_zip",
                layer_type="national_bulk",
                provider="blm_sma",
                source_type="bulk_gdb",
                urls=[blm_url],
                license_str="US Federal Public Domain",
                verified_r2=up,
            )
        )

    total_bytes = sum(int(a["sizeBytes"]) for a in artifacts)
    manifest: dict[str, Any] = {
        "manifestKind": "national_manifest",
        "schemaVersion": "1.0.0",
        "r2Bucket": STAGING_BUCKET,
        "r2Prefix": "national/",
        "builtAtUtc": _utc_now_iso(),
        "openFreeMapPinnedVersion": ofm_ver,
        "datasets": artifacts,
        "totalBytes": max(1, total_bytes),
    }

    # Validate against locked JSON Schema Draft 2020-12 before writing!
    if DEFAULT_MANIFEST_SCHEMA.exists():
        import jsonschema

        schema_obj = json.loads(DEFAULT_MANIFEST_SCHEMA.read_text(encoding="utf-8"))
        jsonschema.validate(instance=manifest, schema=schema_obj)

    manifest_path = out_dir / "national_manifest.json"
    manifest_path.write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    _maybe_upload_national(manifest_path, "national/national_manifest.json", upload_r2)
    return manifest


def fetch_national(
    catalog_path: str | Path,
    work_dir: str | Path,
    out_dir: str | Path,
    **kwargs,
) -> dict[str, Any]:
    """Synchronous public API for Wave 0 national bulk acquisition (`ARCHITECTURE.md` §5.1)."""
    return asyncio.run(fetch_national_async(Path(catalog_path), Path(work_dir), Path(out_dir), **kwargs))


# ---------------------------------------------------------------------------
# Fast Per-State Spatial Splitter (from Local National Cache or R2)
# ---------------------------------------------------------------------------

def slice_padus_for_state(
    padus_parquet: Path,
    state_code: str,
    state_name: str,
    *,
    clip_bbox: tuple[float, float, float, float] | None = None,
) -> list[dict[str, Any]]:
    """Slice PAD-US 4.1 GeoParquet for `state_code` in <1s using PyArrow predicate pushdown."""
    st_upper = validate_state_code(state_code).upper()
    if not padus_parquet.exists():
        return []

    pf = pq.ParquetFile(padus_parquet)
    avail = set(pf.schema_arrow.names)
    geom_col = "SHAPE" if "SHAPE" in avail else ("geometry" if "geometry" in avail else None)
    if not geom_col:
        return []
    want_cols = [
        c for c in ("State_Nm", "Mang_Name", "Own_Name", "Mang_Type", "Unit_Nm", "Loc_Nm", "Des_Tp", "Pub_Access", "FeatClass", geom_col)
        if c in avail
    ]
    filters = [("State_Nm", "==", st_upper)] if "State_Nm" in avail else None
    table = pq.read_table(padus_parquet, columns=want_cols, filters=filters)
    if table.num_rows == 0:
        return []

    prop_cols = [c for c in table.column_names if c != geom_col]
    py_cols = {c: table[c].to_pylist() for c in prop_cols}
    wkb_list = table[geom_col].to_pylist()
    clip_shp = box(*clip_bbox) if clip_bbox else None

    out: list[dict[str, Any]] = []
    for i, wkb in enumerate(wkb_list):
        if not wkb:
            continue
        props = {c: py_cols[c][i] for c in prop_cols if py_cols[c][i] is not None}
        # Skip non-public/designation overlaps if combined.parquet is used
        if "FeatClass" in props and str(props["FeatClass"]) not in ("Fee", "Designation", ""):
            continue
        try:
            shp = from_wkb(wkb)
            if shp.is_empty:
                continue
            if clip_shp is not None and not shp.intersects(clip_shp):
                continue
            feat = {"type": "Feature", "geometry": mapping(shp), "properties": props}
            nf = normalize_public_land_feature(feat, state_name=state_name, agency_override="AUTO")
            if nf is not None:
                out.append(nf)
        except Exception:
            continue
    return out


def clip_geoparquet_to_geometry(
    parquet_path: Path,
    clip_geom,
    *,
    bbox_4: tuple[float, float, float, float] | None = None,
    extra_bboxes: list[tuple[float, float, float, float]] | None = None,
) -> list[dict[str, Any]]:
    """Fast bbox + prepared-geometry spatial filter over a normalized national GeoParquet."""
    if not parquet_path.exists():
        return []
    feats = read_geoparquet_features(parquet_path)
    if not feats:
        return []
    prepared = prep(clip_geom)
    if extra_bboxes:
        filter_boxes = [tuple(float(v) for v in bb) for bb in extra_bboxes if len(bb) == 4]
    else:
        b = bbox_4 or clip_geom.bounds
        filter_boxes = [(float(b[0]), float(b[1]), float(b[2]), float(b[3]))]
    kept: list[dict[str, Any]] = []
    for f in feats:
        try:
            shp = shape(f["geometry"])
            sb = shp.bounds
            if not any(
                not (sb[2] < bw or sb[0] > be or sb[3] < bs or sb[1] > bn)
                for (bw, bs, be, bn) in filter_boxes
            ):
                continue
            if prepared.intersects(shp):
                kept.append(f)
        except Exception:
            continue
    return kept


def load_gnis_for_state(national_dir: Path, state_code: str) -> list[tuple[str, str, str, float, float]]:
    """Load pre-normalized USGS GNIS rows for `state_code` in milliseconds."""
    st_upper = validate_state_code(state_code).upper()
    pq_path = national_dir / "gnis" / "gnis_domestic_names.parquet"
    if pq_path.exists():
        tbl = pq.read_table(
            pq_path,
            columns=["title", "subtitle", "kind", "lat", "lon"],
            filters=[("state_alpha", "==", st_upper)],
        )
        if tbl.num_rows == 0:
            return []
        titles = tbl["title"].to_pylist()
        subs = tbl["subtitle"].to_pylist()
        kinds = tbl["kind"].to_pylist()
        lats = tbl["lat"].to_pylist()
        lons = tbl["lon"].to_pylist()
        return list(zip(titles, subs, kinds, lats, lons))
    return []
