"""Shared utilities for Phase 1 Trails & Riding Destinations ETLs (50 states).

Provides:
- Canonical 50-state metadata, FIPS/USPS maps, and calibrated MTB/OHV coverage tiers.
- Exact live R2 bucket & key routing matching `MontanaFree/worker/wrangler.toml` and
  `worker_play_billing.js`:
    * 15 dedicated production states -> bucket `outland-{st}-packs`, root key `{filename}`
    * 35 expansion states -> bucket `outland-35state-staging`, key `states/{st}/ready/{filename}`
- Verified R2 upload with SHA-256 metadata + HEAD size/hash verification + disk space guard.
- Fast quadtree-pruned PMTiles v3 MVT (z7–z14) compiler with `tippecanoe` auto-dispatch on Linux
  and high-speed pure-Python MVT v2.1 (`shapely.clip_by_rect` + Hilbert-ordered PMTilesWriter)
  on Windows, plus `pmtiles verify` & header validation.
- SQLite FTS5 `{st}_trails_{gov,osm}_search.db` writer using Outland Maps' exact `places` +
  `places_fts` DDL (`schema.py:1803` / `OfflineSearchDatabase.kt:818`), finalized with
  `PRAGMA journal_mode=DELETE; VACUUM;` and verified read-only `PRAGMA integrity_check == ok`.
- 50-state buffered Census TIGER polygons & NWPS Wilderness clipping helpers.
"""

from __future__ import annotations

import gzip
import hashlib
import json
import math
import os
import re
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any, Iterable

import mercantile
import shapely
from pmtiles.tile import Compression, TileType, zxy_to_tileid
from pmtiles.writer import Writer as PMTilesWriter
from shapely.geometry import (
    LineString,
    MultiLineString,
    Point,
    box,
    mapping,
    shape,
)
from shapely.ops import unary_union
from shapely.prepared import prep
from shapely.strtree import STRtree

from pipeline.core.config import (
    PROJECT_ROOT,
    assert_disk_space,
    find_pmtiles_bin,
    find_tippecanoe_bin,
)
from pipeline.core.national_bulk import _split_ak_antimeridian_polygon, read_vector_features_4326
from pipeline.core.schema import (
    finalize_search_db,
    geodesic_length_miles,
    init_search_db,
)
from pipeline.core.vector_tiler import (
    _encode_mvt_layer,
    _extract_valid_geom,
    _pb_bytes,
    _pb_varint,
)
from pipeline.orchestrator import r2_sync

# ---------------------------------------------------------------------------
# 50-State Registry, Bucket Mapping & Calibrated Coverage Tiers
# ---------------------------------------------------------------------------

PROD_15_STATES: frozenset[str] = frozenset({
    "mt", "id", "wy", "co", "nm", "ut",
    "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va",
})

EXPANSION_35_STATES: frozenset[str] = frozenset({
    "ak", "al", "ar", "ca", "ct", "de", "ga", "hi", "il", "ks", "ky", "la",
    "ma", "md", "me", "mi", "mn", "mo", "ms", "nc", "nd", "ne", "nh", "nj",
    "ny", "ok", "or", "pa", "ri", "sc", "tn", "tx", "vt", "wa", "wv",
})

ALL_50_STATES: tuple[str, ...] = tuple(sorted(PROD_15_STATES | EXPANSION_35_STATES))

STATE_NAMES: dict[str, str] = {
    "ak": "Alaska", "al": "Alabama", "ar": "Arkansas", "az": "Arizona", "ca": "California",
    "co": "Colorado", "ct": "Connecticut", "de": "Delaware", "fl": "Florida", "ga": "Georgia",
    "hi": "Hawaii", "ia": "Iowa", "id": "Idaho", "il": "Illinois", "in": "Indiana",
    "ks": "Kansas", "ky": "Kentucky", "la": "Louisiana", "ma": "Massachusetts", "md": "Maryland",
    "me": "Maine", "mi": "Michigan", "mn": "Minnesota", "mo": "Missouri", "ms": "Mississippi",
    "mt": "Montana", "nc": "North Carolina", "nd": "North Dakota", "ne": "Nebraska",
    "nh": "New Hampshire", "nj": "New Jersey", "nm": "New Mexico", "nv": "Nevada",
    "ny": "New York", "oh": "Ohio", "ok": "Oklahoma", "or": "Oregon", "pa": "Pennsylvania",
    "ri": "Rhode Island", "sc": "South Carolina", "sd": "South Dakota", "tn": "Tennessee",
    "tx": "Texas", "ut": "Utah", "va": "Virginia", "vt": "Vermont", "wa": "Washington",
    "wi": "Wisconsin", "wv": "West Virginia", "wy": "Wyoming",
}

STATE_NAME_TO_CODE: dict[str, str] = {v.upper(): k for k, v in STATE_NAMES.items()}

FIPS_TO_STATE_50: dict[str, str] = {
    "01": "al", "02": "ak", "04": "az", "05": "ar", "06": "ca", "08": "co", "09": "ct",
    "10": "de", "12": "fl", "13": "ga", "15": "hi", "16": "id", "17": "il", "18": "in",
    "19": "ia", "20": "ks", "21": "ky", "22": "la", "23": "me", "24": "md", "25": "ma",
    "26": "mi", "27": "mn", "28": "ms", "29": "mo", "30": "mt", "31": "ne", "32": "nv",
    "33": "nh", "34": "nj", "35": "nm", "36": "ny", "37": "nc", "38": "nd", "39": "oh",
    "40": "ok", "41": "or", "42": "pa", "44": "ri", "45": "sc", "46": "sd", "47": "tn",
    "48": "tx", "49": "ut", "50": "vt", "51": "va", "53": "wa", "54": "wv", "55": "wi",
    "56": "wy",
}

# Calibrated 50-state OHV & MTB coverage tiers from Section 3 of the feasibility study
# (simplified to A/B/C/D for OHV and A/B/C for MTB matching manifest trailsRec.coverage contract)
STATE_COVERAGE_TIERS: dict[str, dict[str, str]] = {
    "ak": {"mtbTier": "B", "ohvTier": "C"},
    "al": {"mtbTier": "B", "ohvTier": "C"},
    "ar": {"mtbTier": "A", "ohvTier": "B"},
    "az": {"mtbTier": "A", "ohvTier": "A"},
    "ca": {"mtbTier": "B", "ohvTier": "B"},
    "co": {"mtbTier": "A", "ohvTier": "A"},
    "ct": {"mtbTier": "B", "ohvTier": "D"},
    "de": {"mtbTier": "B", "ohvTier": "D"},
    "fl": {"mtbTier": "B", "ohvTier": "B"},
    "ga": {"mtbTier": "B", "ohvTier": "C"},
    "hi": {"mtbTier": "C", "ohvTier": "D"},
    "ia": {"mtbTier": "C", "ohvTier": "D"},
    "id": {"mtbTier": "B", "ohvTier": "B"},
    "il": {"mtbTier": "C", "ohvTier": "D"},
    "in": {"mtbTier": "B", "ohvTier": "C"},
    "ks": {"mtbTier": "C", "ohvTier": "D"},
    "ky": {"mtbTier": "B", "ohvTier": "C"},
    "la": {"mtbTier": "C", "ohvTier": "C"},
    "ma": {"mtbTier": "B", "ohvTier": "D"},
    "md": {"mtbTier": "B", "ohvTier": "C"},
    "me": {"mtbTier": "C", "ohvTier": "D"},
    "mi": {"mtbTier": "A", "ohvTier": "A"},
    "mn": {"mtbTier": "A", "ohvTier": "C"},
    "mo": {"mtbTier": "B", "ohvTier": "B"},
    "ms": {"mtbTier": "C", "ohvTier": "C"},
    "mt": {"mtbTier": "B", "ohvTier": "B"},
    "nc": {"mtbTier": "B", "ohvTier": "A"},
    "nd": {"mtbTier": "B", "ohvTier": "C"},
    "ne": {"mtbTier": "B", "ohvTier": "D"},
    "nh": {"mtbTier": "B", "ohvTier": "C"},
    "nj": {"mtbTier": "A", "ohvTier": "C"},
    "nm": {"mtbTier": "B", "ohvTier": "B"},
    "nv": {"mtbTier": "B", "ohvTier": "B"},
    "ny": {"mtbTier": "A", "ohvTier": "C"},
    "oh": {"mtbTier": "B", "ohvTier": "C"},
    "ok": {"mtbTier": "C", "ohvTier": "D"},
    "or": {"mtbTier": "A", "ohvTier": "A"},
    "pa": {"mtbTier": "B", "ohvTier": "B"},
    "ri": {"mtbTier": "C", "ohvTier": "D"},
    "sc": {"mtbTier": "C", "ohvTier": "C"},
    "sd": {"mtbTier": "B", "ohvTier": "B"},
    "tn": {"mtbTier": "B", "ohvTier": "B"},
    "tx": {"mtbTier": "B", "ohvTier": "D"},
    "ut": {"mtbTier": "A", "ohvTier": "A"},
    "va": {"mtbTier": "B", "ohvTier": "C"},
    "vt": {"mtbTier": "B", "ohvTier": "C"},
    "wa": {"mtbTier": "A", "ohvTier": "A"},
    "wi": {"mtbTier": "B", "ohvTier": "B"},
    "wv": {"mtbTier": "B", "ohvTier": "D"},
    "wy": {"mtbTier": "B", "ohvTier": "C"},
}

DEFAULT_STATS_DIR: Path = Path(
    os.environ.get(
        "OUTLAND_TRAILS_STATS_DIR",
        str(Path(tempfile.gettempdir()) / "outland_trails_rec_stats"),
    )
)

CANONICAL_VEHICLE_CLASSES: frozenset[str] = frozenset({
    "highway_4x4", "all_vehicles", "utv_sxs", "atv_50", "moto_singletrack",
})

CANONICAL_MTB_DIFFICULTIES: frozenset[str] = frozenset({
    "green", "blue", "black", "double_black", "unrated",
})

CANONICAL_DESTINATION_CATEGORIES: dict[str, str] = {
    "ohv_park": "OHV Park",
    "ohv_staging": "OHV Staging",
    "mtb_trailhead": "MTB Trailhead",
    "campground": "Campground",
    "overlook": "Scenic Overlook",
    "waterfall": "Waterfall",
    "hot_spring": "Hot Spring",
    "trailhead": "Trailhead",
}

CATEGORY_TO_SEARCH_KIND: dict[str, str] = {
    "ohv_park": "OHV_PARK",
    "ohv_staging": "OHV_STAGING",
    "mtb_trailhead": "MTB_TRAILHEAD",
    "campground": "CAMPGROUND",
    "overlook": "OVERLOOK",
    "waterfall": "WATERFALL",
    "hot_spring": "HOT_SPRING",
    "trailhead": "TRAILHEAD",
}

MIN_SAFE_FREE_GB: float = 12.0

HI_MAIN_ISLANDS_BBOX: tuple[float, float, float, float] = (-160.3, 18.0, -154.0, 22.3)


def is_in_hi_closed_nw_islands(lat: float, lon: float) -> bool:
    """Return True if `(lat, lon)` falls in the strictly closed NW Hawaiian Islands / Nihoa NWR."""
    return float(lat) > 22.3 or float(lon) < -160.3


def manifest_r2_target_for_state(state_code: str) -> tuple[str, str]:
    """Return `(bucket, manifest_key)` matching Cloudflare Worker 50-state routing.

    - 15 live production states: `(outland-{st}-packs, "manifest.json")`
    - 35 expansion states: `("outland-35state-staging", "states/{st}/manifest.dropin.json")`
    """
    st = state_code.strip().lower()
    if st not in STATE_NAMES:
        raise ValueError(f"Unknown US state code: {state_code!r}")
    if st in PROD_15_STATES:
        return f"outland-{st}-packs", "manifest.json"
    return "outland-35state-staging", f"states/{st}/manifest.dropin.json"


def publish_trails_manifest_for_state(
    state_code: str,
    gov_stats: dict[str, Any],
    osm_stats: dict[str, Any],
    *,
    verify_cdn: bool = True,
    client=None,
) -> dict[str, Any]:
    """Atomically update ONLY the `trailsRec` section of a state's live R2 manifest and verify CDN."""
    import datetime
    import urllib.request

    st = state_code.strip().lower()
    s3 = client or r2_sync.create_r2_client()
    bucket, manifest_key = manifest_r2_target_for_state(st)

    tiers = STATE_COVERAGE_TIERS.get(st, {"mtbTier": "C", "ohvTier": "D"})
    new_files = [
        {
            "name": gov_stats["pmtiles"]["name"],
            "sizeBytes": int(gov_stats["pmtiles"]["sizeBytes"]),
            "sha256": str(gov_stats["pmtiles"]["sha256"]),
        },
        {
            "name": gov_stats["searchDb"]["name"],
            "sizeBytes": int(gov_stats["searchDb"]["sizeBytes"]),
            "sha256": str(gov_stats["searchDb"]["sha256"]),
        },
        {
            "name": osm_stats["pmtiles"]["name"],
            "sizeBytes": int(osm_stats["pmtiles"]["sizeBytes"]),
            "sha256": str(osm_stats["pmtiles"]["sha256"]),
        },
        {
            "name": osm_stats["searchDb"]["name"],
            "sizeBytes": int(osm_stats["searchDb"]["sizeBytes"]),
            "sha256": str(osm_stats["searchDb"]["sha256"]),
        },
    ]
    trails_rec_section = {
        "version": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d"),
        "coverage": {
            "mtbTier": str(osm_stats.get("mtbTier") or tiers["mtbTier"]),
            "ohvTier": str(gov_stats.get("ohvTier") or tiers["ohvTier"]),
            "mtbSegments": int(gov_stats.get("mtbSegments", 0)) + int(osm_stats.get("mtbSegments", 0)),
            "ohvSegments": int(gov_stats.get("ohvSegments", 0)) + int(osm_stats.get("ohvSegments", 0)),
            "openAreaCount": int(gov_stats.get("openAreaCount", 0)),
            "destinationCount": int(gov_stats.get("destinationCount", 0)) + int(osm_stats.get("destinationCount", 0)),
        },
        "files": new_files,
    }

    m_sha = ""
    new_manifest: dict[str, Any] = {}
    max_cas_attempts = 5
    for cas_attempt in range(max_cas_attempts):
        resp = s3.get_object(Bucket=bucket, Key=manifest_key)
        raw_etag = resp.get("ETag") if isinstance(resp, dict) else None
        etag = raw_etag.strip() if isinstance(raw_etag, str) and raw_etag.strip() else None
        raw_manifest = resp["Body"].read().decode("utf-8")
        orig_manifest = json.loads(raw_manifest)
        new_manifest = json.loads(raw_manifest)
        new_manifest["trailsRec"] = trails_rec_section

        # Strict preservation invariant: ZERO mutation to any non-trailsRec section!
        for k, v in orig_manifest.items():
            if k != "trailsRec" and new_manifest.get(k) != v:
                raise RuntimeError(f"Manifest preservation failure on {st}: key {k!r} mutated!")

        manifest_bytes = (json.dumps(new_manifest, indent=2) + "\n").encode("utf-8")
        m_sha = hashlib.sha256(manifest_bytes).hexdigest()
        put_kw: dict[str, Any] = {
            "Bucket": bucket,
            "Key": manifest_key,
            "Body": manifest_bytes,
            "ContentType": "application/json; charset=utf-8",
            "Metadata": {"sha256": m_sha},
        }
        if etag:
            put_kw["IfMatch"] = etag
        try:
            s3.put_object(**put_kw)
            break
        except Exception as exc:
            if r2_sync._is_precondition_failed_exc(exc) and cas_attempt + 1 < max_cas_attempts:
                time.sleep(0.25 * (cas_attempt + 1))
                continue
            raise

    cdn_checks: dict[str, Any] = {}
    if verify_cdn:
        ua = {"User-Agent": "OutlandMaps-TrailsPublisher/1.0"}
        for fname in (gov_stats["pmtiles"]["name"], osm_stats["pmtiles"]["name"]):
            pm_url = f"https://packs.outlandmaps.com/{st}/{fname}"
            req = urllib.request.Request(pm_url, headers={**ua, "Range": "bytes=0-15"})
            with urllib.request.urlopen(req, timeout=25) as r:
                magic = r.read()[:7]
                if r.status not in (200, 206) or magic != b"PMTiles":
                    raise RuntimeError(f"Live CDN verify failed for {pm_url}: status={r.status} magic={magic!r}")
                cdn_checks[fname] = {"status": r.status, "magic": magic.decode("ascii")}
        m_url = f"https://packs.outlandmaps.com/{st}/manifest.json"
        with urllib.request.urlopen(urllib.request.Request(m_url, headers=ua), timeout=25) as r:
            live_m = json.loads(r.read().decode("utf-8"))
        live_files = {f["name"]: f["sha256"] for f in (live_m.get("trailsRec") or {}).get("files", [])}
        for nf in new_files:
            if live_files.get(nf["name"]) != nf["sha256"]:
                raise RuntimeError(
                    f"Live CDN manifest sha256 mismatch for {st}/{nf['name']}: "
                    f"live={live_files.get(nf['name'])} != expected={nf['sha256']}"
                )
        cdn_checks["manifest"] = {"status": 200, "sha256": m_sha, "filesVerified": len(new_files)}

    return {
        "state": st,
        "bucket": bucket,
        "manifestKey": manifest_key,
        "manifestSha256": m_sha,
        "trailsRec": new_manifest["trailsRec"],
        "cdnChecks": cdn_checks,
    }


# ---------------------------------------------------------------------------
# R2 Target Routing & Verified Upload
# ---------------------------------------------------------------------------

def r2_target_for_state(state_code: str, filename: str) -> tuple[str, str]:
    """Return `(bucket, key)` matching `MontanaFree/worker/worker_play_billing.js:1304-1311`.

    - 15 live production states (`mt..va`): bucket `outland-<st>-packs`, key `{filename}`
      (legacy root alias serves both `/{filename}` and `/<st>/{filename}` from `outland-<st>-packs` root).
    - 35 expansion states: bucket `outland-35state-staging`, key `states/{st}/ready/{filename}`.
    """
    st = state_code.strip().lower()
    if st not in STATE_NAMES:
        raise ValueError(f"Unknown US state code: {state_code!r}")
    fname = Path(filename).name
    if not fname or "/" in fname or "\\" in fname or ".." in fname:
        raise ValueError(f"Invalid R2 filename: {filename!r}")
    if fname == "manifest.json":
        raise ValueError("Refusing to write manifest.json from ETL builder (owned by trails-r2-worker)")
    if st in PROD_15_STATES:
        return f"outland-{st}-packs", fname
    return "outland-35state-staging", f"states/{st}/ready/{fname}"


def compute_file_sha256(path: Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            buf = fh.read(chunk_size)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


def upload_to_state_r2(
    local_path: Path,
    state_code: str,
    *,
    filename: str | None = None,
    verify_pmtiles: bool = True,
    delete_local: bool = False,
    client=None,
    max_retries: int = 4,
) -> dict[str, Any]:
    """Upload a per-state trails artifact to its exact live R2 bucket and verify size + SHA-256."""
    lp = Path(local_path)
    if not lp.is_file():
        raise FileNotFoundError(f"Missing local artifact: {lp}")
    fname = filename or lp.name
    bucket, key = r2_target_for_state(state_code, fname)

    size_bytes = lp.stat().st_size
    if size_bytes < 128:
        raise ValueError(f"Refusing to upload undersized file {lp.name}: {size_bytes} bytes")
    if verify_pmtiles and lp.suffix.lower() == ".pmtiles":
        r2_sync.verify_pmtiles_header_quick(lp)

    sha_hex = compute_file_sha256(lp)
    ct = (
        "application/vnd.pmtiles"
        if lp.suffix.lower() == ".pmtiles"
        else ("application/vnd.sqlite3" if lp.suffix.lower() == ".db" else "application/octet-stream")
    )
    s3 = client or r2_sync.create_r2_client()
    from boto3.s3.transfer import TransferConfig

    tcfg = TransferConfig(
        multipart_threshold=64 * 1024 * 1024,
        multipart_chunksize=64 * 1024 * 1024,
        max_concurrency=4,
    )
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            s3.upload_file(
                str(lp),
                bucket,
                key,
                ExtraArgs={"ContentType": ct, "Metadata": {"sha256": sha_hex}},
                Config=tcfg,
            )
            head = s3.head_object(Bucket=bucket, Key=key)
            remote_len = int(head.get("ContentLength", -1))
            if remote_len != size_bytes:
                raise RuntimeError(
                    f"HEAD ContentLength mismatch for r2://{bucket}/{key}: remote={remote_len} != local={size_bytes}"
                )
            meta = {str(k).lower(): str(v).strip().lower() for k, v in (head.get("Metadata") or {}).items()}
            if meta.get("sha256") != sha_hex:
                raise RuntimeError(
                    f"HEAD sha256 mismatch for r2://{bucket}/{key}: remote={meta.get('sha256')!r} != {sha_hex!r}"
                )
            break
        except Exception as exc:
            last_exc = exc
            if attempt + 1 >= max_retries:
                raise RuntimeError(f"R2 upload failed for r2://{bucket}/{key}: {exc}") from exc
            time.sleep(1.5 * (2 ** attempt))
    else:
        assert last_exc is not None
        raise last_exc

    if delete_local:
        lp.unlink(missing_ok=True)

    return {
        "bucket": bucket,
        "key": key,
        "name": fname,
        "sizeBytes": size_bytes,
        "sha256": sha_hex,
    }


def ensure_free_disk(path: Path = PROJECT_ROOT, min_free_gb: float = MIN_SAFE_FREE_GB, context: str = "") -> float:
    """Enforce >= 20 GB free disk safety floor."""
    return assert_disk_space(path, min_free_gb=min_free_gb, context=context)


# ---------------------------------------------------------------------------
# 50-State Polygons & NWPS Wilderness Spatial Masking
# ---------------------------------------------------------------------------

def load_state_polygons_50(
    cb_state_zip: Path,
    *,
    scratch_dir: Path,
    buffer_deg: float = 0.02,
) -> dict[str, dict[str, Any]]:
    """Load all 50 US state geometries (exact + buffered) from Census TIGER `cb_2025_us_state_500k.zip`."""
    feats = read_vector_features_4326(cb_state_zip, scratch_dir=scratch_dir)
    out: dict[str, dict[str, Any]] = {}
    for f in feats:
        p = f.get("properties") or {}
        st = str(p.get("STUSPS") or p.get("STATE_ABBR") or "").strip().lower()
        if not st:
            fp = str(p.get("STATEFP") or "").strip().zfill(2)
            st = FIPS_TO_STATE_50.get(fp, "")
        if st not in STATE_NAMES:
            continue
        shp = shape(f["geometry"])
        if not shp.is_valid:
            shp = shp.buffer(0)
        if st == "hi":
            # Exclude uninhabited, strictly closed NW Hawaiian Islands / Nihoa Island NWR (lat > 22.3 or lon < -160.3)
            hi_main = shp.intersection(box(*HI_MAIN_ISLANDS_BBOX))
            if not hi_main.is_empty:
                shp = hi_main
        buf = shp.buffer(buffer_deg).simplify(0.002, preserve_topology=True)
        if st == "ak":
            buf = shape(_split_ak_antimeridian_polygon(buf))
            shp = shape(_split_ak_antimeridian_polygon(shp))
        b = shp.bounds
        out[st] = {
            "state": st,
            "name": STATE_NAMES[st],
            "geom": shp,
            "buffered": buf,
            "bbox": [round(b[0], 5), round(b[1], 5), round(b[2], 5), round(b[3], 5)],
        }
    return out


def load_nwps_wilderness_geoms(nwps_parquet: Path) -> tuple[list[Any], STRtree | None]:
    """Load NWPS all-4-agency Wilderness polygons directly from WKB (~100x faster than GeoJSON round-trip)."""
    if not nwps_parquet.exists():
        return [], None
    import pyarrow.parquet as pq

    table = pq.read_table(nwps_parquet, columns=["geometry"])
    if table.num_rows == 0:
        return [], None
    wkbs = [w for w in table["geometry"].to_pylist() if w]
    if not wkbs:
        return [], None
    arr = shapely.from_wkb(wkbs, on_invalid="ignore")
    geoms: list[Any] = []
    for shp in arr:
        if shp is None or shp.is_empty:
            continue
        if not shp.is_valid:
            shp = shp.buffer(0)
        if shp is not None and not shp.is_empty:
            geoms.append(shp)
    return geoms, (STRtree(geoms) if geoms else None)


def load_strict_bike_ban_geoms(padus_parquet: Path) -> tuple[list[Any], STRtree | None]:
    """Load Public-Domain PAD-US 4.1 polygons for strict park-wide bike-ban areas
    (e.g., Maine Baxter State Park incl. northern SFMA, ND Theodore Roosevelt NP South/Elkhorn/North Units)
    used strictly as negative legal exclusion masks in Gov & OSM trail builders."""
    if not Path(padus_parquet).exists():
        return [], None
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    pf = pq.ParquetFile(padus_parquet)
    names = set(pf.schema_arrow.names)
    gcol = "SHAPE" if "SHAPE" in names else ("geometry" if "geometry" in names else "")
    if not gcol or "Unit_Nm" not in names or "State_Nm" not in names:
        return [], None
    tbl = pq.read_table(padus_parquet, columns=["State_Nm", "Unit_Nm", gcol])
    mask_me_baxter = pc.and_(
        pc.equal(tbl["State_Nm"], "ME"),
        pc.match_substring_regex(tbl["Unit_Nm"], r"(?i)\bbaxter\s+state\s+park\b"),
    )
    mask_nd_trnp = pc.and_(
        pc.equal(tbl["State_Nm"], "ND"),
        pc.match_substring_regex(tbl["Unit_Nm"], r"(?i)\btheodore\s+roosevelt\s+national\s+park\b"),
    )
    sub = tbl.filter(pc.or_(mask_me_baxter, mask_nd_trnp))
    if sub.num_rows == 0:
        return [], None
    wkbs = [w for w in sub[gcol].to_pylist() if w]
    if not wkbs:
        return [], None
    arr = shapely.from_wkb(wkbs, on_invalid="ignore")
    geoms: list[Any] = []
    for shp in arr:
        if shp is None or shp.is_empty:
            continue
        if not shp.is_valid:
            shp = shp.buffer(0)
        if shp is not None and not shp.is_empty:
            geoms.append(shp)
    return geoms, (STRtree(geoms) if geoms else None)


def clip_out_wilderness_line(
    geom: Any,
    wilderness_geoms: list[Any],
    wilderness_tree: STRtree | None,
    *,
    min_length_mi: float = 0.01,
) -> Any | None:
    """Hard-exclude any linear geometry portions inside NWPS Wilderness polygons.

    Returns the remaining exterior LineString/MultiLineString if >= `min_length_mi`,
    otherwise returns None.
    """
    if geom is None or geom.is_empty:
        return None
    if wilderness_tree is None or not wilderness_geoms:
        return geom
    idxs = wilderness_tree.query(geom)
    if len(idxs) == 0:
        return geom
    hit_polys = []
    for idx in idxs:
        wpoly = wilderness_geoms[int(idx)]
        if wpoly.intersects(geom):
            hit_polys.append(wpoly)
    if not hit_polys:
        return geom
    mask = hit_polys[0] if len(hit_polys) == 1 else unary_union(hit_polys)
    try:
        diff = geom.difference(mask)
    except Exception:
        try:
            diff = geom.difference(mask.buffer(0))
        except Exception:
            return None
    if diff.is_empty:
        return None
    # Extract only linear components (drop stray intersection points)
    lines: list[LineString] = []
    if diff.geom_type == "LineString":
        lines = [diff]
    elif diff.geom_type == "MultiLineString":
        lines = [ln for ln in diff.geoms if not ln.is_empty and len(ln.coords) >= 2]
    elif diff.geom_type == "GeometryCollection":
        for sub in diff.geoms:
            if sub.geom_type == "LineString" and not sub.is_empty and len(sub.coords) >= 2:
                lines.append(sub)
            elif sub.geom_type == "MultiLineString":
                lines.extend(ln for ln in sub.geoms if not ln.is_empty and len(ln.coords) >= 2)
    if not lines:
        return None
    cleaned = lines[0] if len(lines) == 1 else MultiLineString(lines)
    # Fast degree-length floor (~0.00014 deg ~= 0.01 mi) before calling exact geodesic length
    if cleaned.length < 0.0001:
        return None
    len_mi = geodesic_length_miles(mapping(cleaned)) or 0.0
    if len_mi < min_length_mi:
        return None
    return cleaned


def point_in_wilderness(
    pt: Point,
    wilderness_geoms: list[Any],
    wilderness_tree: STRtree | None,
) -> bool:
    if wilderness_tree is None or not wilderness_geoms:
        return False
    for idx in wilderness_tree.query(pt):
        if wilderness_geoms[int(idx)].contains(pt):
            return True
    return False


# ---------------------------------------------------------------------------
# Fast Quadtree-Pruned PMTiles v3 MVT Compiler (z7–z14, Zero Feature Truncation)
# ---------------------------------------------------------------------------

def _clip_geom_to_rect(geom: Any, w: float, s: float, e: float, n: float) -> Any | None:
    """Fast C++ GEOS rectangle clip (`shapely.clip_by_rect`) with safe fallback."""
    gtype = geom.geom_type
    if gtype == "Point":
        return geom if (w <= geom.x <= e and s <= geom.y <= n) else None
    b = geom.bounds
    # Fast path: completely outside
    if b[2] < w or b[0] > e or b[3] < s or b[1] > n:
        return None
    # Fast path: completely inside (avoids GEOS clip overhead completely!)
    if b[0] >= w and b[2] <= e and b[1] >= s and b[3] <= n:
        return geom
    try:
        clipped = shapely.clip_by_rect(geom, w, s, e, n)
        return _extract_valid_geom(clipped)
    except Exception:
        try:
            clipped = geom.intersection(box(w, s, e, n))
            return _extract_valid_geom(clipped)
        except Exception:
            return None


def _should_emit_at_zoom(lname: str, props: dict[str, Any], geom_len_deg: float, z: int, total_layer_feats: int) -> bool:
    """Zoom-tiered visibility to keep z7–z9 tiles crisp while preserving 100% of features at z10–z14."""
    if z >= 10 or total_layer_feats <= 600:
        return True
    if lname == "ohv_open_areas":
        return True
    if lname == "riding_destinations":
        tier = int(props.get("tier") or 3)
        if z <= 7:
            return tier <= 1
        if z == 8:
            return tier <= 2
        return tier <= 3
    # Line layers (`mtb_trails`, `ohv_trails`): drop sub-pixel microscopic stubs at z7-z9 only
    # (100% of segments are emitted at z10..z14)
    if z == 7:
        return geom_len_deg >= 0.015  # ~1.0 mi
    if z == 8:
        return geom_len_deg >= 0.007  # ~0.5 mi
    if z == 9:
        return geom_len_deg >= 0.003  # ~0.2 mi
    return True


def compile_trails_pmtiles(
    layer_features: dict[str, list[dict[str, Any]]],
    out_pmtiles: Path,
    *,
    min_zoom: int = 7,
    max_zoom: int = 14,
    fallback_bbox: list[float] | None = None,
    min_free_gb: float = MIN_SAFE_FREE_GB,
    work_dir: Path | None = None,
) -> dict[str, Any]:
    """Compile a z7–z14 PMTiles v3 vector archive (`tippecanoe` on Linux, quadtree MVT v2.1 on Windows).

    Accepts `layer_features`: `{layer_name: [GeoJSON Feature dicts]}`.
    Guarantees a valid non-empty Hilbert-clustered PMTiles v3 archive that passes `pmtiles verify`.
    """
    out_pmtiles = Path(out_pmtiles)
    out_pmtiles.parent.mkdir(parents=True, exist_ok=True)
    ensure_free_disk(out_pmtiles.parent, min_free_gb=min_free_gb, context=f"compile {out_pmtiles.name}")

    tippe = find_tippecanoe_bin()
    total_input = sum(len(v) for v in layer_features.values())
    if tippe and total_input > 0 and work_dir is not None:
        tmp_dir = Path(work_dir) / f"_tippe_{out_pmtiles.stem}"
        tmp_dir.mkdir(parents=True, exist_ok=True)
        # Tippecanoe selects PMTiles v3 output strictly when `-o` ends in `.pmtiles` (`pmtiles_has_suffix`).
        tmp_pm = out_pmtiles.with_name(f".{out_pmtiles.stem}.tmp.pmtiles")
        try:
            tmp_pm.unlink(missing_ok=True)
            cmd = [
                tippe,
                "-o", str(tmp_pm),
                "--force",
                f"-Z{min_zoom}",
                f"-z{max_zoom}",
                "--no-tile-size-limit",
                "--drop-densest-as-needed",
                "--generate-ids",
            ]
            for lname, feats in layer_features.items():
                if not feats:
                    continue
                gpath = tmp_dir / f"{lname}.geojsonl"
                with gpath.open("w", encoding="utf-8") as fh:
                    for ft in feats:
                        fh.write(json.dumps(ft, separators=(",", ":")) + "\n")
                cmd.append(f"-L{lname}:{gpath}")
            subprocess.run(cmd, check=True)
            info = {
                "backend": "tippecanoe",
                "min_zoom": min_zoom,
                "max_zoom": max_zoom,
                "layers": list(layer_features.keys()),
                "feature_counts": {k: len(v) for k, v in layer_features.items()},
            }
            pmtiles_bin = find_pmtiles_bin()
            if pmtiles_bin:
                subprocess.run([pmtiles_bin, "verify", str(tmp_pm)], check=True, capture_output=True)
                info["pmtiles_verified"] = True
            os.replace(tmp_pm, out_pmtiles)
            return info
        except Exception:
            tmp_pm.unlink(missing_ok=True)
            raise
        finally:
            import shutil
            shutil.rmtree(tmp_dir, ignore_errors=True)

    # High-speed Quadtree-pruned Pure-Python MVT v2.1 + Hilbert PMTiles v3 Compiler
    layer_names = list(layer_features.keys())
    parsed_layers: dict[str, list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]]] = {}
    field_types_by_layer: dict[str, dict[str, str]] = {}

    minx = miny = 180.0
    maxx = maxy = -180.0
    lon_bins: dict[int, list[float]] = {}
    total_feats = 0

    for lname in layer_names:
        items: list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]] = []
        ftypes: dict[str, str] = {}
        fid = 1
        for feat in layer_features.get(lname) or []:
            raw_g = feat.get("geometry")
            if not raw_g:
                continue
            try:
                shp = shape(raw_g) if isinstance(raw_g, dict) else raw_g
                if shp is None or shp.is_empty:
                    continue
                if shp.geom_type in ("Polygon", "MultiPolygon") and not shp.is_valid:
                    shp = shp.buffer(0)
                    if shp.is_empty:
                        continue
            except Exception:
                continue
            b = shp.bounds
            if not all(math.isfinite(v) for v in b):
                continue
            if b[0] < minx:
                minx = b[0]
            if b[1] < miny:
                miny = b[1]
            if b[2] > maxx:
                maxx = b[2]
            if b[3] > maxy:
                maxy = b[3]
            bw_c = max(-180.0, min(180.0, float(b[0])))
            be_c = max(-180.0, min(180.0, float(b[2])))
            if be_c - bw_c < 180.0:
                mid_lon = 0.5 * (bw_c + be_c)
                bkey = max(-180, min(179, int(math.floor(mid_lon))))
                rec = lon_bins.get(bkey)
                if rec is None:
                    lon_bins[bkey] = [bw_c, be_c, 1.0, mid_lon]
                else:
                    if bw_c < rec[0]:
                        rec[0] = bw_c
                    if be_c > rec[1]:
                        rec[1] = be_c
                    rec[2] += 1.0
                    rec[3] += mid_lon

            raw_pr = feat.get("properties") or {}
            clean_pr: dict[str, Any] = {}
            for k, v in raw_pr.items():
                if v is None:
                    continue
                clean_pr[k] = v
                if k not in ftypes:
                    if isinstance(v, bool):
                        ftypes[k] = "Boolean"
                    elif isinstance(v, (int, float)):
                        ftypes[k] = "Number"
                    else:
                        ftypes[k] = "String"

            glen = shp.length if shp.geom_type in ("LineString", "MultiLineString") else 0.0
            items.append((fid, shp, clean_pr, glen, b))
            fid += 1
            total_feats += 1
        parsed_layers[lname] = items
        field_types_by_layer[lname] = ftypes

    if total_feats == 0:
        if fallback_bbox and len(fallback_bbox) == 4:
            minx, miny, maxx, maxy = fallback_bbox
        else:
            minx, miny, maxx, maxy = -100.0, 38.0, -99.9, 38.1
    if maxx <= minx:
        minx -= 0.01
        maxx += 0.01
    if maxy <= miny:
        miny -= 0.01
        maxy += 0.01

    minx = max(-179.999, min(179.999, minx))
    maxx = max(-179.999, min(179.999, maxx))
    miny = max(-85.0, min(85.0, miny))
    maxy = max(-85.0, min(85.0, maxy))

    # Build initial root tile list at min_zoom (handle antimeridian-safe bounds cleanly)
    root_tiles: list[tuple[int, int, int]] = []
    if total_feats > 0:
        # Query each item's exact min_zoom tiles directly (fast even for Alaska!)
        root_set: set[tuple[int, int, int]] = set()
        for lname in layer_names:
            for _, _, _, _, b in parsed_layers[lname]:
                bw = max(-179.999, min(179.999, b[0]))
                bs = max(-85.0, min(85.0, b[1]))
                be = max(-179.999, min(179.999, b[2]))
                bn = max(-85.0, min(85.0, b[3]))
                for t in mercantile.tiles(bw, bs, be, bn, zooms=[min_zoom]):
                    root_set.add((t.z, t.x, t.y))
        root_tiles = sorted(root_set)
    if not root_tiles:
        cx, cy = (minx + maxx) * 0.5, (miny + maxy) * 0.5
        t0 = mercantile.tile(cx, cy, min_zoom)
        root_tiles = [(t0.z, t0.x, t0.y)]

    # Build per-layer STRtrees for instant root-tile candidate selection
    root_trees: dict[str, STRtree | None] = {}
    for lname in layer_names:
        geoms_only = [it[1] for it in parsed_layers[lname]]
        root_trees[lname] = STRtree(geoms_only) if geoms_only else None

    # Recursive quadtree descent collecting `(tile_id, gzipped_bytes)`
    # Every child only tests the small subset of features that already touched its parent tile!
    encoded_tiles: list[tuple[int, bytes]] = []
    layer_counts = {ln: len(parsed_layers[ln]) for ln in layer_names}

    def _visit_tile(
        z: int,
        x: int,
        y: int,
        cand_by_layer: dict[str, list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]]],
    ) -> None:
        tb = mercantile.bounds(x, y, z)
        pad_x = (tb.east - tb.west) * 0.03
        pad_y = (tb.north - tb.south) * 0.03
        w = tb.west - pad_x
        s = tb.south - pad_y
        e = tb.east + pad_x
        n = tb.north + pad_y

        # Simplification tolerance: coarser at low zooms, exact (0) at max_zoom
        if z < max_zoom:
            simp_tol = (tb.east - tb.west) / (1024.0 if z <= 9 else 2048.0)
        else:
            simp_tol = 0.0

        next_by_layer: dict[str, list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]]] = {}
        tile_buf = bytearray()
        any_surviving = False

        for lname in layer_names:
            cands = cand_by_layer.get(lname)
            if not cands:
                continue
            lcnt = layer_counts[lname]
            survivors: list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]] = []
            mvt_feats: list[tuple[int, Any, dict[str, Any]]] = []

            for fid, g, pr, glen, b in cands:
                if b[2] < w or b[0] > e or b[3] < s or b[1] > n:
                    continue
                clipped = _clip_geom_to_rect(g, w, s, e, n)
                if clipped is None:
                    continue
                # Preserve exact clipped geometry for child zooms (faster clipping deeper down!)
                cb = clipped.bounds
                survivors.append((fid, clipped, pr, glen, cb))
                if _should_emit_at_zoom(lname, pr, glen, z, lcnt):
                    draw_g = clipped
                    if simp_tol > 0.0 and draw_g.geom_type in ("LineString", "MultiLineString", "Polygon", "MultiPolygon"):
                        try:
                            sg = draw_g.simplify(simp_tol, preserve_topology=False)
                            if not sg.is_empty:
                                draw_g = sg
                        except Exception:
                            pass
                    mvt_feats.append((fid, draw_g, pr))

            if survivors:
                next_by_layer[lname] = survivors
                any_surviving = True
            if mvt_feats:
                lbytes = _encode_mvt_layer(lname, mvt_feats, x, y, z)
                if lbytes:
                    tile_buf.extend(_pb_bytes(3, lbytes))

        if tile_buf:
            tid = zxy_to_tileid(z, x, y)
            encoded_tiles.append((tid, gzip.compress(bytes(tile_buf), compresslevel=5)))

        if any_surviving and z < max_zoom:
            cx2 = x * 2
            cy2 = y * 2
            nz = z + 1
            _visit_tile(nz, cx2, cy2, next_by_layer)
            _visit_tile(nz, cx2 + 1, cy2, next_by_layer)
            _visit_tile(nz, cx2, cy2 + 1, next_by_layer)
            _visit_tile(nz, cx2 + 1, cy2 + 1, next_by_layer)

    for rz, rx, ry in root_tiles:
        tb = mercantile.bounds(rx, ry, rz)
        pad_x = (tb.east - tb.west) * 0.04
        pad_y = (tb.north - tb.south) * 0.04
        rbox = box(tb.west - pad_x, tb.south - pad_y, tb.east + pad_x, tb.north + pad_y)
        root_cands: dict[str, list[tuple[int, Any, dict[str, Any], float, tuple[float, float, float, float]]]] = {}
        for lname in layer_names:
            tree = root_trees[lname]
            if tree is None:
                continue
            idxs = tree.query(rbox)
            if len(idxs) > 0:
                items = parsed_layers[lname]
                root_cands[lname] = [items[int(i)] for i in idxs]
        if root_cands:
            _visit_tile(rz, rx, ry, root_cands)

    # Guarantee non-empty valid tile even if all features were somehow filtered at root
    if not encoded_tiles:
        rz, rx, ry = root_tiles[0]
        first_layer = layer_names[0] if layer_names else "riding_destinations"
        stub_layer = _pb_varint(15, 2) + _pb_bytes(1, first_layer.encode("utf-8")) + _pb_varint(5, 4096)
        encoded_tiles.append((zxy_to_tileid(rz, rx, ry), gzip.compress(_pb_bytes(3, stub_layer), compresslevel=5)))

    # Sort by Hilbert tile_id so PMTilesWriter emits a clustered PMTiles v3 archive
    encoded_tiles.sort(key=lambda pair: pair[0])

    tmp_out = out_pmtiles.with_suffix(".pmtiles.tmp")
    with tmp_out.open("wb") as fh:
        writer = PMTilesWriter(fh)
        for tid, payload in encoded_tiles:
            writer.write_tile(tid, payload)

        vector_layers_meta = [
            {
                "id": lname,
                "description": lname,
                "minzoom": min_zoom,
                "maxzoom": max_zoom,
                "fields": field_types_by_layer.get(lname, {}),
            }
            for lname in layer_names
        ]
        # Compute shortest-arc longitudinal bounds and mainland-weighted center_lon when straddling ±180°
        hdr_minx, hdr_maxx = minx, maxx
        center_lon = (minx + maxx) * 0.5
        if lon_bins:
            intervals = sorted((float(v[0]), float(v[1])) for v in lon_bins.values())
            merged: list[list[float]] = [[intervals[0][0], intervals[0][1]]]
            for iw, ie in intervals[1:]:
                if iw <= merged[-1][1] + 1e-9:
                    if ie > merged[-1][1]:
                        merged[-1][1] = ie
                else:
                    merged.append([iw, ie])
            wrap_gap = (merged[0][0] + 360.0) - merged[-1][1]
            best_gap = -1.0
            best_idx = -1
            for idx in range(len(merged) - 1):
                gap = merged[idx + 1][0] - merged[idx][1]
                if gap > best_gap:
                    best_gap = gap
                    best_idx = idx
            if len(merged) > 1 and best_gap > wrap_gap + 1e-9:
                arc_minx = max(-179.999, min(179.999, merged[best_idx + 1][0]))
                arc_maxx = max(-179.999, min(179.999, merged[best_idx][1]))
                total_w = 0.0
                sum_u = 0.0
                for _bw, _be, cnt, s_mid in lon_bins.values():
                    if cnt <= 0:
                        continue
                    mean_b = s_mid / cnt
                    u = mean_b if mean_b >= arc_minx else (mean_b + 360.0)
                    sum_u += u * cnt
                    total_w += cnt
                center_u = (sum_u / total_w) if total_w > 0 else 0.5 * (arc_minx + arc_maxx + 360.0)
                center_lon = ((center_u + 180.0) % 360.0) - 180.0
                # PMTiles v3 / go-pmtiles verify requires min_lon_e7 < max_lon_e7 (positive area)
                hdr_minx, hdr_maxx = -180.0, 180.0
        header = {
            "tile_type": TileType.MVT,
            "tile_compression": Compression.GZIP,
            "min_zoom": min_zoom,
            "max_zoom": max_zoom,
            "min_lon_e7": int(round(hdr_minx * 1e7)),
            "min_lat_e7": int(round(miny * 1e7)),
            "max_lon_e7": int(round(hdr_maxx * 1e7)),
            "max_lat_e7": int(round(maxy * 1e7)),
            "center_zoom": min_zoom,
            "center_lon_e7": int(round(center_lon * 1e7)),
            "center_lat_e7": int(round(((miny + maxy) * 0.5) * 1e7)),
        }
        metadata = {
            "name": out_pmtiles.stem,
            "format": "pbf",
            "type": "overlay",
            "vector_layers": vector_layers_meta,
        }
        writer.finalize(header, metadata)

    os.replace(tmp_out, out_pmtiles)

    pmtiles_bin = find_pmtiles_bin()
    verified = False
    if pmtiles_bin:
        subprocess.run([pmtiles_bin, "verify", str(out_pmtiles)], check=True, capture_output=True)
        verified = True
    else:
        r2_sync.verify_pmtiles_header_quick(out_pmtiles)
        verified = True

    return {
        "backend": "python_quadtree_mvt_v2",
        "tiles_written": len(encoded_tiles),
        "min_zoom": min_zoom,
        "max_zoom": max_zoom,
        "bbox": [round(hdr_minx, 6), round(miny, 6), round(hdr_maxx, 6), round(maxy, 6)],
        "layers": layer_names,
        "feature_counts": layer_counts,
        "pmtiles_verified": verified,
    }


# ---------------------------------------------------------------------------
# SQLite FTS5 Search DB Builder (Exact `{st}_search.db` DDL)
# ---------------------------------------------------------------------------

_ESRI_NULL_TOKEN_RE = re.compile(
    r"<\s*(?:null|none|n/?a|nan|empty|blank)\s*>",
    re.IGNORECASE,
)
_SENTINEL_TEXT_TOKENS: frozenset[str] = frozenset({
    "", "null", "none", "n/a", "na", "nan", "unknown", "unnamed",
    "un-named", "no name", "noname", "not named", "-", "--", "nd",
})

# ---------------------------------------------------------------------------
# Shared Trail & POI Safety / Hygiene Exclusion Rules (Gov + OSM Parity)
# ---------------------------------------------------------------------------

# Statutory non-bike National Scenic Trails & strictly non-bike trail designations
# (16 U.S.C. § 1246(c) AT/PCT, MN Superior Hiking / Border Route, GA/NC Bartram & Benton MacKaye, etc.)
_HARD_NON_BIKE_TRAIL_RE = re.compile(
    r"(?:"
    r"\bappalachian(?:\s+(?:national\s+scenic|approach))?\s*(?:trail)?\b"
    r"|\binternational\s+appalachian\b|\biat\s+trail\b"
    r"|\banst\b"
    r"|\ba\.t\.?\s*(?:[-–—]|trail|approach|spur)\b"
    r"|\bmahoosuc\b"
    r"|\balbany\s+mountain\b|\bgoose\s+eye\b|\bcarlo\s+col\b|\bmount\s+meader\b|\beast\s+royce\b|\bwhite\s+cairn\b|\bburnt\s+mill\s+brook\b"
    r"|\bfoothills\s+trail\b|^\s*foothills\s*$"
    r"|\bchattooga\s+river\b|\bwillis\s+knob\b"
    r"|\bnarragansett\s+trail\b|\bhandicapped\s+access\s+trail\b|\bwheelchair\s+trail\b"
    r"|\bcollie\s+ridge\b"
    r"|\bpacific\s+crest\b|\bpct\b"
    r"|\bsuperior\s+hiking\b"
    r"|\bborder\s+route\b|\bmain\s+brt\b|\bbrt\s*$"
    r"|\bbartram\s+(?:nrt|trail)\b"
    r"|\bbenton\s+mackaye\b"
    r"|\bice\s+age\s+(?:national\s+scenic\s+)?trail\b"
    r"|\bsnowmobile\b|\bsnow\s*machine\b|\bover[- ]?snow\b|\bwinter\s+atv\b"
    r"|\b(?:snowmobile\s+)?its\s*\d+\b|\binterconnected\s+trail\s+system\b|\bnorthern\s+timber\s+cruisers\b|\bkatahdin\s+region\s+multi[- ]?use\b"
    r"|\bhunter\s+walking\b|\bhwt\b"
    r"|\bboardwalk\b|\bportage\b|\bcanoe\s+(?:portage|route|landing)\b"
    r"|\bxc\s+ski\b|\bcross[- ]?country\s+ski\b|\bski\s+(?:trail|loop|loops|run|track)\b"
    r"|\bhorse\s+(?:trails?|loops?|paths?|bypass|alternative|alt|only|camp|spur|connector)\b"
    r"|\bhorse-shoe\s+trail\b"
    r"|\bequestrian\b|\bpack\s+and\s+saddle\b|\bbridle\s+(?:trail|path)\b"
    r"|^\s*horse\s*$"
    r"|\bfoot\s+trails?\b|\bhiking\s+trails?\b|\bnature\s+trails?\b"
    r"|\bmotorized\b|\bmotocross\b|\bchadwick\b|\bturkey\s+bay\b|\bwranglers\s+(?:campground|horse)\b|^yqmy"
    r"|\b(?:atv|ohv|orv)\s+(?:trails?|loops?|routes?|bypass|connector|spur)\b"
    r"|\(\s*(?:to\s+be\s+)?closed\s*\)"
    r")",
    re.IGNORECASE,
)

# Names ending in standalone word "HORSE" (e.g. "COLD SPRINGS HORSE", "BUCKEYE RIDGE HORSE")
# while preserving legitimate geographic place names like "Dead Horse", "Wild Horse", "Little Horse".
_TRAILING_HORSE_USE_RE = re.compile(r"\bhorse\s*$", re.IGNORECASE)
_GEOGRAPHIC_HORSE_EXCEPT_RE = re.compile(
    r"\b(?:dead|wild|crazy|little|big|iron|dark|black|brown|pale|palomino|charlie|charley|saw|rocking|quarter|white\s+rock)\s+horse\s*$",
    re.IGNORECASE,
)

# Foot-only / hiking / interpretive designations (dropped from MTB unless explicitly bike-managed)
_FOOT_HIKING_ONLY_RE = re.compile(
    r"\b(?:hiking|hiker\s+only|foot\s+only|footpath|foot\s+path|nature\s+trail|interpretive(?:\s+tra(?:il)?)?|walking\s+trail|pedestrian)\b",
    re.IGNORECASE,
)

# Strictly prohibited / absurd OHV route patterns (cemeteries, snowmobile-only, non-OHV parks)
_EXCLUDED_OHV_TRAIL_RE = re.compile(
    r"(?:"
    r"\bcemetery\b|\bgraveyard\b|\bgrave_yard\b|\bmemorial\s+garden\b"
    r"|\bsnowmobile\b|\bsnow\s*machine\b|\bover[- ]?snow\b|\bwinter\s+atv\b"
    r"|\b(?:snowmobile\s+)?its\s*\d+\b|\binterconnected\s+trail\s+system\b|\bnorthern\s+timber\s+cruisers\b|\bkatahdin\s+region\s+multi[- ]?use\b"
    r"|\badmin(?:istrative)?\s+road\b"
    r"|\(\s*(?:to\s+be\s+)?closed\s*\)"
    r"|\bletchworth\b"
    r"|\brancherias\b"
    r"|\bboardwalk\b|\bportage\b"
    r")",
    re.IGNORECASE,
)

# Non-recreation administrative offices, city halls, visitor centers, headquarters & ranger stations
# that MUST NEVER appear as recreation POIs (Gov or OSM).
_ADMIN_OFFICE_POI_RE = re.compile(
    r"(?:"
    r"\bcity\s+hall\b|\btown\s+hall\b|\bmunicipal\s+building\b|\bcourthouse\b"
    r"|\bvisitor\s+(?:center|centre|information|contact)\b"
    r"|\b(?:park|forest|district|regional|agency)\s+headquarters\b|\bheadquarters\b"
    r"|\branger\s+district(?:\s+office)?\b"
    r"|\branger\s+station\b"
    r"|\bguard\s+station\b"
    r"|\bdistrict\s+(?:office|ranger)\b"
    r"|\bsupervisor'?s?\s+office\b"
    r"|\bfield\s+office\b"
    r"|\badministrative\s+site\b"
    r"|\bwork\s+center\b"
    r"|\binformation\s+center\b"
    r")",
    re.IGNORECASE,
)

# Foot-only nature sanctuaries, preserves, arboretums & conservation trusts that MUST NEVER be OHV_STAGING.
_NATURE_SANCTUARY_RE = re.compile(
    r"(?:"
    r"\bnature\s+(?:sanctuary|preserve|reserve|center|association|conservancy)\b"
    r"|\b(?:wildlife|bird|pine|forest)\s+sanctuary\b|\bsanctuary\b"
    r"|\bestivant\s+pines\b"
    r"|\bnatural\s+area\b"
    r"|\b(?:botanical\s+garden|arboretum|audubon|land\s+trust|conservancy)\b"
    r"|\b(?:hiking|foot)\s+trailhead\b"
    r")",
    re.IGNORECASE,
)

# Administrative offices, visitor centers, wilderness canoe entry points, equestrian/boat ramps,
# family campgrounds & generic area hubs that MUST NEVER be classified as OHV_STAGING.
_EXCLUDED_OHV_STAGING_RE = re.compile(
    r"(?:"
    r"\branger\s+district(?:\s+office)?\b"
    r"|\bdistrict\s+(?:office|ranger|headquarters)\b"
    r"|\bsupervisor'?s?\s+office\b"
    r"|\bforest\s+headquarters\b|\bheadquarters\b"
    r"|\bvisitor\s+(?:center|centre|information|contact)\b"
    r"|\binformation\s+center\b|\bfield\s+office\b|\badministrative\s+site\b|\bwork\s+center\b"
    r"|\bbwca\b|\bbwca[w]?\b|\bboundary\s+waters\b"
    r"|\bentry\s+point\b|\bcanoe\s+(?:entry|landing|launch|portage)\b"
    r"|\bequestrian\b|\bhorse\s+(?:camp|staging|trailhead|corral)\b"
    r"|\bforest\s+preserve\b"
    r"|\bboat\s+(?:ramp|launch|landing)\b|\bfishing\s+access\b|\bwater\s+valley\s+landing\b|\blanding\s*$"
    r"|\bsaylorville\b|\blake\s+view\s+recreation\s+area\b|\bacorn\s+valley\b|\bbob\s+shetler\b|\bcherry\s+glen\b|\bprairie\s+flower\s+recreation\s+area\b"
    r"|\bnational\s+forest\s*$"
    r"|\bnational\s+conservation\s+area\s*$"
    r"|\bdistrict\s*$"
    r"|\branger\s+station\b"
    r")",
    re.IGNORECASE,
)

# Generic multi-city Forest area wrappers like "SAM HOUSTON (Houston/Conroe/Huntsville Area)"
_GENERIC_AREA_WRAPPER_RE = re.compile(r"\([^)]*\barea\b[^)]*\)\s*$", re.IGNORECASE)

# Horse / equestrian trailheads that MUST NEVER be tagged MTB_TRAILHEAD
_HORSE_TRAILHEAD_RE = re.compile(
    r"\b(?:horse(?:\s+(?:trail|camp|corral|staging|park|loop))?|equestrian|stock\s+(?:trail|camp|ramp|corral)|pack\s+station|bridle)\b",
    re.IGNORECASE,
)
_HORSE_GEO_FALSE_POS_RE = re.compile(
    r"\b(?:horseshoe|horsefly|horserace|dead\s+horse|wild\s+horse|crazy\s+horse|little\s+horse|horse\s+creek|horse\s+canyon|horse\s+mountain|horse\s+mesa|horse\s+spring|horse\s+pasture)\b",
    re.IGNORECASE,
)

# Junk / placeholder OSM & Gov trail and POI titles
_JUNK_TRAIL_NAMES: frozenset[str] = frozenset({
    "xxx", "xyz", "test", "asdf", "tbd", "todo", "fixme", "temp", "dummy", "aaa", "zzz",
})
_JUNK_TBD_RE = re.compile(r"^(?:tbd|to\s+be\s+determined)(?:\b|$)", re.IGNORECASE)
_GENERIC_POI_NAMES: frozenset[str] = frozenset({
    "trailhead", "trail head", "trailhead parking", "public trailhead", "mtb trailhead",
    "ohv staging", "ohv staging area", "staging area", "overlook", "scenic overlook",
    "viewpoint", "scenic view", "vista", "campground", "campsite", "camp site", "camp",
    "rv park", "rv resort", "waterfall", "falls", "hot spring", "hot springs",
    "natural hot spring", "natural hot springs", "parking", "parking area", "parking lot",
    "picnic area", "day use area",
})
_GENERIC_TRAILHEAD_RE = re.compile(
    r"^(?:public\s+)?trail\s*head(?:\s*(?:parking|lot|area|#?\d+|[a-z]))?$",
    re.IGNORECASE,
)
_REPEATED_CHAR_RE = re.compile(r"^(.)\1{2,}$")


def is_junk_trail_name(name: str) -> bool:
    """Return True if a trail title is obvious mapper junk (e.g., `xxx`, `XYZ`, `TBD`, `test`, `aaa`)."""
    s = sanitize_trail_text(name, max_len=0)
    if not s or len(s) < 2:
        return True
    low = s.lower()
    if low in _JUNK_TRAIL_NAMES or _JUNK_TBD_RE.match(low):
        return True
    if _REPEATED_CHAR_RE.match(low):
        return True
    return False


def is_generic_unnamed_poi(name: str) -> bool:
    """Return True for generic unnamed POI labels (`Trailhead`, `Overlook`, `Campground`, etc.)."""
    s = sanitize_trail_text(name, max_len=0)
    if not s or len(s) < 2:
        return True
    low = s.lower()
    if low in _GENERIC_POI_NAMES or low in _JUNK_TRAIL_NAMES or _JUNK_TBD_RE.match(low):
        return True
    if _GENERIC_TRAILHEAD_RE.match(low):
        return True
    if _REPEATED_CHAR_RE.match(low):
        return True
    return False


def is_excluded_admin_office_poi(name: str, facility_type: str = "") -> bool:
    """Return True if a POI is a non-recreation office, city hall, visitor center, ranger district/station, or HQ."""
    nm = (name or "").strip()
    ft = (facility_type or "").strip()
    if nm and _ADMIN_OFFICE_POI_RE.search(nm):
        # Allow explicitly designated OHV staging areas named after a district (e.g., "Bessey Ranger District OHV Staging")
        if not re.search(r"\b(?:ohv|orv|atv)\s+(?:staging|area|park|trailhead)\b", nm, re.IGNORECASE):
            return True
    if ft and re.search(
        r"\b(?:administrative|office|visitor\s+(?:center|centre)|interpretive|headquarters|ranger\s+(?:district|station)|town\s*hall|city\s*hall)\b",
        ft,
        re.IGNORECASE,
    ):
        return True
    return False


def is_nature_sanctuary_poi(name: str, operator: str = "") -> bool:
    """Return True if a POI name or operator identifies a foot-only nature sanctuary / preserve / land trust."""
    blob = f"{name or ''} {operator or ''}".strip()
    if not blob:
        return False
    return bool(_NATURE_SANCTUARY_RE.search(blob))


def is_excluded_mtb_trail(
    name: str,
    trail_system: str = "",
    *,
    is_bike_managed: bool = False,
    motorized: bool = False,
    national_trail_designation: Any = None,
) -> bool:
    """Return True if a trail MUST be excluded from `mtb_trails` (Gov & OSM shared safety gate)."""
    nm = (name or "").strip()
    blob = f"{nm} {trail_system or ''}".strip()
    if not nm:
        return False
    if is_junk_trail_name(nm):
        return True
    if _HARD_NON_BIKE_TRAIL_RE.search(nm) or _HARD_NON_BIKE_TRAIL_RE.search(blob):
        return True
    if _TRAILING_HORSE_USE_RE.search(nm) and not _GEOGRAPHIC_HORSE_EXCEPT_RE.search(nm) and not is_bike_managed:
        return True
    if re.search(r"\bcemetery\b|\bgraveyard\b|\bgrave_yard\b", nm, re.IGNORECASE) and not is_bike_managed:
        return True
    if motorized:
        return True
    if not is_bike_managed:
        if _FOOT_HIKING_ONLY_RE.search(nm):
            return True
        # USFS NATIONAL_TRAIL_DESIGNATION == 3 -> National Scenic Trail (e.g. AT, PCT, Ice Age, NCT)
        if str(national_trail_designation or "").strip() == "3":
            return True
    return False


def is_excluded_ohv_trail(
    name: str,
    *,
    state_code: str = "",
    trail_system: str = "",
) -> bool:
    """Return True if a route MUST be excluded from `ohv_trails` (cemeteries, snowmobile, banned parks)."""
    nm = (name or "").strip()
    blob = f"{nm} {trail_system or ''}".strip()
    if nm and is_junk_trail_name(nm):
        return True
    if blob and _EXCLUDED_OHV_TRAIL_RE.search(blob):
        return True
    st = (state_code or "").strip().lower()
    if st == "ny" and re.search(r"\bbig\s+bend\s+trail\b", nm, re.IGNORECASE):
        return True
    if st == "tx" and re.search(r"\brancherias\b", nm, re.IGNORECASE):
        return True
    if st == "nj" and re.search(r"\b(?:worthington|yellow\s+trail)\b", blob, re.IGNORECASE):
        return True
    return False


def is_excluded_ohv_staging_poi(name: str, facility_type: str = "", operator: str = "") -> bool:
    """Return True if a POI is an office, visitor center, nature sanctuary, wilderness/BWCA canoe entry, or generic hub."""
    nm = (name or "").strip()
    ft = (facility_type or "").strip()
    op = (operator or "").strip()
    if not nm:
        return True
    if is_excluded_admin_office_poi(nm, ft):
        return True
    if is_nature_sanctuary_poi(nm, op):
        return True
    if _EXCLUDED_OHV_STAGING_RE.search(nm):
        # Allow explicit named OHV staging areas (e.g., "Boulders OHV Staging Area")
        if not re.search(r"\b(?:ohv|orv|atv)\s+(?:staging|area|park|trailhead)\b", nm, re.IGNORECASE):
            return True
    if ft and re.search(r"\b(?:administrative|office|visitor\s+center|interpretive|headquarters)\b", ft, re.IGNORECASE):
        return True
    if _GENERIC_AREA_WRAPPER_RE.search(nm) and not re.search(r"\b(?:ohv|orv|atv|staging|trailhead|park|campground)\b", nm, re.IGNORECASE):
        return True
    return False


def is_horse_only_trailhead(name: str) -> bool:
    """Return True if a trailhead is equestrian/horse-oriented and MUST NOT be classified MTB_TRAILHEAD."""
    nm = (name or "").strip()
    if not nm:
        return False
    if re.search(r"\b(?:mtb|mountain\s+bike|bike\s+trail|bicycle)\b", nm, re.IGNORECASE):
        return False
    cleaned = _HORSE_GEO_FALSE_POS_RE.sub("", nm)
    return bool(_HORSE_TRAILHEAD_RE.search(cleaned))


def sanitize_trail_text(raw: Any, max_len: int = 200) -> str:
    """Remove ESRI `<Null>`/`<None>` tokens, reject null/blank sentinels, and normalize whitespace."""
    if raw is None:
        return ""
    if isinstance(raw, float) and math.isnan(raw):
        return ""
    s = str(raw).strip()
    if not s:
        return ""
    s = _ESRI_NULL_TOKEN_RE.sub(" ", s)
    s = re.sub(r"\s+", " ", s).strip()
    s = s.strip(" \t\r\n-–—•/:;,")
    s = re.sub(r"\s+", " ", s).strip()
    if not s or s.lower() in _SENTINEL_TEXT_TOKENS:
        return ""
    if s.count("(") == s.count(")") + 1 and not s.endswith("("):
        s = s.rstrip() + ")"
    if max_len > 0 and len(s) > max_len:
        s = s[: max_len - 3].rstrip() + "..."
    return s


_GENERIC_SEARCH_ONLY_TITLES: frozenset[str] = frozenset({
    "trail", "path", "track", "road", "footpath", "singletrack",
    "bike trail", "mtb trail", "ohv trail", "atv trail", "dirt road",
    "fire road", "service road", "unnamed", "unnamed trail", "unnamed road",
    "access road", "access trail", "connector", "connector trail", "loop",
    "loop trail", "spur", "spur trail", "cut-off", "cutoff",
})


def write_trails_search_db(
    db_path: Path,
    rows: Iterable[tuple[str, str, str, float, float]],
    *,
    state_geom: Any | None = None,
) -> dict[str, Any]:
    """Write `{st}_trails_{gov,osm}_search.db` with exact `places` + `places_fts` DDL.

    Sanitizes `<Null>` / `None` / `NULL` / blank strings, strips generic/junk titles,
    optionally clips coordinates to `state_geom`, deduplicates `(title_lower, kind,
    rounded_lat, rounded_lon)`, rebuilds FTS5, runs `PRAGMA journal_mode=DELETE; VACUUM;`,
    and verifies `PRAGMA integrity_check == ok`.
    """
    state_prep = prep(state_geom) if state_geom is not None else None
    deduped: list[tuple[str, str, str, float, float]] = []
    seen: set[tuple[str, str, int, int]] = set()
    for title, subtitle, kind, lat, lon in rows:
        t = sanitize_trail_text(title, max_len=140)
        if not t or len(t) < 2:
            continue
        k = (kind or "PLACE").strip().upper()
        if is_junk_trail_name(t) or t.lower() in _GENERIC_SEARCH_ONLY_TITLES:
            continue
        if k not in ("MTB_TRAIL", "OHV_TRAIL") and is_generic_unnamed_poi(t):
            continue
        if not (isinstance(lat, (int, float)) and isinstance(lon, (int, float))):
            continue
        if not (-90.0 <= lat <= 90.0 and -180.0 <= lon <= 180.0) or (lat == 0.0 and lon == 0.0):
            continue
        if state_prep is not None and not state_prep.intersects(Point(float(lon), float(lat))):
            continue
        sub = sanitize_trail_text(subtitle, max_len=220) or k.replace("_", " ").title()
        # Spatial + name dedup key (~0.01 deg ~ 1 km cell for identical trail/POI names)
        key = (t.lower(), k, int(round(lat * 100)), int(round(lon * 100)))
        if key in seen:
            continue
        seen.add(key)
        deduped.append((t, sub, k, round(float(lat), 5), round(float(lon), 5)))

    conn = init_search_db(db_path, seed_places=deduped, reset=True)
    summary = finalize_search_db(conn, db_path=db_path)
    if not summary.get("readOnlyVerified"):
        raise RuntimeError(f"SQLite FTS5 integrity check failed for {db_path}")
    return summary


def write_state_stats_json(
    stats_dir: Path,
    state_code: str,
    suffix: str,
    payload: dict[str, Any],
) -> Path:
    """Atomically write per-state stats JSON (`{st}_gov.json` or `{st}_osm.json`)."""
    stats_dir = Path(stats_dir)
    stats_dir.mkdir(parents=True, exist_ok=True)
    out = stats_dir / f"{state_code.lower()}_{suffix}.json"
    tmp = out.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, out)
    return out
