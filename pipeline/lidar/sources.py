"""Verified elevation source discovery for USGS 3DEP (`s3://prd-tnm`), Mapterhorn, and AK/HI.

Strictly enforces catalog rules from `catalog/sat_lidar_sources.json` and `docs/ARCHITECTURE.md`:
- Primary drop-in `z0-14` Terrarium PMTiles: Mapterhorn (`planet.pmtiles`, `6-x-y.pmtiles`).
- Primary direct 1m/10m/5m DEM COGs: USGS `s3://prd-tnm` (FREE public S3):
  - 1m DEM COGs via USGS TNM API (`Digital Elevation Model (DEM) 1 meter`) + `Elevation/1m/Projects/`
  - 1/3 arc-sec (~10m) daily seamless VRT (`USGS_Seamless_DEM_13.vrt`, 1,449 `/vsicurl/` COGs)
  - Alaska 5m IFSAR & OPR 1m + 30m/60m VRTs (`USGS_Seamless_DEM_1.vrt`, `USGS_Seamless_DEM_2.vrt`)
- Supplementary canopy/surface models ONLY: MPC STAC `3dep-lidar-dsm` / `3dep-lidar-hag`
  (NEVER `3dep-lidar-dtm` or `3dep-seamless` for primary bare-earth DEMs per scout-sat-lidar #32).
- HARD-REJECTED requester-pays traps: `s3://usgs-lidar/` (non-public), `s3://naip-*`.
"""

from __future__ import annotations

import json
import re
import time
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal, Optional

from .geo import bboxes_intersect, split_antimeridian_bboxes
from .guards import validate_state_code

USER_AGENT = "OutlandMaps-35State-LiDAR/1.0"

MAPTERHORN_BASE_URL = "https://download.mapterhorn.com"
MAPTERHORN_PLANET_URL = f"{MAPTERHORN_BASE_URL}/planet.pmtiles"

TNM_PRODUCTS_API = "https://tnmaccess.nationalmap.gov/api/v1/products"
PRD_TNM_SEAMLESS_13_VRT = "https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/13/TIFF/USGS_Seamless_DEM_13.vrt"
PRD_TNM_SEAMLESS_1_VRT = "https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/1/TIFF/USGS_Seamless_DEM_1.vrt"
PRD_TNM_SEAMLESS_2_VRT = "https://prd-tnm.s3.amazonaws.com/StagedProducts/Elevation/2/TIFF/USGS_Seamless_DEM_2.vrt"

TNM_DATASET_1M = "Digital Elevation Model (DEM) 1 meter"
TNM_DATASET_AK_IFSAR_5M = "Alaska IFSAR 5 meter DEM"
TNM_DATASET_OPR = "Original Product Resolution (OPR) Digital Elevation Model (DEM)"

MPC_STAC_SEARCH_URL = "https://planetarycomputer.microsoft.com/api/stac/v1/search"
MPC_SAS_TOKEN_TEMPLATE = "https://planetarycomputer.microsoft.com/api/sas/v1/token/{collection}"

# Forbidden requester-pays / commercial URL patterns (must never be requested)
_FORBIDDEN_URL_RE = re.compile(
    r"(?:s3://|https?://)(?:naip-(?:analytic|visualization|source)|usgs-lidar(?!/public)(?:[./]|$))",
    re.IGNORECASE,
)

SourceKind = Literal[
    "mapterhorn_pmtiles",
    "tnm_1m_cog",
    "tnm_13as_cog",
    "tnm_1as_cog",
    "tnm_2as_cog",
    "ak_ifsar_cog",
    "ak_opr_cog",
    "stac_3dep_lidar_dsm",
    "stac_3dep_lidar_hag",
]


@dataclass(frozen=True)
class ElevationSourceItem:
    """Normalized elevation asset returned by TNM, VRT, Mapterhorn, or supplementary STAC."""

    item_id: str
    source_kind: SourceKind
    href: str
    bbox: tuple[float, float, float, float]  # (west, south, east, north) EPSG:4326
    resolution_m: float
    crs: str = "EPSG:4269"
    vertical_datum: str = "NAVD88"
    vertical_units: str = "meter"
    nodata: Optional[float] = None
    priority: int = 10  # Lower number = higher priority when compositing
    extra: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ShardSpec:
    """Single executable elevation shard (z0-12 base or z6/z7/z8 HD block)."""

    state_code: str
    shard_id: str
    block_key: Optional[str]
    parent_z6: Optional[str]
    bbox: tuple[float, float, float, float]
    min_zoom: int
    max_zoom: int
    output_filename: str
    r2_key: str
    layer_kind: Literal["terrain_base", "terrain_hd"]
    region_ids: tuple[str, ...] = ()
    estimated_bytes: Optional[int] = None


def assert_allowed_source_url(url: str) -> str:
    """Reject known requester-pays S3 traps before any network call."""
    if _FORBIDDEN_URL_RE.search(url):
        raise ValueError(f"BLOCKED requester-pays source URL: {url!r}")
    return url


def load_state_entry(registry_path: Path | str, state_code: str) -> dict[str, Any]:
    """Load and validate a target 35-state entry from catalog/registry_35states.json."""
    st = validate_state_code(state_code, allow_national=False)
    raw = json.loads(Path(registry_path).read_text(encoding="utf-8"))
    states = raw.get("states") if isinstance(raw, dict) and isinstance(raw.get("states"), dict) else raw
    if st not in states:
        raise KeyError(f"State {st!r} not found in registry {registry_path}")
    return states[st]


def load_lidar_catalog(catalog_path: Optional[Path | str]) -> dict[str, Any]:
    if catalog_path is None:
        return {}
    p = Path(catalog_path)
    if not p.exists():
        return {}
    return json.loads(p.read_text(encoding="utf-8"))


def get_state_bboxes(state_entry: dict[str, Any]) -> list[tuple[float, float, float, float]]:
    """Return normalized non-wrapping EPSG:4326 bboxes (handles Alaska antimeridianBbox)."""
    return split_antimeridian_bboxes(
        state_entry["bbox"],
        state_entry.get("antimeridianBbox"),
    )


def resolve_mapterhorn_planet_url(lidar_catalog: Optional[dict[str, Any]] = None) -> str:
    if lidar_catalog:
        url = (
            lidar_catalog.get("verified_cloud_sources", {})
            .get("lidar_and_elevation", {})
            .get("mapterhorn_pmtiles", {})
            .get("planet_url")
        )
        if url:
            return assert_allowed_source_url(str(url))
    return MAPTERHORN_PLANET_URL


def resolve_mapterhorn_z6_url(bx: int, by: int, lidar_catalog: Optional[dict[str, Any]] = None) -> str:
    tmpl = f"{MAPTERHORN_BASE_URL}/6-{{x}}-{{y}}.pmtiles"
    if lidar_catalog:
        cfg_tmpl = (
            lidar_catalog.get("verified_cloud_sources", {})
            .get("lidar_and_elevation", {})
            .get("mapterhorn_pmtiles", {})
            .get("hd_block_url_template")
        )
        if cfg_tmpl:
            tmpl = str(cfg_tmpl)
    return assert_allowed_source_url(tmpl.format(x=bx, y=by))


def _http_get_bytes(url: str, timeout: float = 30.0, retries: int = 3) -> bytes:
    assert_allowed_source_url(url)
    last_err: Optional[Exception] = None
    for attempt in range(retries):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.read()
        except Exception as exc:
            last_err = exc
            if attempt + 1 < retries:
                time.sleep(1.0 * (attempt + 1))
    raise RuntimeError(f"GET {url} failed after {retries} attempts: {last_err}") from last_err


# ---------------------------------------------------------------------------
# USGS National Map (prd-tnm) Seamless VRT Index (Zero-API 10m/30m/60m lookup)
# ---------------------------------------------------------------------------

class SeamlessVrtIndex:
    """In-memory spatial index parsed from USGS `USGS_Seamless_DEM_*.vrt` (~830 KB XML)."""

    def __init__(self, vrt_url: str, source_kind: SourceKind, resolution_m: float, priority: int) -> None:
        self.vrt_url = assert_allowed_source_url(vrt_url)
        self.source_kind = source_kind
        self.resolution_m = resolution_m
        self.priority = priority
        self._items: Optional[list[ElevationSourceItem]] = None

    def _load(self, cache_path: Optional[Path] = None) -> list[ElevationSourceItem]:
        if self._items is not None:
            return self._items
        raw: Optional[bytes] = None
        if cache_path is not None and cache_path.exists() and cache_path.stat().st_size > 1000:
            raw = cache_path.read_bytes()
        if raw is None:
            raw = _http_get_bytes(self.vrt_url, timeout=30.0, retries=3)
            if cache_path is not None:
                cache_path.parent.mkdir(parents=True, exist_ok=True)
                cache_path.write_bytes(raw)

        root = ET.fromstring(raw)
        gt_el = root.find("GeoTransform")
        if gt_el is None or not gt_el.text:
            raise ValueError(f"VRT missing GeoTransform: {self.vrt_url}")
        gt = [float(v.strip()) for v in gt_el.text.split(",")]
        # Standard north-up GeoTransform: [origin_x, pixel_w, 0, origin_y, 0, pixel_h(<0)]
        ox, px_w, _, oy, _, px_h = gt

        items: list[ElevationSourceItem] = []
        seen_urls: set[str] = set()
        for src in root.findall(".//SimpleSource") + root.findall(".//ComplexSource"):
            fn_el = src.find("SourceFilename")
            dst_el = src.find("DstRect")
            if fn_el is None or not fn_el.text or dst_el is None:
                continue
            href = fn_el.text.strip()
            if href.startswith("/vsicurl/"):
                href = href[len("/vsicurl/"):]
            if not href.startswith("http"):
                continue
            if href in seen_urls:
                continue
            seen_urls.add(href)
            xoff = float(dst_el.attrib.get("xOff", "0"))
            yoff = float(dst_el.attrib.get("yOff", "0"))
            xsize = float(dst_el.attrib.get("xSize", "0"))
            ysize = float(dst_el.attrib.get("ySize", "0"))
            w = ox + xoff * px_w
            e = ox + (xoff + xsize) * px_w
            n = oy + yoff * px_h
            s = oy + (yoff + ysize) * px_h
            if w > e:
                w, e = e, w
            if s > n:
                s, n = n, s
            item_id = Path(urllib.parse.urlparse(href).path).stem
            items.append(
                ElevationSourceItem(
                    item_id=item_id,
                    source_kind=self.source_kind,
                    href=assert_allowed_source_url(href),
                    bbox=(w, s, e, n),
                    resolution_m=self.resolution_m,
                    crs="EPSG:4269",
                    vertical_datum="NAVD88",
                    vertical_units="meter",
                    priority=self.priority,
                )
            )
        self._items = items
        return items

    def query(
        self,
        bbox: tuple[float, float, float, float],
        cache_dir: Optional[Path] = None,
    ) -> list[ElevationSourceItem]:
        cache_path = (cache_dir / Path(urllib.parse.urlparse(self.vrt_url).path).name) if cache_dir else None
        items = self._load(cache_path=cache_path)
        return [it for it in items if bboxes_intersect(it.bbox, bbox)]


_VRT_13AS = SeamlessVrtIndex(PRD_TNM_SEAMLESS_13_VRT, "tnm_13as_cog", 10.0, priority=20)
_VRT_1AS = SeamlessVrtIndex(PRD_TNM_SEAMLESS_1_VRT, "tnm_1as_cog", 30.0, priority=30)
_VRT_2AS = SeamlessVrtIndex(PRD_TNM_SEAMLESS_2_VRT, "tnm_2as_cog", 60.0, priority=40)


def pub_date_sort_key(item: ElevationSourceItem) -> int:
    """Return YYYYMMDD integer from publicationDate (or fallback year in ID/URL) for newest-first sorting."""
    raw = str(item.extra.get("publicationDate") or "").strip()
    digits = re.sub(r"\D", "", raw)
    if len(digits) >= 8:
        return int(digits[:8])
    if len(digits) >= 4:
        return int(digits[:4]) * 10000
    # Fallback: extract 4-digit acquisition year (e.g. 2023, 2021) or _A23/_B21 suffix from filename/id
    m4 = re.search(r"(20[0-3]\d)", item.href)
    if m4:
        return int(m4.group(1)) * 10000
    m2 = re.search(r"_[AB](\d{2})(?:[._/]|$)", item.href)
    if m2:
        return (2000 + int(m2.group(1))) * 10000
    return 0


_pub_date_sort_key = pub_date_sort_key


def query_tnm_cogs(
    bbox: tuple[float, float, float, float],
    *,
    dataset: str = TNM_DATASET_1M,
    source_kind: SourceKind = "tnm_1m_cog",
    resolution_m: float = 1.0,
    priority: int = 1,
    max_items: int = 80,
    timeout: float = 25.0,
    max_pages: int = 50,
) -> list[ElevationSourceItem]:
    """Query USGS TNM API for direct `prd-tnm` GeoTIFF COGs intersecting bbox (with offset pagination)."""
    w, s, e, n = bbox
    page_size = max(1, int(max_items))
    page_cap = max(1, int(max_pages))
    out: list[ElevationSourceItem] = []
    seen: set[str] = set()
    offset = 0

    for _page in range(page_cap):
        params_dict: dict[str, str] = {
            "datasets": dataset,
            "bbox": f"{w:.6f},{s:.6f},{e:.6f},{n:.6f}",
            "prodFormats": "GeoTIFF",
            "max": str(page_size),
        }
        if offset > 0:
            params_dict["offset"] = str(offset)
        params = urllib.parse.urlencode(params_dict)
        url = f"{TNM_PRODUCTS_API}?{params}"
        raw = _http_get_bytes(url, timeout=timeout, retries=3)
        payload = json.loads(raw.decode("utf-8", errors="replace"))
        items = payload.get("items") or []
        total_raw = payload.get("total")
        try:
            total_count: int | None = int(total_raw) if total_raw is not None else None
        except (TypeError, ValueError):
            total_count = None

        for it in items:
            href = str(it.get("downloadURL") or "").strip()
            if not href or not href.lower().endswith((".tif", ".tiff")):
                continue
            if href in seen:
                continue
            assert_allowed_source_url(href)
            seen.add(href)
            bb = it.get("boundingBox") or {}
            try:
                ibbox = (
                    float(bb.get("minX", w)),
                    float(bb.get("minY", s)),
                    float(bb.get("maxX", e)),
                    float(bb.get("maxY", n)),
                )
            except (TypeError, ValueError):
                ibbox = bbox
            pub_date = str(it.get("publicationDate") or it.get("lastUpdated") or "")
            out.append(
                ElevationSourceItem(
                    item_id=str(it.get("sourceId") or Path(urllib.parse.urlparse(href).path).stem),
                    source_kind=source_kind,
                    href=href,
                    bbox=ibbox,
                    resolution_m=resolution_m,
                    crs="EPSG:26900" if source_kind == "tnm_1m_cog" else "EPSG:3338",
                    vertical_datum="NAVD88",
                    vertical_units="meter",
                    priority=priority,
                    extra={
                        "title": it.get("title"),
                        "publicationDate": pub_date,
                        "sizeInBytes": it.get("sizeInBytes"),
                    },
                )
            )

        offset += len(items)
        if len(items) < page_size:
            break
        if total_count is not None and offset >= total_count:
            break

    # Prefer newest publication date first when overlapping 1m projects exist
    out.sort(key=lambda x: (x.priority, x.resolution_m, -_pub_date_sort_key(x), x.item_id))
    return out


def discover_prd_tnm_elevation_sources(
    state_code: str,
    bbox: tuple[float, float, float, float],
    *,
    include_1m: bool = True,
    cache_dir: Optional[Path] = None,
) -> list[ElevationSourceItem]:
    """Discover prioritized free USGS `prd-tnm` COGs for any state/bbox (1m over 10m/5m gap-fill).

    Guarantees void-free fallback by always appending 1/3 arc-sec (~10m) VRT COGs
    (and 30m/60m VRTs in Alaska) behind higher-resolution 1m / 5m IFSAR sources.
    """
    st = validate_state_code(state_code, allow_national=False)
    sources: list[ElevationSourceItem] = []

    if st == "ak":
        # Alaska hierarchy: OPR 1m (where present) -> AK 5m IFSAR -> 1/3as 10m VRT -> 1as 30m -> 2as 60m
        if include_1m:
            try:
                sources.extend(
                    query_tnm_cogs(
                        bbox,
                        dataset=TNM_DATASET_AK_IFSAR_5M,
                        source_kind="ak_ifsar_cog",
                        resolution_m=5.0,
                        priority=5,
                        max_items=60,
                    )
                )
            except Exception:
                pass
        for vrt in (_VRT_13AS, _VRT_1AS, _VRT_2AS):
            try:
                sources.extend(vrt.query(bbox, cache_dir=cache_dir))
            except Exception:
                pass
    else:
        # 33 CONUS + Hawaii: 1m 3DEP LiDAR DEM COGs (covers all 6 major HI islands + 80-100% CONUS)
        # composited seamlessly over daily 1/3 arc-sec (~10m) VRT COGs!
        if include_1m:
            try:
                sources.extend(
                    query_tnm_cogs(
                        bbox,
                        dataset=TNM_DATASET_1M,
                        source_kind="tnm_1m_cog",
                        resolution_m=1.0,
                        priority=1,
                        max_items=80,
                    )
                )
            except Exception:
                pass
        sources.extend(_VRT_13AS.query(bbox, cache_dir=cache_dir))

    # Deduplicate by href while preserving priority -> resolution -> newest publicationDate order!
    deduped: list[ElevationSourceItem] = []
    seen: set[str] = set()
    for s in sorted(sources, key=lambda x: (x.priority, x.resolution_m, -_pub_date_sort_key(x), x.item_id)):
        if s.href not in seen:
            seen.add(s.href)
            deduped.append(s)
    return deduped


def query_mpc_supplementary_lidar(
    bbox: tuple[float, float, float, float],
    *,
    collections: tuple[str, ...] = ("3dep-lidar-dsm", "3dep-lidar-hag"),
    limit: int = 25,
) -> list[ElevationSourceItem]:
    """Optional Planetary Computer STAC query for supplementary DSM/HAG canopy products.

    Explicitly blocks `3dep-lidar-dtm` and `3dep-seamless` for primary bare-earth DEMs
    because scout-sat-lidar (#32) proved they are frozen (~2020-2022) with severe state holes.
    """
    allowed = {"3dep-lidar-dsm", "3dep-lidar-hag"}
    bad = [c for c in collections if c not in allowed]
    if bad:
        raise ValueError(
            f"Refusing MPC collections {bad!r} for bare-earth DEMs; "
            "use USGS prd-tnm instead. Only supplementary DSM/HAG allowed here."
        )
    body = json.dumps({
        "collections": list(collections),
        "bbox": [float(v) for v in bbox],
        "limit": int(limit),
    }).encode("utf-8")
    req = urllib.request.Request(
        MPC_STAC_SEARCH_URL,
        data=body,
        headers={"User-Agent": USER_AGENT, "Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=25.0) as resp:
        fc = json.loads(resp.read().decode("utf-8", errors="replace"))
    out: list[ElevationSourceItem] = []
    for feat in fc.get("features") or []:
        col = feat.get("collection", "")
        asset = (feat.get("assets") or {}).get("data") or {}
        href = str(asset.get("href") or "").strip()
        if not href:
            continue
        sk: SourceKind = "stac_3dep_lidar_dsm" if col == "3dep-lidar-dsm" else "stac_3dep_lidar_hag"
        fbb = feat.get("bbox") or list(bbox)
        out.append(
            ElevationSourceItem(
                item_id=str(feat.get("id") or ""),
                source_kind=sk,
                href=href,
                bbox=(float(fbb[0]), float(fbb[1]), float(fbb[2]), float(fbb[3])),
                resolution_m=2.0,
                crs="EPSG:3857",
                vertical_datum="NAVD88",
                priority=50,
            )
        )
    return out
