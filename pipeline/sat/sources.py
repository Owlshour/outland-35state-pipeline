"""Cloud-native imagery source adapters and geographic policy router for `pipeline/sat/`.

Implements locked `docs/ARCHITECTURE.md` §3.3 & `catalog/sat_lidar_sources.json`:
  - 33 CONUS states + HI Big Island: Microsoft Planetary Computer NAIP STAC (free anonymous SAS,
    true GDAL COGs, partial-year multi-cycle quad compositing for ME/ND/WV).
  - Optional leaf-off upgrades (`--prefer-state-cog`): KY (`s3://kyfromabove`), VT (`s3://vtopendata-prd`).
  - Alaska (`ak`): AWS Open Data `s3://sentinel-cogs` Sentinel-2 L2A 10m COGs (Copernicus Open Data,
    antimeridian-safe, statewide HD capped at `z14-15`, statewide `z17` marked `skipped_policy`).
  - Hawaii non-Big-Island (Oahu/Maui/Kauai/Molokai/Lanai): `s3://sentinel-cogs` (`z0-14`) +
    `USGSImageryOnly` (`z14-16` fallback, provenance-tagged; NO Maxar NextView EULA!).
  - Statewide `sat_base` (`z0-13`): pooled async `aiohttp` over `USGSImageryOnly` (CONUS) or
    `sentinel-cogs` / `USGSImageryOnly` (AK/HI).
"""

from __future__ import annotations

import dataclasses
import datetime
import json
import math
import os
import random
import re
import threading
import time
import urllib.parse
from typing import Any

import requests

from pipeline.sat.guards import (
    STAGING_BUCKET,
    assert_allowed_imagery_source,
    redact_secrets,
    validate_state_code,
)

MPC_STAC_SEARCH_URL = "https://planetarycomputer.microsoft.com/api/stac/v1/search"
# Direct Azure container endpoint returns 45-min SAS tokens (vs 15-min on /token/naip) and avoids STAC hop 502s.
MPC_NAIP_SAS_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/token/naipeuwest/naip"
MPC_NAIP_SAS_FALLBACK_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/token/naip"
MPC_S2_SAS_URL = "https://planetarycomputer.microsoft.com/api/sas/v1/token/sentinel-2-l2a"
MPC_SAS_R2_CACHE_PREFIX = "tmp/mpc_sas_cache"
EARTH_SEARCH_STAC_URL = "https://earth-search.aws.element84.com/v1/search"
USGS_IMAGERY_ONLY_TILE_URL = (
    "https://basemap.nationalmap.gov/arcgis/rest/services/USGSImageryOnly/MapServer/tile/{z}/{y}/{x}"
)
KY_FROM_ABOVE_STAC_URL = "https://spved5ihrl.execute-api.us-west-2.amazonaws.com/search"
VT_LEAF_OFF_COG_URL = (
    "https://vtopendata-prd.s3.us-east-2.amazonaws.com/Imagery/2023_15cm_LeafOFF_4Band.tif"
)

# Hawaii Big Island bounding box where MPC NAIP has 239 verified 2021 0.6m COGs (62.7% of HI land area).
HI_BIG_ISLAND_BBOX: tuple[float, float, float, float] = (-156.10, 18.85, -154.75, 20.30)

QUAD_KEY_RE = re.compile(r"(m_\d{7}_[ns][ew])", re.IGNORECASE)
MGRS_RE = re.compile(r"(?:S2[AB]_|T)(\d{2}[A-Z]{3})", re.IGNORECASE)

USER_AGENT = "OutlandMaps-35StateSatPipeline/1.0"


def bbox_intersects(a: list[float] | tuple[float, ...], b: list[float] | tuple[float, ...]) -> bool:
    if a[0] <= a[2] and b[0] <= b[2] and -180.0 <= a[0] and a[2] <= 180.0 and -180.0 <= b[0] and b[2] <= 180.0:
        return a[0] < b[2] and a[2] > b[0] and a[1] < b[3] and a[3] > b[1]
    parts_a = split_antimeridian_bbox(a)
    parts_b = split_antimeridian_bbox(b)
    for pa in parts_a:
        for pb in parts_b:
            if pa[0] < pb[2] and pa[2] > pb[0] and pa[1] < pb[3] and pa[3] > pb[1]:
                return True
    return False


def split_antimeridian_bbox(bbox: list[float] | tuple[float, ...]) -> list[list[float]]:
    """Split a bbox that crosses +/-180 longitude into 1 or 2 valid WGS84 [-180, 180] boxes."""
    w, s, e, n = [float(v) for v in bbox]
    s = max(-85.05, min(85.05, s))
    n = max(-85.05, min(85.05, n))
    if w > e:
        return [
            [max(-180.0, w), s, 180.0, n],
            [-180.0, s, min(180.0, e), n],
        ]
    if w < -180.0 and e > -180.0:
        return [
            [w + 360.0, s, 180.0, n],
            [-180.0, s, min(180.0, e), n],
        ]
    if e > 180.0 and w < 180.0:
        return [
            [max(-180.0, w), s, 180.0, n],
            [-180.0, s, e - 360.0, n],
        ]
    return [[max(-180.0, w), s, min(180.0, e), n]]


@dataclasses.dataclass
class CogAsset:
    """Normalized cloud-optimized GeoTIFF item returned by any STAC or direct-COG source."""

    id: str
    quad_key: str
    href: str
    bbox: list[float]
    year: int
    dt: str
    gsd: float
    provider: str
    requires_sas: bool = False
    sas_collection: str | None = None
    bands: tuple[int, int, int] = (1, 2, 3)
    src_nodata: int | float | None = 0
    cloud_cover: float = 0.0


@dataclasses.dataclass
class ImageryRoute:
    """Resolved imagery acquisition policy for a given (state, region_bbox, layer_mode)."""

    state_code: str
    provider: str
    source_type: str  # matches manifest_schema.json SourceProvenance.sourceType
    license: str
    attribution: str
    source_urls: list[str]
    z_min: int
    z_max: int
    skipped_policy: bool = False
    skip_reason: str | None = None
    fallback_tile_url: str | None = None
    notes: str | None = None


def _parse_sas_expiry_epoch(token: str) -> float:
    """Extract Azure SAS `se=` UTC expiry timestamp (epoch seconds), or 0.0 if unparseable."""
    try:
        qs = urllib.parse.parse_qs(token.lstrip("?"))
        se_list = qs.get("se")
        if not se_list:
            return 0.0
        raw = se_list[0].strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        return datetime.datetime.fromisoformat(raw).timestamp()
    except Exception:
        return 0.0


class SasTokenManager:
    """Thread-safe Microsoft Planetary Computer anonymous SAS token manager (zero API key).

    Uses the 45-minute container endpoint (`/token/naipeuwest/naip`) with automatic fallback to
    `/token/naip` plus best-effort cross-runner token sharing via R2 `tmp/mpc_sas_cache/` so
    40 concurrent GitHub runners never trigger MPC SAS rate-limit / HTTP 502 storms.
    """

    def __init__(self, sas_url: str = MPC_NAIP_SAS_URL, refresh_sec: int = 1800) -> None:
        self._sas_url = assert_allowed_imagery_source(sas_url)
        self._fallback_urls: list[str] = [self._sas_url]
        if "naip" in self._sas_url.lower():
            for cand in (MPC_NAIP_SAS_URL, MPC_NAIP_SAS_FALLBACK_URL):
                c_ok = assert_allowed_imagery_source(cand)
                if c_ok not in self._fallback_urls:
                    self._fallback_urls.append(c_ok)
            self._r2_cache_key: str | None = f"{MPC_SAS_R2_CACHE_PREFIX}/naip.json"
        else:
            self._r2_cache_key = None
        self._refresh_sec = refresh_sec
        self._lock = threading.Lock()
        self._token = ""
        self._fetched_at = 0.0
        self._expires_at = 0.0

    def _is_token_fresh(self, now: float, min_remaining: float = 480.0) -> bool:
        if not self._token:
            return False
        if self._expires_at > 0.0:
            return (self._expires_at - now) >= min_remaining
        return (now - self._fetched_at) < self._refresh_sec

    def _try_load_r2_cache(self, now: float) -> str | None:
        if not self._r2_cache_key or not os.environ.get("R2_ACCOUNT_ID"):
            return None
        try:
            from pipeline.orchestrator import r2_sync

            s3 = r2_sync.get_r2_client()
            raw = s3.get_object(Bucket=STAGING_BUCKET, Key=self._r2_cache_key)["Body"].read()
            payload = json.loads(raw.decode("utf-8"))
            tok = str(payload.get("token") or "").lstrip("?")
            exp = float(payload.get("expires_at") or _parse_sas_expiry_epoch(tok))
            if tok and (exp - now) >= 600.0:
                self._token = tok
                self._fetched_at = now
                self._expires_at = exp
                return tok
        except Exception:
            pass
        return None

    def _try_save_r2_cache(self, tok: str, exp: float) -> None:
        if not self._r2_cache_key or not os.environ.get("R2_ACCOUNT_ID"):
            return
        if exp <= 0.0 or (exp - time.time()) < 900.0:
            return
        try:
            from pipeline.orchestrator import r2_sync

            s3 = r2_sync.get_r2_client()
            body = json.dumps({"token": tok, "expires_at": exp, "updated_at": time.time()}).encode("utf-8")
            s3.put_object(
                Bucket=STAGING_BUCKET,
                Key=self._r2_cache_key,
                Body=body,
                ContentType="application/json",
            )
        except Exception:
            pass

    def get_token(self, force: bool = False) -> str:
        with self._lock:
            now = time.time()
            if not force and self._is_token_fresh(now):
                return self._token

            prev_token = self._token
            prev_fetched_at = self._fetched_at
            prev_expires_at = self._expires_at
            # Fast path: reuse freshly cached 45-min anonymous NAIP token from R2 (20ms, zero MPC load)
            cached = self._try_load_r2_cache(now)
            if cached and (not force or cached != prev_token):
                return cached
            if force and cached == prev_token:
                self._token = prev_token
                self._fetched_at = prev_fetched_at
                self._expires_at = prev_expires_at

            last_err: Exception | None = None
            for attempt in range(30):
                # Re-check R2 cache on retries in case another runner or feeder just refreshed it!
                if attempt > 0 and (attempt % 2 == 0):
                    cached = self._try_load_r2_cache(time.time())
                    if cached and (not force or cached != prev_token):
                        return cached
                    if force and cached == prev_token:
                        self._token = prev_token
                        self._fetched_at = prev_fetched_at
                        self._expires_at = prev_expires_at
                url = self._fallback_urls[attempt % len(self._fallback_urls)]
                try:
                    resp = requests.get(
                        url,
                        headers={"User-Agent": USER_AGENT},
                        timeout=25,
                    )
                    if resp.status_code == 200:
                        tok = str(resp.json()["token"]).lstrip("?")
                        exp = _parse_sas_expiry_epoch(tok)
                        self._token = tok
                        self._fetched_at = time.time()
                        self._expires_at = exp
                        self._try_save_r2_cache(tok, exp)
                        return tok
                    last_err = RuntimeError(f"HTTP {resp.status_code}")
                    ra = resp.headers.get("Retry-After")
                    if ra and ra.isdigit():
                        time.sleep(min(45.0, float(ra)) + random.uniform(0.5, 3.0))
                        continue
                except Exception as exc:
                    last_err = exc
                backoff = min(35.0, 2.0 * (1.4 ** attempt)) + random.uniform(0.5, 4.0)
                time.sleep(backoff)
            raise RuntimeError(
                f"Failed to obtain Planetary Computer SAS token from {self._sas_url}: "
                f"{redact_secrets(str(last_err))}"
            )

    def sign_href(self, href: str, force_refresh: bool = False) -> str:
        assert_allowed_imagery_source(href)
        tok = self.get_token(force=force_refresh)
        sep = "&" if "?" in href else "?"
        return f"{href}{sep}{tok}"


def _stac_search_pages(
    search_url: str,
    body: dict[str, Any],
    *,
    max_pages: int = 60,
    timeout: int = 40,
) -> list[dict[str, Any]]:
    """Paginate a STAC POST /search endpoint safely with retries."""
    assert_allowed_imagery_source(search_url)
    features: list[dict[str, Any]] = []

    url: str | None = search_url
    method = "POST"
    cur_body = dict(body)
    pages = 0

    with requests.Session() as session:
        session.headers.update({"User-Agent": USER_AGENT, "Accept": "application/geo+json, application/json"})
        while url and pages < max_pages:
            pages += 1
            resp = None
            last_exc: Exception | None = None
            for attempt in range(5):
                try:
                    if method == "POST":
                        resp = session.post(url, json=cur_body, timeout=timeout)
                    else:
                        resp = session.get(url, timeout=timeout)
                    if resp.status_code == 200:
                        break
                    if resp.status_code in (429, 500, 502, 503, 504):
                        time.sleep(1.5 * (attempt + 1))
                        continue
                    break
                except Exception as exc:
                    last_exc = exc
                    time.sleep(1.5 * (attempt + 1))

            if resp is None or resp.status_code != 200:
                status = resp.status_code if resp is not None else f"EXC:{last_exc}"
                raise RuntimeError(
                    f"STAC search failed on page {pages} ({search_url}): {redact_secrets(str(status))}"
                )

            data = resp.json()
            page_feats = data.get("features") or []
            features.extend(page_feats)

            next_link = None
            for lk in data.get("links") or []:
                if lk.get("rel") == "next":
                    next_link = lk
                    break
            if not next_link:
                break
            url = next_link.get("href")
            if next_link.get("method", "GET").upper() == "POST":
                method = "POST"
                next_body = next_link.get("body")
                if isinstance(next_body, dict):
                    if next_link.get("merge", True) is False:
                        cur_body = dict(next_body)
                    else:
                        cur_body = {**cur_body, **next_body}
            else:
                method = "GET"

    return features


def query_mpc_naip_cogs(
    bbox_ll: list[float],
    *,
    pad_deg: float = 0.02,
    cycles_per_quad: int = 2,
) -> list[CogAsset]:
    """Query Planetary Computer NAIP STAC for COGs overlapping `bbox_ll`.

    Keeps up to `cycles_per_quad` (default 2: newest cycle + prior complete cycle) per DOQQ quad
    so states with partial latest-year ingestion (`me`, `nd`, `wv`) composite cleanly onto the
    prior complete NAIP cycle with zero black wedges (`ARCHITECTURE.md` §3.3).
    """
    sub_boxes = split_antimeridian_bbox([
        bbox_ll[0] - pad_deg,
        bbox_ll[1] - pad_deg,
        bbox_ll[2] + pad_deg,
        bbox_ll[3] + pad_deg,
    ])
    by_quad_year: dict[tuple[str, int], CogAsset] = {}

    for sb in sub_boxes:
        body = {
            "collections": ["naip"],
            "bbox": sb,
            "datetime": "2018-01-01T00:00:00Z/2027-01-01T00:00:00Z",
            "limit": 1000,
        }
        feats = _stac_search_pages(MPC_STAC_SEARCH_URL, body, max_pages=60)
        for feat in feats:
            href = (feat.get("assets") or {}).get("image", {}).get("href")
            fbb = feat.get("bbox")
            if not href or not fbb or len(fbb) != 4:
                continue
            assert_allowed_imagery_source(href)
            fid = str(feat.get("id") or "")
            props = feat.get("properties") or {}
            try:
                year = int(str(props.get("naip:year") or "0").strip())
            except Exception:
                year = 0
            dt = str(props.get("datetime") or "")
            if year == 0 and len(dt) >= 4 and dt[:4].isdigit():
                year = int(dt[:4])
            try:
                gsd = float(props.get("gsd") or 1.0)
            except Exception:
                gsd = 1.0
            m = QUAD_KEY_RE.search(fid)
            if m:
                qkey = m.group(1).lower()
            else:
                qkey = f"{round((fbb[0] + fbb[2]) / 2.0, 3)}_{round((fbb[1] + fbb[3]) / 2.0, 3)}"

            cand = CogAsset(
                id=fid,
                quad_key=qkey,
                href=href,
                bbox=[float(fbb[0]), float(fbb[1]), float(fbb[2]), float(fbb[3])],
                year=year,
                dt=dt,
                gsd=gsd,
                provider="mpc_naip",
                requires_sas=True,
                sas_collection="naip",
                bands=(1, 2, 3),
                src_nodata=0,
            )
            key = (qkey, year)
            prev = by_quad_year.get(key)
            if prev is None or (-cand.gsd, cand.dt) > (-prev.gsd, prev.dt):
                by_quad_year[key] = cand

    # Group by quad and retain up to `cycles_per_quad` newest distinct years.
    by_quad: dict[str, list[CogAsset]] = {}
    for asset in by_quad_year.values():
        by_quad.setdefault(asset.quad_key, []).append(asset)

    out: list[CogAsset] = []
    for quad_assets in by_quad.values():
        quad_assets.sort(key=lambda c: (-c.year, c.gsd, c.id))
        out.extend(quad_assets[: max(1, cycles_per_quad)])

    out.sort(key=lambda c: (-c.year, c.gsd, c.id))
    return out


def query_sentinel2_cogs(
    bbox_ll: list[float],
    *,
    pad_deg: float = 0.05,
    max_cloud_cover: float = 15.0,
    scenes_per_mgrs: int = 3,
) -> list[CogAsset]:
    """Query AWS Open Data Element 84 Earth Search Sentinel-2 L2A `visual` 10m RGB COGs.

    100% free public AWS S3 (`s3://sentinel-cogs`), unrestricted Copernicus Open Data license,
    covers 100% of Alaska (including Aleutians across antimeridian) and Hawaii.
    """
    sub_boxes = split_antimeridian_bbox([
        bbox_ll[0] - pad_deg,
        bbox_ll[1] - pad_deg,
        bbox_ll[2] + pad_deg,
        bbox_ll[3] + pad_deg,
    ])
    by_mgrs: dict[str, list[CogAsset]] = {}

    for sb in sub_boxes:
        # Prefer recent low-cloud, full-swath free public sentinel-cogs COGs; widen if sparse.
        feats: list[dict[str, Any]] = []
        for dt_range, cloud_lim, nodata_lim in (
            ("2024-05-01T00:00:00Z/2027-01-01T00:00:00Z", max_cloud_cover, 35.0),
            ("2023-05-01T00:00:00Z/2027-01-01T00:00:00Z", min(35.0, max_cloud_cover * 2.5), 60.0),
            ("2022-01-01T00:00:00Z/2027-01-01T00:00:00Z", 50.0, 80.0),
        ):
            body = {
                "collections": ["sentinel-2-l2a"],
                "bbox": sb,
                "datetime": dt_range,
                "query": {
                    "eo:cloud_cover": {"lt": cloud_lim},
                    "s2:nodata_pixel_percentage": {"lt": nodata_lim},
                },
                "limit": 250,
            }
            cand_feats = _stac_search_pages(EARTH_SEARCH_STAC_URL, body, max_pages=10)
            # Strictly keep FREE public `https://sentinel-cogs.s3.../*.tif` COGs (skip requester-pays JP2!)
            cog_feats = [
                f for f in cand_feats
                if str(((f.get("assets") or {}).get("visual") or {}).get("href") or "").startswith("https://sentinel-cogs.s3.")
                and str(((f.get("assets") or {}).get("visual") or {}).get("href") or "").lower().endswith(".tif")
            ]
            if cog_feats:
                feats = cog_feats
                break

        for feat in feats:
            assets = feat.get("assets") or {}
            vis = assets.get("visual") or {}
            href = str(vis.get("href") or "")
            fbb = feat.get("bbox")
            if not href or not fbb or len(fbb) != 4:
                continue
            if not (href.startswith("https://sentinel-cogs.s3.") and href.lower().endswith(".tif")):
                continue
            assert_allowed_imagery_source(href)
            fid = str(feat.get("id") or "")
            props = feat.get("properties") or {}
            dt = str(props.get("datetime") or "")
            year = int(dt[:4]) if len(dt) >= 4 and dt[:4].isdigit() else 2024
            month = int(dt[5:7]) if len(dt) >= 7 and dt[5:7].isdigit() else 7
            try:
                cloud = float(props.get("eo:cloud_cover") or 0.0)
            except Exception:
                cloud = 0.0
            try:
                nodata_pct = float(props.get("s2:nodata_pixel_percentage") or 0.0)
            except Exception:
                nodata_pct = 0.0
            # Penalize winter months (Oct-Apr) at high latitude and swath nodata edges so crisp full summer scenes win.
            summer_penalty = 0.0 if 6 <= month <= 9 else 15.0
            score = cloud + 0.5 * nodata_pct + summer_penalty
            mgrs = str(props.get("grid:code") or props.get("s2:mgrs_tile") or "")
            if not mgrs:
                m = MGRS_RE.search(fid)
                mgrs = m.group(1).upper() if m else f"{round((fbb[0] + fbb[2]) / 2.0, 2)}_{round((fbb[1] + fbb[3]) / 2.0, 2)}"

            cand = CogAsset(
                id=fid,
                quad_key=mgrs,
                href=href,
                bbox=[float(fbb[0]), float(fbb[1]), float(fbb[2]), float(fbb[3])],
                year=year,
                dt=dt,
                gsd=10.0,
                provider="aws_sentinel_cogs",
                requires_sas=False,
                bands=(1, 2, 3),
                src_nodata=0,
                cloud_cover=score,
            )
            by_mgrs.setdefault(mgrs, []).append(cand)

    out: list[CogAsset] = []
    for mgrs_assets in by_mgrs.values():
        # Prefer lowest cloud/snow score, then newest acquisition year.
        mgrs_assets.sort(key=lambda c: (c.cloud_cover, -c.year, c.id))
        out.extend(mgrs_assets[: max(1, scenes_per_mgrs)])

    out.sort(key=lambda c: (c.cloud_cover, -c.year, c.id))
    return out


def query_state_leaf_off_cogs(state_code: str, bbox_ll: list[float]) -> list[CogAsset]:
    """Optional verified free S3 leaf-off state COG providers (`ky`, `vt`) via `--prefer-state-cog`."""
    st = validate_state_code(state_code)
    if st == "vt":
        assert_allowed_imagery_source(VT_LEAF_OFF_COG_URL)
        return [
            CogAsset(
                id="vt_2023_15cm_leafoff",
                quad_key="vt_statewide",
                href=VT_LEAF_OFF_COG_URL,
                bbox=[-73.45, 42.70, -71.45, 45.05],
                year=2023,
                dt="2023-04-01T00:00:00Z",
                gsd=0.15,
                provider="vt_open_data_s3",
                requires_sas=False,
                bands=(1, 2, 3),
                src_nodata=0,
            )
        ]
    if st == "ky":
        try:
            body = {
                "collections": ["orthos-phase3"],
                "bbox": bbox_ll,
                "limit": 500,
            }
            feats = _stac_search_pages(KY_FROM_ABOVE_STAC_URL, body, max_pages=15, timeout=25)
            out: list[CogAsset] = []
            for feat in feats:
                assets = feat.get("assets") or {}
                href = None
                for key in ("asset", "data", "image", "visual", "cog"):
                    if key in assets and assets[key].get("href"):
                        href = assets[key]["href"]
                        break
                if not href:
                    for val in assets.values():
                        if isinstance(val, dict) and str(val.get("href", "")).lower().endswith((".tif", ".tiff")):
                            href = val["href"]
                            break
                fbb = feat.get("bbox")
                if not href or not fbb or len(fbb) != 4:
                    continue
                if href.startswith("s3://kyfromabove/"):
                    href = "https://kyfromabove.s3.us-west-2.amazonaws.com/" + href[len("s3://kyfromabove/"):]
                assert_allowed_imagery_source(href)
                fid = str(feat.get("id") or "")
                dt = str((feat.get("properties") or {}).get("datetime") or "2023-01-01T00:00:00Z")
                year = int(dt[:4]) if len(dt) >= 4 and dt[:4].isdigit() else 2023
                out.append(
                    CogAsset(
                        id=fid,
                        quad_key=fid,
                        href=href,
                        bbox=[float(fbb[0]), float(fbb[1]), float(fbb[2]), float(fbb[3])],
                        year=year,
                        dt=dt,
                        gsd=0.15,
                        provider="ky_from_above_s3",
                        requires_sas=False,
                        bands=(1, 2, 3),
                        src_nodata=0,
                    )
                )
            if out:
                return out
        except Exception:
            pass
    return []


def resolve_imagery_route(
    state_code: str,
    bbox_ll: list[float],
    layer: str,
    *,
    prefer_state_cog: bool = False,
) -> ImageryRoute:
    """Resolve the authoritative, policy-compliant source and zoom bounds for `(state, bbox, layer)`.

    `layer` is one of `"sat_base"`, `"hd"`, `"z17"`.
    """
    st = validate_state_code(state_code, allow_national=False)
    lyr = layer.strip().lower()
    if lyr not in ("sat_base", "hd", "z17"):
        raise ValueError(f"Unsupported satellite layer: {layer!r} (expected sat_base, hd, or z17)")

    # --- ALASKA (AK): Sentinel-2 L2A COGs; cap statewide HD at z14-15, skip z17 by policy ---
    if st == "ak":
        if lyr == "z17":
            return ImageryRoute(
                state_code=st,
                provider="aws_sentinel_cogs",
                source_type="cog_stac_stream",
                license="Copernicus Open Data",
                attribution="Copernicus Sentinel-2 L2A (Open Data) via AWS Earth Search",
                source_urls=[EARTH_SEARCH_STAC_URL],
                z_min=17,
                z_max=17,
                skipped_policy=True,
                skip_reason=(
                    "AK statewide z17 skipped by ARCHITECTURE.md §3.3 policy "
                    "(0 NAIP items; 2.7x Mercator inflation would waste ~722 GiB on upscaled 10m imagery)."
                ),
            )
        if lyr == "hd":
            return ImageryRoute(
                state_code=st,
                provider="aws_sentinel_cogs",
                source_type="cog_stac_stream",
                license="Copernicus Open Data",
                attribution="Copernicus Sentinel-2 L2A (Open Data) via AWS Earth Search",
                source_urls=[EARTH_SEARCH_STAC_URL],
                z_min=14,
                z_max=15,
                notes="AK HD capped at z14-15 (~64.9 GiB statewide); avoids unreachable/SPOT SDMI BDL.",
            )
        return ImageryRoute(
            state_code=st,
            provider="usgs_imagery_only",
            source_type="xyz_tile_fallback",
            license="USGS National Map Public Service (verify composite partner terms for commercial offline)",
            attribution="USGS National Map / Copernicus Sentinel-2",
            source_urls=[USGS_IMAGERY_ONLY_TILE_URL],
            z_min=0,
            z_max=13,
            fallback_tile_url=USGS_IMAGERY_ONLY_TILE_URL,
            notes="AK statewide sat_base z0-13.",
        )

    # --- HAWAII (HI): Big Island uses MPC 2021 NAIP COGs; outer islands use S2 + USGSImageryOnly ---
    if st == "hi":
        is_big_island = bbox_intersects(bbox_ll, HI_BIG_ISLAND_BBOX)
        if lyr == "sat_base":
            return ImageryRoute(
                state_code=st,
                provider="usgs_imagery_only",
                source_type="xyz_tile_fallback",
                license="USGS National Map Public Service (verify composite partner terms for commercial offline)",
                attribution="USGS National Map / USDA NAIP (Big Island)",
                source_urls=[USGS_IMAGERY_ONLY_TILE_URL],
                z_min=0,
                z_max=13,
                fallback_tile_url=USGS_IMAGERY_ONLY_TILE_URL,
                notes="HI statewide sat_base z0-13 (public-domain/open sources only; commercial EULA layers excluded).",
            )
        if is_big_island:
            return ImageryRoute(
                state_code=st,
                provider="mpc_naip",
                source_type="cog_stac_stream",
                license="US Federal Public Domain (USDA FSA NAIP)",
                attribution="USDA NAIP (Public Domain) via Planetary Computer",
                source_urls=[MPC_STAC_SEARCH_URL],
                z_min=17 if lyr == "z17" else 14,
                z_max=17 if lyr == "z17" else 16,
                notes="Hawaii Big Island covered by 239 verified MPC 2021 0.6m NAIP COGs.",
            )
        # Outer Hawaiian islands (Oahu, Maui, Kauai, Molokai, Lanai): 0 MPC NAIP items.
        if lyr == "z17":
            return ImageryRoute(
                state_code=st,
                provider="aws_sentinel_cogs",
                source_type="cog_stac_stream",
                license="Copernicus Open Data",
                attribution="Copernicus Sentinel-2 / USGS National Map",
                source_urls=[EARTH_SEARCH_STAC_URL],
                z_min=17,
                z_max=17,
                skipped_policy=True,
                skip_reason=(
                    "HI outer islands (Oahu/Maui/Kauai/Molokai/Lanai) have 0 MPC NAIP items and "
                    "state commercial ortho layers are EULA-restricted; capped at z16."
                ),
            )
        return ImageryRoute(
            state_code=st,
            provider="usgs_imagery_only",
            source_type="xyz_tile_fallback",
            license="USGS National Map Public Service + Copernicus Open Data (review USGS composite license prior to app launch)",
            attribution="USGS National Map / Copernicus Sentinel-2",
            source_urls=[USGS_IMAGERY_ONLY_TILE_URL, EARTH_SEARCH_STAC_URL],
            z_min=14,
            z_max=16,
            fallback_tile_url=USGS_IMAGERY_ONLY_TILE_URL,
            notes="HI non-Big-Island z14-16 fallback (public/open sources only; commercial EULA layers excluded).",
        )

    # --- 33 CONUS TARGET STATES ---
    if lyr == "sat_base":
        return ImageryRoute(
            state_code=st,
            provider="usgs_imagery_only",
            source_type="xyz_tile_fallback",
            license="US Federal Public Domain (USGS National Map / USDA NAIP)",
            attribution="USGS National Map / USDA NAIP Imagery",
            source_urls=[USGS_IMAGERY_ONLY_TILE_URL],
            z_min=0,
            z_max=13,
            fallback_tile_url=USGS_IMAGERY_ONLY_TILE_URL,
            notes="Fast async pooled CONUS statewide sat_base z0-13.",
        )

    if prefer_state_cog and st == "ky":
        return ImageryRoute(
            state_code=st,
            provider="ky_from_above_s3",
            source_type="cog_s3_stream",
            license="Kentucky Public Open Data (KyFromAbove AWS Open Data)",
            attribution="KyFromAbove Phase 3 Leaf-Off Orthoimagery (AWS Open Data)",
            source_urls=[KY_FROM_ABOVE_STAC_URL, MPC_STAC_SEARCH_URL],
            z_min=17 if lyr == "z17" else 14,
            z_max=17 if lyr == "z17" else 16,
            notes="Opt-in KY 3-6in leaf-off COG upgrade with MPC NAIP automatic fallback.",
        )
    if prefer_state_cog and st == "vt":
        return ImageryRoute(
            state_code=st,
            provider="vt_open_data_s3",
            source_type="cog_s3_stream",
            license="Vermont Public Open Data (VCGI AWS Open Data)",
            attribution="VCGI Vermont 2023 15cm Leaf-Off Orthoimagery (AWS Open Data)",
            source_urls=[VT_LEAF_OFF_COG_URL, MPC_STAC_SEARCH_URL],
            z_min=17 if lyr == "z17" else 14,
            z_max=17 if lyr == "z17" else 16,
            notes="Opt-in VT 15cm leaf-off statewide COG upgrade with MPC NAIP fallback.",
        )

    return ImageryRoute(
        state_code=st,
        provider="mpc_naip",
        source_type="cog_stac_stream",
        license="US Federal Public Domain (USDA FSA NAIP)",
        attribution="USDA NAIP (Public Domain) via Planetary Computer",
        source_urls=[MPC_STAC_SEARCH_URL],
        z_min=17 if lyr == "z17" else 14,
        z_max=17 if lyr == "z17" else 16,
        notes="Direct Planetary Computer NAIP COG streaming with multi-cycle partial-year compositing.",
    )


def query_cogs_for_route(route: ImageryRoute, bbox_ll: list[float]) -> list[CogAsset]:
    """Fetch COG metadata list matching the resolved `ImageryRoute`."""
    if route.provider == "mpc_naip":
        return query_mpc_naip_cogs(bbox_ll)
    if route.provider == "aws_sentinel_cogs":
        return query_sentinel2_cogs(bbox_ll)
    if route.provider in ("ky_from_above_s3", "vt_open_data_s3"):
        cogs = query_state_leaf_off_cogs(route.state_code, bbox_ll)
        if cogs:
            return cogs
        # Seamless fallback to MPC NAIP if state STAC returned 0 items for edge bbox
        return query_mpc_naip_cogs(bbox_ll)
    return []


__all__ = [
    "CogAsset",
    "EARTH_SEARCH_STAC_URL",
    "HI_BIG_ISLAND_BBOX",
    "ImageryRoute",
    "KY_FROM_ABOVE_STAC_URL",
    "MPC_NAIP_SAS_URL",
    "MPC_STAC_SEARCH_URL",
    "SasTokenManager",
    "USGS_IMAGERY_ONLY_TILE_URL",
    "VT_LEAF_OFF_COG_URL",
    "bbox_intersects",
    "query_cogs_for_route",
    "query_mpc_naip_cogs",
    "query_sentinel2_cogs",
    "query_state_leaf_off_cogs",
    "resolve_imagery_route",
    "split_antimeridian_bbox",
]
