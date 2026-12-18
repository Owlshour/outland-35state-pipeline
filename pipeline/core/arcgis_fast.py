"""High-concurrency async parallel OID-range ArcGIS FeatureServer/MapServer harvester.

Replaces serial `urllib` pagination (`build_state_core.py`) with:
- Persistent pooled `aiohttp` connections (eliminating 3,000-6,000 TLS handshakes per state)
- Continuous semaphore work queue (eliminating 24-slice wave-barrier stalls)
- Explicit column projection (`outFields`) instead of `outFields="*"`
- Resumable per-slice JSON checkpointing & <=2% failure gate (`audit_core.md` §3.3)
- Automatic GeoJSON -> EsriJSON fallback + HTTP 429/5xx exponential backoff
"""

from __future__ import annotations

import asyncio
import json
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

import aiohttp

from .config import DEFAULT_MIN_FREE_GB, USER_AGENT, assert_disk_space
from .schema import esri_to_geojson, get_prop_ci


@dataclass
class HarvestStats:
    url: str
    feature_count: int
    total_slices: int
    completed_slices: int
    failed_slices: int
    elapsed_sec: float
    features_per_sec: float
    resumed_slices: int = 0

    @property
    def failure_rate_pct(self) -> float:
        if self.total_slices <= 0:
            return 0.0
        return round((100.0 * self.failed_slices) / self.total_slices, 2)


def _ensure_oid_in_out_fields(out_fields: str, oid_field: str) -> str:
    raw = (out_fields or "*").strip()
    if raw == "*":
        return "*"
    parts = [p.strip() for p in raw.split(",") if p.strip()]
    if not any(p.lower() == oid_field.lower() for p in parts):
        parts.insert(0, oid_field)
    return ",".join(parts)


async def _get_json(
    session: aiohttp.ClientSession,
    url: str,
    params: dict[str, str] | None = None,
    timeout_sec: float = 65.0,
    max_retries: int = 5,
) -> dict[str, Any]:
    last_err: Exception | None = None
    for attempt in range(max_retries):
        try:
            async with session.get(
                url,
                params=params,
                timeout=aiohttp.ClientTimeout(total=timeout_sec),
            ) as resp:
                if resp.status == 429 or resp.status >= 500:
                    retry_after = resp.headers.get("Retry-After")
                    wait_s = (
                        float(retry_after)
                        if retry_after and retry_after.isdigit()
                        else min(20.0, (2 ** attempt) * 1.2)
                    )
                    await asyncio.sleep(wait_s)
                    last_err = RuntimeError(f"HTTP {resp.status}")
                    continue
                if resp.status != 200:
                    raise RuntimeError(f"HTTP {resp.status} from {url}")
                text = await resp.text(errors="replace")
                data = json.loads(text)
                if isinstance(data, dict) and "error" in data:
                    code = (data["error"] or {}).get("code")
                    if code in (429, 500, 503, 504):
                        last_err = RuntimeError(f"ArcGIS transient error: {data['error']}")
                        await asyncio.sleep(min(20.0, (2 ** attempt) * 1.2))
                        continue
                    raise RuntimeError(f"ArcGIS error: {data['error']}")
                return data
        except Exception as exc:
            last_err = exc
            if attempt + 1 < max_retries:
                await asyncio.sleep(min(20.0, (2 ** attempt) * 1.0))
    raise RuntimeError(f"ArcGIS GET failed ({url[:140]}): {last_err}")


async def probe_layer_oid_plan(
    session: aiohttp.ClientSession,
    layer_url: str,
    where: str = "1=1",
    geometry_bbox: str | None = None,
    prefer_exact_ids_under: int = 100_000,
) -> tuple[str, int, list[tuple[int, int]]]:
    """Inspect ArcGIS layer metadata and return `(oid_field, max_record_count, oid_slices)`."""
    meta = await _get_json(session, layer_url, {"f": "json"})
    oid_field = meta.get("objectIdField")
    if not oid_field:
        for fld in meta.get("fields") or []:
            if fld.get("type") == "esriFieldTypeOID":
                oid_field = fld.get("name")
                break
    oid_field = oid_field or "OBJECTID"
    raw_max_rec = int(meta.get("maxRecordCount") or 1000)
    # Cap page size at 2000 for reliable payload latency (even on servers claiming 10M like AK DNR!)
    max_rec = max(200, min(2000, raw_max_rec))

    base_params: dict[str, str] = {"where": where, "f": "json"}
    if geometry_bbox:
        base_params.update(
            {
                "geometry": geometry_bbox,
                "geometryType": "esriGeometryEnvelope",
                "inSR": "4326",
                "spatialRel": "esriSpatialRelIntersects",
            }
        )

    # Strategy 1: outStatistics min/max/count OID (single fast RPC)
    try:
        stats_params = dict(base_params)
        stats_params["outStatistics"] = json.dumps(
            [
                {"statisticType": "min", "onStatisticField": oid_field, "outStatisticFieldName": "min_oid"},
                {"statisticType": "max", "onStatisticField": oid_field, "outStatisticFieldName": "max_oid"},
                {"statisticType": "count", "onStatisticField": oid_field, "outStatisticFieldName": "cnt_oid"},
            ]
        )
        stats = await _get_json(session, f"{layer_url}/query", stats_params, timeout_sec=45.0, max_retries=3)
        attrs = (stats.get("features") or [{}])[0].get("attributes") or {}
        raw_min = get_prop_ci(attrs, "min_oid")
        raw_max = get_prop_ci(attrs, "max_oid")
        raw_cnt = get_prop_ci(attrs, "cnt_oid")
        if raw_min is not None and raw_max is not None:
            min_oid, max_oid = int(raw_min), int(raw_max)
            cnt = int(raw_cnt) if raw_cnt is not None else max(1, max_oid - min_oid + 1)
            if cnt == 0 or max_oid < min_oid:
                return oid_field, max_rec, []
            # If small layer (<= max_rec), single 1-shot slice!
            if cnt <= max_rec:
                return oid_field, max_rec, [(min_oid, max_oid)]
            density = cnt / max(1, (max_oid - min_oid + 1))
            # 1 page per slice (adjusted for OID sparsity) maximizes parallel HTTP concurrency
            span = max(max_rec, min(250_000, int(max_rec / max(0.05, density))))
            slices = [(s, min(s + span - 1, max_oid)) for s in range(min_oid, max_oid + 1, span)]
            return oid_field, max_rec, slices
    except Exception:
        pass

    # Strategy 2: returnIdsOnly=true (handles older MapServers & sparse OID gaps cleanly)
    try:
        ids_params = dict(base_params)
        ids_params["returnIdsOnly"] = "true"
        ids_resp = await _get_json(session, f"{layer_url}/query", ids_params, timeout_sec=60.0, max_retries=3)
        oids = sorted(int(x) for x in (ids_resp.get("objectIds") or []) if x is not None)
        if not oids:
            return oid_field, max_rec, []
        chunk = max_rec * 2 if len(oids) <= prefer_exact_ids_under else max_rec * 4
        slices = []
        for i in range(0, len(oids), chunk):
            grp = oids[i : i + chunk]
            slices.append((grp[0], grp[-1]))
        return oid_field, max_rec, slices
    except Exception:
        pass

    return oid_field, max_rec, [(0, 2_147_483_647)]


async def harvest_arcgis_layer_async(
    layer_url: str,
    out_geojsonl: Path,
    *,
    where: str = "1=1",
    out_fields: str = "*",
    geometry_bbox: str | None = None,
    concurrency: int = 16,
    max_features: int | None = None,
    checkpoint_path: Path | None = None,
    transform_fn: Callable[[dict[str, Any]], dict[str, Any] | None] | None = None,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    timeout_sec: float = 65.0,
    max_error_ratio: float = 0.02,
) -> HarvestStats:
    """Fetch an ArcGIS FeatureServer/MapServer layer via continuous-queue parallel OID slices.

    Eliminates 24-slice wave barriers via a bounded producer-consumer asyncio queue so one
    slow/retrying slice never stalls the remaining workers.
    """
    out_geojsonl = Path(out_geojsonl)
    out_geojsonl.parent.mkdir(parents=True, exist_ok=True)
    assert_disk_space(out_geojsonl.parent, min_free_gb=min_free_gb, context=f"arcgis {out_geojsonl.name}")

    ckpt_file = checkpoint_path or out_geojsonl.with_suffix(out_geojsonl.suffix + ".ckpt.json")
    done_slice_keys: set[str] = set()
    existing_count = 0
    if ckpt_file.exists() and out_geojsonl.exists():
        try:
            ck = json.loads(ckpt_file.read_text(encoding="utf-8"))
            if ck.get("url") == layer_url and ck.get("where") == where and ck.get("bbox") == geometry_bbox:
                done_slice_keys = set(ck.get("done_slices") or [])
                existing_count = int(ck.get("feature_count") or 0)
        except Exception:
            done_slice_keys = set()
            existing_count = 0

    if not done_slice_keys and out_geojsonl.exists():
        out_geojsonl.unlink()

    t0 = time.monotonic()
    connector = aiohttp.TCPConnector(limit=max(concurrency * 2, 24), ttl_dns_cache=300, enable_cleanup_closed=True)
    headers = {"User-Agent": USER_AGENT, "Accept-Encoding": "gzip, deflate"}
    async with aiohttp.ClientSession(connector=connector, headers=headers) as session:
        oid_field, max_rec, slices = await probe_layer_oid_plan(
            session, layer_url, where=where, geometry_bbox=geometry_bbox
        )
        eff_fields = _ensure_oid_in_out_fields(out_fields, oid_field)

        if not slices:
            out_geojsonl.touch(exist_ok=True)
            return HarvestStats(
                url=layer_url, feature_count=0, total_slices=0,
                completed_slices=0, failed_slices=0,
                elapsed_sec=time.monotonic() - t0, features_per_sec=0.0,
            )

        use_esri_json = False
        write_lock = asyncio.Lock()
        feature_count = existing_count
        completed_slices = len(done_slice_keys)
        resumed_slices = len(done_slice_keys)
        failed_slices = 0
        stop_event = asyncio.Event()

        def save_ckpt() -> None:
            tmp = ckpt_file.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(
                    {
                        "url": layer_url,
                        "where": where,
                        "bbox": geometry_bbox,
                        "done_slices": sorted(done_slice_keys),
                        "feature_count": feature_count,
                    },
                    separators=(",", ":"),
                ),
                encoding="utf-8",
            )
            tmp.replace(ckpt_file)

        # When max_features is set, cap scheduled slices to avoid over-fetching excess pages in parallel
        effective_slices = slices
        if max_features is not None and max_features > 0 and max_rec > 0:
            needed = max(1, (max_features + max_rec - 1) // max_rec)
            # Only cap if we aren't filtering spatially (bbox queries can have sparse slices)
            if not geometry_bbox and (not where or where.strip() == "1=1"):
                effective_slices = slices[: min(len(slices), needed + 1)]

        # Build bounded work queue of pending slices (no wave barriers!)
        pending: asyncio.Queue[tuple[int, int] | None] = asyncio.Queue()
        pending_count = 0
        for s_oid, e_oid in effective_slices:
            if f"{s_oid}:{e_oid}" not in done_slice_keys:
                pending.put_nowait((s_oid, e_oid))
                pending_count += 1

        n_workers = min(max(1, concurrency), max(1, pending_count))
        for _ in range(n_workers):
            pending.put_nowait(None)

        file_mode = "a" if done_slice_keys else "w"
        with out_geojsonl.open(file_mode, encoding="utf-8") as fout:

            async def worker_loop() -> None:
                nonlocal use_esri_json, feature_count, completed_slices, failed_slices
                while True:
                    item = await pending.get()
                    if item is None:
                        pending.task_done()
                        return
                    s_oid, e_oid = item
                    slice_key = f"{s_oid}:{e_oid}"
                    if stop_event.is_set():
                        pending.task_done()
                        continue

                    got_lines: list[str] = []
                    cur_oid = s_oid - 1
                    try:
                        while cur_oid < e_oid and not stop_event.is_set():
                            clause = f"{oid_field} > {cur_oid} AND {oid_field} <= {e_oid}"
                            if where and where.strip() != "1=1":
                                clause = f"({clause}) AND ({where})"
                            req_fmt = "json" if use_esri_json else "geojson"
                            params: dict[str, str] = {
                                "where": clause,
                                "outFields": eff_fields,
                                "orderByFields": f"{oid_field} ASC",
                                "resultRecordCount": str(max_rec),
                                "outSR": "4326",
                                "geometryPrecision": "6",
                                "f": req_fmt,
                            }
                            if geometry_bbox:
                                params.update(
                                    {
                                        "geometry": geometry_bbox,
                                        "geometryType": "esriGeometryEnvelope",
                                        "inSR": "4326",
                                        "spatialRel": "esriSpatialRelIntersects",
                                    }
                                )
                            try:
                                raw = await _get_json(session, f"{layer_url}/query", params, timeout_sec=timeout_sec)
                                feats = esri_to_geojson(raw) if req_fmt == "json" else (raw.get("features") or [])
                            except Exception:
                                if req_fmt != "json":
                                    use_esri_json = True
                                    req_fmt = "json"
                                    params["f"] = req_fmt
                                    raw = await _get_json(session, f"{layer_url}/query", params, timeout_sec=timeout_sec)
                                    feats = esri_to_geojson(raw)
                                else:
                                    raise

                            if not feats:
                                break

                            max_seen = cur_oid
                            for ft in feats:
                                ov = get_prop_ci(ft.get("properties") or {}, oid_field, "OBJECTID", "FID", "OID")
                                if ov is None:
                                    ov = ft.get("id")
                                if ov is not None:
                                    try:
                                        oi = int(ov)
                                        if oi > max_seen:
                                            max_seen = oi
                                    except (TypeError, ValueError):
                                        pass
                                if transform_fn is not None:
                                    ft = transform_fn(ft)
                                    if ft is None:
                                        continue
                                got_lines.append(json.dumps(ft, separators=(",", ":")) + "\n")

                            exceeded = False
                            if isinstance(raw, dict):
                                exceeded = bool(
                                    raw.get("exceededTransferLimit")
                                    or (
                                        isinstance(raw.get("properties"), dict)
                                        and raw["properties"].get("exceededTransferLimit")
                                    )
                                )
                            if (len(feats) < max_rec and not exceeded) or max_seen <= cur_oid:
                                break
                            cur_oid = max_seen

                        async with write_lock:
                            assert_disk_space(out_geojsonl.parent, min_free_gb=min_free_gb, context=out_geojsonl.name)
                            if max_features is not None and feature_count >= max_features:
                                stop_event.set()
                            else:
                                if max_features is not None and feature_count + len(got_lines) > max_features:
                                    got_lines = got_lines[: max(0, max_features - feature_count)]
                                    stop_event.set()
                                if got_lines:
                                    fout.writelines(got_lines)
                                    fout.flush()
                                    feature_count += len(got_lines)
                                done_slice_keys.add(slice_key)
                                completed_slices += 1
                                if completed_slices % 10 == 0 or completed_slices == len(effective_slices):
                                    save_ckpt()
                    except Exception:
                        async with write_lock:
                            failed_slices += 1
                    finally:
                        pending.task_done()

            await asyncio.gather(*(worker_loop() for _ in range(n_workers)))
            save_ckpt()

    if len(effective_slices) > 0 and (failed_slices / len(effective_slices)) > max_error_ratio:
        raise RuntimeError(
            f"ArcGIS harvest error rate too high for {layer_url}: "
            f"{failed_slices}/{len(effective_slices)} slices failed (limit {max_error_ratio:.0%})"
        )

    if failed_slices == 0 and (completed_slices == len(effective_slices) or stop_event.is_set()) and ckpt_file.exists():
        ckpt_file.unlink(missing_ok=True)

    elapsed = max(0.001, time.monotonic() - t0)
    return HarvestStats(
        url=layer_url,
        feature_count=feature_count,
        total_slices=len(effective_slices),
        completed_slices=completed_slices,
        failed_slices=failed_slices,
        elapsed_sec=elapsed,
        features_per_sec=feature_count / elapsed,
        resumed_slices=resumed_slices,
    )
