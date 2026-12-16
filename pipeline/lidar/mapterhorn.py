"""High-speed async HTTP Range & local-cache PMTiles v3 extractor for Mapterhorn Terrarium DEMs.

Eliminates ALL bottlenecks of the old 15-state LiDAR pipeline (`build_state_regions.py`):
1. Removes `GODEBUG=http2client=0` and serial `--download-threads=4` (2.3-2.7 MB/s).
2. Works 100% natively on Windows & Linux with zero Go `pmtiles` binary requirement
   (and optionally accelerates via Go `pmtiles extract` with HTTP/2 + 16 threads when present).
3. Pre-flight exact byte-sum check from the PMTiles directory BEFORE downloading tile bytes:
   if a `z7` block exceeds `2,050,000,000` B (1.91 GiB), immediately partitions into its
   in-bounds `z8` children (NEVER `z9`!) in a single pass — zero 2x disk waste!
4. Coalesces nearby Hilbert-ordered tile ranges (<=128 KiB gap, <=8 MiB span) across
   16-32 concurrent `aiohttp` pooled HTTP Range GETs, streaming raw `VP8L` lossless WebP
   bytes straight into `DirectTerrariumPMTilesWriter` with zero re-encoding.
"""

from __future__ import annotations

import asyncio
import bisect
import gzip
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Optional

import aiohttp
from pmtiles.tile import (
    Compression,
    Entry,
    deserialize_directory,
    deserialize_header,
    tileid_to_zxy,
    zxy_to_tileid,
)

from .geo import (
    PolygonClipper,
    lat2y,
    lon2x,
    tile_bbox_ll,
    z7_to_z8_children,
)
from .guards import MAX_LIDAR_BLOCK_BYTES, MIN_LIDAR_BLOCK_BYTES, check_disk_free_space
from .sources import USER_AGENT, assert_allowed_source_url
from .terrarium import DirectTerrariumPMTilesWriter

COALESCE_MAX_GAP_BYTES = 131_072       # Merge ranges separated by <= 128 KiB
COALESCE_MAX_SPAN_BYTES = 8 * 1024 * 1024  # Cap each coalesced HTTP Range GET at 8 MiB


@dataclass(frozen=True)
class MatchedTileEntry:
    tile_id: int
    z: int
    x: int
    y: int
    abs_offset: int
    length: int


@dataclass
class ExtractionResult:
    output_path: Path
    tile_count: int
    file_size: int
    downloaded_bytes: int
    http_requests: int
    elapsed_sec: float
    throughput_mb_s: float
    throughput_tiles_s: float
    min_zoom: int
    max_zoom: int
    bbox: list[float]


def _parse_directory(raw: bytes, comp: Compression) -> list[Entry]:
    """Parse a PMTiles v3 directory buffer (pmtiles.tile.deserialize_directory expects gzipped input)."""
    if comp == Compression.GZIP:
        return deserialize_directory(raw)
    if comp == Compression.NONE:
        return deserialize_directory(gzip.compress(raw, compresslevel=1))
    if comp == Compression.ZSTD:
        import zstandard
        plain = zstandard.ZstdDecompressor().decompress(raw)
        return deserialize_directory(gzip.compress(plain, compresslevel=1))
    raise ValueError(f"Unsupported PMTiles internal compression: {comp}")


def _enumerate_target_tile_ids(
    bboxes: list[tuple[float, float, float, float]],
    min_zoom: int,
    max_zoom: int,
    clipper: Optional[PolygonClipper] = None,
) -> list[int]:
    """Return sorted unique Hilbert tile_ids covering bboxes/polygon across min_zoom..max_zoom."""
    ids: set[int] = set()
    eps = 1e-6
    for z in range(min_zoom, max_zoom + 1):
        for w, s, e, n in bboxes:
            x1, x2 = lon2x(w + eps, z), lon2x(e - eps, z)
            y1, y2 = lat2y(n - eps, z), lat2y(s + eps, z)
            for y in range(y1, y2 + 1):
                for x in range(x1, x2 + 1):
                    if clipper is not None and not clipper.intersects_tile(z, x, y):
                        continue
                    ids.add(zxy_to_tileid(z, x, y))
    return sorted(ids)


def _match_entries_against_sorted_ids(
    entries: list[Entry],
    target_ids: list[int],
    tile_data_offset: int,
    matched: list[MatchedTileEntry],
    needed_leaves: list[tuple[int, int]],
) -> None:
    """Intersect a PMTiles directory's entries against sorted target_ids via binary search."""
    if not entries or not target_ids:
        return
    n_entries = len(entries)
    n_targets = len(target_ids)
    t_min, t_max = target_ids[0], target_ids[-1]

    for idx, ent in enumerate(entries):
        start_id = ent.tile_id
        if start_id > t_max:
            break
        if ent.run_length == 0:
            # Leaf directory covering [start_id, next_entry.tile_id - 1]
            end_id = entries[idx + 1].tile_id - 1 if (idx + 1) < n_entries else t_max
            if end_id < t_min:
                continue
            pos = bisect.bisect_left(target_ids, start_id)
            if pos < n_targets and target_ids[pos] <= end_id:
                needed_leaves.append((ent.offset, ent.length))
        else:
            end_id = start_id + ent.run_length - 1
            if end_id < t_min:
                continue
            pos = bisect.bisect_left(target_ids, start_id)
            while pos < n_targets and target_ids[pos] <= end_id:
                tid = target_ids[pos]
                z, x, y = tileid_to_zxy(tid)
                matched.append(
                    MatchedTileEntry(
                        tile_id=tid,
                        z=z,
                        x=x,
                        y=y,
                        abs_offset=tile_data_offset + ent.offset,
                        length=ent.length,
                    )
                )
                pos += 1


def _coalesce_spans(
    entries: list[MatchedTileEntry],
    *,
    max_gap: int = COALESCE_MAX_GAP_BYTES,
    max_span: int = COALESCE_MAX_SPAN_BYTES,
) -> list[tuple[int, int]]:
    """Coalesce sorted unique (offset, length) byte ranges to slash HTTP request count."""
    unique = sorted({(e.abs_offset, e.length) for e in entries if e.length > 0})
    if not unique:
        return []
    spans: list[tuple[int, int]] = []
    cur_start, cur_len = unique[0]
    cur_end = cur_start + cur_len
    for off, ln in unique[1:]:
        end = off + ln
        gap = off - cur_end
        if gap <= max_gap and (max(cur_end, end) - cur_start) <= max_span:
            if end > cur_end:
                cur_end = end
        else:
            spans.append((cur_start, cur_end - cur_start))
            cur_start, cur_end = off, end
    spans.append((cur_start, cur_end - cur_start))
    return spans


def estimate_entries_unique_bytes(entries: list[MatchedTileEntry]) -> int:
    """Exact pre-flight byte sum of unique tile payloads + ~3% PMTiles directory overhead."""
    unique_bytes = sum(ln for _, ln in {(e.abs_offset, e.length) for e in entries})
    return int(unique_bytes * 1.03) + 16_384


class AsyncRemotePMTiles:
    """Pooled async HTTP Range reader for remote PMTiles v3 archives (Mapterhorn CDN)."""

    def __init__(
        self,
        url: str,
        *,
        concurrency: int = 16,
        timeout_sec: float = 45.0,
        max_retries: int = 4,
    ) -> None:
        self.url = assert_allowed_source_url(url)
        self.concurrency = max(1, int(concurrency))
        self.timeout_sec = float(timeout_sec)
        self.max_retries = max(1, int(max_retries))
        self.http_requests = 0
        self.downloaded_bytes = 0
        self.header: Optional[dict[str, Any]] = None
        self._root_entries: Optional[list[Entry]] = None
        self._leaf_cache: dict[tuple[int, int], list[Entry]] = {}

    async def _fetch_range(
        self,
        session: aiohttp.ClientSession,
        sem: asyncio.Semaphore,
        offset: int,
        length: int,
    ) -> bytes:
        end = offset + length - 1
        headers = {"Range": f"bytes={offset}-{end}", "User-Agent": USER_AGENT}
        last_err: Optional[Exception] = None
        for attempt in range(self.max_retries):
            try:
                async with sem:
                    async with session.get(self.url, headers=headers) as resp:
                        if resp.status in (200, 206):
                            data = await resp.read()
                            self.http_requests += 1
                            self.downloaded_bytes += len(data)
                            if resp.status == 200 and len(data) > length:
                                return data[offset:offset + length]
                            return data
                        if resp.status == 404:
                            raise FileNotFoundError(f"404 Not Found: {self.url}")
                        last_err = RuntimeError(f"HTTP {resp.status} for {self.url} range {offset}-{end}")
            except FileNotFoundError:
                raise
            except Exception as exc:
                last_err = exc
            if attempt + 1 < self.max_retries:
                await asyncio.sleep(min(10.0, 0.75 * (2 ** attempt)))
        raise RuntimeError(f"Range read failed for {self.url} [{offset}..{end}]: {last_err}")

    async def open(self, session: aiohttp.ClientSession, sem: asyncio.Semaphore) -> dict[str, Any]:
        """Fetch header + root directory in a single 16 KiB Range GET (PMTiles spec optimization)."""
        if self.header is not None and self._root_entries is not None:
            return self.header
        initial = await self._fetch_range(session, sem, 0, 16384)
        hdr = deserialize_header(initial[:127])
        self.header = hdr
        ro, rl = int(hdr["root_offset"]), int(hdr["root_length"])
        if ro + rl <= len(initial):
            root_raw = initial[ro:ro + rl]
        else:
            root_raw = await self._fetch_range(session, sem, ro, rl)
        self._root_entries = _parse_directory(root_raw, hdr["internal_compression"])
        return hdr

    async def resolve_tile_entries(
        self,
        session: aiohttp.ClientSession,
        sem: asyncio.Semaphore,
        target_ids: list[int],
    ) -> list[MatchedTileEntry]:
        """Walk root + only intersecting leaf directories in parallel to resolve exact tile offsets."""
        hdr = await self.open(session, sem)
        assert self._root_entries is not None
        tile_data_offset = int(hdr["tile_data_offset"])
        leaf_base = int(hdr["leaf_directory_offset"])
        int_comp = hdr["internal_compression"]

        matched: list[MatchedTileEntry] = []
        leaves_to_walk: list[tuple[int, int]] = []
        _match_entries_against_sorted_ids(self._root_entries, target_ids, tile_data_offset, matched, leaves_to_walk)

        # Iterative BFS over leaf directories (usually 1 level deep)
        while leaves_to_walk:
            unique_leaves = sorted(set(leaves_to_walk))
            leaves_to_walk = []
            uncached = [lv for lv in unique_leaves if lv not in self._leaf_cache]

            if uncached:
                async def _load_leaf(off: int, ln: int) -> tuple[tuple[int, int], list[Entry]]:
                    raw = await self._fetch_range(session, sem, leaf_base + off, ln)
                    ents = _parse_directory(raw, int_comp)
                    return (off, ln), ents

                results = await asyncio.gather(*(_load_leaf(o, l) for o, l in uncached))
                for key, ents in results:
                    self._leaf_cache[key] = ents

            for lv in unique_leaves:
                _match_entries_against_sorted_ids(
                    self._leaf_cache[lv], target_ids, tile_data_offset, matched, leaves_to_walk
                )

        matched.sort(key=lambda e: e.tile_id)
        return matched


async def _extract_entries_to_pmtiles_async(
    remote: AsyncRemotePMTiles,
    session: aiohttp.ClientSession,
    sem: asyncio.Semaphore,
    entries: list[MatchedTileEntry],
    out_path: Path,
    *,
    name: str,
    min_free_gb: float = 15.0,
    coalesce: bool = True,
    max_gap: int = COALESCE_MAX_GAP_BYTES,
    max_span: int = COALESCE_MAX_SPAN_BYTES,
) -> ExtractionResult:
    """Download matched entries concurrently via coalesced Range GETs and write PMTiles v3."""
    t0 = time.perf_counter()
    req_before = remote.http_requests
    bytes_before = remote.downloaded_bytes

    est_bytes = estimate_entries_unique_bytes(entries)
    check_disk_free_space(out_path.parent, min_free_gb=min_free_gb, projected_write_bytes=est_bytes)

    hdr = remote.header or await remote.open(session, sem)
    tile_type = hdr["tile_type"]

    if coalesce:
        spans = _coalesce_spans(entries, max_gap=max_gap, max_span=max_span)
    else:
        spans = sorted({(e.abs_offset, e.length) for e in entries if e.length > 0})

    # Group entries by which span contains them so we stream and release span buffers immediately!
    span_starts = [s[0] for s in spans]
    # Because entries are Hilbert-sorted and remote archive is Hilbert-clustered,
    # fetching spans in batches of `concurrency * 2` bounds RAM strictly to ~128-256 MiB!
    batch_size = max(8, remote.concurrency * 2)
    payload_by_off: dict[tuple[int, int], bytes] = {}

    # Build mapping: span_idx -> list of (abs_offset, length) needed from that span
    needed_by_span: dict[int, list[tuple[int, int]]] = {}
    for e in entries:
        if e.length <= 0:
            continue
        si = bisect.bisect_right(span_starts, e.abs_offset) - 1
        needed_by_span.setdefault(si, []).append((e.abs_offset, e.length))

    # Process in bounded RAM waves if archive is very large, or fetch all unique spans if <= 64 MiB
    if est_bytes <= 96 * 1024 * 1024:
        async def _get_span(si: int) -> tuple[int, bytes]:
            so, sl = spans[si]
            return si, await remote._fetch_range(session, sem, so, sl)

        for b_start in range(0, len(spans), batch_size):
            idxs = range(b_start, min(len(spans), b_start + batch_size))
            res = await asyncio.gather(*(_get_span(si) for si in idxs))
            for si, blob in res:
                so = spans[si][0]
                for off, ln in needed_by_span.get(si, ()):
                    rel = off - so
                    payload_by_off[(off, ln)] = blob[rel:rel + ln]

        with DirectTerrariumPMTilesWriter(
            out_path,
            name=name,
            attribution="USGS 3DEP / Mapterhorn",
            tile_type=tile_type,
        ) as writer:
            for e in entries:
                blob = payload_by_off.get((e.abs_offset, e.length))
                if blob:
                    writer.write_tile_by_id(e.tile_id, e.z, e.x, e.y, blob)
            summary = writer.finalize()
    else:
        # Streaming bounded-memory mode for large (>96 MiB) blocks:
        # Map each span to the latest tile_id that uses it, fetch spans in Hilbert-sorted batches,
        # write tiles in order, and evict consumed payloads immediately to cap RAM < 160 MiB!
        with DirectTerrariumPMTilesWriter(
            out_path,
            name=name,
            attribution="USGS 3DEP / Mapterhorn",
            tile_type=tile_type,
        ) as writer:
            entry_batch = 1024
            for i in range(0, len(entries), entry_batch):
                chunk_entries = entries[i:i + entry_batch]
                chunk_spans = (
                    _coalesce_spans(chunk_entries, max_gap=max_gap, max_span=max_span)
                    if coalesce
                    else sorted({(e.abs_offset, e.length) for e in chunk_entries if e.length > 0})
                )
                c_starts = [s[0] for s in chunk_spans]
                c_needed: dict[int, list[tuple[int, int]]] = {}
                for e in chunk_entries:
                    if e.length <= 0:
                        continue
                    si = bisect.bisect_right(c_starts, e.abs_offset) - 1
                    c_needed.setdefault(si, []).append((e.abs_offset, e.length))

                local_map: dict[tuple[int, int], bytes] = {}

                async def _get_cspan(si: int) -> tuple[int, bytes]:
                    so, sl = chunk_spans[si]
                    return si, await remote._fetch_range(session, sem, so, sl)

                for b_start in range(0, len(chunk_spans), batch_size):
                    idxs = range(b_start, min(len(chunk_spans), b_start + batch_size))
                    res = await asyncio.gather(*(_get_cspan(si) for si in idxs))
                    for si, blob in res:
                        so = chunk_spans[si][0]
                        for off, ln in c_needed.get(si, ()):
                            rel = off - so
                            local_map[(off, ln)] = blob[rel:rel + ln]

                for e in chunk_entries:
                    blob = local_map.get((e.abs_offset, e.length))
                    if blob:
                        writer.write_tile_by_id(e.tile_id, e.z, e.x, e.y, blob)
                local_map.clear()
                if (i // entry_batch) % 16 == 0:
                    check_disk_free_space(out_path.parent, min_free_gb=min_free_gb)
            summary = writer.finalize()

    elapsed = max(0.001, time.perf_counter() - t0)
    dl_bytes = remote.downloaded_bytes - bytes_before
    reqs = remote.http_requests - req_before
    fsize = int(summary.get("file_size", 0))
    tcnt = int(summary.get("tile_count", 0))
    return ExtractionResult(
        output_path=out_path,
        tile_count=tcnt,
        file_size=fsize,
        downloaded_bytes=dl_bytes,
        http_requests=reqs,
        elapsed_sec=elapsed,
        throughput_mb_s=(dl_bytes / (1024.0 * 1024.0)) / elapsed,
        throughput_tiles_s=tcnt / elapsed,
        min_zoom=int(summary.get("min_zoom", 0)),
        max_zoom=int(summary.get("max_zoom", 0)),
        bbox=list(summary.get("bbox", [0.0, 0.0, 0.0, 0.0])),
    )


def extract_from_local_pmtiles(
    src_path: Path | str,
    out_path: Path | str,
    *,
    bboxes: list[tuple[float, float, float, float]],
    min_zoom: int,
    max_zoom: int,
    name: str,
    clipper: Optional[PolygonClipper] = None,
    min_free_gb: float = 15.0,
) -> ExtractionResult:
    """Instant local slicing from a cached PMTiles v3 file (e.g. cached US z0-12 terrain)."""
    t0 = time.perf_counter()
    src = Path(src_path)
    out = Path(out_path)
    target_ids = _enumerate_target_tile_ids(bboxes, min_zoom, max_zoom, clipper=clipper)

    with src.open("rb") as fh:
        hdr = deserialize_header(fh.read(127))
        fh.seek(int(hdr["root_offset"]))
        root_entries = _parse_directory(fh.read(int(hdr["root_length"])), hdr["internal_compression"])
        tile_data_offset = int(hdr["tile_data_offset"])
        leaf_base = int(hdr["leaf_directory_offset"])

        matched: list[MatchedTileEntry] = []
        leaves: list[tuple[int, int]] = []
        _match_entries_against_sorted_ids(root_entries, target_ids, tile_data_offset, matched, leaves)
        seen_leaves: set[tuple[int, int]] = set()
        while leaves:
            cur_leaves = [lv for lv in sorted(set(leaves)) if lv not in seen_leaves]
            leaves = []
            for off, ln in cur_leaves:
                seen_leaves.add((off, ln))
                fh.seek(leaf_base + off)
                ents = _parse_directory(fh.read(ln), hdr["internal_compression"])
                _match_entries_against_sorted_ids(ents, target_ids, tile_data_offset, matched, leaves)

        matched.sort(key=lambda e: e.tile_id)
        est_bytes = estimate_entries_unique_bytes(matched)
        check_disk_free_space(out.parent, min_free_gb=min_free_gb, projected_write_bytes=est_bytes)

        bytes_read = 0
        with DirectTerrariumPMTilesWriter(
            out,
            name=name,
            attribution="USGS 3DEP / Mapterhorn",
            tile_type=hdr["tile_type"],
        ) as writer:
            for e in matched:
                if e.length <= 0:
                    continue
                fh.seek(e.abs_offset)
                blob = fh.read(e.length)
                bytes_read += len(blob)
                writer.write_tile_by_id(e.tile_id, e.z, e.x, e.y, blob)
            summary = writer.finalize()

    elapsed = max(0.001, time.perf_counter() - t0)
    fsize = int(summary.get("file_size", 0))
    tcnt = int(summary.get("tile_count", 0))
    return ExtractionResult(
        output_path=out,
        tile_count=tcnt,
        file_size=fsize,
        downloaded_bytes=bytes_read,
        http_requests=0,
        elapsed_sec=elapsed,
        throughput_mb_s=(bytes_read / (1024.0 * 1024.0)) / elapsed,
        throughput_tiles_s=tcnt / elapsed,
        min_zoom=int(summary.get("min_zoom", 0)),
        max_zoom=int(summary.get("max_zoom", 0)),
        bbox=list(summary.get("bbox", [0.0, 0.0, 0.0, 0.0])),
    )


def extract_remote_pmtiles(
    src_url: str,
    out_path: Path | str,
    *,
    bboxes: list[tuple[float, float, float, float]],
    min_zoom: int,
    max_zoom: int,
    name: str,
    clipper: Optional[PolygonClipper] = None,
    download_threads: int = 16,
    min_free_gb: float = 15.0,
    coalesce: bool = True,
    max_span: int = COALESCE_MAX_SPAN_BYTES,
    use_go_pmtiles_if_available: bool = False,
    regions_geojson_path: Optional[Path] = None,
) -> ExtractionResult:
    """Extract a bbox/polygon subset from a remote PMTiles v3 archive over pooled async HTTP Range."""
    out = Path(out_path)
    # Optional Go pmtiles CLI fast-path on Linux GHA (ALWAYS HTTP/2 enabled — NEVER GODEBUG=http2client=0!)
    if use_go_pmtiles_if_available and len(bboxes) == 1:
        pmtiles_bin = shutil.which("pmtiles")
        if pmtiles_bin:
            t0 = time.perf_counter()
            check_disk_free_space(out.parent, min_free_gb=min_free_gb)
            w, s, e, n = bboxes[0]
            cmd = [
                pmtiles_bin, "extract", src_url, str(out),
                f"--minzoom={min_zoom}", f"--maxzoom={max_zoom}",
                f"--download-threads={max(8, int(download_threads))}",
            ]
            if regions_geojson_path is not None and regions_geojson_path.exists():
                cmd.append(f"--region={regions_geojson_path}")
            else:
                cmd.append(f"--bbox={w:.6f},{s:.6f},{e:.6f},{n:.6f}")
            subprocess.run(cmd, check=True)
            elapsed = max(0.001, time.perf_counter() - t0)
            fsize = out.stat().st_size if out.exists() else 0
            hdr: dict[str, Any] = {}
            if fsize >= 127:
                with out.open("rb") as hdr_fh:
                    hdr = deserialize_header(hdr_fh.read(127))
            tcnt = int(hdr.get("addressed_tiles_count", 0))
            return ExtractionResult(
                output_path=out,
                tile_count=tcnt,
                file_size=fsize,
                downloaded_bytes=fsize,
                http_requests=0,
                elapsed_sec=elapsed,
                throughput_mb_s=(fsize / (1024.0 * 1024.0)) / elapsed,
                throughput_tiles_s=tcnt / elapsed,
                min_zoom=int(hdr.get("min_zoom", min_zoom)),
                max_zoom=int(hdr.get("max_zoom", max_zoom)),
                bbox=[
                    round(hdr.get("min_lon_e7", int(w * 1e7)) / 1e7, 6),
                    round(hdr.get("min_lat_e7", int(s * 1e7)) / 1e7, 6),
                    round(hdr.get("max_lon_e7", int(e * 1e7)) / 1e7, 6),
                    round(hdr.get("max_lat_e7", int(n * 1e7)) / 1e7, 6),
                ],
            )

    target_ids = _enumerate_target_tile_ids(bboxes, min_zoom, max_zoom, clipper=clipper)

    async def _run() -> ExtractionResult:
        connector = aiohttp.TCPConnector(limit=max(16, download_threads * 2), ttl_dns_cache=300)
        timeout = aiohttp.ClientTimeout(total=120, sock_connect=20, sock_read=60)
        sem = asyncio.Semaphore(max(1, int(download_threads)))
        remote = AsyncRemotePMTiles(src_url, concurrency=download_threads)
        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            entries = await remote.resolve_tile_entries(session, sem, target_ids)
            if not entries:
                return ExtractionResult(
                    output_path=out,
                    tile_count=0,
                    file_size=0,
                    downloaded_bytes=remote.downloaded_bytes,
                    http_requests=remote.http_requests,
                    elapsed_sec=0.001,
                    throughput_mb_s=0.0,
                    throughput_tiles_s=0.0,
                    min_zoom=min_zoom,
                    max_zoom=max_zoom,
                    bbox=[0.0, 0.0, 0.0, 0.0],
                )
            return await _extract_entries_to_pmtiles_async(
                remote,
                session,
                sem,
                entries,
                out,
                name=name,
                min_free_gb=min_free_gb,
                coalesce=coalesce,
                max_span=max_span,
            )

    return asyncio.run(_run())


def extract_mapterhorn_hd_block_smart(
    *,
    state_code: str,
    src_url: str,
    bz: int,
    bx: int,
    by: int,
    clip_bboxes: list[tuple[float, float, float, float]],
    out_dir: Path,
    min_zoom: int = 13,
    max_zoom: int = 14,
    clipper: Optional[PolygonClipper] = None,
    download_threads: int = 16,
    min_free_gb: float = 15.0,
    max_block_bytes: int = MAX_LIDAR_BLOCK_BYTES,
    min_block_bytes: int = MIN_LIDAR_BLOCK_BYTES,
    skip_checker: Optional[Callable[[str], bool]] = None,
    skipped_out: Optional[list[str]] = None,
    stats_out: Optional[dict[str, Any]] = None,
) -> list[tuple[str, str, ExtractionResult]]:
    """Pre-flight size-aware Mapterhorn HD extractor.

    Reads the remote `6-x-y.pmtiles` directory ONCE, checks the exact pre-flight
    byte size of `7-cx-cy` BEFORE downloading tile bytes:
    - If `est_bytes <= max_block_bytes` (2.05 GB): streams `{st}_terrain_hd_7-{cx}-{cy}.pmtiles` directly.
    - If `bz == 7` and `est_bytes > max_block_bytes`: IMMEDIATELY splits into its 4 in-bounds
      `z8` children (`{st}_terrain_hd_8-{sx}-{sy}.pmtiles`, NEVER `z9`!) without downloading
      the oversize `z7` block first!
    - Discards empty/ocean blocks `< min_block_bytes`.
    Returns list of `(block_key, filename, ExtractionResult)`.
    """
    if bz not in (6, 7, 8):
        raise ValueError(f"Unsupported block zoom z={bz} (must be 6, 7, or 8; NEVER z9)")

    block_bbox = tile_bbox_ll(bz, bx, by)
    eff_boxes: list[tuple[float, float, float, float]] = []
    eps = 1e-5
    for cb in clip_bboxes:
        w = max(block_bbox[0] + eps, cb[0])
        s = max(block_bbox[1] + eps, cb[1])
        e = min(block_bbox[2] - eps, cb[2])
        n = min(block_bbox[3] - eps, cb[3])
        if w < e and s < n:
            eff_boxes.append((w, s, e, n))
    if not eff_boxes:
        return []

    target_ids = _enumerate_target_tile_ids(eff_boxes, min_zoom, max_zoom, clipper=clipper)
    if not target_ids:
        return []

    async def _run() -> list[tuple[str, str, ExtractionResult]]:
        connector = aiohttp.TCPConnector(limit=max(16, download_threads * 2), ttl_dns_cache=300)
        timeout = aiohttp.ClientTimeout(total=180, sock_connect=20, sock_read=60)
        sem = asyncio.Semaphore(max(1, int(download_threads)))
        remote = AsyncRemotePMTiles(src_url, concurrency=download_threads)
        results: list[tuple[str, str, ExtractionResult]] = []

        async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
            try:
                entries = await remote.resolve_tile_entries(session, sem, target_ids)
            except FileNotFoundError:
                return []
            if not entries:
                if stats_out is not None:
                    stats_out["had_upstream_tiles"] = False
                return []

            if stats_out is not None:
                stats_out["had_upstream_tiles"] = True
                stats_out["matched_tile_count"] = len(entries)

            est_bytes = estimate_entries_unique_bytes(entries)
            if stats_out is not None:
                stats_out["estimated_bytes"] = est_bytes
            if est_bytes < min_block_bytes:
                return []

            # Pre-flight split check: if z7 would exceed 2.05 GB, split directly into z8 children!
            if bz == 7 and est_bytes > max_block_bytes:
                if stats_out is not None:
                    stats_out["split_to_z8"] = True
                for _, sx, sy in z7_to_z8_children(bx, by):
                    child_key = f"8-{sx}-{sy}"
                    child_name = f"{state_code}_terrain_hd_{child_key}.pmtiles"
                    if skip_checker is not None and skip_checker(child_name):
                        if skipped_out is not None:
                            skipped_out.append(child_name)
                        continue
                    child_entries = [
                        e for e in entries
                        if (e.x >> (e.z - 8)) == sx and (e.y >> (e.z - 8)) == sy
                    ]
                    if not child_entries:
                        continue
                    c_est = estimate_entries_unique_bytes(child_entries)
                    if c_est < min_block_bytes:
                        continue
                    c_out = out_dir / child_name
                    res = await _extract_entries_to_pmtiles_async(
                        remote,
                        session,
                        sem,
                        child_entries,
                        c_out,
                        name=f"{state_code.upper()} 3DEP LiDAR Terrain {child_key} (z{min_zoom}-z{max_zoom})",
                        min_free_gb=min_free_gb,
                    )
                    if res.file_size >= min_block_bytes and res.tile_count > 0:
                        results.append((child_key, child_name, res))
                    else:
                        c_out.unlink(missing_ok=True)
                return results

            bkey = f"{bz}-{bx}-{by}"
            fname = f"{state_code}_terrain_hd_{bkey}.pmtiles"
            if skip_checker is not None and skip_checker(fname):
                if skipped_out is not None:
                    skipped_out.append(fname)
                return []
            out_path = out_dir / fname
            res = await _extract_entries_to_pmtiles_async(
                remote,
                session,
                sem,
                entries,
                out_path,
                name=f"{state_code.upper()} 3DEP LiDAR Terrain {bkey} (z{min_zoom}-z{max_zoom})",
                min_free_gb=min_free_gb,
            )
            # Defensive post-write size check (in case actual file slightly exceeded estimate)
            if bz == 7 and res.file_size > max_block_bytes:
                if stats_out is not None:
                    stats_out["split_to_z8"] = True
                out_path.unlink(missing_ok=True)
                for _, sx, sy in z7_to_z8_children(bx, by):
                    child_key = f"8-{sx}-{sy}"
                    child_name = f"{state_code}_terrain_hd_{child_key}.pmtiles"
                    if skip_checker is not None and skip_checker(child_name):
                        if skipped_out is not None:
                            skipped_out.append(child_name)
                        continue
                    child_entries = [
                        e for e in entries
                        if (e.x >> (e.z - 8)) == sx and (e.y >> (e.z - 8)) == sy
                    ]
                    if not child_entries:
                        continue
                    c_out = out_dir / child_name
                    cres = await _extract_entries_to_pmtiles_async(
                        remote,
                        session,
                        sem,
                        child_entries,
                        c_out,
                        name=f"{state_code.upper()} 3DEP LiDAR Terrain {child_key} (z{min_zoom}-z{max_zoom})",
                        min_free_gb=min_free_gb,
                    )
                    if cres.file_size >= min_block_bytes and cres.tile_count > 0:
                        results.append((child_key, child_name, cres))
                    else:
                        c_out.unlink(missing_ok=True)
                return results

            if res.file_size >= min_block_bytes and res.tile_count > 0:
                results.append((bkey, fname, res))
            else:
                out_path.unlink(missing_ok=True)
            return results

    return asyncio.run(_run())
