"""High-speed resumable async HTTP downloader hardened for all 35-state & national cohort rules.

Enforces every live-verified caveat from `docs/ARCHITECTURE.md` §3.2 & `verify-arch` #36/#40:
1. NEVER sends `Range:` (or invokes `aria2c`) for `acceptRanges=False` OR any ArcGIS Hub
   `/api/download/v1/` or `/api/v3/datasets/` URL (which drop TCP on `Range:`).
2. Automatically polls HTTP `202` cache-warm responses (ArcGIS Hub v1 exports).
3. Honors per-source `extra_headers` (`bulkDownloadHeaders`, e.g. TxGIO CloudFront browser UA)
   and retries once with a standard browser UA if HTTP 403 is received.
4. Falls back from `HEAD` 403/405 (e.g. Socrata `data.ct.gov`) to 1-byte Range GET when safe.
5. Enforces sequential per-host pacing (`>= 2.2s`) for rate-limited portals (`files.hawaii.gov`).
6. Enforces local disk-space floor (`>= 15 GiB`) pre-flight and every 64 MiB during streaming.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
import re
import shutil
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable
from urllib.parse import urlparse

import aiohttp

from .config import (
    BROWSER_USER_AGENT,
    DEFAULT_MIN_FREE_GB,
    USER_AGENT,
    DiskSpaceGuardError,
    assert_disk_space,
    get_free_disk_gb,
)

# Hosts/path patterns where Range requests MUST NEVER be sent (ArcGIS Hub dynamic exports)
_NO_RANGE_URL_SUBSTRINGS: tuple[str, ...] = (
    "/api/download/v1/",
    "/api/v3/datasets/",
    "hub.arcgis.com/api/",
)

# Rate-limited hosts requiring sequential spacing between requests
_PACED_HOST_DELAYS: dict[str, float] = {
    "files.hawaii.gov": 2.2,
}

_HOST_LOCKS: dict[str, asyncio.Lock] = {}
_HOST_LAST_TS: dict[str, float] = {}


@dataclass
class DownloadResult:
    url: str
    dest: Path
    size_bytes: int
    sha256: str
    elapsed_sec: float
    throughput_mb_s: float
    resumed: bool = False
    method: str = "aiohttp"


def normalize_url_list(val: str | list[str] | None) -> list[str]:
    """Normalize `bulkParcelUrl` / bulk URL fields (`str | list[str] | None`) to a clean URL list."""
    if not val:
        return []
    if isinstance(val, str):
        s = val.strip()
        return [s] if s else []
    if isinstance(val, list):
        return [str(u).strip() for u in val if isinstance(u, str) and u.strip()]
    return []


def must_avoid_range(url: str, accept_ranges: bool | None = None) -> bool:
    """Return True if sending `Range:` headers is forbidden for this URL."""
    if accept_ranges is False:
        return True
    low = (url or "").lower()
    return any(tok in low for tok in _NO_RANGE_URL_SUBSTRINGS)


async def _pace_host(url: str) -> None:
    host = (urlparse(url).hostname or "").lower()
    delay = _PACED_HOST_DELAYS.get(host, 0.0)
    if delay <= 0.0:
        return
    lock = _HOST_LOCKS.setdefault(host, asyncio.Lock())
    async with lock:
        now = time.monotonic()
        last = _HOST_LAST_TS.get(host, 0.0)
        wait = delay - (now - last)
        if wait > 0:
            await asyncio.sleep(wait)
        _HOST_LAST_TS[host] = time.monotonic()


def compute_sha256(path: Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while True:
            buf = fh.read(chunk_size)
            if not buf:
                break
            h.update(buf)
    return h.hexdigest()


async def probe_url(
    session: aiohttp.ClientSession,
    url: str,
    *,
    avoid_range: bool = False,
    timeout_sec: float = 30.0,
) -> tuple[int | None, bool, str | None]:
    """Return `(content_length, supports_ranges, etag_or_last_modified)`.

    Never sends a `Range:` probe when `avoid_range=True` (prevents Hub V1/V3 disconnects).
    """
    if avoid_range:
        return None, False, None

    await _pace_host(url)
    try:
        async with session.head(
            url,
            allow_redirects=True,
            timeout=aiohttp.ClientTimeout(total=timeout_sec),
        ) as resp:
            if resp.status in (200, 206):
                cl = resp.headers.get("Content-Length")
                length = int(cl) if cl and cl.isdigit() else None
                ranges = resp.headers.get("Accept-Ranges", "").lower() == "bytes"
                etag = resp.headers.get("ETag") or resp.headers.get("Last-Modified")
                # Check redirected URL too — if Hub v1 redirected to v3, disable Range!
                if must_avoid_range(str(resp.url)):
                    return length, False, etag
                return length, ranges, etag
    except Exception:
        pass

    # Fallback: 1-byte Range GET probe (handles Socrata data.ct.gov returning 403 on HEAD)
    await _pace_host(url)
    try:
        async with session.get(
            url,
            headers={"Range": "bytes=0-0"},
            allow_redirects=True,
            timeout=aiohttp.ClientTimeout(total=timeout_sec),
        ) as resp:
            if must_avoid_range(str(resp.url)):
                return None, False, None
            if resp.status == 206:
                cr = resp.headers.get("Content-Range", "")
                length = None
                if "/" in cr:
                    tail = cr.rsplit("/", 1)[-1].strip()
                    if tail.isdigit():
                        length = int(tail)
                etag = resp.headers.get("ETag") or resp.headers.get("Last-Modified")
                return length, True, etag
            if resp.status == 200:
                cl = resp.headers.get("Content-Length")
                length = int(cl) if cl and cl.isdigit() else None
                etag = resp.headers.get("ETag") or resp.headers.get("Last-Modified")
                return length, False, etag
    except Exception:
        pass
    return None, False, None


class _RangeUnsupportedError(RuntimeError):
    """Raised when an HTTP server ignores Range (e.g. HTTP 200 for start > 0) or sends a mismatched Content-Range."""


async def _download_range_chunk(
    session: aiohttp.ClientSession,
    url: str,
    part_path: Path,
    start: int,
    end: int,
    max_retries: int,
    timeout_sec: float,
    progress_cb: Callable[[int], None] | None = None,
) -> int:
    """Download inclusive byte range [start, end] into part_path at offset `start`."""
    expected = end - start + 1
    last_err: Exception | None = None
    for attempt in range(max_retries):
        try:
            await _pace_host(url)
            headers = {"Range": f"bytes={start}-{end}"}
            async with session.get(
                url,
                headers=headers,
                allow_redirects=True,
                timeout=aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=timeout_sec),
            ) as resp:
                if resp.status == 429:
                    ra = resp.headers.get("Retry-After")
                    wait_s = float(ra) if ra and ra.isdigit() else min(30.0, 3.0 * (attempt + 1))
                    await asyncio.sleep(wait_s)
                    last_err = RuntimeError("HTTP 429 rate limited")
                    continue
                if resp.status == 200:
                    if start > 0:
                        raise _RangeUnsupportedError(
                            f"Server returned HTTP 200 instead of 206 for Range bytes={start}-{end}"
                        )
                elif resp.status == 206:
                    cr = (resp.headers.get("Content-Range") or "").strip()
                    if not cr.lower().startswith(f"bytes {start}-"):
                        raise _RangeUnsupportedError(
                            f"Mismatched Content-Range {cr!r} for Range bytes={start}-{end}"
                        )
                else:
                    raise RuntimeError(f"HTTP {resp.status} for Range {start}-{end}")
                written = 0
                with part_path.open("r+b") as fh:
                    fh.seek(start)
                    async for chunk in resp.content.iter_chunked(256 * 1024):
                        if not chunk:
                            continue
                        remain = expected - written
                        if remain <= 0:
                            break
                        data = chunk if len(chunk) <= remain else chunk[:remain]
                        fh.write(data)
                        written += len(data)
                        if progress_cb:
                            progress_cb(len(data))
                if written != expected:
                    raise RuntimeError(f"Short range read: got {written}, expected {expected}")
                return written
        except _RangeUnsupportedError:
            raise
        except Exception as exc:
            last_err = exc
            if attempt + 1 < max_retries:
                await asyncio.sleep(min(20.0, (2 ** attempt) * 1.2))
    raise RuntimeError(f"Range chunk {start}-{end} failed for {url}: {last_err}")


async def _download_single_stream(
    session: aiohttp.ClientSession,
    url: str,
    part_path: Path,
    *,
    supports_ranges: bool,
    avoid_range: bool,
    min_free_gb: float,
    max_retries: int,
    timeout_sec: float,
    remote_len: int | None = None,
    poll_202_max: int = 18,
) -> int:
    """Single-connection streaming download with HTTP 202 polling, 403 UA fallback, and disk guard."""
    last_err: Exception | None = None
    extra_ua_override: str | None = None
    polls_202 = 0
    error_attempts = 0
    restarted_from_zero = False

    while True:
        try:
            await _pace_host(url)
            existing = part_path.stat().st_size if part_path.exists() else 0
            headers: dict[str, str] = {}
            if extra_ua_override:
                headers["User-Agent"] = extra_ua_override
            mode = "wb"
            if existing > 0 and supports_ranges and not avoid_range:
                headers["Range"] = f"bytes={existing}-"
                mode = "ab"
            else:
                existing = 0

            async with session.get(
                url,
                headers=headers,
                allow_redirects=True,
                timeout=aiohttp.ClientTimeout(total=None, sock_connect=30, sock_read=timeout_sec),
            ) as resp:
                # ArcGIS Hub v1 cache-warm HTTP 202 polling (tracked independently of network errors)
                if resp.status == 202:
                    if polls_202 < poll_202_max:
                        polls_202 += 1
                        await asyncio.sleep(4.0)
                        continue
                    raise RuntimeError(f"HTTP 202 cache-warm timed out after {polls_202} polls for {url}")
                if resp.status == 403 and extra_ua_override is None:
                    # CloudFront / WAF browser UA fallback (e.g., TxGIO)
                    extra_ua_override = BROWSER_USER_AGENT
                    continue
                if resp.status == 429:
                    error_attempts += 1
                    last_err = RuntimeError("HTTP 429 rate limited")
                    if error_attempts >= max_retries:
                        break
                    ra = resp.headers.get("Retry-After")
                    wait_s = float(ra) if ra and ra.isdigit() else min(30.0, 3.0 * error_attempts)
                    await asyncio.sleep(wait_s)
                    continue
                if resp.status == 416 and existing > 0:
                    if remote_len is not None and existing == remote_len and not restarted_from_zero:
                        cr = str(resp.headers.get("Content-Range") or "").strip()
                        m_cr = re.search(r"/(\d+)\Z", cr)
                        if not m_cr or int(m_cr.group(1)) == remote_len:
                            return existing
                    # Stale, unknown-length, or mismatched .part file: discard and restart from byte 0
                    part_path.unlink(missing_ok=True)
                    if not restarted_from_zero:
                        restarted_from_zero = True
                        continue
                    raise RuntimeError(f"HTTP 416 persisted after restarting from byte 0 for {url}")
                if resp.status == 200 and mode == "ab":
                    mode = "wb"
                    existing = 0
                elif resp.status not in (200, 206):
                    raise RuntimeError(f"HTTP {resp.status} downloading {url}")

                written = existing
                since_check = 0
                with part_path.open(mode) as fh:
                    async for chunk in resp.content.iter_chunked(256 * 1024):
                        if not chunk:
                            continue
                        fh.write(chunk)
                        written += len(chunk)
                        since_check += len(chunk)
                        if since_check >= 64 * 1024 * 1024:
                            assert_disk_space(
                                part_path.parent,
                                min_free_gb=min_free_gb,
                                context=part_path.name,
                                cleanup_paths=(part_path,),
                            )
                            since_check = 0
                return written
        except DiskSpaceGuardError:
            part_path.unlink(missing_ok=True)
            raise
        except Exception as exc:
            last_err = exc
            error_attempts += 1
            if error_attempts < max_retries:
                await asyncio.sleep(min(20.0, (2 ** min(error_attempts - 1, 5)) * 1.2))
            else:
                break
    raise RuntimeError(f"Stream download failed for {url}: {last_err}")


async def download_file_async(
    url: str,
    dest: Path,
    *,
    connections: int = 8,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    min_multipart_bytes: int = 8 * 1024 * 1024,
    chunk_bytes: int = 8 * 1024 * 1024,
    max_retries: int = 5,
    timeout_sec: float = 120.0,
    prefer_aria2: bool = True,
    accept_ranges: bool | None = None,
    extra_headers: dict[str, str] | None = None,
    expected_sha256: str | None = None,
) -> DownloadResult:
    """Download `url` to `dest` with resume, cohort-safe Range handling, and disk guards."""
    dest = Path(dest)
    dest.parent.mkdir(parents=True, exist_ok=True)
    assert_disk_space(dest.parent, min_free_gb=min_free_gb, context=f"pre-download {dest.name}")

    avoid_range = must_avoid_range(url, accept_ranges=accept_ranges)
    req_headers: dict[str, str] = {"User-Agent": USER_AGENT}
    if extra_headers:
        req_headers.update({str(k): str(v) for k, v in extra_headers.items()})

    # Pace rate-limited hosts by forcing single connection
    host = (urlparse(url).hostname or "").lower()
    if host in _PACED_HOST_DELAYS:
        connections = 1

    t0 = time.monotonic()
    connector = aiohttp.TCPConnector(limit=max(connections * 2, 16), ttl_dns_cache=300)
    async with aiohttp.ClientSession(connector=connector, headers=req_headers) as session:
        remote_len, supports_ranges, _ = await probe_url(session, url, avoid_range=avoid_range)
        if avoid_range:
            supports_ranges = False

        if dest.exists() and dest.stat().st_size > 0:
            local_sz = dest.stat().st_size
            if expected_sha256:
                cur_sha = compute_sha256(dest)
                if cur_sha.lower() == expected_sha256.lower():
                    return DownloadResult(
                        url=url, dest=dest, size_bytes=local_sz, sha256=cur_sha,
                        elapsed_sec=time.monotonic() - t0, throughput_mb_s=0.0, resumed=True, method="cached",
                    )
            elif remote_len is not None and local_sz == remote_len:
                return DownloadResult(
                    url=url, dest=dest, size_bytes=local_sz, sha256=compute_sha256(dest),
                    elapsed_sec=time.monotonic() - t0, throughput_mb_s=0.0, resumed=True, method="cached",
                )
            elif avoid_range and local_sz > 1024:
                # Dynamic Hub exports do not advertise Content-Length on probe; reuse existing valid file
                return DownloadResult(
                    url=url, dest=dest, size_bytes=local_sz, sha256=compute_sha256(dest),
                    elapsed_sec=time.monotonic() - t0, throughput_mb_s=0.0, resumed=True, method="cached-dynamic",
                )

        assert_disk_space(
            dest.parent,
            min_free_gb=min_free_gb,
            required_extra_bytes=remote_len or 0,
            context=dest.name,
        )

        # Optional fast-path: aria2c CLI (ONLY when Range is confirmed safe and allowed!)
        method: str | None = None
        aria2_bin = shutil.which("aria2c") if (prefer_aria2 and not avoid_range and connections > 1) else None
        extra_non_ua_headers = [
            (k, v)
            for k, v in req_headers.items()
            if k.lower() != "user-agent"
        ]
        headers_safe_for_aria2 = all(
            "\r" not in k and "\n" not in k and "\r" not in v and "\n" not in v
            for k, v in extra_non_ua_headers
        )
        if aria2_bin and headers_safe_for_aria2 and supports_ranges and remote_len and remote_len >= min_multipart_bytes:
            aria2_tmp = dest.with_suffix(dest.suffix + ".aria2tmp")
            cmd = [
                aria2_bin,
                "--continue=true",
                "--allow-overwrite=true",
                "--auto-file-renaming=false",
                f"--max-connection-per-server={min(connections, 16)}",
                f"--split={min(connections, 16)}",
                "--min-split-size=4M",
                "--max-tries=5",
                "--retry-wait=2",
                f"--user-agent={req_headers['User-Agent']}",
            ]
            for hk, hv in extra_non_ua_headers:
                cmd.append(f"--header={hk}: {hv}")
            cmd.extend(["--dir", str(aria2_tmp.parent), "--out", aria2_tmp.name, url])
            proc = await asyncio.to_thread(subprocess.run, cmd, check=False, capture_output=True, text=True)
            if proc.returncode == 0 and aria2_tmp.exists() and aria2_tmp.stat().st_size > 0:
                os.replace(aria2_tmp, dest)
                method = "aria2c"
            else:
                aria2_tmp.unlink(missing_ok=True)
                aria2_ctrl = Path(str(aria2_tmp) + ".aria2")
                aria2_ctrl.unlink(missing_ok=True)

        if method is None:
            part_path = dest.with_suffix(dest.suffix + ".part")
            mp_part_path = dest.with_suffix(dest.suffix + ".mp.part")
            used_multipart = False
            try:
                if (
                    not avoid_range
                    and supports_ranges
                    and remote_len
                    and remote_len >= min_multipart_bytes
                    and connections > 1
                ):
                    used_multipart = True
                    try:
                        with mp_part_path.open("wb") as fh:
                            fh.truncate(remote_len)

                        ranges: list[tuple[int, int]] = []
                        pos = 0
                        while pos < remote_len:
                            end = min(remote_len - 1, pos + chunk_bytes - 1)
                            ranges.append((pos, end))
                            pos = end + 1

                        sem = asyncio.Semaphore(connections)

                        async def worker(r_start: int, r_end: int) -> None:
                            async with sem:
                                if get_free_disk_gb(dest.parent) < min_free_gb:
                                    mp_part_path.unlink(missing_ok=True)
                                    raise DiskSpaceGuardError(
                                        f"Free space fell below {min_free_gb} GiB during range download"
                                    )
                                await _download_range_chunk(
                                    session, url, mp_part_path, r_start, r_end,
                                    max_retries=max_retries, timeout_sec=timeout_sec,
                                )

                        tasks = [asyncio.create_task(worker(s, e)) for s, e in ranges]
                        try:
                            await asyncio.gather(*tasks)
                        except BaseException:
                            for t in tasks:
                                if not t.done():
                                    t.cancel()
                            await asyncio.gather(*tasks, return_exceptions=True)
                            raise
                        assert_disk_space(dest.parent, min_free_gb=min_free_gb, context=f"post-download {dest.name}")
                        os.replace(mp_part_path, dest)
                        method = f"aiohttp-range-{connections}x"
                    except _RangeUnsupportedError:
                        # Server ignored Range or returned mismatched Content-Range; clean up pre-allocated file
                        # and fall back to single-stream download without Range headers!
                        mp_part_path.unlink(missing_ok=True)
                        part_path.unlink(missing_ok=True)
                        await _download_single_stream(
                            session,
                            url,
                            part_path,
                            supports_ranges=False,
                            avoid_range=True,
                            min_free_gb=min_free_gb,
                            max_retries=max_retries,
                            timeout_sec=timeout_sec,
                            remote_len=remote_len,
                        )
                        assert_disk_space(dest.parent, min_free_gb=min_free_gb, context=f"post-download {dest.name}")
                        os.replace(part_path, dest)
                        method = "aiohttp-stream-range-fallback"
                    except DiskSpaceGuardError:
                        mp_part_path.unlink(missing_ok=True)
                        raise
                    except BaseException:
                        # ALWAYS remove pre-allocated zero-filled multipart file before falling back or raising
                        mp_part_path.unlink(missing_ok=True)
                        part_path.unlink(missing_ok=True)
                        raise
                else:
                    await _download_single_stream(
                        session,
                        url,
                        part_path,
                        supports_ranges=supports_ranges,
                        avoid_range=avoid_range,
                        min_free_gb=min_free_gb,
                        max_retries=max_retries,
                        timeout_sec=timeout_sec,
                        remote_len=remote_len,
                    )
                    assert_disk_space(dest.parent, min_free_gb=min_free_gb, context=f"post-download {dest.name}")
                    os.replace(part_path, dest)
                    method = "aiohttp-stream-norange" if avoid_range else "aiohttp-stream"
            except Exception:
                if used_multipart:
                    mp_part_path.unlink(missing_ok=True)
                if part_path.exists() and (avoid_range or get_free_disk_gb(dest.parent) < min_free_gb):
                    part_path.unlink(missing_ok=True)
                raise

    sz = dest.stat().st_size
    if sz == 0:
        dest.unlink(missing_ok=True)
        raise RuntimeError(f"Downloaded empty file from {url}")
    sha = compute_sha256(dest)
    if expected_sha256 and sha.lower() != expected_sha256.lower():
        dest.unlink(missing_ok=True)
        raise RuntimeError(f"SHA256 mismatch for {dest.name}: got {sha}, expected {expected_sha256}")

    elapsed = max(0.001, time.monotonic() - t0)
    return DownloadResult(
        url=url,
        dest=dest,
        size_bytes=sz,
        sha256=sha,
        elapsed_sec=elapsed,
        throughput_mb_s=(sz / (1024 * 1024)) / elapsed,
        resumed=False,
        method=method,
    )


def download_file_sync(url: str, dest: Path, **kwargs) -> DownloadResult:
    """Synchronous convenience wrapper around `download_file_async`."""
    return asyncio.run(download_file_async(url, dest, **kwargs))
