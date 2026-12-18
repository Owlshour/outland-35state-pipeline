"""Zero-disk-overflow streaming uploader & manifest publisher for Cloudflare R2 staging.

Implements the locked `eng-sync` contract (`docs/ARCHITECTURE.md` §5.4):
- Hard-enforces `StagingPolicy` (`outland-35state-staging` bucket + allowlisted
  prefixes + 35-state isolation) before every R2 request.
- Streams multipart uploads (64 MiB chunks, 8 threads), stores `Metadata.sha256`,
  verifies remote `HEAD ContentLength` + `sha256`, and unlinks local temp files
  immediately after confirmed remote integrity.
- Checks local disk free-space floor (>= 15.0 GiB) BEFORE downloading objects
  from staging.
- Publishes schema-valid `ShardCheckpoint`, `DropInProdManifest`,
  `StateStagingManifest`, and `checksums.sha256` directly to staging.

CLI:
  python -m pipeline.orchestrator.r2_sync upload --file <path> --key <r2_key>
  python -m pipeline.orchestrator.r2_sync download --key <r2_key> --out <path>
  python -m pipeline.orchestrator.r2_sync exists --key <r2_key>
  python -m pipeline.orchestrator.r2_sync list --prefix <prefix>
  python -m pipeline.orchestrator.r2_sync publish-manifests --state <st> --registry catalog/registry_35states.json
  python -m pipeline.orchestrator.r2_sync check-bucket
"""

from __future__ import annotations

import argparse
import concurrent.futures
import configparser
import copy
import dataclasses
import datetime
import hashlib
import json
import logging
import math
import os
import re
import shutil
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Iterable

from pipeline.orchestrator.safety import (
    ALLOWED_BUCKETS,
    ALLOWED_PREFIXES,
    DEFAULT_STAGING_POLICY,
    FORBIDDEN_BUCKET_RE,
    FORBIDDEN_PROD_BUCKETS,
    MIN_FREE_DISK_GIB,
    SAFE_OBJECT_KEY_RE,
    STAGING_BUCKET,
    VALID_SEGMENT_RE,
    DiskSpaceGuardError,
    StagingIsolationError,
    StagingPolicy,
    check_disk_space,
    normalize_s3_key,
    redact_secrets,
    validate_staging_target,
    validate_state_code,
)

LOGGER = logging.getLogger(__name__)

SHA256_RE = re.compile(r"^[0-9a-f]{64}\Z")
MULTIPART_THRESHOLD_BYTES = 64 * 1024 * 1024  # 64 MiB
MULTIPART_CHUNKSIZE_BYTES = 64 * 1024 * 1024  # 64 MiB (keeps 1.5 TB < 24k Class A ops)
MULTIPART_MAX_CONCURRENCY = 8

_CONTENT_TYPES: dict[str, str] = {
    ".pmtiles": "application/vnd.pmtiles",
    ".db": "application/vnd.sqlite3",
    ".sqlite": "application/vnd.sqlite3",
    ".gpkg": "application/geopackage+sqlite3",
    ".parquet": "application/vnd.apache.parquet",
    ".json": "application/json; charset=utf-8",
    ".geojson": "application/geo+json; charset=utf-8",
    ".sha256": "text/plain; charset=utf-8",
    ".zip": "application/zip",
    ".gz": "application/gzip",
    ".tar": "application/x-tar",
    ".zst": "application/zstd",
}

_NON_RETRYABLE_EXC = (
    StagingIsolationError,
    DiskSpaceGuardError,
    FileNotFoundError,
    IsADirectoryError,
    ValueError,
    KeyError,
)


def utc_now_iso() -> str:
    """Return ISO-8601 UTC timestamp with trailing 'Z' matching manifest_schema.json."""
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclasses.dataclass(frozen=True)
class UploadResult:
    bucket: str
    r2_key: str
    filename: str
    size_bytes: int
    sha256: str
    elapsed_sec: float
    throughput_mb_s: float
    verified_head: bool
    deleted_local: bool
    dry_run: bool = False

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


def compute_sha256(path: str | Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    """Stream-hash a local file with SHA-256 in constant memory."""
    h = hashlib.sha256()
    with Path(path).open("rb") as fh:
        while True:
            chunk = fh.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
    return h.hexdigest()


def verify_pmtiles_header_quick(path: str | Path) -> dict[str, Any]:
    """Validate PMTiles v3 binary header locally (plus `pmtiles verify` CLI if installed)."""
    p = Path(path)
    fsize = p.stat().st_size
    if fsize < 127:
        raise ValueError(f"PMTiles file too small ({fsize} < 127 bytes): {p.name}")

    with p.open("rb") as fh:
        raw = fh.read(127)
    if raw[0:7] != b"PMTiles":
        raise ValueError(f"Invalid PMTiles magic in {p.name}: {raw[0:7]!r}")
    spec_version = raw[7]
    if spec_version != 3:
        raise ValueError(f"Unsupported PMTiles spec version {spec_version} in {p.name} (expected 3)")

    (
        root_off, root_len,
        meta_off, meta_len,
        leaf_off, leaf_len,
        tile_off, tile_len,
        addressed_tiles, tile_entries, tile_contents,
    ) = struct.unpack_from("<11Q", raw, 8)
    (
        clustered, int_comp, tile_comp, tile_type,
        min_zoom, max_zoom,
        min_lon_e7, min_lat_e7, max_lon_e7, max_lat_e7,
        center_zoom, center_lon_e7, center_lat_e7,
    ) = struct.unpack_from("<6B4iB2i", raw, 96)

    for label, off, ln in (
        ("root_dir", root_off, root_len),
        ("json_metadata", meta_off, meta_len),
        ("leaf_dirs", leaf_off, leaf_len),
        ("tile_data", tile_off, tile_len),
    ):
        if off + ln > fsize:
            raise ValueError(f"PMTiles section '{label}' exceeds EOF in {p.name} ({off}+{ln} > {fsize})")

    if addressed_tiles < 1 or tile_entries < 1:
        raise ValueError(
            f"PMTiles archive {p.name} has 0 tiles (addressed={addressed_tiles}, entries={tile_entries})"
        )
    if min_zoom > max_zoom:
        raise ValueError(f"PMTiles archive {p.name} has invalid zoom range {min_zoom}..{max_zoom}")

    bbox = [min_lon_e7 / 1e7, min_lat_e7 / 1e7, max_lon_e7 / 1e7, max_lat_e7 / 1e7]
    if bbox[1] > bbox[3] or bbox[1] < -90.0 or bbox[3] > 90.0:
        raise ValueError(f"PMTiles archive {p.name} has inverted/invalid latitude bbox {bbox}")
    if bbox[0] < -180.0 or bbox[0] > 180.0 or bbox[2] < -180.0 or bbox[2] > 180.0:
        raise ValueError(f"PMTiles archive {p.name} has out-of-range longitude bbox {bbox}")
    # Antimeridian-crossing archives (e.g., Alaska Aleutians crossing +-180 deg) have min_lon > 0 and max_lon < 0.
    is_antimeridian = bbox[0] > 0.0 and bbox[2] < 0.0
    if bbox[0] > bbox[2] and not is_antimeridian:
        raise ValueError(f"PMTiles archive {p.name} has inverted bbox {bbox}")

    pmtiles_bin = shutil.which("pmtiles")
    if pmtiles_bin:
        proc = subprocess.run(
            [pmtiles_bin, "verify", str(p)],
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            detail = redact_secrets((proc.stderr or proc.stdout or "").strip())
            raise ValueError(f"`pmtiles verify` failed for {p.name}: {detail}")

    return {
        "spec_version": spec_version,
        "addressed_tiles": addressed_tiles,
        "tile_entries": tile_entries,
        "tile_contents": tile_contents,
        "clustered": bool(clustered),
        "internal_compression": int_comp,
        "tile_compression": tile_comp,
        "tile_type": tile_type,
        "min_zoom": min_zoom,
        "max_zoom": max_zoom,
        "bbox": bbox,
    }


def _guess_content_type(path_or_key: str | Path) -> str:
    ext = Path(str(path_or_key)).suffix.lower()
    return _CONTENT_TYPES.get(ext, "application/octet-stream")


def load_r2_credentials() -> tuple[str, str, str]:
    """Resolve (endpoint_url, access_key_id, secret_access_key) from env or rclone.conf.

    Never prints or includes credential values in raised exceptions.
    """
    acct = os.environ.get("R2_ACCOUNT_ID", "").strip()
    ak = os.environ.get("R2_ACCESS_KEY_ID", "").strip()
    sk = os.environ.get("R2_SECRET_ACCESS_KEY", "").strip()
    endpoint = os.environ.get("R2_ENDPOINT_URL", "").strip()
    if not endpoint and acct:
        endpoint = f"https://{acct}.r2.cloudflarestorage.com"

    if not (ak and sk and endpoint):
        candidates: list[Path] = []
        env_rclone = os.environ.get("RCLONE_CONFIG", "").strip()
        if env_rclone:
            candidates.append(Path(env_rclone))
        appdata = os.environ.get("APPDATA", "").strip()
        if appdata:
            candidates.append(Path(appdata) / "rclone" / "rclone.conf")
        candidates.append(Path.home() / ".config" / "rclone" / "rclone.conf")

        for cand in candidates:
            if not cand.exists() or not cand.is_file():
                continue
            cp = configparser.ConfigParser(interpolation=None)
            cp.read(cand, encoding="utf-8")
            sections = list(cp.sections())
            if "r2" in sections:
                sections.remove("r2")
                sections.insert(0, "r2")
            for sec in sections:
                ep = cp.get(sec, "endpoint", fallback="").strip()
                if "r2.cloudflarestorage.com" in ep.lower():
                    endpoint = ep
                    ak = cp.get(sec, "access_key_id", fallback="").strip()
                    sk = cp.get(sec, "secret_access_key", fallback="").strip()
                    break
            if ak and sk and endpoint:
                break

    if not (ak and sk and endpoint):
        raise RuntimeError(
            "Missing R2 S3 credentials: set R2_ACCOUNT_ID, R2_ACCESS_KEY_ID, "
            "and R2_SECRET_ACCESS_KEY env vars or configure an [r2] remote in rclone.conf."
        )
    if not endpoint.startswith("https://"):
        endpoint = "https://" + endpoint.lstrip("/")
    return endpoint, ak, sk


def create_r2_client():
    """Create a pooled boto3 S3 client configured for Cloudflare R2."""
    import boto3
    from botocore.config import Config

    endpoint, ak, sk = load_r2_credentials()
    cfg = Config(
        region_name="auto",
        retries={"max_attempts": 5, "mode": "adaptive"},
        max_pool_connections=16,
        connect_timeout=30,
        read_timeout=180,
        s3={"addressing_style": "path"},
    )
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        aws_access_key_id=ak,
        aws_secret_access_key=sk,
        config=cfg,
    )


# Compatibility aliases for ops-launch / downstream callers
get_r2_client = create_r2_client
_get_client = create_r2_client


def _extract_sha256_meta(head_resp: dict[str, Any]) -> str | None:
    meta = head_resp.get("Metadata") or {}
    raw = meta.get("sha256")
    if raw is None:
        for k, v in meta.items():
            if str(k).lower() == "sha256":
                raw = v
                break
    s = str(raw or "").strip().lower()
    return s if SHA256_RE.match(s) else None


extract_sha256_meta = _extract_sha256_meta


def _is_not_found_exc(exc: Exception) -> bool:
    resp = getattr(exc, "response", None) or {}
    code = str((resp.get("Error") or {}).get("Code", ""))
    status = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode", 0) or 0)
    return status == 404 or code in ("404", "NoSuchKey", "NotFound")


def _is_precondition_failed_exc(exc: Exception) -> bool:
    resp = getattr(exc, "response", None) or {}
    code = str((resp.get("Error") or {}).get("Code", ""))
    status = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode", 0) or 0)
    return status in (412, 409) or code in ("PreconditionFailed", "ConditionalRequestConflict", "412")


def _retry_call(fn, *, max_retries: int = 4, base_delay: float = 1.5):
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            return fn()
        except _NON_RETRYABLE_EXC:
            raise
        except Exception as exc:
            if _is_precondition_failed_exc(exc):
                raise
            last_exc = exc
            if attempt + 1 >= max_retries:
                raise RuntimeError(redact_secrets(f"R2 operation failed after {max_retries} attempts: {exc}")) from exc
            time.sleep(base_delay * (2 ** attempt))
    assert last_exc is not None
    raise last_exc


def upload_file(
    local_path: str | Path,
    r2_key: str,
    *,
    bucket: str = STAGING_BUCKET,
    verify_pmtiles: bool = True,
    delete_local: bool = True,
    content_type: str | None = None,
    min_size_bytes: int | None = None,
    dry_run: bool = False,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    max_retries: int = 4,
) -> UploadResult:
    """Verify, SHA-256 hash, multipart-upload, HEAD-verify, and clean up a local staging artifact."""
    b, norm_key = validate_staging_target(bucket, r2_key, policy=policy, operation="write")

    lp = Path(local_path)
    if not lp.exists() or not lp.is_file():
        raise FileNotFoundError(f"Local artifact not found: {lp}")

    size_bytes = lp.stat().st_size
    ext = lp.suffix.lower()
    floor = min_size_bytes if min_size_bytes is not None else (1025 if ext in (".pmtiles", ".db") else 1)
    if size_bytes < floor:
        raise ValueError(f"Refusing to upload undersized artifact {lp.name}: {size_bytes} < {floor} bytes")

    if verify_pmtiles and ext == ".pmtiles":
        verify_pmtiles_header_quick(lp)

    t0 = time.monotonic()
    sha_hex = compute_sha256(lp)
    ct = content_type or _guess_content_type(norm_key)

    if dry_run:
        elapsed = max(1e-6, time.monotonic() - t0)
        return UploadResult(
            bucket=b,
            r2_key=norm_key,
            filename=lp.name,
            size_bytes=size_bytes,
            sha256=sha_hex,
            elapsed_sec=round(elapsed, 3),
            throughput_mb_s=0.0,
            verified_head=False,
            deleted_local=False,
            dry_run=True,
        )

    from boto3.s3.transfer import TransferConfig

    s3 = client or create_r2_client()
    tcfg = TransferConfig(
        multipart_threshold=MULTIPART_THRESHOLD_BYTES,
        multipart_chunksize=MULTIPART_CHUNKSIZE_BYTES,
        max_concurrency=MULTIPART_MAX_CONCURRENCY,
    )
    extra_args = {
        "Metadata": {"sha256": sha_hex},
        "ContentType": ct,
    }

    upload_t0 = time.monotonic()

    def _do_upload() -> dict[str, Any]:
        s3.upload_file(
            str(lp),
            b,
            norm_key,
            ExtraArgs=extra_args,
            Config=tcfg,
        )
        head = s3.head_object(Bucket=b, Key=norm_key)
        remote_len = int(head.get("ContentLength", -1))
        if remote_len != size_bytes:
            raise RuntimeError(
                f"Post-upload ContentLength mismatch for r2://{b}/{norm_key}: "
                f"remote={remote_len} != local={size_bytes}"
            )
        remote_sha = _extract_sha256_meta(head)
        if remote_sha != sha_hex:
            raise RuntimeError(
                f"Post-upload sha256 metadata verification failed for r2://{b}/{norm_key}: "
                f"remote={remote_sha!r} != local={sha_hex!r}"
            )
        return head

    _retry_call(_do_upload, max_retries=max_retries)
    elapsed = max(1e-6, time.monotonic() - upload_t0)
    mb_s = (size_bytes / (1024 * 1024)) / elapsed

    deleted = False
    if delete_local:
        os.remove(lp)
        deleted = True

    return UploadResult(
        bucket=b,
        r2_key=norm_key,
        filename=lp.name,
        size_bytes=size_bytes,
        sha256=sha_hex,
        elapsed_sec=round(elapsed, 3),
        throughput_mb_s=round(mb_s, 2),
        verified_head=True,
        deleted_local=deleted,
        dry_run=False,
    )


def upload_bytes(
    payload: bytes,
    r2_key: str,
    *,
    bucket: str = STAGING_BUCKET,
    content_type: str | None = None,
    dry_run: bool = False,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    max_retries: int = 4,
    if_match: str | None = None,
) -> UploadResult:
    """Safely upload an in-memory bytes payload to staging with SHA-256 + HEAD verify."""
    b, norm_key = validate_staging_target(bucket, r2_key, policy=policy, operation="write")
    size_bytes = len(payload)
    if size_bytes < 1:
        raise ValueError(f"Refusing to upload empty payload to {norm_key}")
    sha_hex = hashlib.sha256(payload).hexdigest()
    ct = content_type or _guess_content_type(norm_key)
    fname = norm_key.rsplit("/", 1)[-1]

    if dry_run:
        return UploadResult(
            bucket=b,
            r2_key=norm_key,
            filename=fname,
            size_bytes=size_bytes,
            sha256=sha_hex,
            elapsed_sec=0.0,
            throughput_mb_s=0.0,
            verified_head=False,
            deleted_local=False,
            dry_run=True,
        )

    s3 = client or create_r2_client()
    t0 = time.monotonic()
    clean_if_match = if_match.strip() if isinstance(if_match, str) and if_match.strip() else None

    def _do_put() -> None:
        put_kw: dict[str, Any] = {
            "Bucket": b,
            "Key": norm_key,
            "Body": payload,
            "ContentType": ct,
            "Metadata": {"sha256": sha_hex},
        }
        if clean_if_match:
            put_kw["IfMatch"] = clean_if_match
        s3.put_object(**put_kw)
        head = s3.head_object(Bucket=b, Key=norm_key)
        remote_len = int(head.get("ContentLength", -1))
        if remote_len != size_bytes:
            raise RuntimeError(
                f"Post-put ContentLength mismatch for r2://{b}/{norm_key}: "
                f"remote={remote_len} != local={size_bytes}"
            )
        remote_sha = _extract_sha256_meta(head)
        if remote_sha != sha_hex:
            raise RuntimeError(
                f"Post-put sha256 metadata verification failed for r2://{b}/{norm_key}: "
                f"remote={remote_sha!r} != local={sha_hex!r}"
            )

    _retry_call(_do_put, max_retries=max_retries)
    elapsed = max(1e-6, time.monotonic() - t0)
    mb_s = (size_bytes / (1024 * 1024)) / elapsed
    return UploadResult(
        bucket=b,
        r2_key=norm_key,
        filename=fname,
        size_bytes=size_bytes,
        sha256=sha_hex,
        elapsed_sec=round(elapsed, 3),
        throughput_mb_s=round(mb_s, 2),
        verified_head=True,
        deleted_local=False,
        dry_run=False,
    )


def upload_json(
    data: dict[str, Any],
    r2_key: str,
    *,
    bucket: str = STAGING_BUCKET,
    dry_run: bool = False,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    if_match: str | None = None,
) -> UploadResult:
    """Serialize a dict as pretty UTF-8 JSON and upload to staging."""
    raw = (json.dumps(data, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    return upload_bytes(
        raw,
        r2_key,
        bucket=bucket,
        content_type="application/json; charset=utf-8",
        dry_run=dry_run,
        client=client,
        policy=policy,
        if_match=if_match,
    )


def object_exists(
    r2_key: str,
    *,
    min_bytes: int = 1024,
    bucket: str = STAGING_BUCKET,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
) -> dict[str, Any] | None:
    """Idempotent resume check: return remote object metadata if present and >= min_bytes."""
    b, norm_key = validate_staging_target(bucket, r2_key, policy=policy, operation="read")
    s3 = client or create_r2_client()
    try:
        head = s3.head_object(Bucket=b, Key=norm_key)
    except Exception as exc:
        resp = getattr(exc, "response", None) or {}
        code = str((resp.get("Error") or {}).get("Code", ""))
        status = int((resp.get("ResponseMetadata") or {}).get("HTTPStatusCode", 0) or 0)
        if status == 404 or code in ("404", "NoSuchKey", "NotFound"):
            return None
        raise RuntimeError(redact_secrets(f"head_object failed for r2://{b}/{norm_key}: {exc}")) from exc

    size_bytes = int(head.get("ContentLength", 0))
    if size_bytes < min_bytes:
        return None
    lm = head.get("LastModified")
    return {
        "bucket": b,
        "r2_key": norm_key,
        "size_bytes": size_bytes,
        "sha256": _extract_sha256_meta(head),
        "etag": str(head.get("ETag", "")).strip('"'),
        "last_modified": lm.isoformat() if hasattr(lm, "isoformat") else (str(lm) if lm else None),
    }


def download_file(
    r2_key: str,
    local_path: str | Path,
    *,
    bucket: str = STAGING_BUCKET,
    required_free_floor_gib: float = MIN_FREE_DISK_GIB,
    verify_sha256: bool = True,
    cleanup_paths: Iterable[str | Path] = (),
    dry_run: bool = False,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    max_retries: int = 4,
) -> dict[str, Any]:
    """Download a staging object after hard-enforcing the local disk free-space floor."""
    b, norm_key = validate_staging_target(bucket, r2_key, policy=policy, operation="read")
    dest = Path(local_path)
    dest.parent.mkdir(parents=True, exist_ok=True)
    min_free_bytes = int(float(required_free_floor_gib) * (1024 ** 3))

    if dry_run:
        free_bytes = check_disk_space(dest.parent, required_extra_bytes=0, min_free_bytes=min_free_bytes)
        return {
            "bucket": b,
            "r2_key": norm_key,
            "local_path": str(dest),
            "dry_run": True,
            "free_disk_gib": round(free_bytes / (1024 ** 3), 2),
        }

    s3 = client or create_r2_client()
    head = _retry_call(lambda: s3.head_object(Bucket=b, Key=norm_key), max_retries=max_retries)
    remote_size = int(head.get("ContentLength", 0))
    remote_sha = _extract_sha256_meta(head)

    # Hard local disk guard BEFORE streaming any bytes!
    check_disk_space(
        dest.parent,
        required_extra_bytes=remote_size,
        min_free_bytes=min_free_bytes,
        cleanup_paths=cleanup_paths,
    )

    from boto3.s3.transfer import TransferConfig

    tcfg = TransferConfig(
        multipart_threshold=MULTIPART_THRESHOLD_BYTES,
        multipart_chunksize=MULTIPART_CHUNKSIZE_BYTES,
        max_concurrency=MULTIPART_MAX_CONCURRENCY,
    )

    fd, tmp_name = tempfile.mkstemp(dir=str(dest.parent), prefix=f".{dest.name}.", suffix=".part")
    os.close(fd)
    tmp_path = Path(tmp_name)

    t0 = time.monotonic()
    try:
        def _do_dl() -> None:
            s3.download_file(b, norm_key, str(tmp_path), Config=tcfg)
            if tmp_path.stat().st_size != remote_size:
                raise RuntimeError(
                    f"Download size mismatch for {norm_key}: {tmp_path.stat().st_size} != {remote_size}"
                )

        _retry_call(_do_dl, max_retries=max_retries)
        actual_sha = compute_sha256(tmp_path)
        if verify_sha256:
            if remote_sha is None:
                LOGGER.warning(
                    "Remote object r2://%s/%s lacks Metadata.sha256; skipping SHA-256 verification "
                    "for legacy object (local=%s)",
                    b,
                    norm_key,
                    actual_sha,
                )
            elif actual_sha != remote_sha:
                raise RuntimeError(
                    f"Download SHA-256 mismatch for {norm_key}: local={actual_sha} != remote={remote_sha}"
                )
        os.replace(tmp_path, dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise

    elapsed = max(1e-6, time.monotonic() - t0)
    mb_s = (remote_size / (1024 * 1024)) / elapsed
    return {
        "bucket": b,
        "r2_key": norm_key,
        "local_path": str(dest),
        "size_bytes": remote_size,
        "sha256": actual_sha,
        "sha256_verified": bool(verify_sha256 and remote_sha is not None),
        "elapsed_sec": round(elapsed, 3),
        "throughput_mb_s": round(mb_s, 2),
        "dry_run": False,
    }


def _validate_list_prefix(prefix: str, bucket: str, policy: StagingPolicy) -> tuple[str, str]:
    b = (bucket or "").strip()
    if not b:
        raise StagingIsolationError("BLOCKED: list bucket must be non-empty")
    if not policy.allow_shared_prod_bucket_with_prefix:
        b_low = b.lower()
        if b_low in FORBIDDEN_PROD_BUCKETS or FORBIDDEN_BUCKET_RE.match(b_low):
            raise StagingIsolationError(f"BLOCKED: list bucket {b!r} matches production bucket pattern")
    if b not in policy.allowed_buckets:
        raise StagingIsolationError(f"BLOCKED: list bucket {b!r} not in allowed_buckets")

    if not isinstance(prefix, str) or not prefix:
        raise StagingIsolationError("BLOCKED: list prefix must be non-empty (whole-bucket listing is disallowed)")
    if "\\" in prefix or "\n" in prefix or "\r" in prefix:
        raise StagingIsolationError(f"BLOCKED: illegal characters in list prefix {prefix!r}")
    if prefix.startswith("/") or "//" in prefix:
        raise StagingIsolationError(f"BLOCKED: non-canonical slashes in list prefix {prefix!r}")
    if not any(prefix.startswith(ap) for ap in policy.allowed_prefixes):
        raise StagingIsolationError(
            f"BLOCKED: list prefix {prefix!r} must start with an allowed prefix {policy.allowed_prefixes}"
        )

    parts = prefix.rstrip("/").split("/")
    for seg in parts:
        if seg in ("", ".", "..") or ".." in seg or not VALID_SEGMENT_RE.match(seg):
            raise StagingIsolationError(f"BLOCKED: illegal path segment in list prefix {prefix!r}")

    top = parts[0]
    if top == "states" and len(parts) >= 2:
        st = validate_state_code(parts[1], allow_national=False)
        if parts[1] != st:
            raise StagingIsolationError(
                f"BLOCKED: state list prefix segment {parts[1]!r} must be strictly lowercase {st!r}"
            )
    elif top == "checkpoints" and len(parts) >= 2:
        scope = validate_state_code(parts[1], allow_national=True)
        if parts[1] != scope:
            raise StagingIsolationError(
                f"BLOCKED: checkpoint list prefix segment {parts[1]!r} must be strictly lowercase {scope!r}"
            )
    return b, prefix


def list_objects(
    prefix: str = "",
    *,
    bucket: str = STAGING_BUCKET,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
) -> list[dict[str, Any]]:
    """List objects under an allowlisted staging prefix."""
    b, p = _validate_list_prefix(prefix, bucket, policy)
    s3 = client or create_r2_client()
    items: list[dict[str, Any]] = []
    token: str | None = None
    while True:
        kw: dict[str, Any] = {"Bucket": b}
        if p:
            kw["Prefix"] = p
        if token:
            kw["ContinuationToken"] = token
        resp = s3.list_objects_v2(**kw)
        for obj in resp.get("Contents") or []:
            key = str(obj["Key"])
            lm = obj.get("LastModified")
            items.append({
                "key": key,
                "name": key.rsplit("/", 1)[-1],
                "size_bytes": int(obj["Size"]),
                "etag": str(obj.get("ETag", "")).strip('"'),
                "last_modified": lm.isoformat() if hasattr(lm, "isoformat") else (str(lm) if lm else None),
            })
        if not resp.get("IsTruncated"):
            break
        token = resp.get("NextContinuationToken")
    return sorted(items, key=lambda x: x["key"])


def write_checkpoint(
    checkpoint_dict: dict[str, Any],
    *,
    bucket: str = STAGING_BUCKET,
    dry_run: bool = False,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
) -> UploadResult:
    """Validate and write a schema-compliant ShardCheckpoint to `checkpoints/{st}/{shardId}.json`."""
    st = validate_state_code(str(checkpoint_dict.get("stateCode", "")), allow_national=True)
    shard_id = str(checkpoint_dict.get("shardId", "")).strip()
    if not re.match(r"^[a-z0-9][a-z0-9._-]{1,127}$", shard_id):
        raise ValueError(f"Invalid shardId for checkpoint: {shard_id!r}")

    doc = dict(checkpoint_dict)
    doc["manifestKind"] = "shard_checkpoint"
    doc["schemaVersion"] = "1.0.0"
    doc["stateCode"] = st
    doc["shardId"] = shard_id
    doc["updatedAtUtc"] = doc.get("updatedAtUtc") or utc_now_iso()
    if not str(doc["updatedAtUtc"]).endswith("Z"):
        doc["updatedAtUtc"] = utc_now_iso()

    r2_key = f"checkpoints/{st}/{shard_id}.json"
    return upload_json(doc, r2_key, bucket=bucket, dry_run=dry_run, client=client, policy=policy)


def read_checkpoints(
    state_code: str,
    *,
    bucket: str = STAGING_BUCKET,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
) -> dict[str, dict[str, Any]]:
    """Load all ShardCheckpoint JSON objects under `checkpoints/{state_code}/`."""
    st = validate_state_code(state_code, allow_national=True)
    s3 = client or create_r2_client()
    objs = list_objects(f"checkpoints/{st}/", bucket=bucket, client=s3, policy=policy)
    json_keys = [o["key"] for o in objs if o["key"].endswith(".json")]
    if not json_keys:
        return {}

    def _fetch_one(key: str) -> tuple[str, dict[str, Any] | None]:
        try:
            resp = s3.get_object(Bucket=bucket, Key=key)
            body = resp["Body"].read().decode("utf-8")
            parsed = json.loads(body)
            sid = str(parsed.get("shardId") or Path(key).stem)
            return sid, parsed
        except Exception:
            return Path(key).stem, None

    out: dict[str, dict[str, Any]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        for sid, data in ex.map(_fetch_one, json_keys):
            if data is not None:
                out[sid] = data
    return out


# ---------------------------------------------------------------------------
# Drop-In & Staging Manifest Publishing (docs/manifest_schema.json compliant)
# ---------------------------------------------------------------------------

def _tile_bbox(z: int, x: int, y: int) -> list[float]:
    n = 2.0 ** z
    w = (x / n) * 360.0 - 180.0
    e = ((x + 1) / n) * 360.0 - 180.0
    no = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * y / n))))
    so = math.degrees(math.atan(math.sinh(math.pi * (1.0 - 2.0 * (y + 1) / n))))
    return [w, so, e, no]


def _bboxes_overlap(a: list[float], b: list[float], eps: float = 1e-6) -> bool:
    """Return True if two WGS84 [w, s, e, n] boxes have positive-area intersection."""
    return not (
        a[2] <= b[0] + eps
        or a[0] >= b[2] - eps
        or a[3] <= b[1] + eps
        or a[1] >= b[3] - eps
    )


def _sanitize_agency_code(raw: str | None, state_code: str) -> str:
    txt = (raw or "").strip()
    if re.match(r"^[A-Z0-9_]{2,16}$", txt):
        return txt
    cleaned = re.sub(r"[^A-Za-z0-9]+", "_", txt).strip("_").upper()
    if 2 <= len(cleaned) <= 16:
        return cleaned
    words = [w for w in re.split(r"[^A-Za-z0-9]+", txt) if w]
    if len(words) >= 2:
        acronym = "".join(w[0].upper() for w in words)[:16]
        if len(acronym) >= 2:
            return acronym
    return f"{state_code.upper()}_DNR"


def _infer_artifact_spec(state_code: str, r2_key: str, filename: str) -> dict[str, Any]:
    """Infer layerType, format, crs, regionId, blockKey, zoomRange for a staged ready/ file."""
    st = state_code
    if filename == f"{st}_basemap.pmtiles":
        return {"layerType": "basemap", "format": "pmtiles_mvt", "crs": "EPSG:3857", "zoomRange": {"minZoom": 0, "maxZoom": 14}}
    if filename == f"{st}_parcels.pmtiles":
        return {"layerType": "parcels", "format": "pmtiles_mvt", "crs": "EPSG:3857", "zoomRange": {"minZoom": 10, "maxZoom": 14}}
    if filename == f"{st}_public_hunt.pmtiles":
        return {"layerType": "public_hunt", "format": "pmtiles_mvt", "crs": "EPSG:3857", "zoomRange": {"minZoom": 5, "maxZoom": 13}}
    if filename == f"{st}_search.db":
        return {"layerType": "search_db", "format": "sqlite_fts5", "crs": "EPSG:4326", "zoomRange": None}
    if filename == f"{st}_sat_base_z0_13.pmtiles":
        return {"layerType": "sat_base", "format": "pmtiles_webp_lossy", "crs": "EPSG:3857", "zoomRange": {"minZoom": 0, "maxZoom": 13}}
    if filename == f"{st}_terrain_z0_12.pmtiles":
        return {
            "layerType": "terrain_base",
            "format": "pmtiles_webp_lossless_terrarium",
            "crs": "EPSG:3857",
            "verticalDatum": "EGM2008/NAVD88",
            "zoomRange": {"minZoom": 0, "maxZoom": 12},
        }

    m_lidar = re.match(rf"^{st}_terrain_hd_([678])-(\d+)-(\d+)\.pmtiles\Z", filename)
    if m_lidar:
        z, x, y = map(int, m_lidar.groups())
        return {
            "layerType": "terrain_hd",
            "format": "pmtiles_webp_lossless_terrarium",
            "crs": "EPSG:3857",
            "verticalDatum": "EGM2008/NAVD88",
            "blockKey": f"{z}-{x}-{y}",
            "bbox": _tile_bbox(z, x, y),
            "zoomRange": {"minZoom": 13, "maxZoom": 14},
        }

    m_hd = re.match(rf"^{st}_sat_(r\d+[a-z]?)_z14_1[56](?:-part\d+)?\.pmtiles\Z", filename)
    if m_hd:
        max_z = 15 if "_z14_15" in filename else 16
        return {
            "layerType": "sat_hd",
            "format": "pmtiles_webp_lossy",
            "crs": "EPSG:3857",
            "regionId": m_hd.group(1),
            "zoomRange": {"minZoom": 14, "maxZoom": max_z},
        }

    m_z17 = re.match(rf"^{st}_sat_(r\d+[a-z]?)_z17(?:-part\d+)?\.pmtiles\Z", filename)
    if m_z17:
        return {
            "layerType": "sat_z17",
            "format": "pmtiles_webp_lossy",
            "crs": "EPSG:3857",
            "regionId": m_z17.group(1),
            "zoomRange": {"minZoom": 17, "maxZoom": 17},
        }

    m_trails = re.match(rf"^{st}_trails_(gov|osm)(?:_search)?\.(pmtiles|db)\Z", filename)
    if m_trails:
        src_kind, ext = m_trails.groups()
        if ext == "pmtiles":
            return {
                "layerType": f"trails_{src_kind}",
                "format": "pmtiles_mvt",
                "crs": "EPSG:3857",
                "zoomRange": {"minZoom": 7, "maxZoom": 14},
            }
        return {
            "layerType": f"trails_{src_kind}",
            "format": "sqlite_fts5",
            "crs": "EPSG:4326",
            "zoomRange": None,
        }

    m_prospect = re.match(rf"^{st}_geology_mining(?:_search)?\.(pmtiles|db)\Z", filename)
    if m_prospect:
        ext = m_prospect.group(1)
        if ext == "pmtiles":
            return {
                "layerType": "geology_mining",
                "format": "pmtiles_mvt",
                "crs": "EPSG:3857",
                "zoomRange": {"minZoom": 6, "maxZoom": 14},
            }
        return {
            "layerType": "geology_mining",
            "format": "sqlite_fts5",
            "crs": "EPSG:4326",
            "zoomRange": None,
        }

    if r2_key.startswith(f"states/{st}/normalized/") and filename.endswith(".parquet"):
        return {"layerType": "normalized_vector", "format": "geoparquet", "crs": "EPSG:4326", "zoomRange": None}
    if r2_key.startswith(f"states/{st}/regions/") and filename.endswith(".geojson"):
        return {"layerType": "regions_geojson", "format": "geojson", "crs": "EPSG:4326", "zoomRange": None}

    return {"layerType": "normalized_vector", "format": "json", "crs": "EPSG:4326", "zoomRange": None}


def _geojson_geometry_bbox(geom: Any) -> list[float] | None:
    """Compute [minLon, minLat, maxLon, maxLat] from a GeoJSON geometry dict using pure stdlib."""
    if not isinstance(geom, dict):
        return None
    coords = geom.get("coordinates")
    geoms = geom.get("geometries")
    bounds = [float("inf"), float("inf"), float("-inf"), float("-inf")]

    def _walk(obj: Any) -> None:
        if isinstance(obj, (list, tuple)):
            if len(obj) >= 2 and isinstance(obj[0], (int, float)) and isinstance(obj[1], (int, float)):
                x, y = float(obj[0]), float(obj[1])
                if x < bounds[0]:
                    bounds[0] = x
                if y < bounds[1]:
                    bounds[1] = y
                if x > bounds[2]:
                    bounds[2] = x
                if y > bounds[3]:
                    bounds[3] = y
            else:
                for item in obj:
                    _walk(item)

    if coords is not None:
        _walk(coords)
    if isinstance(geoms, list):
        for sub in geoms:
            sub_bb = _geojson_geometry_bbox(sub)
            if sub_bb is not None:
                bounds[0] = min(bounds[0], sub_bb[0])
                bounds[1] = min(bounds[1], sub_bb[1])
                bounds[2] = max(bounds[2], sub_bb[2])
                bounds[3] = max(bounds[3], sub_bb[3])

    if bounds[0] == float("inf") or bounds[2] == float("-inf"):
        return None
    return [round(bounds[0], 6), round(bounds[1], 6), round(bounds[2], 6), round(bounds[3], 6)]


def _extract_geo_bboxes_from_fc(fc: Any) -> dict[str, list[float]]:
    """Extract per-region 6-decimal WGS84 bboxes from a GeoJSON FeatureCollection (preferring buffered features)."""
    if not isinstance(fc, dict):
        return {}
    by_id: dict[str, tuple[int, list[float]]] = {}
    for feat in fc.get("features") or []:
        if not isinstance(feat, dict):
            continue
        p = feat.get("properties") or {}
        rid = p.get("regionId") or p.get("id") or p.get("region_id")
        if not rid:
            num = p.get("regionNum") or p.get("region_num") or p.get("REGION")
            if num is not None:
                rid = f"r{num}"
        if not rid:
            continue
        rid_str = str(rid).strip().lower()
        raw_bb = p.get("bbox")
        if isinstance(raw_bb, (list, tuple)) and len(raw_bb) == 4:
            bb = [round(float(v), 6) for v in raw_bb]
        else:
            bb = _geojson_geometry_bbox(feat.get("geometry"))
            if bb is None:
                continue
        kind = str(p.get("kind") or "").strip().lower()
        priority = 2 if "buffered" in kind else (1 if kind == "" else 0)
        prev = by_id.get(rid_str)
        if prev is None or priority >= prev[0]:
            by_id[rid_str] = (priority, bb)
    return {rid: bb for rid, (_, bb) in by_id.items()}


def _resolve_tier_status(
    prior_status: Any,
    *,
    has_artifacts: bool,
    allow_skipped_policy: bool = False,
    force_skipped_policy: bool = False,
) -> str:
    """Recompute tier status from actual present artifacts without letting stale 'pending' stick."""
    prior_str = str(prior_status or "").strip().lower()
    if force_skipped_policy and not has_artifacts:
        return "skipped_policy"
    if has_artifacts:
        return "complete" if prior_str == "complete" else "in_progress"
    if allow_skipped_policy and prior_str == "skipped_policy":
        return "skipped_policy"
    if prior_str == "failed":
        return "failed"
    return "pending"


def build_dropin_manifest(
    state_code: str,
    registry_entry: dict[str, Any],
    ready_items: list[dict[str, Any]],
    *,
    geo_bboxes: dict[str, list[float]] | None = None,
    existing_dropin_manifest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a DropInProdManifest matching `deploy_r2.py` & `docs/manifest_schema.json`."""
    st = validate_state_code(state_code, allow_national=False)
    expected_core = [
        f"{st}_basemap.pmtiles",
        f"{st}_parcels.pmtiles",
        f"{st}_public_hunt.pmtiles",
        f"{st}_sat_base_z0_13.pmtiles",
        f"{st}_search.db",
        f"{st}_terrain_z0_12.pmtiles",
    ]

    # Strictly filter and validate all candidate ready/ items before inclusion in any manifest section.
    valid_ready: list[dict[str, Any]] = []
    for raw in ready_items:
        name = str(raw.get("name") or "")
        sha = str(raw.get("sha256") or "").strip().lower()
        size = int(raw.get("size_bytes") or 0)
        if (
            size > 0
            and SHA256_RE.match(sha)
            and SAFE_OBJECT_KEY_RE.match(name)
            and name.startswith(f"{st}_")
        ):
            valid_ready.append({"name": name, "size_bytes": size, "sha256": sha})
    valid_ready.sort(key=lambda item: item["name"])

    by_name = {x["name"]: x for x in valid_ready}

    def _entry(item: dict[str, Any]) -> dict[str, Any]:
        return {
            "name": item["name"],
            "sizeBytes": int(item["size_bytes"]),
            "sha256": item["sha256"],
        }

    core_files = [_entry(by_name[n]) for n in expected_core if n in by_name]

    # Index LiDAR tiles by zoom level so split z7 parents are suppressed whenever ANY z8 child exists in ready/.
    lidar_re = re.compile(rf"^{st}_terrain_hd_([678])-(\d+)-(\d+)\.pmtiles\Z")
    z8_lidar: dict[tuple[int, int], dict[str, Any]] = {}
    z7_lidar: dict[tuple[int, int], dict[str, Any]] = {}
    other_lidar: list[tuple[list[float], dict[str, Any]]] = []
    for item in valid_ready:
        m = lidar_re.match(item["name"])
        if not m:
            continue
        z, x, y = map(int, m.groups())
        entry = _entry(item)
        if z == 8:
            z8_lidar[(x, y)] = entry
        elif z == 7:
            z7_lidar[(x, y)] = entry
        else:
            other_lidar.append((_tile_bbox(z, x, y), entry))

    def _select_lidar(bbox: list[float], rid: str) -> list[dict[str, Any]]:
        chosen_by_name: dict[str, dict[str, Any]] = {}
        for (x8, y8), entry in sorted(z8_lidar.items()):
            if _bboxes_overlap(bbox, _tile_bbox(8, x8, y8)):
                chosen_by_name[entry["name"]] = entry
        for (x7, y7), entry in sorted(z7_lidar.items()):
            parent_was_split = any(
                (x7 * 2 + dx, y7 * 2 + dy) in z8_lidar
                for dx in (0, 1)
                for dy in (0, 1)
            )
            if parent_was_split:
                continue
            if _bboxes_overlap(bbox, _tile_bbox(7, x7, y7)):
                chosen_by_name[entry["name"]] = entry
        for tb, entry in other_lidar:
            if _bboxes_overlap(bbox, tb):
                chosen_by_name[entry["name"]] = entry
        # Legacy region-named LiDAR files require an explicit delimiter ('_' or '.') after rid (prevents r3 matching r3a).
        legacy_exact = f"{st}_lidar_{rid}.pmtiles"
        legacy_prefix = f"{st}_lidar_{rid}_"
        for item in valid_ready:
            fname = item["name"]
            if fname == legacy_exact or (fname.startswith(legacy_prefix) and fname.endswith(".pmtiles")):
                chosen_by_name[fname] = _entry(item)
        return sorted(chosen_by_name.values(), key=lambda e: e["name"])

    gb = geo_bboxes or {}
    existing_reg_bboxes: dict[str, list[float]] = {}
    if isinstance(existing_dropin_manifest, dict):
        for er in existing_dropin_manifest.get("regions") or []:
            if (
                isinstance(er, dict)
                and er.get("id")
                and isinstance(er.get("bbox"), (list, tuple))
                and len(er["bbox"]) == 4
            ):
                existing_reg_bboxes[str(er["id"])] = [round(float(v), 6) for v in er["bbox"]]

    regions_out: list[dict[str, Any]] = []
    seen_exclusive: dict[str, str] = {}
    for reg in registry_entry.get("regions") or []:
        rid = str(reg["id"])
        raw_bb = gb.get(rid) or existing_reg_bboxes.get(rid) or reg["bbox"]
        bb = [round(float(v), 6) for v in raw_bb]
        hd_pat = re.compile(rf"^{re.escape(st)}_sat_{re.escape(rid)}_z14_1[56](?:-part\d+)?\.pmtiles\Z")
        z17_pat = re.compile(rf"^{re.escape(st)}_sat_{re.escape(rid)}_z17(?:-part\d+)?\.pmtiles\Z")
        hd = sorted(
            (_entry(x) for x in valid_ready if hd_pat.match(x["name"])),
            key=lambda e: e["name"],
        )
        z17 = sorted(
            (_entry(x) for x in valid_ready if z17_pat.match(x["name"])),
            key=lambda e: e["name"],
        )
        for entry in hd + z17:
            fname = entry["name"]
            if fname in seen_exclusive:
                raise ValueError(
                    f"Non-disjoint regional satellite file {fname!r} shared by "
                    f"{seen_exclusive[fname]!r} and {rid!r}"
                )
            seen_exclusive[fname] = rid
        ld = _select_lidar(bb, rid)

        regions_out.append({
            "id": rid,
            "title": str(reg.get("title") or reg.get("regionName") or rid.upper()),
            "subtitle": str(reg.get("subtitle") or registry_entry.get("name") or rid.upper()),
            "bbox": bb,
            "hdFiles": hd,
            "lidarFiles": ld,
            "ultraZ17Files": z17,
        })

    manifest: dict[str, Any] = {
        "version": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%d-%H%M"),
        "core": {
            "id": "core",
            "title": f"{registry_entry.get('name', st.upper())} Core Pack",
            "subtitle": str(
                registry_entry.get("coreSubtitle")
                or f"Statewide {registry_entry.get('name', st.upper())} parcels, public lands, hunt units, trails & search"
            ),
            "files": core_files,
        },
        "regions": regions_out,
    }

    # Never wipe live optional sections (trailsRec, prospect, refreshOffer) on re-run!
    if isinstance(existing_dropin_manifest, dict):
        for section in ("refreshOffer", "trailsRec", "prospect"):
            val = existing_dropin_manifest.get(section)
            if val is not None:
                manifest[section] = copy.deepcopy(val)

    return manifest


def read_json_object_with_etag(
    r2_key: str,
    *,
    bucket: str = STAGING_BUCKET,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    max_retries: int = 4,
) -> tuple[dict[str, Any] | None, str | None]:
    """Read and parse a JSON object from staging along with its ETag (or (None, None) on 404)."""
    b, norm_key = validate_staging_target(bucket, r2_key, policy=policy, operation="read")
    s3 = client or create_r2_client()

    def _do_get() -> tuple[dict[str, Any] | None, str | None]:
        try:
            resp = s3.get_object(Bucket=b, Key=norm_key)
            raw = resp["Body"].read().decode("utf-8")
            raw_etag = resp.get("ETag") if isinstance(resp, dict) else None
            etag = raw_etag.strip() if isinstance(raw_etag, str) and raw_etag.strip() else None
            return json.loads(raw), etag
        except Exception as exc:
            if _is_not_found_exc(exc):
                return None, None
            raise

    try:
        return _retry_call(_do_get, max_retries=max_retries)
    except Exception as exc:
        if isinstance(exc, _NON_RETRYABLE_EXC):
            raise
        raise RuntimeError(redact_secrets(f"get_object failed for r2://{b}/{norm_key}: {exc}")) from exc


def read_json_object(
    r2_key: str,
    *,
    bucket: str = STAGING_BUCKET,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    max_retries: int = 4,
) -> dict[str, Any] | None:
    """Read and parse a JSON object from staging, returning None if absent (404)."""
    data, _ = read_json_object_with_etag(
        r2_key,
        bucket=bucket,
        client=client,
        policy=policy,
        max_retries=max_retries,
    )
    return data


def _merge_staging_metadata(
    live_prior: dict[str, Any] | None,
    core_override: dict[str, Any] | None,
) -> dict[str, Any]:
    """Merge freshly built Core QA/artifact metadata into an existing R2 staging manifest
    without clobbering existing LiDAR/Sat tiersStatus, non-core artifacts, or other QA gates."""
    if not isinstance(core_override, dict):
        return copy.deepcopy(live_prior) if isinstance(live_prior, dict) else {}
    if not isinstance(live_prior, dict):
        return copy.deepcopy(core_override)

    merged = copy.deepcopy(live_prior)
    live_tiers = dict(merged.get("tiersStatus") or {})
    core_tiers = core_override.get("tiersStatus") or {}
    if core_tiers.get("core"):
        live_tiers["core"] = core_tiers["core"]
    for tk in ("lidar", "sat_hd", "sat_z17"):
        if tk not in live_tiers and tk in core_tiers:
            live_tiers[tk] = core_tiers[tk]
    merged["tiersStatus"] = live_tiers

    for stat_key in ("parcelCoverage", "publicHuntLayerCounts", "searchDbStats"):
        if core_override.get(stat_key) is not None:
            merged[stat_key] = copy.deepcopy(core_override[stat_key])

    arts_by_key: dict[str, dict[str, Any]] = {}
    for a in (merged.get("artifacts") or []):
        if isinstance(a, dict) and a.get("r2Key"):
            arts_by_key[str(a["r2Key"])] = copy.deepcopy(a)
    for a in (core_override.get("artifacts") or []):
        if isinstance(a, dict) and a.get("r2Key"):
            arts_by_key[str(a["r2Key"])] = copy.deepcopy(a)
    merged["artifacts"] = list(arts_by_key.values())

    gates_by_id: dict[str, dict[str, Any]] = {}
    for g in (merged.get("qaGates") or []):
        if isinstance(g, dict) and g.get("gateId"):
            gates_by_id[str(g["gateId"])] = copy.deepcopy(g)
    for g in (core_override.get("qaGates") or []):
        if isinstance(g, dict) and g.get("gateId"):
            gates_by_id[str(g["gateId"])] = copy.deepcopy(g)
    merged["qaGates"] = list(gates_by_id.values())

    warns = [w for w in (merged.get("qaWarnings") or []) if isinstance(w, str)]
    for w in (core_override.get("qaWarnings") or []):
        if isinstance(w, str) and w not in warns:
            warns.append(w)
    merged["qaWarnings"] = warns
    return merged


def publish_state_manifests(
    state_code: str,
    registry_entry: dict[str, Any],
    *,
    bucket: str = STAGING_BUCKET,
    existing_staging_manifest: dict[str, Any] | None = None,
    existing_dropin_manifest: dict[str, Any] | None = None,
    core_staging_metadata: dict[str, Any] | None = None,
    regions_geojson_path: str | Path | None = None,
    dry_run: bool = False,
    client=None,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    max_retries: int = 4,
) -> dict[str, Any]:
    """Inspect R2 `states/{st}/ready/*`, build and upload dropin/staging manifests & checksums
    using conditional If-Match ETag writes with bounded CAS retry on concurrent modification."""
    st = validate_state_code(state_code, allow_national=False)
    s3 = client or create_r2_client()
    cas_max_attempts = max(1, max_retries + 1)

    for cas_attempt in range(cas_max_attempts):
        all_objs = list_objects(f"states/{st}/", bucket=bucket, client=s3, policy=policy)
        all_keys = {o["key"] for o in all_objs}
        ready_objs = [o for o in all_objs if o["key"].startswith(f"states/{st}/ready/")]
        norm_objs = [o for o in all_objs if o["key"].startswith(f"states/{st}/normalized/")]
        reg_objs = [o for o in all_objs if o["key"].startswith(f"states/{st}/regions/")]

        # Load live drop-in & staging manifests + ETags from R2 so trailsRec/prospect/refreshOffer & QA metadata are preserved.
        dropin_etag: str | None = None
        staging_etag: str | None = None
        cur_dropin = existing_dropin_manifest
        cur_staging = existing_staging_manifest

        if (cur_dropin is None or cas_attempt > 0) and f"states/{st}/manifest.dropin.json" in all_keys:
            cur_dropin, dropin_etag = read_json_object_with_etag(
                f"states/{st}/manifest.dropin.json",
                bucket=bucket,
                client=s3,
                policy=policy,
                max_retries=max_retries,
            )
        if (cur_staging is None or cas_attempt > 0) and f"states/{st}/staging_manifest.json" in all_keys:
            cur_staging, staging_etag = read_json_object_with_etag(
                f"states/{st}/staging_manifest.json",
                bucket=bucket,
                client=s3,
                policy=policy,
                max_retries=max_retries,
            )
        if core_staging_metadata is not None:
            cur_staging = _merge_staging_metadata(cur_staging, core_staging_metadata)

        inspect_objs = ready_objs + norm_objs + reg_objs

        def _head_sha(obj: dict[str, Any]) -> dict[str, Any]:
            enriched = dict(obj)
            head = _retry_call(
                lambda: s3.head_object(Bucket=bucket, Key=obj["key"]),
                max_retries=max_retries,
            )
            enriched["sha256"] = _extract_sha256_meta(head)
            enriched["size_bytes"] = int(head.get("ContentLength", obj["size_bytes"]))
            return enriched

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            enriched_all = list(ex.map(_head_sha, inspect_objs))

        enriched_ready = [x for x in enriched_all if x["key"].startswith(f"states/{st}/ready/")]
        enriched_norm = [x for x in enriched_all if x["key"].startswith(f"states/{st}/normalized/")]

        geo_bboxes: dict[str, list[float]] = {}
        auto_regions_key = f"states/{st}/regions/{st}_regions_buffered.geojson"
        if regions_geojson_path and Path(regions_geojson_path).exists():
            fc = json.loads(Path(regions_geojson_path).read_text(encoding="utf-8"))
            geo_bboxes = _extract_geo_bboxes_from_fc(fc)
        elif regions_geojson_path is None and auto_regions_key in all_keys:
            try:
                fc = read_json_object(
                    auto_regions_key,
                    bucket=bucket,
                    client=s3,
                    policy=policy,
                    max_retries=max_retries,
                )
                if isinstance(fc, dict):
                    geo_bboxes = _extract_geo_bboxes_from_fc(fc)
            except Exception as exc:
                LOGGER.warning(
                    "Auto-load of %s failed (falling back to live/registry bboxes): %s",
                    auto_regions_key,
                    redact_secrets(str(exc)),
                )

        dropin_manifest = build_dropin_manifest(
            st,
            registry_entry,
            enriched_ready,
            geo_bboxes=geo_bboxes,
            existing_dropin_manifest=cur_dropin,
        )

        # Merge any existing staging manifest metadata (QA gates, provenance, parcel/search stats)
        prior = cur_staging or {}
        prior_by_key = {a.get("r2Key"): a for a in (prior.get("artifacts") or []) if isinstance(a, dict)}
        prior_reg_by_id = {
            str(r["id"]): r
            for r in (prior.get("regions") or [])
            if isinstance(r, dict) and r.get("id")
        }
        existing_dropin_reg_bboxes = {
            str(r["id"]): [round(float(v), 6) for v in r["bbox"]]
            for r in ((cur_dropin or {}).get("regions") or [])
            if isinstance(r, dict)
            and r.get("id")
            and isinstance(r.get("bbox"), (list, tuple))
            and len(r["bbox"]) == 4
        }
        now_iso = utc_now_iso()
        state_bbox = [float(v) for v in registry_entry["bbox"]]

        staging_regions: list[dict[str, Any]] = []
        region_bbox_map: dict[str, list[float]] = {}
        for r in (registry_entry.get("regions") or []):
            rid_str = str(r["id"])
            prior_reg = prior_reg_by_id.get(rid_str) or {}
            if rid_str in geo_bboxes:
                reg_bb = geo_bboxes[rid_str]
                poly_clipped = True
            elif rid_str in existing_dropin_reg_bboxes:
                reg_bb = existing_dropin_reg_bboxes[rid_str]
                poly_clipped = bool(prior_reg.get("polygonClipped", False))
            elif isinstance(prior_reg.get("bbox"), (list, tuple)) and len(prior_reg["bbox"]) == 4:
                reg_bb = [round(float(v), 6) for v in prior_reg["bbox"]]
                poly_clipped = bool(prior_reg.get("polygonClipped", False))
            else:
                reg_bb = [round(float(v), 6) for v in r["bbox"]]
                poly_clipped = False
            region_bbox_map[rid_str] = reg_bb
            staging_regions.append({
                "id": rid_str,
                "title": str(r.get("title") or rid_str.upper()),
                "subtitle": str(r.get("subtitle") or registry_entry.get("name") or rid_str.upper()),
                "bbox": reg_bb,
                "polygonClipped": poly_clipped,
                "bufferMiles": 2.0,
            })

        artifacts: list[dict[str, Any]] = []
        seen_artifact_ids: set[str] = set()
        missing_sha_keys: list[str] = []
        for item in enriched_all:
            sha = item.get("sha256")
            if not sha:
                missing_sha_keys.append(item["key"])
                continue
            key = item["key"]
            fname = item["name"]
            prev = prior_by_key.get(key) or {}
            inferred = _infer_artifact_spec(st, key, fname)
            inferred_is_fallback = (
                inferred.get("layerType") == "normalized_vector"
                and inferred.get("format") == "json"
            )
            prev_is_stale_fallback = (
                prev.get("layerType") in (None, "normalized_vector")
                and prev.get("format") in (None, "json")
            )
            if not inferred_is_fallback:
                layer_type = inferred["layerType"]
                art_format = inferred["format"]
                art_crs = inferred["crs"]
            else:
                layer_type = prev.get("layerType") or inferred["layerType"]
                art_format = prev.get("format") or inferred["format"]
                art_crs = prev.get("crs") or inferred["crs"]

            rid = inferred.get("regionId") if inferred.get("regionId") is not None else prev.get("regionId")
            block_key = inferred.get("blockKey") if inferred.get("blockKey") is not None else prev.get("blockKey")
            vert_datum = prev.get("verticalDatum") or inferred.get("verticalDatum")
            if not inferred_is_fallback and prev_is_stale_fallback:
                zoom_range = inferred.get("zoomRange")
            elif inferred.get("zoomRange") is not None:
                zoom_range = prev.get("zoomRange") or inferred.get("zoomRange")
            else:
                zoom_range = None if not inferred_is_fallback else prev.get("zoomRange")

            use_fresh_bbox = prev_is_stale_fallback or (rid is not None and prev.get("regionId") != rid)
            if use_fresh_bbox:
                bb = inferred.get("bbox") or (region_bbox_map.get(rid) if rid else None) or prev.get("bbox") or state_bbox
            else:
                bb = prev.get("bbox") or inferred.get("bbox") or (region_bbox_map.get(rid) if rid else None) or state_bbox
            stem = re.sub(r"[^a-z0-9._-]+", "_", Path(fname).stem.lower()).strip("._-") or "artifact"
            if key.startswith(f"states/{st}/normalized/"):
                default_art_id = f"norm_{stem}"
            elif key.startswith(f"states/{st}/regions/"):
                default_art_id = f"region_{stem}"
            else:
                default_art_id = stem
            art_id = str(prev.get("artifactId") or default_art_id)[:128]
            if art_id in seen_artifact_ids:
                suffix = re.sub(r"[^a-z0-9]+", "", Path(fname).suffix.lower()) or "dup"
                base_id = f"{art_id}_{suffix}"[:124]
                cand = base_id
                idx = 2
                while cand in seen_artifact_ids:
                    cand = f"{base_id}_{idx}"[:128]
                    idx += 1
                art_id = cand
            seen_artifact_ids.add(art_id)
            prov = prev.get("provenance") or {
                "provider": "outland_35state_pipeline",
                "sourceType": "national_clip" if key.startswith(f"states/{st}/normalized/") else "pmtiles_range_extract",
                "urls": [f"https://outlandmaps.com/staging/{st}/{fname}"],
                "license": "US Federal / State Open Data",
                "fetchedAtUtc": now_iso,
            }
            pmtiles_verified = (
                fname.endswith(".pmtiles")
                if prev_is_stale_fallback
                else prev.get("pmtilesVerified", fname.endswith(".pmtiles"))
            )
            artifacts.append({
                "artifactId": art_id,
                "stateCode": st,
                "regionId": rid,
                "blockKey": block_key,
                "layerType": layer_type,
                "format": art_format,
                "dropInReady": key.startswith(f"states/{st}/ready/"),
                "r2Bucket": bucket,
                "r2Key": key,
                "filename": fname,
                "sizeBytes": int(item["size_bytes"]),
                "sha256": sha,
                "bbox": bb,
                "crs": art_crs,
                "verticalDatum": vert_datum,
                "zoomRange": zoom_range,
                "tileCount": prev.get("tileCount"),
                "featureCount": prev.get("featureCount"),
                "vectorLayers": prev.get("vectorLayers"),
                "rasterStats": prev.get("rasterStats"),
                "elevationStats": prev.get("elevationStats"),
                "pmtilesVerified": pmtiles_verified,
                "provenance": prov,
                "verificationStatus": "verified_r2",
                "verifiedAtUtc": now_iso,
                "createdAtUtc": prev.get("createdAtUtc") or now_iso,
            })

        ready_names = {x["name"] for x in enriched_ready if x.get("sha256") and int(x.get("size_bytes", 0)) > 0}
        core_required = {
            f"{st}_basemap.pmtiles",
            f"{st}_parcels.pmtiles",
            f"{st}_public_hunt.pmtiles",
            f"{st}_search.db",
            f"{st}_terrain_z0_12.pmtiles",
            f"{st}_sat_base_z0_13.pmtiles",
        }
        has_core_any = any(n in ready_names for n in core_required)
        core_status = "complete" if core_required.issubset(ready_names) else ("in_progress" if has_core_any else "pending")
        missing_core_base = sorted({f"{st}_terrain_z0_12.pmtiles", f"{st}_sat_base_z0_13.pmtiles"} - ready_names)
        has_lidar = any(n.startswith(f"{st}_terrain_hd_") or n.startswith(f"{st}_lidar_") for n in ready_names)
        has_hd = any("_z14_16" in n or "_z14_15" in n for n in ready_names)
        has_z17 = any("_z17" in n for n in ready_names)
        prior_tiers = prior.get("tiersStatus") or {}
        tiers_status = {
            "core": core_status,
            "lidar": _resolve_tier_status(prior_tiers.get("lidar"), has_artifacts=has_lidar),
            "sat_hd": _resolve_tier_status(prior_tiers.get("sat_hd"), has_artifacts=has_hd),
            "sat_z17": _resolve_tier_status(
                prior_tiers.get("sat_z17"),
                has_artifacts=has_z17,
                allow_skipped_policy=True,
                force_skipped_policy=(st == "ak"),
            ),
        }

        # Deduplicate qaGates by gateId so re-runs replace stale gate results instead of appending duplicates.
        gates_by_id: dict[str, dict[str, Any]] = {}
        for g in (prior.get("qaGates") or []):
            if isinstance(g, dict) and g.get("gateId"):
                gates_by_id[str(g["gateId"])] = dict(g)
        gates_by_id["r2_sha256_metadata"] = {
            "gateId": "r2_sha256_metadata",
            "passed": len(missing_sha_keys) == 0,
            "detail": (
                f"All {len(artifacts)} objects have verified Metadata.sha256"
                if not missing_sha_keys
                else f"{len(missing_sha_keys)} object(s) missing Metadata.sha256"
            ),
        }
        qa_gates = list(gates_by_id.values())

        qa_warnings = [
            w for w in (prior.get("qaWarnings") or [])
            if isinstance(w, str)
            and not w.startswith("Missing sha256 metadata on:")
            and not w.startswith("Missing core base raster(s):")
        ]
        if missing_sha_keys:
            qa_warnings.append(f"Missing sha256 metadata on: {', '.join(missing_sha_keys[:5])}")
        if has_core_any and missing_core_base:
            qa_warnings.append(f"Missing core base raster(s): {', '.join(missing_core_base)}")

        staging_manifest: dict[str, Any] = {
            "manifestKind": "state_staging_manifest",
            "schemaVersion": "1.0.0",
            "stateCode": st,
            "stateName": str(registry_entry.get("name") or st.upper()),
            "wildlifeAgencyCode": _sanitize_agency_code(
                registry_entry.get("wildlifeAgencyCode") or registry_entry.get("agency"),
                st,
            ),
            "unitLabel": str(registry_entry.get("unitLabel") or "GMU"),
            "r2Bucket": bucket,
            "r2StatePrefix": f"states/{st}/",
            "builtAtUtc": now_iso,
            "bbox": state_bbox,
            "regions": staging_regions,
            "tiersStatus": tiers_status,
            "parcelCoverage": prior.get("parcelCoverage"),
            "publicHuntLayerCounts": prior.get("publicHuntLayerCounts"),
            "searchDbStats": prior.get("searchDbStats"),
            "artifacts": artifacts,
            "totalReadyBytes": sum(int(x["size_bytes"]) for x in enriched_ready),
            "totalNormalizedBytes": sum(int(x["size_bytes"]) for x in enriched_norm),
            "qaPassed": all(bool(g.get("passed")) for g in qa_gates) and len(enriched_ready) > 0,
            "qaGates": qa_gates,
            "qaWarnings": qa_warnings,
        }

        # Fail-closed: NEVER upload manifest.dropin.json when qaPassed is False!
        if not staging_manifest["qaPassed"] and not dry_run:
            failed_gates = [g["gateId"] for g in qa_gates if not g.get("passed")]
            raise RuntimeError(
                f"Refusing to publish states/{st}/manifest.dropin.json with qaPassed=False "
                f"(failed_gates={failed_gates}, ready_count={len(enriched_ready)}, missing_sha256={len(missing_sha_keys)})"
            )

        checksum_lines = [
            f"{x['sha256']}  {x['name']}"
            for x in sorted(enriched_ready, key=lambda item: item["name"])
            if x.get("sha256")
        ]
        checksums_text = ("\n".join(checksum_lines) + "\n") if checksum_lines else "# no verified ready artifacts yet\n"

        try:
            res_dropin = upload_json(
                dropin_manifest,
                f"states/{st}/manifest.dropin.json",
                bucket=bucket,
                dry_run=dry_run,
                client=s3,
                policy=policy,
                if_match=dropin_etag,
            )
            res_staging = upload_json(
                staging_manifest,
                f"states/{st}/staging_manifest.json",
                bucket=bucket,
                dry_run=dry_run,
                client=s3,
                policy=policy,
                if_match=staging_etag,
            )
            res_sums = upload_bytes(
                checksums_text.encode("utf-8"),
                f"states/{st}/checksums.sha256",
                bucket=bucket,
                content_type="text/plain; charset=utf-8",
                dry_run=dry_run,
                client=s3,
                policy=policy,
            )
        except Exception as exc:
            if _is_precondition_failed_exc(exc) and cas_attempt + 1 < cas_max_attempts:
                LOGGER.warning(
                    "Concurrent R2 manifest write detected for %s (attempt %d/%d); re-reading and retrying.",
                    st,
                    cas_attempt + 1,
                    cas_max_attempts,
                )
                time.sleep(0.25 * (cas_attempt + 1))
                continue
            raise

        return {
            "state": st,
            "bucket": bucket,
            "ready_count": len(enriched_ready),
            "normalized_count": len(enriched_norm),
            "missing_sha256_count": len(missing_sha_keys),
            "total_ready_bytes": staging_manifest["totalReadyBytes"],
            "checksums_text": checksums_text,
            "uploads": {
                "dropin": res_dropin.to_dict(),
                "staging": res_staging.to_dict(),
                "checksums": res_sums.to_dict(),
            },
            "dropin_manifest": dropin_manifest,
            "staging_manifest": staging_manifest,
        }
    raise RuntimeError(f"Exhausted CAS retries publishing R2 manifests for {st}")


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------

def _build_arg_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(
        prog="python -m pipeline.orchestrator.r2_sync",
        description="Zero-disk-overflow Cloudflare R2 staging uploader & verifier (outland-35state-staging ONLY).",
    )
    sub = ap.add_subparsers(dest="command", required=True)

    p_up = sub.add_parser("upload", help="Verify, upload, HEAD-verify, and clean up a local file.")
    p_up.add_argument("--file", required=True, help="Local artifact path")
    p_up.add_argument("--key", required=True, help="Target R2 key inside outland-35state-staging")
    p_up.add_argument("--bucket", default=STAGING_BUCKET, help=f"Bucket (locked to {STAGING_BUCKET})")
    p_up.add_argument("--no-verify-pmtiles", action="store_true", help="Skip PMTiles v3 header check")
    p_up.add_argument("--keep-local", action="store_true", help="Do not delete local file after verified upload")
    p_up.add_argument("--content-type", default=None, help="Explicit Content-Type header")
    p_up.add_argument("--dry-run", action="store_true", help="Validate & hash without uploading or deleting")

    p_dl = sub.add_parser("download", help="Download a staging object with >=15 GiB disk floor enforcement.")
    p_dl.add_argument("--key", required=True, help="Source R2 key inside outland-35state-staging")
    p_dl.add_argument("--out", required=True, help="Destination local path")
    p_dl.add_argument("--bucket", default=STAGING_BUCKET)
    p_dl.add_argument("--min-free-gb", type=float, default=MIN_FREE_DISK_GIB)
    p_dl.add_argument("--dry-run", action="store_true")

    p_ex = sub.add_parser("exists", help="Check whether an object exists in staging.")
    p_ex.add_argument("--key", required=True)
    p_ex.add_argument("--bucket", default=STAGING_BUCKET)
    p_ex.add_argument("--min-bytes", type=int, default=1024)

    p_ls = sub.add_parser("list", help="List objects under a staging prefix.")
    p_ls.add_argument("--prefix", default="states/")
    p_ls.add_argument("--bucket", default=STAGING_BUCKET)

    p_pub = sub.add_parser("publish-manifests", help="Generate & upload staging/drop-in manifests for a state.")
    p_pub.add_argument("--state", required=True, help="2-letter state code (35 expansion states ONLY)")
    p_pub.add_argument("--registry", required=True, help="Path to catalog/registry_35states.json")
    p_pub.add_argument("--regions-geojson", default=None)
    p_pub.add_argument("--bucket", default=STAGING_BUCKET)
    p_pub.add_argument("--dry-run", action="store_true")

    p_chk = sub.add_parser("check-bucket", help="Verify R2 credentials and staging bucket reachability.")
    p_chk.add_argument("--bucket", default=STAGING_BUCKET)

    return ap


def main(argv: list[str] | None = None) -> int:
    args = _build_arg_parser().parse_args(argv)
    try:
        if args.command == "upload":
            res = upload_file(
                args.file,
                args.key,
                bucket=args.bucket,
                verify_pmtiles=not args.no_verify_pmtiles,
                delete_local=not args.keep_local,
                content_type=args.content_type,
                dry_run=args.dry_run,
            )
            print(json.dumps(res.to_dict(), indent=2))
            return 0

        if args.command == "download":
            res = download_file(
                args.key,
                args.out,
                bucket=args.bucket,
                required_free_floor_gib=args.min_free_gb,
                dry_run=args.dry_run,
            )
            print(json.dumps(res, indent=2))
            return 0

        if args.command == "exists":
            info = object_exists(args.key, min_bytes=args.min_bytes, bucket=args.bucket)
            print(json.dumps({"exists": info is not None, "object": info}, indent=2))
            return 0 if info is not None else 2

        if args.command == "list":
            items = list_objects(args.prefix, bucket=args.bucket)
            print(json.dumps({"bucket": args.bucket, "prefix": args.prefix, "count": len(items), "objects": items}, indent=2))
            return 0

        if args.command == "publish-manifests":
            st = validate_state_code(args.state, allow_national=False)
            reg_raw = json.loads(Path(args.registry).read_text(encoding="utf-8"))
            states_map = reg_raw.get("states") if isinstance(reg_raw, dict) and "states" in reg_raw else reg_raw
            if st not in states_map:
                raise KeyError(f"State {st!r} not found in registry {args.registry}")
            summary = publish_state_manifests(
                st,
                states_map[st],
                bucket=args.bucket,
                regions_geojson_path=args.regions_geojson,
                dry_run=args.dry_run,
            )
            slim = {k: v for k, v in summary.items() if k not in ("dropin_manifest", "staging_manifest")}
            print(json.dumps(slim, indent=2))
            return 0

        if args.command == "check-bucket":
            if args.bucket not in ALLOWED_BUCKETS:
                raise StagingIsolationError(f"Bucket {args.bucket!r} is not in ALLOWED_BUCKETS")
            s3 = create_r2_client()
            s3.head_bucket(Bucket=args.bucket)
            print(json.dumps({"bucket": args.bucket, "reachable": True}, indent=2))
            return 0

    except Exception as exc:
        print(f"ERROR: {redact_secrets(str(exc))}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
