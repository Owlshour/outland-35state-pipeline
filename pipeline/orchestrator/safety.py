"""Hard-enforced safety guardrails for the Outland Maps 35-state staging pipeline.

Authoritative isolation & disk safety module (`ARCHITECTURE.md` §2.2 & §5.4):
1. Production isolation: Hard-locks writes exclusively to `outland-35state-staging`
   under allowlisted prefixes (`national/`, `states/`, `checkpoints/`,
   `benchmarks/`, `tmp/`). Structurally blocks all 15 existing production states
   and all `outland-*-packs` buckets.
2. Path-aware key validation: Blocks traversal (`..`, `.`), backslashes, leading/
   trailing/double slashes, root `manifest.json`, and any 15-state codes under
   `states/` or `checkpoints/`, while avoiding false positives on `national/`
   filenames. Enforces `SAFE_OBJECT_KEY_RE` and `{st}_` prefix inside
   `states/{st}/ready/`.
3. Local disk free-space floor: Hard-enforces >= 15.0 GiB free on the local
   scratch drive (`C:` on Windows) before downloads/builds, cleaning up
   registered temp scratch and raising `DiskSpaceGuardError` if violated.
4. Zero secret leakage: Redacts credential, token, and Planetary Computer SAS
   query parameters from log/error outputs.
"""

from __future__ import annotations

import os
import posixpath
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable

# Existing 15 production states — MUST NEVER be modified by the 35-state pipeline.
EXISTING_15_STATES: frozenset[str] = frozenset({
    "mt", "id", "wy", "co", "nm", "ut",
    "wi", "az", "nv", "sd", "ia", "in", "oh", "fl", "va",
})

# Target 35 expansion states.
TARGET_35_STATES: frozenset[str] = frozenset({
    # West / Pacific / Plains-West (7)
    "ak", "ca", "hi", "nd", "ne", "or", "wa",
    # South-Central / Plains (7)
    "ar", "ks", "la", "mo", "ms", "ok", "tx",
    # Midwest / Appalachia (7)
    "il", "ky", "mi", "mn", "pa", "tn", "wv",
    # Southeast / Mid-Atlantic (7)
    "al", "de", "ga", "md", "nc", "nj", "sc",
    # Northeast / New England (7)
    "ct", "ma", "me", "nh", "ny", "ri", "vt",
})

assert len(EXISTING_15_STATES) == 15
assert len(TARGET_35_STATES) == 35
assert EXISTING_15_STATES.isdisjoint(TARGET_35_STATES)

# Hard-locked isolated staging bucket & prefixes (docs/ARCHITECTURE.md §2.1-2.2).
STAGING_BUCKET: str = "outland-35state-staging"
ALLOWED_BUCKETS: frozenset[str] = frozenset({STAGING_BUCKET})
ALLOWED_PREFIXES: tuple[str, ...] = (
    "national/",
    "states/",
    "checkpoints/",
    "benchmarks/",
    "tmp/",
)

# Existing production buckets that MUST NEVER receive writes, copies, or deletes.
FORBIDDEN_PROD_BUCKETS: frozenset[str] = frozenset(
    f"outland-{st}-packs" for st in EXISTING_15_STATES
) | frozenset({
    "outland-packs",
    "outland-prod",
    "outland-production",
})
FORBIDDEN_BUCKET_RE: re.Pattern[str] = re.compile(r"^outland-.*-packs\Z", re.IGNORECASE)

# Exact production Cloudflare Worker SAFE_OBJECT_KEY_RE flat basename (no slashes, no '..', no trailing newline).
SAFE_OBJECT_KEY_RE: re.Pattern[str] = re.compile(
    r"^(?!.*\.\.)[a-z0-9][a-z0-9._-]{0,127}\.(pmtiles|db|json)\Z"
)
VALID_SEGMENT_RE: re.Pattern[str] = re.compile(r"^[A-Za-z0-9._-]+\Z")

# Hard local disk floor: 15.0 GiB (strictly >= 15 GB decimal AND 15 GiB binary).
MIN_FREE_DISK_GIB: float = 15.0
MIN_FREE_DISK_BYTES: int = int(MIN_FREE_DISK_GIB * (1024 ** 3))

# Allowed top-level files directly inside states/{st}/
_ALLOWED_STATE_ROOT_FILES: frozenset[str] = frozenset({
    "staging_manifest.json",
    "manifest.dropin.json",
    "checksums.sha256",
})

_SECRET_PATTERNS: tuple[re.Pattern[str], ...] = (
    # Authorization headers (e.g. "Authorization: Bearer <TOKEN>" redacts <TOKEN>, NOT "Bearer")
    re.compile(
        r"(?i)(authorization\s*[:=]\s*['\"]?(?:(?:bearer|basic|token|digest)\s+)?['\"]?)([^\s'\",;&]+)"
    ),
    # Standalone space-separated "Bearer <TOKEN>"
    re.compile(r"(?i)(\bbearer\s+['\"]?)([^\s'\",;&]+)"),
    # AWS/R2 SigV4 headers & presigned query parameters
    re.compile(
        r"(?i)([?&]?(?:x-amz-signature|x-amz-credential|x-amz-security-token)\s*[:=]\s*['\"]?)([^&\s'\",;]+)"
    ),
    re.compile(
        r"(?i)(aws_secret_access_key|r2_secret_access_key|secret_access_key|"
        r"cloudflare_api_token|api_token|auth_token|password|token)"
        r"\s*[:=]\s*['\"]?([^\s'\",;&]+)"
    ),
    re.compile(
        r"(?i)(r2_access_key_id|aws_access_key_id|access_key_id)\s*[:=]\s*['\"]?([^\s'\",;&]+)"
    ),
    # Planetary Computer / Azure Blob SAS query parameters (?st=...&se=...&sig=...)
    re.compile(r"([?&](?:sig|st|se|sp|sv|sr|skoid|sktid|skt|ske|sks|skv)=)([^&\s'\"]+)"),
    re.compile(r"\b(?:ghp|gho|ghu|ghs|ghr)_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"),
)


class StagingIsolationError(RuntimeError):
    """Raised when a target bucket, key, or state violates 15-state prod isolation."""


class DiskSpaceGuardError(RuntimeError):
    """Raised when local free disk space is below the required safety floor."""


@dataclass(frozen=True)
class StagingPolicy:
    """Immutable allowlist policy controlling where staging reads/writes/deletes may occur."""

    allowed_buckets: frozenset[str] = ALLOWED_BUCKETS
    allowed_prefixes: tuple[str, ...] = ALLOWED_PREFIXES
    allow_shared_prod_bucket_with_prefix: bool = False
    allow_remote_delete: bool = False
    delete_allowed_prefixes: tuple[str, ...] = ("tmp/",)

    def __post_init__(self) -> None:
        if not self.allowed_buckets:
            raise StagingIsolationError("allowed_buckets must be non-empty")
        if not self.allowed_prefixes:
            raise StagingIsolationError("allowed_prefixes must be non-empty")
        for prefix in self.allowed_prefixes:
            if (
                not prefix
                or not prefix.endswith("/")
                or prefix.startswith("/")
                or "\\" in prefix
                or ".." in prefix
            ):
                raise StagingIsolationError(f"Invalid staging prefix in policy: {prefix!r}")
        if not self.delete_allowed_prefixes:
            raise StagingIsolationError("delete_allowed_prefixes must be non-empty")
        for prefix in self.delete_allowed_prefixes:
            if (
                not prefix
                or not prefix.endswith("/")
                or prefix.startswith("/")
                or "\\" in prefix
                or ".." in prefix
                or not any(prefix.startswith(ap) for ap in self.allowed_prefixes)
            ):
                raise StagingIsolationError(
                    f"Invalid delete_allowed_prefix in policy (must end with '/' and lie within allowed_prefixes): {prefix!r}"
                )
        if not self.allow_shared_prod_bucket_with_prefix:
            for b in self.allowed_buckets:
                b_low = (b or "").strip().lower()
                if b_low in FORBIDDEN_PROD_BUCKETS or FORBIDDEN_BUCKET_RE.match(b_low):
                    raise StagingIsolationError(
                        f"Forbidden production bucket in allowed_buckets: {b!r}"
                    )


DEFAULT_STAGING_POLICY: StagingPolicy = StagingPolicy()


def normalize_s3_key(key: str) -> str:
    """Validate and canonicalize an S3/R2 object key, rejecting traversal and bad chars."""
    if not key or not isinstance(key, str):
        raise StagingIsolationError("Remote key must be a non-empty string")
    if "\\" in key:
        raise StagingIsolationError(f"Remote key must not contain backslashes: {key!r}")
    if key.startswith("/") or key.endswith("/"):
        raise StagingIsolationError(f"Remote key must not start or end with '/': {key!r}")
    parts = key.split("/")
    for seg in parts:
        if seg in ("", ".", "..") or ".." in seg:
            raise StagingIsolationError(f"Remote key contains illegal path segment: {key!r}")
        if not VALID_SEGMENT_RE.match(seg):
            raise StagingIsolationError(f"Remote key segment contains illegal characters: {seg!r}")
    norm = posixpath.normpath(key)
    if norm != key:
        raise StagingIsolationError(f"Remote key is not canonical: {key!r} -> {norm!r}")
    return norm


def validate_state_code(state_code: str, *, allow_national: bool = False) -> str:
    """Validate that a state code belongs strictly to the 35 expansion states (or 'national')."""
    st = (state_code or "").strip().lower()
    if allow_national and st == "national":
        return st
    if st in EXISTING_15_STATES:
        raise StagingIsolationError(
            f"BLOCKED: state {st!r} belongs to the existing 15 production states."
        )
    if st not in TARGET_35_STATES:
        raise StagingIsolationError(
            f"BLOCKED: state {st!r} is not a recognized target 35-state code."
        )
    return st


def validate_staging_target(
    bucket: str,
    key: str,
    policy: StagingPolicy = DEFAULT_STAGING_POLICY,
    operation: str = "write",
) -> tuple[str, str]:
    """Fail-closed validation of (bucket, key) against isolation & prefix allowlist rules.

    Safe to pass directly as a 2-arg guard callable: `validate_staging_target(bucket, key)`.
    """
    b = (bucket or "").strip()
    if not b:
        raise StagingIsolationError("Bucket name must be non-empty")

    if operation is not None and not isinstance(operation, str):
        raise StagingIsolationError(f"BLOCKED: invalid staging operation {operation!r}")
    op = (operation or "write").strip().lower()
    if op not in ("read", "write", "delete"):
        raise StagingIsolationError(
            f"BLOCKED: unknown staging operation {operation!r}; allowed: ('read', 'write', 'delete')."
        )

    if not policy.allow_shared_prod_bucket_with_prefix:
        b_low = b.lower()
        if b_low in FORBIDDEN_PROD_BUCKETS or FORBIDDEN_BUCKET_RE.match(b_low):
            raise StagingIsolationError(
                f"BLOCKED: bucket {b!r} matches an existing production bucket pattern."
            )
    if b not in policy.allowed_buckets:
        raise StagingIsolationError(
            f"BLOCKED: bucket {b!r} is not in StagingPolicy.allowed_buckets ({sorted(policy.allowed_buckets)})."
        )

    norm_key = normalize_s3_key(key)
    if not any(norm_key.startswith(pref) for pref in policy.allowed_prefixes):
        raise StagingIsolationError(
            f"BLOCKED: key {norm_key!r} does not start with an allowed staging prefix {policy.allowed_prefixes}."
        )

    if op == "delete":
        if not policy.allow_remote_delete:
            raise StagingIsolationError("BLOCKED: remote delete operations are disabled by StagingPolicy.")
        if not any(norm_key.startswith(pref) for pref in policy.delete_allowed_prefixes):
            raise StagingIsolationError(
                f"BLOCKED: remote delete only allowed under {policy.delete_allowed_prefixes}, got {norm_key!r}."
            )

    if norm_key == "manifest.json":
        raise StagingIsolationError("BLOCKED: root manifest.json is reserved for production.")

    parts = norm_key.split("/")
    if len(parts) < 2:
        raise StagingIsolationError(f"BLOCKED: staging key must include an object path under prefix: {norm_key!r}")

    top = parts[0]

    # Path-aware state isolation (docs/ARCHITECTURE.md §2.2 + verify-arch #36):
    # Strictly enforces 35-state membership under states/ and checkpoints/,
    # while permitting arbitrary safe filenames under national/, benchmarks/, tmp/.
    if top == "states":
        if len(parts) < 3:
            raise StagingIsolationError(
                f"BLOCKED: states/ key must be states/{{st}}/<subpath>, got {norm_key!r}"
            )
        st = validate_state_code(parts[1], allow_national=False)
        if parts[1] != st:
            raise StagingIsolationError(
                f"BLOCKED: state segment {parts[1]!r} must be strictly lowercase {st!r} (case-sensitive R2 key)."
            )
        sub = parts[2]
        if sub == "ready":
            if len(parts) != 4:
                raise StagingIsolationError(
                    f"BLOCKED: states/{st}/ready/ must hold flat drop-in files only (no nesting): {norm_key!r}"
                )
            basename = parts[3]
            if not SAFE_OBJECT_KEY_RE.match(basename):
                raise StagingIsolationError(
                    f"BLOCKED: ready/ basename {basename!r} fails SAFE_OBJECT_KEY_RE."
                )
            if not basename.startswith(f"{st}_"):
                raise StagingIsolationError(
                    f"BLOCKED: ready/ basename {basename!r} must start with '{st}_' (prevents cross-state/root manifest writes)."
                )
        elif sub in ("normalized", "regions"):
            if len(parts) != 4:
                raise StagingIsolationError(
                    f"BLOCKED: states/{st}/{sub}/ must hold flat files only: {norm_key!r}"
                )
            if not parts[3].startswith(f"{st}_"):
                raise StagingIsolationError(
                    f"BLOCKED: states/{st}/{sub}/ filename {parts[3]!r} must start with '{st}_'."
                )
        elif len(parts) == 3:
            if sub not in _ALLOWED_STATE_ROOT_FILES:
                raise StagingIsolationError(
                    f"BLOCKED: unexpected file at states/{st}/{sub}; allowed root files: {sorted(_ALLOWED_STATE_ROOT_FILES)}"
                )
        else:
            raise StagingIsolationError(
                f"BLOCKED: unknown subdirectory 'states/{st}/{sub}/' in {norm_key!r}."
            )

    elif top == "checkpoints":
        if len(parts) < 3:
            raise StagingIsolationError(
                f"BLOCKED: checkpoints/ key must be checkpoints/{{st|national}}/<file>, got {norm_key!r}"
            )
        scope = validate_state_code(parts[1], allow_national=True)
        if parts[1] != scope:
            raise StagingIsolationError(
                f"BLOCKED: checkpoint scope segment {parts[1]!r} must be strictly lowercase {scope!r} (case-sensitive R2 key)."
            )

    return b, norm_key


def get_free_disk_bytes(path: str | Path) -> int:
    """Return free bytes on the filesystem containing `path`."""
    p = Path(path).resolve()
    while not p.exists() and p != p.parent:
        p = p.parent
    usage = shutil.disk_usage(p)
    return int(usage.free)


def check_disk_space(
    path: str | Path,
    required_extra_bytes: int = 0,
    min_free_bytes: int = MIN_FREE_DISK_BYTES,
    cleanup_paths: Iterable[str | Path] = (),
) -> int:
    """Enforce that `path` has at least `min_free_bytes + required_extra_bytes` free.

    If below floor, deletes any registered temporary `cleanup_paths`, re-checks,
    and raises `DiskSpaceGuardError` if still below the safety floor.
    """
    needed = max(0, int(min_free_bytes)) + max(0, int(required_extra_bytes))
    free_bytes = get_free_disk_bytes(path)
    if free_bytes >= needed:
        return free_bytes

    for cp in cleanup_paths:
        target = Path(cp)
        try:
            if target.is_file() or target.is_symlink():
                target.unlink(missing_ok=True)
            elif target.is_dir():
                shutil.rmtree(target, ignore_errors=True)
        except OSError:
            pass

    free_bytes = get_free_disk_bytes(path)
    if free_bytes < needed:
        gib = 1024 ** 3
        raise DiskSpaceGuardError(
            f"Disk free-space guard triggered on {path}: "
            f"{free_bytes / gib:.2f} GiB free < {needed / gib:.2f} GiB required "
            f"(floor={min_free_bytes / gib:.2f} GiB + extra={required_extra_bytes / gib:.2f} GiB)."
        )
    return free_bytes


def redact_secrets(text: str) -> str:
    """Redact credentials, API tokens, and signed SAS URL query parameters from logs."""
    out = str(text)
    for pat in _SECRET_PATTERNS:
        if pat.groups >= 2:
            out = pat.sub(
                lambda m: (
                    f"{m.group(1)}[REDACTED]"
                    if m.group(1).endswith(("=", ":", " ", "\t", "'", '"'))
                    else f"{m.group(1)}=[REDACTED]"
                ),
                out,
            )
        else:
            out = pat.sub("[REDACTED]", out)

    for env_key in (
        "R2_SECRET_ACCESS_KEY",
        "R2_ACCESS_KEY_ID",
        "AWS_SECRET_ACCESS_KEY",
        "AWS_ACCESS_KEY_ID",
        "GITHUB_TOKEN",
        "GH_TOKEN",
        "CLOUDFLARE_API_TOKEN",
    ):
        val = os.environ.get(env_key, "").strip()
        if len(val) >= 8 and val in out:
            out = out.replace(val, "[REDACTED]")
    return out
