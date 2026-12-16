"""Runtime configuration, safety delegation, binary discovery, and environment probing for pipeline.core."""

from __future__ import annotations

import importlib
import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable

from pipeline.orchestrator.safety import (
    ALLOWED_BUCKETS,
    ALLOWED_PREFIXES,
    DEFAULT_STAGING_POLICY,
    EXISTING_15_STATES,
    MIN_FREE_DISK_BYTES,
    MIN_FREE_DISK_GIB,
    SAFE_OBJECT_KEY_RE,
    STAGING_BUCKET,
    TARGET_35_STATES,
    DiskSpaceGuardError,
    StagingIsolationError,
    StagingPolicy,
    check_disk_space,
    get_free_disk_bytes,
    redact_secrets,
    validate_staging_target,
    validate_state_code,
)

# Backward-compatible alias
DiskSpaceError = DiskSpaceGuardError
DEFAULT_MIN_FREE_GB: float = MIN_FREE_DISK_GIB
USER_AGENT: str = "OutlandMaps-35StateCore/2.0"
BROWSER_USER_AGENT: str = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

PROJECT_ROOT: Path = Path(__file__).resolve().parents[2]
DEFAULT_MANIFEST_SCHEMA: Path = PROJECT_ROOT / "docs" / "manifest_schema.json"


def get_free_disk_gb(path: str | Path) -> float:
    """Return free space in GiB on the filesystem hosting `path`."""
    return get_free_disk_bytes(path) / (1024.0 ** 3)


def assert_disk_space(
    path: str | Path,
    min_free_gb: float = DEFAULT_MIN_FREE_GB,
    context: str = "",
    required_extra_bytes: int = 0,
    cleanup_paths: Iterable[str | Path] = (),
) -> float:
    """Enforce the local disk-space safety floor via `pipeline.orchestrator.safety.check_disk_space`."""
    min_bytes = int(max(0.0, float(min_free_gb)) * (1024 ** 3))
    try:
        free_bytes = check_disk_space(
            path,
            required_extra_bytes=required_extra_bytes,
            min_free_bytes=min_bytes,
            cleanup_paths=cleanup_paths,
        )
    except DiskSpaceGuardError as exc:
        if context:
            raise DiskSpaceGuardError(f"[{context}] {exc}") from exc
        raise
    return free_bytes / (1024.0 ** 3)


def find_pmtiles_bin(extra_search_dirs: Iterable[Path] = ()) -> str | None:
    """Locate the `go-pmtiles` CLI binary across env, PATH, and known local/CI paths."""
    env_bin = os.environ.get("PMTILES_BIN", "").strip()
    if env_bin and Path(env_bin).is_file():
        return env_bin

    on_path = shutil.which("pmtiles")
    if on_path:
        return on_path

    candidates: list[Path] = []
    for d in extra_search_dirs:
        candidates.append(Path(d) / "pmtiles.exe")
        candidates.append(Path(d) / "pmtiles")
    candidates.extend([
        PROJECT_ROOT / "tools" / "pmtiles.exe",
        PROJECT_ROOT / "tools" / "pmtiles",
        Path.home() / "Downloads" / "OutlandMT-Offline-Repo" / "tools" / "_bin" / "pmtiles.exe",
        Path("/usr/local/bin/pmtiles"),
        Path("/usr/bin/pmtiles"),
    ])
    for cand in candidates:
        if cand.is_file():
            return str(cand)
    return None


def find_tippecanoe_bin(extra_search_dirs: Iterable[Path] = ()) -> str | None:
    """Locate `tippecanoe` binary if installed (native Linux/macOS/CI)."""
    env_bin = os.environ.get("TIPPECANOE_BIN", "").strip()
    if env_bin and Path(env_bin).is_file():
        return env_bin
    on_path = shutil.which("tippecanoe")
    if on_path:
        return on_path
    for d in extra_search_dirs:
        c = Path(d) / "tippecanoe"
        if c.is_file():
            return str(c)
    for c in (Path("/usr/local/bin/tippecanoe"), Path("/usr/bin/tippecanoe")):
        if c.is_file():
            return str(c)
    return None


def find_tile_join_bin(extra_search_dirs: Iterable[Path] = ()) -> str | None:
    """Locate Tippecanoe's `tile-join` binary if installed."""
    on_path = shutil.which("tile-join")
    if on_path:
        return on_path
    for d in extra_search_dirs:
        c = Path(d) / "tile-join"
        if c.is_file():
            return str(c)
    for c in (Path("/usr/local/bin/tile-join"), Path("/usr/bin/tile-join")):
        if c.is_file():
            return str(c)
    return None


@dataclass
class CoreConfig:
    """Execution configuration for core/vector acquisition jobs."""

    work_dir: Path
    out_dir: Path
    national_cache_dir: Path
    min_free_gb: float = DEFAULT_MIN_FREE_GB
    max_concurrency: int = 16
    http_timeout_sec: float = 65.0
    max_retries: int = 5
    cleanup_temp: bool = True
    build_pmtiles: bool = True
    upload_r2: bool = False
    resume: bool = True
    dry_run: bool = False
    max_parcel_features: int | None = None
    clip_bbox: tuple[float, float, float, float] | None = None
    r2_bucket: str = STAGING_BUCKET
    extra: dict = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.work_dir = Path(self.work_dir)
        self.out_dir = Path(self.out_dir)
        self.national_cache_dir = Path(self.national_cache_dir)


def probe_capabilities() -> dict[str, dict[str, str | bool | None]]:
    """Inspect locally available Python packages and geospatial CLI binaries."""
    py_pkgs = [
        "aiohttp", "boto3", "botocore", "duckdb", "jsonschema", "mercantile",
        "numpy", "osmium", "PIL", "pmtiles", "pyarrow", "pyogrio", "pyproj",
        "rasterio", "requests", "shapely", "zstandard",
    ]
    py_status: dict[str, str | bool | None] = {}
    for pkg in py_pkgs:
        try:
            mod = importlib.import_module(pkg)
            py_status[pkg] = getattr(mod, "__version__", True)
        except Exception:
            py_status[pkg] = False

    cli_status: dict[str, str | bool | None] = {
        "pmtiles": find_pmtiles_bin(),
        "tippecanoe": find_tippecanoe_bin(),
        "tile-join": find_tile_join_bin(),
        "ogr2ogr": shutil.which("ogr2ogr"),
        "aria2c": shutil.which("aria2c"),
        "rclone": shutil.which("rclone"),
        "curl": shutil.which("curl"),
    }
    return {
        "python": py_status,
        "cli": cli_status,
        "os": {"name": os.name, "free_gib": round(get_free_disk_gb(PROJECT_ROOT), 2)},
    }


__all__ = [
    "ALLOWED_BUCKETS",
    "ALLOWED_PREFIXES",
    "BROWSER_USER_AGENT",
    "CoreConfig",
    "DEFAULT_MANIFEST_SCHEMA",
    "DEFAULT_MIN_FREE_GB",
    "DEFAULT_STAGING_POLICY",
    "DiskSpaceError",
    "DiskSpaceGuardError",
    "EXISTING_15_STATES",
    "MIN_FREE_DISK_BYTES",
    "MIN_FREE_DISK_GIB",
    "PROJECT_ROOT",
    "SAFE_OBJECT_KEY_RE",
    "STAGING_BUCKET",
    "StagingIsolationError",
    "StagingPolicy",
    "TARGET_35_STATES",
    "USER_AGENT",
    "assert_disk_space",
    "check_disk_space",
    "find_pmtiles_bin",
    "find_tile_join_bin",
    "find_tippecanoe_bin",
    "get_free_disk_bytes",
    "get_free_disk_gb",
    "probe_capabilities",
    "redact_secrets",
    "validate_staging_target",
    "validate_state_code",
]
