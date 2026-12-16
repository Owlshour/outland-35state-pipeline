"""Outland Maps 35-State High-Speed LiDAR & USGS 3DEP Terrain Acquisition Engine.

Owned by eng-lidar. Strictly isolated to pipeline/lidar/.
Implements the locked contract in docs/ARCHITECTURE.md §3.4 & §5.3.
"""

from __future__ import annotations

import importlib
from typing import Any

__version__ = "1.0.0"

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "DEFAULT_MIN_FREE_GB": (".guards", "DEFAULT_MIN_FREE_GB"),
    "MAX_LIDAR_BLOCK_BYTES": (".guards", "MAX_LIDAR_BLOCK_BYTES"),
    "MIN_LIDAR_BLOCK_BYTES": (".guards", "MIN_LIDAR_BLOCK_BYTES"),
    "CheckpointStore": (".guards", "CheckpointStore"),
    "DiskSpaceError": (".guards", "DiskSpaceError"),
    "DiskSpaceGuardError": (".guards", "DiskSpaceGuardError"),
    "ManagedTempDir": (".guards", "ManagedTempDir"),
    "StagingIsolationError": (".guards", "StagingIsolationError"),
    "check_disk_free_space": (".guards", "check_disk_free_space"),
    "compute_sha256": (".guards", "compute_sha256"),
    "TERRARIUM_OFFSET": (".terrarium", "TERRARIUM_OFFSET"),
    "DirectTerrariumPMTilesWriter": (".terrarium", "DirectTerrariumPMTilesWriter"),
    "decode_terrarium_bytes": (".terrarium", "decode_terrarium_bytes"),
    "decode_terrarium_rgb": (".terrarium", "decode_terrarium_rgb"),
    "encode_terrarium_png": (".terrarium", "encode_terrarium_png"),
    "encode_terrarium_rgb": (".terrarium", "encode_terrarium_rgb"),
    "encode_terrarium_webp": (".terrarium", "encode_terrarium_webp"),
    "is_lossless_webp": (".terrarium", "is_lossless_webp"),
    "validate_elevation_grid": (".terrarium", "validate_elevation_grid"),
    "verify_terrarium_pmtiles": (".terrarium", "verify_terrarium_pmtiles"),
    "plan_state_lidar": (".engine", "plan_state_lidar"),
    "build_terrain_base": (".engine", "build_terrain_base"),
    "build_terrain_hd": (".engine", "build_terrain_hd"),
    "run_benchmark": (".engine", "run_benchmark"),
}

__all__ = [
    "__version__",
    "plan_state_lidar",
    "build_terrain_base",
    "build_terrain_hd",
    "run_benchmark",
    "DEFAULT_MIN_FREE_GB",
    "MAX_LIDAR_BLOCK_BYTES",
    "MIN_LIDAR_BLOCK_BYTES",
    "CheckpointStore",
    "DiskSpaceError",
    "DiskSpaceGuardError",
    "ManagedTempDir",
    "StagingIsolationError",
    "check_disk_free_space",
    "compute_sha256",
    "TERRARIUM_OFFSET",
    "DirectTerrariumPMTilesWriter",
    "decode_terrarium_bytes",
    "decode_terrarium_rgb",
    "encode_terrarium_png",
    "encode_terrarium_rgb",
    "encode_terrarium_webp",
    "is_lossless_webp",
    "validate_elevation_grid",
    "verify_terrarium_pmtiles",
]


def __getattr__(name: str) -> Any:
    """Lazily expose package exports without eagerly loading heavy 3P deps or triggering runpy warnings."""
    target = _LAZY_EXPORTS.get(name)
    if target is not None:
        mod_name, attr_name = target
        mod = importlib.import_module(mod_name, __name__)
        val = getattr(mod, attr_name)
        globals()[name] = val
        return val
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
