"""Outland Maps 35-State High-Speed HD Satellite Acquisition Engine (`pipeline/sat/`).

Required public exports per locked `docs/ARCHITECTURE.md` §5.2:
  - `plan_state_sat`
  - `build_sat_part`
  - `DirectPMTilesWriter`
"""

from __future__ import annotations

import importlib
from typing import Any

__version__ = "1.0.0"

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "run_sat_benchmark": (".benchmark_sat", "run_sat_benchmark"),
    "build_sat_part": (".cog_engine", "build_sat_part"),
    "downsample_2x2_masked": (".cog_engine", "downsample_2x2_masked"),
    "plan_state_sat": (".cog_engine", "plan_state_sat"),
    "DiskSpaceGuardError": (".guards", "DiskSpaceGuardError"),
    "ForbiddenImagerySourceError": (".guards", "ForbiddenImagerySourceError"),
    "StagingIsolationError": (".guards", "StagingIsolationError"),
    "assert_allowed_imagery_source": (".guards", "assert_allowed_imagery_source"),
    "enforce_disk_floor": (".guards", "enforce_disk_floor"),
    "validate_sat_checkpoint_key": (".guards", "validate_sat_checkpoint_key"),
    "validate_sat_r2_key": (".guards", "validate_sat_r2_key"),
    "DirectPMTilesWriter": (".pmtiles_stream", "DirectPMTilesWriter"),
    "PMTilesWriteResult": (".pmtiles_stream", "PMTilesWriteResult"),
    "verify_sat_pmtiles": (".pmtiles_stream", "verify_sat_pmtiles"),
    "resolve_imagery_route": (".sources", "resolve_imagery_route"),
}

__all__ = [
    "DirectPMTilesWriter",
    "DiskSpaceGuardError",
    "ForbiddenImagerySourceError",
    "PMTilesWriteResult",
    "StagingIsolationError",
    "__version__",
    "assert_allowed_imagery_source",
    "build_sat_part",
    "downsample_2x2_masked",
    "enforce_disk_floor",
    "plan_state_sat",
    "resolve_imagery_route",
    "run_sat_benchmark",
    "validate_sat_checkpoint_key",
    "validate_sat_r2_key",
    "verify_sat_pmtiles",
]


def __getattr__(name: str) -> Any:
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
