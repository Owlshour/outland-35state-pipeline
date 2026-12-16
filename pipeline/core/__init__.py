"""Outland Maps 35-State Fast Pipeline — Core & Vector Acquisition Engine (`pipeline.core`).

Public exports per locked `docs/ARCHITECTURE.md` §5.1:
- `fetch_national(...)`
- `build_state_core(...)`
- `CoreConfig`
- `probe_capabilities()`
"""

from __future__ import annotations

import importlib
from typing import Any

__version__ = "1.0.0"

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {
    "CoreConfig": (".config", "CoreConfig"),
    "DiskSpaceError": (".config", "DiskSpaceError"),
    "DiskSpaceGuardError": (".config", "DiskSpaceGuardError"),
    "StagingIsolationError": (".config", "StagingIsolationError"),
    "probe_capabilities": (".config", "probe_capabilities"),
    "fetch_national": (".national_bulk", "fetch_national"),
    "fetch_national_async": (".national_bulk", "fetch_national_async"),
    "build_state_core": (".state_harvester", "build_state_core"),
    "build_state_core_async": (".state_harvester", "build_state_core_async"),
}

__all__ = [
    "CoreConfig",
    "DiskSpaceError",
    "DiskSpaceGuardError",
    "StagingIsolationError",
    "build_state_core",
    "build_state_core_async",
    "fetch_national",
    "fetch_national_async",
    "probe_capabilities",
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
