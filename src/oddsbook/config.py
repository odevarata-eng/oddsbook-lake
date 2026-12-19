"""Load ``config/sources.yaml`` and resolve repo-relative paths."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml

DEFAULT_CONFIG = "config/sources.yaml"


def repo_root(start: Path | None = None) -> Path:
    """Nearest ancestor of ``start`` (default: cwd) containing ``pyproject.toml``."""
    start = (start or Path.cwd()).resolve()
    for p in [start, *start.parents]:
        if (p / "pyproject.toml").exists():
            return p
    return start


def load_config(path: str | Path = DEFAULT_CONFIG, root: Path | None = None) -> dict[str, Any]:
    """Parse sources.yaml. Relative paths resolve against the repo root.

    Adds ``_root`` (absolute repo root) so callers can resolve the other relative paths.
    """
    root = root or repo_root()
    p = Path(path)
    if not p.is_absolute():
        p = root / p
    cfg: dict[str, Any] = yaml.safe_load(p.read_text(encoding="utf-8"))
    cfg["_root"] = root
    return cfg


def resolve(cfg: dict[str, Any], rel: str | Path) -> Path:
    """Resolve a config path (relative to the repo root unless absolute)."""
    p = Path(rel)
    return p if p.is_absolute() else Path(cfg["_root"]) / p


def lake_root(cfg: dict[str, Any]) -> Path:
    return resolve(cfg, cfg.get("paths", {}).get("lake_root", "data"))


def parse_weeks(spec: str) -> list[int]:
    """Parse ``"1-14"``, ``"3"``, ``"1,3,5-7"`` into a sorted list of unique week numbers."""
    weeks: set[int] = set()
    for part in spec.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, hi = (int(x) for x in part.split("-", 1))
            if lo > hi:
                raise ValueError(f"bad week range {part!r}")
            weeks.update(range(lo, hi + 1))
        else:
            weeks.add(int(part))
    if not weeks:
        raise ValueError(f"no weeks in {spec!r}")
    return sorted(weeks)
