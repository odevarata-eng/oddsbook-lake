"""Lake IO shared by ``clean`` and ``match``: ``season=/week=`` partition sync."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from pathlib import Path

import polars as pl

from lakekit.storage import delete_file, iter_done, partition_path, write_parquet

Part = tuple[int, int]  # (season, week)


def sync_partitions(
    root: Path,
    layer: str,
    dataset: str,
    frames: Mapping[Part, pl.DataFrame],
    sort_by: Sequence[str],
    *,
    weeks: set[int] | None = None,
) -> list[Path]:
    """Make ``<layer>/<dataset>/season=S/week=W/<dataset>.parquet`` mirror ``frames`` exactly.

    Non-empty frames are written atomically (overwrite). Files for empty frames, and existing
    partitions in scope (``weeks``; ``None`` = all) that are absent from ``frames``, are
    deleted so a re-run never leaves stale rows behind. Returns the deleted paths.
    """
    fname = f"{dataset.rsplit('/', 1)[-1]}.parquet"
    keep: set[Path] = set()
    deleted: list[Path] = []
    for (season, week), df in sorted(frames.items()):
        path = partition_path(root, layer, dataset, fname, season=season, week=week)
        if df.height == 0:
            if delete_file(path):
                deleted.append(path)
            continue
        lineage = int(df["ingested_at_ns"].max()) if "ingested_at_ns" in df.columns else None
        write_parquet(df, path, sort_by=list(sort_by), overwrite=True, ingested_at_ns=lineage)
        keep.add(path)
    for path, parts in list(iter_done(root, layer, dataset, fname)):
        week = parts.get("week", "")
        in_scope = weeks is None or (week.lstrip("-").isdigit() and int(week) in weeks)
        if in_scope and path not in keep:
            delete_file(path)
            deleted.append(path)
    return deleted
