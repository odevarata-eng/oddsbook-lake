"""nflverse ``games.csv`` -> typed raw Parquet partition + schedule helpers."""

from __future__ import annotations

import functools
import logging
import time
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl

from lakekit.storage import WriteStatus, partition_path, write_parquet
from oddsbook.config import lake_root, load_config, resolve

log = logging.getLogger(__name__)

ET = ZoneInfo("America/New_York")
SEASON = 2026

INT_COLUMNS = ("season", "week", "away_score", "home_score", "away_moneyline", "home_moneyline")
"""Columns cast to Int64. Everything else stays a string in raw (no floats before final)."""


def _type_games(df: pl.DataFrame) -> pl.DataFrame:
    """Cast the integer columns (strict: a non-integer value raises) and add ``kickoff_ns``.

    ``gameday``/``gametime`` are US Eastern local; ``kickoff_ns`` is UTC ns since epoch.
    """
    df = df.with_columns(
        [pl.col(c).cast(pl.Int64, strict=True) for c in INT_COLUMNS],
    )
    kickoff = [
        _et_to_ns(gd, gt) if gd else None
        for gd, gt in zip(df["gameday"].to_list(), df["gametime"].to_list(), strict=True)
    ]
    return df.with_columns(pl.Series("kickoff_ns", kickoff, dtype=pl.Int64))


def _et_to_ns(gameday: str, gametime: str | None) -> int:
    hh, mm = (int(x) for x in (gametime or "00:00").split(":"))
    local = datetime.fromisoformat(gameday).replace(hour=hh, minute=mm, tzinfo=ET)
    utc = local.astimezone(UTC)
    return int(utc.timestamp()) * 1_000_000_000


def read_games_csv(path: str | Path, season: int = SEASON) -> pl.DataFrame:
    """All rows of ``season`` from games.csv (every game type), typed."""
    df = pl.read_csv(path, infer_schema_length=0)  # all strings; we cast explicitly
    df = df.filter(pl.col("season") == str(season))
    return _type_games(df)


def load_games(
    path: str | Path | None = None,
    season: int = SEASON,
    weeks: list[int] | None = None,
    game_type: str = "REG",
) -> pl.DataFrame:
    """Typed regular-season games for ``season`` (optionally only ``weeks``), sorted by kickoff.

    ``week``/``season``/scores/moneylines are Int64 (scores null for unplayed games);
    ``kickoff_ns`` is the UTC kickoff in ns. Default path: ``nflverse.games_path`` from config.
    """
    if path is None:
        cfg = load_config()
        path = resolve(cfg, cfg["nflverse"]["games_path"])
    df = read_games_csv(path, season).filter(pl.col("game_type") == game_type)
    if weeks is not None:
        df = df.filter(pl.col("week").is_in(weeks))
    return df.sort(["kickoff_ns", "game_id"])


@functools.cache
def _default_week_ranges() -> tuple[tuple[int, date, date], ...]:
    return week_ranges(load_games())


def week_ranges(games: pl.DataFrame) -> tuple[tuple[int, date, date], ...]:
    """``(week, first gameday, last gameday)`` per week; gamedays are Eastern dates."""
    agg = (
        games.group_by("week")
        .agg(pl.col("gameday").min().alias("lo"), pl.col("gameday").max().alias("hi"))
        .sort("week")
    )
    return tuple(
        (int(w), date.fromisoformat(lo), date.fromisoformat(hi)) for w, lo, hi in agg.iter_rows()
    )


def week_for_date(d: date | datetime, games: pl.DataFrame | None = None) -> int | None:
    """Schedule week whose [first gameday, last gameday] (ET) contains ``d``, else ``None``.

    A timezone-aware datetime is converted to its Eastern date first; a naive datetime or a
    date is taken as already Eastern. Dates between weeks (e.g. a Tuesday) return ``None``.
    """
    if isinstance(d, datetime):
        d = d.astimezone(ET).date() if d.tzinfo is not None else d.date()
    ranges = week_ranges(games) if games is not None else _default_week_ranges()
    for week, lo, hi in ranges:
        if lo <= d <= hi:
            return week
    return None


def ingest_nflverse(cfg: dict[str, Any], *, overwrite: bool = False) -> dict[str, Any]:
    """Write all ``season`` rows of games.csv to raw/nflverse/games/season=<s>/games.parquet."""
    season = int(cfg.get("season", SEASON))
    src = resolve(cfg, cfg["nflverse"]["games_path"])
    root = lake_root(cfg)
    ingested_at_ns = time.time_ns()
    df = read_games_csv(src, season).with_columns(
        pl.lit(ingested_at_ns, dtype=pl.Int64).alias("ingested_at_ns")
    )
    out = partition_path(root, "raw", "nflverse/games", "games.parquet", season=season)
    status: WriteStatus = write_parquet(
        df,
        out,
        sort_by=["kickoff_ns", "game_id"],
        overwrite=overwrite,
        ingested_at_ns=ingested_at_ns,
    )
    log.info("nflverse games season=%s: %d rows -> %s (%s)", season, df.height, out, status)
    return {"path": out, "rows": df.height, "status": status}
