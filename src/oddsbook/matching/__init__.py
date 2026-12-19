"""``oddsbook match``: Kalshi events <-> nflverse games -> ``final/game_map`` (+ quarantine)."""

from __future__ import annotations

import logging
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl

from oddsbook.config import lake_root, resolve

QUARANTINE_EXAMPLES = 10


def load_clean(root: Path, table: str) -> pl.DataFrame | None:
    from lakekit.storage import read_parquet_dataset

    return read_parquet_dataset(
        root,
        "clean",
        table,
        f"{table}.parquet",
        partition_types={"season": pl.Int64, "week": pl.Int64},
    )


def run_match(cfg: dict[str, Any]) -> int:
    from lakekit.quality import assert_schema
    from oddsbook.ingest import setup_logging
    from oddsbook.lakeio import sync_partitions
    from oddsbook.matching.game_map import (
        GAME_MAP_QUARANTINE_SCHEMA,
        GAME_MAP_SCHEMA,
        match_events,
    )

    log_dir = resolve(cfg, cfg.get("paths", {}).get("ingest_log", "data/logs/ingest.log")).parent
    setup_logging(log_dir / "match.log")
    log = logging.getLogger("oddsbook.match")
    root = lake_root(cfg)
    markets, games = load_clean(root, "markets"), load_clean(root, "games")
    if markets is None or games is None:
        print("oddsbook match: clean markets/games missing; run `oddsbook clean` first.")
        return 1

    res = match_events(markets, games, series=cfg["kalshi"]["series_ticker"])
    for layer, df, schema, sort_by in (
        ("final", res.matched, GAME_MAP_SCHEMA, ["event_ticker"]),
        ("quarantine", res.quarantine, GAME_MAP_QUARANTINE_SCHEMA, ["event_ticker"]),
    ):
        frames = {
            (int(s), int(w)): part.drop("season", "week")
            for (s, w), part in df.partition_by(["season", "week"], as_dict=True).items()
        }
        for part in frames.values():
            assert_schema(part, schema)
        sync_partitions(root, layer, "game_map", frames, sort_by)
    log.info(
        "match: events=%d matched=%d quarantined=%d rate=%.4f",
        res.events_in,
        res.matched.height,
        res.quarantine.height,
        res.match_rate,
    )
    _print_summary(res, games)
    return 0


def _print_summary(res: Any, games: pl.DataFrame) -> None:
    print("\n== match: Kalshi events -> nflverse games")
    print(
        f"  events in: {res.events_in}   matched: {res.matched.height}   "
        f"quarantined: {res.quarantine.height}   match rate: {res.match_rate:.2%}"
    )
    print(f"  {'season':>6} {'week':>4} {'matched':>8} {'quarantined':>11}")
    m = res.matched.group_by("season", "week").len("matched")
    q = res.quarantine.group_by("season", "week").len("quarantined")
    per = m.join(q, on=["season", "week"], how="full", coalesce=True).fill_null(0)
    for s, w, nm, nq in per.sort("season", "week").iter_rows():
        print(f"  {s:>6} {w:>4} {nm:>8} {nq:>11}")
    methods = Counter(res.matched["match_method"].to_list())
    print("  match_method: " + ", ".join(f"{k}={v}" for k, v in methods.most_common()))
    reasons = Counter(res.quarantine["reason"].to_list())
    if reasons:
        print("  quarantine by reason: " + ", ".join(f"{r}={n}" for r, n in reasons.most_common()))
        print(f"  first {min(QUARANTINE_EXAMPLES, res.quarantine.height)} quarantined rows:")
        for ev, reason, detail in (
            res.quarantine.head(QUARANTINE_EXAMPLES)
            .select("event_ticker", "reason", "detail")
            .iter_rows()
        ):
            print(f"    {ev:<28} {reason:<20} {detail}")
    else:
        print("  quarantine: 0 events")

    weeks = set(res.matched["week"].to_list()) | set(res.quarantine["week"].to_list())
    done = games.filter(
        (pl.col("game_type") == "REG")
        & pl.col("week").is_in(sorted(weeks))
        & pl.col("home_score").is_not_null()
    )
    orphans = done.filter(~pl.col("game_id").is_in(res.matched["game_id"].implode()))
    print(
        f"  completed REG games in those weeks: {done.height}; "
        f"without a matched Kalshi event: {orphans.height}"
    )
    for gid in orphans["game_id"].to_list()[:QUARANTINE_EXAMPLES]:
        print(f"    {gid}")
