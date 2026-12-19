"""``oddsbook demo`` (one real week, end to end) and ``oddsbook all`` (full pipeline)."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import polars as pl

from oddsbook.report import (
    DISAGREE_PP,
    HEADLINE_HORIZON,
    HEADLINE_KALSHI,
    HEADLINE_VEGAS,
    brier_score,
    log_loss,
)

CLEAN_TABLES = ["markets", "minute_bars", "trades", "games"]
PART_TYPES = {"season": pl.Int64, "week": pl.Int64}


# --------------------------------------------------------------------------------------------
# Raw completeness for one week
# --------------------------------------------------------------------------------------------
def missing_raw(root: Path, season: int, week: int, *, with_trades: bool) -> list[str]:
    """Which of ``markets``/``bars``/``trades`` are not (fully) in data/raw for ``week``."""
    from lakekit.storage import is_done, partition_path
    from oddsbook.ingest.kalshi import load_markets

    markets = load_markets(root, season, [week]).get(week)
    if not markets:
        return ["markets", "bars"] + (["trades"] if with_trades else [])
    kinds = [("bars", "kalshi/bars", "bars.json")]
    if with_trades:
        kinds.append(("trades", "kalshi/trades", "trades.json"))
    out = []
    for kind, ds, fname in kinds:
        paths = [
            partition_path(root, "raw", ds, fname, season=season, week=week, market=m["ticker"])
            for m in markets
        ]
        if not all(is_done(p) for p in paths):
            out.append(kind)
    return out


def nflverse_raw_done(root: Path, season: int) -> bool:
    from lakekit.storage import is_done, partition_path

    return is_done(partition_path(root, "raw", "nflverse/games", "games.parquet", season=season))


# --------------------------------------------------------------------------------------------
# Week-scoped summary (pure: frames in, text out)
# --------------------------------------------------------------------------------------------
def _settlement(
    week_map: pl.DataFrame, games: pl.DataFrame, markets: pl.DataFrame
) -> tuple[int, int, int]:
    """``(decisive_ok, decisive_n, ties)`` for completed matched games, via the check's rule."""
    from oddsbook.checks import CheckContext, check_settlement

    empty = pl.DataFrame()
    ctx = CheckContext(games=games, markets=markets, bars=empty, trades=empty, game_map=week_map)
    check_settlement(ctx)
    s = ctx.stats["settlement"]
    return s["n_decisive"] - s["n_bad_decisive"], s["n_decisive"], len(s["ties"])


def build_week_summary(
    week: int,
    *,
    game_probs: pl.DataFrame,
    games: pl.DataFrame,
    markets: pl.DataFrame,
    game_map: pl.DataFrame,
    game_map_quarantine: pl.DataFrame,
    season: int | None = None,
) -> str:
    """Plain-text demo summary for one week, computed from the lake frames (not the reports).

    Frames carry ``week`` (and ``season``) columns, as read from the hive partitions.
    """

    def wk(df: pl.DataFrame) -> pl.DataFrame:
        f = pl.col("week") == week
        if season is not None and "season" in df.columns:
            f = f & (pl.col("season") == season)
        return df.filter(f) if df.height else df

    g, mk, gm, gq, gp = (wk(d) for d in (games, markets, game_map, game_map_quarantine, game_probs))
    reg = g.filter(pl.col("game_type") == "REG") if g.height else g
    n_events = mk["event_ticker"].n_unique() if mk.height else 0
    n_in = gm.height + gq.height
    lines = [f"== OddsBook demo: {'' if season is None else f'{season} '}week {week}"]
    lines.append(
        f"Games ingested:   {reg.height} nflverse games; {n_events} Kalshi events "
        f"({mk.height} markets)"
    )
    rate = f"{100 * gm.height / n_in:.1f}%" if n_in else "n/a"
    lines.append(
        f"Matching:         {gm.height} events matched, {gq.height} quarantined (match rate {rate})"
    )
    if gq.height:
        reasons = gq.group_by("reason").len().sort("len", descending=True).rows()
        lines.append("                  quarantine: " + ", ".join(f"{r}={n}" for r, n in reasons))
    ok, n_dec, n_tie = _settlement(gm, g, mk) if gm.height else (0, 0, 0)
    srate = f"{100 * ok / n_dec:.1f}%" if n_dec else "n/a"
    lines.append(
        f"Settlement:       {ok}/{n_dec} decisive games settled as the final score says "
        f"({srate}); ties excluded: {n_tie}"
    )

    both = gp.drop_nulls([HEADLINE_KALSHI, HEADLINE_VEGAS]) if gp.height else gp
    lines.append(
        f"Forecast accuracy, {HEADLINE_HORIZON} before kickoff (n={both.height} games; "
        "lower is better):"
    )
    if both.height:
        y = both["home_win"].cast(pl.Float64).to_numpy()
        for label, col in (
            ("Kalshi (pair-normalized mid)", HEADLINE_KALSHI),
            ("Vegas closing line (mult.)  ", HEADLINE_VEGAS),
        ):
            p = both[col].to_numpy()
            lines.append(
                f"  {label}  Brier {brier_score(p, y):.4f}   log loss {log_loss(p, y):.4f}"
            )
        d = both.with_columns(
            (100 * (pl.col(HEADLINE_KALSHI) - pl.col(HEADLINE_VEGAS))).alias("diff_pp")
        ).sort([pl.col("diff_pp").abs(), "game_id"], descending=[True, False])
        top = d.row(0, named=True)
        hs, as_ = top["home_score"], top["away_score"]
        winner = top["home_team"] if hs > as_ else top["away_team"]
        n_over = int((d["diff_pp"].abs() > DISAGREE_PP).sum())
        lines.append(
            f"Biggest Kalshi-Vegas gap ({n_over} game(s) this week > {DISAGREE_PP:.0f} pp apart):"
        )
        lines.append(
            f"  {top['away_team']} at {top['home_team']} ({top['game_id']}): chance "
            f"{top['home_team']} wins - Kalshi {100 * top[HEADLINE_KALSHI]:.1f}% vs Vegas "
            f"{100 * top[HEADLINE_VEGAS]:.1f}% ({top['diff_pp']:+.1f} pp)"
        )
        lines.append(f"  result: {winner} won {max(hs, as_)}-{min(hs, as_)}")
    else:
        lines.append("  (no game this week has both a Kalshi and a Vegas forecast)")
    return "\n".join(lines) + "\n"


# --------------------------------------------------------------------------------------------
# Drivers
# --------------------------------------------------------------------------------------------
def _step(name: str, fn: Callable[[], int], codes: dict[str, int]) -> int:
    print(f"\n######## {name}")
    code = fn()
    codes[name] = code
    return code


def _lake_frames(cfg: dict[str, Any]) -> dict[str, pl.DataFrame]:
    from lakekit.storage import read_parquet_dataset
    from oddsbook.config import lake_root

    root = lake_root(cfg)

    def load(layer: str, ds: str) -> pl.DataFrame:
        df = read_parquet_dataset(root, layer, ds, f"{ds}.parquet", partition_types=PART_TYPES)
        return df if df is not None else pl.DataFrame()

    return {
        "games": load("clean", "games"),
        "markets": load("clean", "markets"),
        "game_map": load("final", "game_map"),
        "game_map_quarantine": load("quarantine", "game_map"),
        "game_probs": load("final", "game_probs"),
    }


def run_demo(cfg: dict[str, Any], week: int) -> int:
    from oddsbook.checks import run_check
    from oddsbook.clean import run_clean
    from oddsbook.config import lake_root
    from oddsbook.ingest import run_ingest_kalshi, run_ingest_nflverse
    from oddsbook.matching import run_match
    from oddsbook.report import run_report

    root, season = lake_root(cfg), int(cfg["season"])
    with_trades = week in {int(w) for w in cfg.get("trades_weeks", [])}
    codes: dict[str, int] = {}
    if not nflverse_raw_done(root, season):
        _step("ingest nflverse", lambda: run_ingest_nflverse(cfg), codes)
    missing = missing_raw(root, season, week, with_trades=with_trades)
    if missing:
        print(f"demo: week {week} raw data incomplete ({', '.join(missing)}); ingesting it now.")
        for what in ("markets", "bars", "trades"):
            if what in missing:
                _step(
                    f"ingest kalshi {what} (week {week})",
                    lambda w=what: run_ingest_kalshi(cfg, w, [week]),
                    codes,
                )
    else:
        print(f"demo: week {week} raw markets/bars{'/trades' if with_trades else ''} present.")
    for name, fn in (
        ("clean", lambda: run_clean(cfg, CLEAN_TABLES, None)),
        ("match", lambda: run_match(cfg)),
        ("check", lambda: run_check(cfg)),
        ("report", lambda: run_report(cfg)),
    ):
        _step(name, fn, codes)
    print()
    print(build_week_summary(week, season=season, **_lake_frames(cfg)), end="")
    print(
        "Pipeline steps:   "
        + ", ".join(f"{k}={'ok' if v == 0 else f'exit {v}'}" for k, v in codes.items())
    )
    if codes.get("check"):
        print(
            "                  (check exit 1 = an error-severity check failed lake-wide; "
            "see reports/dq_report.md)"
        )
    print("Reports:          reports/calibration_report.md, reports/demo_report.html")
    hard = {k: v for k, v in codes.items() if v and k in ("clean", "match", "report")}
    return 1 if hard else 0


def run_all(cfg: dict[str, Any]) -> int:
    """Ingest (nflverse + Kalshi markets/bars/trades for config weeks), clean, match, check,
    report. Every step runs; the exit code is 1 if any step returned non-zero."""
    from oddsbook.checks import run_check
    from oddsbook.clean import run_clean
    from oddsbook.ingest import run_ingest_kalshi, run_ingest_nflverse
    from oddsbook.matching import run_match
    from oddsbook.report import run_report

    weeks = [int(w) for w in cfg["weeks"]]
    codes: dict[str, int] = {}
    steps: list[tuple[str, Callable[[], int]]] = [
        ("ingest nflverse", lambda: run_ingest_nflverse(cfg)),
        ("ingest kalshi markets", lambda: run_ingest_kalshi(cfg, "markets", weeks)),
        ("ingest kalshi bars", lambda: run_ingest_kalshi(cfg, "bars", weeks)),
        ("ingest kalshi trades", lambda: run_ingest_kalshi(cfg, "trades", weeks)),
        ("clean", lambda: run_clean(cfg, CLEAN_TABLES, None)),
        ("match", lambda: run_match(cfg)),
        ("check", lambda: run_check(cfg)),
        ("report", lambda: run_report(cfg)),
    ]
    for name, fn in steps:
        _step(name, fn, codes)
    print("\n== oddsbook all")
    for k, v in codes.items():
        print(f"  {k:<24} {'ok' if v == 0 else f'exit {v}'}")
    return 1 if any(codes.values()) else 0
