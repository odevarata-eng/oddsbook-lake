"""Settlement + data-quality checks over the clean/final lake -> ``reports/dq_report.md``.

Checks (built on :mod:`lakekit.quality`; each returns ``(n_checked, failing_rows, note)``):

a. ``market_count`` (error) - every completed matched game has exactly 2 Kalshi markets, and
   both game_map market tickers exist in ``clean/markets``.
b. ``settlement`` (error) - decisive games: the winner's market settled ``yes`` / 10000, the
   loser's ``no`` / 0. Ties are an explained category (expected ``scalar`` 5000/5000 on both
   markets) and are only failures if they do NOT settle that way.
c. ``pair_sum`` (warn) - per game-minute where both markets have a yes mid (bid/ask close mid,
   fallback trade close), flag ``|home_mid + away_mid - 1| > 0.05``.
d. ``trade_sanity`` (error) - unique ``trade_id``; ``100 <= yes_price_e4 <= 9900``; trade time
   within the market's ``[open_ts, close_ts]``; trade's market exists.
e. ``gaps`` (warn) - top-10 games by bar volume: minutes with zero volume (or no bar) in the
   final 60 minutes before ``close_time``.
f. ``volume_reconciliation`` (warn) - trades weeks: per market-minute, sum of trade ``count``
   vs bar ``volume``. Also re-done on the RAW decimal strings, which separates genuine
   disagreement from the clean layer's per-trade integer rounding.

Integer arithmetic throughout (``_e4`` prices, ``_ns`` times); floats only for the reported
percentages.
"""

from __future__ import annotations

import json
import logging
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import polars as pl

from lakekit.conventions import PRICE_SCALE, iso_to_ns
from lakekit.quality import Check, CheckResult, has_errors, render_markdown, run_checks
from lakekit.storage import iter_done, read_parquet_dataset, read_raw_json

log = logging.getLogger(__name__)

NS_PER_MIN = 60 * 1_000_000_000
PAIR_SUM_TOL_E4 = 500  # 0.05 dollars
TRADE_PRICE_MIN_E4, TRADE_PRICE_MAX_E4 = 100, 9900
GAPS_TOP_N, GAPS_WINDOW_MIN = 10, 60
WIDE_SPREAD_E4 = 1000  # 10c bid/ask spread = "thin" for the pair_sum breakdown
N_EXAMPLES = 5
PART_TYPES = {"season": pl.Int64, "week": pl.Int64}


@dataclass
class CheckContext:
    games: pl.DataFrame  # clean/games
    markets: pl.DataFrame  # clean/markets
    bars: pl.DataFrame  # clean/minute_bars
    trades: pl.DataFrame  # clean/trades
    game_map: pl.DataFrame  # final/game_map
    trades_weeks: list[int] = field(default_factory=list)
    raw_root: Path | None = None  # lake root, for the raw-decimal volume reconciliation
    stats: dict[str, dict[str, Any]] = field(default_factory=dict)


# --------------------------------------------------------------------------------------------
# helpers
# --------------------------------------------------------------------------------------------
def ns_to_iso(col: str, *, ms: bool = False) -> pl.Expr:
    """``_ns`` int column -> readable UTC string (report examples only)."""
    fmt = "%Y-%m-%dT%H:%M:%S%.3fZ" if ms else "%Y-%m-%dT%H:%M:%SZ"
    return pl.from_epoch(pl.col(col), time_unit="ns").dt.replace_time_zone("UTC").dt.strftime(fmt)


def _pct(n: int, d: int) -> float:
    return 100.0 * n / d if d else 0.0


def matched_games(ctx: CheckContext) -> pl.DataFrame:
    """game_map rows joined to their nflverse game; completed (scored) games only."""
    g = ctx.games.select(
        "game_id", "kickoff_ts_ns", "home_team", "away_team", "home_score", "away_score", "home_win"
    )
    return (
        ctx.game_map.select("event_ticker", "game_id", "home_market_ticker", "away_market_ticker")
        .join(g, on="game_id", how="inner")
        .filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
    )


def _sides(ctx: CheckContext) -> pl.DataFrame:
    """One row per (game_id, side, market_ticker) for completed matched games."""
    gm = matched_games(ctx)
    return pl.concat(
        [
            gm.select(
                "game_id",
                pl.lit(side).alias("side"),
                pl.col(f"{side}_market_ticker").alias("market_ticker"),
            )
            for side in ("home", "away")
        ]
    )


# --------------------------------------------------------------------------------------------
# (a) market_count
# --------------------------------------------------------------------------------------------
def check_market_count(ctx: CheckContext) -> tuple[int, pl.DataFrame, str]:
    gm = matched_games(ctx)
    known = ctx.markets["market_ticker"].implode()
    per_event = ctx.markets.group_by("event_ticker").agg(
        pl.len().cast(pl.Int64).alias("n_markets"),
        pl.col("market_ticker").sort().str.join(", ").alias("markets"),
    )
    df = (
        gm.join(per_event, on="event_ticker", how="left")
        .with_columns(pl.col("n_markets").fill_null(0))
        .with_columns(
            pl.col("home_market_ticker").is_in(known).alias("home_in_markets"),
            pl.col("away_market_ticker").is_in(known).alias("away_in_markets"),
        )
    )
    bad = df.filter(
        (pl.col("n_markets") != 2) | ~pl.col("home_in_markets") | ~pl.col("away_in_markets")
    ).select(
        "game_id", "event_ticker", "n_markets", "markets", "home_in_markets", "away_in_markets"
    )
    ctx.stats["market_count"] = {"n_games": gm.height, "n_bad": bad.height}
    ok = gm.height - bad.height
    return gm.height, bad, f"{ok}/{gm.height} games ({_pct(ok, gm.height):.1f}%) have 2 markets"


# --------------------------------------------------------------------------------------------
# (b) settlement
# --------------------------------------------------------------------------------------------
def check_settlement(ctx: CheckContext) -> tuple[int, pl.DataFrame, str]:
    m = ctx.markets.select("market_ticker", "result", "settlement_value_e4")
    df = (
        matched_games(ctx)
        .join(m.rename(lambda c: f"home_{c}"), on="home_market_ticker", how="left")
        .join(m.rename(lambda c: f"away_{c}"), on="away_market_ticker", how="left")
    )
    half = PRICE_SCALE // 2
    tie = pl.col("home_score") == pl.col("away_score")
    hw = pl.col("home_win")
    exp = df.with_columns(
        pl.when(tie)
        .then(pl.lit("scalar"))
        .when(hw)
        .then(pl.lit("yes"))
        .otherwise(pl.lit("no"))
        .alias("exp_home_result"),
        pl.when(tie)
        .then(pl.lit("scalar"))
        .when(hw)
        .then(pl.lit("no"))
        .otherwise(pl.lit("yes"))
        .alias("exp_away_result"),
        pl.when(tie)
        .then(half)
        .when(hw)
        .then(PRICE_SCALE)
        .otherwise(0)
        .cast(pl.Int64)
        .alias("exp_home_settlement_e4"),
        pl.when(tie)
        .then(half)
        .when(hw)
        .then(0)
        .otherwise(PRICE_SCALE)
        .cast(pl.Int64)
        .alias("exp_away_settlement_e4"),
        tie.alias("is_tie"),
    )
    ok = (
        (pl.col("home_result") == pl.col("exp_home_result"))
        & (pl.col("away_result") == pl.col("exp_away_result"))
        & (pl.col("home_settlement_value_e4") == pl.col("exp_home_settlement_e4"))
        & (pl.col("away_settlement_value_e4") == pl.col("exp_away_settlement_e4"))
    ).fill_null(False)
    exp = exp.with_columns(ok.alias("ok"))
    bad = exp.filter(~pl.col("ok")).select(
        "game_id",
        pl.format("{}-{}", "home_score", "away_score").alias("score_home_away"),
        "home_result",
        "home_settlement_value_e4",
        "away_result",
        "away_settlement_value_e4",
        "exp_home_result",
        "exp_home_settlement_e4",
    )
    decisive = exp.filter(~pl.col("is_tie"))
    ties = exp.filter(pl.col("is_tie"))
    n_bad_decisive = decisive.filter(~pl.col("ok")).height
    tie_rows = ties.select(
        "game_id",
        "home_score",
        "away_score",
        "home_result",
        "away_result",
        "home_settlement_value_e4",
        "away_settlement_value_e4",
        "ok",
    ).to_dicts()
    ctx.stats["settlement"] = {
        "n_decisive": decisive.height,
        "n_bad_decisive": n_bad_decisive,
        "ties": tie_rows,
    }
    tie_txt = "; ".join(
        f"{t['game_id']} {t['home_score']}-{t['away_score']} settled "
        f"{t['home_result']}/{t['away_result']} "
        f"{t['home_settlement_value_e4']}/{t['away_settlement_value_e4']}"
        f" ({'as expected' if t['ok'] else 'UNEXPECTED'})"
        for t in tie_rows
    )
    note = (
        f"{decisive.height} decisive games checked, {n_bad_decisive} failed; "
        f"ties (explained category, not in n_checked): {len(tie_rows)}"
        + (f" - {tie_txt}" if tie_rows else "")
    )
    # Ties are not counted in n_checked; a tie that did NOT settle 5000/5000 still fails.
    return decisive.height, bad, note


# --------------------------------------------------------------------------------------------
# (c) pair_sum
# --------------------------------------------------------------------------------------------
def _mid_bars(ctx: CheckContext) -> pl.DataFrame:
    """Bars of matched markets with ``mid2_e4`` = 2 x yes mid (bid+ask, fallback 2 x close)."""
    bid, ask, close = (pl.col(c) for c in ("yes_bid_close_e4", "yes_ask_close_e4", "close_e4"))
    return (
        ctx.bars.select(
            "market_ticker", "ts_ns", "yes_bid_close_e4", "yes_ask_close_e4", "close_e4", "volume"
        )
        .join(_sides(ctx), on="market_ticker", how="inner")
        .with_columns(
            pl.when(bid.is_not_null() & ask.is_not_null())
            .then(bid + ask)
            .otherwise(2 * close)
            .alias("mid2_e4"),
            pl.when(bid.is_not_null() & ask.is_not_null())
            .then(pl.lit("bid_ask"))
            .when(close.is_not_null())
            .then(pl.lit("close"))
            .otherwise(None)
            .alias("mid_src"),
            (ask - bid).alias("spread_e4"),
        )
    )


def pair_minutes(ctx: CheckContext) -> pl.DataFrame:
    """One row per game-minute where both markets have a mid, with deviation from 1.0."""
    mb = _mid_bars(ctx).filter(pl.col("mid2_e4").is_not_null())
    cols = ["mid2_e4", "mid_src", "spread_e4", "volume", "yes_bid_close_e4", "yes_ask_close_e4"]
    h = mb.filter(pl.col("side") == "home").select(
        "game_id", "ts_ns", *[pl.col(c).alias(f"home_{c}") for c in cols]
    )
    a = mb.filter(pl.col("side") == "away").select(
        "game_id", "ts_ns", *[pl.col(c).alias(f"away_{c}") for c in cols]
    )
    # dev2 = 2 x (home_mid + away_mid - 1) in e4; integer-exact because prices are e4 ints.
    return h.join(a, on=["game_id", "ts_ns"], how="inner").with_columns(
        (pl.col("home_mid2_e4") + pl.col("away_mid2_e4") - 2 * PRICE_SCALE).alias("dev2_e4")
    )


def check_pair_sum(ctx: CheckContext) -> tuple[int, pl.DataFrame, str]:
    pm = pair_minutes(ctx)
    flagged = pm.filter(pl.col("dev2_e4").abs() > 2 * PAIR_SUM_TOL_E4)
    kick = matched_games(ctx).select("game_id", "kickoff_ts_ns")
    flagged = flagged.join(kick, on="game_id", how="left")
    one_sided = (
        (pl.col("home_yes_bid_close_e4") == 0)
        | (pl.col("home_yes_ask_close_e4") == PRICE_SCALE)
        | (pl.col("away_yes_bid_close_e4") == 0)
        | (pl.col("away_yes_ask_close_e4") == PRICE_SCALE)
    )
    wide = (pl.col("home_spread_e4") >= WIDE_SPREAD_E4) | (
        pl.col("away_spread_e4") >= WIDE_SPREAD_E4
    )
    untraded = (pl.col("home_volume") == 0) | (pl.col("away_volume") == 0)
    flagged = flagged.with_columns(
        one_sided.fill_null(False).alias("one_sided"),
        wide.fill_null(False).alias("wide"),
        untraded.alias("untraded_leg"),
        (pl.col("ts_ns") >= pl.col("kickoff_ts_ns")).alias("in_game"),
        (pl.col("dev2_e4") > 0).alias("over"),
    )
    n, nf = pm.height, flagged.height
    s: dict[str, Any] = {
        "n_minutes": n,
        "n_flagged": nf,
        "pct_flagged": _pct(nf, n),
        "n_games": pm["game_id"].n_unique(),
        "n_games_flagged": flagged["game_id"].n_unique() if nf else 0,
        "abs_dev_median_all_e4": (pm["dev2_e4"].abs().median() or 0) / 2,
    }
    if nf:
        for k in ("one_sided", "wide", "untraded_leg", "in_game", "over"):
            s[f"n_{k}"] = int(flagged[k].sum())
        s["min_leg_volume"] = int(
            flagged.select(pl.min_horizontal("home_volume", "away_volume").min()).item()
        )
        s["n_wide_or_one_sided"] = int(
            flagged.select((pl.col("wide") | pl.col("one_sided")).sum()).item()
        )
        s["n_explained"] = int(
            flagged.select(
                (pl.col("wide") | pl.col("one_sided") | pl.col("untraded_leg")).sum()
            ).item()
        )
        per_game = flagged.group_by("game_id").len().sort("len", descending=True)
        s["top_games"] = per_game.head(3).rows()
        s["top10_game_share"] = _pct(int(per_game.head(10)["len"].sum()), nf)
        s["median_abs_dev_flagged_e4"] = float(flagged["dev2_e4"].abs().median()) / 2
    ctx.stats["pair_sum"] = s
    examples = flagged.sort(
        pl.col("dev2_e4").abs(), "game_id", "ts_ns", descending=[True, False, False]
    ).select(
        "game_id",
        ns_to_iso("ts_ns").alias("minute_end_utc"),
        (pl.col("home_mid2_e4") // 2).alias("home_mid_e4"),
        (pl.col("away_mid2_e4") // 2).alias("away_mid_e4"),
        (pl.col("dev2_e4") // 2).alias("sum_minus_1_e4"),
        "home_spread_e4",
        "away_spread_e4",
        "home_volume",
        "away_volume",
        "in_game",
    )
    note = (
        f"{nf:,} of {n:,} game-minutes flagged ({s['pct_flagged']:.2f}%) in "
        f"{s['n_games_flagged']}/{s['n_games']} games"
    )
    return n, examples, note


# --------------------------------------------------------------------------------------------
# (d) trade_sanity
# --------------------------------------------------------------------------------------------
def check_trade_sanity(ctx: CheckContext) -> tuple[int, pl.DataFrame, str]:
    t = ctx.trades
    if ctx.trades_weeks and "week" in t.columns:
        t = t.filter(pl.col("week").is_in(ctx.trades_weeks))
    mk = ctx.markets.select("market_ticker", "open_ts_ns", "close_ts_ns", "result")
    t = t.join(mk, on="market_ticker", how="left")
    price = pl.col("yes_price_e4")
    rules = {
        "duplicate_trade_id": pl.col("trade_id").is_duplicated(),
        "yes_price_out_of_[100,9900]": (price < TRADE_PRICE_MIN_E4) | (price > TRADE_PRICE_MAX_E4),
        "market_not_in_clean_markets": pl.col("open_ts_ns").is_null(),
        "ts_before_open": pl.col("ts_ns") < pl.col("open_ts_ns"),
        "ts_after_close": pl.col("ts_ns") > pl.col("close_ts_ns"),
    }
    viol = pl.concat(
        [
            t.filter(expr.fill_null(False)).select(
                pl.lit(name).alias("violation"),
                "trade_id",
                "market_ticker",
                ns_to_iso("ts_ns", ms=True).alias("ts_utc"),
                "yes_price_e4",
                "count",
                ns_to_iso("open_ts_ns", ms=True).alias("open_utc"),
                ns_to_iso("close_ts_ns", ms=True).alias("close_utc"),
                "result",
            )
            for name, expr in rules.items()
        ]
    )
    by_rule = Counter(viol["violation"].to_list())
    late = t.filter(rules["ts_after_close"].fill_null(False))
    at_settled_price = (
        ((pl.col("result") == "yes") & (pl.col("yes_price_e4") == TRADE_PRICE_MAX_E4))
        | ((pl.col("result") == "no") & (pl.col("yes_price_e4") == TRADE_PRICE_MIN_E4))
    ).fill_null(False)
    ctx.stats["trade_sanity"] = {
        "n_trades": t.height,
        "n_markets": t["market_ticker"].n_unique(),
        "by_rule": dict(by_rule),
        "weeks": ctx.trades_weeks,
        "late_n": late.height,
        "late_markets": late["market_ticker"].n_unique(),
        "late_max_s": (
            float((late["ts_ns"] - late["close_ts_ns"]).max()) / 1e9 if late.height else 0.0
        ),
        "late_at_settled_price": int(late.select(at_settled_price.sum()).item()),
        # Late trades NOT at the 99c/1c extreme, per market (price range, max seconds late).
        "late_other": late.filter(~at_settled_price)
        .group_by("market_ticker", "result")
        .agg(
            pl.len().alias("n"),
            pl.col("yes_price_e4").min().alias("p_lo"),
            pl.col("yes_price_e4").max().alias("p_hi"),
            ((pl.col("ts_ns") - pl.col("close_ts_ns")).max() / 1e9).alias("max_s"),
        )
        .sort("market_ticker")
        .to_dicts(),
        "late_contracts": int(late["count"].sum()),
        "late_trades_markets_total": t["market_ticker"].n_unique(),
    }
    rule_txt = ", ".join(f"{k}={by_rule.get(k, 0)}" for k in rules)
    weeks = ",".join(str(w) for w in ctx.trades_weeks) or "all"
    n_mk = t["market_ticker"].n_unique()
    note = f"week(s) {weeks}: {t.height:,} trades / {n_mk} markets; {rule_txt}"
    return t.height, viol, note


# --------------------------------------------------------------------------------------------
# (e) gaps
# --------------------------------------------------------------------------------------------
def check_gaps(ctx: CheckContext) -> tuple[int, pl.DataFrame, str]:
    sides = _sides(ctx)
    vol = ctx.bars.group_by("market_ticker").agg(pl.col("volume").sum().alias("bar_volume"))
    game_vol = (
        sides.join(vol, on="market_ticker", how="left")
        .group_by("game_id")
        .agg(pl.col("bar_volume").sum().alias("game_volume"))
        .sort(["game_volume", "game_id"], descending=[True, False])
        .head(GAPS_TOP_N)
    )
    top = (
        sides.join(game_vol, on="game_id", how="inner")
        .join(ctx.markets.select("market_ticker", "close_ts_ns"), on="market_ticker", how="left")
        .join(vol, on="market_ticker", how="left")
    )
    # Expected minute-ends: the 60 bar end-times T with close - 60min < T <= close.
    last_end = (pl.col("close_ts_ns") // NS_PER_MIN) * NS_PER_MIN
    grid = (
        top.with_columns(pl.int_ranges(0, GAPS_WINDOW_MIN).alias("k"), last_end.alias("last_end"))
        .explode("k")
        .with_columns((pl.col("last_end") - pl.col("k") * NS_PER_MIN).alias("ts_ns"))
    )
    joined = grid.join(
        ctx.bars.select("market_ticker", "ts_ns", "volume"),
        on=["market_ticker", "ts_ns"],
        how="left",
    )
    per = (
        joined.group_by("game_id", "side", "market_ticker", "game_volume", "bar_volume")
        .agg(
            (pl.col("volume") == 0).sum().alias("zero_volume_min"),
            pl.col("volume").is_null().sum().alias("missing_bar_min"),
            pl.col("volume").sum().alias("volume_last_60m"),
            ns_to_iso("last_end").first().alias("last_minute_end_utc"),
        )
        .with_columns((pl.col("zero_volume_min") + pl.col("missing_bar_min")).alias("gap_min"))
        .sort(["game_volume", "game_id", "side"], descending=[True, False, True])
    )
    n_cells = per.height * GAPS_WINDOW_MIN
    zero, missing = int(per["zero_volume_min"].sum()), int(per["missing_bar_min"].sum())
    ctx.stats["gaps"] = {
        "n_games": game_vol.height,
        "n_markets": per.height,
        "n_cells": n_cells,
        "zero": zero,
        "missing": missing,
        "n_markets_with_gaps": int((per["gap_min"] > 0).sum()),
        "max_gap_market": per.sort("gap_min", descending=True).head(1).rows(named=True),
        "table": per,
    }
    bad = (
        per.filter(pl.col("gap_min") > 0)
        .sort("gap_min", descending=True)
        .select(
            "game_id",
            "side",
            "market_ticker",
            "zero_volume_min",
            "missing_bar_min",
            "volume_last_60m",
            "last_minute_end_utc",
        )
    )
    note = (
        f"top-{game_vol.height} games ({per.height} markets x {GAPS_WINDOW_MIN} min): "
        f"{zero} zero-volume + {missing} missing-bar minutes of {n_cells}"
    )
    return per.height, bad, note


# --------------------------------------------------------------------------------------------
# (f) volume_reconciliation
# --------------------------------------------------------------------------------------------
def _minute_end(ts: pl.Expr) -> pl.Expr:
    """Bar end-time containing ``ts``: bar T covers ``(T - 60s, T]`` (ceil to the minute)."""
    return ((ts + NS_PER_MIN - 1) // NS_PER_MIN) * NS_PER_MIN


def volume_minutes(ctx: CheckContext) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Per market-minute (within each market's bar window): trade count sum vs bar volume."""
    t = ctx.trades
    if ctx.trades_weeks and "week" in t.columns:
        t = t.filter(pl.col("week").is_in(ctx.trades_weeks))
    traded_markets = t["market_ticker"].unique().implode()
    bars = ctx.bars.filter(pl.col("market_ticker").is_in(traded_markets)).select(
        "market_ticker", "ts_ns", pl.col("volume").alias("bar_volume")
    )
    window = bars.group_by("market_ticker").agg(
        pl.col("ts_ns").min().alias("w_lo"), pl.col("ts_ns").max().alias("w_hi")
    )
    tm = t.with_columns(_minute_end(pl.col("ts_ns")).alias("ts_ns")).join(
        window, on="market_ticker", how="left"
    )
    inside = (pl.col("ts_ns") >= pl.col("w_lo")) & (pl.col("ts_ns") <= pl.col("w_hi"))
    outside = tm.filter(~inside.fill_null(False))
    n_outside = outside.height
    n_before = outside.filter(pl.col("ts_ns") < pl.col("w_lo")).height
    n_after = outside.filter(pl.col("ts_ns") > pl.col("w_hi")).height
    agg = (
        tm.filter(inside.fill_null(False))
        .group_by("market_ticker", "ts_ns")
        .agg(pl.col("count").sum().alias("trade_count"), pl.len().cast(pl.Int64).alias("n_trades"))
    )
    df = (
        bars.join(agg, on=["market_ticker", "ts_ns"], how="full", coalesce=True)
        .with_columns(
            pl.col("bar_volume").is_null().alias("no_bar"),
            pl.col("bar_volume").fill_null(0),
            pl.col("trade_count").fill_null(0),
            pl.col("n_trades").fill_null(0),
        )
        .with_columns((pl.col("trade_count") - pl.col("bar_volume")).alias("diff"))
        .with_columns(
            # |sum(round(c_i)) - round(sum c_i)| <= n/2 + 1/2 for half-even rounding.
            (pl.col("diff").abs() <= (pl.col("n_trades") + 1) // 2).alias("within_rounding")
        )
    )
    meta = {
        "n_trade_markets": int(t["market_ticker"].n_unique()),
        "n_trades": t.height,
        "n_trades_outside_bar_window": n_outside,
        "n_trades_before_first_bar": n_before,
        "n_trades_after_last_bar": n_after,
    }
    return df, meta


def raw_volume_reconciliation(
    root: Path, markets: set[str], weeks: list[int]
) -> dict[str, Any] | None:
    """Exact-decimal reconciliation on RAW ``count_fp`` vs ``volume_fp`` (no rounding)."""
    bars: dict[str, dict[int, Decimal]] = {}
    for path, parts in iter_done(root, "raw", "kalshi/bars", "bars.json"):
        if parts.get("market") in markets and int(parts["week"]) in weeks:
            bars[parts["market"]] = {
                int(c["end_period_ts"]): Decimal(c.get("volume_fp") or c.get("volume") or "0")
                for c in read_raw_json(path)
            }
    if not bars:
        return None
    n = exact = n_block = n_raw_trades = 0
    abs_diff: list[Decimal] = []
    for path, parts in iter_done(root, "raw", "kalshi/trades", "trades.json"):
        mkt = parts.get("market")
        if mkt not in bars or int(parts["week"]) not in weeks:
            continue
        b = bars[mkt]
        lo, hi = min(b), max(b)
        agg: dict[int, Decimal] = defaultdict(Decimal)
        for tr in read_raw_json(path):
            n_raw_trades += 1
            n_block += bool(tr.get("is_block_trade"))
            end = -(-iso_to_ns(tr["created_time"]) // NS_PER_MIN) * 60  # ceil -> epoch s
            if lo <= end <= hi:
                agg[end] += Decimal(tr.get("count_fp") or str(tr.get("count")))
        for end, v in b.items():
            d = abs(agg.get(end, Decimal(0)) - v)
            n += 1
            exact += d == 0
            abs_diff.append(d)
        extra = set(agg) - set(b)
        n += len(extra)
        abs_diff += [agg[e] for e in extra]
    abs_diff.sort()
    return {
        "n_minutes": n,
        "n_exact": exact,
        "pct_exact": _pct(exact, n),
        "max_abs_diff": str(abs_diff[-1]) if abs_diff else "0",
        "n_markets": len(bars),
        "n_raw_trades": n_raw_trades,
        "n_block_trades": n_block,
    }


def check_volume_reconciliation(ctx: CheckContext) -> tuple[int, pl.DataFrame, str]:
    df, meta = volume_minutes(ctx)
    n = df.height
    mism = df.filter(pl.col("diff") != 0)
    ad = df["diff"].abs()
    s: dict[str, Any] = {
        **meta,
        "n_minutes": n,
        "n_exact": n - mism.height,
        "pct_exact": _pct(n - mism.height, n),
        "median_abs_diff": float(ad.median() or 0),
        "mean_abs_diff": float(ad.mean() or 0),
        "max_abs_diff": int(ad.max() or 0),
        "n_mismatch_within_rounding": int(mism["within_rounding"].sum()),
        "n_no_bar": int(df["no_bar"].sum()),
        "n_bar_vol_no_trades": df.filter(
            (pl.col("n_trades") == 0) & (pl.col("bar_volume") > 0)
        ).height,
        "sum_trade_count": int(df["trade_count"].sum()),
        "sum_bar_volume": int(df["bar_volume"].sum()),
    }
    if ctx.raw_root is not None and meta["n_trade_markets"]:
        markets = set(ctx.trades["market_ticker"].unique().to_list())
        s["raw"] = raw_volume_reconciliation(ctx.raw_root, markets, ctx.trades_weeks)
    ctx.stats["volume_reconciliation"] = s
    examples = mism.sort(
        pl.col("diff").abs(), "market_ticker", "ts_ns", descending=[True, False, False]
    ).select(
        "market_ticker",
        ns_to_iso("ts_ns").alias("minute_end_utc"),
        "bar_volume",
        "trade_count",
        "n_trades",
        "diff",
        "within_rounding",
    )
    note = (
        f"{s['n_trade_markets']} markets, {n:,} market-minutes: exact {s['pct_exact']:.2f}%, "
        f"median |diff| {s['median_abs_diff']:g}, max |diff| {s['max_abs_diff']}"
    )
    if s.get("raw"):
        note += f"; raw-decimal exact {s['raw']['pct_exact']:.2f}%"
    return n, examples, note


CHECKS = [
    Check(
        "market_count",
        "error",
        "Every completed matched game has exactly 2 Kalshi markets (both game_map tickers "
        "present in clean/markets).",
        check_market_count,
    ),
    Check(
        "settlement",
        "error",
        "Decisive games: winner's market result 'yes' / settlement_value_e4 10000, loser 'no' / "
        "0. Ties must settle 'scalar' 5000/5000 (explained category, not counted).",
        check_settlement,
    ),
    Check(
        "pair_sum",
        "warn",
        "Per game-minute with a yes mid on both markets (bid/ask close mid, fallback close): "
        "|home_mid + away_mid - 1.0| > 0.05 is flagged. Examples sorted by |deviation|.",
        check_pair_sum,
    ),
    Check(
        "trade_sanity",
        "error",
        "Unique trade_id; 100 <= yes_price_e4 <= 9900; trade ts within the market's "
        "[open_ts, close_ts]; market exists in clean/markets.",
        check_trade_sanity,
    ),
    Check(
        "gaps",
        "warn",
        f"Top-{GAPS_TOP_N} games by total bar volume: minutes with zero volume (or no bar) in "
        f"the final {GAPS_WINDOW_MIN} minutes before close_time. Report-only.",
        check_gaps,
    ),
    Check(
        "volume_reconciliation",
        "warn",
        "Trades weeks: per market-minute, sum of clean trade count vs clean bar volume "
        "(trade at t belongs to the bar ending at ceil(t, 1 min)). Examples sorted by |diff|.",
        check_volume_reconciliation,
    ),
]


# --------------------------------------------------------------------------------------------
# Explanations (factual, computed from this run's numbers)
# --------------------------------------------------------------------------------------------
def _explain(r: CheckResult, s: dict[str, Any]) -> list[str]:
    if r.note.startswith("check raised"):
        return [f"The check itself errored ({r.note}); no data conclusion can be drawn."]
    if r.name == "market_count":
        return [
            f"{s['n_bad']} of {s['n_games']} matched completed games do not have exactly 2 "
            "markets in clean/markets (see examples); match should have quarantined them."
        ]
    if r.name == "settlement":
        return [
            f"{s['n_bad_decisive']} of {s['n_decisive']} decisive games settled against the "
            "nflverse final score (see examples); compare result/settlement per market."
        ]
    if r.name == "pair_sum":
        nf = s["n_flagged"]
        lines = [
            f"{nf:,} of {s['n_minutes']:,} game-minutes ({s['pct_flagged']:.4f}%) have "
            f"|home_mid + away_mid - 1| > 0.05, in {s['n_games_flagged']} of {s['n_games']} "
            f"games (median |sum - 1| over all game-minutes: "
            f"{s['abs_dev_median_all_e4'] / PRICE_SCALE:.4f})."
            + (
                " The two YES legs stay within 5c of summing to 1 in all but a handful of minutes."
                if s["pct_flagged"] < 0.01
                else ""
            )
        ]
        if nf:
            lines.append(
                f"Flagged minutes: {s['n_in_game']}/{nf} after kickoff, "
                f"{s['n_wide_or_one_sided']}/{nf} with a >= 10c spread or one-sided book on a "
                f"leg, {s['n_untraded_leg']}/{nf} with a leg that did not trade that minute "
                f"(smallest leg volume among flagged minutes: {s['min_leg_volume']:,}), "
                f"{s['n_over']}/{nf} summing above 1"
                + (
                    "; so these are NOT thin/stale minutes - they are isolated in-game minutes "
                    "on heavily traded legs."
                    if s["n_untraded_leg"] == 0 and s["n_in_game"] == nf
                    else "."
                )
            )
        return lines
    if r.name == "trade_sanity":
        lines = [
            f"Violations by rule over {s['n_trades']:,} trades in {s['n_markets']} markets: "
            + ", ".join(f"{k}={v}" for k, v in s["by_rule"].items())
            + "."
        ]
        if s.get("late_n"):
            ln = s["late_n"]
            lines.append(
                f"All {ln:,} ts_after_close trades ({_pct(ln, s['n_trades']):.2f}% of trades, "
                f"{s['late_contracts']:,} contracts, {s['late_markets']} of "
                f"{s['late_trades_markets_total']} markets) are at most {s['late_max_s']:.1f}s "
                f"after close_time, and {s['late_at_settled_price']:,} of them trade at the "
                "settled side's extreme (99c on the market that settled yes, 1c on the one that "
                "settled no). The data alone cannot say whether close_time precedes the actual "
                "trading halt, so the rule is left strict (no grace window)."
                if s["late_at_settled_price"] == ln
                else f"All {ln:,} ts_after_close trades ({_pct(ln, s['n_trades']):.2f}% of "
                f"trades, {s['late_markets']} of {s['late_trades_markets_total']} markets) are at "
                f"most {s['late_max_s']:.1f}s after close_time; {s['late_at_settled_price']:,} "
                "trade at the settled side's extreme (99c on the yes-settled market, 1c on the "
                "no-settled one), the rest are: "
                + "; ".join(
                    f"{o['market_ticker']} (settled {o['result']}) {o['n']} trades at "
                    f"{o['p_lo'] / 100:.0f}-{o['p_hi'] / 100:.0f}c within {o['max_s']:.1f}s"
                    for o in s["late_other"]
                )
                + ". The data alone cannot say whether close_time precedes the actual trading "
                "halt, so the rule is left strict (no grace window)."
            )
        return lines
    if r.name == "gaps":
        mx = s["max_gap_market"][0] if s["max_gap_market"] else None
        line = (
            f"{s['zero']} zero-volume and {s['missing']} missing-bar minutes out of "
            f"{s['n_cells']} market-minutes ({_pct(s['zero'] + s['missing'], s['n_cells']):.1f}%)"
            f" across {s['n_markets_with_gaps']} of {s['n_markets']} markets"
        )
        if mx:
            line += (
                f"; worst {mx['market_ticker']} ({mx['zero_volume_min']} zero + "
                f"{mx['missing_bar_min']} missing)"
            )
        return [
            line + ". Report-only: these are the most liquid games, so gaps here mark "
            "quiet minutes, not missing data, unless missing-bar minutes appear."
        ]
    if r.name == "volume_reconciliation":
        nm = s["n_minutes"] - s["n_exact"]
        lines = [
            f"Clean layer: {s['pct_exact']:.2f}% of {s['n_minutes']:,} market-minutes match "
            f"exactly (median |diff| {s['median_abs_diff']:g}, max {s['max_abs_diff']}); "
            f"{s['n_mismatch_within_rounding']:,} of the {nm:,} mismatches are within the "
            "per-trade rounding bound (|diff| <= ceil(n_trades/2))."
        ]
        raw = s.get("raw")
        if raw:
            lines.append(
                f"On the RAW decimal strings the same comparison matches "
                f"{raw['n_exact']:,} of {raw['n_minutes']:,} minutes ({raw['pct_exact']:.2f}%, "
                f"max |diff| {raw['max_abs_diff']}) across {raw['n_markets']} markets"
                + (
                    ": every bar's volume_fp equals the sum of its trades' count_fp exactly "
                    "(each contract counted once, not per side; "
                    f"{raw['n_block_trades']:,} of {raw['n_raw_trades']:,} raw trades are block "
                    "trades). Every clean-layer mismatch therefore comes from `clean` rounding "
                    "each fractional count_fp (e.g. 6.32 -> 6) to an integer before summing."
                    if raw["n_exact"] == raw["n_minutes"]
                    else "; the remaining raw mismatches are genuine source disagreement."
                )
            )
        if s["n_trades_outside_bar_window"]:
            lines.append(
                f"Excluded (no bar to compare against): {s['n_trades_before_first_bar']:,} "
                "trades before each market's first ingested bar (bars cover only the final 60h) "
                f"and {s['n_trades_after_last_bar']:,} after its last bar (bars end at the last "
                "full minute before close_time; see trade_sanity for the post-close trades)."
            )
        return lines
    return [r.note]


def _explain_ties(s: dict[str, Any]) -> list[str]:
    out = []
    for t in s.get("ties", []):
        out.append(
            f"**Tie game {t['game_id']}** ({t['home_score']}-{t['away_score']}): both markets "
            f"settled result `{t['home_result']}`/`{t['away_result']}` at "
            f"{t['home_settlement_value_e4']}/{t['away_settlement_value_e4']} e4 - "
            + (
                "a 50/50 split, which is how Kalshi settles a tie. Counted as an explained "
                "category, not a settlement failure; it has no winner for calibration."
                if t["ok"]
                else "NOT the expected scalar 5000/5000, so it is reported as a failure."
            )
        )
    return out


# --------------------------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------------------------
def _quarantine_counts(root: Path, layer_dataset: list[str]) -> pl.DataFrame:
    rows = []
    for ds in layer_dataset:
        q = read_parquet_dataset(
            root, "quarantine", ds, f"{ds}.parquet", partition_types=PART_TYPES
        )
        if q is not None and q.height:
            for reason, n in Counter(q["reason"].to_list()).most_common():
                rows.append((ds, reason, n))
    return pl.DataFrame(
        rows, schema={"dataset": pl.String, "reason": pl.String, "rows": pl.Int64}, orient="row"
    )


def _weeks_txt(weeks: list[int]) -> str:
    if not weeks:
        return "none"
    ws = sorted(set(weeks))
    if ws == list(range(ws[0], ws[-1] + 1)) and len(ws) > 1:
        return f"{ws[0]}-{ws[-1]}"
    return ",".join(map(str, ws))


def render_report(
    ctx: CheckContext,
    results: list[CheckResult],
    *,
    game_map_quarantine: pl.DataFrame,
    reasons: tuple[str, ...],
    clean_quarantine: pl.DataFrame,
    run_ts: datetime,
) -> str:
    gm = ctx.game_map
    n_events = gm.height + game_map_quarantine.height
    weeks = sorted(ctx.markets["week"].unique().to_list())
    seasons = sorted(ctx.markets["season"].unique().to_list())
    t_weeks = sorted(ctx.trades["week"].unique().to_list()) if ctx.trades.height else []
    out = [
        "# OddsBook Lake - data-quality report",
        "",
        f"- **Run:** {run_ts.strftime('%Y-%m-%d %H:%M:%S')} UTC",
        f"- **Data window:** season {', '.join(map(str, seasons))}, weeks {_weeks_txt(weeks)} "
        f"(trades: week {_weeks_txt(t_weeks)})",
        f"- **Games:** {matched_games(ctx).height} completed matched games "
        f"({ctx.games.filter(pl.col('week').is_in(weeks) & (pl.col('game_type') == 'REG')).height}"
        " REG games in those weeks in nflverse)",
        f"- **Markets:** {ctx.markets.height:,}  |  **Minute bars:** {ctx.bars.height:,}  |  "
        f"**Trades:** {ctx.trades.height:,} ({ctx.trades['market_ticker'].n_unique()} markets)",
        "",
        "## Matching (Kalshi event -> nflverse game)",
        "",
        f"- Events: {n_events}; matched: {gm.height}; quarantined: {game_map_quarantine.height}; "
        f"match rate: {_pct(gm.height, n_events):.2f}%",
        "- match_method: "
        + ", ".join(f"{k}={v}" for k, v in Counter(gm["match_method"].to_list()).most_common()),
        "",
        "| Quarantine reason (game_map) | Events |",
        "| --- | ---: |",
    ]
    qr = Counter(game_map_quarantine["reason"].to_list()) if game_map_quarantine.height else {}
    out += [f"| {r} | {qr.get(r, 0)} |" for r in reasons]
    out += [f"| {r} | {n} |" for r, n in qr.items() if r not in reasons]
    out += ["", "Clean-layer quarantine (rows that could not be typed / duplicates):", ""]
    if clean_quarantine.height:
        out += ["| Dataset | Reason | Rows |", "| --- | --- | ---: |"]
        out += [f"| {d} | {r} | {n:,} |" for d, r, n in clean_quarantine.iter_rows()]
    else:
        out.append("- none (0 rows quarantined in markets, minute_bars, trades, games)")
    out += ["", render_markdown(results, "Checks", n_examples=N_EXAMPLES, level=2).rstrip()]
    out += ["", "## Explanations", ""]
    for r in results:
        if r.passed:
            continue
        status = "WARN" if r.severity == "warn" else "FAIL"
        for i, line in enumerate(_explain(r, ctx.stats.get(r.name, {}))):
            out.append(f"- **{r.name} ({status}):** {line}" if i == 0 else f"  {line}")
    out += [f"- {line}" for line in _explain_ties(ctx.stats.get("settlement", {}))]
    if all(r.passed for r in results) and not ctx.stats.get("settlement", {}).get("ties"):
        out.append("- Nothing to explain: every check passed.")
    return "\n".join(out) + "\n"


# --------------------------------------------------------------------------------------------
# CLI driver
# --------------------------------------------------------------------------------------------
def load_context(cfg: dict[str, Any]) -> tuple[CheckContext, pl.DataFrame]:
    from oddsbook.clean.tables import SCHEMAS
    from oddsbook.config import lake_root
    from oddsbook.matching.game_map import (
        GAME_MAP_QUARANTINE_SCHEMA,
        GAME_MAP_SCHEMA,
    )

    root = lake_root(cfg)

    def load(layer: str, ds: str, schema: dict[str, Any]) -> pl.DataFrame:
        df = read_parquet_dataset(root, layer, ds, f"{ds}.parquet", partition_types=PART_TYPES)
        return df if df is not None else pl.DataFrame(schema={**schema, **PART_TYPES})

    ctx = CheckContext(
        games=load("clean", "games", SCHEMAS["games"]),
        markets=load("clean", "markets", SCHEMAS["markets"]),
        bars=load("clean", "minute_bars", SCHEMAS["minute_bars"]),
        trades=load("clean", "trades", SCHEMAS["trades"]),
        game_map=load("final", "game_map", GAME_MAP_SCHEMA),
        trades_weeks=[int(w) for w in cfg.get("trades_weeks", [])],
        raw_root=root,
    )
    return ctx, load("quarantine", "game_map", GAME_MAP_QUARANTINE_SCHEMA)


def run_check(cfg: dict[str, Any], out_path: str | Path = "reports/dq_report.md") -> int:
    from oddsbook.config import lake_root, resolve
    from oddsbook.matching.game_map import REASONS

    run_ts = datetime.now(UTC)
    ctx, gm_q = load_context(cfg)
    if ctx.markets.height == 0 or ctx.game_map.height == 0:
        print("oddsbook check: clean/markets or final/game_map is empty; run clean + match first.")
        return 1
    if ctx.trades.height == 0:
        print("oddsbook check: WARNING clean/trades is empty; trade checks run on 0 rows.")
    results = run_checks(CHECKS, ctx)
    report = render_report(
        ctx,
        results,
        game_map_quarantine=gm_q,
        reasons=REASONS,
        clean_quarantine=_quarantine_counts(
            lake_root(cfg), ["markets", "minute_bars", "trades", "games"]
        ),
        run_ts=run_ts,
    )
    path = resolve(cfg, out_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".md.tmp")
    tmp.write_text(report, encoding="utf-8")
    tmp.replace(path)
    stats_path = path.with_suffix(".stats.json")
    stats = {
        k: {kk: vv for kk, vv in v.items() if not isinstance(vv, pl.DataFrame)}
        for k, v in ctx.stats.items()
    }
    stats_path.write_text(json.dumps(stats, indent=2, default=str), encoding="utf-8")
    for r in results:
        status = "PASS" if r.passed else ("WARN" if r.severity == "warn" else "FAIL")
        print(
            f"  {status:<4} {r.name:<22} checked={r.n_checked:<10,} "
            f"failed={r.n_failed:<8,} {r.note}"
        )
    print(f"wrote {path}")
    return 1 if has_errors(results) else 0
