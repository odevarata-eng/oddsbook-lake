"""``oddsbook report``: per-game Kalshi vs Vegas home-win probabilities + calibration report.

Outputs (one run writes all of them):

* ``data/final/game_probs`` - one row per matched, completed, decisive game. Ties have no
  winner, so they go to ``data/quarantine/game_probs`` (reason ``TIE_NO_WINNER``); rows in =
  final + quarantine.
* ``reports/calibration_report.md`` + ``reports/figures/reliability.png``.
* ``reports/demo_report.html`` - self-contained (inline CSS + inline SVG, no external assets).

Kalshi probability at horizon ``h`` (as-of join, NO look-ahead): the last minute bar of the
market whose end time ``ts_ns`` is ``<= kickoff_ts_ns - h``. A bar ending at ``T`` covers
``(T - 60s, T]``, so every price in it is known at the cutoff. The bar's value is the YES
bid/ask close mid when both are present, else the last trade ``close``; bars with neither are
skipped (the as-of then lands on an earlier bar, and the age shows up in the stale flag).
``raw`` = the home market's value; normalized = ``home / (home + away)`` with the away market's
as-of value at the same cutoff. Stale = the bar is more than 30 minutes older than the cutoff
(or there is no bar at all).

Prices stay integer ``_e4`` (``mid2_e4`` = 2 x mid, so the half-cent mid stays exact) until the
final division into a probability.
"""

from __future__ import annotations

import html
import io
import logging
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import polars as pl

from lakekit.conventions import NS_PER_S, PRICE_SCALE
from oddsbook.devig import devig_moneylines

log = logging.getLogger(__name__)

ET = ZoneInfo("America/New_York")
NS_PER_MIN = 60 * NS_PER_S
NS_PER_H = 60 * NS_PER_MIN

HORIZONS: dict[str, int] = {"24h": 24 * NS_PER_H, "1h": NS_PER_H, "5m": 5 * NS_PER_MIN}
HEADLINE_HORIZON = "1h"
STALE_NS = 30 * NS_PER_MIN
DISAGREE_PP = 5.0
N_BUCKETS = 10
LOG_LOSS_EPS = 1e-15

VEGAS_METHODS = {"mult": "multiplicative", "power": "power", "shin": "shin"}
HEADLINE_VEGAS = "vegas_home_p_mult"
HEADLINE_KALSHI = f"kalshi_home_p_{HEADLINE_HORIZON}"

TIE_NO_WINNER = "TIE_NO_WINNER"
QUARANTINE_SCHEMA: dict[str, Any] = {
    "game_id": pl.String,
    "event_ticker": pl.String,
    "reason": pl.String,
    "detail": pl.String,
    "ingested_at_ns": pl.Int64,
}

# Chart colours: validated default palette slots 1 (blue) and 2 (orange) + text/grid inks.
C_KALSHI, C_VEGAS = "#257de0", "#f47230"
C_TEXT, C_TEXT2, C_GRID, C_REF = "#191919", "#666666", "#e6e6e6", "#9c9c9c"

SUMMARY_HEADING = "## Summary for a trader"
SUMMARY_PLACEHOLDER = (
    "[TO FILL] Sentence 1: headline - is Kalshi 1h-before-kickoff better or worse calibrated "
    "than the Vegas closing line?\n\n"
    "[TO FILL] Sentence 2: how big and how frequent are the Kalshi-Vegas gaps?\n\n"
    "[TO FILL] Sentence 3: what that means for a trader (and the n=207 caveat)."
)


# --------------------------------------------------------------------------------------------
# Kalshi as-of probabilities
# --------------------------------------------------------------------------------------------
def bar_values(bars: pl.DataFrame) -> pl.DataFrame:
    """Minute bars -> ``market_ticker, ts_ns, mid2_e4, value_src`` (bars without a value dropped).

    ``mid2_e4`` = ``yes_bid_close_e4 + yes_ask_close_e4`` when both are present, else
    ``2 * close_e4``; i.e. twice the price, kept integer.
    """
    bid, ask, close = (pl.col(c) for c in ("yes_bid_close_e4", "yes_ask_close_e4", "close_e4"))
    both = bid.is_not_null() & ask.is_not_null()
    return (
        bars.select(
            "market_ticker",
            "ts_ns",
            pl.when(both).then(bid + ask).otherwise(2 * close).alias("mid2_e4"),
            pl.when(both)
            .then(pl.lit("mid"))
            .when(close.is_not_null())
            .then(pl.lit("close"))
            .alias("value_src"),
        )
        .filter(pl.col("mid2_e4").is_not_null())
        .sort("market_ticker", "ts_ns")
    )


def asof_lookup(values: pl.DataFrame, queries: pl.DataFrame) -> pl.DataFrame:
    """For each query row (``market_ticker``, ``cutoff_ns``) attach the LAST value bar with
    ``ts_ns <= cutoff_ns`` as ``bar_ts_ns``/``mid2_e4`` (null if none). Query order is kept.

    A bar after the cutoff is never returned (asserted, not just assumed).
    """
    q = queries.with_row_index("_q").sort("cutoff_ns")
    v = values.select(
        "market_ticker", pl.col("ts_ns").alias("bar_ts_ns"), "mid2_e4", "value_src"
    ).sort("bar_ts_ns")
    out = q.join_asof(
        v,
        left_on="cutoff_ns",
        right_on="bar_ts_ns",
        by="market_ticker",
        strategy="backward",
        check_sortedness=False,  # both sides are sorted on the key above; `by` hides it
    ).sort("_q")
    look_ahead = out.filter(pl.col("bar_ts_ns") > pl.col("cutoff_ns")).height
    if look_ahead:
        raise AssertionError(f"as-of join returned {look_ahead} bar(s) after the cutoff")
    return out.drop("_q")


def kalshi_probs(
    games: pl.DataFrame, values: pl.DataFrame, horizons: dict[str, int] = HORIZONS
) -> pl.DataFrame:
    """``games`` (game_id, kickoff_ts_ns, home/away_market_ticker) -> per-horizon Kalshi columns.

    Per horizon ``h``: ``kalshi_home_p_{h}`` (pair-normalized), ``kalshi_home_p_raw_{h}``,
    ``kalshi_away_p_raw_{h}``, ``kalshi_{home,away}_bar_ts_ns_{h}``,
    ``kalshi_{home,away}_stale_{h}``.
    """
    out = games.select("game_id")
    for h, offset in horizons.items():
        sides = []
        for side in ("home", "away"):
            q = games.select(
                "game_id",
                pl.col(f"{side}_market_ticker").alias("market_ticker"),
                (pl.col("kickoff_ts_ns") - offset).alias("cutoff_ns"),
            )
            r = asof_lookup(values, q)
            stale = (pl.col("cutoff_ns") - pl.col("bar_ts_ns") > STALE_NS).fill_null(True)
            sides.append(
                r.select(
                    "game_id",
                    pl.col("mid2_e4").alias(f"{side}_mid2"),
                    pl.col("bar_ts_ns").alias(f"kalshi_{side}_bar_ts_ns_{h}"),
                    stale.alias(f"kalshi_{side}_stale_{h}"),
                )
            )
        both = sides[0].join(sides[1], on="game_id", how="left")
        pair = pl.col("home_mid2") + pl.col("away_mid2")
        both = both.with_columns(
            pl.when(pair > 0)
            .then(pl.col("home_mid2") / pair)
            .otherwise(None)
            .alias(f"kalshi_home_p_{h}"),
            (pl.col("home_mid2") / (2 * PRICE_SCALE)).alias(f"kalshi_home_p_raw_{h}"),
            (pl.col("away_mid2") / (2 * PRICE_SCALE)).alias(f"kalshi_away_p_raw_{h}"),
        ).drop("home_mid2", "away_mid2")
        out = out.join(both, on="game_id", how="left")
    return out


def vegas_probs(games: pl.DataFrame) -> pl.DataFrame:
    """De-vigged home-win probability from the nflverse moneylines, all three methods."""
    home = games["home_moneyline"].cast(pl.Float64).to_numpy()
    away = games["away_moneyline"].cast(pl.Float64).to_numpy()
    cols = {"game_id": games["game_id"]}
    for short, method in VEGAS_METHODS.items():
        cols[f"vegas_home_p_{short}"] = devig_moneylines(home, away, method)[0]
    return pl.DataFrame(cols).fill_nan(None)


@dataclass
class GameProbs:
    probs: pl.DataFrame  # final/game_probs (+ season, week)
    quarantine: pl.DataFrame  # QUARANTINE_SCHEMA + season, week
    rows_in: int


def build_game_probs(games: pl.DataFrame, game_map: pl.DataFrame, bars: pl.DataFrame) -> GameProbs:
    """Matched + completed games -> decisive rows (final) and ties (quarantine)."""
    g = games.select(
        "game_id",
        "season",
        "week",
        "kickoff_ts_ns",
        "away_team",
        "home_team",
        "away_score",
        "home_score",
        "home_win",
        "home_moneyline",
        "away_moneyline",
        pl.col("ingested_at_ns").alias("_g_ing"),
    )
    gm = game_map.select(
        "event_ticker",
        "game_id",
        "home_market_ticker",
        "away_market_ticker",
        pl.col("ingested_at_ns").alias("_m_ing"),
    )
    mg = (
        gm.join(g, on="game_id", how="inner")
        .filter(pl.col("home_score").is_not_null() & pl.col("away_score").is_not_null())
        .with_columns(pl.max_horizontal("_g_ing", "_m_ing").alias("ingested_at_ns"))
        .drop("_g_ing", "_m_ing")
    )
    tie = pl.col("home_score") == pl.col("away_score")
    quarantine = mg.filter(tie).select(
        "game_id",
        "event_ticker",
        pl.lit(TIE_NO_WINNER).alias("reason"),
        pl.format(
            "tie {}-{}: no winner to score a forecast against", "home_score", "away_score"
        ).alias("detail"),
        "ingested_at_ns",
        "season",
        "week",
    )
    dec = mg.filter(~tie)
    kal = kalshi_probs(dec, bar_values(bars))
    veg = vegas_probs(dec)
    probs = (
        dec.join(kal, on="game_id", how="left")
        .join(veg, on="game_id", how="left")
        .sort("kickoff_ts_ns", "game_id")
    )
    lead = [
        "game_id",
        "season",
        "week",
        "kickoff_ts_ns",
        "home_team",
        "away_team",
        "home_score",
        "away_score",
        "home_win",
        "event_ticker",
        "home_market_ticker",
        "away_market_ticker",
        "home_moneyline",
        "away_moneyline",
    ]
    kcols = [
        f"kalshi_{k}_{h}"
        for h in HORIZONS
        for k in (
            "home_p",
            "home_p_raw",
            "away_p_raw",
            "home_stale",
            "away_stale",
            "home_bar_ts_ns",
            "away_bar_ts_ns",
        )
    ]
    vcols = [f"vegas_home_p_{m}" for m in VEGAS_METHODS]
    probs = probs.select(*lead, *kcols, *vcols, "ingested_at_ns")
    return GameProbs(probs=probs, quarantine=quarantine, rows_in=mg.height)


# --------------------------------------------------------------------------------------------
# Scoring
# --------------------------------------------------------------------------------------------
def brier_score(p: Any, y: Any) -> float:
    p, y = np.asarray(p, dtype=np.float64), np.asarray(y, dtype=np.float64)
    return float(np.mean((p - y) ** 2))


def log_loss(p: Any, y: Any, eps: float = LOG_LOSS_EPS) -> float:
    p = np.clip(np.asarray(p, dtype=np.float64), eps, 1.0 - eps)
    y = np.asarray(y, dtype=np.float64)
    return float(-np.mean(y * np.log(p) + (1.0 - y) * np.log(1.0 - p)))


@dataclass(frozen=True)
class Source:
    label: str
    column: str
    horizon: str


SOURCES: tuple[Source, ...] = (
    *(
        Source("Kalshi, pair-normalized", f"kalshi_home_p_{h}", f"{h} before kickoff")
        for h in HORIZONS
    ),
    *(
        Source("Kalshi, raw home YES", f"kalshi_home_p_raw_{h}", f"{h} before kickoff")
        for h in HORIZONS
    ),
    Source("Vegas, multiplicative devig", "vegas_home_p_mult", "closing line"),
    Source("Vegas, power devig", "vegas_home_p_power", "closing line"),
    Source("Vegas, Shin devig", "vegas_home_p_shin", "closing line"),
)


def score(df: pd.DataFrame, column: str) -> tuple[int, float, float]:
    """``(n, brier, log_loss)`` of ``df[column]`` vs ``home_win`` over rows with a forecast."""
    d = df[[column, "home_win"]].dropna()
    if d.empty:
        return 0, float("nan"), float("nan")
    p, y = d[column].to_numpy(float), d["home_win"].to_numpy(float)
    return len(d), brier_score(p, y), log_loss(p, y)


def metrics_table(df: pd.DataFrame, sources: Sequence[Source] = SOURCES) -> pd.DataFrame:
    rows = [(s.label, s.horizon, *score(df, s.column)) for s in sources]
    n = int(df["home_win"].notna().sum())
    rows.append(("Coin flip (always 50%)", "reference", n, 0.25, float(np.log(2.0))))
    return pd.DataFrame(rows, columns=["source", "horizon", "n", "brier", "log_loss"])


def reliability_table(df: pd.DataFrame, column: str, n_buckets: int = N_BUCKETS) -> pd.DataFrame:
    """Equal-width probability buckets: n, mean predicted, empirical home-win rate."""
    d = df[[column, "home_win"]].dropna()
    p = d[column].to_numpy(float)
    idx = np.clip(np.floor(p * n_buckets).astype(int), 0, n_buckets - 1)
    rows = []
    for b in range(n_buckets):
        m = idx == b
        k = int(m.sum())
        rows.append(
            (
                b,
                f"{b / n_buckets:.1f}-{(b + 1) / n_buckets:.1f}",
                k,
                float(p[m].mean()) if k else float("nan"),
                float(d["home_win"].to_numpy(float)[m].mean()) if k else float("nan"),
            )
        )
    return pd.DataFrame(rows, columns=["bucket", "range", "n", "mean_pred", "emp_rate"])


def matchup(row: Any) -> str:
    return f"{row['away_team']} at {row['home_team']}"


def result_text(row: Any) -> str:
    hs, as_ = int(row["home_score"]), int(row["away_score"])
    if hs > as_:
        return f"{row['home_team']} won {hs}-{as_}"
    return f"{row['away_team']} won {as_}-{hs}"


def disagreements(
    df: pd.DataFrame, kalshi: str = HEADLINE_KALSHI, vegas: str = HEADLINE_VEGAS
) -> pd.DataFrame:
    """Games with both forecasts, sorted by |Kalshi - Vegas| desc; ``diff_pp`` signed."""
    d = df.dropna(subset=[kalshi, vegas]).copy()
    d["kalshi"] = d[kalshi]
    d["vegas"] = d[vegas]
    d["diff_pp"] = 100.0 * (d["kalshi"] - d["vegas"])
    d["abs_pp"] = d["diff_pp"].abs()
    y = d["home_win"].astype(float)
    d["closer"] = np.where(
        (d["kalshi"] - y).abs() < (d["vegas"] - y).abs(),
        "Kalshi",
        np.where((d["kalshi"] - y).abs() > (d["vegas"] - y).abs(), "Vegas", "tie"),
    )
    d["matchup"] = d.apply(matchup, axis=1)
    d["result"] = d.apply(result_text, axis=1)
    return d.sort_values(["abs_pp", "game_id"], ascending=[False, True]).reset_index(drop=True)


def disagreement_stats(dis: pd.DataFrame) -> dict[str, Any]:
    a = dis["abs_pp"]
    return {
        "n": len(dis),
        "mean_abs_pp": float(a.mean()) if len(a) else float("nan"),
        "median_abs_pp": float(a.median()) if len(a) else float("nan"),
        "n_over": int((a > DISAGREE_PP).sum()),
    }


# --------------------------------------------------------------------------------------------
# Charts (matplotlib; Agg backend, no display needed)
# --------------------------------------------------------------------------------------------
def _plt() -> Any:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    plt.rcParams.update(
        {
            "font.family": "DejaVu Sans",
            "font.size": 10,
            "text.color": C_TEXT,
            "axes.labelcolor": C_TEXT2,
            "axes.edgecolor": C_GRID,
            "xtick.color": C_TEXT2,
            "ytick.color": C_TEXT2,
            "svg.fonttype": "none",  # real <text>, not glyph paths: smaller + selectable
            "svg.hashsalt": "oddsbook",  # deterministic element ids
        }
    )
    return plt


def _style_axes(ax: Any) -> None:
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    ax.grid(True, color=C_GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    ax.tick_params(length=0)


def reliability_figure(rel_kalshi: pd.DataFrame, rel_vegas: pd.DataFrame, n: int) -> Any:
    """Reliability curves (bucket mean predicted vs empirical home-win rate) + diagonal."""
    plt = _plt()
    fig, ax = plt.subplots(figsize=(6.4, 6.0))
    ax.plot(
        [0, 1],
        [0, 1],
        linestyle=(0, (4, 3)),
        color=C_REF,
        linewidth=1.2,
        label="Perfectly calibrated",
    )
    for rel, color, label, marker in (
        (rel_kalshi, C_KALSHI, "Kalshi, 1h before kickoff", "o"),
        (rel_vegas, C_VEGAS, "Vegas closing line (multiplicative)", "s"),
    ):
        r = rel[rel["n"] > 0]
        ax.plot(
            r["mean_pred"],
            r["emp_rate"],
            color=color,
            linewidth=2,
            marker=marker,
            markersize=7,
            markeredgecolor="white",
            markeredgewidth=1.2,
            label=label,
        )
    ax.set_xlim(0, 1)
    ax.set_ylim(0, 1)
    ax.set_xticks(np.linspace(0, 1, 6))
    ax.set_yticks(np.linspace(0, 1, 6))
    ax.xaxis.set_major_formatter(lambda v, _: f"{v:.0%}")
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:.0%}")
    ax.set_xlabel("Forecast chance the home team wins (bucket average)")
    ax.set_ylabel("How often the home team actually won")
    ax.set_title(
        f"Do the forecasts mean what they say?\n{n} decisive games, grouped into 10 buckets",
        loc="left",
        fontsize=11,
        color=C_TEXT,
    )
    _style_axes(ax)
    leg = ax.legend(loc="upper left", frameon=False, fontsize=9)
    for t in leg.get_texts():
        t.set_color(C_TEXT)
    fig.tight_layout()
    return fig


def price_path(bars: pl.DataFrame, home_ticker: str, away_ticker: str) -> pl.DataFrame:
    """Per bar of the home market: ``ts_ns``, ``home_p`` (pair-normalized mid where the away
    market has a value that minute, else the home market's own value) and ``normalized``."""
    v = bar_values(bars.filter(pl.col("market_ticker").is_in([home_ticker, away_ticker])))
    h = v.filter(pl.col("market_ticker") == home_ticker).select(
        "ts_ns", pl.col("mid2_e4").alias("h")
    )
    a = v.filter(pl.col("market_ticker") == away_ticker).select(
        "ts_ns", pl.col("mid2_e4").alias("a")
    )
    j = h.join(a, on="ts_ns", how="left").sort("ts_ns")
    norm = pl.col("a").is_not_null() & ((pl.col("h") + pl.col("a")) > 0)
    return j.select(
        "ts_ns",
        pl.when(norm)
        .then(pl.col("h") / (pl.col("h") + pl.col("a")))
        .otherwise(pl.col("h") / (2 * PRICE_SCALE))
        .alias("home_p"),
        norm.alias("normalized"),
    )


def _et(ns: int) -> datetime:
    return datetime.fromtimestamp(ns / NS_PER_S, tz=UTC).astimezone(ET)


def kickoff_text(ns: int) -> str:
    t = _et(ns)
    return f"{t:%a %b} {t.day}, {t.year}, kickoff {t:%I:%M %p}".replace(" 0", " ") + " ET"


def price_path_figure(
    path: pl.DataFrame,
    *,
    home_team: str,
    away_team: str,
    kickoff_ts_ns: int,
    vegas_home_p: float | None,
    week: int | None = None,
    marker: tuple[int, float, str] | None = None,
    result: str | None = None,
) -> Any:
    """Matplotlib figure of the home team's Kalshi implied probability over time.

    ``path`` comes from :func:`price_path`. ``marker`` = ``(ts_ns, prob, label)`` for the
    as-of value used in the report. Reusable from the Streamlit app (``st.pyplot``).
    """
    plt = _plt()
    x = (path["ts_ns"].to_numpy() - kickoff_ts_ns) / NS_PER_H
    y = path["home_p"].to_numpy() * 100.0
    fig, ax = plt.subplots(figsize=(9.0, 4.6))
    ax.plot(x, y, color=C_KALSHI, linewidth=1.6, label=f"Kalshi: chance {home_team} wins")
    if vegas_home_p is not None and np.isfinite(vegas_home_p):
        vy = vegas_home_p * 100.0
        ax.axhline(
            vy,
            color=C_VEGAS,
            linewidth=2,
            linestyle=(0, (6, 3)),
            label=f"Vegas closing line: {vy:.1f}%",
        )
    if len(x) and x.max() > 0:
        ax.axvspan(0.0, float(x.max()), color="#f2f2f2", linewidth=0, label="Game in progress")
    ax.axvline(0.0, color=C_TEXT2, linewidth=1.2)
    ax.text(0.0, 101, " kickoff", color=C_TEXT2, fontsize=9, ha="left", va="bottom")
    if marker is not None:
        mx, mp, mlabel = marker
        px = (mx - kickoff_ts_ns) / NS_PER_H
        ax.plot(
            [px],
            [mp * 100.0],
            marker="o",
            markersize=8,
            color=C_KALSHI,
            markeredgecolor="white",
            markeredgewidth=1.5,
            linestyle="none",
            zorder=5,
        )
        below = vegas_home_p is not None and mp <= vegas_home_p  # keep clear of the Vegas line
        ax.annotate(
            f"{mlabel}: {mp * 100:.1f}%",
            (px, mp * 100.0),
            textcoords="offset points",
            xytext=(-8, -16 if below else 10),
            ha="right",
            fontsize=9,
            color=C_TEXT,
        )
    ax.set_ylim(0, 100)
    ax.set_xlim(float(x.min()) if len(x) else -60, float(x.max()) if len(x) else 4)
    ax.yaxis.set_major_formatter(lambda v, _: f"{v:.0f}%")
    ax.xaxis.set_major_formatter(lambda v, _: "kickoff" if v == 0 else f"{v:+.0f}h")
    ax.set_xlabel("Hours relative to kickoff (negative = before the game)")
    ax.set_ylabel(f"Chance {home_team} wins")
    wk = f"Week {week}, " if week is not None else ""
    title = f"{away_team} at {home_team} - {wk}{kickoff_text(kickoff_ts_ns)}"
    if result:
        title += f"  (result: {result})"
    ax.set_title(title, loc="left", fontsize=11, color=C_TEXT)
    _style_axes(ax)
    leg = ax.legend(loc="lower left", frameon=False, fontsize=9)
    for t in leg.get_texts():
        t.set_color(C_TEXT)
    fig.tight_layout()
    return fig


def price_path_svg(path: pl.DataFrame, **kwargs: Any) -> str:
    """Inline SVG (no XML prolog) of :func:`price_path_figure`; same keyword arguments."""
    return fig_to_svg(price_path_figure(path, **kwargs))


def fig_to_svg(fig: Any) -> str:
    plt = _plt()
    buf = io.StringIO()
    fig.savefig(buf, format="svg", metadata={"Date": None})
    plt.close(fig)
    svg = buf.getvalue()
    svg = re.sub(r"\s*<metadata>.*?</metadata>", "", svg, flags=re.S)  # RDF creator block
    return svg[svg.index("<svg") :]


def game_price_path_kwargs(
    row: dict[str, Any], bars: pl.DataFrame, horizon: str = HEADLINE_HORIZON
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """``(path, kwargs)`` for :func:`price_path_figure` from one ``game_probs`` row (dict)."""
    path = price_path(bars, row["home_market_ticker"], row["away_market_ticker"])
    ts = row.get(f"kalshi_home_bar_ts_ns_{horizon}")
    p = row.get(f"kalshi_home_p_{horizon}")
    marker = (int(ts), float(p), f"{horizon} before kickoff") if ts is not None and p else None
    vp = row.get(HEADLINE_VEGAS)
    return path, {
        "home_team": row["home_team"],
        "away_team": row["away_team"],
        "kickoff_ts_ns": int(row["kickoff_ts_ns"]),
        "vegas_home_p": None if vp is None or pd.isna(vp) else float(vp),
        "week": int(row["week"]),
        "marker": marker,
        "result": result_text(row),
    }


def game_price_path_svg(
    row: dict[str, Any], bars: pl.DataFrame, horizon: str = HEADLINE_HORIZON
) -> str:
    """Inline-SVG price-path chart for one ``game_probs`` row (dict)."""
    path, kwargs = game_price_path_kwargs(row, bars, horizon)
    return price_path_svg(path, **kwargs)


# --------------------------------------------------------------------------------------------
# Markdown
# --------------------------------------------------------------------------------------------
def md_table(df: pd.DataFrame, cols: dict[str, tuple[str, str]]) -> str:
    """``cols`` = {column: (header, format)}; numeric formats right-align, ``""`` = str."""
    head = "| " + " | ".join(h for h, _ in cols.values()) + " |"
    sep = "| " + " | ".join("---:" if f else "---" for _, f in cols.values()) + " |"
    lines = [head, sep]
    for _, r in df.iterrows():
        cells = []
        for c, (_, f) in cols.items():
            v = r[c]
            cells.append("-" if (f and pd.isna(v)) else (format(v, f) if f else str(v)))
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def existing_summary(path: Path) -> str | None:
    """A filled-in trader summary from a previous report (kept across re-runs)."""
    if not path.exists():
        return None
    text = path.read_text(encoding="utf-8")
    m = re.search(re.escape(SUMMARY_HEADING) + r"\n(.*?)(?=\n## |\Z)", text, re.S)
    if not m or "[TO FILL]" in m.group(1):
        return None
    return m.group(1).strip()


def _pct(p: float) -> str:
    return f"{100 * p:.1f}%"


@dataclass
class ReportData:
    probs: pd.DataFrame  # final/game_probs as pandas
    metrics: pd.DataFrame
    rel_kalshi: pd.DataFrame
    rel_vegas: pd.DataFrame
    dis: pd.DataFrame
    dis_stats: dict[str, Any]
    stale: dict[str, dict[str, int]]
    ties: pd.DataFrame
    headline: dict[str, Any]


def analyse(probs: pl.DataFrame, ties: pl.DataFrame, headline: dict[str, Any]) -> ReportData:
    df = probs.to_pandas()
    stale = {}
    for h in HORIZONS:
        hs, as_ = df[f"kalshi_home_stale_{h}"], df[f"kalshi_away_stale_{h}"]
        stale[h] = {
            "home": int(hs.sum()),
            "either": int((hs | as_).sum()),
            "missing": int(df[f"kalshi_home_p_{h}"].isna().sum()),
        }
    dis = disagreements(df)
    return ReportData(
        probs=df,
        metrics=metrics_table(df),
        rel_kalshi=reliability_table(df, HEADLINE_KALSHI),
        rel_vegas=reliability_table(df, HEADLINE_VEGAS),
        dis=dis,
        dis_stats=disagreement_stats(dis),
        stale=stale,
        ties=ties.to_pandas(),
        headline=headline,
    )


METRIC_COLS = {
    "source": ("Source", ""),
    "horizon": ("Horizon", ""),
    "n": ("n", "d"),
    "brier": ("Brier", ".4f"),
    "log_loss": ("Log loss", ".4f"),
}
DIS_COLS = {
    "rank": ("#", "d"),
    "matchup": ("Game", ""),
    "week": ("Week", "d"),
    "kalshi_pct": ("Kalshi 1h (home)", ".1f"),
    "vegas_pct": ("Vegas mult (home)", ".1f"),
    "diff_pp": ("Kalshi - Vegas (pp)", "+.1f"),
    "result": ("Result", ""),
    "closer": ("Closer", ""),
}


def _dis_view(dis: pd.DataFrame, k: int) -> pd.DataFrame:
    top = dis.head(k).copy()
    top["rank"] = range(1, len(top) + 1)
    top["kalshi_pct"] = 100 * top["kalshi"]
    top["vegas_pct"] = 100 * top["vegas"]
    return top


def _rel_view(rd: ReportData) -> pd.DataFrame:
    k, v = rd.rel_kalshi, rd.rel_vegas
    return pd.DataFrame(
        {
            "range": k["range"],
            "k_n": k["n"],
            "k_pred": k["mean_pred"],
            "k_emp": k["emp_rate"],
            "v_n": v["n"],
            "v_pred": v["mean_pred"],
            "v_emp": v["emp_rate"],
        }
    )


REL_COLS = {
    "range": ("Bucket (home p)", ""),
    "k_n": ("Kalshi n", "d"),
    "k_pred": ("Kalshi mean pred", ".3f"),
    "k_emp": ("Kalshi home-win rate", ".3f"),
    "v_n": ("Vegas n", "d"),
    "v_pred": ("Vegas mean pred", ".3f"),
    "v_emp": ("Vegas home-win rate", ".3f"),
}


def render_markdown(rd: ReportData, *, summary: str | None, run_ts: datetime) -> str:
    df, hd, ds = rd.probs, rd.headline, rd.dis_stats
    n = len(df)
    ties = zip(rd.ties["game_id"], rd.ties["detail"], strict=True)
    tie_txt = ", ".join(f"`{g}` ({d})" for g, d in ties) or "none"
    out = [
        "# OddsBook Lake - Kalshi vs Vegas calibration",
        "",
        f"- **Run:** {run_ts:%Y-%m-%d %H:%M:%S} UTC",
        f"- **Data:** season {hd['seasons']}, weeks {hd['weeks']}; {n} decisive matched games "
        f"(tie excluded: {tie_txt}).",
        "- **Question:** how well do Kalshi prices before kickoff predict who wins, compared with "
        "the de-vigged Vegas closing moneyline?",
        "",
        SUMMARY_HEADING,
        "",
        summary or SUMMARY_PLACEHOLDER,
        "",
        "## Accuracy: Brier score and log loss (lower is better)",
        "",
        md_table(rd.metrics, METRIC_COLS),
        "",
        "Brier = mean squared error of the home-win probability (0 perfect, 0.25 = always 50%). "
        "Log loss = mean negative log-likelihood (0.693 = always 50%). n = games with a "
        "forecast for that row. Kalshi raw = the home market's own YES mid (it does not sum "
        "to 1 with the away market); pair-normalized = home / (home + away).",
        "",
        "## Reliability (10 buckets): Kalshi 1h before kickoff vs Vegas closing line",
        "",
        md_table(_rel_view(rd), REL_COLS),
        "",
        "Bucket = equal-width range of the forecast home-win probability; a well-calibrated "
        "source has its home-win rate close to its mean prediction in every bucket. Buckets "
        "with few games are noisy.",
        "",
        "![Reliability curves](figures/reliability.png)",
        "",
        "## How far apart are Kalshi (1h) and Vegas?",
        "",
        f"- Games with both forecasts: {ds['n']}",
        f"- Mean |Kalshi 1h - Vegas mult|: **{ds['mean_abs_pp']:.2f} pp**; "
        f"median: **{ds['median_abs_pp']:.2f} pp**",
        f"- Games more than {DISAGREE_PP:.0f} pp apart: **{ds['n_over']}** "
        f"({100 * ds['n_over'] / ds['n'] if ds['n'] else 0:.1f}%)",
        "",
        "## Top-10 disagreements (Kalshi 1h vs Vegas mult)",
        "",
        md_table(_dis_view(rd.dis, 10), DIS_COLS),
        "",
        "Probabilities are for the HOME team, in %. Closer = whose forecast was nearer the "
        "actual result (1 = home won, 0 = away won).",
        "",
        "## Methods and caveats",
        "",
        "- **Kalshi probability at horizon h** (24h, 1h, 5m before the nflverse kickoff time): "
        "as-of join - the last 1-minute bar of the market that ENDS at or before "
        "`kickoff - h` (a bar ending at T covers (T-60s, T], so no price after the cutoff is "
        "ever used; the code asserts it). Bar value = YES bid/ask close mid when both are "
        "present, else the last trade price; bars with neither are skipped.",
        "- **Pair normalization:** home / (home + away) with the away market's as-of value at "
        "the same cutoff - removes the small spread/overround between the two YES legs.",
        "- **Stale bars:** a bar more than 30 minutes older than its cutoff (or no bar). "
        + "; ".join(
            f"{h}: {rd.stale[h]['home']} home-market / {rd.stale[h]['either']} either-market "
            f"stale of {n}"
            for h in HORIZONS
        )
        + ". Stale bars are still used (the price simply had not moved); the flags are in "
        "`data/final/game_probs`.",
        "- **Vegas:** nflverse `home_moneyline`/`away_moneyline` (closing line), de-vigged with "
        "multiplicative (headline), power and Shin methods (`oddsbook.devig`).",
        f"- **Sample size:** n = {n} games. Differences in Brier of a few thousandths are "
        "well inside sampling noise at this n; treat rankings between close rows as ties.",
        f"- **Tie excluded:** {tie_txt} has no winner, so it cannot be scored; it is in "
        "`data/quarantine/game_probs` with reason `TIE_NO_WINNER`.",
        f"- **Bar window:** bars cover the final {hd['bar_window_hours']}h before each market's "
        "close (close is ~3h after kickoff), i.e. from roughly 57h before kickoff, so the 24h "
        "horizon is inside the window.",
        "- **Timing mismatch:** Vegas is a single closing line (no timestamp in nflverse), while "
        "Kalshi is sampled at fixed horizons, so the 5m row is the closest like-for-like "
        "comparison.",
    ]
    return "\n".join(out) + "\n"


# --------------------------------------------------------------------------------------------
# HTML (self-contained)
# --------------------------------------------------------------------------------------------
HTML_CSS = """
:root { color-scheme: light; }
body { font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial,
  sans-serif; color: #191919; background: #ffffff; max-width: 980px; margin: 2rem auto;
  padding: 0 1.25rem; line-height: 1.5; }
h1 { font-size: 1.7rem; margin-bottom: .25rem; }
h2 { font-size: 1.2rem; margin-top: 2.2rem; border-bottom: 1px solid #e6e6e6;
  padding-bottom: .3rem; }
.sub { color: #666666; margin-top: 0; }
.tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr));
  gap: .75rem; margin: 1.25rem 0; }
.tile { border: 1px solid #e6e6e6; border-radius: 8px; padding: .75rem .9rem; }
.tile .v { font-size: 1.45rem; font-weight: 650; }
.tile .l { color: #666666; font-size: .85rem; }
table { border-collapse: collapse; width: 100%; font-size: .9rem; margin: .5rem 0 1rem; }
th, td { padding: .35rem .55rem; border-bottom: 1px solid #e6e6e6; text-align: left; }
th { color: #666666; font-weight: 600; }
td.num, th.num { text-align: right; font-variant-numeric: tabular-nums; }
.note { color: #666666; font-size: .88rem; }
figure { margin: 1rem 0; }
figure svg { width: 100%; height: auto; }
figure.square svg { max-width: 520px; display: block; }
figcaption { color: #666666; font-size: .88rem; }
"""


def html_table(df: pd.DataFrame, cols: dict[str, tuple[str, str]]) -> str:
    th = "".join(
        f'<th class="num">{html.escape(h)}</th>' if f else f"<th>{html.escape(h)}</th>"
        for h, f in cols.values()
    )
    rows = []
    for _, r in df.iterrows():
        tds = []
        for c, (_, f) in cols.items():
            v = r[c]
            if f:
                tds.append(f'<td class="num">{"-" if pd.isna(v) else format(v, f)}</td>')
            else:
                tds.append(f"<td>{html.escape(str(v))}</td>")
        rows.append("<tr>" + "".join(tds) + "</tr>")
    return f"<table><thead><tr>{th}</tr></thead><tbody>{''.join(rows)}</tbody></table>"


def render_html(rd: ReportData, *, chart_svg: str, reliability_svg: str, run_ts: datetime) -> str:
    hd, ds = rd.headline, rd.dis_stats
    m = rd.metrics.set_index(["source", "horizon"])
    k1 = m.loc[("Kalshi, pair-normalized", f"{HEADLINE_HORIZON} before kickoff")]
    vm = m.loc[("Vegas, multiplicative devig", "closing line")]
    top = rd.dis.iloc[0] if len(rd.dis) else None
    tiles = [
        (f"{hd['n_games']}", "NFL games matched"),
        (f"{hd['match_rate']:.1f}%", "Kalshi events matched to a game"),
        (f"{hd['settle_ok']}/{hd['settle_n']}", "decisive games settled correctly"),
        (f"{hd['n_bars']:,}", "1-minute price bars"),
        (f"{hd['n_trades']:,}", f"trades (week {hd['trades_weeks']})"),
    ]
    tiles_html = "".join(
        f'<div class="tile"><div class="v">{html.escape(v)}</div>'
        f'<div class="l">{html.escape(lbl)}</div></div>'
        for v, lbl in tiles
    )
    summary = (
        "OddsBook Lake collects every Kalshi NFL game-winner contract for the "
        f"{hd['seasons']} season (weeks {hd['weeks']}) - minute-by-minute prices and, for week "
        f"{hd['trades_weeks']}, every individual trade - and lines each market up with the "
        "official nflverse schedule, final score and Vegas closing moneyline. It checks that "
        "every contract paid out the way the final score says it should, then asks a simple "
        "question: an hour before kickoff, how good is the Kalshi price as a forecast of who "
        f"wins, compared with the Vegas line? Across {len(rd.probs)} decided games, Kalshi 1h "
        f"before kickoff scored a Brier of {k1['brier']:.4f} versus {vm['brier']:.4f} for Vegas "
        "(lower is better), and the two disagreed by "
        f"{ds['median_abs_pp']:.1f} percentage points in a typical game."
    )
    chart_caption = ""
    if top is not None:
        chart_caption = (
            f"Biggest 1h disagreement: {top['matchup']} (week {int(top['week'])}). Kalshi gave "
            f"{top['home_team']} {_pct(top['kalshi'])} an hour before kickoff, Vegas "
            f"{_pct(top['vegas'])}; {top['result']}. Blue line = Kalshi implied chance "
            f"{top['home_team']} wins (home/(home+away) YES mid each minute, last trade price if "
            "no quote); dashed orange = Vegas closing line (multiplicative devig); vertical line "
            "= kickoff; dot = the price used for the 1h forecast."
        )
    body = [
        "<h1>OddsBook Lake: Kalshi vs Vegas on NFL games</h1>",
        f'<p class="sub">Generated {run_ts:%Y-%m-%d %H:%M} UTC by <code>oddsbook report</code></p>',
        f"<p>{html.escape(summary)}</p>",
        f'<div class="tiles">{tiles_html}</div>',
        "<h2>Forecast accuracy (lower is better)</h2>",
        html_table(rd.metrics, METRIC_COLS),
        '<p class="note">Brier = mean squared error of the home-win probability (always '
        "guessing 50% scores 0.25). Log loss punishes confident misses harder (50% scores "
        f"0.693). n = games with a forecast. {len(rd.ties)} tie game excluded (no winner).</p>",
        "<h2>Do the probabilities mean what they say?</h2>",
        html_table(_rel_view(rd), REL_COLS),
        f'<figure class="square">{reliability_svg}<figcaption>Each point is one bucket of '
        "games: its average forecast (across) vs how often the home team actually won (up). "
        "Points on the dashed diagonal = perfectly calibrated.</figcaption></figure>",
        "<h2>Where Kalshi and Vegas disagreed most (1h before kickoff)</h2>",
        f'<p class="note">Median gap {ds["median_abs_pp"]:.1f} pp, mean {ds["mean_abs_pp"]:.1f}'
        f" pp; {ds['n_over']} of {ds['n']} games more than {DISAGREE_PP:.0f} pp apart. "
        "Probabilities are for the home team.</p>",
        html_table(_dis_view(rd.dis, 5), DIS_COLS),
        f"<figure>{chart_svg}<figcaption>{html.escape(chart_caption)}</figcaption></figure>",
        '<p class="note">Method: Kalshi price = last 1-minute bar ending at or before the '
        "horizon (never a later one). Full methods and caveats: "
        "<code>reports/calibration_report.md</code>; data checks: "
        "<code>reports/dq_report.md</code>.</p>",
    ]
    return (
        '<!DOCTYPE html>\n<html lang="en"><head><meta charset="utf-8">'
        '<meta name="viewport" content="width=device-width, initial-scale=1">'
        "<title>OddsBook Lake - Kalshi vs Vegas</title>"
        f"<style>{HTML_CSS}</style></head><body>\n" + "\n".join(body) + "\n</body></html>\n"
    )


# --------------------------------------------------------------------------------------------
# CLI driver
# --------------------------------------------------------------------------------------------
def _weeks_txt(weeks: list[int]) -> str:
    from oddsbook.checks import _weeks_txt as wt

    return wt(weeks)


def headline_stats(ctx: Any, gm_quarantine: pl.DataFrame, cfg: dict[str, Any]) -> dict[str, Any]:
    """Headline numbers read from the lake (settlement via the same rule as ``check``)."""
    from oddsbook.checks import check_settlement

    n_events = ctx.game_map.height + gm_quarantine.height
    check_settlement(ctx)
    st = ctx.stats["settlement"]
    weeks = sorted(ctx.markets["week"].unique().to_list())
    t_weeks = sorted(ctx.trades["week"].unique().to_list()) if ctx.trades.height else []
    return {
        "n_games": ctx.game_map.height,
        "n_events": n_events,
        "match_rate": 100.0 * ctx.game_map.height / n_events if n_events else 0.0,
        "settle_n": st["n_decisive"],
        "settle_ok": st["n_decisive"] - st["n_bad_decisive"],
        "n_ties": len(st["ties"]),
        "n_markets": ctx.markets.height,
        "n_bars": ctx.bars.height,
        "n_trades": ctx.trades.height,
        "trades_weeks": _weeks_txt(t_weeks),
        "weeks": _weeks_txt(weeks),
        "seasons": ", ".join(map(str, sorted(ctx.markets["season"].unique().to_list()))),
        "bar_window_hours": int(cfg.get("bar_window_hours", 60)),
    }


def write_game_probs(root: Path, gp: GameProbs) -> None:
    from lakekit.quality import assert_schema
    from oddsbook.lakeio import sync_partitions

    for layer, df, sort_by in (
        ("final", gp.probs, ["kickoff_ts_ns", "game_id"]),
        ("quarantine", gp.quarantine, ["game_id"]),
    ):
        frames = {
            (int(s), int(w)): part.drop("season", "week")
            for (s, w), part in df.partition_by(["season", "week"], as_dict=True).items()
        }
        if layer == "quarantine":
            for part in frames.values():
                assert_schema(part, QUARANTINE_SCHEMA)
        sync_partitions(root, layer, "game_probs", frames, sort_by)


def load_game_probs(root: Path) -> pl.DataFrame | None:
    from lakekit.storage import read_parquet_dataset

    return read_parquet_dataset(
        root,
        "final",
        "game_probs",
        "game_probs.parquet",
        partition_types={"season": pl.Int64, "week": pl.Int64},
    )


def _atomic_text(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    tmp.replace(path)


def run_report(cfg: dict[str, Any], out_dir: str | Path = "reports") -> int:
    from oddsbook.checks import load_context
    from oddsbook.config import lake_root, resolve

    run_ts = datetime.now(UTC)
    root = lake_root(cfg)
    ctx, gm_q = load_context(cfg)
    if ctx.game_map.height == 0 or ctx.bars.height == 0:
        print("oddsbook report: final/game_map or clean/minute_bars is empty; run clean + match.")
        return 1
    gp = build_game_probs(ctx.games, ctx.game_map, ctx.bars)
    if gp.probs.height + gp.quarantine.height != gp.rows_in:
        raise AssertionError("game_probs: rows in != final + quarantine")
    write_game_probs(root, gp)
    rd = analyse(gp.probs, gp.quarantine, headline_stats(ctx, gm_q, cfg))

    out = resolve(cfg, out_dir)
    md_path = out / "calibration_report.md"
    summary = existing_summary(md_path)
    fig = reliability_figure(rd.rel_kalshi, rd.rel_vegas, len(rd.probs))
    png = out / "figures" / "reliability.png"
    png.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(png, dpi=150, metadata={"Software": None})
    reliability_svg = fig_to_svg(fig)  # also closes the figure

    chart_svg = ""
    if len(rd.dis):
        gid = rd.dis.iloc[0]["game_id"]
        row = gp.probs.filter(pl.col("game_id") == gid).to_dicts()[0]
        chart_svg = game_price_path_svg(row, ctx.bars)

    _atomic_text(md_path, render_markdown(rd, summary=summary, run_ts=run_ts))
    html_path = out / "demo_report.html"
    _atomic_text(
        html_path,
        render_html(rd, chart_svg=chart_svg, reliability_svg=reliability_svg, run_ts=run_ts),
    )

    print("\n== report: Kalshi vs Vegas calibration")
    print(
        f"  game_probs: {gp.probs.height} decisive games -> data/final/game_probs; "
        f"{gp.quarantine.height} tie(s) -> data/quarantine/game_probs"
    )
    print(f"  {'source':<30} {'horizon':<20} {'n':>4} {'Brier':>7} {'LogLoss':>8}")
    for r in rd.metrics.itertuples():
        print(f"  {r.source:<30} {r.horizon:<20} {r.n:>4} {r.brier:>7.4f} {r.log_loss:>8.4f}")
    ds = rd.dis_stats
    print(
        f"  |Kalshi 1h - Vegas mult|: mean {ds['mean_abs_pp']:.2f} pp, median "
        f"{ds['median_abs_pp']:.2f} pp, >{DISAGREE_PP:.0f} pp: {ds['n_over']}/{ds['n']}"
    )
    print("  trader summary: " + ("kept from previous report" if summary else "[TO FILL]"))
    for p in (md_path, png, html_path):
        print(f"  wrote {p}")
    return 0
