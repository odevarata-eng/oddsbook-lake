import numpy as np
import pandas as pd
import polars as pl
import pytest

from oddsbook import report as r

MIN = r.NS_PER_MIN
KICK = 1_800_000_000 * 1_000_000_000  # minute-aligned kickoff


def bars(ticker, rows):
    """rows = [(ts_ns, bid_e4, ask_e4, close_e4)]"""
    return pl.DataFrame(
        {
            "market_ticker": [ticker] * len(rows),
            "ts_ns": [t for t, *_ in rows],
            "yes_bid_close_e4": [b for _, b, _, _ in rows],
            "yes_ask_close_e4": [a for _, _, a, _ in rows],
            "close_e4": [c for *_, c in rows],
        },
        schema={
            "market_ticker": pl.String,
            "ts_ns": pl.Int64,
            "yes_bid_close_e4": pl.Int64,
            "yes_ask_close_e4": pl.Int64,
            "close_e4": pl.Int64,
        },
    )


# ---------------------------------------------------------------- scoring known answers
def test_brier_and_log_loss_known_answer():
    p, y = [0.8, 0.6, 0.3], [1, 0, 0]
    assert round(r.brier_score(p, y), 4) == 0.1633
    assert round(r.log_loss(p, y), 4) == 0.4987


def test_log_loss_clips_certain_misses():
    assert np.isfinite(r.log_loss([0.0, 1.0], [1, 0]))


# ---------------------------------------------------------------- as-of lookup
def test_bar_values_mid_then_close_fallback():
    b = bars(
        "H",
        [
            (1, 4000, 4200, 4100),
            (2, None, None, 3900),
            (3, 4000, None, 3800),
            (4, None, None, None),
        ],
    )
    v = r.bar_values(b)
    assert v["mid2_e4"].to_list() == [8200, 7800, 7600]  # bar 4 has no value -> dropped
    assert v["value_src"].to_list() == ["mid", "close", "close"]


def test_asof_never_returns_bar_after_cutoff():
    vals = r.bar_values(
        bars(
            "H",
            [
                (KICK - 90 * MIN, 5000, 5000, None),
                (KICK - 61 * MIN, 5200, 5400, None),
                (KICK - 60 * MIN, 5600, 5800, None),  # exactly at the 1h cutoff: allowed
                (KICK - 59 * MIN, 9000, 9200, None),  # 1 minute after the cutoff: never
                (KICK, 9900, 9900, None),
            ],
        )
    )
    q = pl.DataFrame(
        {
            "market_ticker": ["H", "H", "H", "X"],
            "cutoff_ns": [KICK - 60 * MIN, KICK - 60 * MIN + 59 * 10**9, KICK - 100 * MIN, KICK],
        }
    )
    out = r.asof_lookup(vals, q)
    assert out["bar_ts_ns"].to_list() == [KICK - 60 * MIN, KICK - 60 * MIN, None, None]
    assert out["mid2_e4"].to_list() == [11400, 11400, None, None]


def test_asof_random_property_last_bar_at_or_before_cutoff():
    rng = np.random.default_rng(7)
    ts = np.sort(rng.choice(np.arange(0, 5000), size=300, replace=False)) * MIN
    vals = r.bar_values(bars("H", [(int(t), 100, 200, None) for t in ts]))
    cut = rng.integers(-10 * MIN, 5100 * MIN, size=500)
    out = r.asof_lookup(vals, pl.DataFrame({"market_ticker": ["H"] * 500, "cutoff_ns": cut}))
    for c, got in zip(cut, out["bar_ts_ns"].to_list(), strict=True):
        before = ts[ts <= c]
        assert got == (int(before.max()) if before.size else None)


# ---------------------------------------------------------------- kalshi_probs
def _game():
    return pl.DataFrame(
        {
            "game_id": ["G1"],
            "kickoff_ts_ns": [KICK],
            "home_market_ticker": ["H"],
            "away_market_ticker": ["A"],
        }
    )


def test_stale_flag_fires_on_old_bar():
    b = pl.concat(
        [
            # home: last bar 45 min before the 1h cutoff -> stale; fresh for 5m
            bars("H", [(KICK - 105 * MIN, 6000, 6200, None), (KICK - 6 * MIN, 6400, 6600, None)]),
            bars("A", [(KICK - 62 * MIN, 3600, 3800, None), (KICK - 6 * MIN, 3300, 3500, None)]),
        ]
    )
    out = r.kalshi_probs(_game(), r.bar_values(b), {"1h": 60 * MIN, "5m": 5 * MIN})
    row = out.row(0, named=True)
    assert row["kalshi_home_stale_1h"] is True
    assert row["kalshi_away_stale_1h"] is False  # 2 min old
    assert row["kalshi_home_stale_5m"] is False
    assert row["kalshi_home_bar_ts_ns_1h"] == KICK - 105 * MIN


def test_missing_bar_is_stale_and_null():
    b = bars("A", [(KICK - 70 * MIN, 4000, 4200, None)])
    out = r.kalshi_probs(_game(), r.bar_values(b), {"1h": 60 * MIN}).row(0, named=True)
    assert out["kalshi_home_p_1h"] is None and out["kalshi_home_stale_1h"] is True


def test_normalization_home_plus_away_is_one():
    b = pl.concat(
        [
            bars("H", [(KICK - 61 * MIN, 6100, 6300, None)]),  # mid 0.62
            bars("A", [(KICK - 61 * MIN, 3900, 4100, 4000)]),  # mid 0.40 -> sum 1.02
        ]
    )
    row = r.kalshi_probs(_game(), r.bar_values(b), {"1h": 60 * MIN}).row(0, named=True)
    assert row["kalshi_home_p_raw_1h"] == pytest.approx(0.62)
    assert row["kalshi_away_p_raw_1h"] == pytest.approx(0.40)
    home = row["kalshi_home_p_1h"]
    away = row["kalshi_away_p_raw_1h"] / (row["kalshi_home_p_raw_1h"] + row["kalshi_away_p_raw_1h"])
    assert home == pytest.approx(0.62 / 1.02)
    assert home + away == pytest.approx(1.0, abs=1e-12)


# ---------------------------------------------------------------- build_game_probs
def test_build_game_probs_excludes_tie_to_quarantine():
    games = pl.DataFrame(
        {
            "game_id": ["G1", "G2"],
            "season": [2026, 2026],
            "week": [1, 1],
            "kickoff_ts_ns": [KICK, KICK],
            "away_team": ["NE", "NYG"],
            "home_team": ["SEA", "WAS"],
            "away_score": [10, 27],
            "home_score": [20, 27],
            "home_win": [True, False],
            "home_moneyline": [-150, -110],
            "away_moneyline": [130, -110],
            "ingested_at_ns": [1, 1],
        }
    ).with_columns(pl.col("home_moneyline", "away_moneyline").cast(pl.Int32))
    gm = pl.DataFrame(
        {
            "event_ticker": ["E1", "E2"],
            "game_id": ["G1", "G2"],
            "home_market_ticker": ["H", "H2"],
            "away_market_ticker": ["A", "A2"],
            "ingested_at_ns": [2, 2],
        }
    )
    b = pl.concat([bars("H", [(KICK - 30 * 60 * MIN, 5900, 6100, None)]), bars("A", [])])
    gp = r.build_game_probs(games, gm, b)
    assert gp.rows_in == 2 and gp.probs.height == 1 and gp.quarantine.height == 1
    assert gp.quarantine["reason"].to_list() == [r.TIE_NO_WINNER]
    row = gp.probs.row(0, named=True)
    assert row["vegas_home_p_mult"] == pytest.approx(0.6 / (0.6 + 100 / 230))
    assert row["kalshi_home_p_raw_24h"] == pytest.approx(0.60)
    assert row["kalshi_home_p_24h"] is None  # no away bar -> no normalized value
    assert row["ingested_at_ns"] == 2


def test_reliability_buckets_and_metrics_table():
    df = pd.DataFrame({"p": [0.05, 0.15, 0.95, 1.0, None], "home_win": [0, 0, 1, 1, 1]})
    rel = r.reliability_table(df, "p")
    assert rel["n"].tolist() == [1, 1, 0, 0, 0, 0, 0, 0, 0, 2]
    assert rel.loc[9, "mean_pred"] == pytest.approx(0.975)
    m = r.metrics_table(
        pd.DataFrame({"x": [0.8, 0.6, 0.3], "home_win": [1, 0, 0]}),
        [r.Source("X", "x", "now")],
    )
    assert m.loc[0, "n"] == 3 and round(m.loc[0, "brier"], 4) == 0.1633


def test_price_path_svg_is_inline_svg():
    b = pl.concat(
        [
            bars("H", [(KICK - k * MIN, 5000 + k, 5200 + k, None) for k in range(120, -1, -1)]),
            bars("A", [(KICK - k * MIN, 4600, 4800, None) for k in range(120, 60, -1)]),
        ]
    )
    path = r.price_path(b, "H", "A")
    assert path.height == 121
    assert path["normalized"].sum() == 60  # away quotes only for the first 60 minutes
    svg = r.price_path_svg(
        path,
        home_team="SEA",
        away_team="NE",
        kickoff_ts_ns=KICK,
        vegas_home_p=0.55,
        week=1,
        marker=(KICK - 60 * MIN, 0.52, "1h before kickoff"),
    )
    assert svg.startswith("<svg") and svg.rstrip().endswith("</svg>")
    assert "NE at SEA" in svg and "<?xml" not in svg


def test_filled_trader_summary_is_kept_but_placeholder_is_not(tmp_path):
    p = tmp_path / "calibration_report.md"
    assert r.existing_summary(p) is None
    p.write_text(f"# T\n\n{r.SUMMARY_HEADING}\n\n{r.SUMMARY_PLACEHOLDER}\n\n## Accuracy\n")
    assert r.existing_summary(p) is None
    p.write_text(f"# T\n\n{r.SUMMARY_HEADING}\n\nKalshi is fine.\n\n## Accuracy\nx\n")
    assert r.existing_summary(p) == "Kalshi is fine."
