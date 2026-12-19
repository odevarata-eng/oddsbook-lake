"""Tiny hand-built lakes for the settlement and pair-sum checks (pass + fail each)."""

from datetime import UTC, datetime

import polars as pl
import pytest

from lakekit.quality import run_checks
from oddsbook.checks import (
    CHECKS,
    CheckContext,
    check_pair_sum,
    check_settlement,
    check_volume_reconciliation,
    render_report,
)
from oddsbook.clean.tables import SCHEMAS

NS_MIN = 60 * 1_000_000_000
T0 = 1_796_000_040 * 1_000_000_000  # minute-aligned (divisible by 60 s)
EV1, EV2 = "KXNFLGAME-26DEC13AAABBB", "KXNFLGAME-26DEC13CCCDDD"


def _games(rows):
    base = {
        "season": 2026,
        "week": 14,
        "game_type": "REG",
        "kickoff_ts_ns": T0,
        "home_moneyline": -150,
        "away_moneyline": 130,
        "spread_line_e1": 30,
        "ingested_at_ns": 1,
    }
    recs = []
    for gid, away, home, a_sc, h_sc in rows:
        hw = None if a_sc == h_sc else h_sc > a_sc
        recs.append(
            base
            | {
                "game_id": gid,
                "away_team": away,
                "home_team": home,
                "away_score": a_sc,
                "home_score": h_sc,
                "home_win": hw,
            }
        )
    return pl.DataFrame(recs, schema=SCHEMAS["games"])


def _markets(rows):
    """rows: (market_ticker, result, settlement_e4)."""
    return pl.DataFrame(
        [
            {
                "market_ticker": t,
                "event_ticker": t.rsplit("-", 1)[0],
                "team_code_raw": t.rsplit("-", 1)[1],
                "status": "finalized",
                "result": res,
                "open_ts_ns": T0 - 1000 * NS_MIN,
                "close_ts_ns": T0 + 200 * NS_MIN,
                "settlement_value_e4": sv,
                "last_price_e4": 9900 if sv == 10000 else 100,
                "volume": 10,
                "season": 2026,
                "week": 14,
                "ingested_at_ns": 1,
            }
            for t, res, sv in rows
        ],
        schema=SCHEMAS["markets"],
    )


GAME_MAP = pl.DataFrame(
    {
        "event_ticker": [EV1, EV2],
        "game_id": ["2026_14_AAA_BBB", "2026_14_CCC_DDD"],
        "home_market_ticker": [f"{EV1}-BBB", f"{EV2}-DDD"],
        "away_market_ticker": [f"{EV1}-AAA", f"{EV2}-CCC"],
        "match_method": ["exact", "exact"],
        "ingested_at_ns": [1, 1],
    }
)
GAMES = _games(
    [("2026_14_AAA_BBB", "AAA", "BBB", 10, 24), ("2026_14_CCC_DDD", "CCC", "DDD", 17, 17)]
)


def _ctx(markets=None, bars=None, trades=None, games=GAMES):
    return CheckContext(
        games=games,
        markets=markets if markets is not None else _markets([]),
        bars=bars if bars is not None else pl.DataFrame(schema=SCHEMAS["minute_bars"]),
        trades=trades if trades is not None else pl.DataFrame(schema=SCHEMAS["trades"]),
        game_map=GAME_MAP,
        trades_weeks=[14],
    )


# -- (b) settlement -----------------------------------------------------------------------------
GOOD_SETTLEMENT = [
    (f"{EV1}-BBB", "yes", 10000),  # home BBB won 24-10
    (f"{EV1}-AAA", "no", 0),
    (f"{EV2}-DDD", "scalar", 5000),  # 17-17 tie
    (f"{EV2}-CCC", "scalar", 5000),
]


def test_settlement_passes_and_tie_is_explained_not_failed():
    ctx = _ctx(markets=_markets(GOOD_SETTLEMENT))
    n, bad, note = check_settlement(ctx)
    assert (n, bad.height) == (1, 0)  # tie not in n_checked
    assert "ties (explained category, not in n_checked): 1" in note
    assert "2026_14_CCC_DDD 17-17 settled scalar/scalar 5000/5000 (as expected)" in note
    assert ctx.stats["settlement"]["ties"][0]["ok"] is True


def test_settlement_fails_when_loser_settles_yes():
    rows = [
        (f"{EV1}-BBB", "no", 0),  # the winner settled NO
        (f"{EV1}-AAA", "yes", 10000),
        *GOOD_SETTLEMENT[2:],
    ]
    ctx = _ctx(markets=_markets(rows))
    n, bad, _ = check_settlement(ctx)
    assert (n, bad.height) == (1, 1)
    row = bad.row(0, named=True)
    assert row["game_id"] == "2026_14_AAA_BBB"
    assert (row["home_result"], row["exp_home_result"]) == ("no", "yes")


def test_settlement_fails_tie_not_split_50_50():
    rows = [*GOOD_SETTLEMENT[:2], (f"{EV2}-DDD", "yes", 10000), (f"{EV2}-CCC", "no", 0)]
    _, bad, note = check_settlement(_ctx(markets=_markets(rows)))
    assert bad["game_id"].to_list() == ["2026_14_CCC_DDD"]
    assert "UNEXPECTED" in note


# -- (c) pair_sum -------------------------------------------------------------------------------
def _bars(rows):
    """rows: (market, minute index, bid_e4, ask_e4, close_e4, volume)."""
    return pl.DataFrame(
        [
            {
                "market_ticker": m,
                "ts_ns": T0 + i * NS_MIN,
                "open_e4": c,
                "high_e4": c,
                "low_e4": c,
                "close_e4": c,
                "yes_bid_close_e4": b,
                "yes_ask_close_e4": a,
                "volume": v,
                "open_interest": 100,
                "ingested_at_ns": 1,
            }
            for m, i, b, a, c, v in rows
        ],
        schema=SCHEMAS["minute_bars"],
    )


H, A = f"{EV1}-BBB", f"{EV1}-AAA"


def test_pair_sum_passes_when_mids_sum_to_one():
    bars = _bars(
        [
            (H, 0, 5900, 6100, 6000, 5),  # mid 0.60
            (A, 0, 3900, 4100, 4000, 5),  # mid 0.40 -> sum 1.00
            (H, 1, 6200, 6400, 6300, 1),  # mid 0.63
            (A, 1, 3900, 4100, 4000, 1),  # mid 0.40 -> sum 1.03 (within 0.05)
            (H, 2, None, None, 5000, 1),  # fallback to close 0.50
            (A, 2, None, None, 4600, 1),  # 0.46 -> 0.96 (|dev| = 0.04)
            (H, 3, 5000, 5100, None, 0),  # home only: minute not comparable
        ]
    )
    ctx = _ctx(markets=_markets(GOOD_SETTLEMENT), bars=bars)
    n, flagged, note = check_pair_sum(ctx)
    assert (n, flagged.height) == (3, 0)
    assert note.startswith("0 of 3 game-minutes flagged (0.00%)")


def test_pair_sum_flags_minutes_off_by_more_than_5c():
    bars = _bars(
        [
            (H, 0, 5900, 6100, 6000, 5),
            (A, 0, 3900, 4100, 4000, 5),  # 1.00 ok
            (H, 1, 6500, 6700, 6600, 0),  # mid 0.66
            (A, 1, 3900, 4100, 4000, 0),  # 0.40 -> 1.06: flagged
            (H, 2, 5000, 5000, 5000, 1),
            (A, 2, 4400, 4500, 4500, 1),  # 0.4450 -> 0.9450: flagged (exact .5c mid)
            (H, 3, 6000, 6000, 6000, 1),
            (A, 3, 4500, 4500, 4500, 1),  # 1.05 exactly: NOT flagged (strictly > 0.05)
        ]
    )
    ctx = _ctx(markets=_markets(GOOD_SETTLEMENT), bars=bars)
    n, flagged, note = check_pair_sum(ctx)
    assert (n, flagged.height) == (4, 2)
    assert flagged["sum_minus_1_e4"].to_list() == [600, -550]  # sorted by |deviation|
    assert "2 of 4 game-minutes flagged (50.00%)" in note
    assert ctx.stats["pair_sum"]["n_untraded_leg"] == 1

    result = next(r for r in run_checks(CHECKS, ctx) if r.name == "pair_sum")
    assert (result.passed, result.severity, result.n_failed) == (False, "warn", 2)


# -- (f) volume reconciliation: rounding is detected as such ------------------------------------
def test_volume_reconciliation_rounding_bound():
    bars = _bars([(H, 1, 5000, 5100, 5000, 13), (H, 2, 5000, 5100, 5000, 7)])
    trades = pl.DataFrame(
        [
            # minute ending T0+1min: raw 6.4 + 6.4 = 12.8 -> bar 13, trades round to 6 + 6 = 12
            ("t1", H, T0 + 10_000_000_000, 5000, 5000, 6, "yes", 1),
            ("t2", H, T0 + 20_000_000_000, 5000, 5000, 6, "no", 1),
            # minute ending T0+2min: exact match; a trade exactly on T0+2min belongs to it
            ("t3", H, T0 + 2 * NS_MIN, 5000, 5000, 7, "yes", 1),
        ],
        schema=SCHEMAS["trades"],
        orient="row",
    ).with_columns(pl.lit(14, pl.Int64).alias("week"))
    ctx = _ctx(markets=_markets(GOOD_SETTLEMENT), bars=bars, trades=trades)
    n, mism, _ = check_volume_reconciliation(ctx)
    assert (n, mism.height) == (2, 1)
    assert mism.row(0, named=True)["diff"] == -1 and mism["within_rounding"].all()


def test_render_report_has_required_sections():
    ctx = _ctx(markets=_markets(GOOD_SETTLEMENT), bars=_bars([(H, 0, 5900, 6100, 6000, 5)]))
    results = run_checks(CHECKS, ctx)
    md = render_report(
        ctx,
        results,
        game_map_quarantine=pl.DataFrame(schema={"event_ticker": pl.String, "reason": pl.String}),
        reasons=("NO_SCHEDULE_MATCH",),
        clean_quarantine=pl.DataFrame(
            schema={"dataset": pl.String, "reason": pl.String, "rows": pl.Int64}
        ),
        run_ts=datetime(2026, 12, 19, tzinfo=UTC),
    )
    for heading in ("# OddsBook Lake", "## Matching", "## Checks", "## Explanations"):
        assert heading in md
    assert "| NO_SCHEDULE_MATCH | 0 |" in md
    assert "match rate: 100.00%" in md
    assert "**Tie game 2026_14_CCC_DDD** (17-17)" in md


@pytest.mark.parametrize("check", CHECKS, ids=lambda c: c.name)
def test_every_check_runs_on_an_empty_lake(check):
    result = run_checks([check], _ctx())[0]
    assert "check raised" not in result.note
