import polars as pl

from lakekit.storage import write_raw_json
from oddsbook.pipeline import build_week_summary, missing_raw


def _frames():
    # Week 14: three decisive games (forecast p=[0.8, 0.6, 0.3], y=[1, 0, 0]) + one tie;
    # week 13: one game that must not leak into the week-14 summary.
    gids = ["2026_14_A_B", "2026_14_C_D", "2026_14_E_F", "2026_14_G_H", "2026_13_X_Y"]
    games = pl.DataFrame(
        {
            "game_id": gids,
            "season": [2026] * 5,
            "week": [14, 14, 14, 14, 13],
            "game_type": ["REG"] * 5,
            "away_team": ["A", "C", "E", "G", "X"],
            "home_team": ["B", "D", "F", "H", "Y"],
            "away_score": [10, 21, 30, 17, 0],
            "home_score": [20, 14, 3, 17, 7],
            "home_win": [True, False, False, False, True],
            "kickoff_ts_ns": [1, 2, 3, 4, 0],
        }
    )
    events = [f"EV{i}" for i in range(5)]
    game_map = pl.DataFrame(
        {
            "event_ticker": events,
            "game_id": gids,
            "home_market_ticker": [f"{e}-H" for e in events],
            "away_market_ticker": [f"{e}-A" for e in events],
            "season": [2026] * 5,
            "week": [14, 14, 14, 14, 13],
        }
    )
    # settlement: winner yes/10000, loser no/0; tie scalar 5000/5000. EV2 settles WRONG.
    res = {
        "EV0": (("yes", 10000), ("no", 0)),
        "EV1": (("no", 0), ("yes", 10000)),
        "EV2": (("yes", 10000), ("no", 0)),  # home F lost -> mismatch
        "EV3": (("scalar", 5000), ("scalar", 5000)),
        "EV4": (("yes", 10000), ("no", 0)),
    }
    mrows = []
    for e, wk in zip(events, [14, 14, 14, 14, 13], strict=True):
        (hr, hv), (ar, av) = res[e]
        mrows += [(f"{e}-H", e, hr, hv, 2026, wk), (f"{e}-A", e, ar, av, 2026, wk)]
    markets = pl.DataFrame(
        mrows,
        schema=["market_ticker", "event_ticker", "result", "settlement_value_e4", "season", "week"],
        orient="row",
    )
    gmq = pl.DataFrame(
        {
            "event_ticker": ["EVQ"],
            "reason": ["NO_SCHEDULE_MATCH"],
            "detail": ["x"],
            "season": [2026],
            "week": [14],
        }
    )
    game_probs = pl.DataFrame(
        {
            "game_id": gids[:3] + gids[4:],
            "season": [2026] * 4,
            "week": [14, 14, 14, 13],
            "home_team": ["B", "D", "F", "Y"],
            "away_team": ["A", "C", "E", "X"],
            "home_score": [20, 14, 3, 7],
            "away_score": [10, 21, 30, 0],
            "home_win": [True, False, False, True],
            "kalshi_home_p_1h": [0.8, 0.6, 0.3, 0.01],
            "vegas_home_p_mult": [0.7, 0.5, 0.45, 0.99],
        }
    )
    return dict(
        game_probs=game_probs,
        games=games,
        markets=markets,
        game_map=game_map,
        game_map_quarantine=gmq,
    )


def test_week_summary_contains_expected_numbers():
    text = build_week_summary(14, season=2026, **_frames())
    print(text)
    # Kalshi p=[0.8,0.6,0.3] y=[1,0,0] -> Brier 0.1633, log loss 0.4987 (week 13 row excluded)
    assert "Brier 0.1633" in text and "log loss 0.4987" in text
    # Vegas p=[0.7,0.5,0.45] -> Brier (0.09+0.25+0.2025)/3 = 0.1808
    assert "Brier 0.1808" in text
    assert "n=3 games" in text
    assert "4 nflverse games; 5 Kalshi events (8 markets)" not in text  # week 13 excluded
    assert "4 nflverse games; 4 Kalshi events (8 markets)" in text
    assert "4 events matched, 1 quarantined (match rate 80.0%)" in text
    assert "NO_SCHEDULE_MATCH=1" in text
    assert "2/3 decisive games settled" in text and "ties excluded: 1" in text
    # biggest gap: E at F, Kalshi 30.0% vs Vegas 45.0% (-15.0 pp); E won 30-3
    assert "E at F (2026_14_E_F)" in text and "-15.0 pp" in text
    assert "result: E won 30-3" in text


def test_week_summary_empty_week():
    text = build_week_summary(2, season=2026, **_frames())
    assert "0 events matched, 0 quarantined (match rate n/a)" in text
    assert "no game this week" in text


def test_missing_raw(tmp_path):
    assert missing_raw(tmp_path, 2026, 14, with_trades=True) == ["markets", "bars", "trades"]
    from lakekit.storage import partition_path

    mp = partition_path(tmp_path, "raw", "kalshi/markets", "markets.json", season=2026, week=14)
    write_raw_json([{"ticker": "T1"}, {"ticker": "T2"}], mp)
    assert missing_raw(tmp_path, 2026, 14, with_trades=False) == ["bars"]
    for t in ("T1", "T2"):
        bp = partition_path(
            tmp_path, "raw", "kalshi/bars", "bars.json", season=2026, week=14, market=t
        )
        write_raw_json([], bp)
    assert missing_raw(tmp_path, 2026, 14, with_trades=False) == []
    assert missing_raw(tmp_path, 2026, 14, with_trades=True) == ["trades"]
