from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from lakekit.quality import assert_schema
from oddsbook.clean import tables as t
from oddsbook.matching import game_map as gm
from oddsbook.matching.teams import TeamCodes

FIX = Path(__file__).parent / "fixtures"
ING = 1_700_000_000_000_000_000


def market(event: str, code: str) -> dict[str, Any]:
    base = json.loads((FIX / "market_historical.json").read_text())["market"]
    return base | {"ticker": f"{event}-{code}", "event_ticker": event}


def markets_df(*events: tuple[str, list[str]], week: int = 1) -> pl.DataFrame:
    recs = [market(ev, c) for ev, codes in events for c in codes]
    out = t.clean_markets(recs, season=2026, week=week, ingested_at_ns=ING)
    assert out.quarantine.height == 0
    return out.clean


@pytest.fixture(scope="module")
def games() -> pl.DataFrame:
    rows = pl.read_csv(FIX / "games_2026_sample.csv", infer_schema_length=0).to_dicts()
    return t.clean_games(rows, ingested_at_ns=ING).clean


def only(res: gm.MatchResult, event: str) -> dict[str, Any]:
    m = res.matched.filter(pl.col("event_ticker") == event)
    q = res.quarantine.filter(pl.col("event_ticker") == event)
    assert m.height + q.height == 1
    return (m if m.height else q).row(0, named=True)


def test_match_real_ticker_home_away(games):
    ev = "KXNFLGAME-26SEP09NESEA"
    res = gm.match_events(markets_df((ev, ["NE", "SEA"])), games, series="KXNFLGAME")
    row = only(res, ev)
    assert row["game_id"] == "2026_01_NE_SEA"
    assert row["home_market_ticker"] == f"{ev}-SEA"
    assert row["away_market_ticker"] == f"{ev}-NE"
    assert row["match_method"] == "exact"
    assert (row["season"], row["week"]) == (2026, 1)
    assert res.match_rate == 1.0
    assert_schema(res.matched.drop("season", "week"), gm.GAME_MAP_SCHEMA)


def test_match_kalshi_alias_jac(games):
    ev = "KXNFLGAME-26SEP13CLEJAC"
    row = only(gm.match_events(markets_df((ev, ["CLE", "JAC"])), games), ev)
    assert row["game_id"] == "2026_01_CLE_JAX"
    assert row["home_market_ticker"] == f"{ev}-JAC"


def test_match_swapped_order_and_date_tolerance(games):
    swapped = "KXNFLGAME-26SEP14KCDEN"  # DEN @ KC written HOME first
    off_by_one = "KXNFLGAME-26SEP15DENKC"
    res = gm.match_events(markets_df((swapped, ["KC", "DEN"]), (off_by_one, ["DEN", "KC"])), games)
    # Both claim 2026_01_DEN_KC -> neither can be trusted.
    assert res.matched.height == 0
    assert set(res.quarantine["reason"]) == {gm.MULTIPLE_MATCHES}

    res1 = gm.match_events(markets_df((swapped, ["KC", "DEN"])), games)
    assert only(res1, swapped)["match_method"] == "swapped"
    assert only(res1, swapped)["home_market_ticker"] == f"{swapped}-KC"
    res2 = gm.match_events(markets_df((off_by_one, ["DEN", "KC"])), games)
    assert only(res2, off_by_one)["match_method"] == "exact+date_pm1"


def test_fake_event_no_schedule_match(games):
    far = "KXNFLGAME-26SEP13NESEA"  # NE@SEA was Sep 9: 4 days off
    never = "KXNFLGAME-26SEP13ARIBUF"  # these teams do not meet in the schedule
    res = gm.match_events(markets_df((far, ["NE", "SEA"]), (never, ["ARI", "BUF"])), games)
    assert res.matched.height == 0
    for ev in (far, never):
        assert only(res, ev)["reason"] == gm.NO_SCHEDULE_MATCH
    assert "nearest: 2026_01_NE_SEA" in only(res, far)["detail"]


def test_game_not_completed(games):
    unplayed = games.with_columns(
        pl.when(pl.col("game_id") == "2026_05_PHI_JAX").then(None).otherwise(pl.col(c)).alias(c)
        for c in ("home_score", "away_score")
    )
    ev = "KXNFLGAME-26OCT11PHIJAC"
    res = gm.match_events(markets_df((ev, ["PHI", "JAC"]), week=5), unplayed)
    row = only(res, ev)
    assert row["reason"] == gm.GAME_NOT_COMPLETED
    assert (row["season"], row["week"]) == (2026, 5)  # partitioned by the markets' week


def test_tie_game_is_completed_and_matches(games):
    tie = games.with_columns(
        pl.when(pl.col("game_id") == "2026_05_PHI_JAX")
        .then(pl.lit(27, dtype=pl.Int64))
        .otherwise(pl.col(c))
        .alias(c)
        for c in ("home_score", "away_score")
    )
    ev = "KXNFLGAME-26OCT11PHIJAC"
    assert only(gm.match_events(markets_df((ev, ["PHI", "JAC"])), tie), ev)["game_id"] == (
        "2026_05_PHI_JAX"
    )


def test_market_count_and_bad_suffix(games):
    one = "KXNFLGAME-26SEP13CHICAR"
    wrong = "KXNFLGAME-26SEP13TBCIN"
    unknown = "KXNFLGAME-26SEP13NODET"
    res = gm.match_events(
        markets_df((one, ["CAR"]), (wrong, ["TB", "KC"]), (unknown, ["NO", "ZZ"])), games
    )
    assert only(res, one)["reason"] == gm.MARKET_COUNT_NOT_2
    assert only(res, wrong)["reason"] == gm.UNKNOWN_TEAM_CODE
    assert only(res, unknown)["reason"] == gm.UNKNOWN_TEAM_CODE


def test_unparseable_and_ambiguous_tickers(games):
    tc = TeamCodes.build(
        ["NE", "SEA", "AB", "ABC", "CDE", "DE"], kalshi={}
    )  # synthetic: ABCDE is ambiguous
    res = gm.match_events(
        markets_df(("KXNFLGAME-26SEP13ABCDE", ["AB", "CDE"]), ("KXNFLGAME-XX", ["A", "B"])),
        games.filter(pl.col("game_id") == "2026_01_NE_SEA"),
        teams=tc,
    )
    reasons = dict(zip(res.quarantine["event_ticker"], res.quarantine["reason"], strict=True))
    assert reasons == {
        "KXNFLGAME-26SEP13ABCDE": gm.AMBIGUOUS_TICKER,
        "KXNFLGAME-XX": gm.UNPARSEABLE_TICKER,
    }


def test_every_event_accounted_for(games):
    evs = [
        ("KXNFLGAME-26SEP09NESEA", ["NE", "SEA"]),
        ("KXNFLGAME-26SEP13CLEJAC", ["CLE", "JAC"]),
        ("KXNFLGAME-26SEP13ARIBUF", ["ARI", "BUF"]),
        ("KXNFLGAME-26SEP13CHICAR", ["CAR"]),
    ]
    res = gm.match_events(markets_df(*evs), games)
    assert res.events_in == 4
    assert res.matched.height == 2 and res.quarantine.height == 2
    assert set(res.quarantine["reason"]) <= set(gm.REASONS)
