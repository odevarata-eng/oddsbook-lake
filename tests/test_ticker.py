from __future__ import annotations

import itertools
import json
from datetime import date
from pathlib import Path

import pytest

from oddsbook.matching.teams import TeamCodes, canonical, default_team_codes
from oddsbook.matching.ticker import (
    AMBIGUOUS_TICKER,
    UNKNOWN_TEAM_CODE,
    UNPARSEABLE_TICKER,
    TickerParseError,
    parse_event_ticker,
)

FIX = Path(__file__).parent / "fixtures"


def fixture_event_tickers() -> set[str]:
    out = set()
    for name in ("market_historical.json", "markets_page.json", "event_pre_cutoff.json"):
        body = json.loads((FIX / name).read_text())
        items = body.get("markets") or []
        for obj in [body.get("market"), body.get("event"), *items]:
            if obj and obj.get("event_ticker"):
                out.add(obj["event_ticker"])
    return out


@pytest.mark.parametrize(
    ("ticker", "expected", "canon"),
    [
        ("KXNFLGAME-26SEP09NESEA", (date(2026, 9, 9), "NE", "SEA"), ("NE", "SEA")),
        ("KXNFLGAME-26DEC14PITJAC", (date(2026, 12, 14), "PIT", "JAC"), ("PIT", "JAX")),
        ("KXNFLGAME-26DEC17SFLAC", (date(2026, 12, 17), "SF", "LAC"), ("SF", "LAC")),
    ],
)
def test_parse_real_fixture_tickers(ticker, expected, canon):
    assert ticker in fixture_event_tickers()  # really taken from captured API responses
    parsed = parse_event_ticker(ticker, series="KXNFLGAME")
    assert parsed == expected
    assert (parsed.game_date, parsed.code_a, parsed.code_b) == expected
    assert (canonical(parsed.code_a), canonical(parsed.code_b)) == canon


def test_every_real_team_pair_parses_unambiguously():
    tc = default_team_codes()
    kalshi = sorted({tc.kalshi_code(c) for c in tc.codes})
    for a, b in itertools.permutations(kalshi, 2):
        p = parse_event_ticker(f"KXNFLGAME-26SEP13{a}{b}")
        assert (p.code_a, p.code_b) == (a, b)


def test_ambiguous_split():
    # "ABCDE" = AB+CDE = ABC+DE
    tc = TeamCodes.build(["AB", "ABC", "CDE", "DE"])
    with pytest.raises(TickerParseError) as ei:
        parse_event_ticker("SER-26SEP13ABCDE", teams=tc)
    assert ei.value.reason == AMBIGUOUS_TICKER
    assert "AB+CDE" in ei.value.detail and "ABC+DE" in ei.value.detail


@pytest.mark.parametrize(
    ("ticker", "reason"),
    [
        ("KXNFLGAME-26SEP13NEXYZ", UNKNOWN_TEAM_CODE),
        ("KXNFLGAME-26SEP13QQZZ", UNKNOWN_TEAM_CODE),
        ("garbage", UNPARSEABLE_TICKER),
        ("", UNPARSEABLE_TICKER),
        ("KXNFLGAME-26SEP09NESEA-SEA", UNPARSEABLE_TICKER),  # a market, not an event
        ("KXNFLGAME-26SEP09NESEAXX", UNPARSEABLE_TICKER),  # 7-letter block
        ("KXNFLGAME-26SEP09NEX", UNPARSEABLE_TICKER),  # 3-letter block
        ("KXNFLGAME-26FOO09NESEA", UNPARSEABLE_TICKER),  # bad month
        ("KXNFLGAME-26FEB30NESEA", UNPARSEABLE_TICKER),  # bad day
        ("KXNFLGAME-26SEP09NENE", UNPARSEABLE_TICKER),  # same team twice
        ("KXNBAGAME-26SEP09NESEA", UNPARSEABLE_TICKER),  # wrong series
    ],
)
def test_parse_failures(ticker, reason):
    with pytest.raises(TickerParseError) as ei:
        parse_event_ticker(ticker, series="KXNFLGAME")
    assert ei.value.reason == reason
