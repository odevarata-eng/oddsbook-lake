from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest

from oddsbook.matching.teams import TeamCodes, UnknownTeamCodeError, canonical, default_team_codes

FIX = Path(__file__).parent / "fixtures"


def test_32_canonical_nflverse_codes():
    tc = default_team_codes()
    assert len(tc.codes) == 32
    games = pl.read_csv(FIX / "games_2026_sample.csv", infer_schema_length=0)
    for code in set(games["home_team"]) | set(games["away_team"]):
        assert code in tc.codes and canonical(code) == code


@pytest.mark.parametrize(
    ("code", "expected"),
    [
        ("JAC", "JAX"),  # Kalshi -> nflverse
        ("JAX", "JAX"),  # nflverse -> itself
        ("LAR", "LA"),
        ("LA", "LA"),
        ("LAC", "LAC"),  # Chargers are not an alias of anything
        ("WSH", "WAS"),
        ("WAS", "WAS"),
        ("LV", "LV"),
        ("sea", "SEA"),
    ],
)
def test_alias_resolution(code, expected):
    assert canonical(code) == expected


def test_kalshi_code_reverse_direction():
    tc = default_team_codes()
    assert tc.kalshi_code("JAX") == "JAC"
    assert tc.kalshi_code("JAC") == "JAC"
    assert tc.kalshi_code("LA") == "LAR"
    assert tc.kalshi_code("WAS") == "WAS"


def test_unknown_code_raises():
    with pytest.raises(UnknownTeamCodeError, match="'XYZ'"):
        canonical("XYZ")
    assert default_team_codes().try_canonical("XYZ") is None


def test_config_validation():
    with pytest.raises(ValueError, match="not canonical"):
        TeamCodes.build(["AB"], {"XX": "ZZ"})
    with pytest.raises(ValueError, match="shadows"):
        TeamCodes.build(["AB", "CD"], {"AB": "CD"})
    with pytest.raises(ValueError, match="quote it"):
        TeamCodes.build(["AB", False])  # what an unquoted `NO:` key becomes in YAML


def test_new_orleans_survives_yaml():
    assert canonical("NO") == "NO"
    assert "NO" in default_team_codes().codes
