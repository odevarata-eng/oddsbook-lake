"""Match Kalshi events (from ``clean/markets``) to nflverse games (``clean/games``).

An event matches a game when the SET of canonical team codes in its ticker equals
``{home_team, away_team}`` and the ticker date is within ``date_tolerance_days`` of the kickoff
date in US Eastern time. Only REG games are candidates. Each of the event's exactly-two markets
is assigned to home/away by canonicalising its ticker suffix.

Outputs (each event lands in exactly one): ``final/game_map`` and ``quarantine/game_map`` with a
``reason`` from :data:`REASONS`. A game claimed by more than one event sends all of those events
to quarantine as ``MULTIPLE_MATCHES``.

``match_method``: ``exact`` (ticker order AWAY then HOME, same date), ``swapped`` (HOME then
AWAY), with ``+date_pm1`` appended when the ticker date is one day off the ET kickoff date.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl

from lakekit.conventions import NS_PER_S
from oddsbook.matching.teams import TeamCodes, default_team_codes
from oddsbook.matching.ticker import (
    AMBIGUOUS_TICKER,
    UNKNOWN_TEAM_CODE,
    UNPARSEABLE_TICKER,
    TickerParseError,
    parse_event_ticker,
)

ET = ZoneInfo("America/New_York")

NO_SCHEDULE_MATCH = "NO_SCHEDULE_MATCH"
MULTIPLE_MATCHES = "MULTIPLE_MATCHES"
GAME_NOT_COMPLETED = "GAME_NOT_COMPLETED"
MARKET_COUNT_NOT_2 = "MARKET_COUNT_NOT_2"
REASONS = (
    UNPARSEABLE_TICKER,
    AMBIGUOUS_TICKER,
    UNKNOWN_TEAM_CODE,
    NO_SCHEDULE_MATCH,
    MULTIPLE_MATCHES,
    GAME_NOT_COMPLETED,
    MARKET_COUNT_NOT_2,
)

GAME_MAP_SCHEMA: dict[str, Any] = {
    "event_ticker": pl.String,
    "game_id": pl.String,
    "home_market_ticker": pl.String,
    "away_market_ticker": pl.String,
    "match_method": pl.String,
    "ingested_at_ns": pl.Int64,
}
GAME_MAP_QUARANTINE_SCHEMA: dict[str, Any] = {
    "event_ticker": pl.String,
    "reason": pl.String,
    "detail": pl.String,
    "ingested_at_ns": pl.Int64,
}
PART_SCHEMA: dict[str, Any] = {"season": pl.Int64, "week": pl.Int64}


class _Reject(Exception):
    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        self.detail = detail


@dataclass
class MatchResult:
    matched: pl.DataFrame  # GAME_MAP_SCHEMA + season, week (partition keys)
    quarantine: pl.DataFrame  # GAME_MAP_QUARANTINE_SCHEMA + season, week
    events_in: int

    def __post_init__(self) -> None:
        if self.matched.height + self.quarantine.height != self.events_in:
            raise AssertionError(
                f"event accounting broken: {self.events_in} in != {self.matched.height} matched "
                f"+ {self.quarantine.height} quarantined"
            )

    @property
    def match_rate(self) -> float:
        return self.matched.height / self.events_in if self.events_in else 0.0


def et_date(ns: int) -> date:
    return datetime.fromtimestamp(ns // NS_PER_S, tz=UTC).astimezone(ET).date()


def _games_index(games: pl.DataFrame, teams: TeamCodes) -> dict[frozenset[str], list[dict]]:
    idx: dict[frozenset[str], list[dict]] = defaultdict(list)
    for g in games.filter(pl.col("game_type") == "REG").iter_rows(named=True):
        g = dict(g, kickoff_date=et_date(g["kickoff_ts_ns"]))
        g["home_c"], g["away_c"] = teams.canonical(g["home_team"]), teams.canonical(g["away_team"])
        idx[frozenset((g["home_c"], g["away_c"]))].append(g)
    return idx


def _match_one(
    event: str,
    mk: list[dict],
    idx: dict[frozenset[str], list[dict]],
    teams: TeamCodes,
    series: str | None,
    tol: int,
) -> tuple[dict, dict]:
    """-> (game row, map row) or raise _Reject."""
    try:
        d, code_a, code_b = parse_event_ticker(event, teams=teams, series=series)
    except TickerParseError as exc:
        raise _Reject(exc.reason, exc.detail) from None
    if len(mk) != 2:
        tickers = ", ".join(sorted(m["market_ticker"] for m in mk))
        raise _Reject(MARKET_COUNT_NOT_2, f"{len(mk)} market(s): {tickers}")
    ca, cb = teams.canonical(code_a), teams.canonical(code_b)
    same_teams = idx.get(frozenset((ca, cb)), [])
    cands = [g for g in same_teams if abs((g["kickoff_date"] - d).days) <= tol]
    if not cands:
        near = sorted(same_teams, key=lambda g: abs((g["kickoff_date"] - d).days))[:1]
        hint = f"; nearest: {near[0]['game_id']} on {near[0]['kickoff_date']}" if near else ""
        raise _Reject(
            NO_SCHEDULE_MATCH, f"no REG game {ca}/{cb} within {tol}d of {d.isoformat()}{hint}"
        )
    if len(cands) > 1:
        raise _Reject(MULTIPLE_MATCHES, "games: " + ", ".join(g["game_id"] for g in cands))
    g = cands[0]
    if g["home_score"] is None or g["away_score"] is None:
        raise _Reject(GAME_NOT_COMPLETED, f"{g['game_id']} has no final score")

    side: dict[str, str] = {}
    for m in mk:
        c = teams.try_canonical(m["team_code_raw"])
        if c is None:
            raise _Reject(UNKNOWN_TEAM_CODE, f"market {m['market_ticker']}: unknown suffix code")
        role = "home" if c == g["home_c"] else "away" if c == g["away_c"] else None
        if role is None or role in side:
            raise _Reject(
                UNKNOWN_TEAM_CODE,
                f"market {m['market_ticker']}: suffix {m['team_code_raw']!r} ({c}) does not "
                f"identify a distinct team of {g['game_id']}",
            )
        side[role] = m["market_ticker"]

    method = "exact" if (ca, cb) == (g["away_c"], g["home_c"]) else "swapped"
    if g["kickoff_date"] != d:
        method += "+date_pm1"
    return g, {
        "event_ticker": event,
        "game_id": g["game_id"],
        "home_market_ticker": side["home"],
        "away_market_ticker": side["away"],
        "match_method": method,
    }


def match_events(
    markets: pl.DataFrame,
    games: pl.DataFrame,
    *,
    teams: TeamCodes | None = None,
    series: str | None = None,
    date_tolerance_days: int = 1,
) -> MatchResult:
    """Match every distinct ``event_ticker`` in ``markets`` to at most one game."""
    teams = teams or default_team_codes()
    idx = _games_index(games, teams)
    by_event: dict[str, list[dict]] = defaultdict(list)
    for m in markets.iter_rows(named=True):
        by_event[m["event_ticker"]].append(m)

    matched: list[dict] = []
    quar: list[dict] = []
    for event in sorted(by_event):
        mk = by_event[event]
        lineage = max(int(m["ingested_at_ns"]) for m in mk)
        part = min((int(m["season"]), int(m["week"])) for m in mk)
        try:
            g, row = _match_one(event, mk, idx, teams, series, date_tolerance_days)
        except _Reject as rej:
            quar.append(
                {
                    "event_ticker": event,
                    "reason": rej.reason,
                    "detail": rej.detail,
                    "ingested_at_ns": lineage,
                    "season": part[0],
                    "week": part[1],
                }
            )
            continue
        row["ingested_at_ns"] = max(lineage, int(g["ingested_at_ns"]))
        row["season"], row["week"] = int(g["season"]), int(g["week"])
        matched.append(row)

    # One game, several events -> none of them can be trusted.
    claims: dict[str, list[str]] = defaultdict(list)
    for r in matched:
        claims[r["game_id"]].append(r["event_ticker"])
    dup = {gid: evs for gid, evs in claims.items() if len(evs) > 1}
    if dup:
        keep = []
        for r in matched:
            evs = dup.get(r["game_id"])
            if evs is None:
                keep.append(r)
                continue
            quar.append(
                {
                    "event_ticker": r["event_ticker"],
                    "reason": MULTIPLE_MATCHES,
                    "detail": f"game {r['game_id']} claimed by events: {', '.join(evs)}",
                    "ingested_at_ns": r["ingested_at_ns"],
                    "season": r["season"],
                    "week": r["week"],
                }
            )
        matched = keep

    return MatchResult(
        matched=pl.DataFrame(matched, schema={**GAME_MAP_SCHEMA, **PART_SCHEMA}),
        quarantine=pl.DataFrame(quar, schema={**GAME_MAP_QUARANTINE_SCHEMA, **PART_SCHEMA}),
        events_in=len(by_event),
    )
