"""Kalshi event-ticker parsing: ``KXNFLGAME-26SEP09NESEA`` -> (2026-09-09, "NE", "SEA").

The team block is two 2-3 letter codes concatenated with no separator, so it is split every
structurally possible way and a split is valid only if both halves canonicalise (to different
teams). Exactly one valid split is required.
"""

from __future__ import annotations

import re
from datetime import date
from typing import NamedTuple

from oddsbook.matching.teams import TeamCodes, default_team_codes

MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
CODE_LEN = (2, 3)

UNPARSEABLE_TICKER = "UNPARSEABLE_TICKER"
AMBIGUOUS_TICKER = "AMBIGUOUS_TICKER"
UNKNOWN_TEAM_CODE = "UNKNOWN_TEAM_CODE"

_EVENT_RE = re.compile(
    r"^(?P<series>[A-Z0-9]+)-(?P<yy>\d{2})(?P<mon>[A-Z]{3})(?P<dd>\d{2})(?P<block>[A-Z]+)$"
)


class TickerParseError(ValueError):
    """Ticker could not be parsed; ``reason`` is one of the quarantine reason codes."""

    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}")


class ParsedTicker(NamedTuple):
    game_date: date
    code_a: str  # first code as written in the ticker (AWAY in every example seen)
    code_b: str  # second code as written (HOME in every example seen)


def _splits(block: str) -> list[tuple[str, str]]:
    return [(block[:i], block[i:]) for i in CODE_LEN if len(block) - i in CODE_LEN]


def parse_event_ticker(
    ticker: str, *, teams: TeamCodes | None = None, series: str | None = None
) -> ParsedTicker:
    """Parse an event ticker into ``(game_date, code_a, code_b)`` with the raw ticker codes.

    Raises :class:`TickerParseError` with reason ``UNPARSEABLE_TICKER`` (bad shape / date /
    series / block length), ``UNKNOWN_TEAM_CODE`` (no split where both codes are known) or
    ``AMBIGUOUS_TICKER`` (more than one valid split).
    """
    teams = teams or default_team_codes()
    m = _EVENT_RE.match(ticker or "")
    if m is None:
        raise TickerParseError(UNPARSEABLE_TICKER, f"{ticker!r} does not match SERIES-YYMONDDTEAMS")
    if series is not None and m["series"] != series:
        raise TickerParseError(UNPARSEABLE_TICKER, f"series {m['series']!r} != {series!r}")
    if m["mon"] not in MONTHS:
        raise TickerParseError(UNPARSEABLE_TICKER, f"unknown month {m['mon']!r} in {ticker!r}")
    try:
        game_date = date(2000 + int(m["yy"]), MONTHS.index(m["mon"]) + 1, int(m["dd"]))
    except ValueError as exc:
        raise TickerParseError(UNPARSEABLE_TICKER, f"invalid date in {ticker!r}: {exc}") from exc

    block = m["block"]
    splits = _splits(block)
    if not splits:
        raise TickerParseError(
            UNPARSEABLE_TICKER, f"team block {block!r} cannot be split into two 2-3 letter codes"
        )
    valid: list[tuple[str, str]] = []
    unknown: list[str] = []
    for a, b in splits:
        ca, cb = teams.try_canonical(a), teams.try_canonical(b)
        if ca is not None and cb is not None and ca != cb:
            valid.append((a, b))
        else:
            unknown += [c for c, cc in ((a, ca), (b, cb)) if cc is None]
    if len(valid) > 1:
        shown = ", ".join(f"{a}+{b}" for a, b in valid)
        raise TickerParseError(AMBIGUOUS_TICKER, f"team block {block!r} splits as {shown}")
    if not valid:
        if unknown:
            raise TickerParseError(
                UNKNOWN_TEAM_CODE,
                f"team block {block!r}: no split with two known codes "
                f"(unknown: {', '.join(sorted(set(unknown)))})",
            )
        raise TickerParseError(UNPARSEABLE_TICKER, f"team block {block!r} names one team twice")
    a, b = valid[0]
    return ParsedTicker(game_date, a, b)
