"""Kalshi ingest: event discovery from the nflverse schedule, markets, 1-minute bars, trades.

Routing (CLAUDE.md "Verified source facts"): markets settled before ``historical_cutoff`` exist
ONLY under ``/historical/*``; live endpoints 404 on them and vice versa. Each request is routed
by (expected) close time vs the cutoff; on a 404 the other era is tried once before the unit of
work fails. ``/markets/trades`` is the exception: for a pre-cutoff market it answers HTTP 200
with zero trades rather than 404, so for trades an *empty* result also triggers the one retry.

Raw layout (all via :func:`lakekit.storage.partition_path`)::

    raw/kalshi/events/season=S/week=W/events.json          discovery record per game
    raw/kalshi/markets/season=S/week=W/markets.json        market dicts, sorted by ticker
    raw/kalshi/bars/season=S/week=W/market=T/bars.json     candlesticks, sorted by end_period_ts
    raw/kalshi/trades/season=S/week=W/market=T/trades.json trades, sorted by created_time
"""

from __future__ import annotations

import itertools
import logging
import re
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import httpx
import polars as pl

from lakekit.conventions import NS_PER_S, iso_to_ns
from lakekit.http import HttpClient, HttpStatusError, PaginationError, RetryExhaustedError
from lakekit.storage import is_done, partition_path, read_marker, read_raw_json, write_raw_json
from oddsbook.ingest.nflverse import week_for_date
from oddsbook.netenv import env_transport

log = logging.getLogger(__name__)

LIVE = "live"
HISTORICAL = "historical"
ERAS = (LIVE, HISTORICAL)

MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")
EVENT_TICKER_RE = re.compile(r"^(?P<series>[A-Z0-9]+)-(?P<yy>\d{2})(?P<mon>[A-Z]{3})(?P<dd>\d{2})")

# Market close is roughly kickoff + 3-4 h. Only used to pick the *first* era to try; the 404
# fallback covers games near the cutoff.
CLOSE_HINT_AFTER_KICKOFF_NS = 4 * 3600 * NS_PER_S
CANDLE_CHUNK_S = 24 * 3600
PAGE_LIMIT = 1000

# Errors that fail one unit of work (logged + listed), never the whole run.
UNIT_ERRORS = (HttpStatusError, RetryExhaustedError, PaginationError, httpx.HTTPError, ValueError)


class NotFoundError(RuntimeError):
    """Both eras answered 404 for a resource."""


def other_era(era: str) -> str:
    return HISTORICAL if era == LIVE else LIVE


# --------------------------------------------------------------------------------------------
# Client
# --------------------------------------------------------------------------------------------
@dataclass
class Route:
    """Era state for one unit of work: start era plus whether the single fallback is used."""

    era: str
    fell_back: bool = False

    def fall_back(self, what: str) -> bool:
        if self.fell_back:
            return False
        self.fell_back = True
        old, self.era = self.era, other_era(self.era)
        log.info("%s: %s endpoint said not found; falling back to %s", what, old, self.era)
        return True


class KalshiClient:
    """Thin Kalshi wrapper over :class:`lakekit.http.HttpClient` with era routing."""

    def __init__(self, http: HttpClient, series: str, historical_cutoff_ns: int) -> None:
        self.http = http
        self.series = series
        self.cutoff_ns = historical_cutoff_ns

    @classmethod
    def from_config(
        cls,
        cfg: Mapping[str, Any],
        *,
        transport: httpx.BaseTransport | None = None,
        **http_kwargs: Any,
    ) -> KalshiClient:
        k = cfg["kalshi"]
        http = HttpClient(
            k["base_url"],
            float(k["max_rps"]),
            headers={"Accept": "application/json", "User-Agent": "oddsbook-ingest/0.1"},
            transport=transport if transport is not None else env_transport(k["base_url"]),
            **http_kwargs,
        )
        return cls(http, k["series_ticker"], iso_to_ns(k["historical_cutoff"]))

    def close(self) -> None:
        self.http.close()

    def __enter__(self) -> KalshiClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- routing ----------------------------------------------------------------------------
    def era_for(self, close_ns: int) -> str:
        return HISTORICAL if close_ns < self.cutoff_ns else LIVE

    def _paths(self, kind: str, ticker: str) -> dict[str, str]:
        if kind == "market":
            return {LIVE: f"/markets/{ticker}", HISTORICAL: f"/historical/markets/{ticker}"}
        if kind == "candles":
            return {
                LIVE: f"/series/{self.series}/markets/{ticker}/candlesticks",
                HISTORICAL: f"/historical/markets/{ticker}/candlesticks",
            }
        if kind == "trades":
            return {LIVE: "/markets/trades", HISTORICAL: "/historical/trades"}
        raise ValueError(f"unknown kind {kind!r}")

    def _routed_get(
        self, kind: str, ticker: str, route: Route, params: Mapping[str, Any] | None = None
    ) -> Any:
        """GET from ``route.era``; on 404 switch era once (mutating ``route``) and retry."""
        while True:
            path = self._paths(kind, ticker)[route.era]
            resp = self.http.request("GET", path, params=params)
            if resp.status_code == 404:
                if route.fall_back(f"{kind} {ticker}"):
                    continue
                raise NotFoundError(f"{kind} {ticker}: HTTP 404 from both live and historical")
            if not resp.is_success:
                raise HttpStatusError("GET", path, resp.status_code, resp.text)
            return resp.json()

    # -- endpoints --------------------------------------------------------------------------
    def get_event(self, event_ticker: str) -> dict[str, Any] | None:
        """``GET /events/{ticker}`` body (works for both eras), or ``None`` on 404."""
        resp = self.http.request("GET", f"/events/{event_ticker}")
        if resp.status_code == 404:
            return None
        if not resp.is_success:
            raise HttpStatusError("GET", f"/events/{event_ticker}", resp.status_code, resp.text)
        return resp.json()

    def get_market(self, ticker: str, close_hint_ns: int) -> tuple[dict[str, Any], str]:
        """Market object and the era that served it."""
        route = Route(self.era_for(close_hint_ns))
        body = self._routed_get("market", ticker, route)
        market = body.get("market") if isinstance(body, dict) else None
        if not isinstance(market, dict):
            raise ValueError(f"market {ticker}: response has no 'market' object")
        return market, route.era

    def get_candles(
        self, ticker: str, start_s: int, end_s: int, close_ns: int, *, period: int = 1
    ) -> tuple[list[dict[str, Any]], str]:
        """1-minute candles over [start_s, end_s] in <=24 h chunks, deduped by end_period_ts."""
        route = Route(self.era_for(close_ns))
        merged: dict[int, dict[str, Any]] = {}
        for lo in range(start_s, end_s, CANDLE_CHUNK_S):
            hi = min(lo + CANDLE_CHUNK_S, end_s)
            params = {"start_ts": lo, "end_ts": hi, "period_interval": period}
            body = self._routed_get("candles", ticker, route, params)
            candles = body.get("candlesticks") if isinstance(body, dict) else None
            if candles is None:
                raise ValueError(f"candles {ticker}: response has no 'candlesticks' key")
            for c in candles:
                merged.setdefault(int(c["end_period_ts"]), c)
        return [merged[k] for k in sorted(merged)], route.era

    def get_trades(self, ticker: str, close_ns: int) -> tuple[list[dict[str, Any]], str]:
        """All trades for ``ticker``. 404 *or* an empty answer -> try the other era once."""
        first = self.era_for(close_ns)
        params = {"ticker": ticker, "limit": PAGE_LIMIT}
        empty_eras: list[str] = []
        for era in (first, other_era(first)):
            path = self._paths("trades", ticker)[era]
            try:
                trades = list(self.http.paginate(path, params, "trades"))
            except HttpStatusError as exc:
                if exc.status != 404:
                    raise
                log.info("trades %s: %s endpoint said not found", ticker, era)
                continue
            if trades:
                trades.sort(key=lambda t: (t.get("created_time", ""), t.get("trade_id", "")))
                return trades, era
            log.info("trades %s: %s endpoint returned 0 trades", ticker, era)
            empty_eras.append(era)
        if not empty_eras:
            raise NotFoundError(f"trades {ticker}: HTTP 404 from both live and historical")
        return [], empty_eras[0]

    def iter_settled_markets(self, max_pages: int | None = 200) -> Iterator[dict[str, Any]]:
        params = {"series_ticker": self.series, "status": "settled", "limit": PAGE_LIMIT}
        return self.http.paginate("/markets", params, "markets", max_pages=max_pages)


# --------------------------------------------------------------------------------------------
# Event discovery
# --------------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Game:
    game_id: str
    season: int
    week: int
    gameday: date
    away: str
    home: str
    kickoff_ns: int

    @property
    def close_hint_ns(self) -> int:
        return self.kickoff_ns + CLOSE_HINT_AFTER_KICKOFF_NS


def games_from_df(df: pl.DataFrame) -> list[Game]:
    return [
        Game(
            game_id=r["game_id"],
            season=int(r["season"]),
            week=int(r["week"]),
            gameday=date.fromisoformat(r["gameday"]),
            away=r["away_team"],
            home=r["home_team"],
            kickoff_ns=int(r["kickoff_ns"]),
        )
        for r in df.iter_rows(named=True)
    ]


@dataclass(frozen=True)
class Candidate:
    event_ticker: str
    away_code: str
    home_code: str
    tier: str  # "primary" | "swapped" | "date-1" | "date+1"

    @property
    def market_tickers(self) -> list[str]:
        """Suffixes are the two code strings exactly as they appear in the event ticker."""
        return [f"{self.event_ticker}-{self.away_code}", f"{self.event_ticker}-{self.home_code}"]


def ticker_date(d: date) -> str:
    """``date(2026, 9, 9)`` -> ``"26SEP09"``."""
    return f"{d.year % 100:02d}{MONTHS[d.month - 1]}{d.day:02d}"


def parse_event_date(event_ticker: str) -> date | None:
    """Date encoded in an event ticker (``KXNFLGAME-26SEP09NESEA`` -> 2026-09-09), or None."""
    m = EVENT_TICKER_RE.match(event_ticker)
    if m is None or m["mon"] not in MONTHS:
        return None
    try:
        return date(2000 + int(m["yy"]), MONTHS.index(m["mon"]) + 1, int(m["dd"]))
    except ValueError:
        return None


def candidate_events(series: str, game: Game, variants: Mapping[str, list[str]]) -> list[Candidate]:
    """Candidate event tickers for ``game``, most likely first.

    ``primary``: ``<series>-<gameday ET><AWAY><HOME>`` over every code-variant combination
    (nflverse code first). Fallback tiers, only consulted if no primary candidate exists:
    ``swapped`` (HOME before AWAY, e.g. neutral-site games) and ``date-1``/``date+1``.
    """
    away_codes = list(variants.get(game.away, [game.away]))
    home_codes = list(variants.get(game.home, [game.home]))
    combos = list(itertools.product(away_codes, home_codes))
    out: list[Candidate] = []
    seen: set[str] = set()

    def add(d: date, first: str, second: str, a: str, h: str, tier: str) -> None:
        t = f"{series}-{ticker_date(d)}{first}{second}"
        if t not in seen:
            seen.add(t)
            out.append(Candidate(t, a, h, tier))

    for a, h in combos:
        add(game.gameday, a, h, a, h, "primary")
    for a, h in combos:
        add(game.gameday, h, a, a, h, "swapped")
    for delta, tier in ((-1, "date-1"), (1, "date+1")):
        for a, h in combos:
            add(game.gameday + timedelta(days=delta), a, h, a, h, tier)
    return out


@dataclass
class Discovery:
    """Outcome for one game: confirmed (``candidate``+``response``), miss, or error."""

    game: Game
    tried: list[str]
    candidate: Candidate | None = None
    response: dict[str, Any] | None = None
    error: str | None = None

    @property
    def status(self) -> str:
        if self.error is not None:
            return "error"
        return "confirmed" if self.candidate is not None else "miss"

    def record(self) -> dict[str, Any]:
        c = self.candidate
        return {
            "game_id": self.game.game_id,
            "season": self.game.season,
            "week": self.game.week,
            "gameday": self.game.gameday.isoformat(),
            "away_team": self.game.away,
            "home_team": self.game.home,
            "status": self.status,
            "event_ticker": c.event_ticker if c else None,
            "tier": c.tier if c else None,
            "away_code": c.away_code if c else None,
            "home_code": c.home_code if c else None,
            "market_tickers": c.market_tickers if c else [],
            "candidates_tried": self.tried,
            "response": self.response,
        }


def discover_events(
    client: KalshiClient, games: list[Game], variants: Mapping[str, list[str]]
) -> list[Discovery]:
    """Confirm one event ticker per game via ``GET /events/{ticker}``.

    Primary candidates are tried first; fallback tiers only if every primary candidate 404s.
    Stops at the first confirmed candidate.
    """
    out: list[Discovery] = []
    for game in games:
        disc = Discovery(game=game, tried=[])
        try:
            for cand in candidate_events(client.series, game, variants):
                disc.tried.append(cand.event_ticker)
                body = client.get_event(cand.event_ticker)
                if body is None:
                    continue
                disc.candidate, disc.response = cand, body
                break
        except UNIT_ERRORS as exc:
            disc.error = f"{type(exc).__name__}: {exc}"
        if disc.status == "confirmed":
            assert disc.candidate is not None
            note = "" if disc.candidate.tier == "primary" else f" (tier={disc.candidate.tier})"
            log.info("event  %s -> %s%s", game.game_id, disc.candidate.event_ticker, note)
        elif disc.status == "miss":
            log.warning("event  %s -> MISS (tried %s)", game.game_id, ", ".join(disc.tried))
        else:
            log.error("event  %s -> ERROR %s", game.game_id, disc.error)
        out.append(disc)
    return out


# --------------------------------------------------------------------------------------------
# Markets
# --------------------------------------------------------------------------------------------
@dataclass
class Failure:
    unit: str
    error: str


@dataclass
class MarketFetch:
    markets: list[dict[str, Any]] = field(default_factory=list)
    eras: dict[str, str] = field(default_factory=dict)
    failures: list[Failure] = field(default_factory=list)
    anomalies: list[str] = field(default_factory=list)


def fetch_markets(client: KalshiClient, found: list[Discovery]) -> MarketFetch:
    """Fetch the two markets of every confirmed event (one call each, era-routed)."""
    res = MarketFetch()
    for disc in found:
        if disc.candidate is None:
            continue
        expected = disc.candidate.market_tickers
        nested = sorted(m.get("ticker", "") for m in (disc.response or {}).get("markets") or [])
        if nested and nested != sorted(expected):
            res.anomalies.append(
                f"{disc.candidate.event_ticker}: event lists markets {nested}, "
                f"constructed {sorted(expected)}"
            )
        for ticker in expected:
            try:
                market, era = client.get_market(ticker, disc.game.close_hint_ns)
            except (NotFoundError, *UNIT_ERRORS) as exc:
                res.failures.append(Failure(ticker, f"{type(exc).__name__}: {exc}"))
                log.error("market %s -> FAILED %s", ticker, exc)
                continue
            if market.get("ticker") != ticker:
                res.failures.append(Failure(ticker, f"response ticker {market.get('ticker')!r}"))
                continue
            res.markets.append(market)
            res.eras[ticker] = era
            log.info("market %s <- %s (close %s)", ticker, era, market.get("close_time"))
    res.markets.sort(key=lambda m: m["ticker"])
    return res


def _events_path(root: Path, season: int, week: int) -> Path:
    return partition_path(root, "raw", "kalshi/events", "events.json", season=season, week=week)


def _markets_path(root: Path, season: int, week: int) -> Path:
    return partition_path(root, "raw", "kalshi/markets", "markets.json", season=season, week=week)


@dataclass
class WeekResult:
    week: int
    games: int
    status: str  # written | skipped | failed | dry-run
    events: int = 0
    misses: list[str] = field(default_factory=list)
    fallback_tiers: list[str] = field(default_factory=list)
    markets: int = 0
    eras: dict[str, int] = field(default_factory=dict)
    failures: list[Failure] = field(default_factory=list)
    anomalies: list[str] = field(default_factory=list)


def ingest_markets(
    client: KalshiClient,
    schedule: pl.DataFrame,
    weeks: list[int],
    *,
    root: Path,
    variants: Mapping[str, list[str]],
    limit_markets: int | None = None,
) -> list[WeekResult]:
    """Discover events and fetch markets, one week partition per unit of work.

    A week is skipped (no network) when its markets partition is done. A week with any
    discovery *error* or market failure is not written, so a re-run retries it; genuine misses
    (every candidate 404) are recorded in events.json and do not block the week.
    With ``limit_markets`` (smoke run) nothing is written.
    """
    results: list[WeekResult] = []
    budget = limit_markets
    for week in weeks:
        week_games = games_from_df(schedule.filter(pl.col("week") == week))
        if not week_games:
            results.append(
                WeekResult(week, 0, "failed", failures=[Failure(f"week {week}", "no games")])
            )
            continue
        season = week_games[0].season
        ev_path, mk_path = _events_path(root, season, week), _markets_path(root, season, week)
        if budget is None and is_done(mk_path) and is_done(ev_path):
            results.append(_summarise_done_week(week, len(week_games), ev_path, mk_path))
            log.info("week %d: markets partition already done; skipped", week)
            continue
        if budget is not None:
            week_games = week_games[: max(0, (budget + 1) // 2)]
            if not week_games:
                break
        log.info("week %d: discovering %d games", week, len(week_games))
        found = discover_events(client, week_games, variants)
        wr = WeekResult(week, len(week_games), "failed")
        wr.events = sum(d.status == "confirmed" for d in found)
        wr.misses = [d.game.game_id for d in found if d.status == "miss"]
        wr.fallback_tiers = [
            f"{d.game.game_id}:{d.candidate.tier}"
            for d in found
            if d.candidate is not None and d.candidate.tier != "primary"
        ]
        wr.failures = [Failure(d.game.game_id, d.error) for d in found if d.error is not None]
        fetched = fetch_markets(client, found)
        wr.markets = len(fetched.markets)
        wr.failures += fetched.failures
        wr.anomalies = fetched.anomalies
        for era in fetched.eras.values():
            wr.eras[era] = wr.eras.get(era, 0) + 1
        results.append(wr)
        if budget is not None:
            wr.status = "dry-run"
            budget -= wr.markets
            if budget <= 0:
                break
            continue
        if wr.failures:
            log.error("week %d: %d failure(s); partition NOT written", week, len(wr.failures))
            continue
        write_raw_json([d.record() for d in found], ev_path, overwrite=True)
        wr.status = write_raw_json(fetched.markets, mk_path, overwrite=True)
        log.info("week %d: %d events, %d markets -> %s", week, wr.events, wr.markets, mk_path)
    return results


def _summarise_done_week(week: int, n_games: int, ev_path: Path, mk_path: Path) -> WeekResult:
    records = read_raw_json(ev_path)
    marker = read_marker(mk_path) or {}
    wr = WeekResult(week, n_games, "skipped")
    wr.events = sum(r["status"] == "confirmed" for r in records)
    wr.misses = [r["game_id"] for r in records if r["status"] == "miss"]
    wr.fallback_tiers = [
        f"{r['game_id']}:{r['tier']}" for r in records if r.get("tier") not in (None, "primary")
    ]
    wr.markets = int(marker.get("row_count", 0))
    return wr


def confirmed_event_tickers(root: Path, season: int, weeks: list[int]) -> set[str]:
    """Event tickers recorded as confirmed in the raw events partitions."""
    out: set[str] = set()
    for week in weeks:
        p = _events_path(root, season, week)
        if is_done(p):
            out.update(r["event_ticker"] for r in read_raw_json(p) if r["status"] == "confirmed")
    return out


def load_markets(root: Path, season: int, weeks: list[int]) -> dict[int, list[dict[str, Any]]]:
    """Raw market dicts per week; weeks without a done partition are absent."""
    out: dict[int, list[dict[str, Any]]] = {}
    for week in weeks:
        p = _markets_path(root, season, week)
        if is_done(p):
            out[week] = read_raw_json(p)
    return out


# --------------------------------------------------------------------------------------------
# Cross-check against the live settled list
# --------------------------------------------------------------------------------------------
@dataclass
class CrossCheck:
    listed_markets: int = 0
    listed_events: int = 0
    close_min: str | None = None
    close_max: str | None = None
    in_weeks: int = 0
    missed: list[str] = field(default_factory=list)  # listed, in weeks, not discovered
    no_week: list[str] = field(default_factory=list)  # listed, date not inside any week
    error: str | None = None


def cross_check_settled(
    client: KalshiClient,
    confirmed: set[str] | None,
    schedule: pl.DataFrame,
    weeks: list[int],
) -> CrossCheck:
    """Page the live settled list; report Weeks-in-scope events discovery did not find.

    ``confirmed=None`` (dry run) lists and counts only; the missed-check is skipped.
    """
    cc = CrossCheck()
    events: set[str] = set()
    closes: list[str] = []
    try:
        for m in client.iter_settled_markets():
            cc.listed_markets += 1
            events.add(m.get("event_ticker", ""))
            if m.get("close_time"):
                closes.append(m["close_time"])
    except UNIT_ERRORS as exc:
        cc.error = f"{type(exc).__name__}: {exc}"
        log.error("cross-check: settled list failed: %s", cc.error)
    cc.listed_events = len(events)
    if closes:
        cc.close_min, cc.close_max = min(closes), max(closes)
    wanted = set(weeks)
    for et in sorted(events):
        d = parse_event_date(et)
        wk = week_for_date(d, schedule) if d is not None else None
        if wk is None:
            cc.no_week.append(et)
            continue
        if wk in wanted:
            cc.in_weeks += 1
            if confirmed is not None and et not in confirmed:
                cc.missed.append(f"{et} (week {wk})")
    for et in cc.missed:
        log.warning("cross-check: settled event not found by schedule construction: %s", et)
    return cc


# --------------------------------------------------------------------------------------------
# Bars and trades: one market = one unit of work
# --------------------------------------------------------------------------------------------
@dataclass
class UnitReport:
    written: int = 0
    skipped: int = 0
    rows: int = 0
    eras: dict[str, int] = field(default_factory=dict)
    failures: list[Failure] = field(default_factory=list)


def _per_market(
    dataset: str,
    filename: str,
    markets: dict[int, list[dict[str, Any]]],
    weeks: list[int],
    *,
    root: Path,
    season: int,
    fetch: Callable[[dict[str, Any], int], tuple[list[dict[str, Any]], str]],
    limit: int | None,
) -> UnitReport:
    rep = UnitReport()
    todo = [(w, m) for w in weeks for m in markets.get(w, [])]
    if limit is not None:
        todo = todo[:limit]
    for i, (week, market) in enumerate(todo, 1):
        ticker = market.get("ticker", "?")
        path = partition_path(
            root, "raw", dataset, filename, season=season, week=week, market=ticker
        )
        if is_done(path):
            rep.skipped += 1
            continue
        try:
            close_ns = iso_to_ns(market["close_time"])
            records, era = fetch(market, close_ns)
        except (NotFoundError, KeyError, TypeError, *UNIT_ERRORS) as exc:
            rep.failures.append(Failure(ticker, f"{type(exc).__name__}: {exc}"))
            log.error("%s %s -> FAILED %s", dataset, ticker, exc)
            continue
        write_raw_json(records, path)
        rep.written += 1
        rep.rows += len(records)
        rep.eras[era] = rep.eras.get(era, 0) + 1
        log.info("[%d/%d] %s %s <- %s: %d rows", i, len(todo), dataset, ticker, era, len(records))
    return rep


def fetch_bars(
    client: KalshiClient,
    markets: dict[int, list[dict[str, Any]]],
    weeks: list[int],
    *,
    root: Path,
    season: int,
    window_hours: int,
    limit: int | None = None,
) -> UnitReport:
    """1-minute candles over [close - window_hours, close] for every market in ``weeks``."""

    def fetch(market: dict[str, Any], close_ns: int) -> tuple[list[dict[str, Any]], str]:
        end_s = close_ns // NS_PER_S
        return client.get_candles(market["ticker"], end_s - window_hours * 3600, end_s, close_ns)

    return _per_market(
        "kalshi/bars",
        "bars.json",
        markets,
        weeks,
        root=root,
        season=season,
        fetch=fetch,
        limit=limit,
    )


def fetch_trades(
    client: KalshiClient,
    markets: dict[int, list[dict[str, Any]]],
    weeks: list[int],
    *,
    root: Path,
    season: int,
    limit: int | None = None,
) -> UnitReport:
    """All trades for every market in ``weeks`` (callers pass weeks ∩ trades_weeks)."""

    def fetch(market: dict[str, Any], close_ns: int) -> tuple[list[dict[str, Any]], str]:
        return client.get_trades(market["ticker"], close_ns)

    return _per_market(
        "kalshi/trades",
        "trades.json",
        markets,
        weeks,
        root=root,
        season=season,
        fetch=fetch,
        limit=limit,
    )
