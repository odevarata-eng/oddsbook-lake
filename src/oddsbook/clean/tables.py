"""Raw -> clean: typed ``markets``, ``minute_bars``, ``trades`` and ``games`` tables.

Each table is built from *completed* raw files only (``_SUCCESS`` marker present), so ``clean``
can run while an ingest is still writing (e.g. the bars backfill) and simply picks up more files
on the next run. Every output partition is rewritten atomically; partitions whose raw input has
disappeared are deleted, so re-running is always safe and the output is a pure function of raw.

Per partition: ``raw_in == clean + quarantine`` (asserted). Rows that cannot be typed go to
``data/quarantine/<table>`` with a ``reason`` code, a human ``detail`` and the raw record as JSON.
Duplicates (same ``trade_id``; same market + minute) are quarantined too, so they are counted.

Lineage: ``ingested_at_ns`` is the *raw* ingestion time (from the raw file's ``_SUCCESS`` marker,
or the raw nflverse column), i.e. when the data was fetched from the source.

Candle flavours (detected per candle by key presence in the ``price``/``yes_bid``/``yes_ask``
sub-objects):

* live (``/series/.../candlesticks``): ``close_dollars`` etc. as dollar strings; ``volume_fp``,
  ``open_interest_fp`` as decimal strings.
* historical (``/historical/.../candlesticks``): bare ``close`` etc.; ``volume``,
  ``open_interest``. Integer values are cents; string values are dollar decimals (what the real
  2026 historical data actually contains, e.g. ``"close": "0.3800"``). Any price outside
  [0, 1] dollars is quarantined, so a mis-scaled value can never pass silently.
"""

from __future__ import annotations

import functools
import json
import logging
import re
from collections import Counter
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass, field
from decimal import ROUND_HALF_EVEN, Decimal, InvalidOperation
from pathlib import Path
from typing import Any

import polars as pl

from lakekit.conventions import (
    PRICE_SCALE,
    cents_to_e4,
    dollars_str_to_e4,
    iso_to_ns,
    local_to_ns,
    unix_s_to_ns,
)
from lakekit.quality import assert_schema
from lakekit.storage import iter_done, partition_path, read_marker, read_raw_json
from oddsbook.lakeio import Part, sync_partitions

log = logging.getLogger(__name__)

ET = "America/New_York"

# -- quarantine reason codes -----------------------------------------------------------------
MALFORMED_RECORD = "MALFORMED_RECORD"
MISSING_FIELD = "MISSING_FIELD"
BAD_PRICE = "BAD_PRICE"
PRICE_OUT_OF_RANGE = "PRICE_OUT_OF_RANGE"
BAD_NUMBER = "BAD_NUMBER"
BAD_TIMESTAMP = "BAD_TIMESTAMP"
BAD_TICKER = "BAD_TICKER"
BAD_VALUE = "BAD_VALUE"
DUPLICATE_MARKET = "DUPLICATE_MARKET"
DUPLICATE_BAR = "DUPLICATE_BAR"
DUPLICATE_TRADE_ID = "DUPLICATE_TRADE_ID"
DUPLICATE_GAME_ID = "DUPLICATE_GAME_ID"

# -- schemas ---------------------------------------------------------------------------------
I64, I32, STR, BOOL = pl.Int64, pl.Int32, pl.String, pl.Boolean

MARKETS_SCHEMA: dict[str, Any] = {
    "market_ticker": STR,
    "event_ticker": STR,
    "team_code_raw": STR,
    "status": STR,
    "result": STR,
    "open_ts_ns": I64,
    "close_ts_ns": I64,
    "settlement_value_e4": I64,
    "last_price_e4": I64,
    "volume": I64,
    "season": I64,
    "week": I64,
    "ingested_at_ns": I64,
}
MINUTE_BARS_SCHEMA: dict[str, Any] = {
    "market_ticker": STR,
    "ts_ns": I64,
    "open_e4": I64,
    "high_e4": I64,
    "low_e4": I64,
    "close_e4": I64,
    "yes_bid_close_e4": I64,
    "yes_ask_close_e4": I64,
    "volume": I64,
    "open_interest": I64,
    "ingested_at_ns": I64,
}
TRADES_SCHEMA: dict[str, Any] = {
    "trade_id": STR,
    "market_ticker": STR,
    "ts_ns": I64,
    "yes_price_e4": I64,
    "no_price_e4": I64,
    "count": I64,
    "taker_side": STR,
    "ingested_at_ns": I64,
}
GAMES_SCHEMA: dict[str, Any] = {
    "game_id": STR,
    "season": I64,
    "week": I64,
    "game_type": STR,
    "kickoff_ts_ns": I64,
    "away_team": STR,
    "home_team": STR,
    "away_score": I64,
    "home_score": I64,
    "home_win": BOOL,
    "home_moneyline": I32,
    "away_moneyline": I32,
    "spread_line_e1": I64,
    "ingested_at_ns": I64,
}
QUARANTINE_SCHEMA: dict[str, Any] = {
    "source_file": STR,
    "record_key": STR,
    "reason": STR,
    "detail": STR,
    "raw_json": STR,
    "ingested_at_ns": I64,
}

SCHEMAS: dict[str, dict[str, Any]] = {
    "markets": MARKETS_SCHEMA,
    "minute_bars": MINUTE_BARS_SCHEMA,
    "trades": TRADES_SCHEMA,
    "games": GAMES_SCHEMA,
}
SORT_KEYS: dict[str, list[str]] = {
    "markets": ["market_ticker", "open_ts_ns"],
    "minute_bars": ["market_ticker", "ts_ns"],
    "trades": ["market_ticker", "ts_ns", "trade_id"],
    "games": ["kickoff_ts_ns", "game_id"],
}
TABLES = tuple(SCHEMAS)

SETTLEMENT_BY_RESULT = {"yes": PRICE_SCALE, "no": 0, "scalar": PRICE_SCALE // 2}


# --------------------------------------------------------------------------------------------
# Field converters (raise RowError -> the record is quarantined with that reason)
# --------------------------------------------------------------------------------------------
class RowError(ValueError):
    def __init__(self, reason: str, detail: str) -> None:
        self.reason = reason
        self.detail = detail
        super().__init__(f"{reason}: {detail}")


@functools.lru_cache(maxsize=1 << 16)
def _dollars(text: str) -> int:
    return dollars_str_to_e4(text)


def _in_range(e4: int, name: str, raw: Any) -> int:
    if not 0 <= e4 <= PRICE_SCALE:
        raise RowError(PRICE_OUT_OF_RANGE, f"{name}={raw!r} -> {e4} e4 is outside [0, 1] dollars")
    return e4


def dollars_e4(value: Any, name: str, *, nullable: bool = True) -> int | None:
    """``*_dollars`` decimal string -> e4. Only strings are accepted (exact conversion)."""
    if value is None:
        if nullable:
            return None
        raise RowError(MISSING_FIELD, f"{name} is null/missing")
    if not isinstance(value, str):
        raise RowError(BAD_PRICE, f"{name}={value!r}: expected a decimal string")
    try:
        e4 = _dollars(value)
    except ValueError as exc:
        raise RowError(BAD_PRICE, f"{name}={value!r}: {exc}") from None
    return _in_range(e4, name, value)


def legacy_price_e4(value: Any, name: str, *, nullable: bool = True) -> int | None:
    """Bare price field: ``int`` = cents, ``str`` = dollar decimal. Floats are rejected."""
    if isinstance(value, int) and not isinstance(value, bool):
        return _in_range(cents_to_e4(value), name, value)
    return dollars_e4(value, name, nullable=nullable)


def quantity(value: Any, name: str, *, nullable: bool = True) -> int | None:
    """Non-negative count (int, or fixed-point string like ``"4873.08"``) -> int, half-even."""
    if value is None or value == "":
        if nullable:
            return None
        raise RowError(MISSING_FIELD, f"{name} is null/missing")
    if isinstance(value, bool):
        raise RowError(BAD_NUMBER, f"{name}={value!r}: bool is not a quantity")
    if isinstance(value, int):
        n = value
    elif isinstance(value, str | float):
        try:
            dec = Decimal(value.strip() if isinstance(value, str) else repr(value))
        except InvalidOperation:
            raise RowError(BAD_NUMBER, f"{name}={value!r}: not a number") from None
        if not dec.is_finite():
            raise RowError(BAD_NUMBER, f"{name}={value!r}: not a finite number")
        n = int(dec.to_integral_value(rounding=ROUND_HALF_EVEN))
    else:
        raise RowError(BAD_NUMBER, f"{name}={value!r}: unsupported type {type(value).__name__}")
    if n < 0:
        raise RowError(BAD_NUMBER, f"{name}={value!r}: negative")
    return n


_INT_RE = re.compile(r"^[+-]?\d+$")


def int_value(value: Any, name: str, *, nullable: bool = True, bits: int = 64) -> int | None:
    """Strict integer (int or integer string). Range-checked to a signed ``bits``-bit int."""
    if value is None or (isinstance(value, str) and value.strip() == ""):
        if nullable:
            return None
        raise RowError(MISSING_FIELD, f"{name} is null/missing")
    if isinstance(value, bool):
        raise RowError(BAD_NUMBER, f"{name}={value!r}: bool is not an integer")
    if isinstance(value, int):
        n = value
    elif isinstance(value, str) and _INT_RE.match(value.strip()):
        n = int(value.strip())
    else:
        raise RowError(BAD_NUMBER, f"{name}={value!r}: not an integer")
    lim = 1 << (bits - 1)
    if not -lim <= n < lim:
        raise RowError(BAD_NUMBER, f"{name}={value!r}: out of int{bits} range")
    return n


def scaled_e1(value: Any, name: str) -> int | None:
    """Decimal with at most one decimal place (``"-3.5"``) -> int tenths (``-35``)."""
    if value is None or (isinstance(value, str) and value.strip() == ""):
        return None
    if isinstance(value, bool):
        raise RowError(BAD_NUMBER, f"{name}={value!r}: bool")
    if isinstance(value, int):
        return value * 10
    try:
        dec = Decimal(value.strip() if isinstance(value, str) else repr(value))
    except (InvalidOperation, AttributeError, TypeError):
        raise RowError(BAD_NUMBER, f"{name}={value!r}: not a number") from None
    if not dec.is_finite():
        raise RowError(BAD_NUMBER, f"{name}={value!r}: not finite")
    tenths = dec.scaleb(1)
    if tenths != tenths.to_integral_value():
        raise RowError(BAD_NUMBER, f"{name}={value!r}: more than one decimal place")
    return int(tenths)


def req_str(rec: Mapping[str, Any], key: str) -> str:
    v = rec.get(key)
    if not isinstance(v, str) or not v.strip():
        raise RowError(MISSING_FIELD, f"{key} is missing/empty (got {v!r})")
    return v


def iso_ns(value: Any, name: str, *, nullable: bool = False) -> int | None:
    if value is None or value == "":
        if nullable:
            return None
        raise RowError(MISSING_FIELD, f"{name} is null/missing")
    try:
        return iso_to_ns(value)
    except (TypeError, ValueError) as exc:
        raise RowError(BAD_TIMESTAMP, f"{name}={value!r}: {exc}") from None


def _first_present(rec: Mapping[str, Any], *keys: str) -> tuple[str, Any]:
    for k in keys:
        if rec.get(k) is not None:
            return k, rec[k]
    return keys[0], None


# --------------------------------------------------------------------------------------------
# Record -> row
# --------------------------------------------------------------------------------------------
def market_row(m: Any, *, season: int, week: int, ingested_at_ns: int) -> tuple[Any, ...]:
    if not isinstance(m, dict):
        raise RowError(MALFORMED_RECORD, f"market record is {type(m).__name__}, not an object")
    ticker = req_str(m, "ticker")
    event = req_str(m, "event_ticker")
    if not ticker.startswith(event + "-") or len(ticker) <= len(event) + 1:
        raise RowError(BAD_TICKER, f"market {ticker!r} is not {event!r} + '-' + team code")
    team_code_raw = ticker.rsplit("-", 1)[1]
    status = req_str(m, "status")
    result = m.get("result")
    if result is not None and not isinstance(result, str):
        raise RowError(BAD_VALUE, f"result={result!r} is not a string")
    result = result or None

    sv = m.get("settlement_value_dollars")
    if sv not in (None, ""):
        settlement = dollars_e4(sv, "settlement_value_dollars")
    else:
        settlement = SETTLEMENT_BY_RESULT.get(result or "")

    lp_key, lp = _first_present(m, "last_price_dollars", "last_price")
    last_price = (
        dollars_e4(lp, lp_key) if lp_key == "last_price_dollars" else legacy_price_e4(lp, lp_key)
    )
    vol_key, vol = _first_present(m, "volume_fp", "volume")
    return (
        ticker,
        event,
        team_code_raw,
        status,
        result,
        iso_ns(m.get("open_time"), "open_time"),
        iso_ns(m.get("close_time"), "close_time"),
        settlement,
        last_price,
        quantity(vol, vol_key),
        season,
        week,
        ingested_at_ns,
    )


_SUBS = ("price", "yes_bid", "yes_ask")


def candle_flavour(c: Mapping[str, Any]) -> str:
    """``"live"`` (``close_dollars`` keys) or ``"historical"`` (bare ``close`` keys)."""
    live = hist = False
    for s in _SUBS:
        sub = c.get(s)
        if isinstance(sub, dict):
            live |= "close_dollars" in sub
            hist |= "close" in sub
    if live and not hist:
        return "live"
    if hist and not live:
        return "historical"
    what = "both" if live else "neither"
    raise RowError(MALFORMED_RECORD, f"candle has {what} of close_dollars/close keys")


def bar_row(c: Any, *, ticker: str, ingested_at_ns: int) -> tuple[Any, ...]:
    if not isinstance(c, dict):
        raise RowError(MALFORMED_RECORD, f"candle is {type(c).__name__}, not an object")
    ts = c.get("end_period_ts")
    if isinstance(ts, bool) or not isinstance(ts, int) or ts <= 0:
        raise RowError(BAD_TIMESTAMP, f"end_period_ts={ts!r} is not a positive int")
    subs = {}
    for s in _SUBS:
        sub = c.get(s)
        if not isinstance(sub, dict):
            raise RowError(MISSING_FIELD, f"{s} sub-object missing (got {sub!r})")
        subs[s] = sub
    if candle_flavour(c) == "live":
        sfx, conv, vol_keys, oi_keys = (
            "_dollars",
            dollars_e4,
            ("volume_fp", "volume"),
            (
                "open_interest_fp",
                "open_interest",
            ),
        )
    else:
        sfx, conv, vol_keys, oi_keys = (
            "",
            legacy_price_e4,
            ("volume", "volume_fp"),
            (
                "open_interest",
                "open_interest_fp",
            ),
        )
    p = subs["price"]
    vk, vol = _first_present(c, *vol_keys)
    ok, oi = _first_present(c, *oi_keys)
    return (
        ticker,
        unix_s_to_ns(ts),
        conv(p.get("open" + sfx), "price.open" + sfx),
        conv(p.get("high" + sfx), "price.high" + sfx),
        conv(p.get("low" + sfx), "price.low" + sfx),
        conv(p.get("close" + sfx), "price.close" + sfx),
        conv(subs["yes_bid"].get("close" + sfx), "yes_bid.close" + sfx),
        conv(subs["yes_ask"].get("close" + sfx), "yes_ask.close" + sfx),
        quantity(vol, vk, nullable=False),
        quantity(oi, ok),
        ingested_at_ns,
    )


def trade_row(t: Any, *, market: str | None, ingested_at_ns: int) -> tuple[Any, ...]:
    if not isinstance(t, dict):
        raise RowError(MALFORMED_RECORD, f"trade is {type(t).__name__}, not an object")
    trade_id = req_str(t, "trade_id")
    ticker = t.get("ticker") or market
    if not isinstance(ticker, str) or not ticker:
        raise RowError(MISSING_FIELD, "trade has no ticker")
    if market is not None and ticker != market:
        raise RowError(BAD_TICKER, f"trade ticker {ticker!r} != partition market {market!r}")
    yk, yp = _first_present(t, "yes_price_dollars", "yes_price")
    nk, np_ = _first_present(t, "no_price_dollars", "no_price")
    ck, cnt = _first_present(t, "count_fp", "count")
    side = t.get("taker_side")
    if side is not None and not isinstance(side, str):
        raise RowError(BAD_VALUE, f"taker_side={side!r}")
    yes_conv = dollars_e4 if yk.endswith("_dollars") else legacy_price_e4
    no_conv = dollars_e4 if nk.endswith("_dollars") else legacy_price_e4
    return (
        trade_id,
        ticker,
        iso_ns(t.get("created_time"), "created_time"),
        yes_conv(yp, yk, nullable=False),
        no_conv(np_, nk, nullable=False),
        quantity(cnt, ck, nullable=False),
        side,
        ingested_at_ns,
    )


def kickoff_ns(gameday: Any, gametime: Any) -> int:
    """``gameday`` + ``gametime`` (US Eastern wall clock) -> UTC ns."""
    if not isinstance(gameday, str) or not gameday.strip():
        raise RowError(MISSING_FIELD, f"gameday={gameday!r}")
    if not isinstance(gametime, str) or not gametime.strip():
        raise RowError(MISSING_FIELD, f"gametime={gametime!r}")
    try:
        return local_to_ns(gameday, gametime, ET)
    except ValueError as exc:
        raise RowError(BAD_TIMESTAMP, str(exc)) from None


def game_row(g: Mapping[str, Any], *, ingested_at_ns: int) -> tuple[Any, ...]:
    away_score = int_value(g.get("away_score"), "away_score")
    home_score = int_value(g.get("home_score"), "home_score")
    if (away_score is None) != (home_score is None):
        raise RowError(BAD_VALUE, f"partial score away={away_score} home={home_score}")
    home_win = None if home_score is None or home_score == away_score else home_score > away_score
    return (
        req_str(g, "game_id"),
        int_value(g.get("season"), "season", nullable=False),
        int_value(g.get("week"), "week", nullable=False),
        req_str(g, "game_type"),
        kickoff_ns(g.get("gameday"), g.get("gametime")),
        req_str(g, "away_team"),
        req_str(g, "home_team"),
        away_score,
        home_score,
        home_win,
        int_value(g.get("home_moneyline"), "home_moneyline", bits=32),
        int_value(g.get("away_moneyline"), "away_moneyline", bits=32),
        scaled_e1(g.get("spread_line"), "spread_line"),
        int(g.get("ingested_at_ns") or ingested_at_ns),
    )


# --------------------------------------------------------------------------------------------
# Batches: records -> (clean df, quarantine df)
# --------------------------------------------------------------------------------------------
@dataclass
class CleanOut:
    clean: pl.DataFrame
    quarantine: pl.DataFrame
    raw_in: int
    dupes_removed: int = 0

    def __post_init__(self) -> None:
        if self.clean.height + self.quarantine.height != self.raw_in:
            raise AssertionError(
                f"row accounting broken: raw_in={self.raw_in} != clean={self.clean.height} "
                f"+ quarantine={self.quarantine.height}"
            )

    @property
    def reasons(self) -> Counter[str]:
        return Counter(self.quarantine["reason"].to_list())

    @staticmethod
    def concat(table: str, outs: Iterable[CleanOut]) -> CleanOut:
        outs = list(outs)
        return CleanOut(
            clean=pl.concat([o.clean for o in outs]) if outs else empty(SCHEMAS[table]),
            quarantine=pl.concat([o.quarantine for o in outs])
            if outs
            else empty(QUARANTINE_SCHEMA),
            raw_in=sum(o.raw_in for o in outs),
            dupes_removed=sum(o.dupes_removed for o in outs),
        )


def empty(schema: Mapping[str, Any]) -> pl.DataFrame:
    return pl.DataFrame(schema=schema)


def _raw_json(rec: Any) -> str:
    try:
        return json.dumps(rec, sort_keys=True, default=str, ensure_ascii=False)
    except (TypeError, ValueError):
        return repr(rec)


def _key(rec: Any, *keys: str) -> str:
    if isinstance(rec, Mapping):
        vals = [str(rec.get(k)) for k in keys if rec.get(k) is not None]
        if vals:
            return "|".join(vals)
    return ""


def _batch(
    table: str,
    records: Iterable[Any],
    to_row: Callable[[Any], tuple[Any, ...]],
    *,
    source: str,
    ingested_at_ns: int,
    record_key: Callable[[Any], str],
    dedupe_key: Callable[[tuple[Any, ...]], Any] | None = None,
    dedupe_reason: str = "",
    seen: set[Any] | None = None,
) -> CleanOut:
    rows: list[tuple[Any, ...]] = []
    quar: list[tuple[Any, ...]] = []
    seen = set() if seen is None else seen
    n = dupes = 0
    for rec in records:
        n += 1
        try:
            row = to_row(rec)
        except RowError as exc:
            quar.append(
                (source, record_key(rec), exc.reason, exc.detail, _raw_json(rec), ingested_at_ns)
            )
            continue
        if dedupe_key is not None:
            k = dedupe_key(row)
            if k in seen:
                dupes += 1
                detail = f"duplicate of an earlier record with key {k!r}; first one kept"
                quar.append(
                    (source, record_key(rec), dedupe_reason, detail, _raw_json(rec), ingested_at_ns)
                )
                continue
            seen.add(k)
        rows.append(row)
    clean = pl.DataFrame(rows, schema=SCHEMAS[table], orient="row")
    q = pl.DataFrame(quar, schema=QUARANTINE_SCHEMA, orient="row")
    return CleanOut(clean, q, n, dupes)


def clean_markets(
    records: Iterable[Any],
    *,
    season: int,
    week: int,
    ingested_at_ns: int,
    source: str = "",
    seen: set[Any] | None = None,
) -> CleanOut:
    return _batch(
        "markets",
        records,
        lambda m: market_row(m, season=season, week=week, ingested_at_ns=ingested_at_ns),
        source=source,
        ingested_at_ns=ingested_at_ns,
        record_key=lambda r: _key(r, "ticker"),
        dedupe_key=lambda row: row[0],
        dedupe_reason=DUPLICATE_MARKET,
        seen=seen,
    )


def clean_bars(
    candles: Iterable[Any], *, ticker: str, ingested_at_ns: int, source: str = ""
) -> CleanOut:
    return _batch(
        "minute_bars",
        candles,
        lambda c: bar_row(c, ticker=ticker, ingested_at_ns=ingested_at_ns),
        source=source,
        ingested_at_ns=ingested_at_ns,
        record_key=lambda r: f"{ticker}|{_key(r, 'end_period_ts')}",
        dedupe_key=lambda row: (row[0], row[1]),
        dedupe_reason=DUPLICATE_BAR,
    )


def clean_trades(
    trades: Iterable[Any],
    *,
    market: str | None,
    ingested_at_ns: int,
    source: str = "",
    seen: set[Any] | None = None,
) -> CleanOut:
    """Typed trades; a repeated ``trade_id`` (also across calls sharing ``seen``) is quarantined
    as ``DUPLICATE_TRADE_ID`` and counted in ``dupes_removed``."""
    return _batch(
        "trades",
        trades,
        lambda t: trade_row(t, market=market, ingested_at_ns=ingested_at_ns),
        source=source,
        ingested_at_ns=ingested_at_ns,
        record_key=lambda r: _key(r, "trade_id"),
        dedupe_key=lambda row: row[0],
        dedupe_reason=DUPLICATE_TRADE_ID,
        seen=seen,
    )


def clean_games(
    rows: Iterable[Mapping[str, Any]], *, ingested_at_ns: int, source: str = ""
) -> CleanOut:
    """All nflverse rows are kept (every game type, played or not)."""
    return _batch(
        "games",
        rows,
        lambda g: game_row(g, ingested_at_ns=ingested_at_ns),
        source=source,
        ingested_at_ns=ingested_at_ns,
        record_key=lambda r: _key(r, "game_id"),
        dedupe_key=lambda row: row[0],
        dedupe_reason=DUPLICATE_GAME_ID,
    )


# --------------------------------------------------------------------------------------------
# IO drivers
# --------------------------------------------------------------------------------------------
@dataclass
class TableReport:
    table: str
    parts: dict[Part, CleanOut] = field(default_factory=dict)
    coverage: dict[Part, tuple[int, int]] = field(default_factory=dict)  # files / expected
    pending: int = 0  # raw files present but not yet complete (no marker)
    deleted: list[str] = field(default_factory=list)

    @property
    def total(self) -> CleanOut:
        return CleanOut.concat(self.table, self.parts.values())


def _ingested(path: Path) -> int:
    marker = read_marker(path) or {}
    return int(marker["ingested_at_ns"])


def _part(parts: Mapping[str, str]) -> Part:
    return int(parts["season"]), int(parts["week"])


def _rel(root: Path, path: Path) -> str:
    try:
        return str(path.relative_to(root))
    except ValueError:
        return str(path)


def _pending(root: Path, dataset: str, filename: str) -> int:
    """Raw files that exist but have no completion marker yet (being written right now)."""
    base = partition_path(root, "raw", dataset)
    if not base.is_dir():
        return 0
    done = {p for p, _ in iter_done(root, "raw", dataset, filename)}
    return sum(1 for p in base.rglob(filename) if p not in done)


def _iter_raw(
    root: Path, dataset: str, filename: str, weeks: set[int] | None
) -> Iterator[tuple[Path, dict[str, str]]]:
    for path, parts in iter_done(root, "raw", dataset, filename):
        if weeks is None or int(parts["week"]) in weeks:
            yield path, parts


def build_markets(root: Path, weeks: set[int] | None = None) -> TableReport:
    rep = TableReport("markets")
    seen: set[Any] = set()
    for path, parts in _iter_raw(root, "kalshi/markets", "markets.json", weeks):
        season, week = _part(parts)
        rep.parts[(season, week)] = clean_markets(
            read_raw_json(path),
            season=season,
            week=week,
            ingested_at_ns=_ingested(path),
            source=_rel(root, path),
            seen=seen,
        )
    return rep


def _markets_per_week(root: Path, weeks: set[int] | None) -> dict[Part, set[str]]:
    out: dict[Part, set[str]] = {}
    for path, parts in _iter_raw(root, "kalshi/markets", "markets.json", weeks):
        out[_part(parts)] = {m.get("ticker") for m in read_raw_json(path) if isinstance(m, dict)}
    return out


def build_minute_bars(root: Path, weeks: set[int] | None = None) -> TableReport:
    rep = TableReport("minute_bars")
    per: dict[Part, list[CleanOut]] = {}
    files: Counter[Part] = Counter()
    for path, parts in _iter_raw(root, "kalshi/bars", "bars.json", weeks):
        part = _part(parts)
        files[part] += 1
        per.setdefault(part, []).append(
            clean_bars(
                read_raw_json(path),
                ticker=parts["market"],
                ingested_at_ns=_ingested(path),
                source=_rel(root, path),
            )
        )
    rep.parts = {p: CleanOut.concat("minute_bars", outs) for p, outs in sorted(per.items())}
    expected = _markets_per_week(root, weeks)
    for p in sorted(set(expected) | set(files)):
        rep.coverage[p] = (files[p], len(expected.get(p, ())))
    rep.pending = _pending(root, "kalshi/bars", "bars.json")
    return rep


def build_trades(root: Path, weeks: set[int] | None = None) -> TableReport:
    rep = TableReport("trades")
    per: dict[Part, list[CleanOut]] = {}
    seen: set[Any] = set()
    for path, parts in _iter_raw(root, "kalshi/trades", "trades.json", weeks):
        per.setdefault(_part(parts), []).append(
            clean_trades(
                read_raw_json(path),
                market=parts.get("market"),
                ingested_at_ns=_ingested(path),
                source=_rel(root, path),
                seen=seen,
            )
        )
    rep.parts = {p: CleanOut.concat("trades", outs) for p, outs in sorted(per.items())}
    rep.pending = _pending(root, "kalshi/trades", "trades.json")
    return rep


def build_games(root: Path, weeks: set[int] | None = None) -> TableReport:
    """Partition by each row's own (season, week); unparseable season/week -> raw partition."""
    rep = TableReport("games")
    for path, parts in iter_done(root, "raw", "nflverse/games", "games.parquet"):
        raw = pl.read_parquet(path)
        ingested = _ingested(path)
        out = clean_games(
            raw.iter_rows(named=True), ingested_at_ns=ingested, source=_rel(root, path)
        )
        # Clean rows partition by their typed week; quarantined rows by their raw week if it
        # looks like an int, else week=0 (a visible "unknown" bucket).
        q_weeks = [
            int(w) if isinstance(w, int) or (isinstance(w, str) and w.isdigit()) else 0
            for w in (json.loads(r).get("week") for r in out.quarantine["raw_json"].to_list())
        ]
        q = out.quarantine.with_columns(pl.Series("_week", q_weeks, dtype=pl.Int64))
        season = int(parts["season"])
        all_weeks = sorted(set(out.clean["week"].to_list()) | set(q_weeks))
        for w in all_weeks:
            if weeks is not None and w not in weeks:
                continue
            c = out.clean.filter(pl.col("week") == w)
            qq = q.filter(pl.col("_week") == w).drop("_week")
            rep.parts[(season, w)] = CleanOut(c, qq, c.height + qq.height)
    return rep


BUILDERS: dict[str, Callable[[Path, set[int] | None], TableReport]] = {
    "markets": build_markets,
    "minute_bars": build_minute_bars,
    "trades": build_trades,
    "games": build_games,
}


def write_report(root: Path, rep: TableReport, weeks: set[int] | None = None) -> None:
    """Schema-check, then write every partition (clean + quarantine); prune stale ones."""
    table = rep.table
    for out in rep.parts.values():
        assert_schema(out.clean, SCHEMAS[table])
        assert_schema(out.quarantine, QUARANTINE_SCHEMA)
    for layer, frames, sort_by in (
        ("clean", {p: o.clean for p, o in rep.parts.items()}, SORT_KEYS[table]),
        ("quarantine", {p: o.quarantine for p, o in rep.parts.items()}, ["record_key", "reason"]),
    ):
        deleted = sync_partitions(root, layer, table, frames, sort_by, weeks=weeks)
        rep.deleted += [_rel(root, p) for p in deleted]


def run_tables(
    root: Path, tables: Iterable[str] = TABLES, weeks: set[int] | None = None
) -> list[TableReport]:
    reports = []
    for table in tables:
        rep = BUILDERS[table](root, weeks)
        write_report(root, rep, weeks)
        tot = rep.total
        log.info(
            "clean %s: raw_in=%d clean=%d quarantine=%d dupes_removed=%d partitions=%d",
            table,
            tot.raw_in,
            tot.clean.height,
            tot.quarantine.height,
            tot.dupes_removed,
            len(rep.parts),
        )
        if table == "trades":
            log.info("trades dupes_removed=%d", tot.dupes_removed)
        reports.append(rep)
    return reports
