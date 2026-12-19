"""Clean-layer tests: fixtures only, never the network."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any

import polars as pl
import pytest

from lakekit.conventions import iso_to_ns
from lakekit.quality import assert_schema
from lakekit.storage import is_done, marker_path, partition_path, write_parquet, write_raw_json
from oddsbook.clean import tables as t
from oddsbook.ingest.nflverse import read_games_csv

FIX = Path(__file__).parent / "fixtures"
GAMES_CSV = FIX / "games_2026_sample.csv"
ING = 1_700_000_000_000_000_000
NS = 1_000_000_000


def fixture(name: str) -> Any:
    return json.loads((FIX / name).read_text())


def csv_rows() -> list[dict[str, Any]]:
    """games.csv rows exactly as strings (what nflverse ships)."""
    return pl.read_csv(GAMES_CSV, infer_schema_length=0).to_dicts()


# --------------------------------------------------------------------------------------------
# minute bars: both candle flavours -> one _e4 schema
# --------------------------------------------------------------------------------------------
def test_live_candles_dollar_strings_to_e4():
    candles = fixture("candles.json")["candlesticks"]
    out = t.clean_bars(candles, ticker="KXNFLGAME-26DEC17SFLAC-SF", ingested_at_ns=ING)
    assert out.quarantine.height == 0 and out.clean.height == len(candles)
    assert_schema(out.clean, t.MINUTE_BARS_SCHEMA)
    first = out.clean.row(0, named=True)
    assert first["ts_ns"] == 1797564360 * NS
    assert (first["open_e4"], first["close_e4"]) == (9900, 9900)
    assert (first["yes_bid_close_e4"], first["yes_ask_close_e4"]) == (9900, 10000)
    assert first["volume"] == 4873  # volume_fp "4873.08"
    assert first["open_interest"] == 8474557  # open_interest_fp "8474557.38"


def test_historical_candles_to_e4():
    candles = fixture("candles_historical.json")["candlesticks"]
    out = t.clean_bars(candles, ticker="KXNFLGAME-26SEP09NESEA-SEA", ingested_at_ns=ING)
    assert out.quarantine.height == 0
    first = out.clean.row(0, named=True)
    assert first["ts_ns"] == 1789007340 * NS
    assert (first["open_e4"], first["high_e4"], first["low_e4"], first["close_e4"]) == (
        2000,
        2000,
        1900,
        1900,
    )
    assert (first["yes_bid_close_e4"], first["yes_ask_close_e4"]) == (1900, 2000)
    assert first["volume"] == 60527  # "60527.04"
    assert first["open_interest"] == 12473401


def test_historical_integer_cents_match_dollar_strings():
    """Bare price keys holding ints are cents; the result equals the dollar-string form."""
    as_str = fixture("candles_historical.json")["candlesticks"][0]
    as_int = copy.deepcopy(as_str)
    for sub in ("price", "yes_bid", "yes_ask"):
        for k, v in as_int[sub].items():
            as_int[sub][k] = round(float(v) * 100)  # "0.1900" -> 19 (test-data construction)
    as_int["volume"], as_int["open_interest"] = 60527, 12473401
    a = t.clean_bars([as_str], ticker="X-A", ingested_at_ns=ING).clean
    b = t.clean_bars([as_int], ticker="X-A", ingested_at_ns=ING).clean
    assert a.equals(b)


def test_live_and_historical_produce_identical_schema():
    live = t.clean_bars(fixture("candles.json")["candlesticks"], ticker="A", ingested_at_ns=ING)
    hist = t.clean_bars(
        fixture("candles_historical.json")["candlesticks"], ticker="B", ingested_at_ns=ING
    )
    assert live.clean.schema == hist.clean.schema
    assert pl.concat([live.clean, hist.clean]).height == live.raw_in + hist.raw_in


def test_untraded_minute_has_null_ohlc_but_is_kept():
    c = copy.deepcopy(fixture("candles_historical.json")["candlesticks"][0])
    c["price"] = {k: None for k in ("open", "high", "low", "close", "mean")} | {"previous": "0.19"}
    c["volume"] = "0.00"
    out = t.clean_bars([c], ticker="A", ingested_at_ns=ING)
    row = out.clean.row(0, named=True)
    assert row["close_e4"] is None and row["open_e4"] is None
    assert row["yes_bid_close_e4"] == 1900 and row["volume"] == 0


def test_bad_candles_go_to_quarantine_with_reason():
    good = fixture("candles_historical.json")["candlesticks"][0]
    out_of_range = copy.deepcopy(good)
    out_of_range["price"]["close"] = 19  # int cents OK...
    out_of_range["yes_bid"]["close"] = 190  # ...but 190 cents = $1.90 is impossible
    mixed = copy.deepcopy(good)
    mixed["yes_ask"] = {"close_dollars": "0.2000"}
    no_ts = copy.deepcopy(good)
    no_ts["end_period_ts"] = "1789007340"
    dup = copy.deepcopy(good)
    out = t.clean_bars(
        [good, out_of_range, mixed, no_ts, dup, "junk"], ticker="A", ingested_at_ns=ING
    )
    assert out.clean.height == 1
    assert out.raw_in == 6 == out.clean.height + out.quarantine.height
    assert out.quarantine["reason"].to_list() == [
        t.PRICE_OUT_OF_RANGE,
        t.MALFORMED_RECORD,
        t.BAD_TIMESTAMP,
        t.DUPLICATE_BAR,
        t.MALFORMED_RECORD,
    ]
    assert "yes_bid.close" in out.quarantine["detail"][0]
    assert json.loads(out.quarantine["raw_json"][0])["yes_bid"]["close"] == 190


# --------------------------------------------------------------------------------------------
# games: kickoff ET -> UTC, tie handling, spread/moneyline typing
# --------------------------------------------------------------------------------------------
def test_kickoff_september_is_edt():
    # 2026-09-09 20:20 EDT (UTC-4) -> 2026-09-10 00:20 UTC
    assert t.kickoff_ns("2026-09-09", "20:20") == iso_to_ns("2026-09-10T00:20:00Z")


def test_kickoff_after_november_1_is_est():
    # DST ends Sun 2026-11-01. 2026-11-08 13:00 EST (UTC-5) -> 18:00 UTC
    assert t.kickoff_ns("2026-11-08", "13:00") == iso_to_ns("2026-11-08T18:00:00Z")
    # International 09:30 ET game after the switch
    assert t.kickoff_ns("2026-11-15", "09:30") == iso_to_ns("2026-11-15T14:30:00Z")


def test_clean_games_from_csv_strings():
    rows = csv_rows()
    out = t.clean_games(rows, ingested_at_ns=ING)
    assert out.quarantine.height == 0 and out.clean.height == len(rows)
    assert_schema(out.clean, t.GAMES_SCHEMA)
    g = out.clean.filter(pl.col("game_id") == "2026_01_NE_SEA").row(0, named=True)
    assert g["kickoff_ts_ns"] == iso_to_ns("2026-09-10T00:20:00Z")
    assert (g["away_score"], g["home_score"], g["home_win"]) == (10, 13, True)
    assert (g["home_moneyline"], g["away_moneyline"], g["spread_line_e1"]) == (-166, 140, 30)
    sf = out.clean.filter(pl.col("game_id") == "2026_01_SF_LA").row(0, named=True)
    assert sf["spread_line_e1"] == 35 and sf["home_win"] is False


def test_clean_games_from_typed_raw_parquet_rows():
    """Raw parquet rows carry Int64 scores/moneylines; same result as the CSV strings."""
    typed = read_games_csv(GAMES_CSV).to_dicts()
    a = t.clean_games(typed, ingested_at_ns=ING).clean
    b = t.clean_games(csv_rows(), ingested_at_ns=ING).clean
    assert a.equals(b)


def test_tie_and_unplayed_have_null_home_win():
    base = csv_rows()[0]
    tie = base | {"game_id": "TIE", "away_score": "27", "home_score": "27", "spread_line": "-1.5"}
    unplayed = base | {"game_id": "FUT", "away_score": "", "home_score": ""}
    out = t.clean_games([tie, unplayed], ingested_at_ns=ING).clean
    assert out["home_win"].to_list() == [None, None]
    assert out["spread_line_e1"].to_list() == [-15, 30]
    assert out["home_score"].to_list() == [27, None]


def test_bad_game_rows_quarantined():
    base = csv_rows()[0]
    rows = [
        base | {"game_id": "BADTIME", "gametime": "25:99"},
        base | {"game_id": "BADSPREAD", "spread_line": "3.25"},
        base | {"game_id": "BADML", "home_moneyline": "-1e3"},
        base | {"game_id": "HALFSCORE", "home_score": ""},
        base,
        base,  # duplicate game_id
    ]
    out = t.clean_games(rows, ingested_at_ns=ING)
    assert out.clean.height == 1
    q = dict(zip(out.quarantine["record_key"], out.quarantine["reason"], strict=True))
    assert q["BADTIME"] == t.BAD_TIMESTAMP
    assert q["BADSPREAD"] == t.BAD_NUMBER
    assert q["BADML"] == t.BAD_NUMBER
    assert q["HALFSCORE"] == t.BAD_VALUE
    assert out.quarantine["reason"].to_list()[-1] == t.DUPLICATE_GAME_ID


# --------------------------------------------------------------------------------------------
# markets
# --------------------------------------------------------------------------------------------
def hist_market() -> dict[str, Any]:
    return fixture("market_historical.json")["market"]


def test_clean_market_fields():
    out = t.clean_markets([hist_market()], season=2026, week=1, ingested_at_ns=ING)
    assert out.quarantine.height == 0
    assert_schema(out.clean, t.MARKETS_SCHEMA)
    m = out.clean.row(0, named=True)
    assert m["market_ticker"] == "KXNFLGAME-26SEP09NESEA-SEA"
    assert m["event_ticker"] == "KXNFLGAME-26SEP09NESEA"
    assert m["team_code_raw"] == "SEA"
    assert m["result"] == "yes"
    assert m["close_ts_ns"] == iso_to_ns("2026-09-10T03:28:38Z")
    assert m["last_price_e4"] == 9900
    assert (m["season"], m["week"], m["ingested_at_ns"]) == (2026, 1, ING)


def test_market_settlement_prefers_settlement_value_then_result():
    tie_with = hist_market() | {
        "result": "scalar",
        "settlement_value_dollars": "0.5000",
        "last_price_dollars": "0.5100",  # real WAS tie market: last trade != settlement
    }
    tie_without = hist_market() | {"ticker": "KXNFLGAME-26SEP09NESEA-NE", "result": "scalar"}
    tie_without.pop("settlement_value_dollars", None)
    no = hist_market() | {"ticker": "KXNFLGAME-26SEP09NESEA-XX", "result": "no"}
    no.pop("settlement_value_dollars", None)
    out = t.clean_markets([tie_with, tie_without, no], season=2026, week=5, ingested_at_ns=ING)
    assert out.clean["settlement_value_e4"].to_list() == [5000, 5000, 0]
    assert out.clean["last_price_e4"].to_list()[0] == 5100


def test_bad_market_rows_quarantined():
    bad_price = hist_market() | {"last_price_dollars": "abc"}
    bad_ticker = hist_market() | {"ticker": "SOMETHING-ELSE"}
    no_close = hist_market() | {"ticker": "KXNFLGAME-26SEP09NESEA-NE", "close_time": None}
    out = t.clean_markets(
        [bad_price, bad_ticker, no_close, hist_market(), hist_market()],
        season=2026,
        week=1,
        ingested_at_ns=ING,
    )
    assert out.clean.height == 1
    assert out.quarantine["reason"].to_list() == [
        t.BAD_PRICE,
        t.BAD_TICKER,
        t.MISSING_FIELD,
        t.DUPLICATE_MARKET,
    ]


# --------------------------------------------------------------------------------------------
# trades
# --------------------------------------------------------------------------------------------
def test_trades_typed_and_deduped():
    trades = fixture("trades_page.json")["trades"]
    dupes = [copy.deepcopy(trades[0]), copy.deepcopy(trades[1])]
    seen: set[Any] = set()
    out = t.clean_trades(
        trades + dupes, market="KXNFLGAME-26DEC17SFLAC-SF", ingested_at_ns=ING, seen=seen
    )
    assert out.dupes_removed == 2
    assert out.clean.height == len(trades)
    assert out.quarantine["reason"].to_list() == [t.DUPLICATE_TRADE_ID] * 2
    assert out.raw_in == out.clean.height + out.quarantine.height
    assert out.clean["trade_id"].is_unique().all()
    first = out.clean.filter(pl.col("trade_id") == trades[0]["trade_id"]).row(0, named=True)
    assert first["ts_ns"] == iso_to_ns("2026-12-18T04:26:21.074574Z")
    assert (first["yes_price_e4"], first["no_price_e4"]) == (9900, 100)
    assert first["count"] == 11  # count_fp "10.74" rounds half-even to 11
    assert first["taker_side"] == "no"

    # A later file re-delivering a trade_id is also caught (shared `seen`).
    again = t.clean_trades(
        [trades[2]], market="KXNFLGAME-26DEC17SFLAC-SF", ingested_at_ns=ING, seen=seen
    )
    assert again.dupes_removed == 1 and again.clean.height == 0


def test_bad_trades_quarantined():
    good = fixture("trades_page_historical.json")["trades"][0]
    rows = [
        good | {"trade_id": "t1", "created_time": None},
        good | {"trade_id": "t2", "yes_price_dollars": 0.99},  # float price: never accepted
        good | {"trade_id": "t3", "ticker": "KXNFLGAME-26SEP09NESEA-NE"},
        good | {"trade_id": "t4", "count_fp": "-1"},
    ]
    out = t.clean_trades(rows, market=good["ticker"], ingested_at_ns=ING)
    assert out.clean.height == 0
    assert out.quarantine["reason"].to_list() == [
        t.MISSING_FIELD,
        t.BAD_PRICE,
        t.BAD_TICKER,
        t.BAD_NUMBER,
    ]


# --------------------------------------------------------------------------------------------
# IO: raw partitions -> clean/quarantine, in-progress files, re-runs
# --------------------------------------------------------------------------------------------
def _raw(root: Path, dataset: str, filename: str, records: Any, *, done: bool = True, **parts):
    path = partition_path(root, "raw", dataset, filename, **parts)
    write_raw_json(records, path, ingested_at_ns=ING)
    if not done:
        marker_path(path).unlink()
    return path


def _raw_games(root: Path) -> None:
    df = read_games_csv(GAMES_CSV).with_columns(pl.lit(ING, dtype=pl.Int64).alias("ingested_at_ns"))
    write_parquet(df, partition_path(root, "raw", "nflverse/games", "games.parquet", season=2026))


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    m_sea = hist_market()
    m_ne = hist_market() | {"ticker": "KXNFLGAME-26SEP09NESEA-NE", "result": "no"}
    _raw(tmp_path, "kalshi/markets", "markets.json", [m_ne, m_sea], season=2026, week=1)
    candles = fixture("candles_historical.json")["candlesticks"]
    _raw(
        tmp_path,
        "kalshi/bars",
        "bars.json",
        candles,
        season=2026,
        week=1,
        market="KXNFLGAME-26SEP09NESEA-SEA",
    )
    # Second market's bars are "still being written": no _SUCCESS marker yet.
    _raw(
        tmp_path,
        "kalshi/bars",
        "bars.json",
        candles,
        done=False,
        season=2026,
        week=1,
        market="KXNFLGAME-26SEP09NESEA-NE",
    )
    _raw_games(tmp_path)
    return tmp_path


def test_run_tables_end_to_end(lake: Path):
    reps = {r.table: r for r in t.run_tables(lake)}
    n_candles = len(fixture("candles_historical.json")["candlesticks"])

    bars = reps["minute_bars"]
    assert bars.total.clean.height == n_candles  # only the completed file
    assert bars.coverage[(2026, 1)] == (1, 2)
    assert bars.pending == 1
    assert reps["trades"].parts == {}  # no raw trades yet: handled, nothing written
    assert reps["markets"].total.clean.height == 2

    for table, schema in t.SCHEMAS.items():
        if table == "trades":
            continue
        files = sorted((lake / "clean" / table).rglob(f"{table}.parquet"))
        assert files and all(is_done(f) for f in files)
        df = pl.concat([pl.read_parquet(f) for f in files])
        assert_schema(df, schema)
    games_weeks = sorted(p.name for p in (lake / "clean/games/season=2026").iterdir())
    assert games_weeks == ["week=1", "week=2", "week=5"]
    bars_df = pl.read_parquet(lake / "clean/minute_bars/season=2026/week=1/minute_bars.parquet")
    assert bars_df["ts_ns"].is_sorted()


def test_rerun_picks_up_finished_files_and_is_idempotent(lake: Path):
    t.run_tables(lake, ["minute_bars"])
    out = lake / "clean/minute_bars/season=2026/week=1/minute_bars.parquet"
    first = pl.read_parquet(out)

    # Re-run with nothing new: identical output.
    t.run_tables(lake, ["minute_bars"])
    assert pl.read_parquet(out).equals(first)

    # The backfill finishes the NE file -> the next run includes it.
    ne = partition_path(
        lake,
        "raw",
        "kalshi/bars",
        "bars.json",
        season=2026,
        week=1,
        market="KXNFLGAME-26SEP09NESEA-NE",
    )
    write_raw_json(json.loads(ne.read_text()), ne, overwrite=True, ingested_at_ns=ING)
    (rep,) = t.run_tables(lake, ["minute_bars"])
    assert rep.coverage[(2026, 1)] == (2, 2) and rep.pending == 0
    after = pl.read_parquet(out)
    assert after.height == 2 * first.height
    assert after["market_ticker"].unique().sort().to_list() == [
        "KXNFLGAME-26SEP09NESEA-NE",
        "KXNFLGAME-26SEP09NESEA-SEA",
    ]


def test_bad_raw_row_lands_in_quarantine_partition(lake: Path):
    bad = hist_market() | {
        "ticker": "KXNFLGAME-26SEP20PITNE-NE",
        "event_ticker": "KXNFLGAME-26SEP20PITNE",
        "close_time": "yesterday",
    }
    _raw(lake, "kalshi/markets", "markets.json", [bad], season=2026, week=2)
    t.run_tables(lake, ["markets"])
    q = pl.read_parquet(lake / "quarantine/markets/season=2026/week=2/markets.parquet")
    assert_schema(q, t.QUARANTINE_SCHEMA)
    assert q["reason"].to_list() == [t.BAD_TIMESTAMP]
    assert q["record_key"].to_list() == ["KXNFLGAME-26SEP20PITNE-NE"]
    assert not (lake / "clean/markets/season=2026/week=2").exists() or not any(
        (lake / "clean/markets/season=2026/week=2").glob("*.parquet")
    )

    # Fix the raw row -> re-run removes the stale quarantine file and writes the clean one.
    fixed = bad | {"close_time": "2026-09-10T03:28:38Z"}
    path = partition_path(lake, "raw", "kalshi/markets", "markets.json", season=2026, week=2)
    write_raw_json([fixed], path, overwrite=True, ingested_at_ns=ING)
    t.run_tables(lake, ["markets"])
    assert not (lake / "quarantine/markets/season=2026/week=2/markets.parquet").exists()
    assert pl.read_parquet(lake / "clean/markets/season=2026/week=2/markets.parquet").height == 1
