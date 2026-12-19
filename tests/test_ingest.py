"""Ingest tests: fixtures + a fake Kalshi transport. Never touches the network."""

from __future__ import annotations

import copy
import json
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

import httpx
import polars as pl
import pytest

from lakekit.conventions import iso_to_ns
from lakekit.storage import is_done, marker_path, read_marker, read_raw_json
from oddsbook.config import load_config, parse_weeks
from oddsbook.ingest import kalshi as k
from oddsbook.ingest.nflverse import ingest_nflverse, load_games, week_for_date

FIX = Path(__file__).parent / "fixtures"
GAMES_CSV = FIX / "games_2026_sample.csv"
CFG = load_config(Path(__file__).resolve().parents[1] / "config" / "sources.yaml")
VARIANTS = CFG["kalshi"]["ticker_variants"]
PREFIX = "/trade-api/v2"


def fixture(name: str) -> Any:
    return json.loads((FIX / name).read_text())


NOT_FOUND = fixture("event_not_found.json")


class FakeKalshi:
    """httpx MockTransport handler: path -> (status, body); unknown paths answer 404."""

    def __init__(self, routes: dict[str, tuple[int, Any]] | None = None) -> None:
        self.routes = dict(routes or {})
        self.calls: list[tuple[str, dict[str, str]]] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path.removeprefix(PREFIX)
        params = dict(request.url.params)
        self.calls.append((path, params))
        status, body = self.routes.get(path, (404, NOT_FOUND))
        if callable(body):
            body = body(params)
        return httpx.Response(status, json=body)

    @property
    def paths(self) -> list[str]:
        return [p for p, _ in self.calls]


def make_client(fake: FakeKalshi) -> k.KalshiClient:
    cfg = copy.deepcopy(CFG)
    cfg["kalshi"]["max_rps"] = 1000
    return k.KalshiClient.from_config(
        cfg, transport=httpx.MockTransport(fake), sleep=lambda _s: None
    )


def event_body(event_ticker: str) -> dict[str, Any]:
    body = fixture("event_pre_cutoff.json")
    body["event"]["event_ticker"] = event_ticker
    return body


def market_body(ticker: str) -> dict[str, Any]:
    body = fixture("market_historical.json")
    body["market"]["ticker"] = ticker
    body["market"]["event_ticker"] = ticker.rsplit("-", 1)[0]
    return body


@pytest.fixture(scope="module")
def schedule() -> pl.DataFrame:
    return load_games(GAMES_CSV)


def game(schedule: pl.DataFrame, game_id: str) -> k.Game:
    (g,) = k.games_from_df(schedule.filter(pl.col("game_id") == game_id))
    return g


# --------------------------------------------------------------------------------------------
# nflverse
# --------------------------------------------------------------------------------------------
def test_load_games_is_typed(schedule):
    for col in ("season", "week", "away_score", "home_score", "away_moneyline", "home_moneyline"):
        assert schedule.schema[col] == pl.Int64, col
    row = schedule.filter(pl.col("game_id") == "2026_01_NE_SEA").row(0, named=True)
    assert (row["home_moneyline"], row["away_moneyline"]) == (-166, 140)
    # 20:20 ET on 2026-09-09 (EDT, UTC-4) == 00:20 UTC on 2026-09-10
    assert row["kickoff_ns"] == iso_to_ns("2026-09-10T00:20:00Z")


def test_week_for_date_thursday_game(schedule):
    assert date(2026, 9, 17).strftime("%A") == "Thursday"
    assert week_for_date(date(2026, 9, 17), schedule) == 2


def test_week_for_date_monday_game(schedule):
    assert date(2026, 9, 14).strftime("%A") == "Monday"
    assert week_for_date(date(2026, 9, 14), schedule) == 1
    # MNF late in the evening ET is already Tuesday in UTC; aware datetimes convert to ET.
    assert week_for_date(datetime(2026, 9, 15, 2, 0, tzinfo=UTC), schedule) == 1


def test_week_for_date_out_of_season(schedule):
    assert week_for_date(date(2026, 7, 4), schedule) is None
    assert week_for_date(date(2026, 9, 15), schedule) is None  # Tuesday between weeks


def test_ingest_nflverse_writes_then_skips(tmp_path):
    cfg = {**CFG, "_root": tmp_path, "nflverse": {"games_path": str(GAMES_CSV)}}
    first = ingest_nflverse(cfg)
    assert first["status"] == "written"
    assert first["path"] == tmp_path / "data/raw/nflverse/games/season=2026/games.parquet"
    df = pl.read_parquet(first["path"])
    assert df.height == 33 and "ingested_at_ns" in df.columns
    assert df.schema["week"] == pl.Int64
    assert ingest_nflverse(cfg)["status"] == "skipped"


# --------------------------------------------------------------------------------------------
# Event tickers + discovery
# --------------------------------------------------------------------------------------------
def test_ticker_date_and_parse_roundtrip():
    assert k.ticker_date(date(2026, 9, 9)) == "26SEP09"
    assert k.parse_event_date("KXNFLGAME-26DEC17SFLAC") == date(2026, 12, 17)
    assert k.parse_event_date("garbage") is None


def test_candidate_events_plain_game(schedule):
    cands = k.candidate_events("KXNFLGAME", game(schedule, "2026_01_NE_SEA"), VARIANTS)
    primary = [c for c in cands if c.tier == "primary"]
    assert [c.event_ticker for c in primary] == ["KXNFLGAME-26SEP09NESEA"]
    assert primary[0].market_tickers == ["KXNFLGAME-26SEP09NESEA-NE", "KXNFLGAME-26SEP09NESEA-SEA"]
    assert {c.tier for c in cands} == {"primary", "swapped", "date-1", "date+1"}
    assert "KXNFLGAME-26SEP09SEANE" in [c.event_ticker for c in cands if c.tier == "swapped"]


def test_candidate_events_jax_variant(schedule):
    g = game(schedule, "2026_05_PHI_JAX")
    primary = [c for c in k.candidate_events("KXNFLGAME", g, VARIANTS) if c.tier == "primary"]
    assert [c.event_ticker for c in primary] == [
        "KXNFLGAME-26OCT11PHIJAX",
        "KXNFLGAME-26OCT11PHIJAC",
    ]
    assert primary[1].market_tickers == [
        "KXNFLGAME-26OCT11PHIJAC-PHI",
        "KXNFLGAME-26OCT11PHIJAC-JAC",
    ]


def test_discover_events_confirms_jac_variant(schedule):
    et = "KXNFLGAME-26OCT11PHIJAC"
    fake = FakeKalshi({f"/events/{et}": (200, event_body(et))})
    with make_client(fake) as client:
        (disc,) = k.discover_events(client, [game(schedule, "2026_05_PHI_JAX")], VARIANTS)
    assert disc.status == "confirmed"
    assert disc.candidate is not None and disc.candidate.event_ticker == et
    assert disc.candidate.market_tickers == [f"{et}-PHI", f"{et}-JAC"]
    assert fake.paths == ["/events/KXNFLGAME-26OCT11PHIJAX", f"/events/{et}"]


def test_discover_events_miss_tries_every_tier(schedule):
    fake = FakeKalshi()
    with make_client(fake) as client:
        (disc,) = k.discover_events(client, [game(schedule, "2026_01_NE_SEA")], VARIANTS)
    assert disc.status == "miss"
    assert len(disc.tried) == 4  # primary, swapped, date-1, date+1
    assert disc.record()["market_tickers"] == []


# --------------------------------------------------------------------------------------------
# Era routing
# --------------------------------------------------------------------------------------------
HIST_TICKER = "KXNFLGAME-26SEP09NESEA-SEA"
HIST_CLOSE_NS = iso_to_ns("2026-09-10T03:28:38Z")
POST_CUTOFF_NS = iso_to_ns("2026-12-01T00:00:00Z")


def test_market_routing_pre_cutoff_goes_straight_to_historical():
    fake = FakeKalshi({f"/historical/markets/{HIST_TICKER}": (200, market_body(HIST_TICKER))})
    with make_client(fake) as client:
        market, era = client.get_market(HIST_TICKER, HIST_CLOSE_NS)
    assert (market["ticker"], era) == (HIST_TICKER, k.HISTORICAL)
    assert fake.paths == [f"/historical/markets/{HIST_TICKER}"]


def test_404_fallback_picks_historical_for_pre_cutoff_market():
    # Routing hint wrongly says post-cutoff: live 404s (as verified live), historical answers.
    fake = FakeKalshi(
        {
            f"/markets/{HIST_TICKER}": (404, fixture("market_not_found.json")),
            f"/historical/markets/{HIST_TICKER}": (200, market_body(HIST_TICKER)),
        }
    )
    with make_client(fake) as client:
        market, era = client.get_market(HIST_TICKER, POST_CUTOFF_NS)
    assert era == k.HISTORICAL
    assert fake.paths == [f"/markets/{HIST_TICKER}", f"/historical/markets/{HIST_TICKER}"]


def test_404_from_both_eras_raises_not_found():
    with make_client(FakeKalshi()) as client, pytest.raises(k.NotFoundError):
        client.get_market(HIST_TICKER, HIST_CLOSE_NS)


def test_trades_empty_live_answer_falls_back_to_historical():
    # Verified live: /markets/trades answers 200 with 0 trades for a pre-cutoff market.
    fake = FakeKalshi(
        {
            "/markets/trades": (200, {"cursor": "", "trades": []}),
            "/historical/trades": (200, {**fixture("trades_page_historical.json"), "cursor": ""}),
        }
    )
    with make_client(fake) as client:
        trades, era = client.get_trades(HIST_TICKER, POST_CUTOFF_NS)
    assert era == k.HISTORICAL and len(trades) == 5
    assert fake.paths == ["/markets/trades", "/historical/trades"]
    times = [t["created_time"] for t in trades]
    assert times == sorted(times)


# --------------------------------------------------------------------------------------------
# Partitions + idempotency
# --------------------------------------------------------------------------------------------
def _mtimes(root: Path) -> dict[Path, int]:
    return {p: p.stat().st_mtime_ns for p in root.rglob("*") if p.is_file()}


def test_ingest_markets_writes_week_partition_then_rerun_writes_nothing(tmp_path, schedule):
    et = "KXNFLGAME-26SEP09NESEA"
    one_game = schedule.filter(pl.col("game_id") == "2026_01_NE_SEA")
    fake = FakeKalshi(
        {
            f"/events/{et}": (200, fixture("event_pre_cutoff.json")),
            f"/historical/markets/{et}-SEA": (200, market_body(f"{et}-SEA")),
            f"/historical/markets/{et}-NE": (200, market_body(f"{et}-NE")),
        }
    )
    with make_client(fake) as client:
        (wr,) = k.ingest_markets(client, one_game, [1], root=tmp_path, variants=VARIANTS)
    assert (wr.status, wr.events, wr.markets, wr.misses) == ("written", 1, 2, [])
    assert wr.eras == {k.HISTORICAL: 2}
    assert not any(p.startswith("/markets/") for p in fake.paths)  # routed, no live 404s

    mk = tmp_path / "raw/kalshi/markets/season=2026/week=1/markets.json"
    ev = tmp_path / "raw/kalshi/events/season=2026/week=1/events.json"
    assert is_done(mk) and is_done(ev)
    assert [m["ticker"] for m in read_raw_json(mk)] == [f"{et}-NE", f"{et}-SEA"]
    assert read_marker(mk)["row_count"] == 2
    (rec,) = read_raw_json(ev)
    assert (rec["game_id"], rec["status"], rec["event_ticker"]) == (
        "2026_01_NE_SEA",
        "confirmed",
        et,
    )
    assert k.confirmed_event_tickers(tmp_path, 2026, [1]) == {et}

    before, n_calls = _mtimes(tmp_path), len(fake.calls)
    assert marker_path(mk) in before
    with make_client(fake) as client:
        (again,) = k.ingest_markets(client, one_game, [1], root=tmp_path, variants=VARIANTS)
    assert again.status == "skipped" and again.markets == 2
    assert len(fake.calls) == n_calls  # no network at all
    assert _mtimes(tmp_path) == before  # nothing rewritten


def test_ingest_markets_failure_leaves_week_unwritten(tmp_path, schedule):
    et = "KXNFLGAME-26SEP09NESEA"
    one_game = schedule.filter(pl.col("game_id") == "2026_01_NE_SEA")
    fake = FakeKalshi(
        {
            f"/events/{et}": (200, fixture("event_pre_cutoff.json")),
            f"/historical/markets/{et}-SEA": (200, market_body(f"{et}-SEA")),
        }
    )
    with make_client(fake) as client:
        (wr,) = k.ingest_markets(client, one_game, [1], root=tmp_path, variants=VARIANTS)
    assert wr.status == "failed"
    assert [f.unit for f in wr.failures] == [f"{et}-NE"]
    assert not (tmp_path / "raw/kalshi/markets").exists()


def test_fetch_bars_chunks_dedupes_and_is_idempotent(tmp_path):
    hist = fixture("candles_historical.json")["candlesticks"]

    def candles(params: dict[str, str]) -> dict[str, Any]:
        return {"candlesticks": hist, "ticker": HIST_TICKER}  # same candles every chunk

    fake = FakeKalshi({f"/historical/markets/{HIST_TICKER}/candlesticks": (200, candles)})
    market = market_body(HIST_TICKER)["market"]
    with make_client(fake) as client:
        rep = k.fetch_bars(client, {1: [market]}, [1], root=tmp_path, season=2026, window_hours=60)
    assert (rep.written, rep.skipped, rep.failures) == (1, 0, [])
    assert rep.eras == {k.HISTORICAL: 1}
    # 60 h window in <= 24 h chunks -> 3 calls, contiguous, ending at close_time.
    spans = [(int(p["start_ts"]), int(p["end_ts"])) for _, p in fake.calls]
    assert len(spans) == 3 and all(hi - lo <= 24 * 3600 for lo, hi in spans)
    assert spans[-1][1] == HIST_CLOSE_NS // 10**9
    assert spans[0][0] == spans[-1][1] - 60 * 3600
    assert all(p["period_interval"] == "1" for _, p in fake.calls)

    path = tmp_path / f"raw/kalshi/bars/season=2026/week=1/market={HIST_TICKER}/bars.json"
    bars = read_raw_json(path)
    ts = [b["end_period_ts"] for b in bars]
    assert ts == sorted(set(ts)) and len(bars) == len(hist)

    before, n_calls = _mtimes(tmp_path), len(fake.calls)
    with make_client(fake) as client:
        again = k.fetch_bars(
            client, {1: [market]}, [1], root=tmp_path, season=2026, window_hours=60
        )
    assert (again.written, again.skipped) == (0, 1)
    assert len(fake.calls) == n_calls and _mtimes(tmp_path) == before


def test_fetch_bars_failure_is_listed_not_raised(tmp_path):
    market = market_body(HIST_TICKER)["market"]
    with make_client(FakeKalshi()) as client:
        rep = k.fetch_bars(client, {1: [market]}, [1], root=tmp_path, season=2026, window_hours=60)
    assert rep.written == 0 and [f.unit for f in rep.failures] == [HIST_TICKER]


# --------------------------------------------------------------------------------------------
# Cross-check
# --------------------------------------------------------------------------------------------
def test_cross_check_reports_settled_event_missed_by_construction(schedule):
    page = fixture("markets_page.json")
    page["cursor"] = ""
    extra = copy.deepcopy(page["markets"][0])
    extra["event_ticker"] = "KXNFLGAME-26SEP13CHICAR"  # week 1, not in `confirmed`
    page["markets"].append(extra)
    fake = FakeKalshi({"/markets": (200, page)})
    with make_client(fake) as client:
        cc = k.cross_check_settled(client, {"KXNFLGAME-26SEP09NESEA"}, schedule, [1, 2])
    assert cc.missed == ["KXNFLGAME-26SEP13CHICAR (week 1)"]
    assert cc.in_weeks == 1
    # fixture events are mid-December: outside every week in the sample schedule
    assert cc.no_week and all("26DEC" in e for e in cc.no_week)
    assert fake.calls[0][1]["status"] == "settled"


def test_parse_weeks():
    assert parse_weeks("1-14") == list(range(1, 15))
    assert parse_weeks("1,3,5-7") == [1, 3, 5, 6, 7]
    with pytest.raises(ValueError):
        parse_weeks("5-3")
