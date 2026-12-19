# OddsBook Lake

Kalshi NFL game contracts (series `KXNFLGAME`, 2026 season, completed Weeks 1-14) + nflverse
`games.csv` -> typed Parquet lake -> Kalshi<->nflverse game matching (with quarantine) ->
settlement/DQ checks -> Kalshi-vs-Vegas calibration report.

## Layout

- `src/lakekit/` - shared, domain-agnostic toolkit. **ZERO NFL/Kalshi knowledge** (no tickers,
  team codes, endpoint paths, sport terms). A test greps it to enforce this.
- `src/oddsbook/` - everything source/domain specific. CLI entry point: `oddsbook` ->
  `oddsbook.cli:main` (argparse; subcommands `probe, ingest, clean, match, check, report, demo, all`).
- `config/sources.yaml` - source config (base URL, series, rate limit, season/weeks, paths).
- `tests/fixtures/` - trimmed real API responses captured by `oddsbook probe`.
- `data/` - the lake (gitignored). `data/raw/nflverse/games.csv` is pre-downloaded; never delete it.

## Tooling

- uv, Python 3.12, src layout. `uv sync --all-groups` (CI) or `uv sync` (dev group only).
  Dagster lives in the separate `orchestration` dependency group.
- Ruff: line-length 100, rules E,F,I,UP,B. CI runs `ruff check`, `ruff format --check`, `pytest -q`.

## Data conventions

- **Prices**: int64 in 1/10,000 of a dollar, column suffix `_e4` (e.g. `"0.9900"` -> `9900`).
  Parse the API's `*_dollars` decimal strings exactly (string/Decimal -> int), never via float.
- **Timestamps**: int64 nanoseconds since epoch, UTC, column suffix `_ns`.
- **American odds**: int (e.g. `-150`, `+130`).
- **Floats only in the final layer** (probabilities, calibration metrics, report tables).
- **Layers**: `data/raw` -> `data/clean` -> `data/final`, plus `data/quarantine`.
- **Lineage**: every row carries `ingested_at_ns`.
- **Parquet**: sorted by ticker + time; partitioned `season=/week=` (hive style).
- **Nothing silently dropped**: unmatched/invalid rows go to `data/quarantine` with a `reason`
  column. Row counts in == clean + quarantine.
- **Tests use fixtures in `tests/fixtures`, never the network.**

## Decisions

- **Kalshi `max_rps` = 2** (the plan said 8). Probe evidence: bursts of ~6 rapid requests return
  HTTP 429 `{"error":{"code":"too_many_requests"}}`. Clients pace at <=2 req/s (probe uses
  >=0.6 s spacing) with exponential backoff that honours `Retry-After`.

## Verified source facts

Facts verified against the live API. Treat as ground truth; update only from new probe evidence.

### Kalshi (from initial manual probe)

- Base URL `https://api.elections.kalshi.com/trade-api/v2` works WITHOUT auth.
- Rate limits are aggressive: bursts of ~6 rapid requests -> HTTP 429
  `{"error":{"code":"too_many_requests"}}`. Pace <=2 req/s, exponential backoff, honour Retry-After.
- `GET /historical/cutoff`: `market_settled_ts` and `trades_created_ts` = `2026-10-21T00:00:00Z`.
  Markets settled before that live ONLY under `/historical/*`. Live
  `GET /events/{event_ticker}?with_nested_markets=true` returns the event but `markets: []` for
  pre-cutoff games. `GET /historical/markets/{ticker}` works and returns the full market object.
- Ticker format: event `KXNFLGAME-YYMMMDD<AWAY><HOME>` (e.g. `KXNFLGAME-26SEP09NESEA` = NE at SEA,
  Sep 9 2026; `KXNFLGAME-26DEC17SFLAC`); market ticker = event + `-` + team code
  (e.g. `...-SEA`). Team order in the ticker is AWAY then HOME in examples seen.
- Prices: integer-cent fields (`last_price`) are null; `*_dollars` strings are populated:
  `last_price_dollars "0.9900"`, `yes_bid_dollars`, `yes_ask_dollars`, `no_bid_dollars`,
  `no_ask_dollars`. Result: `result` `"yes"`/`"no"`; also `expiration_value` (e.g. `"Seattle"`).
- Trades (`GET /markets/trades?ticker=`): `trade_id`, `created_time` (ISO, microsecond precision),
  `yes_price_dollars`, `no_price_dollars`, `count_fp` (string float), `taker_side` (`yes`/`no`),
  `taker_outcome_side`, `taker_book_side`, `is_block_trade`.
- The live settled-markets list's first page reached back only to ~2026-10-12 close_time; Week 1
  (Sep 2026) markets are NOT in the live list - fetch per-ticker from
  `/historical/markets/{ticker}`.

### Kalshi (from Stage C `oddsbook ingest kalshi --what markets`, 2026-12-19)

- Schedule construction found all 208 Weeks 1-14 events with the primary candidate (gameday ET,
  AWAY then HOME, incl. the 9 neutral-site games); no swapped/date fallback was needed.
- Kalshi team codes differing from nflverse: `JAX`->`JAC`, `LA`->`LAR`. `WAS` and `LV` are the
  same as nflverse (the `WSH`/`LVR` variants were never needed).
- `GET /events/{ticker}` -> HTTP 404 `{"error":{"code":"not_found"}}` for a non-existent
  ticker. For post-cutoff events the response's top-level `markets` holds the 2 markets (even
  without `with_nested_markets`); for pre-cutoff events it is `[]`.
- `GET /markets/{ticker}` (live) and `/historical/markets/{ticker}` both return `{"market": {...}}`.
  Routing by kickoff+4h vs the cutoff was exact: Weeks 1-6 historical, 7-14 live, zero 404s.
- The live settled list (264 markets / 132 events, close_time 2026-10-12 .. 2026-12-18) includes
  some pre-cutoff-close markets (Oct 12-20) yet per-ticker fetches for those are historical-only.
- Tie games settle `result: "scalar"`, `settlement_value_dollars "0.5000"` on both markets
  (2026_05_NYG_WAS, 27-27 OT).

### Kalshi (from Stage D `oddsbook clean` over all real raw data, 2026-12-19)

- Historical candles (`/historical/markets/{t}/candlesticks`): `price`/`yes_bid`/`yes_ask`
  sub-object values are **dollar decimal strings** (`"close": "0.3800"`), NOT integer cents;
  `volume`/`open_interest` are fractional strings (`"75.66"`). Clean still accepts int = cents.
- Untraded minutes ARE present (not omitted): `price.{open,high,low,close,mean}` = null,
  `price.previous` set, `volume "0.00"`, bid/ask populated (~16% of all bars) -> `close_e4` null.
- All 416 markets: `status "finalized"`, `settlement_value_dollars` populated, `volume` null and
  `volume_fp` populated. Winners settle `1.0000` but `last_price_dollars` is `0.9900`; the tie's
  WAS market has `last_price_dollars "0.5100"` vs settlement `0.5000` -> settlement must come
  from `settlement_value_dollars`, never `last_price`.
- Every Weeks 1-14 event ticker is AWAY then HOME on the ET gameday (208/208 `exact`), incl. the
  9 neutral-site games. No real code pair produces an ambiguous ticker split.

### nflverse

- `data/raw/nflverse/games.csv` already downloaded. 2026 REG Weeks 1-14 complete: 208 games, all
  with `home_moneyline`/`away_moneyline`/`spread_line`. Columns include `game_id`
  (e.g. `2026_01_NE_SEA`), `season`, `game_type`, `week`, `gameday`, `gametime`, `away_team`,
  `home_team`, `away_score`, `home_score`.

### Kalshi (from `oddsbook probe`)

<!-- probe:begin -->
- `GET /markets?series_ticker=KXNFLGAME&status=settled` returns markets whose `status` is ['finalized'] (filter value `settled` != returned status value); response keys ['cursor', 'markets']. (probe 2026-12-19)
- LIVE candlesticks / post-cutoff market: `GET /series/KXNFLGAME/markets/{ticker}/candlesticks?start_ts&end_ts&period_interval=1` -> HTTP 200, 60 candles for a 60-minute window (top-level keys ['candlesticks', 'ticker']). Candle fields: end_period_ts, open_interest_fp, price, volume_fp, yes_ask, yes_bid. Sub-objects: `price` {close_dollars, high_dollars, low_dollars, mean_dollars, open_dollars, previous_dollars}; `yes_ask` {close_dollars, high_dollars, low_dollars, open_dollars}; `yes_bid` {close_dollars, high_dollars, low_dollars, open_dollars}. `end_period_ts` is epoch seconds, ascending=True, minute-aligned=True. Empty minutes: every minute present and traded; omission not observable in this window. (probe 2026-12-19)
- HISTORICAL candlesticks / pre-cutoff market: `GET /historical/markets/{ticker}/candlesticks?start_ts&end_ts&period_interval=1` -> HTTP 200, 60 candles for a 60-minute window (top-level keys ['candlesticks', 'ticker']). Candle fields: end_period_ts, open_interest, price, volume, yes_ask, yes_bid. Sub-objects: `price` {close, high, low, mean, open, previous}; `yes_ask` {close, high, low, open}; `yes_bid` {close, high, low, open}. `end_period_ts` is epoch seconds, ascending=True, minute-aligned=True. Empty minutes: every minute present and traded; omission not observable in this window. (probe 2026-12-19)
- cross-check: LIVE endpoint / pre-cutoff market: `GET /series/KXNFLGAME/markets/{ticker}/candlesticks` -> HTTP 404: `{"error": {"code": "not_found", "message": "not found"}}` (probe 2026-12-19)
- cross-check: HISTORICAL endpoint / post-cutoff market: `GET /historical/markets/{ticker}/candlesticks` -> HTTP 404: `{"error": {"code": "failed_to_get_market_by_ticker:_not_found", "message": "failed to get market by ticker: not found"}}` (probe 2026-12-19)
- Candle routing: live endpoint works for post-cutoff=True, pre-cutoff=False; historical endpoint works for pre-cutoff=True, post-cutoff=False (True = HTTP 200 with >=1 candle). (probe 2026-12-19)
- Trades for a post-cutoff market: `GET /markets/trades?ticker=...` -> HTTP 200, 5 trade(s) returned. (probe 2026-12-19)
  - `/markets/trades` response keys ['cursor', 'trades']; trade fields: count_fp, created_time, is_block_trade, no_price_dollars, taker_book_side, taker_outcome_side, taker_side, ticker, trade_id, yes_price_dollars.
- Trades for a pre-cutoff market: `GET /markets/trades?ticker=...` -> HTTP 200, 0 trade(s) returned. (probe 2026-12-19)
- Trades for a pre-cutoff market: `GET /historical/trades?ticker=...` -> HTTP 200, 5 trade(s) returned. (probe 2026-12-19)
  - `/historical/trades` response keys ['cursor', 'trades']; trade fields: count_fp, created_time, is_block_trade, no_price_dollars, taker_book_side, taker_outcome_side, taker_side, ticker, trade_id, yes_price_dollars.
<!-- probe:end -->
