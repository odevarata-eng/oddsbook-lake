# OddsBook Lake

OddsBook Lake archives Kalshi's NFL game contracts minute by minute for the 2026 season
(Weeks 1-14), matches every game to nflverse closing lines and final scores, verifies every
settlement, and scores Kalshi vs Vegas as forecasters. The result is a typed, partitioned Parquet
lake built for a trader or quant. Prices are exact integers and timestamps are UTC nanoseconds.
Every join is as-of with no look-ahead, and nothing is silently dropped. On top of the lake sit a
data-quality report and a calibration report that answer one question: before kickoff, is the
Kalshi price a better or worse forecast than the de-vigged Vegas closing moneyline?

## Headline results

All numbers below are quoted from [`reports/calibration_report.md`](reports/calibration_report.md)
and [`reports/dq_report.md`](reports/dq_report.md).

| What | Result |
| --- | --- |
| Coverage | **208** games / **416** markets / **1,152,120** minute bars / **1,687,904** Week-14 trades |
| Matching (Kalshi event -> nflverse game) | match rate **100%** (208/208, **0** quarantined) |
| Settlement | **207/207** decisive games settled correctly + **1** tie (`2026_05_NYG_WAS`, 27-27) settled 50/50 |
| Brier, 1h before kickoff (n=207) | Kalshi **0.2088** vs Vegas (multiplicative) **0.2091** |
| Log loss, 1h before kickoff (n=207) | Kalshi **0.6056** vs Vegas (multiplicative) **0.6058** |
| Kalshi vs Vegas gap | mean \|Kalshi - Vegas\| **0.90 pp**, median **0.75 pp**, **0** games > 5 pp apart; biggest **3.9 pp** (CLE at NO, Week 9) |
| DQ checks | **3** pass, **2** warn, **1** fail |

**Bottom line:** an hour before kickoff, Kalshi and the margin-removed Vegas closing line are
effectively the same forecast. With n=207, the difference is noise.

**The one failing check** is `trade_sanity`: **7,743** Week-14 trades are timestamped up to
~60 s after the market's `close_time`. Per the dq_report, they are all at most 59.9 s after close,
and 7,366 of them trade at the settled side's extreme. The data alone cannot say whether
`close_time` comes before the actual trading halt, so the rule stays strict (no grace window)
and the check fails on purpose. Details are in
[`reports/dq_report.md`](reports/dq_report.md#trade_sanity-fail).

## Architecture

```
                 ┌──────────────────────── Dagster (optional) ─────────────────────────┐
                 │  season-week partitions 2026-W01..W14, asset checks over the lake   │
                 └─────────────────────────────────────────────────────────────────────┘

  SOURCES                         LAKE (Parquet, hive season=/week=)                 OUTPUTS
  ───────                         ──────────────────────────────────                 ───────
  Kalshi live API ──────┐
   /markets, /series/…  │  ingest   ┌──────────┐  clean   ┌──────────────┐
   candlesticks, trades ├─────────> │ data/raw │ ───────> │ data/clean   │
                        │  (≤2 rps) └──────────┘    │     │ markets      │
  Kalshi historical ────┤  routed per market        │     │ minute_bars  │
   /historical/*        │  by the settlement cutoff │     │ trades       │
                        │                           │     │ games        │
  nflverse games.csv ───┘                           │     └──────┬───────┘
                                                    │            │ match + report
                                                    v            v
                                      ┌──────────────────┐   ┌─────────────────┐
                                      │ data/quarantine  │<──│ data/final      │
                                      │ (+ reason column)│   │ game_map        │
                                      └──────────────────┘   │ game_probs      │
                                                             └───────┬─────────┘
                                                                     │ check / report
                                                                     v
                                               reports/dq_report.md
                                               reports/calibration_report.md
                                               reports/demo_report.html

  ENTRY POINTS:  `oddsbook all` | `oddsbook demo --week 14` | Streamlit app (app.py) | Dagster
```

- `src/lakekit/` is a domain-agnostic toolkit for conventions, storage and the quality-check
  runner. It has zero NFL/Kalshi knowledge, and a test enforces that.
- `src/oddsbook/` holds everything source-specific: ingest, clean, matching, devig, checks, report,
  the CLI and the Dagster definitions.

## Run it

```bash
# install (dev + orchestration groups; CI uses this)
uv sync --all-groups
# or, dev group plus Dagster only
uv sync --group orchestration

# full pipeline: ingest (config weeks) -> clean -> match -> check -> report
uv run oddsbook all

# end-to-end on one real week (ingests it if missing) + a one-screen summary
uv run oddsbook demo --week 14

# one-button UI (same code path as `oddsbook demo`)
uv run streamlit run app.py        # or: ./run_ui.sh

# Dagster: materialize everything for one season-week partition, or open the UI
uv run dagster asset materialize -m oddsbook.orchestration.definitions --select '*' --partition 2026-W14
uv run dagster dev -m oddsbook.orchestration.definitions
```

You can also run the steps one by one: `oddsbook probe | ingest | clean | match | check | report`.
Run `uv run oddsbook <cmd> -h` for options. Source settings (base URL, series, rate limit,
season/weeks, bar window, paths) live in [`config/sources.yaml`](config/sources.yaml).

## How to verify it works

Run the test suite. It uses trimmed real API responses in `tests/fixtures/` and never touches the
network.

```bash
uv run pytest -q
```

```
217 passed, 1 warning in 4.70s
```

Run the demo:

```bash
uv run oddsbook demo --week 14
```

```
== OddsBook demo: 2026 week 14
Games ingested:   15 nflverse games; 15 Kalshi events (30 markets)
Matching:         15 events matched, 0 quarantined (match rate 100.0%)
Settlement:       15/15 decisive games settled as the final score says (100.0%); ties excluded: 0
Forecast accuracy, 1h before kickoff (n=15 games; lower is better):
  Kalshi (pair-normalized mid)  Brier 0.1748   log loss 0.5232
  Vegas closing line (mult.)    Brier 0.1729   log loss 0.5209
Biggest Kalshi-Vegas gap (0 game(s) this week > 5 pp apart):
  CHI at MIA (2026_14_CHI_MIA): chance MIA wins - Kalshi 7.5% vs Vegas 9.6% (-2.1 pp)
  result: CHI won 29-23
Pipeline steps:   clean=ok, match=ok, check=exit 1, report=ok
                  (check exit 1 = an error-severity check failed lake-wide; see reports/dq_report.md)
Reports:          reports/calibration_report.md, reports/demo_report.html
```

**`check=exit 1` is expected on this data.** It is the `trade_sanity` finding described above:
7,743 Week-14 trades are timestamped up to ~60 s after `close_time`. The rule is kept strict on
purpose. Read the full breakdown under "trade_sanity (FAIL)" in
[`reports/dq_report.md`](reports/dq_report.md). Every other step reports `ok`.

For the visual version, open [`reports/demo_report.html`](reports/demo_report.html) in a browser.
It is self-contained, with inline CSS and SVG and no external assets.

## Data dictionary

Conventions: `_e4` = integer price in 1/10,000 of a dollar (`"0.9900"` -> `9900`); `_ns` = int64
nanoseconds since the epoch, UTC. Every table carries `ingested_at_ns`, the time the raw data was
fetched from the source. Clean tables are sorted by ticker + time and partitioned
`season=/week=`. Rows that could not be typed go to `data/quarantine/<table>` with `reason`,
`detail` and the raw record as JSON.

### `data/clean/markets`: one row per Kalshi market (2 per game)

| Column | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `market_ticker` | str | | e.g. `KXNFLGAME-26SEP09NESEA-SEA` (event + team) |
| `event_ticker` | str | | e.g. `KXNFLGAME-26SEP09NESEA` (AWAY then HOME, ET gameday) |
| `team_code_raw` | str | | Kalshi team code from the ticker suffix (before canonicalisation) |
| `status` / `result` | str | | Kalshi status (`finalized`) / `yes`, `no` or `scalar` (tie) |
| `open_ts_ns` / `close_ts_ns` | int64 | ns UTC | Market open / close time |
| `settlement_value_e4` | int64 | 1e-4 $ | Settlement value from `settlement_value_dollars` (the source of truth) |
| `last_price_e4` | int64 | 1e-4 $ | Last traded price (not the settlement) |
| `volume` | int64 | contracts | `volume_fp` rounded half-even |

### `data/clean/minute_bars`: one row per market per minute

| Column | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `market_ticker` | str | | Market |
| `ts_ns` | int64 | ns UTC | Bar **end** time; the bar covers (ts - 60 s, ts] |
| `open_e4` / `high_e4` / `low_e4` / `close_e4` | int64 | 1e-4 $ | Trade-price OHLC; null in untraded minutes |
| `yes_bid_close_e4` / `yes_ask_close_e4` | int64 | 1e-4 $ | YES bid / ask at bar close |
| `volume` | int64 | contracts | Contracts traded in the minute |
| `open_interest` | int64 | contracts | Open interest at bar close |

### `data/clean/trades`: one row per trade (trades weeks only)

| Column | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `trade_id` | str | | Kalshi trade id (unique; duplicates are quarantined) |
| `market_ticker` | str | | Market |
| `ts_ns` | int64 | ns UTC | `created_time` |
| `yes_price_e4` / `no_price_e4` | int64 | 1e-4 $ | Execution price of the YES / NO side |
| `count` | int64 | contracts | `count_fp` rounded half-even |
| `taker_side` | str | | `yes` / `no` |

### `data/clean/games`: one row per nflverse game

| Column | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `game_id` | str | | e.g. `2026_01_NE_SEA` |
| `season` / `week` / `game_type` | int64 / int64 / str | | Schedule keys (`REG` for matching) |
| `kickoff_ts_ns` | int64 | ns UTC | `gameday` + `gametime` (US Eastern) converted to UTC |
| `away_team` / `home_team` | str | | nflverse team codes |
| `away_score` / `home_score` | int64 | points | Final score (null if not played) |
| `home_win` | bool | | Home won; null for a tie or an unplayed game |
| `home_moneyline` / `away_moneyline` | int32 | American odds | Closing moneylines (e.g. `-150`, `+130`) |
| `spread_line_e1` | int64 | 0.1 pt | nflverse `spread_line` in tenths of a point |

### `data/final/game_map`: one row per matched Kalshi event

| Column | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `event_ticker` | str | | Kalshi event |
| `game_id` | str | | Matched nflverse game |
| `home_market_ticker` / `away_market_ticker` | str | | Which of the 2 markets is the home / away team |
| `match_method` | str | | `exact`, `swapped`, optionally `+date_pm1` |

Unmatched events go to `data/quarantine/game_map` with `reason` in `UNPARSEABLE_TICKER`,
`AMBIGUOUS_TICKER`, `UNKNOWN_TEAM_CODE`, `NO_SCHEDULE_MATCH`, `MULTIPLE_MATCHES`,
`GAME_NOT_COMPLETED` or `MARKET_COUNT_NOT_2`.

### `data/final/game_probs`: one row per matched, completed, decisive game

| Column | Type | Unit | Meaning |
| --- | --- | --- | --- |
| `game_id`, `season`, `week`, `kickoff_ts_ns`, teams, scores, `home_win` | | | From `games` |
| `event_ticker`, `home_market_ticker`, `away_market_ticker` | str | | From `game_map` |
| `home_moneyline` / `away_moneyline` | int32 | American odds | Vegas closing line |
| `kalshi_home_p_{h}` | float | probability | Pair-normalized home win prob, home / (home + away), at horizon `h` in `24h`, `1h`, `5m` |
| `kalshi_home_p_raw_{h}` / `kalshi_away_p_raw_{h}` | float | probability | Each market's own YES mid (bid/ask close mid, else last trade) |
| `kalshi_{home,away}_bar_ts_ns_{h}` | int64 | ns UTC | End time of the as-of bar used |
| `kalshi_{home,away}_stale_{h}` | bool | | Bar more than 30 minutes older than the cutoff, or no bar |
| `vegas_home_p_{mult,power,shin}` | float | probability | De-vigged Vegas home win prob, 3 methods |

Ties go to `data/quarantine/game_probs` with reason `TIE_NO_WINNER`.

## Design decisions

- **Integer prices in 1/10,000 of a dollar (`_e4`).** The API's `*_dollars` decimal strings are
  parsed exactly (string -> Decimal -> int) and never pass through a float. This avoids float
  drift, and sub-cent prices still fit. Floats appear only in the final layer (probabilities and
  metrics).
- **Timestamps are int64 nanoseconds UTC (`_ns`).** There are no timezone-naive datetimes anywhere.
  Kickoff is converted from US Eastern wall-clock time once, in `clean`.
- **As-of joins with no look-ahead, plus stale flags.** The Kalshi probability at horizon `h` is
  the last minute bar that *ends* at or before `kickoff - h`. The code asserts that no bar after
  the cutoff is ever returned. Stale bars (more than 30 minutes older than the cutoff) are kept
  and flagged rather than dropped.
- **Quarantine instead of dropping.** Any row that cannot be typed, any duplicate, any unmatched
  event and any tie lands in `data/quarantine/...` with a `reason`. Row counts in == clean +
  quarantine (asserted per partition).
- **Settlement comes from `settlement_value_dollars`, never `last_price`.** Winners settle at
  1.0000 but often show a last price of 0.9900.
- **Dual Kalshi endpoints.** Markets settled before the **2026-10-21** settlement cutoff exist only
  under `/historical/*`. Later ones are on the live endpoints. Each market is routed on its own
  (kickoff + a few hours vs the cutoff), and the same parser handles both candle flavours.
- **Rate limiting.** Kalshi is paced at 2 req/s, with exponential backoff that honours
  `Retry-After`. The probe saw HTTP 429s on bursts of rapid requests.
- **Three margin-removal (devig) methods.** Multiplicative, power and Shin
  (`src/oddsbook/devig.py`):

  Multiplicative removal takes the bookmaker's margin off both sides in proportion to their implied probabilities. Power and Shin removal assume the margin is not spread evenly: bookmakers shade longshot prices more, because bettors overbet longshots (the favourite-longshot bias). Both methods therefore take more margin off the longshot than the favourite, which pushes probability toward the favourite compared with the multiplicative result. We headline the multiplicative number because it is the industry default and the easiest to defend; at n=207 the three methods differ by less than 0.0003 Brier, far below sampling noise.

## Data sources and terms

- **Kalshi public Trade API v2** (`https://api.elections.kalshi.com/trade-api/v2`). It needs no
  authentication. We cap requests at 2 req/s by choice, to stay well inside Kalshi's limits.
- **nflverse** open data (`games.csv`: schedule, final scores, closing moneylines and spreads).
- **Raw data is NOT redistributed in this repo.** `data/` is gitignored. Only derived reports
  (`reports/`) are committed. To rebuild the lake, run the pipeline yourself. Use of each source
  is subject to its own terms.

## Roadmap

- **In-game repricing vs play-by-play:** align Kalshi minute bars with nflverse play-by-play to
  measure how fast and how accurately the price reacts to scoring plays and turnovers.
- **Kalshi-Polymarket gap after fees:** the same games on Polymarket, compared net of each
  venue's fees, to see whether any cross-venue gap survives execution costs.
- **Live capture to Redpanda/Kafka:** stream trades and order-book updates during games instead
  of backfilling after settlement.
- **NBA via config:** the pipeline is driven by `config/sources.yaml`, so a new league should be
  a new series, team-code map and schedule source rather than new code.
- **OrderBook Lake (Nasdaq ITCH):** reuse `lakekit` (integer prices, ns timestamps, partitioned
  storage, quarantine, the check runner) for an equities order-book lake.
