# OddsBook Lake - data-quality report

- **Run:** 2026-12-19 07:26:31 UTC
- **Data window:** season 2026, weeks 1-14 (trades: week 14)
- **Games:** 208 completed matched games (208 REG games in those weeks in nflverse)
- **Markets:** 416  |  **Minute bars:** 1,152,120  |  **Trades:** 1,687,904 (30 markets)

## Matching (Kalshi event -> nflverse game)

- Events: 208; matched: 208; quarantined: 0; match rate: 100.00%
- match_method: exact=208

| Quarantine reason (game_map) | Events |
| --- | ---: |
| UNPARSEABLE_TICKER | 0 |
| AMBIGUOUS_TICKER | 0 |
| UNKNOWN_TEAM_CODE | 0 |
| NO_SCHEDULE_MATCH | 0 |
| MULTIPLE_MATCHES | 0 |
| GAME_NOT_COMPLETED | 0 |
| MARKET_COUNT_NOT_2 | 0 |

Clean-layer quarantine (rows that could not be typed / duplicates):

- none (0 rows quarantined in markets, minute_bars, trades, games)

## Checks

6 checks: 3 passed, 1 failed, 2 warned.

| Check | Severity | Status | Checked | Failed | Note |
| --- | --- | --- | ---: | ---: | --- |
| market_count | error | PASS | 208 | 0 | 208/208 games (100.0%) have 2 markets |
| settlement | error | PASS | 207 | 0 | 207 decisive games checked, 0 failed; ties (explained category, not in n_checked): 1 - 2026_05_NYG_WAS 27-27 settled scalar/scalar 5000/5000 (as expected) |
| pair_sum | warn | WARN | 490299 | 2 | 2 of 490,299 game-minutes flagged (0.00%) in 2/208 games |
| trade_sanity | error | FAIL | 1687904 | 7743 | week(s) 14: 1,687,904 trades / 30 markets; duplicate_trade_id=0, yes_price_out_of_[100,9900]=0, market_not_in_clean_markets=0, ts_before_open=0, ts_after_close=7743 |
| gaps | warn | PASS | 20 | 0 | top-10 games (20 markets x 60 min): 0 zero-volume + 0 missing-bar minutes of 1200 |
| volume_reconciliation | warn | WARN | 79170 | 20010 | 30 markets, 79,170 market-minutes: exact 74.73%, median \|diff\| 0, max \|diff\| 353; raw-decimal exact 100.00% |

### Failures

#### pair_sum (WARN)

Per game-minute with a yes mid on both markets (bid/ask close mid, fallback close): |home_mid + away_mid - 1.0| > 0.05 is flagged. Examples sorted by |deviation|.

Note: 2 of 490,299 game-minutes flagged (0.00%) in 2/208 games

Showing 2 of 2 failing rows.

| game_id | minute_end_utc | home_mid_e4 | away_mid_e4 | sum_minus_1_e4 | home_spread_e4 | away_spread_e4 | home_volume | away_volume | in_game |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026_02_IND_KC | 2026-09-21T03:38:00Z | 6500 | 2900 | -600 | 1600 | 600 | 455441 | 669703 | True |
| 2026_02_NO_BAL | 2026-09-20T19:46:00Z | 2100 | 7350 | -550 | 600 | 500 | 74158 | 59403 | True |

#### trade_sanity (FAIL)

Unique trade_id; 100 <= yes_price_e4 <= 9900; trade ts within the market's [open_ts, close_ts]; market exists in clean/markets.

Note: week(s) 14: 1,687,904 trades / 30 markets; duplicate_trade_id=0, yes_price_out_of_[100,9900]=0, market_not_in_clean_markets=0, ts_before_open=0, ts_after_close=7743

Showing 5 of 7743 failing rows.

| violation | trade_id | market_ticker | ts_utc | yes_price_e4 | count | open_utc | close_utc | result |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| ts_after_close | 072bee1d-9d49-a2d4-e289-7f124ddabd9f | KXNFLGAME-26DEC10MINNE-MIN | 2026-12-11T04:19:26.011Z | 9900 | 5 | 2026-12-01T05:06:00.000Z | 2026-12-11T04:19:26.000Z | yes |
| ts_after_close | 072bee1d-9d49-89f8-efae-502db6fdf0ef | KXNFLGAME-26DEC10MINNE-MIN | 2026-12-11T04:19:26.265Z | 9900 | 33 | 2026-12-01T05:06:00.000Z | 2026-12-11T04:19:26.000Z | yes |
| ts_after_close | 072bee1d-9d49-b2b8-3420-391b03cccfe7 | KXNFLGAME-26DEC10MINNE-MIN | 2026-12-11T04:19:26.416Z | 9900 | 63 | 2026-12-01T05:06:00.000Z | 2026-12-11T04:19:26.000Z | yes |
| ts_after_close | 072bee1d-9d49-8e80-24d1-ee15ae182617 | KXNFLGAME-26DEC10MINNE-MIN | 2026-12-11T04:19:26.523Z | 9900 | 36 | 2026-12-01T05:06:00.000Z | 2026-12-11T04:19:26.000Z | yes |
| ts_after_close | 072bee1d-9d49-8938-504b-02a761cc0c13 | KXNFLGAME-26DEC10MINNE-MIN | 2026-12-11T04:19:26.703Z | 9900 | 7 | 2026-12-01T05:06:00.000Z | 2026-12-11T04:19:26.000Z | yes |

#### volume_reconciliation (WARN)

Trades weeks: per market-minute, sum of clean trade count vs clean bar volume (trade at t belongs to the bar ending at ceil(t, 1 min)). Examples sorted by |diff|.

Note: 30 markets, 79,170 market-minutes: exact 74.73%, median |diff| 0, max |diff| 353; raw-decimal exact 100.00%

Showing 5 of 20010 failing rows.

| market_ticker | minute_end_utc | bar_volume | trade_count | n_trades | diff | within_rounding |
| --- | --- | --- | --- | --- | --- | --- |
| KXNFLGAME-26DEC10MINNE-NE | 2026-12-11T04:19:00Z | 2546546 | 2546899 | 4069 | 353 | True |
| KXNFLGAME-26DEC13DENNYJ-NYJ | 2026-12-13T21:25:00Z | 904038 | 904344 | 1768 | 306 | True |
| KXNFLGAME-26DEC13BUFGB-GB | 2026-12-14T04:39:00Z | 1681313 | 1681024 | 4367 | -289 | True |
| KXNFLGAME-26DEC13DENNYJ-NYJ | 2026-12-13T21:22:00Z | 616412 | 616161 | 4538 | -251 | True |
| KXNFLGAME-26DEC13BUFGB-GB | 2026-12-14T04:40:00Z | 756823 | 756620 | 4405 | -203 | True |

## Explanations

- **pair_sum (WARN):** 2 of 490,299 game-minutes (0.0004%) have |home_mid + away_mid - 1| > 0.05, in 2 of 208 games (median |sum - 1| over all game-minutes: 0.0000). The two YES legs stay within 5c of summing to 1 in all but a handful of minutes.
  Flagged minutes: 2/2 after kickoff, 1/2 with a >= 10c spread or one-sided book on a leg, 0/2 with a leg that did not trade that minute (smallest leg volume among flagged minutes: 59,403), 0/2 summing above 1; so these are NOT thin/stale minutes - they are isolated in-game minutes on heavily traded legs.
- **trade_sanity (FAIL):** Violations by rule over 1,687,904 trades in 30 markets: ts_after_close=7743.
  All 7,743 ts_after_close trades (0.46% of trades, 29 of 30 markets) are at most 59.9s after close_time; 7,366 trade at the settled side's extreme (99c on the yes-settled market, 1c on the no-settled one), the rest are: KXNFLGAME-26DEC13TBBAL-BAL (settled no) 181 trades at 2-3c within 2.7s; KXNFLGAME-26DEC13TBBAL-TB (settled yes) 196 trades at 95-98c within 2.7s. The data alone cannot say whether close_time precedes the actual trading halt, so the rule is left strict (no grace window).
- **volume_reconciliation (WARN):** Clean layer: 74.73% of 79,170 market-minutes match exactly (median |diff| 0, max 353); 20,010 of the 20,010 mismatches are within the per-trade rounding bound (|diff| <= ceil(n_trades/2)).
  On the RAW decimal strings the same comparison matches 79,170 of 79,170 minutes (100.00%, max |diff| 0.00) across 30 markets: every bar's volume_fp equals the sum of its trades' count_fp exactly (each contract counted once, not per side; 0 of 1,687,904 raw trades are block trades). Every clean-layer mismatch therefore comes from `clean` rounding each fractional count_fp (e.g. 6.32 -> 6) to an integer before summing.
  Excluded (no bar to compare against): 88,494 trades before each market's first ingested bar (bars cover only the final 60h) and 15,304 after its last bar (bars end at the last full minute before close_time; see trade_sanity for the post-close trades).
- **Tie game 2026_05_NYG_WAS** (27-27): both markets settled result `scalar`/`scalar` at 5000/5000 e4 - a 50/50 split, which is how Kalshi settles a tie. Counted as an explained category, not a settlement failure; it has no winner for calibration.
