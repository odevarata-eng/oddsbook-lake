# OddsBook Lake - Kalshi vs Vegas calibration

- **Run:** 2026-12-19 07:29:00 UTC
- **Data:** season 2026, weeks 1-14; 207 decisive matched games (tie excluded: `2026_05_NYG_WAS` (tie 27-27: no winner to score a forecast against)).
- **Question:** how well do Kalshi prices before kickoff predict who wins, compared with the de-vigged Vegas closing moneyline?

## Summary for a trader

An hour before kickoff, Kalshi and the margin-removed Vegas closing line are the same forecast for practical purposes: Brier 0.2088 for Kalshi vs 0.2091 for Vegas across 207 games, a difference far below what this sample size can distinguish. The two prices almost never disagree - the average gap is 0.9 percentage points, the median 0.75, and not one of the 207 games was more than 5 points apart (the largest gap, Cleveland at New Orleans in Week 9, was 3.9 points). For a trader that means there is no systematic Kalshi-versus-Vegas mispricing to harvest in this sample before kickoff; both markets are efficient against each other, and any edge would have to come in-game or from fees and execution, not from the pre-game price. (Sample caveat: 207 games from one season - small Brier differences like these are noise, and the conclusion is "no detectable difference", not "identical".)

## Accuracy: Brier score and log loss (lower is better)

| Source | Horizon | n | Brier | Log loss |
| --- | --- | ---: | ---: | ---: |
| Kalshi, pair-normalized | 24h before kickoff | 207 | 0.2097 | 0.6070 |
| Kalshi, pair-normalized | 1h before kickoff | 207 | 0.2088 | 0.6056 |
| Kalshi, pair-normalized | 5m before kickoff | 207 | 0.2084 | 0.6045 |
| Kalshi, raw home YES | 24h before kickoff | 207 | 0.2096 | 0.6068 |
| Kalshi, raw home YES | 1h before kickoff | 207 | 0.2087 | 0.6051 |
| Kalshi, raw home YES | 5m before kickoff | 207 | 0.2083 | 0.6043 |
| Vegas, multiplicative devig | closing line | 207 | 0.2091 | 0.6058 |
| Vegas, power devig | closing line | 207 | 0.2089 | 0.6052 |
| Vegas, Shin devig | closing line | 207 | 0.2089 | 0.6053 |
| Coin flip (always 50%) | reference | 207 | 0.2500 | 0.6931 |

Brier = mean squared error of the home-win probability (0 perfect, 0.25 = always 50%). Log loss = mean negative log-likelihood (0.693 = always 50%). n = games with a forecast for that row. Kalshi raw = the home market's own YES mid (it does not sum to 1 with the away market); pair-normalized = home / (home + away).

## Reliability (10 buckets): Kalshi 1h before kickoff vs Vegas closing line

| Bucket (home p) | Kalshi n | Kalshi mean pred | Kalshi home-win rate | Vegas n | Vegas mean pred | Vegas home-win rate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 0.0-0.1 | 1 | 0.075 | 0.000 | 1 | 0.096 | 0.000 |
| 0.1-0.2 | 3 | 0.172 | 0.000 | 3 | 0.178 | 0.000 |
| 0.2-0.3 | 18 | 0.251 | 0.278 | 17 | 0.256 | 0.235 |
| 0.3-0.4 | 37 | 0.356 | 0.297 | 33 | 0.353 | 0.303 |
| 0.4-0.5 | 28 | 0.451 | 0.464 | 30 | 0.439 | 0.433 |
| 0.5-0.6 | 28 | 0.562 | 0.500 | 37 | 0.561 | 0.514 |
| 0.6-0.7 | 38 | 0.641 | 0.632 | 34 | 0.647 | 0.676 |
| 0.7-0.8 | 35 | 0.748 | 0.771 | 36 | 0.747 | 0.750 |
| 0.8-0.9 | 16 | 0.837 | 0.750 | 14 | 0.839 | 0.786 |
| 0.9-1.0 | 3 | 0.915 | 1.000 | 2 | 0.913 | 1.000 |

Bucket = equal-width range of the forecast home-win probability; a well-calibrated source has its home-win rate close to its mean prediction in every bucket. Buckets with few games are noisy.

![Reliability curves](figures/reliability.png)

## How far apart are Kalshi (1h) and Vegas?

- Games with both forecasts: 207
- Mean |Kalshi 1h - Vegas mult|: **0.90 pp**; median: **0.75 pp**
- Games more than 5 pp apart: **0** (0.0%)

## Top-10 disagreements (Kalshi 1h vs Vegas mult)

| # | Game | Week | Kalshi 1h (home) | Vegas mult (home) | Kalshi - Vegas (pp) | Result | Closer |
| ---: | --- | ---: | ---: | ---: | ---: | --- | --- |
| 1 | CLE at NO | 9 | 62.5 | 66.4 | -3.9 | NO won 23-22 | Vegas |
| 2 | ARI at LA | 6 | 87.4 | 84.0 | +3.4 | ARI won 18-16 | Vegas |
| 3 | MIA at SF | 2 | 89.5 | 86.3 | +3.2 | SF won 35-13 | Kalshi |
| 4 | NO at BAL | 2 | 78.5 | 75.7 | +2.8 | NO won 24-17 | Vegas |
| 5 | ARI at LAC | 1 | 81.3 | 78.7 | +2.6 | ARI won 26-14 | Vegas |
| 6 | ATL at GB | 3 | 69.5 | 66.9 | +2.6 | ATL won 35-14 | Vegas |
| 7 | LAC at LA | 8 | 73.5 | 71.0 | +2.5 | LA won 24-9 | Kalshi |
| 8 | LV at SF | 9 | 79.5 | 77.2 | +2.3 | SF won 38-17 | Kalshi |
| 9 | KC at MIA | 3 | 15.5 | 17.8 | -2.3 | KC won 24-10 | Kalshi |
| 10 | BAL at BUF | 8 | 61.5 | 59.3 | +2.2 | BUF won 36-10 | Kalshi |

Probabilities are for the HOME team, in %. Closer = whose forecast was nearer the actual result (1 = home won, 0 = away won).

## Methods and caveats

- **Kalshi probability at horizon h** (24h, 1h, 5m before the nflverse kickoff time): as-of join - the last 1-minute bar of the market that ENDS at or before `kickoff - h` (a bar ending at T covers (T-60s, T], so no price after the cutoff is ever used; the code asserts it). Bar value = YES bid/ask close mid when both are present, else the last trade price; bars with neither are skipped.
- **Pair normalization:** home / (home + away) with the away market's as-of value at the same cutoff - removes the small spread/overround between the two YES legs.
- **Stale bars:** a bar more than 30 minutes older than its cutoff (or no bar). 24h: 0 home-market / 0 either-market stale of 207; 1h: 0 home-market / 0 either-market stale of 207; 5m: 0 home-market / 0 either-market stale of 207. Stale bars are still used (the price simply had not moved); the flags are in `data/final/game_probs`.
- **Vegas:** nflverse `home_moneyline`/`away_moneyline` (closing line), de-vigged with multiplicative (headline), power and Shin methods (`oddsbook.devig`).
- **Sample size:** n = 207 games. Differences in Brier of a few thousandths are well inside sampling noise at this n; treat rankings between close rows as ties.
- **Tie excluded:** `2026_05_NYG_WAS` (tie 27-27: no winner to score a forecast against) has no winner, so it cannot be scored; it is in `data/quarantine/game_probs` with reason `TIE_NO_WINNER`.
- **Bar window:** bars cover the final 60h before each market's close (close is ~3h after kickoff), i.e. from roughly 57h before kickoff, so the 24h horizon is inside the window.
- **Timing mismatch:** Vegas is a single closing line (no timestamp in nflverse), while Kalshi is sampled at fixed horizons, so the 5m row is the closest like-for-like comparison.
