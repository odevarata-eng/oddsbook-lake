"""Ingest: nflverse games and Kalshi markets/bars/trades into ``data/raw``.

The ``run_*`` functions are the CLI entry points: they load config, set up logging
(``data/logs/ingest.log`` + stdout), run the work, print a summary and return an exit code
(0 = no failures, 1 = some units failed; failures never abort a run).
"""

from __future__ import annotations

import logging
import sys
from pathlib import Path
from typing import Any

from oddsbook.config import lake_root, resolve

LOG_FORMAT = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"


def setup_logging(log_path: Path, level: int = logging.INFO) -> None:
    """Log to ``log_path`` (appending) and stdout. Idempotent."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    root = logging.getLogger()
    root.setLevel(level)
    for h in list(root.handlers):
        if getattr(h, "_oddsbook", False):
            root.removeHandler(h)
            h.close()
    fmt = logging.Formatter(LOG_FORMAT)
    for h in (logging.FileHandler(log_path, encoding="utf-8"), logging.StreamHandler(sys.stdout)):
        h.setFormatter(fmt)
        h._oddsbook = True  # type: ignore[attr-defined]
        root.addHandler(h)
    logging.getLogger("httpx").setLevel(logging.WARNING)


def _log_path(cfg: dict[str, Any]) -> Path:
    return resolve(cfg, cfg.get("paths", {}).get("ingest_log", "data/logs/ingest.log"))


def run_ingest_nflverse(cfg: dict[str, Any]) -> int:
    from oddsbook.ingest.nflverse import ingest_nflverse

    setup_logging(_log_path(cfg))
    res = ingest_nflverse(cfg)
    print(f"nflverse games: {res['rows']} rows -> {res['path']} ({res['status']})")
    return 0


def run_ingest_kalshi(
    cfg: dict[str, Any], what: str, weeks: list[int], limit_markets: int | None = None
) -> int:
    from oddsbook.ingest import kalshi as k
    from oddsbook.ingest.nflverse import load_games

    setup_logging(_log_path(cfg))
    log = logging.getLogger("oddsbook.ingest")
    root = lake_root(cfg)
    season = int(cfg["season"])
    schedule = load_games(resolve(cfg, cfg["nflverse"]["games_path"]), season=season)
    log.info("ingest kalshi --what %s weeks=%s limit=%s", what, weeks, limit_markets)

    with k.KalshiClient.from_config(cfg) as client:
        if what == "markets":
            variants = cfg["kalshi"].get("ticker_variants") or {}
            results = k.ingest_markets(
                client, schedule, weeks, root=root, variants=variants, limit_markets=limit_markets
            )
            # Dry run (--limit-markets) writes nothing, so there is nothing to check against.
            confirmed = (
                k.confirmed_event_tickers(root, season, weeks) if limit_markets is None else None
            )
            cc = k.cross_check_settled(client, confirmed, schedule, weeks)
            return _print_markets_summary(results, cc, dry_run=limit_markets is not None)

        if what == "trades":
            weeks = [w for w in weeks if w in set(cfg.get("trades_weeks", []))]
            log.info("trades weeks (requested ∩ trades_weeks): %s", weeks)
        markets = k.load_markets(root, season, weeks)
        missing = [w for w in weeks if w not in markets]
        if missing:
            log.error("no markets partition for weeks %s; run --what markets first", missing)
        if what == "bars":
            rep = k.fetch_bars(
                client,
                markets,
                weeks,
                root=root,
                season=season,
                window_hours=int(cfg["bar_window_hours"]),
                limit=limit_markets,
            )
        elif what == "trades":
            rep = k.fetch_trades(
                client, markets, weeks, root=root, season=season, limit=limit_markets
            )
        else:
            raise ValueError(f"unknown --what {what!r}")
        return _print_unit_summary(what, rep, missing)


def _print_markets_summary(results: list[Any], cc: Any, *, dry_run: bool) -> int:
    print(
        "\n== Kalshi markets ingest"
        + (" (DRY RUN: --limit-markets, nothing written)" if dry_run else "")
    )
    print(
        f"{'week':>4} {'games':>5} {'events':>6} {'misses':>6} {'markets':>7}  {'eras':<22} status"
    )
    tot = {"games": 0, "events": 0, "misses": 0, "markets": 0}
    failures, misses, tiers, anomalies = [], [], [], []
    for r in results:
        eras = ", ".join(f"{e}={n}" for e, n in sorted(r.eras.items())) or "-"
        print(
            f"{r.week:>4} {r.games:>5} {r.events:>6} {len(r.misses):>6} {r.markets:>7}  "
            f"{eras:<22} {r.status}"
        )
        tot["games"] += r.games
        tot["events"] += r.events
        tot["misses"] += len(r.misses)
        tot["markets"] += r.markets
        failures += [(r.week, f) for f in r.failures]
        misses += [(r.week, m) for m in r.misses]
        tiers += [(r.week, t) for t in r.fallback_tiers]
        anomalies += [(r.week, a) for a in r.anomalies]
    print(f"{'all':>4} {tot['games']:>5} {tot['events']:>6} {tot['misses']:>6} {tot['markets']:>7}")
    print(f"\nMisses (no candidate confirmed): {len(misses)}")
    for w, m in misses:
        print(f"  week {w}: {m}")
    print(f"Confirmed via a fallback tier (not primary): {len(tiers)}")
    for w, t in tiers:
        print(f"  week {w}: {t}")
    if anomalies:
        print(f"Anomalies: {len(anomalies)}")
        for w, a in anomalies:
            print(f"  week {w}: {a}")
    print(f"Failures: {len(failures)}")
    for w, f in failures:
        print(f"  week {w}: {f.unit}: {f.error}")

    print("\n== Cross-check vs live settled list (GET /markets?status=settled)")
    if cc.error:
        print(f"  ERROR: {cc.error}")
    print(
        f"  listed: {cc.listed_markets} markets / {cc.listed_events} events; "
        f"close_time {cc.close_min} .. {cc.close_max}"
    )
    print(f"  events dated inside requested weeks: {cc.in_weeks}")
    if dry_run:
        print("  (dry run: missed-check skipped)")
    else:
        print(
            f"  settled events in requested weeks MISSED by schedule construction: {len(cc.missed)}"
        )
        for m in cc.missed:
            print(f"    {m}")
    if cc.no_week:
        print(f"  listed events dated outside every 2026 week: {len(cc.no_week)}")
        for e in cc.no_week[:20]:
            print(f"    {e}")
    bad = bool(failures) or (not dry_run and bool(cc.missed)) or cc.error is not None
    return 1 if bad else 0


def _print_unit_summary(what: str, rep: Any, missing_weeks: list[int]) -> int:
    eras = ", ".join(f"{e}={n}" for e, n in sorted(rep.eras.items())) or "-"
    print(f"\n== Kalshi {what} ingest")
    print(f"  written {rep.written} markets ({rep.rows} rows; {eras}), skipped {rep.skipped}")
    if missing_weeks:
        print(f"  weeks with no markets partition: {missing_weeks}")
    print(f"  failures: {len(rep.failures)}")
    for f in rep.failures:
        print(f"    {f.unit}: {f.error}")
    return 1 if rep.failures or missing_weeks else 0
