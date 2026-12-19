"""``oddsbook clean``: raw partitions -> typed ``data/clean`` tables (+ ``data/quarantine``)."""

from __future__ import annotations

import logging
from collections import Counter
from typing import Any

import polars as pl

from oddsbook.config import lake_root, resolve

QUARANTINE_EXAMPLES = 10


def run_clean(cfg: dict[str, Any], tables: list[str], weeks: list[int] | None) -> int:
    from oddsbook.clean.tables import run_tables
    from oddsbook.ingest import setup_logging

    log_dir = resolve(cfg, cfg.get("paths", {}).get("ingest_log", "data/logs/ingest.log")).parent
    setup_logging(log_dir / "clean.log")
    log = logging.getLogger("oddsbook.clean")
    root = lake_root(cfg)
    log.info("clean tables=%s weeks=%s root=%s", tables, weeks or "all", root)
    reports = run_tables(root, tables, set(weeks) if weeks else None)
    for rep in reports:
        _print_report(rep)
    return 0


def _print_report(rep: Any) -> None:
    print(f"\n== clean {rep.table}")
    if rep.table == "minute_bars":
        print(
            "  NOTE: bars backfill may still be running; 'bar files' = markets with a completed "
            "raw bars file / markets in that week. Counts grow on re-run."
        )
    cov = rep.table == "minute_bars"
    hdr = f"  {'season':>6} {'week':>4} {'raw_in':>9} {'clean':>9} {'quarantine':>10}"
    print(hdr + (f" {'bar files':>10}" if cov else ""))
    parts = sorted(set(rep.parts) | set(rep.coverage))
    for p in parts:
        out = rep.parts.get(p)
        raw_in, clean, quar = (
            (out.raw_in, out.clean.height, out.quarantine.height) if out else (0,) * 3
        )
        line = f"  {p[0]:>6} {p[1]:>4} {raw_in:>9} {clean:>9} {quar:>10}"
        if cov:
            got, exp = rep.coverage.get(p, (0, 0))
            line += f" {f'{got}/{exp}':>10}"
        print(line)
    tot = rep.total
    line = f"  {'all':>6} {'':>4} {tot.raw_in:>9} {tot.clean.height:>9} {tot.quarantine.height:>10}"
    if cov:
        got = sum(g for g, _ in rep.coverage.values())
        exp = sum(e for _, e in rep.coverage.values())
        line += f" {f'{got}/{exp}':>10}"
    print(line)
    if not rep.parts:
        print("  (no completed raw partitions yet - nothing to clean)")
    if rep.pending:
        print(f"  raw files still being written (no _SUCCESS marker yet, skipped): {rep.pending}")
    if rep.table == "trades":
        print(f"  dupes_removed (DUPLICATE_TRADE_ID): {tot.dupes_removed}")
    reasons: Counter[str] = tot.reasons
    if reasons:
        print("  quarantine by reason: " + ", ".join(f"{r}={n}" for r, n in reasons.most_common()))
        ex = tot.quarantine.head(QUARANTINE_EXAMPLES).select(
            "record_key", "reason", pl.col("detail").str.slice(0, 90)
        )
        print(f"  first {ex.height} quarantined rows:")
        for key, reason, detail in ex.iter_rows():
            print(f"    {key:<40} {reason:<20} {detail}")
    else:
        print("  quarantine: 0 rows")
    if rep.deleted:
        print(f"  removed {len(rep.deleted)} stale/empty partition file(s)")
