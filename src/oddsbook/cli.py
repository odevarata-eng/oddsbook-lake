"""Command-line entry point: ``oddsbook <subcommand>``."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

CLEAN_TABLES = ("markets", "minute_bars", "trades", "games")


def _positive_int(text: str) -> int:
    n = int(text)
    if n < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {n}")
    return n


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="oddsbook",
        description="OddsBook Lake: Kalshi NFL contracts vs nflverse/Vegas lines.",
    )
    common = argparse.ArgumentParser(add_help=False)
    common.add_argument("--config", default="config/sources.yaml", help="Path to sources.yaml.")
    sub = parser.add_subparsers(dest="command", metavar="<command>", required=True)

    probe = sub.add_parser(
        "probe", parents=[common], help="Probe Kalshi endpoints and save trimmed fixtures."
    )
    probe.add_argument(
        "--no-write",
        action="store_true",
        help="Print the inventory only; do not write fixtures or update CLAUDE.md.",
    )

    ingest = sub.add_parser(
        "ingest", help="Fetch nflverse games and Kalshi markets/bars/trades into data/raw."
    )
    isub = ingest.add_subparsers(dest="source", metavar="<source>")
    isub.add_parser(
        "nflverse", parents=[common], help="games.csv -> raw/nflverse/games Parquet partition."
    )
    kal = isub.add_parser(
        "kalshi", parents=[common], help="Kalshi markets, 1-minute bars or trades -> raw JSON."
    )
    kal.add_argument("--what", required=True, choices=["markets", "bars", "trades"])
    kal.add_argument(
        "--weeks", default=None, help="Weeks, e.g. '1-14' or '1,3,5-7' (default: config weeks)."
    )
    kal.add_argument(
        "--limit-markets",
        type=_positive_int,
        default=None,
        help="Smoke run: process at most N markets (for --what markets nothing is written).",
    )

    clean = sub.add_parser(
        "clean",
        parents=[common],
        help="Type raw partitions into data/clean (unparseable rows -> data/quarantine).",
    )
    clean.add_argument(
        "--tables",
        default=",".join(CLEAN_TABLES),
        help=f"Comma-separated subset of {', '.join(CLEAN_TABLES)} (default: all).",
    )
    clean.add_argument("--weeks", default=None, help="Weeks, e.g. '1-14' (default: all present).")
    sub.add_parser(
        "match",
        parents=[common],
        help="Match Kalshi events to nflverse games -> data/final/game_map (+ quarantine).",
    )

    chk = sub.add_parser(
        "check",
        parents=[common],
        help="Settlement + data-quality checks -> reports/dq_report.md (exit 1 on errors).",
    )
    chk.add_argument("--out", default="reports/dq_report.md", help="Report path.")

    rep = sub.add_parser(
        "report",
        parents=[common],
        help="Kalshi-vs-Vegas game_probs + calibration_report.md + demo_report.html.",
    )
    rep.add_argument("--out-dir", default="reports", help="Directory for the reports.")

    demo = sub.add_parser(
        "demo",
        parents=[common],
        help="End-to-end on one real week (ingests it if missing) + a week summary.",
    )
    demo.add_argument("--week", type=_positive_int, default=14, help="Demo week (default 14).")
    sub.add_parser(
        "all",
        parents=[common],
        help="Ingest (config weeks), clean, match, check and report in order.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.command == "probe":
        from oddsbook.probe import run_probe

        return run_probe(config_path=args.config, write=not args.no_write)
    if args.command == "ingest":
        if args.source is None:
            print("oddsbook ingest: choose a source: nflverse | kalshi", file=sys.stderr)
            return 2
        from oddsbook.config import load_config, parse_weeks
        from oddsbook.ingest import run_ingest_kalshi, run_ingest_nflverse

        cfg = load_config(args.config)
        if args.source == "nflverse":
            return run_ingest_nflverse(cfg)
        weeks = parse_weeks(args.weeks) if args.weeks else [int(w) for w in cfg["weeks"]]
        return run_ingest_kalshi(cfg, args.what, weeks, args.limit_markets)
    if args.command == "clean":
        from oddsbook.clean import run_clean
        from oddsbook.config import load_config, parse_weeks

        tables = [t.strip() for t in args.tables.split(",") if t.strip()]
        bad = [t for t in tables if t not in CLEAN_TABLES]
        if bad or not tables:
            print(f"oddsbook clean: unknown table(s) {bad}; choose from {CLEAN_TABLES}")
            return 2
        weeks = parse_weeks(args.weeks) if args.weeks else None
        return run_clean(load_config(args.config), tables, weeks)
    if args.command == "match":
        from oddsbook.config import load_config
        from oddsbook.matching import run_match

        return run_match(load_config(args.config))
    if args.command == "check":
        from oddsbook.checks import run_check
        from oddsbook.config import load_config

        return run_check(load_config(args.config), args.out)
    if args.command == "report":
        from oddsbook.config import load_config
        from oddsbook.report import run_report

        return run_report(load_config(args.config), args.out_dir)
    if args.command == "demo":
        from oddsbook.config import load_config
        from oddsbook.pipeline import run_demo

        return run_demo(load_config(args.config), args.week)
    if args.command == "all":
        from oddsbook.config import load_config
        from oddsbook.pipeline import run_all

        return run_all(load_config(args.config))
    print(f"oddsbook {args.command}: unknown command.", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
