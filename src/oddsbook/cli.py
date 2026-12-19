"""Command-line entry point: ``oddsbook <subcommand>``."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence

STUBS: dict[str, str] = {
    "ingest": "Fetch Kalshi markets/candles/trades and nflverse games into data/raw.",
    "clean": "Type and normalise raw data into data/clean (+ quarantine).",
    "match": "Match Kalshi events to nflverse games (unmatched -> quarantine).",
    "check": "Run settlement and data-quality checks.",
    "report": "Build the Kalshi-vs-Vegas calibration report.",
    "demo": "Run the pipeline end-to-end on bundled fixtures.",
    "all": "Run ingest, clean, match, check and report in order.",
}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="oddsbook",
        description="OddsBook Lake: Kalshi NFL contracts vs nflverse/Vegas lines.",
    )
    sub = parser.add_subparsers(dest="command", metavar="<command>", required=True)

    probe = sub.add_parser("probe", help="Probe Kalshi endpoints and save trimmed fixtures.")
    probe.add_argument("--config", default="config/sources.yaml", help="Path to sources.yaml.")
    probe.add_argument(
        "--no-write",
        action="store_true",
        help="Print the inventory only; do not write fixtures or update CLAUDE.md.",
    )

    for name, help_text in STUBS.items():
        sub.add_parser(name, help=f"{help_text} (not implemented yet)")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "probe":
        from oddsbook.probe import run_probe

        return run_probe(config_path=args.config, write=not args.no_write)
    print(f"oddsbook {args.command}: not implemented yet.", file=sys.stderr)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
