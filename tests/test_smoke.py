import re
from pathlib import Path

import pytest

import lakekit
import oddsbook
from oddsbook import cli

SRC = Path(__file__).resolve().parents[1] / "src"


def test_packages_import():
    assert lakekit.__version__
    assert oddsbook.__version__


def test_lakekit_has_no_domain_knowledge():
    banned = re.compile(r"kalshi|nfl|kxnfl|football|ticker|moneyline", re.IGNORECASE)
    offenders = [
        f"{p.relative_to(SRC)}:{i}"
        for p in (SRC / "lakekit").rglob("*.py")
        for i, line in enumerate(p.read_text().splitlines(), 1)
        if banned.search(line)
    ]
    assert offenders == []


@pytest.mark.parametrize(
    "cmd", ["probe", "ingest", "clean", "match", "check", "report", "demo", "all"]
)
def test_cli_has_subcommand(cmd):
    args = cli.build_parser().parse_args([cmd])
    assert args.command == cmd


def test_demo_week_defaults_to_14():
    assert cli.build_parser().parse_args(["demo"]).week == 14
    assert cli.build_parser().parse_args(["demo", "--week", "3"]).week == 3


def test_ingest_without_source_exits_nonzero(capsys):
    assert cli.main(["ingest"]) == 2
    assert "choose a source" in capsys.readouterr().err
