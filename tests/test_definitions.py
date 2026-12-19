"""Dagster definitions load and expose the expected graph. Skipped without the orchestration group.

No asset is materialized here (that would touch the lake / network); only the definitions and
the pure helpers are exercised.
"""

import polars as pl
import pytest

dg = pytest.importorskip("dagster")

from lakekit.quality import CheckResult  # noqa: E402
from oddsbook.orchestration import definitions as d  # noqa: E402

ASSETS = {"raw_nflverse_games", "raw_kalshi_bars", "clean_tables", "game_map", "game_probs"}
ASSETS |= {"dq_report"}


def test_definitions_validate():
    dg.Definitions.validate_loadable(d.defs)
    assert isinstance(d.defs, dg.Definitions)


def test_assets_present_and_partitioned():
    graph = d.defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    assert ASSETS <= keys
    bars = graph.get(dg.AssetKey("raw_kalshi_bars"))
    assert bars.partitions_def == d.season_weeks
    for name in ASSETS - {"raw_kalshi_bars"}:
        assert graph.get(dg.AssetKey(name)).partitions_def is None, name


def test_partitions_are_2026_weeks_1_to_14():
    keys = d.season_weeks.get_partition_keys()
    assert keys == [f"2026-W{w:02d}" for w in range(1, 15)]
    assert d.parse_week_key("2026-W14") == (2026, 14)
    with pytest.raises(ValueError):
        d.parse_week_key("2026-14")


def test_lineage():
    graph = d.defs.resolve_asset_graph()

    def parents(name: str) -> set[str]:
        return {k.to_user_string() for k in graph.get(dg.AssetKey(name)).parent_keys}

    assert parents("clean_tables") == {"raw_kalshi_bars", "raw_nflverse_games"}
    assert parents("game_map") == {"clean_tables"}
    assert parents("game_probs") == {"game_map"}
    assert parents("dq_report") == {"clean_tables", "game_map"}


def test_asset_checks_present():
    graph = d.defs.resolve_asset_graph()
    checks = {(k.asset_key.to_user_string(), k.name) for k in graph.asset_check_keys}
    assert checks == {
        ("game_map", "settlement"),
        ("clean_tables", "pair_sum"),
        ("clean_tables", "trade_sanity"),
    }


def test_job_present():
    job = d.defs.resolve_job_def("oddsbook_pipeline")
    assert job.name == "oddsbook_pipeline"


@pytest.mark.parametrize(
    ("passed", "lake_sev", "dagster_sev"),
    [
        (True, "error", "ERROR"),
        (False, "error", "ERROR"),
        (False, "warn", "WARN"),
    ],
)
def test_to_check_result_semantics(passed, lake_sev, dagster_sev):
    failing = pl.DataFrame({"game_id": ["g1"]}) if not passed else pl.DataFrame()
    r = CheckResult(
        name="settlement",
        passed=passed,
        n_checked=10,
        n_failed=failing.height,
        examples=failing,
        note="n",
        severity=lake_sev,
        description="desc",
    )
    out = d.to_check_result(r, dg.AssetKey("game_map"))
    assert out.passed is passed
    assert out.severity == getattr(dg.AssetCheckSeverity, dagster_sev)
    assert out.metadata["n_failed"].value == failing.height
    assert ("failures" in out.metadata) is (not passed)
