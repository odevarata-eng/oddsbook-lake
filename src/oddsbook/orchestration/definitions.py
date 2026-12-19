"""Dagster definitions: a thin wrapper over the existing ``oddsbook`` pipeline entry points.

No pipeline logic lives here. Every asset calls the same ``run_*`` function the CLI calls
(``oddsbook.ingest`` / ``clean`` / ``matching`` / ``checks`` / ``report``) and turns its exit
code into success or :class:`dagster.Failure`.

Topology (``W`` = the ``season-week`` partitions ``2026-W01`` .. ``2026-W14``)::

    raw_nflverse_games ─────────────┐
    raw_kalshi_bars [W] ──(all W)──> clean_tables ──> game_map ──> game_probs
                                         └────────────────┴──────> dq_report

* ``raw_kalshi_bars`` is the only partitioned asset; ingest is the only step the code base runs
  per week. It does what ``oddsbook demo`` does for one week: it asks
  :func:`oddsbook.pipeline.missing_raw` which raw pieces of the week are incomplete and ingests
  just those (markets, bars, plus trades for ``trades_weeks``). A complete week makes no network
  call. Partition ranges use a single run (``BackfillPolicy.single_run``) so one Kalshi client
  paces all weeks at the configured ``max_rps``; separately launched runs would each pace on
  their own.
* Everything downstream is LAKE-WIDE, exactly like the CLI: ``clean``, ``match``, ``check`` and
  ``report`` have no per-week mode that downstream steps can use, so they are unpartitioned and
  depend on ALL ``raw_kalshi_bars`` partitions (``AllPartitionMapping``). A run launched for one
  partition re-runs them over the whole lake; the triggering partition is recorded in their
  metadata as ``triggered_by_partition``.

Asset checks wrap :data:`oddsbook.checks.CHECKS` (b) ``settlement``, (c) ``pair_sum`` and
(d) ``trade_sanity`` via :func:`lakekit.quality.run_checks`, the same runner ``oddsbook check``
uses. Mapping of a check's :class:`lakekit.quality.CheckResult` to Dagster:

* passed                          -> ``passed=True``
* failed, lake severity ``error`` -> ``passed=False``, ``AssetCheckSeverity.ERROR``
* failed, lake severity ``warn``  -> ``passed=False``, ``AssetCheckSeverity.WARN``
  (Dagster shows it as a warning; it does not fail the run)
* the check function raised       -> ``passed=False`` at the check's severity (``run_checks``
  already reports a raising check as failed, with the exception in ``note``)

Checks are non-blocking, matching the CLI, where every step runs regardless of check results.
``dq_report`` likewise records ``oddsbook check``'s exit code (1 = an error-severity check
failed) as metadata instead of failing; the asset checks carry the pass/fail signal.

Run from the repo root (config paths resolve against the nearest ``pyproject.toml`` from cwd)::

    uv sync --all-groups
    uv run dagster asset materialize -m oddsbook.orchestration.definitions \\
        --select '*' --partition 2026-W14
    uv run dagster dev -m oddsbook.orchestration.definitions
"""

# No ``from __future__ import annotations``: Dagster inspects the real ``context`` / resource
# type hints at decoration time and rejects stringified ones.
import re
from collections.abc import Callable, Iterator
from typing import Any

import polars as pl
from dagster import (
    AllPartitionMapping,
    AssetCheckExecutionContext,
    AssetCheckResult,
    AssetCheckSeverity,
    AssetCheckSpec,
    AssetDep,
    AssetExecutionContext,
    AssetKey,
    AssetSelection,
    BackfillPolicy,
    ConfigurableResource,
    Definitions,
    Failure,
    MaterializeResult,
    MetadataValue,
    StaticPartitionsDefinition,
    asset,
    define_asset_job,
    multi_asset_check,
)

from lakekit.quality import CheckResult, render_markdown, run_checks
from oddsbook.pipeline import CLEAN_TABLES, missing_raw, nflverse_raw_done

GROUP = "oddsbook"
PARTITION_TAG = "dagster/partition"

# --------------------------------------------------------------------------------------------
# Partitions: one per (season, week). Static, so the asset graph loads without reading config;
# raw_kalshi_bars verifies at run time that the partition's season matches config/sources.yaml.
# --------------------------------------------------------------------------------------------
SEASON = 2026
WEEKS = range(1, 15)
_KEY_RE = re.compile(r"^(\d{4})-W(\d{2})$")


def week_key(season: int, week: int) -> str:
    return f"{season}-W{week:02d}"


def parse_week_key(key: str) -> tuple[int, int]:
    """``"2026-W14"`` -> ``(2026, 14)``."""
    m = _KEY_RE.match(key)
    if not m:
        raise ValueError(f"bad season-week partition key {key!r} (expected e.g. '2026-W14')")
    return int(m.group(1)), int(m.group(2))


season_weeks = StaticPartitionsDefinition([week_key(SEASON, w) for w in WEEKS])


# --------------------------------------------------------------------------------------------
# Resource: where config/sources.yaml lives
# --------------------------------------------------------------------------------------------
class OddsBookConfig(ConfigurableResource):
    """Path to ``sources.yaml`` (relative paths resolve against the repo root, as in the CLI)."""

    config_path: str = "config/sources.yaml"

    def load(self) -> dict[str, Any]:
        from oddsbook.config import load_config

        return load_config(self.config_path)


# --------------------------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------------------------
def _run_step(name: str, fn: Callable[[], int]) -> int:
    """Call an existing ``run_*`` entry point; non-zero exit -> :class:`Failure`."""
    code = fn()
    if code != 0:
        raise Failure(
            description=f"`{name}` exited {code}; see this step's stdout for details.",
            metadata={"step": name, "exit_code": code},
        )
    return code


def _triggered_by(context: AssetExecutionContext) -> str:
    """The partition (or range) the run was launched for; unpartitioned assets record it."""
    tags = context.run.tags
    if PARTITION_TAG in tags:
        return tags[PARTITION_TAG]
    lo, hi = tags.get(f"{PARTITION_TAG}/range/start"), tags.get(f"{PARTITION_TAG}/range/end")
    return f"{lo}...{hi}" if lo and hi else "(none: unpartitioned run)"


def _lake_wide_meta(context: AssetExecutionContext, step: str) -> dict[str, Any]:
    return {
        "scope": "lake-wide (all season/week partitions present in the lake)",
        "triggered_by_partition": _triggered_by(context),
        "cli_equivalent": step,
    }


def _count(cfg: dict[str, Any], layer: str, dataset: str) -> int:
    from lakekit.storage import read_parquet_dataset
    from oddsbook.config import lake_root

    df = read_parquet_dataset(
        lake_root(cfg),
        layer,
        dataset,
        f"{dataset}.parquet",
        partition_types={"season": pl.Int64, "week": pl.Int64},
    )
    return 0 if df is None else df.height


# --------------------------------------------------------------------------------------------
# Assets
# --------------------------------------------------------------------------------------------
@asset(
    group_name=GROUP,
    kinds={"python", "parquet"},
    description=(
        "nflverse games.csv (pre-downloaded) -> data/raw/nflverse/games. Idempotent: an "
        "existing season partition is kept. CLI: `oddsbook ingest nflverse`."
    ),
)
def raw_nflverse_games(
    context: AssetExecutionContext, oddsbook: OddsBookConfig
) -> MaterializeResult:
    from oddsbook.config import lake_root
    from oddsbook.ingest import run_ingest_nflverse

    cfg = oddsbook.load()
    season = int(cfg["season"])
    was_done = nflverse_raw_done(lake_root(cfg), season)
    _run_step("oddsbook ingest nflverse", lambda: run_ingest_nflverse(cfg))
    return MaterializeResult(
        metadata={
            "season": season,
            "already_present": was_done,
            "triggered_by_partition": _triggered_by(context),
            "cli_equivalent": "oddsbook ingest nflverse",
        }
    )


@asset(
    group_name=GROUP,
    kinds={"python", "json"},
    partitions_def=season_weeks,
    backfill_policy=BackfillPolicy.single_run(),
    description=(
        "Kalshi raw data for the partition's week(s): markets, 1-minute bars and (for "
        "config `trades_weeks`) trades -> data/raw/kalshi/*. Only incomplete pieces are "
        "ingested (oddsbook.pipeline.missing_raw), so a complete week makes no API call. "
        "CLI: `oddsbook ingest kalshi --what markets|bars|trades --weeks W`."
    ),
)
def raw_kalshi_bars(context: AssetExecutionContext, oddsbook: OddsBookConfig) -> MaterializeResult:
    from oddsbook.config import lake_root
    from oddsbook.ingest import run_ingest_kalshi
    from oddsbook.ingest.kalshi import load_markets

    cfg = oddsbook.load()
    root, season = lake_root(cfg), int(cfg["season"])
    keys = list(context.partition_keys)
    parsed = [parse_week_key(k) for k in keys]
    bad = sorted({s for s, _ in parsed if s != season})
    if bad:
        raise Failure(f"partition season(s) {bad} != config season {season}")
    weeks = sorted(w for _, w in parsed)
    trades_weeks = {int(w) for w in cfg.get("trades_weeks", [])}

    missing_before = {w: missing_raw(root, season, w, with_trades=w in trades_weeks) for w in weeks}
    ran: list[str] = []
    for what in ("markets", "bars", "trades"):
        todo = [w for w in weeks if what in missing_before[w]]
        if todo:
            step = f"oddsbook ingest kalshi --what {what} --weeks {','.join(map(str, todo))}"
            context.log.info("running %s", step)
            _run_step(step, lambda what=what, todo=todo: run_ingest_kalshi(cfg, what, todo))
            ran.append(step)
    missing_after = {
        w: m for w in weeks if (m := missing_raw(root, season, w, with_trades=w in trades_weeks))
    }
    if missing_after:
        raise Failure(
            description=f"raw data still incomplete after ingest: {missing_after}",
            metadata={"missing_after": MetadataValue.json(missing_after)},
        )
    markets = load_markets(root, season, weeks)
    context.log.info(
        "weeks %s: %s", weeks, "ingested " + "; ".join(ran) if ran else "complete, ingest skipped"
    )
    return MaterializeResult(
        metadata={
            "partitions": ", ".join(keys),
            "season": season,
            "weeks": ", ".join(map(str, weeks)),
            "n_markets": sum(len(v) for v in markets.values()),
            "missing_before": MetadataValue.json({str(w): m for w, m in missing_before.items()}),
            "ingest_skipped": not ran,
            "ingest_steps": MetadataValue.json(ran),
        }
    )


@asset(
    group_name=GROUP,
    kinds={"python", "parquet"},
    deps=[
        AssetDep(raw_kalshi_bars, partition_mapping=AllPartitionMapping()),
        raw_nflverse_games,
    ],
    description=(
        "LAKE-WIDE: types every completed raw partition into data/clean/{markets, minute_bars, "
        "trades, games} (unparseable rows -> data/quarantine). Depends on ALL raw_kalshi_bars "
        "partitions; re-runs over the whole lake whichever week triggered it. "
        "CLI: `oddsbook clean`."
    ),
)
def clean_tables(context: AssetExecutionContext, oddsbook: OddsBookConfig) -> MaterializeResult:
    from oddsbook.clean import run_clean

    cfg = oddsbook.load()
    _run_step("oddsbook clean", lambda: run_clean(cfg, list(CLEAN_TABLES), None))
    meta: dict[str, Any] = _lake_wide_meta(context, "oddsbook clean")
    for t in CLEAN_TABLES:
        meta[f"rows_clean_{t}"] = _count(cfg, "clean", t)
        meta[f"rows_quarantine_{t}"] = _count(cfg, "quarantine", t)
    return MaterializeResult(metadata=meta)


@asset(
    group_name=GROUP,
    kinds={"python", "parquet"},
    deps=[clean_tables],
    description=(
        "LAKE-WIDE: Kalshi events <-> nflverse games -> data/final/game_map (unmatched -> "
        "data/quarantine/game_map with a reason). CLI: `oddsbook match`."
    ),
)
def game_map(context: AssetExecutionContext, oddsbook: OddsBookConfig) -> MaterializeResult:
    from oddsbook.matching import run_match

    cfg = oddsbook.load()
    _run_step("oddsbook match", lambda: run_match(cfg))
    matched, quarantined = _count(cfg, "final", "game_map"), _count(cfg, "quarantine", "game_map")
    n = matched + quarantined
    return MaterializeResult(
        metadata={
            **_lake_wide_meta(context, "oddsbook match"),
            "events_matched": matched,
            "events_quarantined": quarantined,
            "match_rate": matched / n if n else 0.0,
        }
    )


@asset(
    group_name=GROUP,
    kinds={"python", "parquet"},
    deps=[game_map],
    description=(
        "LAKE-WIDE: Kalshi vs Vegas per-game probabilities -> data/final/game_probs (ties -> "
        "quarantine) plus reports/calibration_report.md and reports/demo_report.html. "
        "CLI: `oddsbook report`."
    ),
)
def game_probs(context: AssetExecutionContext, oddsbook: OddsBookConfig) -> MaterializeResult:
    from oddsbook.report import run_report

    cfg = oddsbook.load()
    _run_step("oddsbook report", lambda: run_report(cfg, "reports"))
    return MaterializeResult(
        metadata={
            **_lake_wide_meta(context, "oddsbook report"),
            "rows_game_probs": _count(cfg, "final", "game_probs"),
            "rows_quarantine_game_probs": _count(cfg, "quarantine", "game_probs"),
            "calibration_report": MetadataValue.path("reports/calibration_report.md"),
            "demo_report": MetadataValue.path("reports/demo_report.html"),
        }
    )


@asset(
    group_name=GROUP,
    kinds={"python", "markdown"},
    deps=[clean_tables, game_map],
    description=(
        "LAKE-WIDE: all six settlement/data-quality checks -> reports/dq_report.md (+ "
        ".stats.json). `check_exit_code` 1 means an error-severity check failed; that is "
        "recorded, not raised - the asset checks carry pass/fail. CLI: `oddsbook check`."
    ),
)
def dq_report(context: AssetExecutionContext, oddsbook: OddsBookConfig) -> MaterializeResult:
    from oddsbook.checks import run_check
    from oddsbook.config import resolve

    cfg = oddsbook.load()
    out = "reports/dq_report.md"
    code = run_check(cfg, out)
    if not resolve(cfg, out).exists():
        raise Failure(f"`oddsbook check` exited {code} without writing {out}")
    return MaterializeResult(
        metadata={
            **_lake_wide_meta(context, "oddsbook check"),
            "check_exit_code": code,
            "report": MetadataValue.path(out),
        }
    )


# --------------------------------------------------------------------------------------------
# Asset checks: (b) settlement, (c) pair_sum, (d) trade_sanity from oddsbook.checks.CHECKS
# --------------------------------------------------------------------------------------------
# check name -> (asset it is attached to, extra upstream assets it reads)
CHECK_TARGETS: dict[str, tuple[AssetKey, list[AssetKey]]] = {
    # winner/loser settlement of each matched game's market pair -> validates game_map
    "settlement": (game_map.key, [clean_tables.key]),
    # both legs' minute-bar mids sum to ~1 -> a property of the clean minute bars
    "pair_sum": (clean_tables.key, [game_map.key]),
    # unique ids, price range, ts within [open, close] -> a property of clean/trades
    "trade_sanity": (clean_tables.key, []),
}


def _lake_check(name: str) -> Any:
    from oddsbook.checks import CHECKS

    return next(c for c in CHECKS if c.name == name)


def to_check_result(r: CheckResult, asset_key: AssetKey) -> AssetCheckResult:
    """Map a lakekit ``CheckResult`` to a Dagster result (see the module docstring)."""
    severity = AssetCheckSeverity.ERROR if r.severity == "error" else AssetCheckSeverity.WARN
    metadata: dict[str, Any] = {
        "lake_severity": r.severity,
        "n_checked": r.n_checked,
        "n_failed": r.n_failed,
        "note": r.note,
    }
    if not r.passed:
        metadata["failures"] = MetadataValue.md(render_markdown([r], r.name, level=3))
    return AssetCheckResult(
        asset_key=asset_key,
        check_name=r.name,
        passed=r.passed,
        severity=severity,
        metadata=metadata,
        description=r.description,
    )


@multi_asset_check(
    name="lake_checks",
    specs=[
        AssetCheckSpec(
            name,
            asset=target,
            additional_deps=extra,
            description=_lake_check(name).description,
        )
        for name, (target, extra) in CHECK_TARGETS.items()
    ],
    can_subset=True,
    description="oddsbook.checks settlement / pair_sum / trade_sanity over the whole lake.",
)
def lake_checks(
    context: AssetCheckExecutionContext, oddsbook: OddsBookConfig
) -> Iterator[AssetCheckResult]:
    from oddsbook.checks import CHECKS, load_context

    selected = {k.name: k.asset_key for k in context.selected_asset_check_keys}
    ctx, _ = load_context(oddsbook.load())  # loaded once for all selected checks
    for r in run_checks([c for c in CHECKS if c.name in selected], ctx):
        yield to_check_result(r, selected[r.name])


# --------------------------------------------------------------------------------------------
# Job + Definitions
# --------------------------------------------------------------------------------------------
ASSETS = [raw_nflverse_games, raw_kalshi_bars, clean_tables, game_map, game_probs, dq_report]

oddsbook_pipeline = define_asset_job(
    "oddsbook_pipeline",
    selection=AssetSelection.all(),
    description=(
        "Ingest the selected week(s) if incomplete, then clean / match / check / report over "
        "the whole lake (same steps as `oddsbook all`)."
    ),
)

defs = Definitions(
    assets=ASSETS,
    asset_checks=[lake_checks],
    jobs=[oddsbook_pipeline],
    resources={"oddsbook": OddsBookConfig()},
)
