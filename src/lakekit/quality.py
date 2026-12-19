"""Data-quality checks: declarative checks, a runner, a Markdown renderer, schema assertion."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

import polars as pl

SEVERITIES = ("error", "warn")

CheckFn = Callable[[Any], "tuple[int, pl.DataFrame] | tuple[int, pl.DataFrame, str]"]
"""A check function takes the run context and returns ``(n_checked, failing_rows[, note])``."""


@dataclass(frozen=True)
class Check:
    name: str
    severity: str
    description: str
    fn: CheckFn

    def __post_init__(self) -> None:
        if self.severity not in SEVERITIES:
            raise ValueError(f"check {self.name!r}: severity must be one of {SEVERITIES}")


@dataclass
class CheckResult:
    name: str
    passed: bool
    n_checked: int
    n_failed: int
    examples: pl.DataFrame = field(default_factory=pl.DataFrame)
    note: str = ""
    severity: str = "error"
    description: str = ""


def run_checks(checks: Sequence[Check], ctx: Any, *, max_examples: int = 20) -> list[CheckResult]:
    """Run every check against ``ctx``. A check that raises is reported as failed, not fatal."""
    results: list[CheckResult] = []
    for check in checks:
        try:
            out = check.fn(ctx)
            if not isinstance(out, tuple) or len(out) not in (2, 3):
                raise TypeError("check fn must return (n_checked, failing_rows[, note])")
            n_checked, failing = out[0], out[1]
            note = out[2] if len(out) == 3 else ""
            if not isinstance(failing, pl.DataFrame):
                raise TypeError(f"failing_rows must be a polars DataFrame, got {type(failing)}")
        except Exception as exc:  # surfaced in the report instead of aborting the run
            results.append(
                CheckResult(
                    name=check.name,
                    passed=False,
                    n_checked=0,
                    n_failed=0,
                    note=f"check raised {type(exc).__name__}: {exc}",
                    severity=check.severity,
                    description=check.description,
                )
            )
            continue
        results.append(
            CheckResult(
                name=check.name,
                passed=failing.height == 0,
                n_checked=int(n_checked),
                n_failed=failing.height,
                examples=failing.head(max_examples),
                note=note,
                severity=check.severity,
                description=check.description,
            )
        )
    return results


def has_errors(results: Sequence[CheckResult]) -> bool:
    """True if any ``error``-severity check failed."""
    return any(not r.passed and r.severity == "error" for r in results)


def _cell(value: Any) -> str:
    text = "null" if value is None else str(value)
    return text.replace("|", "\\|").replace("\n", " ")


def _df_to_markdown(df: pl.DataFrame) -> str:
    if df.width == 0:
        return "_(no example rows)_"
    lines = [
        "| " + " | ".join(_cell(c) for c in df.columns) + " |",
        "| " + " | ".join("---" for _ in df.columns) + " |",
    ]
    lines += ["| " + " | ".join(_cell(v) for v in row) + " |" for row in df.iter_rows()]
    return "\n".join(lines)


def _status(r: CheckResult) -> str:
    if r.passed:
        return "PASS"
    return "WARN" if r.severity == "warn" else "FAIL"


def render_markdown(
    results: Sequence[CheckResult], title: str, *, n_examples: int = 5, level: int = 1
) -> str:
    """Render a summary table plus up to ``n_examples`` example rows per failed check.

    ``level`` is the heading level of ``title`` (sub-sections nest below it), so the output can
    be embedded as a section of a larger document.
    """
    if not 1 <= level <= 4:
        raise ValueError(f"level must be 1..4, got {level}")
    h = "#" * level
    n_pass = sum(r.passed for r in results)
    n_warn = sum(not r.passed and r.severity == "warn" for r in results)
    n_fail = len(results) - n_pass - n_warn
    out = [
        f"{h} {title}",
        "",
        f"{len(results)} checks: {n_pass} passed, {n_fail} failed, {n_warn} warned.",
        "",
        "| Check | Severity | Status | Checked | Failed | Note |",
        "| --- | --- | --- | ---: | ---: | --- |",
    ]
    for r in results:
        out.append(
            f"| {_cell(r.name)} | {r.severity} | {_status(r)} | {r.n_checked} | {r.n_failed} "
            f"| {_cell(r.note)} |"
        )
    failed = [r for r in results if not r.passed]
    if failed:
        out += ["", f"{h}# Failures"]
        for r in failed:
            out += ["", f"{h}## {r.name} ({_status(r)})"]
            if r.description:
                out += ["", r.description]
            if r.note:
                out += ["", f"Note: {r.note}"]
            shown = min(n_examples, r.examples.height)
            out += ["", f"Showing {shown} of {r.n_failed} failing rows.", ""]
            out.append(_df_to_markdown(r.examples.head(n_examples)))
    return "\n".join(out) + "\n"


def assert_schema(
    df: pl.DataFrame | pl.LazyFrame, expected: Mapping[str, pl.DataType | type[pl.DataType]]
) -> None:
    """Raise ONE ``ValueError`` listing missing, extra and wrong-type columns by name.

    Dtype comparison uses Polars equality, so a bare class (``pl.Datetime``) matches any
    parametrisation while an instance (``pl.Datetime("ns", "UTC")``) must match exactly.
    """
    actual = df.collect_schema()
    missing = [c for c in expected if c not in actual]
    extra = [c for c in actual if c not in expected]
    wrong = [
        f"{c} (expected {expected[c]}, got {actual[c]})"
        for c in expected
        if c in actual and not actual[c] == expected[c]
    ]
    problems = []
    if missing:
        problems.append(f"missing columns: {', '.join(missing)}")
    if extra:
        problems.append(f"extra columns: {', '.join(extra)}")
    if wrong:
        problems.append(f"wrong types: {'; '.join(wrong)}")
    if problems:
        raise ValueError("schema mismatch - " + " | ".join(problems))
