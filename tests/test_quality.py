import polars as pl
import pytest

from lakekit.quality import (
    Check,
    CheckResult,
    assert_schema,
    has_errors,
    render_markdown,
    run_checks,
)


@pytest.fixture
def ctx():
    return {
        "df": pl.DataFrame(
            {
                "id": ["a", "b", "c", "d", "e", "f", "g"],
                "price_e4": [5600, -1, 9900, -5, -7, -8, -9],
                "qty": [1, 2, 3, 4, 5, 6, 7],
            }
        )
    }


def nonneg(ctx):
    df = ctx["df"]
    return df.height, df.filter(pl.col("price_e4") < 0)


def ids_unique(ctx):
    df = ctx["df"]
    return df.height, df.filter(pl.col("id").is_duplicated()), "all ids distinct"


def boom(ctx):
    raise KeyError("missing_table")


def test_run_checks(ctx):
    checks = [
        Check("price_nonnegative", "error", "Prices must be >= 0.", nonneg),
        Check("id_unique", "warn", "Ids should be unique.", ids_unique),
        Check("explodes", "warn", "Raises.", boom),
    ]
    results = run_checks(checks, ctx)
    assert [r.name for r in results] == ["price_nonnegative", "id_unique", "explodes"]

    price, uniq, exploded = results
    assert isinstance(price, CheckResult)
    assert (price.passed, price.n_checked, price.n_failed) == (False, 7, 5)
    assert price.examples["id"].to_list() == ["b", "d", "e", "f", "g"]
    assert (uniq.passed, uniq.n_failed, uniq.note) == (True, 0, "all ids distinct")
    assert not exploded.passed and "KeyError" in exploded.note
    assert has_errors(results)
    assert not has_errors([uniq, exploded])


def test_check_rejects_bad_severity():
    with pytest.raises(ValueError):
        Check("x", "fatal", "", nonneg)


def test_render_markdown(ctx):
    checks = [
        Check("price_nonnegative", "error", "Prices must be >= 0.", nonneg),
        Check("id_unique", "warn", "Ids should be unique.", ids_unique),
    ]
    md = render_markdown(run_checks(checks, ctx), "DQ report")
    assert md.startswith("# DQ report\n")
    assert "2 checks: 1 passed, 1 failed, 0 warned." in md
    assert "| price_nonnegative | error | FAIL | 7 | 5 |" in md
    assert "| id_unique | warn | PASS | 7 | 0 |" in md
    assert "### price_nonnegative (FAIL)" in md
    assert "Showing 5 of 5 failing rows." in md
    assert "| id | price_e4 | qty |" in md
    # Passing checks get no example section.
    assert "### id_unique" not in md

    nested = render_markdown(run_checks(checks, ctx), "Checks", level=2)
    assert nested.startswith("## Checks\n")
    assert "\n### Failures\n" in nested
    assert "\n#### price_nonnegative (FAIL)\n" in nested


def test_render_markdown_caps_examples_at_five():
    df = pl.DataFrame({"x": list(range(12))})
    result = run_checks([Check("all_bad", "error", "", lambda c: (12, df))], None)[0]
    md = render_markdown([result], "t")
    assert "Showing 5 of 12 failing rows." in md
    example_rows = [line for line in md.splitlines() if line.startswith("| ") and "x" not in line]
    body = [r for r in example_rows if r.strip("| ").isdigit()]
    assert len(body) == 5


def test_assert_schema_ok():
    df = pl.DataFrame({"a": [1], "b": ["x"]}, schema={"a": pl.Int64, "b": pl.String})
    assert_schema(df, {"a": pl.Int64, "b": pl.String})
    assert_schema(df.lazy(), {"a": pl.Int64(), "b": pl.String()})


def test_assert_schema_names_bad_columns():
    df = pl.DataFrame(
        {"price_e4": [1.5], "t_ns": [1], "surprise": [True]},
        schema={"price_e4": pl.Float64, "t_ns": pl.Int64, "surprise": pl.Boolean},
    )
    expected = {"price_e4": pl.Int64, "t_ns": pl.Int64, "ingested_at_ns": pl.Int64}
    with pytest.raises(ValueError) as info:
        assert_schema(df, expected)
    msg = str(info.value)
    assert "missing columns: ingested_at_ns" in msg
    assert "extra columns: surprise" in msg
    assert "price_e4 (expected Int64, got Float64)" in msg
    assert "t_ns (" not in msg  # correctly-typed column is not reported
