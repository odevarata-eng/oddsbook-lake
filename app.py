"""OddsBook Lake - one-button front page for a non-technical first look.

Run: ``uv run streamlit run app.py`` (or ``./run_ui.sh``).

The "Run the demo" button runs the same code as ``oddsbook demo --week 14``
(:func:`oddsbook.pipeline.run_demo`) in-process. Every number on the page is read from the lake
and the reports on disk; nothing is hard-coded. ``ODDSBOOK_ROOT`` (default: this file's
directory) points the app at another project root - the tests use it to render an empty lake.
"""

from __future__ import annotations

import contextlib
import inspect
import io
import json
import logging
import math
import os
import re
import time
import traceback
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import polars as pl
import pyarrow.parquet as pq
import streamlit as st

import oddsbook
from lakekit.storage import iter_done
from oddsbook.checks import _weeks_txt
from oddsbook.config import lake_root, load_config
from oddsbook.pipeline import _lake_frames, _settlement, build_week_summary, run_demo
from oddsbook.report import (
    HEADLINE_KALSHI,
    HEADLINE_VEGAS,
    disagreements,
    game_price_path_kwargs,
    price_path_figure,
    score,
)

ROOT = Path(os.environ.get("ODDSBOOK_ROOT") or Path(__file__).resolve().parent).resolve()
CONFIG = ROOT / "config" / "sources.yaml"
DEMO_WEEK = 14
REPO_URL = "github.com/odevarata-eng/oddsbook-lake"
HAS_DAGSTER = (Path(oddsbook.__file__).parent / "orchestration" / "definitions.py").exists()

REPORTS = {
    "dq_report.md": "data-quality and settlement checks",
    "calibration_report.md": "Kalshi vs Vegas accuracy, with methods and caveats",
    "demo_report.html": "one-page summary with charts (open in a browser)",
}
# name -> (layer, dataset) for the "What's already inside" counts.
DATASETS = {
    "games": ("clean", "games"),
    "markets": ("clean", "markets"),
    "bars": ("clean", "minute_bars"),
    "trades": ("clean", "trades"),
    "matched": ("final", "game_map"),
    "probs": ("final", "game_probs"),
}
# run_demo prints "######## <stage>" before each step: (prefix, progress, plain description).
STAGES = (
    ("ingest nflverse", 0.05, "Loading the NFL schedule, final scores and Vegas lines"),
    ("ingest kalshi markets", 0.10, "Downloading this week's Kalshi markets"),
    ("ingest kalshi bars", 0.20, "Downloading minute-by-minute Kalshi prices"),
    ("ingest kalshi trades", 0.35, "Downloading every individual Kalshi trade"),
    ("clean", 0.45, "Turning the raw downloads into tidy, typed tables"),
    ("match", 0.65, "Matching each Kalshi market to its NFL game"),
    ("check", 0.75, "Checking every payout against the final score"),
    ("report", 0.88, "Scoring Kalshi vs Vegas and writing the reports"),
)
KALSHI_LABEL = "Kalshi, 1 hour before kickoff"
VEGAS_LABEL = "Vegas closing line (bookmaker's margin removed)"


def _stretch(fn: Callable[..., Any]) -> dict[str, Any]:
    """Full-width kwargs for this Streamlit version (``width`` replaced the old flag)."""
    params = inspect.signature(fn).parameters
    if "width" in params:
        return {"width": "stretch"}
    return {"use_container_width": True} if "use_container_width" in params else {}


# --------------------------------------------------------------------------------------------
# Disk reads (cached; keyed on a cheap signature of the lake + reports so a rerun refreshes)
# --------------------------------------------------------------------------------------------
def _cfg() -> dict[str, Any]:
    return load_config(CONFIG, root=ROOT)


def lake_signature() -> tuple[int, int]:
    """(file count, newest mtime) over the lake's completion markers and the reports."""
    lake = lake_root(_cfg())
    files = [
        p
        for layer in ("clean", "final", "quarantine")
        if (lake / layer).is_dir()
        for p in (lake / layer).rglob("_SUCCESS.*")
    ]
    files += [p for p in (ROOT / "reports").glob("dq_report.stats.json") if p.is_file()]
    mtimes = [p.stat().st_mtime_ns for p in files]
    return len(mtimes), max(mtimes, default=0)


@st.cache_data(show_spinner=False)
def load_inventory(root: str, sig: tuple[int, int]) -> dict[str, dict[str, Any]]:
    """Row counts (from Parquet metadata, no data read) and weeks per dataset."""
    lake = lake_root(load_config(CONFIG, root=Path(root)))
    out: dict[str, dict[str, Any]] = {}
    for key, (layer, ds) in DATASETS.items():
        rows, weeks = 0, set()
        for path, parts in iter_done(lake, layer, ds, f"{ds}.parquet"):
            rows += pq.read_metadata(path).num_rows
            if "week" in parts:
                weeks.add(int(parts["week"]))
        out[key] = {"rows": rows, "weeks": sorted(weeks)}
    return out


@st.cache_data(show_spinner=False)
def load_frames(root: str, sig: tuple[int, int]) -> dict[str, pl.DataFrame]:
    """games, markets, game_map (+ quarantine), game_probs - as the demo summary reads them."""
    return _lake_frames(load_config(CONFIG, root=Path(root)))


@st.cache_data(show_spinner=False)
def load_dq_stats(root: str, sig: tuple[int, int]) -> dict[str, Any] | None:
    p = Path(root) / "reports" / "dq_report.stats.json"
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else None


DQ_ROW = re.compile(r"^\| (\w+) \| (error|warn) \| (PASS|WARN|FAIL) \| (\d+) \| (\d+) \|", re.M)


@st.cache_data(show_spinner=False)
def load_dq_checks(root: str, sig: tuple[int, int]) -> list[tuple[str, str, int, int]]:
    """``(check, status, checked, failed)`` rows of the checks table in reports/dq_report.md."""
    p = Path(root) / "reports" / "dq_report.md"
    if not p.is_file():
        return []
    return [
        (m[1], m[3], int(m[4]), int(m[5])) for m in DQ_ROW.finditer(p.read_text(encoding="utf-8"))
    ]


@st.cache_data(show_spinner=False)
def load_week_bars(
    root: str, sig: tuple[int, int], week: int, tickers: tuple[str, ...]
) -> pl.DataFrame:
    """Minute bars of ``tickers`` from the one ``week`` partition (not the whole season)."""
    lake = lake_root(load_config(CONFIG, root=Path(root)))
    frames = [
        pl.read_parquet(path).filter(pl.col("market_ticker").is_in(list(tickers)))
        for path, parts in iter_done(lake, "clean", "minute_bars", "minute_bars.parquet")
        if parts.get("week") == str(week)
    ]
    return pl.concat(frames) if frames else pl.DataFrame()


# --------------------------------------------------------------------------------------------
# Numbers for the page (pure: frames in, plain values out)
# --------------------------------------------------------------------------------------------
def _week(df: pl.DataFrame, week: int, season: int) -> pl.DataFrame:
    if not df.height or "week" not in df.columns:
        return df
    f = pl.col("week") == week
    if "season" in df.columns:
        f = f & (pl.col("season") == season)
    return df.filter(f)


def _both(gp: pl.DataFrame) -> pd.DataFrame:
    """game_probs rows with BOTH a Kalshi 1h and a Vegas forecast, as pandas."""
    if not gp.height or HEADLINE_KALSHI not in gp.columns:
        return pd.DataFrame()
    return gp.drop_nulls([HEADLINE_KALSHI, HEADLINE_VEGAS]).to_pandas()


def season_headline(frames: dict[str, pl.DataFrame], dq: dict[str, Any] | None) -> dict[str, Any]:
    """Season-wide Kalshi/Vegas Brier (same games for both) + settlement K of N."""
    out: dict[str, Any] = {}
    both = _both(frames["game_probs"])
    if len(both):
        out["n"] = len(both)
        out["kalshi_brier"] = score(both, HEADLINE_KALSHI)[1]
        out["vegas_brier"] = score(both, HEADLINE_VEGAS)[1]
    if dq and "settlement" in dq:
        s = dq["settlement"]
        out["settle_ok"], out["settle_n"] = s["n_decisive"] - s["n_bad_decisive"], s["n_decisive"]
    elif frames["game_map"].height:
        ok, n, _ = _settlement(frames["game_map"], frames["games"], frames["markets"])
        out["settle_ok"], out["settle_n"] = ok, n
    return out


def week_results(frames: dict[str, pl.DataFrame], week: int, season: int) -> dict[str, Any]:
    g, mk, gm, gq, gp = (
        _week(frames[k], week, season)
        for k in ("games", "markets", "game_map", "game_map_quarantine", "game_probs")
    )
    reg = g.filter(pl.col("game_type") == "REG") if g.height else g
    ok, n_dec, n_tie = _settlement(gm, g, mk) if gm.height else (0, 0, 0)
    return {
        "n_games": reg.height,
        "n_events": mk["event_ticker"].n_unique() if mk.height else 0,
        "n_markets": mk.height,
        "matched": gm.height,
        "quarantined": gq.height,
        "settle_ok": ok,
        "settle_n": n_dec,
        "ties": n_tie,
        "both": _both(gp),
        "probs": gp,
    }


def accuracy_table(week_both: pd.DataFrame, season_both: pd.DataFrame, week: int) -> pd.DataFrame:
    rows = []
    for label, col in ((KALSHI_LABEL, HEADLINE_KALSHI), (VEGAS_LABEL, HEADLINE_VEGAS)):
        _, wb, wl = score(week_both, col)
        _, sb, sl = score(season_both, col) if len(season_both) else (0, math.nan, math.nan)
        rows.append((label, wb, wl, sb, sl))
    coin_ll = math.log(2.0)  # log loss of always saying 50%, as in report.metrics_table
    rows.append(("Coin flip (always 50-50), for reference", 0.25, coin_ll, 0.25, coin_ll))
    df = pd.DataFrame(
        rows,
        columns=[
            "Forecast",
            f"Brier, week {week}",
            f"Log loss, week {week}",
            "Brier, all weeks",
            "Log loss, all weeks",
        ],
    )
    for c in df.columns[1:]:
        df[c] = df[c].map(lambda v: "-" if pd.isna(v) else f"{v:.4f}")
    return df


def recruiter_message(h: dict[str, Any]) -> str:
    def f(key: str, fmt: str = "") -> str:
        return format(h[key], fmt) if key in h else f"[{key}]"

    ci = "the pipeline is tested end to end with CI."
    if HAS_DAGSTER:
        ci = "the pipeline is tested end to end with CI and runs as a Dagster asset graph."
    return (
        "Hi Alexander, a quick update on the SIG Predictions Data Engineer role. I built a "
        f"project aimed directly at that team: OddsBook Lake ({REPO_URL}). It archives Kalshi's "
        "NFL game contracts for the 2026 season minute by minute, matches every game to Vegas "
        "closing lines and final scores (nflverse), checks every settlement, and produces a "
        "Kalshi-vs-Vegas calibration report. Headline: an hour before kickoff, Kalshi's Brier "
        f"score was {f('kalshi_brier', '.4f')} vs {f('vegas_brier', '.4f')} for the "
        f"margin-removed Vegas line across {f('n')} games, and settlements matched the official "
        f"result in {f('settle_ok')} of {f('settle_n')} decisive games. Prices are stored as "
        "integers in 1/10,000 of a dollar, margin removal is vectorized in NumPy with "
        f"known-answer tests, and {ci} Could you pass it along with my application? Next I'm "
        "building an order-book pipeline on the same toolkit for the Aquatic role. Thanks!"
    )


# --------------------------------------------------------------------------------------------
# Running the demo
# --------------------------------------------------------------------------------------------
class StageLog(io.TextIOBase):
    """stdout/stderr sink: keeps the full text and calls ``on_stage`` on ``######## x`` lines."""

    def __init__(self, on_stage: Callable[[str], None]) -> None:
        self.text = io.StringIO()
        self._line = ""
        self._on_stage = on_stage

    def writable(self) -> bool:
        return True

    def write(self, s: str) -> int:
        self.text.write(s)
        self._line += s
        while "\n" in self._line:
            line, self._line = self._line.split("\n", 1)
            if line.startswith("######## "):
                self._on_stage(line[len("######## ") :].strip())
        return len(s)


def run_demo_in_page(week: int) -> dict[str, Any]:
    status = st.status(f"Running the demo on week {week}...", expanded=True)
    bar = status.progress(0.02, text="Starting")

    def on_stage(name: str) -> None:
        text = next((t for key, _, t in STAGES if name.startswith(key)), name)
        frac = next((p for key, p, _ in STAGES if name.startswith(key)), None)
        if frac is not None:
            bar.progress(frac, text=text)
        status.write(f"- {text}")

    log = StageLog(on_stage)
    result: dict[str, Any] = {"week": week}
    t0 = time.monotonic()
    try:
        cfg = _cfg()
        with (
            contextlib.chdir(ROOT),  # team-code config is found relative to the working dir
            contextlib.redirect_stdout(log),
            contextlib.redirect_stderr(log),
        ):
            result["code"] = run_demo(cfg, week)
        bar.progress(1.0, text="Done")
        state = "complete" if result["code"] == 0 else "error"
        status.update(label=f"Demo finished (week {week})", state=state, expanded=False)
    except (Exception, SystemExit) as e:  # the page must never crash
        result["error"] = str(e) or type(e).__name__
        result["traceback"] = traceback.format_exc()
        status.update(label="The demo stopped with an error", state="error", expanded=False)
    finally:
        # ingest logging attached a handler to our sink; detach it so it doesn't outlive the run
        root_logger = logging.getLogger()
        for h in list(root_logger.handlers):
            if isinstance(h, logging.StreamHandler) and h.stream is log:
                root_logger.removeHandler(h)
        result["log"] = log.text.getvalue()
        result["seconds"] = time.monotonic() - t0
        st.cache_data.clear()
    return result


# --------------------------------------------------------------------------------------------
# Page
# --------------------------------------------------------------------------------------------
def show_error(message: str, tb: str) -> None:
    st.error(message)
    with st.expander("Technical details (for a developer)", expanded=False):
        st.code(tb, language=None)


@contextlib.contextmanager
def guarded(what: str) -> Iterator[None]:
    """Any failure inside a section becomes a red box, never a crashed page."""
    try:
        yield
    except Exception as e:
        show_error(f"Could not show {what}: {e or type(e).__name__}", traceback.format_exc())


def section_intro() -> None:
    st.title("OddsBook Lake")
    st.write(
        "OddsBook Lake collects Kalshi's prices on NFL games - minute by minute, for the 2026 "
        "season - checks them against the Vegas betting lines and the final scores, and "
        "reports which forecast was more accurate. It was built as a portfolio project for the "
        "SIG Prediction Markets data-engineer role."
    )
    st.header("What you need to do")
    st.markdown(
        "1. Press the big **Run the demo** button below.\n"
        "2. Wait about a minute.\n"
        "3. Read the results.\n\n"
        "Nothing else is required."
    )


def dq_checks_text(checks: list[tuple[str, str, int, int]], dq: dict[str, Any] | None) -> str:
    """One plain sentence on the automatic checks, naming any that fail."""
    n_pass = sum(s == "PASS" for _, s, _, _ in checks)
    n_warn = sum(s == "WARN" for _, s, _, _ in checks)
    fails = [(c, n, k) for c, s, n, k in checks if s == "FAIL"]
    text = f"Automatic data-quality checks: **{n_pass} of {len(checks)} pass**"
    if n_warn:
        text += f", {n_warn} give a warning"
    if fails:
        text += f", {len(fails)} fail" + ("s" if len(fails) == 1 else "")
        details = []
        for c, n, k in fails:
            d = f"`{c}`: {k:,} of {n:,} rows flagged"
            ts = (dq or {}).get("trade_sanity", {})
            if c == "trade_sanity" and ts.get("by_rule", {}).keys() == {"ts_after_close"}:
                d += (
                    f" - trades stamped up to {ts['late_max_s']:.0f} seconds after the market "
                    f"closed, {ts['late_at_settled_price']:,} of them at the final settled price"
                )
            details.append(d)
        text += " (" + "; ".join(details) + ")"
    return text + ". Every flag is explained in `reports/dq_report.md`."


def section_inside(
    inv: dict[str, dict[str, Any]],
    dq: dict[str, Any] | None,
    checks: list[tuple[str, str, int, int]],
) -> None:
    st.header("What's already inside")
    if inv["markets"]["rows"] == 0 and inv["matched"]["rows"] == 0:
        st.info("Nothing loaded yet - press Run the demo and it will fetch one week.")
    else:
        st.write(
            "Data sources: **Kalshi** (the prediction exchange's public API) and **nflverse** "
            "(the NFL schedule, final scores and Vegas closing lines)."
        )
        trade_weeks = inv["trades"]["weeks"]
        cols = st.columns(5)
        cols[0].metric("Weeks covered", _weeks_txt(inv["markets"]["weeks"]))
        cols[1].metric("NFL games matched", f"{inv['matched']['rows']:,}")
        cols[2].metric("Kalshi markets", f"{inv['markets']['rows']:,}")
        cols[3].metric("Minute price bars", f"{inv['bars']['rows']:,}")
        cols[4].metric(
            f"Trades (week {_weeks_txt(trade_weeks)})" if trade_weeks else "Trades",
            f"{inv['trades']['rows']:,}",
        )
        if dq and "settlement" in dq:
            s = dq["settlement"]
            ok = s["n_decisive"] - s["n_bad_decisive"]
            ties = len(s.get("ties", []))
            st.write(
                f"Payout check: **{ok} of {s['n_decisive']}** decided games paid out exactly as "
                f"the final score says ({ties} tie game{'s' if ties != 1 else ''} checked "
                "separately)."
            )
        if checks:
            st.write(dq_checks_text(checks, dq))
    present = [name for name in REPORTS if (ROOT / "reports" / name).is_file()]
    if present:
        st.caption("Reports on disk: " + ", ".join(f"`reports/{n}`" for n in present))


def section_run() -> None:
    st.header("Run it")
    st.write(
        f"This runs the whole pipeline on week {DEMO_WEEK} - the same thing as typing "
        f"`oddsbook demo --week {DEMO_WEEK}`. If that week isn't on disk yet it is downloaded "
        "from Kalshi first (that takes longer)."
    )
    if st.button("Run the demo", type="primary", **_stretch(st.button)):
        st.session_state["last_run"] = run_demo_in_page(DEMO_WEEK)
    run = st.session_state.get("last_run")
    if not run:
        return
    if "error" in run:
        show_error(f"The demo stopped with an error: {run['error']}", run["traceback"])
    elif run["code"] == 0:
        st.success(f"Done in {run['seconds']:.0f} seconds - every step ran. Results are below.")
        if re.search(r"check=exit [1-9]", run["log"]):
            st.info(
                "The data-quality check still flags the item listed under \"What's already "
                'inside" above; `reports/dq_report.md` explains it.'
            )
    else:
        st.warning(
            f"The demo finished in {run['seconds']:.0f} seconds, but a step reported a problem. "
            "The log below says which."
        )
    with st.expander("Full log of the run", expanded=False):
        st.code(run["log"] or "(no output)", language=None)


def section_results(frames: dict[str, pl.DataFrame], cfg: dict[str, Any], sig: Any) -> None:
    week, season = DEMO_WEEK, int(cfg["season"])
    st.header(f"Results for week {week}")
    r = week_results(frames, week, season)
    if r["matched"] == 0 and not len(r["both"]):
        st.info(f"No results for week {week} yet - press Run the demo.")
        return

    cols = st.columns(4)
    cols[0].metric(
        "NFL games this week",
        r["n_games"],
        help=f"{r['n_events']} Kalshi events ({r['n_markets']} markets: one per team)",
    )
    cols[1].metric("Matched to Kalshi", r["matched"])
    cols[2].metric(
        "Set aside (quarantined)",
        r["quarantined"],
        help="Kalshi events that could not be matched to a game, kept with a written reason",
    )
    rate = f" ({100 * r['settle_ok'] / r['settle_n']:.0f}%)" if r["settle_n"] else ""
    cols[3].metric(
        "Payouts match the score",
        f"{r['settle_ok']}/{r['settle_n']}{rate}",
        help="Decided games only" + (f"; {r['ties']} tie(s) excluded" if r["ties"] else ""),
    )

    both = r["both"]
    if not len(both):
        st.info("No game this week has both a Kalshi and a Vegas forecast yet.")
        return
    season_both = _both(frames["game_probs"])
    st.subheader("Who forecast better?")
    st.dataframe(accuracy_table(both, season_both, week), hide_index=True, **_stretch(st.dataframe))
    st.caption(
        f"Week {week}: {len(both)} games; all weeks: {len(season_both)} games. Both scores "
        "measure how far each forecast was from what actually happened: 0 is perfect and lower "
        "is better. One week is a small sample - the all-weeks columns are the real verdict."
    )

    top = disagreements(both).iloc[0]
    st.subheader("Where Kalshi and Vegas disagreed most")
    st.write(
        f"**{top['matchup']}**: an hour before kickoff Kalshi gave {top['home_team']} a "
        f"**{100 * top['kalshi']:.1f}%** chance to win; Vegas said **{100 * top['vegas']:.1f}%** "
        f"- {abs(top['diff_pp']):.1f} percentage points apart. Result: {top['result']}. "
        f"Closer forecast: **{top['closer']}**."
    )
    row = r["probs"].filter(pl.col("game_id") == top["game_id"]).to_dicts()[0]
    tickers = (row["home_market_ticker"], row["away_market_ticker"])
    bars = load_week_bars(str(ROOT), sig, week, tickers)
    if bars.height:
        path, kwargs = game_price_path_kwargs(row, bars)
        fig = price_path_figure(path, **kwargs)
        st.pyplot(fig)
        import matplotlib.pyplot as plt

        plt.close(fig)
        st.caption(
            f"Blue line: Kalshi's price, read as the chance {top['home_team']} wins, every "
            "minute. Dashed orange line: the Vegas closing line. Dot: the price used for the "
            "1-hour forecast. Shaded area: the game itself."
        )
    else:
        st.caption("(The minute-by-minute prices for this game are not on disk.)")

    with st.expander("The same summary as the command line prints", expanded=False):
        st.code(build_week_summary(week, season=season, **frames), language=None)


def section_end_result(headline: dict[str, Any]) -> None:
    st.header("What the end result is")
    st.write(
        "The finished project shows it can work with a real exchange's API - including "
        "Kalshi's archive for games that settled before its historical cutoff - and store every "
        "price exactly, as whole numbers of 1/10,000 of a dollar, never rounded. Every Kalshi "
        "market is either matched to its NFL game or set aside with a written reason, and every "
        "payout is checked against the final score. It ends in a calibration report a trader "
        "can read: how good each forecast was, and where Kalshi and Vegas disagreed."
    )
    st.markdown(
        "The full reports live in the `reports/` folder:\n"
        + "\n".join(f"- `reports/{name}` - {desc}" for name, desc in REPORTS.items())
    )
    st.subheader("Message for the recruiter")
    if not {"kalshi_brier", "settle_n"} <= headline.keys():
        st.caption("The [bracketed] numbers fill in once the data is loaded (run the demo).")
    else:
        st.caption("Real numbers from the data on disk. Use the copy icon at the top right.")
    msg = recruiter_message(headline)
    wrap = {"wrap_lines": True} if "wrap_lines" in inspect.signature(st.code).parameters else {}
    st.code(msg, language=None, **wrap)


def main() -> None:
    st.set_page_config(page_title="OddsBook Lake", layout="centered")
    section_intro()

    frames: dict[str, pl.DataFrame] | None = None
    dq: dict[str, Any] | None = None
    cfg: dict[str, Any] | None = None
    sig: tuple[int, int] = (0, 0)
    with guarded("what's on disk"):
        cfg = _cfg()
        sig = lake_signature()
        dq = load_dq_stats(str(ROOT), sig)
        section_inside(load_inventory(str(ROOT), sig), dq, load_dq_checks(str(ROOT), sig))

    section_run()  # handles its own errors; a run clears the caches

    with guarded("the results"):
        cfg = cfg or _cfg()
        sig = lake_signature()  # a run above changed the lake
        dq = load_dq_stats(str(ROOT), sig)
        frames = load_frames(str(ROOT), sig)
        section_results(frames, cfg, sig)

    with guarded("the end result"):
        headline = season_headline(frames, dq) if frames is not None else {}
        section_end_result(headline)


main()
