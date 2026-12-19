"""Stage A Kalshi probe: verify candlestick + trades endpoints, inventory fields, save fixtures.

Deliberately uses plain httpx with conservative pacing; the real ingest client comes later.
Run with ``oddsbook probe``. This is the only module in Stage A that touches the network.
"""

from __future__ import annotations

import email.utils
import json
import os
import random
import ssl
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import yaml

MIN_INTERVAL_S = 0.6
MAX_ATTEMPTS = 6
MAX_BACKOFF_S = 60.0
FIXTURE_MAX_RECORDS = 5

# A recent (post-cutoff) settled market and a pre-cutoff one, with their known close times.
LIVE_TICKER = "KXNFLGAME-26DEC17SFLAC-SF"
LIVE_CLOSE = "2026-12-18T04:25:22Z"
HIST_TICKER = "KXNFLGAME-26SEP09NESEA-SEA"
HIST_CLOSE = "2026-09-10T03:28:38Z"
WINDOW_S = 60 * 60
PERIOD_INTERVAL = 1

PROBE_BEGIN = "<!-- probe:begin -->"
PROBE_END = "<!-- probe:end -->"


# --------------------------------------------------------------------------------------------
# HTTP
# --------------------------------------------------------------------------------------------
@dataclass
class Call:
    label: str
    path: str
    params: dict[str, Any]
    status: int | None = None
    body: Any = None  # parsed JSON if possible, else text
    attempts: int = 0
    error: str | None = None
    statuses: list[int] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return self.status == 200 and isinstance(self.body, dict)

    def describe(self) -> str:
        qs = "&".join(f"{k}={v}" for k, v in self.params.items())
        return f"GET {self.path}" + (f"?{qs}" if qs else "")

    def body_snippet(self, n: int = 400) -> str:
        text = self.body if isinstance(self.body, str) else json.dumps(self.body)
        return text if len(text) <= n else text[:n] + "..."


def _retry_after_seconds(value: str | None) -> float | None:
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        dt = email.utils.parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    return max(0.0, dt.timestamp() - time.time())


def _env(*names: str) -> str | None:
    for n in names:
        if os.environ.get(n):
            return os.environ[n]
    return None


def _http_env_kwargs(base_url: str) -> dict[str, Any]:
    """Proxy/CA settings from the environment, without httpx's ``trust_env``.

    httpx's NO_PROXY parser crashes on bare IPv6 entries such as ``::1``, so we resolve the
    proxy ourselves: HTTPS_PROXY/ALL_PROXY, skipped when the host is listed in NO_PROXY.
    """
    host = httpx.URL(base_url).host
    no_proxy = [h.strip().lstrip(".") for h in (_env("NO_PROXY", "no_proxy") or "").split(",")]
    bypass = "*" in no_proxy or any(h and (host == h or host.endswith("." + h)) for h in no_proxy)
    kwargs: dict[str, Any] = {"trust_env": False}
    proxy = None if bypass else _env("HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy")
    if proxy:
        kwargs["proxy"] = proxy
    ca = _env("SSL_CERT_FILE", "REQUESTS_CA_BUNDLE")
    if ca and Path(ca).is_file():
        kwargs["verify"] = ssl.create_default_context(cafile=ca)
    return kwargs


class PacedClient:
    """GET-only client: >= min_interval between requests, exponential backoff on 429/5xx."""

    def __init__(self, base_url: str, min_interval: float = MIN_INTERVAL_S) -> None:
        self.min_interval = min_interval
        self._last = 0.0
        self._http = httpx.Client(
            base_url=base_url.rstrip("/"),
            timeout=30.0,
            headers={"Accept": "application/json", "User-Agent": "oddsbook-probe/0.1"},
            **_http_env_kwargs(base_url),
        )

    def close(self) -> None:
        self._http.close()

    def _pace(self) -> None:
        wait = self._last + self.min_interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._last = time.monotonic()

    def get(self, label: str, path: str, params: dict[str, Any] | None = None) -> Call:
        call = Call(label=label, path=path, params=dict(params or {}))
        for attempt in range(1, MAX_ATTEMPTS + 1):
            call.attempts = attempt
            self._pace()
            try:
                resp = self._http.get(path, params=call.params)
            except httpx.TransportError as exc:
                call.error = f"{type(exc).__name__}: {exc}"
                delay = min(MAX_BACKOFF_S, 2.0**attempt) + random.uniform(0, 0.5)
                print(f"  [{label}] transport error ({call.error}); retry in {delay:.1f}s")
                time.sleep(delay)
                continue
            call.status = resp.status_code
            call.statuses.append(resp.status_code)
            call.error = None
            try:
                call.body = resp.json()
            except ValueError:
                call.body = resp.text
            if resp.status_code == 429 or resp.status_code >= 500:
                retry_after = _retry_after_seconds(resp.headers.get("Retry-After"))
                backoff = min(MAX_BACKOFF_S, 2.0**attempt) + random.uniform(0, 0.5)
                delay = max(backoff, retry_after or 0.0)
                print(
                    f"  [{label}] HTTP {resp.status_code} (attempt {attempt}/{MAX_ATTEMPTS}, "
                    f"Retry-After={resp.headers.get('Retry-After')!r}); sleeping {delay:.1f}s"
                )
                time.sleep(delay)
                continue
            return call
        return call


# --------------------------------------------------------------------------------------------
# Inventory helpers (pure; unit-testable against fixtures)
# --------------------------------------------------------------------------------------------
def iso_to_epoch_s(iso: str) -> int:
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp())


def epoch_to_iso(ts: int) -> str:
    return datetime.fromtimestamp(ts, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def list_key(body: dict[str, Any]) -> str | None:
    """Name of the (first) list-valued top-level key in a paged response."""
    for k, v in body.items():
        if isinstance(v, list):
            return k
    return None


def key_presence(records: list[dict[str, Any]]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for r in records:
        for k in r:
            counts[k] = counts.get(k, 0) + 1
    return dict(sorted(counts.items()))


def fmt_presence(counts: dict[str, int], n: int) -> str:
    return ", ".join(k if c == n else f"{k} ({c}/{n})" for k, c in counts.items())


def candle_inventory(body: dict[str, Any], start_ts: int, end_ts: int) -> dict[str, Any]:
    key = list_key(body)
    candles: list[dict[str, Any]] = body.get(key, []) if key else []
    n = len(candles)
    inv: dict[str, Any] = {
        "top_level_keys": sorted(body),
        "list_key": key,
        "count": n,
        "expected_minutes": (end_ts - start_ts) // 60,
        "candle_keys": key_presence(candles),
        "sub_objects": {},
    }
    for c in candles:
        for k, v in c.items():
            if isinstance(v, dict):
                sub = inv["sub_objects"].setdefault(k, {})
                for sk in v:
                    sub[sk] = sub.get(sk, 0) + 1
    inv["sub_objects"] = {k: dict(sorted(v.items())) for k, v in sorted(inv["sub_objects"].items())}
    ts = [c["end_period_ts"] for c in candles if "end_period_ts" in c]
    diffs = [b - a for a, b in zip(ts, ts[1:], strict=False)]
    inv["first_end_ts"] = ts[0] if ts else None
    inv["last_end_ts"] = ts[-1] if ts else None
    inv["sorted_ascending"] = all(d > 0 for d in diffs)
    inv["minute_aligned"] = all(t % 60 == 0 for t in ts)
    inv["gaps"] = sum(1 for d in diffs if d > 60)
    inv["missing_minutes_in_span"] = sum(d // 60 - 1 for d in diffs if d > 60)
    zero = [c for c in candles if str(c.get("volume_fp", "")).strip() in {"0", "0.00", "0.0"}]
    inv["zero_volume_candles"] = len(zero)
    inv["zero_volume_price_keys"] = key_presence(
        [c["price"] for c in zero if isinstance(c.get("price"), dict)]
    )
    return inv


def trade_inventory(body: dict[str, Any]) -> dict[str, Any]:
    key = list_key(body)
    trades: list[dict[str, Any]] = body.get(key, []) if key else []
    return {
        "top_level_keys": sorted(body),
        "list_key": key,
        "count": len(trades),
        "trade_keys": key_presence(trades),
        "sample": trades[0] if trades else None,
    }


def trim_response(body: dict[str, Any], prefer_zero_volume: bool = False) -> dict[str, Any]:
    """Keep the response shape but at most FIXTURE_MAX_RECORDS records in its list."""
    key = list_key(body)
    if key is None:
        return body
    records = body[key]
    keep = list(records[:FIXTURE_MAX_RECORDS])
    if prefer_zero_volume and len(records) > FIXTURE_MAX_RECORDS:
        zero = next(
            (r for r in records if str(r.get("volume_fp", "")).strip() in {"0", "0.00", "0.0"}),
            None,
        )
        if zero is not None and zero not in keep:
            keep = [*records[: FIXTURE_MAX_RECORDS - 1], zero]
    return {**body, key: keep}


# --------------------------------------------------------------------------------------------
# Probe steps
# --------------------------------------------------------------------------------------------
def _find_repo_root(start: Path) -> Path:
    for p in [start, *start.parents]:
        if (p / "pyproject.toml").exists():
            return p
    return start


def _print_failure(call: Call) -> None:
    print(f"  !! {call.describe()} -> HTTP {call.status} after {call.attempts} attempt(s)")
    if call.error:
        print(f"     error: {call.error}")
    print(f"     body: {call.body_snippet()}")


def _print_candles(title: str, call: Call, inv: dict[str, Any]) -> None:
    print(f"\n== {title}")
    print(f"  {call.describe()}")
    print(f"  HTTP {call.status} (attempts: {call.attempts}, statuses: {call.statuses})")
    print(f"  top-level keys: {inv['top_level_keys']}  (list key: {inv['list_key']!r})")
    print(f"  candle count: {inv['count']} (window = {inv['expected_minutes']} minutes)")
    n = inv["count"]
    print(f"  candle fields: {fmt_presence(inv['candle_keys'], n)}")
    for name, sub in inv["sub_objects"].items():
        print(f"    {name}: {{{fmt_presence(sub, n)}}}")
    if n:
        first, last = inv["first_end_ts"], inv["last_end_ts"]
        print(
            f"  first/last end_period_ts: {first} ({epoch_to_iso(first)})"
            f" / {last} ({epoch_to_iso(last)})"
        )
        print(
            f"  ascending: {inv['sorted_ascending']}, minute-aligned: {inv['minute_aligned']}, "
            f"gaps >60s: {inv['gaps']} (missing minutes inside span: "
            f"{inv['missing_minutes_in_span']})"
        )
        zk = inv["zero_volume_price_keys"]
        print(
            f"  zero-volume candles: {inv['zero_volume_candles']}"
            + (f"; their price keys: {fmt_presence(zk, inv['zero_volume_candles'])}" if zk else "")
        )


def _empty_minute_verdict(inv: dict[str, Any]) -> str:
    if inv["count"] == 0:
        return "no candles returned"
    parts = []
    if inv["gaps"]:
        parts.append(
            f"{inv['missing_minutes_in_span']} minute(s) missing inside the span "
            f"({inv['gaps']} gap(s)) -> some minutes are OMITTED"
        )
    if inv["zero_volume_candles"]:
        parts.append(f"{inv['zero_volume_candles']} zero-volume candle(s) ARE emitted")
    if not parts:
        parts.append("every minute present and traded; omission not observable in this window")
    return "; ".join(parts)


def _trades_for(client: PacedClient, ticker: str, tag: str) -> tuple[Call, list[Call]]:
    """Try live /markets/trades first; fall back to /historical/trades if error or empty."""
    tried: list[Call] = []
    live = client.get(
        f"trades-live-{tag}", "/markets/trades", {"ticker": ticker, "limit": FIXTURE_MAX_RECORDS}
    )
    tried.append(live)
    if live.ok and trade_inventory(live.body)["count"] > 0:
        return live, tried
    hist = client.get(
        f"trades-hist-{tag}",
        "/historical/trades",
        {"ticker": ticker, "limit": FIXTURE_MAX_RECORDS},
    )
    tried.append(hist)
    if hist.ok and trade_inventory(hist.body)["count"] > 0:
        return hist, tried
    return (live if live.ok else hist), tried


def _candle_params(close_iso: str) -> tuple[dict[str, int], int, int]:
    end_ts = iso_to_epoch_s(close_iso)
    start_ts = end_ts - WINDOW_S
    params = {"start_ts": start_ts, "end_ts": end_ts, "period_interval": PERIOD_INTERVAL}
    return params, start_ts, end_ts


def _write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, indent=2, sort_keys=True) + "\n")


def update_claude_md(path: Path, facts: list[str]) -> None:
    block = "\n".join([PROBE_BEGIN, *facts, PROBE_END])
    text = path.read_text() if path.exists() else ""
    if PROBE_BEGIN in text and PROBE_END in text:
        head, rest = text.split(PROBE_BEGIN, 1)
        _, tail = rest.split(PROBE_END, 1)
        text = head + block + tail
    else:
        text = text.rstrip() + "\n\n### Kalshi (from `oddsbook probe`)\n\n" + block + "\n"
    path.write_text(text)


def run_probe(config_path: str = "config/sources.yaml", write: bool = True) -> int:
    root = _find_repo_root(Path.cwd())
    cfg = yaml.safe_load((root / config_path).read_text())
    kcfg = cfg["kalshi"]
    series = kcfg["series_ticker"]
    min_interval = max(MIN_INTERVAL_S, 1.0 / float(kcfg.get("max_rps", 2)))
    client = PacedClient(kcfg["base_url"], min_interval=min_interval)
    today = datetime.now(tz=UTC).strftime("%Y-%m-%d")
    facts: list[str] = []
    fixtures: dict[str, Any] = {}
    raw: dict[str, Any] = {}
    print(f"Kalshi probe against {kcfg['base_url']} (spacing >= {min_interval:.2f}s)")

    try:
        # (0) settled markets page -> fixture
        mk = client.get(
            "markets", "/markets", {"series_ticker": series, "status": "settled", "limit": 5}
        )
        print(f"\n== Settled markets page\n  {mk.describe()}\n  HTTP {mk.status}")
        if mk.ok:
            markets = mk.body.get("markets", [])
            raw["markets_page"] = mk.body
            fixtures["markets_page.json"] = trim_response(mk.body)
            statuses = sorted({m.get("status") for m in markets})
            closes = sorted(m.get("close_time") for m in markets if m.get("close_time"))
            print(
                f"  {len(markets)} markets; statuses {statuses}; cursor present: "
                f"{bool(mk.body.get('cursor'))}"
            )
            print(
                f"  close_time range: {closes[0] if closes else None} .. "
                f"{closes[-1] if closes else None}"
            )
            facts.append(
                f"- `GET /markets?series_ticker={series}&status=settled` returns markets whose "
                f"`status` is {statuses} (filter value `settled` != returned status value); "
                f"response keys {sorted(mk.body)}. (probe {today})"
            )
        else:
            _print_failure(mk)
            facts.append(
                f"- `{mk.describe()}` -> HTTP {mk.status}: `{mk.body_snippet(200)}` (probe {today})"
            )

        # (a) LIVE candlesticks on a recent post-cutoff market
        # (b) HISTORICAL candlesticks on a pre-cutoff market
        # plus cross-checks (each endpoint on the other market) to learn the routing rule.
        live_params, live_start, live_end = _candle_params(LIVE_CLOSE)
        hist_params, hist_start, hist_end = _candle_params(HIST_CLOSE)
        live_path = f"/series/{series}/markets/{LIVE_TICKER}/candlesticks"
        hist_path = f"/historical/markets/{HIST_TICKER}/candlesticks"
        cases = [
            (
                "live-candles",
                "LIVE candlesticks / post-cutoff market",
                live_path,
                live_params,
                live_start,
                live_end,
                "candles.json",
            ),
            (
                "hist-candles",
                "HISTORICAL candlesticks / pre-cutoff market",
                hist_path,
                hist_params,
                hist_start,
                hist_end,
                "candles_historical.json",
            ),
            (
                "live-on-hist",
                "cross-check: LIVE endpoint / pre-cutoff market",
                f"/series/{series}/markets/{HIST_TICKER}/candlesticks",
                hist_params,
                hist_start,
                hist_end,
                None,
            ),
            (
                "hist-on-live",
                "cross-check: HISTORICAL endpoint / post-cutoff market",
                f"/historical/markets/{LIVE_TICKER}/candlesticks",
                live_params,
                live_start,
                live_end,
                None,
            ),
        ]
        candle_ok: dict[str, bool] = {}
        for label, title, path, params, start_ts, end_ts, fixture_name in cases:
            call = client.get(label, path, params)
            route = path.replace(LIVE_TICKER, "{ticker}").replace(HIST_TICKER, "{ticker}")
            if not call.ok:
                print(f"\n== {title}")
                _print_failure(call)
                candle_ok[label] = False
                facts.append(
                    f"- {title}: `GET {route}` -> HTTP {call.status}: "
                    f"`{call.body_snippet(200)}` (probe {today})"
                )
                continue
            inv = candle_inventory(call.body, start_ts, end_ts)
            candle_ok[label] = inv["count"] > 0
            raw[label] = call.body
            _print_candles(title, call, inv)
            verdict = _empty_minute_verdict(inv)
            print(f"  empty minutes: {verdict}")
            if fixture_name:
                fixtures[fixture_name] = trim_response(call.body, prefer_zero_volume=True)
            n = inv["count"]
            sub_desc = "; ".join(
                f"`{k}` {{{fmt_presence(v, n)}}}" for k, v in inv["sub_objects"].items()
            )
            facts.append(
                f"- {title}: `GET {route}?start_ts&end_ts&period_interval=1` -> HTTP 200, "
                f"{n} candles for a {inv['expected_minutes']}-minute window "
                f"(top-level keys {inv['top_level_keys']}). Candle fields: "
                f"{fmt_presence(inv['candle_keys'], n)}. Sub-objects: {sub_desc}. "
                f"`end_period_ts` is epoch seconds, ascending={inv['sorted_ascending']}, "
                f"minute-aligned={inv['minute_aligned']}. Empty minutes: {verdict}. "
                f"(probe {today})"
            )
            if inv["zero_volume_candles"]:
                zk = inv["zero_volume_price_keys"]
                facts.append(
                    f"  - Zero-volume candles carry `price` keys only: "
                    f"{fmt_presence(zk, inv['zero_volume_candles'])} -> OHLC price is absent "
                    f"when nothing traded; bid/ask sub-objects still populated."
                )

        # Routing summary
        facts.append(
            "- Candle routing: live endpoint works for post-cutoff="
            f"{candle_ok.get('live-candles')}, pre-cutoff={candle_ok.get('live-on-hist')}; "
            f"historical endpoint works for pre-cutoff={candle_ok.get('hist-candles')}, "
            f"post-cutoff={candle_ok.get('hist-on-live')} (True = HTTP 200 with >=1 candle). "
            f"(probe {today})"
        )

        # (c) trades: live first, fall back to historical, for both markets
        for ticker, tag, fixture_name in [
            (LIVE_TICKER, "post-cutoff", "trades_page.json"),
            (HIST_TICKER, "pre-cutoff", "trades_page_historical.json"),
        ]:
            chosen, tried = _trades_for(client, ticker, tag)
            print(f"\n== Trades for {tag} market {ticker}")
            for t in tried:
                cnt = trade_inventory(t.body)["count"] if t.ok else None
                print(f"  {t.describe()} -> HTTP {t.status}, trades: {cnt}")
                if not t.ok:
                    _print_failure(t)
                facts.append(
                    f"- Trades for a {tag} market: `GET {t.path}?ticker=...` -> HTTP {t.status}"
                    + (f", {cnt} trade(s) returned" if t.ok else f": `{t.body_snippet(160)}`")
                    + f". (probe {today})"
                )
            if chosen.ok and trade_inventory(chosen.body)["count"] > 0:
                tinv = trade_inventory(chosen.body)
                raw[f"trades-{tag}"] = chosen.body
                fixtures[fixture_name] = trim_response(chosen.body)
                print(f"  using {chosen.path}: top-level keys {tinv['top_level_keys']}")
                print(f"  trade fields: {fmt_presence(tinv['trade_keys'], tinv['count'])}")
                print(f"  sample: {json.dumps(tinv['sample'])}")
                facts.append(
                    f"  - `{chosen.path}` response keys {tinv['top_level_keys']}; trade fields: "
                    f"{fmt_presence(tinv['trade_keys'], tinv['count'])}."
                )
    finally:
        client.close()

    print("\n== Facts")
    for f in facts:
        print(f)

    if write:
        fx_dir = root / "tests" / "fixtures"
        for name, obj in fixtures.items():
            _write_json(fx_dir / name, obj)
            print(f"wrote {fx_dir.relative_to(root) / name}")
        raw_dir = root / "data" / "raw" / "probe" / "stage_a"
        for name, obj in raw.items():
            _write_json(raw_dir / f"{name}.json", obj)
        print(f"wrote {len(raw)} full raw responses to {raw_dir.relative_to(root)}/")
        update_claude_md(root / "CLAUDE.md", facts)
        print("updated CLAUDE.md 'Verified source facts' (probe block)")

    required = ["markets_page.json", "candles.json", "candles_historical.json", "trades_page.json"]
    missing = [r for r in required if r not in fixtures]
    if missing:
        print(f"\nprobe incomplete: no data for {missing}")
        return 1
    return 0
