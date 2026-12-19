import httpx
import pytest

from lakekit.http import (
    HttpClient,
    HttpStatusError,
    PaginationError,
    RetryExhaustedError,
    TokenBucket,
    parse_retry_after,
)

BASE = "https://api.example.test/v1"


class FakeTime:
    """Deterministic clock + sleep: sleeping advances the clock and is recorded."""

    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


def make_client(handler, fake: FakeTime | None = None, **kw) -> HttpClient:
    fake = fake or FakeTime()
    kw.setdefault("max_rps", 1000)
    return HttpClient(
        BASE,
        transport=httpx.MockTransport(handler),
        sleep=fake.sleep,
        clock=fake.clock,
        rng=lambda: 0.0,
        **kw,
    )


def test_paginate_three_pages_then_stop():
    pages = {
        None: {"items": [1, 2], "cursor": "c1"},
        "c1": {"items": [3, 4], "cursor": "c2"},
        "c2": {"items": [5], "cursor": ""},
    }
    seen = []

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/things"
        assert request.url.params["status"] == "done"
        cursor = request.url.params.get("cursor")
        seen.append(cursor)
        return httpx.Response(200, json=pages[cursor])

    with make_client(handler) as client:
        items = list(client.paginate("/things", {"status": "done"}, "items"))
    assert items == [1, 2, 3, 4, 5]
    assert seen == [None, "c1", "c2"]


def test_paginate_stops_on_missing_cursor_and_empty_page():
    calls = []

    def handler(request):
        calls.append(request.url.params.get("cursor"))
        if "cursor" not in request.url.params:
            return httpx.Response(200, json={"items": [1], "cursor": "next"})
        return httpx.Response(200, json={"items": [], "cursor": "more"})  # empty page

    with make_client(handler) as client:
        assert list(client.paginate("/x", None, "items")) == [1]
    assert calls == [None, "next"]

    def handler2(request):
        return httpx.Response(200, json={"items": [7]})  # no cursor key at all

    with make_client(handler2) as client:
        assert list(client.paginate("/x", None, "items")) == [7]


def test_paginate_repeated_cursor_raises():
    def handler(request):
        return httpx.Response(200, json={"items": [1], "cursor": "same"})

    with make_client(handler) as client, pytest.raises(PaginationError, match="repeated"):
        list(client.paginate("/x", None, "items"))


def test_paginate_missing_items_key_raises():
    def handler(request):
        return httpx.Response(200, json={"rows": [1]})

    with make_client(handler) as client, pytest.raises(PaginationError, match="'items'"):
        list(client.paginate("/x", None, "items"))


def test_429_then_200_retries_and_succeeds():
    fake = FakeTime()
    responses = iter(
        [
            httpx.Response(
                429, headers={"Retry-After": "3"}, json={"error": {"code": "slow_down"}}
            ),
            httpx.Response(200, json={"ok": True}),
        ]
    )
    calls = []

    def handler(request):
        calls.append(request.url.path)
        return next(responses)

    with make_client(handler, fake) as client:
        assert client.get_json("/ping") == {"ok": True}
    assert len(calls) == 2
    # Retry-After (3 s) beats the 0.5 s first backoff.
    assert 3.0 in fake.sleeps


def test_5xx_and_timeout_are_retried_with_exponential_backoff():
    fake = FakeTime()
    state = {"n": 0}

    def handler(request):
        state["n"] += 1
        if state["n"] == 1:
            raise httpx.ReadTimeout("slow", request=request)
        if state["n"] == 2:
            return httpx.Response(503)
        return httpx.Response(200, json=[1])

    with make_client(handler, fake, backoff_base=1.0) as client:
        assert client.get_json("/x") == [1]
    retry_sleeps = [s for s in fake.sleeps if s >= 1.0]
    assert retry_sleeps == [1.0, 2.0]


def test_retry_exhausted_raises_runtime_error_with_context():
    fake = FakeTime()
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(500, text="boom")

    with make_client(handler, fake) as client, pytest.raises(RuntimeError) as info:
        client.get_json("/broken")
    err = info.value
    assert isinstance(err, RetryExhaustedError)
    assert len(calls) == 6
    msg = str(err)
    assert "GET" in msg and "/broken" in msg and "500" in msg and "6 attempts" in msg


def test_non_retryable_4xx_is_not_retried():
    calls = []

    def handler(request):
        calls.append(1)
        return httpx.Response(404, json={"error": "nope"})

    with make_client(handler) as client:
        assert client.request("GET", "/missing").status_code == 404
        with pytest.raises(HttpStatusError) as info:
            client.get_json("/missing")
    assert info.value.status == 404
    assert len(calls) == 2


def test_token_bucket_paces_requests():
    fake = FakeTime()

    def handler(request):
        return httpx.Response(200, json={})

    with make_client(handler, fake, max_rps=2) as client:
        for _ in range(5):
            client.get_json("/x")
    # First request uses the initial token; the next 4 each wait 0.5 s at 2 req/s.
    assert fake.sleeps == pytest.approx([0.5] * 4)
    assert fake.now == pytest.approx(2.0)


def test_token_bucket_refills_over_time():
    fake = FakeTime()
    bucket = TokenBucket(2, capacity=1, clock=fake.clock, sleep=fake.sleep)
    assert bucket.acquire() == 0
    fake.now += 10  # long idle: refills, but only up to capacity
    assert bucket.acquire() == 0
    assert bucket.acquire() == pytest.approx(0.5)


def test_parse_retry_after():
    from datetime import UTC, datetime

    assert parse_retry_after(None) is None
    assert parse_retry_after("") is None
    assert parse_retry_after("7") == 7.0
    assert parse_retry_after("garbage") is None
    now = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    assert parse_retry_after("Thu, 01 Jan 2026 00:00:10 GMT", now=now) == 10.0
