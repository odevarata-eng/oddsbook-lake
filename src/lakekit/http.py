"""Polite JSON-over-HTTP client: token-bucket rate limiting, retries, cursor pagination."""

from __future__ import annotations

import logging
import random
import threading
import time
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

log = logging.getLogger(__name__)

RETRYABLE_STATUSES = frozenset({429}) | frozenset(range(500, 600))


class RetryExhaustedError(RuntimeError):
    """Raised when a request still fails after ``max_attempts`` tries."""

    def __init__(
        self, method: str, path: str, attempts: int, status: int | None, detail: str
    ) -> None:
        self.method = method
        self.path = path
        self.attempts = attempts
        self.status = status
        super().__init__(
            f"{method} {path} failed after {attempts} attempts "
            f"(last status: {status if status is not None else 'no response'}; {detail})"
        )


class HttpStatusError(RuntimeError):
    """Raised by :meth:`HttpClient.get_json` for a non-retryable, non-2xx response."""

    def __init__(self, method: str, path: str, status: int, body: str) -> None:
        self.method = method
        self.path = path
        self.status = status
        self.body = body
        super().__init__(f"{method} {path} -> HTTP {status}: {body[:500]}")


class PaginationError(RuntimeError):
    """Raised when a paginated endpoint misbehaves (repeated cursor, missing items key)."""


class TokenBucket:
    """Token bucket: refills at ``rate`` tokens/s up to ``capacity``; ``acquire`` blocks."""

    def __init__(
        self,
        rate: float,
        capacity: float = 1.0,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if rate <= 0:
            raise ValueError(f"rate must be > 0, got {rate}")
        if capacity < 1:
            raise ValueError(f"capacity must be >= 1, got {capacity}")
        self.rate = float(rate)
        self.capacity = float(capacity)
        self._clock = clock
        self._sleep = sleep
        self._tokens = self.capacity
        self._last = clock()
        self._lock = threading.Lock()

    def _refill(self) -> None:
        now = self._clock()
        self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
        self._last = now

    def acquire(self) -> float:
        """Take one token, sleeping as needed. Returns the total time slept."""
        slept = 0.0
        with self._lock:
            self._refill()
            while self._tokens < 1.0:
                wait = (1.0 - self._tokens) / self.rate
                self._sleep(wait)
                slept += wait
                self._refill()
            self._tokens -= 1.0
        return slept


def parse_retry_after(value: str | None, *, now: datetime | None = None) -> float | None:
    """Parse a ``Retry-After`` header (delta-seconds or HTTP-date) into seconds, or ``None``."""
    if value is None:
        return None
    value = value.strip()
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    now = now or datetime.now(UTC)
    return max(0.0, (when - now).total_seconds())


class HttpClient:
    """Rate-limited, retrying JSON client around :class:`httpx.Client`.

    * Every attempt (including retries) first takes a token from a bucket refilling at
      ``max_rps`` per second with capacity ``burst`` (default 1 = strict pacing, no bursts).
    * Retries on HTTP 429, any 5xx, and transport errors (timeouts, connection resets), with
      exponential backoff plus jitter. A ``Retry-After`` header is honoured: the wait is never
      shorter than what the server asked for.
    * After ``max_attempts`` failed tries, raises :class:`RetryExhaustedError` (a
      ``RuntimeError``) naming the method, path and last status.
    """

    def __init__(
        self,
        base_url: str,
        max_rps: float,
        *,
        burst: float = 1.0,
        timeout: float = 30.0,
        max_attempts: int = 6,
        backoff_base: float = 0.5,
        backoff_max: float = 60.0,
        jitter: float = 0.5,
        headers: Mapping[str, str] | None = None,
        transport: httpx.BaseTransport | None = None,
        sleep: Callable[[float], None] = time.sleep,
        clock: Callable[[], float] = time.monotonic,
        rng: Callable[[], float] = random.random,
    ) -> None:
        if max_attempts < 1:
            raise ValueError(f"max_attempts must be >= 1, got {max_attempts}")
        self.base_url = base_url
        self.max_attempts = max_attempts
        self.backoff_base = backoff_base
        self.backoff_max = backoff_max
        self.jitter = jitter
        self._sleep = sleep
        self._rng = rng
        self.bucket = TokenBucket(max_rps, burst, clock=clock, sleep=sleep)
        self._client = httpx.Client(
            base_url=base_url,
            timeout=timeout,
            headers=dict(headers or {}),
            transport=transport,
            follow_redirects=True,
        )

    # -- lifecycle ---------------------------------------------------------------------------
    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> HttpClient:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    # -- core --------------------------------------------------------------------------------
    def _backoff(self, attempt: int) -> float:
        """Exponential backoff for retry number ``attempt`` (1-based), with additive jitter."""
        base = min(self.backoff_max, self.backoff_base * (2 ** (attempt - 1)))
        return base * (1.0 + self.jitter * self._rng())

    def request(
        self,
        method: str,
        path: str,
        *,
        params: Mapping[str, Any] | None = None,
        json: Any = None,
    ) -> httpx.Response:
        """Send a request with pacing and retries.

        Returns the final response for any non-retryable status (2xx, 3xx, 4xx other than 429);
        callers decide how to treat e.g. 404. Raises :class:`RetryExhaustedError` otherwise.
        """
        method = method.upper()
        last_status: int | None = None
        last_detail = ""
        for attempt in range(1, self.max_attempts + 1):
            self.bucket.acquire()
            retry_after: float | None = None
            try:
                resp = self._client.request(method, path, params=params, json=json)
            except httpx.TransportError as exc:
                last_status = None
                last_detail = f"{type(exc).__name__}: {exc}"
            else:
                if resp.status_code not in RETRYABLE_STATUSES:
                    return resp
                last_status = resp.status_code
                last_detail = resp.text[:300]
                retry_after = parse_retry_after(resp.headers.get("Retry-After"))

            if attempt == self.max_attempts:
                break
            delay = self._backoff(attempt)
            if retry_after is not None:
                delay = max(delay, retry_after)
            log.warning(
                "%s %s attempt %d/%d failed (status=%s); retrying in %.2fs",
                method,
                path,
                attempt,
                self.max_attempts,
                last_status,
                delay,
            )
            self._sleep(delay)

        raise RetryExhaustedError(method, path, self.max_attempts, last_status, last_detail)

    def get_json(self, path: str, params: Mapping[str, Any] | None = None) -> Any:
        """GET ``path`` and return decoded JSON; non-2xx raises :class:`HttpStatusError`."""
        resp = self.request("GET", path, params=params)
        if not resp.is_success:
            raise HttpStatusError("GET", path, resp.status_code, resp.text)
        return resp.json()

    def paginate(
        self,
        path: str,
        params: Mapping[str, Any] | None,
        items_key: str,
        cursor_key: str = "cursor",
        *,
        max_pages: int | None = None,
    ) -> Iterator[Any]:
        """Yield items from a cursor-paginated GET endpoint.

        The cursor is read from ``response[cursor_key]`` and sent back as the ``cursor_key``
        query parameter. Stops when the cursor is missing/empty or a page has no items.
        Raises :class:`PaginationError` if a cursor repeats (the server would loop forever) or
        if ``items_key`` is absent from a response.
        """
        query: dict[str, Any] = dict(params or {})
        seen: set[str] = set()
        pages = 0
        while True:
            body = self.get_json(path, query)
            pages += 1
            if not isinstance(body, dict) or items_key not in body:
                keys = sorted(body) if isinstance(body, dict) else type(body).__name__
                raise PaginationError(
                    f"GET {path}: response has no {items_key!r} key (got {keys}) on page {pages}"
                )
            items = body[items_key] or []
            yield from items
            cursor = body.get(cursor_key)
            if not items or not cursor:
                return
            if cursor in seen:
                raise PaginationError(
                    f"GET {path}: cursor {cursor!r} repeated on page {pages}; aborting"
                )
            seen.add(cursor)
            if max_pages is not None and pages >= max_pages:
                return
            query[cursor_key] = cursor
