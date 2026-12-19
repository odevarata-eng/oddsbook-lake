"""Lake-wide value conventions: fixed-point prices and integer-nanosecond timestamps.

* Prices are int64 in 1/10,000 of a currency unit (column suffix ``_e4``). Decimal strings are
  converted exactly via :class:`decimal.Decimal`; floats are rejected so precision can never be
  lost silently.
* Timestamps are int64 nanoseconds since the Unix epoch, UTC (column suffix ``_ns``).
"""

from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta, tzinfo
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo

PRICE_SCALE = 10_000
"""Number of price units (``_e4``) per whole currency unit."""

CENTS_TO_E4 = PRICE_SCALE // 100

NS_PER_S = 1_000_000_000

LAYERS: tuple[str, ...] = ("raw", "clean", "final", "quarantine")

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_ISO_RE = re.compile(
    r"""^
    (?P<date>\d{4}-\d{2}-\d{2})
    [Tt\ ]
    (?P<time>\d{2}:\d{2}:\d{2})
    (?:[.,](?P<frac>\d+))?
    (?P<tz>[Zz]|[+-]\d{2}(?::?\d{2})?)?
    $""",
    re.VERBOSE,
)

_CLOCK_RE = re.compile(r"^(?P<h>[01]\d|2[0-3]):(?P<m>[0-5]\d)(?::(?P<s>[0-5]\d))?$")


def dollars_str_to_e4(value: str | Decimal) -> int:
    """Convert a decimal amount string (e.g. ``"0.5600"``) to integer 1/10,000 units (``5600``).

    Exact: raises ``ValueError`` if the value is not a finite decimal or is not exactly
    representable at 4 decimal places (e.g. ``"0.00001"``). Floats are rejected with
    ``TypeError`` because they cannot be converted exactly.
    """
    if isinstance(value, bool) or not isinstance(value, str | Decimal):
        raise TypeError(
            f"dollars_str_to_e4 expects str or Decimal, got {type(value).__name__}: {value!r}"
        )
    if isinstance(value, str):
        text = value.strip()
        if not text:
            raise ValueError("dollars_str_to_e4: empty string")
        try:
            dec = Decimal(text)
        except InvalidOperation as exc:
            raise ValueError(f"dollars_str_to_e4: not a decimal number: {value!r}") from exc
    else:
        dec = value
    if not dec.is_finite():
        raise ValueError(f"dollars_str_to_e4: not a finite number: {value!r}")
    scaled = dec.scaleb(4)
    if scaled != scaled.to_integral_value():
        raise ValueError(
            f"dollars_str_to_e4: {value!r} is not exactly representable at 4 decimal places"
        )
    return int(scaled)


def cents_to_e4(cents: int) -> int:
    """Convert integer cents (``56``) to integer 1/10,000 units (``5600``)."""
    if isinstance(cents, bool) or not isinstance(cents, int):
        raise TypeError(f"cents_to_e4 expects int, got {type(cents).__name__}: {cents!r}")
    return cents * CENTS_TO_E4


def iso_to_ns(value: str) -> int:
    """Parse an ISO-8601 timestamp to integer nanoseconds since the epoch, UTC.

    Accepts a trailing ``Z`` or a numeric UTC offset, and fractional seconds of any precision
    (``.5``, ``.53604``, ``.123456789``). Digits beyond nanoseconds must be zero, otherwise
    ``ValueError`` is raised (no silent truncation). A timestamp without any offset is rejected
    because its time zone is ambiguous.
    """
    if not isinstance(value, str):
        raise TypeError(f"iso_to_ns expects str, got {type(value).__name__}: {value!r}")
    m = _ISO_RE.match(value.strip())
    if m is None:
        raise ValueError(f"iso_to_ns: not an ISO-8601 timestamp: {value!r}")
    tz = m["tz"]
    if tz is None:
        raise ValueError(f"iso_to_ns: timestamp has no UTC offset (ambiguous): {value!r}")
    offset = "+00:00" if tz in ("Z", "z") else tz
    try:
        dt = datetime.fromisoformat(f"{m['date']}T{m['time']}{offset}")
    except ValueError as exc:
        raise ValueError(f"iso_to_ns: invalid timestamp {value!r}: {exc}") from exc

    delta = dt - _EPOCH  # exact integer arithmetic, no float round-trip
    whole_s = delta // timedelta(seconds=1)

    frac = m["frac"] or ""
    if len(frac) > 9:
        if frac[9:].strip("0"):
            raise ValueError(f"iso_to_ns: sub-nanosecond precision would be lost: {value!r}")
        frac = frac[:9]
    frac_ns = int(frac.ljust(9, "0")) if frac else 0
    return whole_s * NS_PER_S + frac_ns


def local_to_ns(day: str, clock: str, tz: str | tzinfo) -> int:
    """Wall-clock ``day`` (``YYYY-MM-DD``) + ``clock`` (``HH:MM[:SS]``) in zone ``tz`` -> UTC ns.

    Daylight-saving is resolved by :mod:`zoneinfo` (``fold=0`` for repeated wall times). Exact
    integer arithmetic; raises ``ValueError`` on malformed input.
    """
    if not isinstance(day, str) or not isinstance(clock, str):
        raise TypeError(f"local_to_ns expects strings, got {day!r}, {clock!r}")
    m = _CLOCK_RE.match(clock.strip())
    if m is None:
        raise ValueError(f"local_to_ns: not a HH:MM[:SS] time: {clock!r}")
    zone = ZoneInfo(tz) if isinstance(tz, str) else tz
    try:
        local = datetime.fromisoformat(day.strip()).replace(
            hour=int(m["h"]), minute=int(m["m"]), second=int(m["s"] or 0), tzinfo=zone
        )
    except ValueError as exc:
        raise ValueError(f"local_to_ns: invalid date/time {day!r} {clock!r}: {exc}") from exc
    delta = local.astimezone(UTC) - _EPOCH
    return (delta // timedelta(seconds=1)) * NS_PER_S


def unix_s_to_ns(value: int | float | Decimal) -> int:
    """Convert Unix epoch seconds (int, float or Decimal) to integer nanoseconds.

    Ints are converted exactly. Floats are converted through their shortest decimal repr
    (so ``1.1`` means exactly 1.1 s) and rounded half-even to the nearest nanosecond.
    """
    if isinstance(value, bool):
        raise TypeError(f"unix_s_to_ns expects a number, got bool: {value!r}")
    if isinstance(value, int):
        return value * NS_PER_S
    if isinstance(value, float):
        dec = Decimal(repr(value))
    elif isinstance(value, Decimal):
        dec = value
    else:
        raise TypeError(f"unix_s_to_ns expects int/float/Decimal, got {type(value).__name__}")
    if not dec.is_finite():
        raise ValueError(f"unix_s_to_ns: not a finite number: {value!r}")
    return int(dec.scaleb(9).to_integral_value())
