from decimal import Decimal

import pytest

from lakekit.conventions import (
    LAYERS,
    PRICE_SCALE,
    cents_to_e4,
    dollars_str_to_e4,
    iso_to_ns,
    unix_s_to_ns,
)


def test_constants():
    assert PRICE_SCALE == 10_000
    assert LAYERS == ("raw", "clean", "final", "quarantine")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("0.0050", 50),
        ("0.5600", 5600),
        ("0.9900", 9900),
        ("0.0001", 1),
        ("1.0000", 10_000),
        ("0", 0),
        ("0.56", 5600),
        ("  0.5600 ", 5600),
        ("-0.0100", -100),
        ("12.3400", 123_400),
    ],
)
def test_dollars_str_to_e4(text, expected):
    result = dollars_str_to_e4(text)
    assert result == expected
    assert type(result) is int


def test_dollars_accepts_decimal():
    assert dollars_str_to_e4(Decimal("0.4200")) == 4200


@pytest.mark.parametrize("text", ["0.00001", "0.56001", "1e-5"])
def test_dollars_not_representable_raises(text):
    with pytest.raises(ValueError, match="not exactly representable"):
        dollars_str_to_e4(text)


@pytest.mark.parametrize("text", ["", "abc", "NaN", "Infinity", "0.5.6"])
def test_dollars_garbage_raises(text):
    with pytest.raises(ValueError):
        dollars_str_to_e4(text)


@pytest.mark.parametrize("value", [0.56, 1, None, True])
def test_dollars_rejects_non_strings(value):
    with pytest.raises(TypeError):
        dollars_str_to_e4(value)


def test_cents_to_e4():
    assert cents_to_e4(99) == 9900
    assert cents_to_e4(56) == 5600
    assert cents_to_e4(0) == 0
    with pytest.raises(TypeError):
        cents_to_e4(56.0)
    with pytest.raises(TypeError):
        cents_to_e4(True)


def test_iso_to_ns_fractional_five_digits():
    # 2026-09-10T03:28:38Z == 1789010918 s since epoch
    assert iso_to_ns("2026-09-10T03:28:38.53604Z") == 1_789_010_918_536_040_000


def test_iso_to_ns_whole_second():
    assert iso_to_ns("2026-09-10T03:28:38Z") == 1_789_010_918_000_000_000
    assert iso_to_ns("1970-01-01T00:00:00Z") == 0


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-09-10T03:28:38.5Z", 1_789_010_918_500_000_000),
        ("2026-09-10T03:28:38.123456Z", 1_789_010_918_123_456_000),
        ("2026-09-10T03:28:38.123456789Z", 1_789_010_918_123_456_789),
        ("2026-09-10T03:28:38.1234567890Z", 1_789_010_918_123_456_789),
        ("2026-09-10T03:28:38+00:00", 1_789_010_918_000_000_000),
        ("2026-09-09T23:28:38-04:00", 1_789_010_918_000_000_000),
        ("1969-12-31T23:59:59.5Z", -500_000_000),
    ],
)
def test_iso_to_ns_variants(text, expected):
    assert iso_to_ns(text) == expected


@pytest.mark.parametrize(
    "text",
    [
        "2026-09-10T03:28:38",  # no offset -> ambiguous
        "2026-09-10T03:28:38.1234567891Z",  # sub-ns digits would be lost
        "2026-13-10T03:28:38Z",
        "not a timestamp",
    ],
)
def test_iso_to_ns_rejects(text):
    with pytest.raises(ValueError):
        iso_to_ns(text)


def test_unix_s_to_ns():
    assert unix_s_to_ns(1_789_010_918) == 1_789_010_918_000_000_000
    assert unix_s_to_ns(1.5) == 1_500_000_000
    assert unix_s_to_ns(1_789_010_918.25) == 1_789_010_918_250_000_000
    assert unix_s_to_ns(Decimal("0.000000001")) == 1
    assert type(unix_s_to_ns(1.5)) is int
    with pytest.raises(ValueError):
        unix_s_to_ns(float("nan"))
    with pytest.raises(TypeError):
        unix_s_to_ns("1")


def test_local_to_ns_handles_dst():
    from lakekit.conventions import local_to_ns

    ny = "America/New_York"
    assert local_to_ns("2026-09-09", "20:20", ny) == iso_to_ns("2026-09-10T00:20:00Z")
    assert local_to_ns("2026-11-08", "13:00", ny) == iso_to_ns("2026-11-08T18:00:00Z")
    assert local_to_ns("2026-11-08", "13:00:05", "UTC") == iso_to_ns("2026-11-08T13:00:05Z")
    for bad in ("25:00", "1:00", "13:60", ""):
        with pytest.raises(ValueError):
            local_to_ns("2026-11-08", bad, ny)
    with pytest.raises(ValueError):
        local_to_ns("2026-02-30", "13:00", ny)
