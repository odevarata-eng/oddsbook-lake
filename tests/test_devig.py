import math
import warnings

import numpy as np
import polars as pl
import pytest

from oddsbook.devig import (
    american_to_implied,
    devig_moneylines,
    devig_multiplicative,
    devig_power,
    devig_shin,
    overround,
)

METHODS = [devig_multiplicative, devig_power, devig_shin]


def test_american_to_implied_known_answers():
    p = american_to_implied([-150, 130, -110, 100, -100])
    np.testing.assert_allclose(p, [0.6, 100 / 230, 110 / 210, 0.5, 0.5])
    assert round(float(p[0]), 4) == 0.6000
    assert round(float(p[1]), 4) == 0.4348


def test_overround_and_multiplicative_known_answer():
    ph, pa = american_to_implied(-150), american_to_implied(130)
    assert round(float(overround(ph, pa)), 4) == 1.0348
    h, a = devig_multiplicative(ph, pa)
    assert (round(float(h), 4), round(float(a), 4)) == (0.5798, 0.4202)


@pytest.mark.parametrize("fn", METHODS)
def test_even_book_is_half_half(fn):
    p = american_to_implied([-110, -110])
    h, a = fn(p[0], p[1])
    assert float(h) == pytest.approx(0.5, abs=1e-12)
    assert float(a) == pytest.approx(0.5, abs=1e-12)


@pytest.mark.parametrize("fn", [devig_power, devig_shin])
def test_power_and_shin_favour_the_favourite(fn):
    home = np.array([-150, -300, 250, -110, -1000, 120])
    away = np.array([130, 240, -310, -110, 650, -140])
    ph, pa = american_to_implied(home), american_to_implied(away)
    h, a = fn(ph, pa)
    np.testing.assert_allclose(h + a, 1.0, atol=1e-9)
    mh, ma = devig_multiplicative(ph, pa)
    fav_home = ph > pa
    fav_away = pa > ph
    assert np.all(h[fav_home] > mh[fav_home])
    assert np.all(a[fav_away] > ma[fav_away])
    tie = ph == pa  # -110/-110: no favourite, all methods agree
    np.testing.assert_allclose(h[tie], mh[tie], atol=1e-12)


def _random_book(rng, n):
    """Realistic NFL moneylines: favourite -105..-1200, dog priced with a 2-6% margin."""
    p_fav = rng.uniform(0.51, 0.92, n)
    booksum = rng.uniform(1.02, 1.06, n)
    p_dog = booksum - p_fav

    def to_american(p):
        return np.where(p >= 0.5, -100 * p / (1 - p), 100 * (1 - p) / p).round()

    fav, dog = to_american(p_fav), to_american(p_dog)
    swap = rng.random(n) < 0.5
    return np.where(swap, dog, fav), np.where(swap, fav, dog)


def _ref_power(ph, pa):
    lo, hi = 0.0, 50.0
    for _ in range(300):
        k = (lo + hi) / 2
        if ph**k + pa**k > 1:
            lo = k
        else:
            hi = k
    h, a = ph**k, pa**k
    return h / (h + a), a / (h + a)


def _ref_shin(ph, pa):
    b = ph + pa

    def probs(z):
        return [(math.sqrt(z * z + 4 * (1 - z) * p * p / b) - z) / (2 * (1 - z)) for p in (ph, pa)]

    lo, hi = -0.99, 0.99
    for _ in range(300):
        z = (lo + hi) / 2
        if sum(probs(z)) > 1:
            lo = z
        else:
            hi = z
    h, a = probs(z)
    return h / (h + a), a / (h + a)


REFERENCE = {
    devig_multiplicative: lambda ph, pa: (ph / (ph + pa), pa / (ph + pa)),
    devig_power: _ref_power,
    devig_shin: _ref_shin,
}


@pytest.mark.parametrize("fn", METHODS)
def test_vectorized_matches_per_row_reference(fn):
    rng = np.random.default_rng(20261219)
    home, away = _random_book(rng, 200)
    ph, pa = american_to_implied(home), american_to_implied(away)
    h, a = fn(ph, pa)
    ref = np.array([REFERENCE[fn](float(x), float(y)) for x, y in zip(ph, pa, strict=True)])
    np.testing.assert_allclose(h, ref[:, 0], rtol=0, atol=1e-12)
    np.testing.assert_allclose(a, ref[:, 1], rtol=0, atol=1e-12)
    np.testing.assert_allclose(h + a, 1.0, atol=1e-9)


@pytest.mark.parametrize("fn", METHODS)
def test_nan_handling(fn):
    home = [-150, np.nan, None, -150, 50]  # 50: not valid American odds
    away = [130, 130, 130, np.nan, 130]
    with warnings.catch_warnings():
        warnings.simplefilter("error")  # no RuntimeWarnings either
        ph, pa = american_to_implied(home), american_to_implied(away)
        h, a = fn(ph, pa)
    assert np.isfinite(h[0]) and np.isfinite(a[0])
    assert np.isnan(h[1:]).all() and np.isnan(a[1:]).all()


def test_polars_nullable_moneylines():
    games = pl.DataFrame(
        {"home_moneyline": [-150, None], "away_moneyline": [130, 120]},
        schema={"home_moneyline": pl.Int32, "away_moneyline": pl.Int32},
    )
    h, a = devig_moneylines(
        games["home_moneyline"].to_numpy(), games["away_moneyline"].to_numpy(), "shin"
    )
    assert np.isfinite(h[0]) and np.isnan(h[1]) and np.isnan(a[1])


def test_scalar_inputs_return_0d_arrays():
    h, a = devig_multiplicative(0.6, 100 / 230)
    assert h.shape == () and float(h) == pytest.approx(0.6 / (0.6 + 100 / 230))
