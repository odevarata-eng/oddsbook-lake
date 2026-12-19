"""Bookmaker moneylines -> fair (de-vigged) win probabilities. Vectorized NumPy.

Every function takes array-likes (one element per game; Python scalars work too) and returns
``float64`` arrays. Invalid input (NaN/null odds, ``|odds| < 100``, a non-finite or
non-positive implied probability) propagates to NaN in the output; nothing raises and nothing
warns. There are no per-game Python loops: the solvers run a fixed number of vectorized
bisection steps over the whole array at once.

Notation: ``pi_h, pi_a`` are the raw implied probabilities of the two outcomes, ``B = pi_h +
pi_a`` is the booksum (``B - 1`` is the overround/vig), ``p_h, p_a`` the fair probabilities,
which always satisfy ``p_h + p_a = 1``.

Methods (each returns ``(p_home, p_away)``):

* multiplicative - ``p_i = pi_i / B``. Margin removed proportionally. Industry default.
* power - ``p_i = pi_i ** k`` with ``k`` solving ``pi_h**k + pi_a**k = 1``. ``k > 1`` when
  ``B > 1``, which shrinks the longshot relatively more than the favourite (models the
  favourite-longshot bias).
* Shin (1993) - assumes a fraction ``z`` of insider money. Fair probabilities are
  ``p_i = (sqrt(z**2 + 4 (1 - z) pi_i**2 / B) - z) / (2 (1 - z))`` with ``z`` solving
  ``p_h + p_a = 1``. ``z = 0`` iff ``B = 1``; ``z > 0`` when ``B > 1``.
"""

from __future__ import annotations

from typing import Any

import numpy as np
from numpy.typing import NDArray

FloatArray = NDArray[np.float64]

BISECTION_STEPS = 200
"""Halvings per solver. Each step is one vectorized pass; 200 steps take any bracket used here
below float64 resolution, so the result is exact to machine precision."""


def _arr(x: Any) -> FloatArray:
    """Array-like -> float64 ndarray; ``None`` (e.g. a null in a list) becomes NaN."""
    return np.asarray(x, dtype=np.float64)


def american_to_implied(odds: Any) -> FloatArray:
    """American odds -> implied probability (vig still included).

    ``o < 0``: ``-o / (-o + 100)`` (e.g. -150 -> 0.6); ``o > 0``: ``100 / (o + 100)``
    (e.g. +130 -> 0.4348). ``|o| < 100`` is not valid American odds -> NaN; NaN -> NaN.
    """
    o = _arr(odds)
    out = np.full(o.shape, np.nan)
    neg = o <= -100
    pos = o >= 100
    out[neg] = -o[neg] / (-o[neg] + 100.0)
    out[pos] = 100.0 / (o[pos] + 100.0)
    return out


def overround(p_home: Any, p_away: Any) -> FloatArray:
    """Booksum ``B = pi_h + pi_a`` (1.0348 for -150/+130)."""
    return _arr(p_home) + _arr(p_away)


def _valid(ph: FloatArray, pa: FloatArray) -> NDArray[np.bool_]:
    return np.isfinite(ph) & np.isfinite(pa) & (ph > 0) & (pa > 0) & (ph < 1) & (pa < 1)


def _prep(p_home: Any, p_away: Any) -> tuple[FloatArray, FloatArray, NDArray[np.bool_]]:
    ph, pa = np.broadcast_arrays(_arr(p_home), _arr(p_away))
    ok = _valid(ph, pa)
    # Solvers run on a harmless placeholder where input is invalid; masked to NaN at the end.
    return np.where(ok, ph, 0.5), np.where(ok, pa, 0.5), ok


def _bisect(f: Any, lo: FloatArray, hi: FloatArray) -> FloatArray:
    """Root of a *decreasing* vectorized ``f`` in ``[lo, hi]`` (``f(lo) >= 0 >= f(hi)``)."""
    lo, hi = lo.copy(), hi.copy()
    for _ in range(BISECTION_STEPS):
        mid = 0.5 * (lo + hi)
        pos = f(mid) > 0
        lo = np.where(pos, mid, lo)
        hi = np.where(pos, hi, mid)
    return 0.5 * (lo + hi)


def devig_multiplicative(p_home: Any, p_away: Any) -> tuple[FloatArray, FloatArray]:
    """``p_i = pi_i / (pi_h + pi_a)``."""
    ph, pa, ok = _prep(p_home, p_away)
    b = ph + pa
    return np.where(ok, ph / b, np.nan), np.where(ok, pa / b, np.nan)


def devig_power(p_home: Any, p_away: Any) -> tuple[FloatArray, FloatArray]:
    """``p_i = pi_i ** k``, ``k`` solving ``pi_h**k + pi_a**k = 1`` (vectorized bisection).

    ``g(k) = pi_h**k + pi_a**k - 1`` is strictly decreasing for ``0 < pi_i < 1``, with
    ``g(0) = 1 > 0``; the upper bracket starts at 2 and doubles (vectorized) until ``g < 0``.
    """
    ph, pa, ok = _prep(p_home, p_away)
    lph, lpa = np.log(ph), np.log(pa)

    def g(k: FloatArray) -> FloatArray:
        return np.exp(k * lph) + np.exp(k * lpa) - 1.0

    hi = np.full(ph.shape, 2.0)
    for _ in range(64):  # doubling; any realistic booksum needs 0-3 doublings
        need = g(hi) > 0
        if not need.any():
            break
        hi = np.where(need, hi * 2.0, hi)
    k = _bisect(g, np.zeros(ph.shape), hi)
    h, a = np.exp(k * lph), np.exp(k * lpa)
    # Solve error is ~1e-16; renormalise so rows sum to 1 to the last bit regardless.
    s = h + a
    return np.where(ok, h / s, np.nan), np.where(ok, a / s, np.nan)


def _shin_probs(z: FloatArray, ph: FloatArray, pa: FloatArray) -> tuple[FloatArray, FloatArray]:
    b = ph + pa
    den = 2.0 * (1.0 - z)

    def one(p: FloatArray) -> FloatArray:
        return (np.sqrt(z * z + 4.0 * (1.0 - z) * p * p / b) - z) / den

    return one(ph), one(pa)


def devig_shin(p_home: Any, p_away: Any) -> tuple[FloatArray, FloatArray]:
    """Shin (1993): ``p_i = (sqrt(z^2 + 4(1-z) pi_i^2 / B) - z) / (2(1-z))``.

    ``z`` (insider share) solves ``p_h(z) + p_a(z) = 1`` by vectorized bisection on
    ``[-0.99, 0.99]``; the sum is strictly decreasing in ``z`` there and equals ``sqrt(B)``
    at ``z = 0``, so ``z > 0`` iff the book has a margin (``z < 0`` handles an under-round
    book instead of failing). Rows are renormalised to sum to exactly 1.
    """
    ph, pa, ok = _prep(p_home, p_away)

    def f(z: FloatArray) -> FloatArray:
        h, a = _shin_probs(z, ph, pa)
        return h + a - 1.0

    z = _bisect(f, np.full(ph.shape, -0.99), np.full(ph.shape, 0.99))
    h, a = _shin_probs(z, ph, pa)
    s = h + a
    return np.where(ok, h / s, np.nan), np.where(ok, a / s, np.nan)


METHODS = {
    "multiplicative": devig_multiplicative,
    "power": devig_power,
    "shin": devig_shin,
}
HEADLINE_METHOD = "multiplicative"


def devig_moneylines(
    home_odds: Any, away_odds: Any, method: str = HEADLINE_METHOD
) -> tuple[FloatArray, FloatArray]:
    """American home/away moneylines -> fair ``(p_home, p_away)`` using ``method``."""
    return METHODS[method](american_to_implied(home_odds), american_to_implied(away_odds))
