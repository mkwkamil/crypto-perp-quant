"""Dependency-free inferential statistics used by the research modules (no SciPy required)."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Optional, Sequence


def _betacf(a: float, b: float, x: float, max_iter: int = 300, eps: float = 3e-14) -> float:
    """Continued fraction for the regularized incomplete beta function (Lentz's method)."""
    tiny = 1e-300
    qab, qap, qam = a + b, a + 1.0, a - 1.0
    c, d = 1.0, 1.0 - qab * x / qap
    d = 1.0 / (d if abs(d) > tiny else tiny)
    h = d
    for m in range(1, max_iter + 1):
        m2 = 2 * m
        aa = m * (b - m) * x / ((qam + m2) * (a + m2))
        d = 1.0 + aa * d
        d = 1.0 / (d if abs(d) > tiny else tiny)
        c = 1.0 + aa / c
        c = c if abs(c) > tiny else tiny
        h *= d * c
        aa = -(a + m) * (qab + m) * x / ((a + m2) * (qap + m2))
        d = 1.0 + aa * d
        d = 1.0 / (d if abs(d) > tiny else tiny)
        c = 1.0 + aa / c
        c = c if abs(c) > tiny else tiny
        delta = d * c
        h *= delta
        if abs(delta - 1.0) < eps:
            break
    return h


def regularized_beta(a: float, b: float, x: float) -> float:
    if x <= 0.0:
        return 0.0
    if x >= 1.0:
        return 1.0
    log_front = math.lgamma(a + b) - math.lgamma(a) - math.lgamma(b) + a * math.log(x) + b * math.log1p(-x)
    front = math.exp(log_front)
    if x < (a + 1.0) / (a + b + 2.0):
        return front * _betacf(a, b, x) / a
    return 1.0 - front * _betacf(b, a, 1.0 - x) / b


def student_t_two_sided_p(t_stat: float, dof: float) -> float:
    if not math.isfinite(t_stat) or dof <= 0:
        return float("nan")
    return regularized_beta(dof / 2.0, 0.5, dof / (dof + t_stat * t_stat))


def sign_test_p(successes: int, n: int) -> float:
    """Exact two-sided binomial test against p = 0.5."""
    if n <= 0:
        return float("nan")
    k = min(successes, n - successes)
    tail = sum(math.comb(n, i) for i in range(0, k + 1)) / 2.0**n
    return min(1.0, 2.0 * tail)


@dataclass(frozen=True)
class MeanTest:
    n: int
    mean: float
    median: float
    std: float
    t_stat: float
    p_value: float
    hit_rate: float
    sign_p: float


def mean_test(values: Sequence[Optional[float]]) -> MeanTest:
    """One-sample t-test of the mean against zero plus an exact sign test (robust to fat tails)."""
    xs = sorted(float(v) for v in values if v is not None and math.isfinite(v))
    n = len(xs)
    if n == 0:
        nan = float("nan")
        return MeanTest(0, nan, nan, nan, nan, nan, nan, nan)
    mean = sum(xs) / n
    median = xs[n // 2] if n % 2 else 0.5 * (xs[n // 2 - 1] + xs[n // 2])
    std = math.sqrt(sum((x - mean) ** 2 for x in xs) / (n - 1)) if n > 1 else float("nan")
    if n > 1 and std > 0:
        t_stat = mean / (std / math.sqrt(n))
        p_value = student_t_two_sided_p(t_stat, n - 1)
    else:
        t_stat, p_value = float("nan"), float("nan")
    positives = sum(1 for x in xs if x > 0)
    non_zero = sum(1 for x in xs if x != 0)
    return MeanTest(
        n=n,
        mean=mean,
        median=median,
        std=std,
        t_stat=t_stat,
        p_value=p_value,
        hit_rate=positives / non_zero if non_zero else float("nan"),
        sign_p=sign_test_p(positives, non_zero),
    )
