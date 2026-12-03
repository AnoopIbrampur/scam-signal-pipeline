"""Metrics for a rare-positive problem (~4% scams), and how a threshold gets chosen.

Why not accuracy: predicting "never a scam" scores 96%. Why not lead with ROC-AUC: it rewards
ranking the huge pile of legit records below each other, so it looks great (0.8-0.9) even when
the top of the list, the part a review team actually works through, is mostly false alarms.

PR-AUC (average precision) only cares how pure the flagged list is as you go down it. Its
baseline is the prevalence: a random model scores ~0.04 here, not 0.5.

Operating points the business can act on:
- precision/recall when flagging the top k% (a review queue with fixed capacity)
- recall at a required precision ("at least half the flags must be real scams")
Thresholds are always picked on the VALIDATION slice and then applied, unchanged, to test.
Picking them on test would grade the model on answers it has already seen.
"""

from __future__ import annotations

from collections.abc import Callable

import numpy as np
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score


def pr_auc(y: np.ndarray, score: np.ndarray) -> float:
    return float(average_precision_score(y, score))


def roc_auc(y: np.ndarray, score: np.ndarray) -> float:
    return float(roc_auc_score(y, score))


def threshold_for_top_fraction(score: np.ndarray, fraction: float) -> float:
    """Score above which `fraction` of records fall (picked on validation)."""
    return float(np.quantile(score, 1 - fraction))


def threshold_for_precision(y: np.ndarray, score: np.ndarray, min_precision: float) -> float:
    """Lowest threshold (= most recall) whose precision on THIS data is >= min_precision."""
    precision, _, thresholds = precision_recall_curve(y, score)
    ok = np.where(precision[:-1] >= min_precision)[0]
    if len(ok) == 0:
        return float("inf")  # unreachable: flag nothing
    return float(thresholds[ok[0]])


def at_threshold(y: np.ndarray, score: np.ndarray, threshold: float) -> dict[str, float]:
    flagged = score >= threshold
    tp = int((flagged & (y == 1)).sum())
    return {
        "flagged_share": float(flagged.mean()),
        "precision": tp / flagged.sum() if flagged.sum() else 0.0,
        "recall": tp / (y == 1).sum() if (y == 1).sum() else 0.0,
    }


def paired_bootstrap(
    y: np.ndarray,
    score_a: np.ndarray,
    score_b: np.ndarray,
    metric: Callable[[np.ndarray, np.ndarray], float] = pr_auc,
    n: int = 200,
    seed: int = 0,
) -> tuple[float, float, float]:
    """metric(b) - metric(a) with a 95% interval, resampling test rows. If the interval
    contains 0, the test set can't tell the two models apart."""
    rng = np.random.default_rng(seed)
    diffs = np.empty(n)
    for i in range(n):
        idx = rng.integers(0, len(y), len(y))
        diffs[i] = metric(y[idx], score_b[idx]) - metric(y[idx], score_a[idx])
    point = metric(y, score_b) - metric(y, score_a)
    lo, hi = np.quantile(diffs, [0.025, 0.975])
    return float(point), float(lo), float(hi)
