import numpy as np
import pytest

from scam_model import metrics as M

Y = np.array([1, 1, 0, 0, 0, 0, 0, 0, 0, 1])
PERFECT = np.array([0.9, 0.8, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.1, 0.7])


def test_perfect_ranking_has_pr_auc_one_and_random_is_near_prevalence():
    assert M.pr_auc(Y, PERFECT) == 1.0
    rng = np.random.default_rng(1)
    y = (rng.random(20_000) < 0.04).astype(int)
    assert M.pr_auc(y, rng.random(20_000)) == pytest.approx(0.04, abs=0.01)
    assert M.roc_auc(y, rng.random(20_000)) == pytest.approx(0.5, abs=0.03)


def test_at_threshold_counts():
    out = M.at_threshold(Y, PERFECT, 0.75)
    assert out == {"flagged_share": 0.2, "precision": 1.0, "recall": pytest.approx(2 / 3)}
    assert M.at_threshold(Y, PERFECT, 2.0)["precision"] == 0.0  # flags nothing, no crash


def test_threshold_for_top_fraction_flags_that_share():
    score = np.arange(1000) / 1000
    t = M.threshold_for_top_fraction(score, 0.05)
    assert (score >= t).mean() == pytest.approx(0.05, abs=0.002)


def test_threshold_for_precision_maximises_recall_subject_to_precision():
    y = np.array([1, 0, 1, 0, 0, 1])
    s = np.array([0.9, 0.8, 0.7, 0.6, 0.5, 0.4])
    t = M.threshold_for_precision(y, s, 0.6)
    assert t == 0.7  # top 3: precision 2/3; going lower drops below 0.6
    assert M.threshold_for_precision(y, s, 1.01) == float("inf")


def test_paired_bootstrap_sees_no_difference_between_identical_models():
    point, lo, hi = M.paired_bootstrap(Y, PERFECT, PERFECT, n=50)
    assert point == 0 and lo == 0 and hi == 0
