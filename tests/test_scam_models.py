"""Smoke tests on small synthetic matrices: the model wrappers train, score and behave."""

import numpy as np

from scam_model import features as F
from scam_model import metrics as M
from scam_model import models


def fake(n: int, seed: int) -> tuple[np.ndarray, np.ndarray]:
    """SAFE-shaped rows where short messages with payment requests are the scams."""
    rng = np.random.default_rng(seed)
    X = np.column_stack(
        [
            rng.integers(0, 4, n),
            rng.integers(0, 7, n),
            rng.integers(0, 24, n),
            rng.integers(0, 7, n),
            rng.integers(0, 5, n),
            rng.integers(0, 2, n),
            rng.integers(0, 2000, n),
            np.where(rng.random(n) < 0.05, rng.random(n) * 30, np.nan),
            rng.integers(40, 3000, n),
        ]
    ).astype(float)
    logit = -4 + 2.5 * X[:, 5] + 2.0 * (X[:, 8] < 400)
    y = (rng.random(n) < 1 / (1 + np.exp(-logit))).astype(int)
    return X, y


def test_both_models_learn_the_signal_and_lightgbm_finds_the_threshold():
    Xtr, ytr = fake(6000, 1)
    Xva, yva = fake(2000, 2)
    Xte, yte = fake(2000, 3)
    lr = models.logistic(F.SAFE, balanced=False).fit(Xtr, ytr)
    gbm = models.fit_lightgbm(models.lightgbm(False, ytr), Xtr, ytr, Xva, yva)
    ap_lr = M.pr_auc(yte, lr.predict_proba(Xte)[:, 1])
    ap_gbm = M.pr_auc(yte, gbm.predict_proba(Xte)[:, 1])
    assert ap_lr > 3 * yte.mean() and ap_gbm > 3 * yte.mean()
    assert ap_gbm > ap_lr  # a step at length 400 is a threshold: trees' home ground


def test_balanced_weights_inflate_scores_but_keep_the_ranking_close():
    X, y = fake(6000, 4)
    plain = models.logistic(F.SAFE, balanced=False).fit(X, y).predict_proba(X)[:, 1]
    weighted = models.logistic(F.SAFE, balanced=True).fit(X, y).predict_proba(X)[:, 1]
    assert weighted.mean() > 3 * plain.mean()  # no longer calibrated probabilities
    assert abs(M.pr_auc(y, weighted) - M.pr_auc(y, plain)) < 0.05


def test_isolation_forest_scores_without_labels():
    X, _ = fake(3000, 5)
    iso = models.isolation_forest(X, F.SAFE, sample=1000)
    assert models.anomaly_score(iso, X).shape == (3000,)


def test_generator_reference_never_wraps_an_unknown_code_to_a_real_category():
    X, _ = fake(2, 6)
    X[:, 0] = [-1, 3]  # unknown channel vs the last real one ("sms", which carries extra risk)
    X[:, [1, 4, 5, 6]] = [0, 0, 0, 1000]
    X[:, 7] = np.nan
    unknown, sms = models.generator_reference(X, F.SAFE)
    assert unknown < sms  # -1 did not silently become "sms"
