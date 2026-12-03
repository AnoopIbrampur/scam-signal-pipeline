"""Train and compare the scam models on the loaded warehouse. Writes docs/model.md.

    make train-model      (needs `make up` and a loaded warehouse; ~2 minutes)

Reads the main warehouse read-only. Every number in docs/model.md comes from this script.
"""

from __future__ import annotations

import os
import time
from pathlib import Path

import numpy as np

from pipeline import warehouse as wh
from scam_model import features as F
from scam_model import metrics as M
from scam_model import models

DOC = Path(__file__).resolve().parent.parent / "docs" / "model.md"
START, END = "<!-- model:start -->", "<!-- model:end -->"
QUEUE = 0.02  # review-queue capacity: the team can look at 2% of interactions
MIN_PRECISION = 0.5  # or: "at least half of what we flag must be a real scam"


def evaluate(name: str, y_val: np.ndarray, s_val: np.ndarray, y: np.ndarray, s: np.ndarray) -> dict:
    """Test metrics; thresholds come from validation."""
    queue = M.at_threshold(y, s, M.threshold_for_top_fraction(s_val, QUEUE))
    strict = M.at_threshold(y, s, M.threshold_for_precision(y_val, s_val, MIN_PRECISION))
    return {
        "name": name,
        "pr_auc": M.pr_auc(y, s),
        "roc_auc": M.roc_auc(y, s),
        "queue_precision": queue["precision"],
        "queue_recall": queue["recall"],
        "strict_precision": strict["precision"],
        "strict_recall": strict["recall"],
        "mean_score": float(np.mean(s)),
    }


def row(r: dict) -> str:
    return (
        f"| {r.get('tier', '')} | {r['name']} | {r['pr_auc']:.3f} | {r['roc_auc']:.3f} |"
        f" {r['queue_precision']:.2f} /"
        f" {r['queue_recall']:.2f} | {r['strict_precision']:.2f} / {r['strict_recall']:.2f} |"
        f" {r['mean_score']:.3f} |"
    )


def main() -> None:
    t_start = time.time()
    conn = wh.connect(os.getenv("WAREHOUSE_DSN"))
    split = F.make_split(F.timeline_start(conn))
    train, valid, test = (F.load(conn, *w) for w in (split.train, split.valid, split.test))
    for nm, ds, w in (
        ("train", train, split.train),
        ("valid", valid, split.valid),
        ("test", test, split.test),
    ):
        print(
            f"{nm:<5} {w[0]:%Y-%m-%d %H:%M} .. {w[1]:%Y-%m-%d %H:%M}"
            f"  n={len(ds):>8,}  scam rate={ds.prevalence:.2%}"
        )

    ytr, yva, yte = train.y, valid.y, test.y
    results, scores = [], {}

    def X(cols: tuple[str, ...]) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
        return tuple(d.select(cols) for d in (train, valid, test))

    def record(name: str, s_val: np.ndarray, s_test: np.ndarray, tier: str) -> None:
        scores[(tier[0], name)] = s_test
        results.append({**evaluate(name, yva, s_val, yte, s_test), "tier": tier})
        print(row(results[-1]))

    def fit_lr(cols: tuple[str, ...], balanced: bool) -> tuple[np.ndarray, np.ndarray]:
        Xtr, Xva, Xte = X(cols)
        lr = models.logistic(cols, balanced).fit(Xtr, ytr)
        return lr.predict_proba(Xva)[:, 1], lr.predict_proba(Xte)[:, 1]

    def fit_gbm(cols: tuple[str, ...], weighted: bool) -> tuple:
        Xtr, Xva, Xte = X(cols)
        gbm = models.fit_lightgbm(models.lightgbm(weighted, ytr), Xtr, ytr, Xva, yva)
        return gbm, gbm.predict_proba(Xva)[:, 1], gbm.predict_proba(Xte)[:, 1]

    print(
        "\n| features | model | PR-AUC | ROC-AUC | top 2% queue: precision / recall"
        f" | precision>={MIN_PRECISION}: precision / recall | mean score |"
    )
    record(
        "no model (constant)",
        np.full(len(yva), train.prevalence),
        np.full(len(yte), train.prevalence),
        "baseline",
    )

    # Tier 1: only fields no later version ever changes (what Phase 9 had before first_seen).
    record("logistic regression", *fit_lr(F.IMMUTABLE, False), "1. immutable fields only")
    record("LightGBM", *fit_gbm(F.IMMUTABLE, False)[1:], "1. immutable fields only")

    # Tier 2, the real model: + message length AS FIRST SEEN (core.interaction_first_seen).
    tier = "2. + first-contact message length (the real model)"
    for balanced in (False, True):
        record(
            f"logistic regression{' (balanced)' if balanced else ''}",
            *fit_lr(F.SAFE, balanced),
            tier,
        )
    gbm = None
    for weighted in (False, True):
        model, s_val, s_test = fit_gbm(F.SAFE, weighted)
        record(f"LightGBM{' (scale_pos_weight)' if weighted else ''}", s_val, s_test, tier)
        gbm = gbm or model
    Xtr, Xva, Xte = X(F.SAFE)
    iso = models.isolation_forest(Xtr, F.SAFE)
    record(
        "Isolation Forest (no labels)",
        models.anomaly_score(iso, Xva),
        models.anomaly_score(iso, Xte),
        tier,
    )
    record(
        "generator reference (not a ceiling)",
        models.generator_reference(Xva, F.SAFE),
        models.generator_reference(Xte, F.SAFE),
        "reference",
    )

    # Is LightGBM really better than logistic regression? Paired bootstrap on the test rows.
    diff = M.paired_bootstrap(yte, scores[("2", "logistic regression")], scores[("2", "LightGBM")])
    lift = M.paired_bootstrap(yte, scores[("1", "LightGBM")], scores[("2", "LightGBM")])
    print(
        f"\nPR-AUC LightGBM - LR (real model): {diff[0]:+.4f}"
        f" (95% CI {diff[1]:+.4f} .. {diff[2]:+.4f})"
    )
    print(
        f"PR-AUC first-contact length lift: {lift[0]:+.4f}"
        f" (95% CI {lift[1]:+.4f} .. {lift[2]:+.4f})"
    )

    # Tier 3, leakage ablation: CURRENT-STATE columns (as core stores them) instead.
    print("\nTier 3, leakage ablation (LightGBM, NOT achievable when scoring):")
    ablation = []
    for extra in (("message_length",), ("message_length", "reported_by_customer")):
        _, _, s_test = fit_gbm(F.IMMUTABLE + extra, False)
        ap = M.pr_auc(yte, s_test)
        ablation.append((" + ".join(f"{c} (current state)" for c in extra), ap))
        print(f"  immutable + {ablation[-1][0]:<60} PR-AUC {ap:.3f}")

    importance = sorted(
        zip(F.SAFE, gbm.booster_.feature_importance("gain"), strict=True), key=lambda kv: -kv[1]
    )
    write_doc(
        split,
        (train, valid, test),
        results,
        diff,
        lift,
        ablation,
        importance,
        gbm.best_iteration_,
        time.time() - t_start,
    )


def write_doc(split, sets, results, diff, lift, ablation, importance, n_trees, seconds) -> None:  # noqa: ANN001
    train, valid, test = sets
    total = sum(v for _, v in importance)
    lines = [
        START,
        "",
        "Generated by `make train-model` on the loaded warehouse (synthetic data, seed 42). "
        f"Took {seconds:.0f} s.",
        "",
        "| slice | created_at window (UTC) | records | scam rate |",
        "|---|---|---|---|",
    ]
    for nm, ds, w in (
        ("train", train, split.train),
        ("validation", valid, split.valid),
        ("test", test, split.test),
    ):
        lines.append(
            f"| {nm} | {w[0]:%Y-%m-%d %H:%M} .. {w[1]:%Y-%m-%d %H:%M} | {len(ds):,} |"
            f" {ds.prevalence:.2%} |"
        )
    lines += [
        "",
        'Test-set results. Thresholds were chosen on validation. "Top 2% queue" flags the 2% '
        f'highest scores; "precision>={MIN_PRECISION}" uses the lowest threshold that kept'
        f" validation precision at {MIN_PRECISION} or more.",
        "",
        "| features | model | PR-AUC | ROC-AUC | top 2% queue: precision / recall"
        f" | precision>={MIN_PRECISION}: precision / recall | mean score |",
        "|---|---|---|---|---|---|---|",
        *[row(r) for r in results],
        "",
        f"- Test scam rate: {test.prevalence:.2%}. That is the PR-AUC of a model with no skill.",
        f"- PR-AUC, LightGBM minus logistic regression: **{diff[0]:+.4f}** "
        f"(95% paired bootstrap interval {diff[1]:+.4f} .. {diff[2]:+.4f}).",
        f"- PR-AUC gained by adding first-contact message length (LightGBM, tier 2 minus tier 1):"
        f" {lift[0]:+.4f} ({lift[1]:+.4f} .. {lift[2]:+.4f}).",
        f"- LightGBM stopped at {n_trees} trees (early stopping on validation PR-AUC).",
        "",
        "LightGBM feature importance (share of total gain):",
        "",
        "| feature | gain share |",
        "|---|---|",
        *[f"| {k} | {v / total:.1%} |" for k, v in importance],
        "",
        "Tier 3, leakage ablation: LightGBM on the immutable fields plus columns AS THE "
        "CURRENT-STATE TABLE STORES THEM (after later versions). "
        "Not achievable when scoring a new interaction.",
        "",
        "| immutable fields + | PR-AUC |",
        "|---|---|",
        *[f"| {a} | {ap:.3f} |" for a, ap in ablation],
        "",
        END,
    ]
    text = DOC.read_text() if DOC.exists() else "# Scam model results\n\n"
    if START in text:
        text = text[: text.index(START)] + "\n".join(lines) + text[text.index(END) + len(END) :]
    else:
        text = text.rstrip() + "\n\n" + "\n".join(lines) + "\n"
    DOC.write_text(text)
    print(f"\nwrote {DOC}")


if __name__ == "__main__":
    main()
