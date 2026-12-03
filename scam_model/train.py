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
        f"| {r['name']} | {r['pr_auc']:.3f} | {r['roc_auc']:.3f} | {r['queue_precision']:.2f} /"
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

    Xtr, Xva, Xte = (d.select(F.SAFE) for d in (train, valid, test))
    ytr, yva, yte = train.y, valid.y, test.y
    results, scores = [], {}

    def record(name: str, s_val: np.ndarray, s_test: np.ndarray) -> None:
        scores[name] = s_test
        results.append(evaluate(name, yva, s_val, yte, s_test))
        print(row(results[-1]))

    print(
        "\n| model | PR-AUC | ROC-AUC | top 2% queue: precision / recall"
        " | precision>=0.5: precision / recall | mean score |"
    )
    base = np.full(len(yte), train.prevalence)
    record("no model (constant)", np.full(len(yva), train.prevalence), base)
    for balanced in (False, True):
        lr = models.logistic(balanced).fit(Xtr, ytr)
        record(
            f"logistic regression{' (balanced)' if balanced else ''}",
            lr.predict_proba(Xva)[:, 1],
            lr.predict_proba(Xte)[:, 1],
        )
    trees = {}
    for weighted in (False, True):
        gbm = models.fit_lightgbm(models.lightgbm(weighted, ytr, Xtr.shape[1]), Xtr, ytr, Xva, yva)
        name = f"LightGBM{' (scale_pos_weight)' if weighted else ''}"
        trees[name] = gbm
        record(name, gbm.predict_proba(Xva)[:, 1], gbm.predict_proba(Xte)[:, 1])
    iso = models.isolation_forest(Xtr)
    record(
        "Isolation Forest (no labels)",
        models.anomaly_score(iso, Xva),
        models.anomaly_score(iso, Xte),
    )
    record("oracle: the label generator itself", models.oracle(Xva), models.oracle(Xte))

    # Is the best model really better than the baseline? Paired bootstrap on the test rows.
    diff = M.paired_bootstrap(yte, scores["logistic regression"], scores["LightGBM"])
    gap = M.paired_bootstrap(yte, scores["LightGBM"], scores["oracle: the label generator itself"])
    print(f"\nPR-AUC LightGBM - LR: {diff[0]:+.4f} (95% CI {diff[1]:+.4f} .. {diff[2]:+.4f})")
    print(f"PR-AUC oracle - LightGBM: {gap[0]:+.4f} (95% CI {gap[1]:+.4f} .. {gap[2]:+.4f})")

    # Leakage ablation: what the "after first contact" columns would do to the scores.
    print("\nLeakage ablation (LightGBM, NOT a usable model):")
    ablation = []
    for extra in (("message_length",), ("reported_by_customer",), F.LEAKY):
        cols = F.SAFE + extra
        Xa, Xav, Xat = (d.select(cols) for d in (train, valid, test))
        gbm = models.fit_lightgbm(models.lightgbm(False, ytr, len(cols)), Xa, ytr, Xav, yva)
        ap = M.pr_auc(yte, gbm.predict_proba(Xat)[:, 1])
        ablation.append((" + ".join(extra), ap))
        print(f"  + {' + '.join(extra):<38} PR-AUC {ap:.3f}")

    gbm = trees["LightGBM"]
    importance = sorted(
        zip(F.SAFE, gbm.booster_.feature_importance("gain"), strict=True), key=lambda kv: -kv[1]
    )
    write_doc(
        split,
        (train, valid, test),
        results,
        diff,
        gap,
        ablation,
        importance,
        gbm.best_iteration_,
        time.time() - t_start,
    )


def write_doc(split, sets, results, diff, gap, ablation, importance, n_trees, seconds) -> None:  # noqa: ANN001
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
        'highest scores; "precision>=0.5" uses the lowest threshold that kept validation '
        "precision at 0.5 or more.",
        "",
        "| model | PR-AUC | ROC-AUC | top 2% queue: precision / recall"
        " | precision>=0.5: precision / recall | mean score |",
        "|---|---|---|---|---|---|",
        *[row(r) for r in results],
        "",
        f"- Test scam rate: {test.prevalence:.2%}. That is the PR-AUC of a model with no skill.",
        f"- PR-AUC, LightGBM minus logistic regression: **{diff[0]:+.4f}** "
        f"(95% paired bootstrap interval {diff[1]:+.4f} .. {diff[2]:+.4f}).",
        f"- PR-AUC, oracle minus LightGBM: {gap[0]:+.4f} ({gap[1]:+.4f} .. {gap[2]:+.4f}).",
        f"- LightGBM stopped at {n_trees} trees (early stopping on validation PR-AUC).",
        "",
        "LightGBM feature importance (share of total gain):",
        "",
        "| feature | gain share |",
        "|---|---|",
        *[f"| {k} | {v / total:.1%} |" for k, v in importance],
        "",
        "Leakage ablation: LightGBM with columns that change AFTER first contact added back. "
        "These scores are not achievable when scoring a new interaction.",
        "",
        "| added column(s) | PR-AUC |",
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
