"""The models compared in Phase 9. Each takes the SAFE feature matrix (see features.py).

- Logistic regression: the baseline you should always try first. Linear in its inputs, so it
  gets smooth transforms (log of account age, log of days since a phone change) and one-hot
  categoricals. Fast, explainable (one weight per feature), easy to monitor.
- LightGBM: gradient-boosted trees. Finds thresholds ("account younger than ~30 days") and
  interactions by itself, handles missing values natively (no phone change = NaN).
- The oracle: the synthetic generator's own scam probability (mock_crm/generate.py) on the same
  observed inputs. Real projects never have this. Here it shows the ceiling, and keeps the
  comparison honest: no model can beat the process that made the labels.
- Isolation Forest: unsupervised anomaly detection. Never sees a label.
"""

from __future__ import annotations

import numpy as np
from lightgbm import LGBMClassifier, early_stopping, log_evaluation
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline, make_pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler

from mock_crm.generate import scam_probability
from scam_model.features import CATEGORICAL, CHANNELS, NUMERIC, REGIONS, SAFE

N_CAT = len(CATEGORICAL)
SEED = 42


def _linear_inputs(X: np.ndarray) -> np.ndarray:
    """SAFE columns -> categoricals (unchanged) + numeric columns a linear model can use."""
    cat = X[:, :N_CAT]
    links, pay, age, days = (X[:, N_CAT + i] for i in range(len(NUMERIC)))
    changed = ~np.isnan(days)
    return np.column_stack(
        [
            cat,
            links,
            pay,
            np.log1p(age),
            changed.astype(float),
            np.where(changed, np.log1p(np.nan_to_num(days)), 0.0),
        ]
    )


def _encoder() -> Pipeline:
    columns = ColumnTransformer(
        [
            ("cat", OneHotEncoder(handle_unknown="ignore"), list(range(N_CAT))),
            ("num", StandardScaler(), list(range(N_CAT, N_CAT + 5))),
        ]
    )
    return make_pipeline(FunctionTransformer(_linear_inputs), columns)


def logistic(balanced: bool) -> Pipeline:
    clf = LogisticRegression(max_iter=2000, class_weight="balanced" if balanced else None)
    return make_pipeline(_encoder(), clf)


def lightgbm(weighted: bool, y_train: np.ndarray, n_features: int) -> LGBMClassifier:
    pos = max(int(y_train.sum()), 1)
    return LGBMClassifier(
        n_estimators=2000,  # upper bound; early stopping on validation picks the real number
        learning_rate=0.05,
        num_leaves=31,
        min_child_samples=100,
        subsample=0.8,
        subsample_freq=1,
        colsample_bytree=0.9,
        scale_pos_weight=(len(y_train) - pos) / pos if weighted else 1.0,
        random_state=SEED,
        verbose=-1,
    )


def fit_lightgbm(
    model: LGBMClassifier,
    X: np.ndarray,
    y: np.ndarray,
    X_valid: np.ndarray,
    y_valid: np.ndarray,
) -> LGBMClassifier:
    model.fit(
        X,
        y,
        eval_set=[(X_valid, y_valid)],
        eval_metric="average_precision",
        categorical_feature=list(range(N_CAT)),
        callbacks=[early_stopping(100, verbose=False), log_evaluation(0)],
    )
    return model


def oracle(X: np.ndarray) -> np.ndarray:
    """The label generator's probability on what we observed (first-seen phone, not true)."""
    out = np.empty(len(X))
    for i, row in enumerate(X):
        channel, region = CHANNELS[int(row[0])], REGIONS[int(row[1])]
        links, pay, age, days = row[N_CAT : N_CAT + 4]
        out[i] = scam_probability(
            channel, region, int(links), int(pay), int(age), None if np.isnan(days) else days
        )
    return out


def isolation_forest(X_train: np.ndarray, sample: int = 200_000) -> Pipeline:
    """Fit on (a sample of) train, labels unused. Higher score = more unusual."""
    rng = np.random.default_rng(SEED)
    idx = rng.choice(len(X_train), min(sample, len(X_train)), replace=False)
    model = make_pipeline(_encoder(), IsolationForest(n_estimators=200, random_state=SEED))
    model.fit(X_train[idx])
    return model


def anomaly_score(model: Pipeline, X: np.ndarray) -> np.ndarray:
    return -model.score_samples(X)


assert SAFE[:N_CAT] == CATEGORICAL  # the column order the code above relies on
