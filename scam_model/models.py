"""The models compared in Phase 9. Each takes a feature matrix whose columns are named by a tuple
of feature names (see features.py); categoricals come first.

- Logistic regression: the baseline you should always try first. Linear in its inputs, so it
  gets smooth transforms (log of account age, log of message length, log of days since a phone
  change) and one-hot categoricals. Fast, explainable (one weight per feature), easy to monitor.
- LightGBM: gradient-boosted trees. Finds thresholds ("account younger than ~30 days") and
  interactions by itself, and handles missing values natively (no phone change = NaN).
- The generator reference: the synthetic generator's own scam probability
  (mock_crm/generate.py) on the same observed inputs. Real projects never have this. It is a
  reference, NOT a ceiling: the generator also draws message length from the label, which its
  probability function doesn't include, so a model using message length can beat it.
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
from scam_model.features import CATEGORICAL, CHANNELS, REGIONS

SEED = 42
N_CAT = len(CATEGORICAL)
LOG = {"account_age_days", "message_length_first", "message_length"}


def _linear_inputs(X: np.ndarray, columns: tuple[str, ...]) -> np.ndarray:
    """Named columns -> categoricals (unchanged) + numeric columns a linear model can use."""
    assert columns[:N_CAT] == CATEGORICAL
    out = [X[:, :N_CAT]]
    for i, name in enumerate(columns[N_CAT:], start=N_CAT):
        col = X[:, i]
        if name == "days_since_phone_change":  # NaN = never changed: flag + log(days)
            changed = ~np.isnan(col)
            out += [changed.astype(float), np.where(changed, np.log1p(np.nan_to_num(col)), 0.0)]
        elif name in LOG:
            out.append(np.log1p(col))
        else:
            out.append(col)
    return np.column_stack(out)


def _n_linear_numeric(columns: tuple[str, ...]) -> int:
    return sum(2 if c == "days_since_phone_change" else 1 for c in columns[N_CAT:])


def _encoder(columns: tuple[str, ...]) -> Pipeline:
    n_num = _n_linear_numeric(columns)
    encode = ColumnTransformer(
        [
            ("cat", OneHotEncoder(handle_unknown="ignore"), list(range(N_CAT))),
            ("num", StandardScaler(), list(range(N_CAT, N_CAT + n_num))),
        ]
    )
    prep = FunctionTransformer(_linear_inputs, kw_args={"columns": columns})
    return make_pipeline(prep, encode)


def logistic(columns: tuple[str, ...], balanced: bool) -> Pipeline:
    clf = LogisticRegression(max_iter=2000, class_weight="balanced" if balanced else None)
    return make_pipeline(_encoder(columns), clf)


def lightgbm(weighted: bool, y_train: np.ndarray) -> LGBMClassifier:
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
        eval_X=(X_valid,),
        eval_y=(y_valid,),
        eval_metric="average_precision",
        categorical_feature=list(range(N_CAT)),
        callbacks=[early_stopping(100, verbose=False), log_evaluation(0)],
    )
    return model


def generator_reference(X: np.ndarray, columns: tuple[str, ...]) -> np.ndarray:
    """The label generator's probability on what we observed (first-seen phone, not true)."""
    idx = {
        c: columns.index(c)
        for c in (
            "channel",
            "region",
            "num_links",
            "contains_payment_request",
            "account_age_days",
            "days_since_phone_change",
        )
    }
    out = np.empty(len(X))
    for i, row in enumerate(X):
        ch, rg = int(row[idx["channel"]]), int(row[idx["region"]])
        days = row[idx["days_since_phone_change"]]
        out[i] = scam_probability(
            CHANNELS[ch] if ch >= 0 else "unknown",  # -1 must not wrap to the last category
            REGIONS[rg] if rg >= 0 else "unknown",
            int(row[idx["num_links"]]),
            int(row[idx["contains_payment_request"]]),
            int(row[idx["account_age_days"]]),
            None if np.isnan(days) else float(days),
        )
    return out


def isolation_forest(
    X_train: np.ndarray, columns: tuple[str, ...], sample: int = 200_000
) -> Pipeline:
    """Fit on (a sample of) train, labels unused. Higher score = more unusual."""
    rng = np.random.default_rng(SEED)
    idx = rng.choice(len(X_train), min(sample, len(X_train)), replace=False)
    model = make_pipeline(_encoder(columns), IsolationForest(n_estimators=200, random_state=SEED))
    model.fit(X_train[idx])
    return model


def anomaly_score(model: Pipeline, X: np.ndarray) -> np.ndarray:
    return -model.score_samples(X)
