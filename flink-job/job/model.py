"""Online model (owner: Member C).

One instance per Flink Python worker, not per card. `learn` only sees labels that have
arrived on labels.v1, which arrive LABEL_DELAY_DAYS after the transaction.
"""

from __future__ import annotations

import collections
import math
from typing import Any

from river import compose, linear_model, optim, preprocessing

from contracts import Label, Transaction, parse_iso

MODEL_VERSION = "river-lr-1"

# Bounded buffer to retain features until delayed labels arrive
BUFFER_CAPACITY = 50_000


def _build_model() -> Any:
    features_transformer = (
        compose.SelectType(str) | preprocessing.OneHotEncoder()  # type: ignore[no-untyped-call]
    ) + (compose.SelectType(float, int) | preprocessing.StandardScaler())
    return features_transformer | linear_model.LogisticRegression(
        optimizer=optim.SGD(0.05),
        intercept_init=-4.0,
        l2=1e-4,
    )


class OnlineFraudModel:
    def __init__(self, capacity: int = BUFFER_CAPACITY) -> None:
        self.capacity = capacity
        self.model = _build_model()
        # FIFO buffer: transaction_id -> dict[str, Any]
        self.pending_features: collections.OrderedDict[str, dict[str, Any]] = collections.OrderedDict()

    def extract_features(self, txn: Transaction) -> dict[str, Any]:
        dt = parse_iso(txn.event_time)
        try:
            amt = float(txn.amount)
        except ValueError:
            amt = 0.0
        return {
            "amount_log": math.log1p(max(0.0, amt)),
            "hour": dt.hour,
            "day_of_week": dt.weekday(),
            "category": txn.category,
            "is_online": 1.0 if txn.channel == "online" else 0.0,
            "lat": txn.lat,
            "lon": txn.lon,
        }

    def score(self, txn: Transaction) -> float:
        features = self.extract_features(txn)
        # Store for future delayed label
        self.pending_features[txn.transaction_id] = features
        if len(self.pending_features) > self.capacity:
            self.pending_features.popitem(last=False)  # pop oldest

        proba = self.model.predict_proba_one(features)
        return float(proba.get(True, 0.0))

    def learn(self, label: Label) -> None:
        # Retrieve buffered features for this transaction
        features = self.pending_features.pop(label.transaction_id, None)
        if features is not None:
            self.model.learn_one(features, label.is_fraud)


# Lazy worker model instance
_WORKER_MODEL: OnlineFraudModel | None = None


def get_model() -> OnlineFraudModel:
    """Access the worker model (useful for unit testing and state inspection)."""
    global _WORKER_MODEL
    if _WORKER_MODEL is None:
        _WORKER_MODEL = OnlineFraudModel()
    return _WORKER_MODEL


def score(txn: Transaction) -> float:
    return get_model().score(txn)


def learn(label: Label) -> None:
    get_model().learn(label)


def reset_model() -> None:
    """Reset worker model state (primarily for test isolation)."""
    global _WORKER_MODEL
    _WORKER_MODEL = None
