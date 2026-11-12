"""Online model (owner: Member C).

One instance per Flink Python worker, not per card. `learn` only sees labels that have
arrived on labels.v1, which arrive LABEL_DELAY_DAYS after the transaction.
"""

from __future__ import annotations

import collections
import math
from typing import Any

from contracts import Label, Transaction, parse_iso

MODEL_VERSION = "sgd-lr-1"

# Bounded buffer to retain features until delayed labels arrive
BUFFER_CAPACITY = 50_000

LEARNING_RATE = 0.05
INTERCEPT_LEARNING_RATE = 0.01
INTERCEPT_INIT = -4.0
L2 = 1e-4


class OnlineLogisticRegression:
    """Standard scaling + one-hot + SGD logistic regression, standard library only.

    Same design as the River pipeline it replaces (spec D16): River's linear_model imports
    a scipy pybind11 extension that deadlocks in PyFlink thread mode.
    """

    def __init__(self) -> None:
        self.weights: dict[str, float] = {}
        self.intercept = INTERCEPT_INIT
        # Welford running stats per numeric feature: (count, mean, M2)
        self.stats: dict[str, tuple[int, float, float]] = {}

    def _transform(self, features: dict[str, Any]) -> dict[str, float]:
        x: dict[str, float] = {}
        for name, value in features.items():
            if isinstance(value, str):
                x[f"{name}={value}"] = 1.0
                continue
            n, mean, m2 = self.stats.get(name, (0, 0.0, 0.0))
            std = math.sqrt(m2 / n) if n else 0.0
            x[name] = (float(value) - mean) / std if std > 0 else 0.0
        return x

    def _update_stats(self, features: dict[str, Any]) -> None:
        for name, value in features.items():
            if isinstance(value, str):
                continue
            n, mean, m2 = self.stats.get(name, (0, 0.0, 0.0))
            n += 1
            delta = float(value) - mean
            mean += delta / n
            m2 += delta * (float(value) - mean)
            self.stats[name] = (n, mean, m2)

    def _proba(self, x: dict[str, float]) -> float:
        z = self.intercept + sum(self.weights.get(k, 0.0) * v for k, v in x.items())
        z = max(-35.0, min(35.0, z))
        return 1.0 / (1.0 + math.exp(-z))

    def predict_proba(self, features: dict[str, Any]) -> float:
        return self._proba(self._transform(features))

    def learn(self, features: dict[str, Any], is_fraud: bool) -> None:
        self._update_stats(features)
        x = self._transform(features)
        grad = self._proba(x) - (1.0 if is_fraud else 0.0)
        for k, v in x.items():
            w = self.weights.get(k, 0.0)
            self.weights[k] = w - LEARNING_RATE * (grad * v + L2 * w)
        self.intercept -= INTERCEPT_LEARNING_RATE * grad


class OnlineFraudModel:
    def __init__(self, capacity: int = BUFFER_CAPACITY) -> None:
        self.capacity = capacity
        self.model = OnlineLogisticRegression()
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

        return self.model.predict_proba(features)

    def learn(self, label: Label) -> None:
        # Retrieve buffered features for this transaction
        features = self.pending_features.pop(label.transaction_id, None)
        if features is not None:
            self.model.learn(features, label.is_fraud)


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
