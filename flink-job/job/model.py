"""Online model (owner: Member C).

One instance per Flink Python worker, not per card. `learn` only sees labels that have
arrived on labels.v1, which arrive LABEL_DELAY_DAYS after the transaction.
"""

from __future__ import annotations

from contracts import Label, Transaction

MODEL_VERSION = "stub-0"


def score(txn: Transaction) -> float:
    """TODO(C): River logistic regression probability of fraud, 0..1."""
    return 0.0


def learn(label: Label) -> None:
    """TODO(C): update the model with one delayed label."""
