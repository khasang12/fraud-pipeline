"""Combine rule hits and the model score into one decision (owners: B and C)."""

from __future__ import annotations

from contracts import Alert, Decision, Transaction, now_iso


def decide(txn: Transaction, alerts: list[Alert], score: float, model_version: str) -> Decision:
    """TODO(B/C): thresholds. The stub approves everything."""
    return Decision(
        transaction_id=txn.transaction_id,
        card_id=txn.card_id,
        decision="approve",
        score=score,
        reasons=[a.rule for a in alerts],
        model_version=model_version,
        event_time=txn.event_time,
        decided_at=now_iso(),
    )
