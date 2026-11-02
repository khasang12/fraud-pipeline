"""Fraud rules (owner: Member B).

Each detector is a pure function `fn(txn, state) -> (alert | None, new_state)`.
`state` is whatever the detector returned last time for this card (None on the first
event, or after the 24 h state TTL expires). FraudFunction stores it in Flink keyed state,
so detectors stay unit-testable without Flink. State must be picklable.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from contracts import Alert, Transaction, now_iso

Detector = Callable[[Transaction, Any], tuple[Alert | None, Any]]


def make_alert(txn: Transaction, rule: str, details: dict[str, Any]) -> Alert:
    # Deterministic id, so a replayed alert collapses in ClickHouse's ReplacingMergeTree.
    return Alert(
        alert_id=f"{txn.transaction_id}:{rule}",
        transaction_id=txn.transaction_id,
        card_id=txn.card_id,
        rule=rule,
        details=details,
        event_time=txn.event_time,
        created_at=now_iso(),
    )


def velocity(txn: Transaction, state: Any) -> tuple[Alert | None, Any]:
    """TODO(B): keep event times of the last 60 s; alert when more than 5."""
    return None, state


def impossible_travel(txn: Transaction, state: Any) -> tuple[Alert | None, Any]:
    """TODO(B): keep the last card-present location; alert above 900 km/h."""
    return None, state


def blacklist(txn: Transaction, state: Any) -> tuple[Alert | None, Any]:
    """TODO(B): Bloom filter lookup of card_id (1M cards, 1% FPR). Not per-card state."""
    return None, state


DETECTORS: dict[str, Detector] = {
    "velocity": velocity,
    "impossible_travel": impossible_travel,
    "blacklist": blacklist,
}
