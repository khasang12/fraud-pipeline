"""Combine rule hits and the model score into one decision (owners: B and C)."""

from __future__ import annotations

from contracts import Alert, Decision, Transaction, now_iso

DECLINE_SCORE_THRESHOLD = 0.85
REVIEW_SCORE_THRESHOLD = 0.50
HARD_DECLINE_RULES = frozenset({"impossible_travel", "blacklist"})


def decide(txn: Transaction, alerts: list[Alert], score: float, model_version: str) -> Decision:
    reasons = [a.rule for a in alerts]
    rule_names = set(reasons)

    if bool(rule_names & HARD_DECLINE_RULES) or score >= DECLINE_SCORE_THRESHOLD:
        decision = "decline"
        if score >= DECLINE_SCORE_THRESHOLD and "HIGH_MODEL_SCORE" not in reasons:
            reasons.append("HIGH_MODEL_SCORE")
    elif "velocity" in rule_names or score >= REVIEW_SCORE_THRESHOLD:
        decision = "review"
        if score >= REVIEW_SCORE_THRESHOLD and not rule_names:
            reasons.append("ELEVATED_MODEL_SCORE")
    else:
        decision = "approve"

    return Decision(
        transaction_id=txn.transaction_id,
        card_id=txn.card_id,
        decision=decision,
        score=score,
        reasons=reasons,
        model_version=model_version,
        event_time=txn.event_time,
        decided_at=now_iso(),
    )
