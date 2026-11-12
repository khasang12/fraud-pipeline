"""Combine rule hits and the model score into one decision (owners: B and C)."""

from __future__ import annotations

from contracts import Alert, Decision, Transaction, now_iso

# Tuned offline with harness/tune_thresholds.py on fraudTrain (spec D19). 0.65 is the
# highest-precision point; precision falls above it, so a higher decline cut buys nothing.
DECLINE_SCORE_THRESHOLD = 0.65
REVIEW_SCORE_THRESHOLD = 0.10
HARD_DECLINE_RULES = frozenset({"BLACKLIST"})
# Impossible travel only reviews: Sparkov has no real travel, so on fraudTrain it fires on
# 1.55% of rows at 1.1% precision (spec D17).
REVIEW_RULES = frozenset({"VELOCITY", "IMPOSSIBLE_TRAVEL"})


def decide(txn: Transaction, alerts: list[Alert], score: float, model_version: str) -> Decision:
    reasons = list(dict.fromkeys(a.rule for a in alerts))
    rules = set(reasons)

    if rules & HARD_DECLINE_RULES or score >= DECLINE_SCORE_THRESHOLD:
        decision = "decline"
        if score >= DECLINE_SCORE_THRESHOLD:
            reasons.append("HIGH_MODEL_SCORE")
    elif rules & REVIEW_RULES or score >= REVIEW_SCORE_THRESHOLD:
        decision = "review"
        if not rules:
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
