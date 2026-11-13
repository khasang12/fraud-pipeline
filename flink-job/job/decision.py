"""Combine rule hits and the model score into one decision (owners: B and C)."""

from __future__ import annotations

from contracts import Alert, Decision, Transaction, now_iso

# Tuned offline with harness/tune_thresholds.py on fraudTrain (spec D19). 0.65 is the
# highest-precision point; precision falls above it, so a higher decline cut buys nothing.
DECLINE_SCORE_THRESHOLD = 0.65
REVIEW_SCORE_THRESHOLD = 0.10
# No rule declines on its own; a card blacklist has base-rate precision on Sparkov (spec D20).
# Impossible travel still raises alerts and shows in reasons, but does not send to review: in
# E3 it added about 20,000 false positives for 176 frauds (spec D21).
REVIEW_RULES = frozenset({"VELOCITY", "BLACKLIST"})


def decide(txn: Transaction, alerts: list[Alert], score: float, model_version: str) -> Decision:
    reasons = list(dict.fromkeys(a.rule for a in alerts))
    rules = set(reasons)

    if score >= DECLINE_SCORE_THRESHOLD:
        decision = "decline"
        reasons.append("HIGH_MODEL_SCORE")
    elif rules & REVIEW_RULES or score >= REVIEW_SCORE_THRESHOLD:
        decision = "review"
        if not rules & REVIEW_RULES:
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
