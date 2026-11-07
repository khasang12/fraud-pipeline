"""Combine rule hits and the model score into one decision (owners: B and C)."""

from __future__ import annotations

from contracts import Alert, Decision, Transaction, now_iso

DECLINE_SCORE_THRESHOLD = 0.85
REVIEW_SCORE_THRESHOLD = 0.50
HARD_DECLINE_RULES = frozenset({"IMPOSSIBLE_TRAVEL", "BLACKLIST"})
VELOCITY_RULE = "VELOCITY"
RULE_ALIASES = {
    "velocity": "VELOCITY",
    "impossible_travel": "IMPOSSIBLE_TRAVEL",
    "blacklist": "BLACKLIST",
}


def normalize_reasons(alerts: list[Alert]) -> list[str]:
    """Convert internal and contract rule names to one ordered contract representation."""
    normalized = [RULE_ALIASES.get(alert.rule.lower(), alert.rule.upper()) for alert in alerts]
    return list(dict.fromkeys(normalized))


class DecisionPolicy:
    """Open/closed policy boundary: thresholds and rule precedence stay out of Flink integration."""

    def decide(
        self, txn: Transaction, alerts: list[Alert], score: float, model_version: str
    ) -> Decision:
        reasons = normalize_reasons(alerts)
        rule_names = set(reasons)

        if bool(rule_names & HARD_DECLINE_RULES) or score >= DECLINE_SCORE_THRESHOLD:
            decision = "decline"
            if score >= DECLINE_SCORE_THRESHOLD and "HIGH_MODEL_SCORE" not in reasons:
                reasons.append("HIGH_MODEL_SCORE")
        elif VELOCITY_RULE in rule_names or score >= REVIEW_SCORE_THRESHOLD:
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


POLICY = DecisionPolicy()


def decide(txn: Transaction, alerts: list[Alert], score: float, model_version: str) -> Decision:
    return POLICY.decide(txn, alerts, score, model_version)
