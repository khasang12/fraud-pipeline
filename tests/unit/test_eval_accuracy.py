"""Unit tests for E3 accuracy evaluation functions in harness/eval_accuracy.py."""

from __future__ import annotations

from eval_accuracy import (
    compute_auc_metrics,
    compute_binary_metrics,
    evaluate_records,
    format_report,
)


def test_compute_binary_metrics_known_values() -> None:
    # 80 TP, 20 FP, 880 TN, 20 FN
    m = compute_binary_metrics(tp=80, fp=20, tn=880, fn=20)
    assert m.tp == 80
    assert m.fp == 20
    assert m.tn == 880
    assert m.fn == 20
    assert m.precision == 0.8
    assert m.recall == 0.8
    assert m.f1 == 0.8
    assert m.accuracy == 0.96
    assert m.fpr == round(20 / 900, 4)


def test_compute_binary_metrics_zero_division() -> None:
    m = compute_binary_metrics(tp=0, fp=0, tn=0, fn=0)
    assert m.precision == 0.0
    assert m.recall == 0.0
    assert m.f1 == 0.0
    assert m.accuracy == 0.0
    assert m.fpr == 0.0


def test_auc_metrics_perfect_separation() -> None:
    # All frauds scored higher than legitimate samples
    scores_labels = [
        (0.95, True),
        (0.90, True),
        (0.85, True),
        (0.15, False),
        (0.10, False),
        (0.05, False),
    ]
    pr_auc, roc_auc = compute_auc_metrics(scores_labels)
    assert pr_auc == 1.0
    assert roc_auc == 1.0


def test_evaluate_records_summary() -> None:
    records = [
        {"transaction_id": "t1", "decision": "decline", "score": 0.92, "is_fraud": True},
        {"transaction_id": "t2", "decision": "review", "score": 0.65, "is_fraud": True},
        {"transaction_id": "t3", "decision": "approve", "score": 0.12, "is_fraud": False},
        {"transaction_id": "t4", "decision": "decline", "score": 0.88, "is_fraud": False},
    ]
    summary = evaluate_records(records)
    assert summary.total_samples == 4
    assert summary.fraud_samples == 2
    assert summary.legit_samples == 2

    # Flagged: decline or review
    # t1 (fraud, decline) -> TP
    # t2 (fraud, review) -> TP
    # t3 (legit, approve) -> TN
    # t4 (legit, decline) -> FP
    assert summary.metrics_flagged.tp == 2
    assert summary.metrics_flagged.fp == 1
    assert summary.metrics_flagged.tn == 1
    assert summary.metrics_flagged.fn == 0
    assert summary.metrics_flagged.precision == round(2 / 3, 4)
    assert summary.metrics_flagged.recall == 1.0

    # Strict decline only:
    # t1 (fraud, decline) -> TP
    # t2 (fraud, review) -> FN (not declined)
    # t3 (legit, approve) -> TN
    # t4 (legit, decline) -> FP
    assert summary.metrics_declined_only.tp == 1
    assert summary.metrics_declined_only.fp == 1
    assert summary.metrics_declined_only.tn == 1
    assert summary.metrics_declined_only.fn == 1

    report = format_report(summary)
    assert "EXPERIMENT E3: FRAUD ACCURACY EVALUATION" in report
    assert "FLAGGED TRANSACTIONS" in report


def test_auc_metrics_tied_scores_ignore_row_order() -> None:
    fraud_first = [(0.02, True), (0.02, False), (0.02, False), (0.02, False)]
    fraud_last = list(reversed(fraud_first))
    assert compute_auc_metrics(fraud_first) == compute_auc_metrics(fraud_last) == (0.25, 0.5)


def test_auc_metrics_partial_ties() -> None:
    # One fraud above all legit rows, one fraud tied with one legit row.
    rows = [(0.9, True), (0.5, False), (0.5, True), (0.1, False)]
    pr_auc, roc_auc = compute_auc_metrics(rows)
    assert roc_auc == 0.875  # 3.5 of 4 fraud/legit pairs ranked correctly, tie counts 0.5
    assert pr_auc == round(0.5 * 1.0 + 0.5 * (2 / 3), 4)


def test_ablation_splits_rules_and_model() -> None:
    from job.decision import REVIEW_SCORE_THRESHOLD

    high, low = REVIEW_SCORE_THRESHOLD + 0.01, REVIEW_SCORE_THRESHOLD / 2
    records = [
        # Rule alone catches fraud; the model misses it.
        {"decision": "decline", "score": low, "reasons": ["IMPOSSIBLE_TRAVEL"], "is_fraud": True},
        # Model alone catches fraud; model-only reasons do not count as rules.
        {"decision": "review", "score": high, "reasons": ["ELEVATED_MODEL_SCORE"], "is_fraud": True},
        # Rule false positive.
        {"decision": "review", "score": low, "reasons": ["VELOCITY"], "is_fraud": False},
        {"decision": "approve", "score": low, "reasons": [], "is_fraud": False},
    ]
    s = evaluate_records(records)
    assert (s.metrics_rules_only.tp, s.metrics_rules_only.fp, s.metrics_rules_only.fn) == (1, 1, 1)
    assert (s.metrics_model_only.tp, s.metrics_model_only.fp, s.metrics_model_only.fn) == (1, 0, 1)
    assert (s.metrics_flagged.tp, s.metrics_flagged.fp, s.metrics_flagged.fn) == (2, 1, 0)
    assert "ABLATION" in format_report(s)
