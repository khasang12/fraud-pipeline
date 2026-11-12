"""Evaluate accuracy and detection metrics for Experiment E3 (owner: Member C).

Queries ClickHouse for joined decisions and labels, filters out gateway probes and demo rows,
and computes Precision, Recall, F1, PR-AUC, ROC-AUC, and Confusion Matrices.
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import sys
import urllib.parse
import urllib.request
from dataclasses import asdict, dataclass
from itertools import groupby
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
for sub in ("contracts", "flink-job"):
    sys.path.insert(0, str(ROOT / sub))

from job.decision import HARD_DECLINE_RULES, REVIEW_RULES, REVIEW_SCORE_THRESHOLD  # noqa: E402

DEFAULT_CLICKHOUSE_URL = "http://127.0.0.1:8123"
RULES = HARD_DECLINE_RULES | REVIEW_RULES

log = logging.getLogger("eval_accuracy")


@dataclass(frozen=True)
class BinaryMetrics:
    tp: int
    fp: int
    tn: int
    fn: int
    precision: float
    recall: float
    f1: float
    accuracy: float
    fpr: float


@dataclass(frozen=True)
class EvaluationSummary:
    total_samples: int
    fraud_samples: int
    legit_samples: int
    fraud_rate: float
    metrics_flagged: BinaryMetrics  # Flagged = decline or review
    metrics_declined_only: BinaryMetrics  # Strict decline only
    # Ablation, from the same decisions: what each half of decide() flags on its own
    metrics_rules_only: BinaryMetrics  # any rule alert in reasons
    metrics_model_only: BinaryMetrics  # score >= REVIEW_SCORE_THRESHOLD
    pr_auc: float
    roc_auc: float


def read_env(path: Path) -> dict[str, str]:
    if not path.is_file():
        return {}
    lines = path.read_text().splitlines()
    return dict(line.split("=", 1) for line in lines if "=" in line and not line.startswith("#"))


def compute_binary_metrics(tp: int, fp: int, tn: int, fn: int) -> BinaryMetrics:
    total = tp + fp + tn + fn
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) > 0 else 0.0
    accuracy = (tp + tn) / total if total > 0 else 0.0
    fpr = fp / (fp + tn) if (fp + tn) > 0 else 0.0
    return BinaryMetrics(
        tp=tp,
        fp=fp,
        tn=tn,
        fn=fn,
        precision=round(precision, 4),
        recall=round(recall, 4),
        f1=round(f1, 4),
        accuracy=round(accuracy, 4),
        fpr=round(fpr, 4),
    )


def compute_auc_metrics(scores_and_labels: list[tuple[float, bool]]) -> tuple[float, float]:
    """Compute PR-AUC (Average Precision) and ROC-AUC via ranking trapezoid approximation."""
    if not scores_and_labels:
        return 0.0, 0.0

    # Sort descending by score
    sorted_items = sorted(scores_and_labels, key=lambda x: x[0], reverse=True)
    positives = sum(1 for _, is_fraud in sorted_items if is_fraud)
    negatives = len(sorted_items) - positives

    if positives == 0 or negatives == 0:
        return 0.0, 0.0

    # Equal scores form one threshold step, so the result does not depend on row order.
    tp = fp = 0
    pr_auc = roc_auc = 0.0
    prev_tpr = prev_fpr = 0.0
    for _, group in groupby(sorted_items, key=lambda x: x[0]):
        labels = [is_fraud for _, is_fraud in group]
        group_tp = sum(labels)
        tp += group_tp
        fp += len(labels) - group_tp
        tpr, fpr = tp / positives, fp / negatives
        pr_auc += (tpr - prev_tpr) * tp / (tp + fp)  # average precision
        roc_auc += (fpr - prev_fpr) * (tpr + prev_tpr) / 2.0  # trapezoid
        prev_tpr, prev_fpr = tpr, fpr

    return round(pr_auc, 4), round(roc_auc, 4)


def evaluate_records(records: list[dict[str, Any]]) -> EvaluationSummary:
    """Evaluate a list of joined records containing `decision`, `score`, and `is_fraud`."""
    total = len(records)
    fraud_count = sum(1 for r in records if bool(r.get("is_fraud")))
    legit_count = total - fraud_count

    scores_and_labels = [(float(r.get("score", 0.0)), bool(r.get("is_fraud"))) for r in records]
    decisions = [str(r.get("decision", "approve")) for r in records]
    labels = [y for _, y in scores_and_labels]

    def metrics(predicted: list[bool]) -> BinaryMetrics:
        tp = sum(p and y for p, y in zip(predicted, labels, strict=True))
        fp = sum(p and not y for p, y in zip(predicted, labels, strict=True))
        fn = sum(y and not p for p, y in zip(predicted, labels, strict=True))
        return compute_binary_metrics(tp, fp, total - tp - fp - fn, fn)

    pr_auc, roc_auc = compute_auc_metrics(scores_and_labels)

    return EvaluationSummary(
        total_samples=total,
        fraud_samples=fraud_count,
        legit_samples=legit_count,
        fraud_rate=round(fraud_count / total, 4) if total > 0 else 0.0,
        metrics_flagged=metrics([d in {"decline", "review"} for d in decisions]),
        metrics_declined_only=metrics([d == "decline" for d in decisions]),
        metrics_rules_only=metrics([bool(RULES & set(r.get("reasons") or [])) for r in records]),
        metrics_model_only=metrics([s >= REVIEW_SCORE_THRESHOLD for s, _ in scores_and_labels]),
        pr_auc=pr_auc,
        roc_auc=roc_auc,
    )


def fetch_clickhouse_records(ch_url: str, auth: str) -> list[dict[str, Any]]:
    sql = """
    SELECT
        d.transaction_id AS transaction_id,
        d.decision AS decision,
        d.score AS score,
        d.reasons AS reasons,
        l.is_fraud AS is_fraud
    FROM fraud.decisions AS d FINAL
    INNER JOIN fraud.labels AS l FINAL
        ON d.transaction_id = l.transaction_id
    WHERE d.transaction_id NOT LIKE 'gw-%'
      AND d.transaction_id NOT LIKE 'demo-%'
    FORMAT JSONEachRow
    """
    req = urllib.request.Request(  # noqa: S310
        f"{ch_url}/?{urllib.parse.urlencode({'query': sql})}",
        headers={"Authorization": f"Basic {auth}"},
    )
    with urllib.request.urlopen(req, timeout=120) as resp:  # noqa: S310
        raw = resp.read().decode("utf-8")

    records: list[dict[str, Any]] = []
    for line in raw.splitlines():
        if line.strip():
            try:
                records.append(json.loads(line))
            except ValueError:
                continue
    return records


def format_report(summary: EvaluationSummary) -> str:
    f_mf = summary.metrics_flagged
    f_dec = summary.metrics_declined_only

    lines = [
        "============================================================",
        "          EXPERIMENT E3: FRAUD ACCURACY EVALUATION          ",
        "============================================================",
        f"Total Samples  : {summary.total_samples}",
        f"Fraud Count    : {summary.fraud_samples} ({summary.fraud_rate * 100:.2f}%)",
        f"Legit Count    : {summary.legit_samples}",
        f"PR-AUC         : {summary.pr_auc:.4f}",
        f"ROC-AUC        : {summary.roc_auc:.4f}",
        "------------------------------------------------------------",
        "1. FLAGGED TRANSACTIONS (Decision: decline OR review)",
        f"   TP: {f_mf.tp:<6} FP: {f_mf.fp:<6} TN: {f_mf.tn:<6} FN: {f_mf.fn:<6}",
        f"   Precision  : {f_mf.precision * 100:.2f}%",
        f"   Recall     : {f_mf.recall * 100:.2f}%",
        f"   F1-Score   : {f_mf.f1:.4f}",
        f"   False Pos  : {f_mf.fpr * 100:.2f}%",
        "------------------------------------------------------------",
        "2. STRICT DECLINES ONLY (Decision: decline)",
        f"   TP: {f_dec.tp:<6} FP: {f_dec.fp:<6} TN: {f_dec.tn:<6} FN: {f_dec.fn:<6}",
        f"   Precision  : {f_dec.precision * 100:.2f}%",
        f"   Recall     : {f_dec.recall * 100:.2f}%",
        f"   F1-Score   : {f_dec.f1:.4f}",
        f"   False Pos  : {f_dec.fpr * 100:.2f}%",
        "------------------------------------------------------------",
        f"3. ABLATION (flagged; model at score >= {REVIEW_SCORE_THRESHOLD})",
        f"   {'':<10} {'Precision':>10} {'Recall':>8} {'F1':>7} {'FPR':>7}",
    ]
    for name, m in (
        ("Rules", summary.metrics_rules_only),
        ("Model", summary.metrics_model_only),
        ("Combined", summary.metrics_flagged),
    ):
        prec, rec, fpr = m.precision * 100, m.recall * 100, m.fpr * 100
        lines.append(f"   {name:<10} {prec:>9.2f}% {rec:>7.2f}% {m.f1:>7.4f} {fpr:>6.2f}%")
    lines.append("============================================================")
    return "\n".join(lines)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser(description="Evaluate accuracy metrics for Experiment E3")
    parser.add_argument("--clickhouse-url", default=DEFAULT_CLICKHOUSE_URL, help="ClickHouse HTTP endpoint")
    parser.add_argument("--output-json", default="", help="Path to save output JSON metrics")
    parser.add_argument("--env-file", default=str(ROOT / ".env"), help="Path to .env configuration file")
    args = parser.parse_args()

    env = read_env(Path(args.env_file))
    user = env.get("CLICKHOUSE_USER", "fraud")
    pwd = env.get("CLICKHOUSE_PASSWORD", "")
    auth = base64.b64encode(f"{user}:{pwd}".encode()).decode()

    log.info("Fetching decisions and labels from ClickHouse at %s...", args.clickhouse_url)
    try:
        records = fetch_clickhouse_records(args.clickhouse_url, auth)
    except Exception as e:
        log.error("Failed to query ClickHouse: %s", e)
        sys.exit(1)

    if not records:
        log.warning("No records found in ClickHouse matching evaluation criteria.")
        sys.exit(0)

    summary = evaluate_records(records)
    report_text = format_report(summary)
    print("\n" + report_text + "\n")

    if args.output_json:
        out_path = Path(args.output_json)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(asdict(summary), indent=2))
        log.info("Saved summary JSON to %s", out_path)


if __name__ == "__main__":
    main()
