"""Pick decide() score thresholds offline (owner: Member C).

Replays a Sparkov CSV through the same OnlineFraudModel the Flink job runs, with labels
delivered LABEL_DELAY_DAYS after each transaction in event time, the same way the
generator orders them. Scores from the first --warmup-days are left out: the model has
seen no labels yet and every score sits near the intercept.

One model sees every card here. With FLINK_PARALLELISM > 1 each worker learns from only
its share of cards, so the pipeline scores can come out worse than these.
"""

from __future__ import annotations

import argparse
import json
import sys
from bisect import bisect_left
from dataclasses import asdict, dataclass
from datetime import timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for sub in ("contracts", "generator", "flink-job"):
    sys.path.insert(0, str(ROOT / sub))

from contracts import iso, parse_iso  # noqa: E402
from eval_accuracy import compute_auc_metrics  # noqa: E402
from job.model import OnlineFraudModel  # noqa: E402
from replay import LabelHeap, map_row, read_rows  # noqa: E402

DEFAULT_DATA = ROOT / "data" / "raw" / "fraudTrain.csv"
GRID = [round(0.05 * i, 2) for i in range(1, 20)] + [0.97, 0.99]


@dataclass(frozen=True)
class Row:
    threshold: float
    flagged: int
    tp: int
    precision: float
    recall: float
    f1: float
    flag_rate: float


def replay_scores(path: Path, delay_days: float, warmup_days: float, limit: int) -> list[tuple[float, bool]]:
    model = OnlineFraudModel()
    heap = LabelHeap()
    delay = timedelta(days=delay_days)
    scored: list[tuple[float, bool]] = []
    warmup_end = ""
    for i, raw in enumerate(read_rows(path)):
        if limit and i >= limit:
            break
        txn, label = map_row(raw, b"offline", delay)
        if not warmup_end:
            warmup_end = iso(parse_iso(txn.event_time) + timedelta(days=warmup_days))
        score = model.score(txn)
        if txn.event_time >= warmup_end:
            scored.append((score, label.is_fraud))
        heap.push(label)
        for due in heap.pop_due(txn.event_time):
            model.learn(due)
    return scored


def sweep(scored: list[tuple[float, bool]], grid: list[float]) -> list[Row]:
    fraud = sorted(s for s, y in scored if y)
    legit = sorted(s for s, y in scored if not y)
    rows = []
    for t in grid:
        tp = len(fraud) - bisect_left(fraud, t)
        fp = len(legit) - bisect_left(legit, t)
        flagged = tp + fp
        precision = tp / flagged if flagged else 0.0
        recall = tp / len(fraud) if fraud else 0.0
        f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
        rate = round(flagged / len(scored), 5)
        rows.append(Row(t, flagged, tp, round(precision, 4), round(recall, 4), round(f1, 4), rate))
    return rows


def pick(rows: list[Row], decline_precision: float) -> tuple[float | None, float | None]:
    """Decline: lowest threshold whose precision meets the target. Review: best F1 below it."""
    decline = next((r.threshold for r in rows if r.flagged and r.precision >= decline_precision), None)
    below = [r for r in rows if decline is None or r.threshold < decline]
    review = max(below, key=lambda r: r.f1).threshold if below and max(r.f1 for r in below) > 0 else None
    return review, decline


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data-file", type=Path, default=DEFAULT_DATA)
    p.add_argument("--delay-days", type=float, default=7.0)
    p.add_argument("--warmup-days", type=float, default=7.0)
    p.add_argument("--limit", type=int, default=0, help="rows to replay, 0 = all")
    p.add_argument("--decline-precision", type=float, default=0.8, help="precision a decline must reach")
    p.add_argument("--output-json", type=Path)
    args = p.parse_args(argv)

    scored = replay_scores(args.data_file, args.delay_days, args.warmup_days, args.limit)
    frauds = sum(y for _, y in scored)
    if not frauds or frauds == len(scored):
        print(f"need both classes after warm-up, got {frauds} fraud of {len(scored)}", file=sys.stderr)
        return 2
    pr_auc, roc_auc = compute_auc_metrics(scored)
    rows = sweep(scored, GRID)
    review, decline = pick(rows, args.decline_precision)

    print(f"{args.data_file.name}: {len(scored)} scored, {frauds} fraud, PR-AUC {pr_auc}, ROC-AUC {roc_auc}")
    print(f"{'thr':>5} {'flagged':>8} {'tp':>6} {'prec':>7} {'recall':>7} {'f1':>7} {'flag%':>7}")
    for r in rows:
        print(
            f"{r.threshold:>5} {r.flagged:>8} {r.tp:>6} {r.precision:>7} "
            f"{r.recall:>7} {r.f1:>7} {100 * r.flag_rate:>6.2f}%"
        )
    print(f"suggested REVIEW_SCORE_THRESHOLD={review} DECLINE_SCORE_THRESHOLD={decline}")

    if args.output_json:
        args.output_json.parent.mkdir(parents=True, exist_ok=True)
        args.output_json.write_text(
            json.dumps(
                {
                    "data_file": args.data_file.name,
                    "delay_days": args.delay_days,
                    "warmup_days": args.warmup_days,
                    "scored": len(scored),
                    "fraud": frauds,
                    "pr_auc": pr_auc,
                    "roc_auc": roc_auc,
                    "review_threshold": review,
                    "decline_threshold": decline,
                    "sweep": [asdict(r) for r in rows],
                },
                indent=2,
            )
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
