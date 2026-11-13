"""Aggregate E2 repeats (harness/e2_repeats.sh) into one summary JSON.

Per rate: median, min and max across runs of each latency percentile, and the number of
seconds whose p99 exceeded 1 s ("burst seconds"). Tails come in bursts, so a mean of
percentiles over three runs is dominated by whichever run had one; the median is not.
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

PERCENTILES = [
    "decision_p50_ms",
    "decision_p95_ms",
    "decision_p99_ms",
    "visibility_p50_ms",
    "visibility_p95_ms",
    "visibility_p99_ms",
    "gateway_p50_ms",
    "gateway_p95_ms",
    "gateway_p99_ms",
]
COUNTS = ["input_rate", "backlog_end", "drain_s", "gateway_sent", "gateway_fail_open"]
SLA_MS = 200
BURST_MS = 1000


def utc(text: str) -> float:
    t = datetime.fromisoformat(text)
    return (t if t.tzinfo else t.replace(tzinfo=UTC)).timestamp()


def step_windows(run: Path) -> dict[int, tuple[float, float]]:
    """First and last backlog sample of each step; samples are every 5 s while it runs."""
    windows: dict[int, tuple[float, float]] = {}
    with (run / "backlog.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            t = utc(row["ts"])
            lo, hi = windows.get(int(row["target_rate"]), (t, t))
            windows[int(row["target_rate"])] = (min(lo, t), max(hi, t))
    return windows


def burst_seconds(run: Path, windows: dict[int, tuple[float, float]]) -> dict[int, int]:
    p99s: list[tuple[float, float]] = []
    with (run / "decision_latency_per_s.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            p99s.append((utc(row["ts"]), float(row["q"].strip("[]").split(",")[2])))
    # One sample period of slack: the last decisions of a step land after its last sample.
    return {
        rate: sum(1 for t, p99 in p99s if lo - 1 <= t <= hi + 5 and p99 > BURST_MS)
        for rate, (lo, hi) in windows.items()
    }


def sla_share(run: Path) -> float:
    total = within = 0
    with (run / "decision_latency_hist.csv").open(newline="") as f:
        for row in csv.DictReader(f):
            n = int(row["n"])
            total += n
            within += n if int(row["bucket_ms"]) < SLA_MS else 0
    return within / total if total else 0.0


def spread(values: list[float]) -> dict[str, float]:
    return {"median": statistics.median(values), "min": min(values), "max": max(values)}


def summarize(runs: list[Path]) -> dict[str, Any]:
    rows: dict[int, list[dict[str, str]]] = {}
    bursts: dict[int, list[int]] = {}
    for run in runs:
        with (run / "steps.csv").open(newline="") as f:
            for row in csv.DictReader(f):
                rows.setdefault(int(row["target_rate"]), []).append(row)
        for rate, n in burst_seconds(run, step_windows(run)).items():
            bursts.setdefault(rate, []).append(n)

    steps = []
    for rate, rs in sorted(rows.items()):
        entry: dict[str, Any] = {
            "target_rate": rate,
            "runs": len(rs),
            "kept_up_runs": sum(r["kept_up"] == "True" for r in rs),
            "burst_seconds": bursts.get(rate, []),
        }
        for m in PERCENTILES + COUNTS:
            values = [float(r[m]) for r in rs if r.get(m) not in ("", "None", None)]
            if values:
                entry[m] = spread(values)
        steps.append(entry)

    meta = json.loads((runs[0] / "meta.json").read_text())
    return {
        "runs": [r.name for r in runs],
        "git": meta["git"],
        "step_seconds": meta["step_seconds"],
        "data_file": meta["data_file"],
        "host": meta["host"],
        "docker": meta["docker"],
        "limits": meta["limits"],
        "sla_ms": SLA_MS,
        "burst_ms": BURST_MS,
        "share_within_sla": {r.name: round(sla_share(r), 4) for r in runs},
        "steps": steps,
    }


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("runs", nargs="+", type=Path, help="results/<run> directories from e2_repeats.sh")
    p.add_argument("--out", type=Path, default=Path("docs/figures/e2_summary.json"))
    args = p.parse_args(argv)
    summary = summarize(args.runs)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(summary, indent=1) + "\n")
    for s in summary["steps"]:
        med = {m: s[m]["median"] for m in ("decision_p50_ms", "decision_p95_ms", "decision_p99_ms")}
        print(
            f"{s['target_rate']:>5}/s kept up {s['kept_up_runs']}/{s['runs']}  "
            f"decision p50/p95/p99 {med['decision_p50_ms']:.0f}/{med['decision_p95_ms']:.0f}/"
            f"{med['decision_p99_ms']:.0f} ms  burst s {s['burst_seconds']}"
        )
    print("share of decisions under 200 ms:", summary["share_within_sla"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
