"""Generate publication-ready figures for Experiments E1-E4 (owner: Member C).

Generates:
  - fig_e1_scaling.png: processed rate and decision p95 per TaskManager count (results/*-e1-scale-tm*)
  - fig_e2_latency.png: decision p50 / p95 / p99 and gateway fail-open from e2_summary.json
  - fig_e3_confusion_matrix.png: Visual confusion matrix (Flagged vs Actual)
  - fig_e3_ablation.png: precision / recall / F1 for rules only, model only, combined
  - fig_e4_rules_bloom.png: alerts per rule, and Bloom filter FPR against filter size

With --lang vi every label is translated (for the Vietnamese report) and fonts are larger,
since the report shrinks each figure to the text width.
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
import re
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
from matplotlib.text import Text

log = logging.getLogger("plot_figures")

# Styling constants
plt.rcParams.update(
    {
        "font.size": 11,
        "axes.labelsize": 12,
        "axes.titlesize": 13,
        "xtick.labelsize": 10,
        "ytick.labelsize": 10,
        "legend.fontsize": 10,
        "figure.titlesize": 14,
        "axes.grid": True,
        "grid.alpha": 0.3,
        "grid.linestyle": "--",
    }
)


# Vietnamese labels for the report. Exact strings first, then patterns for formatted ones.
VI_EXACT = {
    "Target rate (events/s)": "Tải mục tiêu (giao dịch/s)",
    "Processed (decisions/s)": "Đã xử lý (quyết định/s)",
    "Throughput": "Thông lượng",
    "Decision p95 (ms, log scale)": "p95 độ trễ quyết định (ms, thang log)",
    "Decision latency": "Độ trễ quyết định",
    "keeps up (processed = target)": "theo kịp (xử lý = mục tiêu)",
    "E1: Scaling with TaskManagers (one run each)": "E1: thông lượng theo số TaskManager",
    "Input rate (events/s)": "Tải đầu vào (giao dịch/s)",
    "Decision latency (ms, log scale)": "Độ trễ quyết định (ms, thang log)",
    "p99 range": "khoảng p99",
    "Gateway fail-open": "Tỉ lệ fail open tại gateway",
    "E2: Latency against the 200 ms target (1 TaskManager)": "E2: độ trễ so với mục tiêu 200 ms",
    "Approved": "Chấp nhận",
    "Flagged (Review/Decline)": "Gắn cờ (review/decline)",
    "Legitimate": "Hợp lệ",
    "Fraud": "Gian lận",
    "Pipeline Decision": "Quyết định của hệ thống",
    "Ground Truth Label": "Nhãn thật",
    "E3: Confusion Matrix (Flagged vs Ground Truth)": "E3: ma trận nhầm lẫn",
    "Rules only": "Chỉ luật",
    "Model only": "Chỉ mô hình",
    "Combined": "Kết hợp",
    "Score": "Giá trị",
    "E3: Rules vs Model vs Combined (flagged = review or decline)": "E3: luật, mô hình và kết hợp",
    "Rows alerted (%, log scale)": "Giao dịch bị cảnh báo (%, thang log)",
    "Bloom filter entries": "Số phần tử",
    "False-positive rate (%)": "Tỉ lệ dương tính giả (%)",
    "Bloom filter FPR (unlisted card probes)": "FPR của Bloom filter",
    "1% design target": "mục tiêu thiết kế 1%",
    "E4: Rules and Bloom filter": "E4: luật và Bloom filter",
}
VI_PATTERNS = [
    (re.compile(r"^(\d+) TaskManagers?$"), r"\1 TaskManager"),
    (re.compile(r"^(\d+) ms target$"), r"mục tiêu \1 ms"),
    (re.compile(r"^Decision latency, median of (\d+) repeats$"), r"Độ trễ quyết định, trung vị \1 lần"),
    (re.compile(r"^Gateway probes failed open \(%, > (\d+) ms\)$"), r"Thăm dò bị fail open (%, > \1 ms)"),
    (re.compile(r"^Alerts per rule \((.*) rows\)$"), r"Cảnh báo theo luật (\1 giao dịch)"),
]
LANG = "en"


def translate(text: str) -> str:
    if LANG != "vi":
        return text
    if text in VI_EXACT:
        return VI_EXACT[text]
    for pattern, repl in VI_PATTERNS:
        if pattern.match(text):
            return pattern.sub(repl, text)
    return text


def save(out_path: Path) -> None:
    """Save the current figure, translating every text artist first when LANG is vi."""
    fig = plt.gcf()
    if LANG == "vi":
        for artist in fig.findobj(Text):
            if isinstance(artist, Text):
                artist.set_text(translate(artist.get_text()))
                # Bar and cell annotations use small fixed sizes; keep them readable in print.
                if float(artist.get_fontsize()) < 11:
                    artist.set_fontsize(11)
    fig.savefig(out_path, dpi=300)


def two_panels(**kwargs: Any) -> tuple[Any, tuple[Any, Any]]:
    """Side by side for the README; stacked for the report, which prints figures ~14 cm wide."""
    if LANG == "vi":
        kwargs.pop("gridspec_kw", None)
        fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(7, 7.5))
    else:
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 4.5), **kwargs)
    return fig, (ax1, ax2)


def processed_rate(step: dict[str, str]) -> float:
    """Decisions/s the job kept pace with in one sweep step.

    The generator overruns the nominal step length, so the replay time is sent / input_rate.
    Rows still in the backlog when the replay stopped were not processed.
    """
    sent, rate = int(step["sent"]), float(step["input_rate"])
    return rate * (1 - int(step["backlog_end"]) / sent) if sent else 0.0


def plot_e1_scaling(run_dirs: list[Path], out_path: Path) -> None:
    """Processed rate and decision p95 against target rate, one line per TaskManager count."""
    runs = []
    for run in run_dirs:
        meta = json.loads((run / "meta.json").read_text())
        with (run / "steps.csv").open(newline="") as f:
            steps = list(csv.DictReader(f))
        runs.append((int(meta["limits"]["FLINK_PARALLELISM"]), steps))
    if not runs:
        log.warning("No E1 scaling runs given. Skipping E1 plot.")
        return

    fig, (ax1, ax2) = two_panels()
    top = 0
    for tms, steps in sorted(runs):
        rates = [int(s["target_rate"]) for s in steps]
        top = max(top, *rates)
        label = f"{tms} TaskManager" + ("s" if tms > 1 else "")
        ax1.plot(rates, [processed_rate(s) for s in steps], marker="o", linewidth=2, label=label)
        ax2.plot(rates, [float(s["decision_p95_ms"]) for s in steps], marker="o", linewidth=2, label=label)

    ax1.plot([0, top], [0, top], color="grey", linestyle=":", label="keeps up (processed = target)")
    ax1.set_xlabel("Target rate (events/s)")
    ax1.set_ylabel("Processed (decisions/s)")
    ax1.set_title("Throughput")
    ax1.legend()

    ax2.axhline(200, color="tab:red", linestyle="--", label="200 ms target")
    ax2.set_yscale("log")
    ax2.set_xlabel("Target rate (events/s)")
    ax2.set_ylabel("Decision p95 (ms, log scale)")
    ax2.set_title("Decision latency")
    ax2.legend()

    fig.suptitle("E1: Scaling with TaskManagers (one run each)")
    plt.tight_layout()
    save(out_path)
    plt.close()
    log.info("Saved E1 scaling figure to %s", out_path)


def plot_e2_latency(summary_json: Path, out_path: Path) -> None:
    """Median decision latency over the E2 repeats, with the p99 range, and gateway fail-open."""
    data = json.loads(summary_json.read_text())
    steps = data["steps"]
    sla = data.get("sla_ms", 200)
    rates = [s["target_rate"] for s in steps]

    fig, (ax1, ax2) = two_panels(gridspec_kw={"width_ratios": [3, 2]})
    for key, name in (("decision_p50_ms", "p50"), ("decision_p95_ms", "p95"), ("decision_p99_ms", "p99")):
        ax1.plot(rates, [s[key]["median"] for s in steps], marker="o", linewidth=2, label=name)
    p99 = [s["decision_p99_ms"] for s in steps]
    ax1.fill_between(rates, [v["min"] for v in p99], [v["max"] for v in p99], alpha=0.15, label="p99 range")
    ax1.axhline(sla, color="tab:red", linestyle="--", label=f"{sla} ms target")
    ax1.set_yscale("log")
    ax1.set_xlabel("Input rate (events/s)")
    ax1.set_ylabel("Decision latency (ms, log scale)")
    ax1.set_title(f"Decision latency, median of {len(data['runs'])} repeats")
    ax1.legend(loc="upper left")

    share = [100 * s["gateway_fail_open"]["median"] / s["gateway_sent"]["median"] for s in steps]
    bars = ax2.bar([f"{r:,}" for r in rates], share, color="tab:purple")
    ax2.bar_label(bars, fmt="%.1f%%", fontsize=9)
    ax2.set_ylim(0, 100)
    ax2.set_xlabel("Input rate (events/s)")
    ax2.set_ylabel(f"Gateway probes failed open (%, > {sla} ms)")
    ax2.set_title("Gateway fail-open")

    fig.suptitle("E2: Latency against the 200 ms target (1 TaskManager)")
    plt.tight_layout()
    save(out_path)
    plt.close()
    log.info("Saved E2 latency figure to %s", out_path)


def plot_e3_confusion_matrix(summary_json: Path, out_path: Path) -> None:
    if not summary_json.is_file():
        log.warning("Summary %s does not exist. Skipping CM plot.", summary_json)
        return

    data = json.loads(summary_json.read_text())
    mf = data.get("metrics_flagged", {})
    tp = mf.get("tp", 0)
    fp = mf.get("fp", 0)
    tn = mf.get("tn", 0)
    fn = mf.get("fn", 0)

    matrix = [[tn, fp], [fn, tp]]
    labels = [["TN", "FP"], ["FN", "TP"]]

    fig, ax = plt.subplots(figsize=(6, 5))
    # No colorbar: every cell shows its count, and the bar's offset text overlapped the labels.
    ax.matshow(matrix, cmap="Blues", alpha=0.8)

    for i in range(2):
        for j in range(2):
            val = matrix[i][j]
            lbl = labels[i][j]
            ax.text(
                j, i, f"{lbl}\n{val:,}", ha="center", va="center", color="black", fontsize=13, weight="bold"
            )

    ax.set_xticks([0, 1])
    ax.set_yticks([0, 1])
    ax.set_xticklabels([translate(t) for t in ("Approved", "Flagged (Review/Decline)")])
    ax.set_yticklabels([translate(t) for t in ("Legitimate", "Fraud")])
    ax.set_xlabel("Pipeline Decision", labelpad=10)
    ax.set_ylabel("Ground Truth Label", labelpad=10)
    ax.set_title("E3: Confusion Matrix (Flagged vs Ground Truth)", pad=15)
    plt.tight_layout()
    save(out_path)
    plt.close()
    log.info("Saved E3 confusion matrix to %s", out_path)


def plot_e3_ablation(summary_json: Path, out_path: Path) -> None:
    data = json.loads(summary_json.read_text())
    modes = [
        ("Rules only", "metrics_rules_only"),
        ("Model only", "metrics_model_only"),
        ("Combined", "metrics_flagged"),
    ]
    # Summaries written before the ablation was added lack these keys.
    if not all(key in data for _, key in modes):
        log.warning("Summary %s has no ablation metrics. Skipping ablation plot.", summary_json)
        return

    metrics = ["precision", "recall", "f1"]
    width = 0.25
    fig, ax = plt.subplots(figsize=(7, 4.5))
    for i, (name, key) in enumerate(modes):
        values = [data[key][m] for m in metrics]
        xs = [j + (i - 1) * width for j in range(len(metrics))]
        bars = ax.bar(xs, values, width, label=name)
        ax.bar_label(bars, fmt="%.2f", fontsize=9)

    ax.set_xticks(range(len(metrics)))
    ax.set_xticklabels(["Precision", "Recall", "F1"])
    ax.set_ylim(0, 1)
    ax.set_ylabel("Score")
    ax.set_title("E3: Rules vs Model vs Combined (flagged = review or decline)")
    ax.legend()
    plt.tight_layout()
    save(out_path)
    plt.close()
    log.info("Saved E3 ablation to %s", out_path)


def plot_e4_rules_bloom(summary_json: Path, out_path: Path) -> None:
    data = json.loads(summary_json.read_text())
    runs = sorted(data["runs"].values(), key=lambda r: r["entries"])
    # Decoys are not real list entries; their false positives would inflate BLACKLIST.
    alerts = runs[0]["alerts"]
    rules = sorted(alerts)

    fig, (ax1, ax2) = two_panels()
    bars = ax1.bar(rules, [alerts[r]["rate"] * 100 for r in rules], color="tab:blue")
    ax1.bar_label(
        bars, labels=[f"precision {alerts[r]['precision']:.2%}" for r in rules], fontsize=12, padding=3
    )
    rates_pct = [alerts[r]["rate"] * 100 for r in rules]
    ax1.set_ylim(min(rates_pct) / 2, max(rates_pct) * 4)  # room for the labels on a log axis
    ax1.set_yscale("log")
    ax1.set_ylabel("Rows alerted (%, log scale)")
    ax1.set_title(f"Alerts per rule ({runs[0]['rows']:,} rows)")

    fpr_bars = ax2.bar([f"{r['entries']:,}" for r in runs], [r["probe_fpr"] * 100 for r in runs])
    ax2.bar_label(fpr_bars, fmt="%.2f%%", fontsize=9)
    ax2.axhline(1.0, color="tab:red", linestyle="--", label="1% design target")
    ax2.set_ylim(0, 1.5)
    ax2.set_xlabel("Bloom filter entries")
    ax2.set_ylabel("False-positive rate (%)")
    ax2.set_title("Bloom filter FPR (unlisted card probes)")
    ax2.legend()

    fig.suptitle("E4: Rules and Bloom filter")
    plt.tight_layout()
    save(out_path)
    plt.close()
    log.info("Saved E4 figure to %s", out_path)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser(description="Generate experiment charts")
    parser.add_argument(
        "--e1-runs", nargs="*", default=[], help="E1 sweep run dirs (default: results/*-e1-scale-tm*)"
    )
    parser.add_argument("--e2-summary", default="", help="Path to e2_summary.json (harness/e2_summary.py)")
    parser.add_argument("--e3-summary", default="", help="Path to e3_metrics.json")
    parser.add_argument("--e4-summary", default="", help="Path to e4_summary.json (harness/e4_offline.py)")
    parser.add_argument("--out-dir", default="docs/figures", help="Output directory for generated plots")
    parser.add_argument("--lang", choices=["en", "vi"], default="en", help="Label language")
    args = parser.parse_args()

    global LANG
    LANG = args.lang
    if LANG == "vi":
        plt.rcParams.update(
            {
                "font.size": 11,
                "axes.labelsize": 12,
                "axes.titlesize": 12,
                "xtick.labelsize": 11,
                "ytick.labelsize": 11,
                "legend.fontsize": 10,
                "figure.titlesize": 13,
            }
        )

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    e1_runs = [Path(r) for r in args.e1_runs] or sorted(Path("results").glob("*-e1-scale-tm*"))
    if e1_runs:
        plot_e1_scaling(e1_runs, out_dir / "fig_e1_scaling.png")

    e2_summary = Path(args.e2_summary) if args.e2_summary else out_dir / "e2_summary.json"
    if e2_summary.is_file():
        plot_e2_latency(e2_summary, out_dir / "fig_e2_latency.png")

    e3_summary = args.e3_summary
    if not e3_summary:
        default_e3 = out_dir / "e3_summary.json"
        if default_e3.is_file():
            e3_summary = str(default_e3)
            log.info("Auto-discovered E3 summary: %s", e3_summary)

    if e3_summary:
        e3_path = Path(e3_summary)
        plot_e3_confusion_matrix(e3_path, out_dir / "fig_e3_confusion_matrix.png")
        if e3_path.is_file():
            plot_e3_ablation(e3_path, out_dir / "fig_e3_ablation.png")

    e4_summary = Path(args.e4_summary) if args.e4_summary else out_dir / "e4_summary.json"
    if e4_summary.is_file():
        plot_e4_rules_bloom(e4_summary, out_dir / "fig_e4_rules_bloom.png")


if __name__ == "__main__":
    main()
