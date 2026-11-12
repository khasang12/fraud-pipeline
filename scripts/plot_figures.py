"""Generate publication-ready figures for Experiments E1-E4 (owner: Member C).

Generates:
  - fig_e1_scaling.png: Throughput vs CPU / Memory from docker_stats & steps
  - fig_e2_latency.png: p50 / p95 / p99 decision & visibility latency across rates
  - fig_e3_confusion_matrix.png: Visual confusion matrix (Flagged vs Actual)
"""

from __future__ import annotations

import argparse
import csv
import json
import logging
from collections import defaultdict
from pathlib import Path

import matplotlib.pyplot as plt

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


def plot_e1_scaling(stats_csv: Path, out_path: Path) -> None:
    if not stats_csv.is_file():
        log.warning("File %s does not exist. Skipping E1 scaling plot.", stats_csv)
        return

    # container -> rate -> list of cpu_pct
    cpu_by_container: dict[str, dict[int, list[float]]] = defaultdict(lambda: defaultdict(list))
    mem_by_container: dict[str, dict[int, list[float]]] = defaultdict(lambda: defaultdict(list))

    with stats_csv.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            container = row["container"]
            # Normalize container name: e.g. fraud-taskmanager-1 -> taskmanager
            short_name = container.replace("fraud-", "").rsplit("-", 1)[0]
            rate = int(row.get("target_rate") or row.get("rate") or 0)
            cpu = float(row.get("cpu_pct") or 0.0)
            mem = float(row.get("mem_mib") or 0.0)

            cpu_by_container[short_name][rate].append(cpu)
            mem_by_container[short_name][rate].append(mem)

    if not cpu_by_container:
        return

    key_services = [s for s in ("taskmanager", "clickhouse", "kafka") if s in cpu_by_container]
    if not key_services:
        key_services = list(cpu_by_container.keys())[:3]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

    for svc in key_services:
        rates = sorted(cpu_by_container[svc].keys())
        avg_cpu = [sum(cpu_by_container[svc][r]) / len(cpu_by_container[svc][r]) for r in rates]
        avg_mem = [sum(mem_by_container[svc][r]) / len(mem_by_container[svc][r]) for r in rates]

        ax1.plot(rates, avg_cpu, marker="o", label=svc, linewidth=2)
        ax2.plot(rates, avg_mem, marker="s", label=svc, linewidth=2)

    ax1.set_xlabel("Replay Rate (events/s)")
    ax1.set_ylabel("Average CPU Usage (%)")
    ax1.set_title("E1: CPU Utilization vs. Ingestion Load")
    ax1.legend()

    ax2.set_xlabel("Replay Rate (events/s)")
    ax2.set_ylabel("Memory Usage (MiB)")
    ax2.set_title("E1: Memory Footprint vs. Ingestion Load")
    ax2.legend()

    plt.tight_layout()
    plt.savefig(out_path, dpi=300)
    plt.close()
    log.info("Saved E1 scaling figure to %s", out_path)


def plot_e2_latency(steps_csv: Path, out_path: Path) -> None:
    if not steps_csv.is_file():
        log.warning("File %s does not exist. Skipping E2 latency plot.", steps_csv)
        return

    rates: list[int] = []
    dec_p50: list[float] = []
    dec_p95: list[float] = []
    dec_p99: list[float] = []
    gw_p50: list[float] = []
    gw_p99: list[float] = []

    with steps_csv.open(newline="") as f:
        reader = csv.DictReader(f)
        for row in reader:
            rates.append(int(row.get("target_rate") or row.get("rate") or 0))
            dec_p50.append(float(row.get("decision_p50_ms") or row.get("dec_p50") or 0.0))
            dec_p95.append(float(row.get("decision_p95_ms") or row.get("dec_p95") or 0.0))
            dec_p99.append(float(row.get("decision_p99_ms") or row.get("dec_p99") or 0.0))
            gw_p50.append(float(row.get("gateway_p50_ms") or row.get("gw_p50") or 0.0))
            gw_p99.append(float(row.get("gateway_p99_ms") or row.get("gw_p99") or 0.0))

    if not rates:
        return

    plt.figure(figsize=(8, 5))
    plt.plot(rates, dec_p50, marker="o", label="Decision p50 (internal)", color="#1f77b4", linewidth=2)
    plt.plot(rates, dec_p95, marker="s", label="Decision p95 (internal)", color="#ff7f0e", linewidth=2)
    plt.plot(rates, dec_p99, marker="^", label="Decision p99 (internal)", color="#d62728", linewidth=2)
    if any(gw_p99):
        plt.plot(rates, gw_p99, marker="x", label="Gateway p99 (round-trip)", color="#9467bd", linestyle=":")

    plt.axhline(y=200, color="red", linestyle="--", alpha=0.7, label="200 ms SLA Target")
    plt.xlabel("Replay Rate (events/s)")
    plt.ylabel("Latency (ms)")
    plt.title("E2: Pipeline Decision Latency vs. Ingestion Load")
    plt.legend(loc="upper left")
    plt.tight_layout()
    plt.savefig(out_path, dpi=300)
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
    cax = ax.matshow(matrix, cmap="Blues", alpha=0.8)
    fig.colorbar(cax)

    for i in range(2):
        for j in range(2):
            val = matrix[i][j]
            lbl = labels[i][j]
            ax.text(
                j, i, f"{lbl}\n{val:,}", ha="center", va="center", color="black", fontsize=13, weight="bold"
            )

    ax.set_xticks([0, 1])
    ax.set_yticks([0, 1])
    ax.set_xticklabels(["Approved", "Flagged (Review/Decline)"])
    ax.set_yticklabels(["Legitimate", "Fraud"])
    ax.set_xlabel("Pipeline Decision", labelpad=10)
    ax.set_ylabel("Ground Truth Label", labelpad=10)
    ax.set_title("E3: Confusion Matrix (Flagged vs Ground Truth)", pad=15)
    plt.tight_layout()
    plt.savefig(out_path, dpi=300)
    plt.close()
    log.info("Saved E3 confusion matrix to %s", out_path)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    parser = argparse.ArgumentParser(description="Generate experiment charts")
    parser.add_argument(
        "--run-dir", default="", help="Path to harness results directory (e.g. results/<run>)"
    )
    parser.add_argument("--e3-summary", default="", help="Path to e3_metrics.json")
    parser.add_argument("--out-dir", default="docs/figures", help="Output directory for generated plots")
    args = parser.parse_args()

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    run_dir = args.run_dir
    if not run_dir:
        # Auto-discover newest run in results/
        results_root = Path("results")
        if results_root.is_dir():
            runs = sorted(results_root.glob("20*"))
            if runs:
                run_dir = str(runs[-1])
                log.info("Auto-discovered newest results run: %s", run_dir)

    if run_dir:
        run_path = Path(run_dir)
        steps_csv = run_path / "steps.csv"
        plot_e2_latency(steps_csv, out_dir / "fig_e2_latency.png")

        stats_csv = run_path / "docker_stats.csv"
        plot_e1_scaling(stats_csv, out_dir / "fig_e1_scaling.png")

    e3_summary = args.e3_summary
    if not e3_summary:
        default_e3 = out_dir / "e3_summary.json"
        if default_e3.is_file():
            e3_summary = str(default_e3)
            log.info("Auto-discovered E3 summary: %s", e3_summary)

    if e3_summary:
        e3_path = Path(e3_summary)
        plot_e3_confusion_matrix(e3_path, out_dir / "fig_e3_confusion_matrix.png")


if __name__ == "__main__":
    main()
