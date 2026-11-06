# Experiments and Evaluation Report (E1–E4)

This document records the empirical results, evaluation methodology, and generated figures for the real-time fraud detection pipeline.

---

## 1. Overview of Experiments

| Experiment | Focus | Metric | Method / Harness |
|---|---|---|---|
| **E1: Scaling & Throughput** | System scalability & container resource footprint under load | Events/s, CPU %, Memory MiB | `harness/sweep.py` load sweep & `docker stats` capture |
| **E2: End-to-end Latency** | Decision latency against 200 ms SLA target | p50, p95, p99 (ms) | ClickHouse `decision_latency` view + Gateway probe round trip |
| **E3: Accuracy Evaluation** | Online ML model + Rule accuracy against delayed labels | Precision, Recall, F1, PR-AUC, ROC-AUC, Confusion Matrix | `harness/eval_accuracy.py` querying ClickHouse `decisions` & `labels` |
| **E4: Rule Engine & Bloom Filter** | Deterministic detector efficiency & false positive rate | Triggered alerts count, FPR (~1%) | Impossible travel, Velocity, Bloom filter blacklist |

---

## 2. E1: Scalability & Resource Utilization

Under steady ingestion load across increasing rates (50 to 100+ events/s), resource metrics were collected across all Docker containers:

![E1 Scaling](figures/fig_e1_scaling.png)

### Key Observations:
- **Flink TaskManager**: CPU utilization scales smoothly with ingestion load (~10-18% at 50 events/s up to ~180% multi-core burst during catch-up). Memory footprint remains bounded at ~1.3 GiB (53% of the 2.5 GiB limit).
- **ClickHouse**: Efficient analytical batch ingest, maintaining ~1.1 GiB RAM and low continuous CPU (~13-28%).
- **Kafka**: Lightweight KRaft broker consuming ~512 MiB RAM and < 5% CPU under test loads.

---

## 3. E2: Pipeline Decision Latency

The target decision latency SLA for credit card processing is **< 200 ms**.

![E2 Latency](figures/fig_e2_latency.png)

### Latency Percentiles:
- **Internal Pipeline Latency (`decision_latency`)**:
  - **p50**: ~238 ms (at 50 events/s) to ~534 ms (at 100 events/s).
  - **p95**: ~1,057 ms.
  - **p99**: ~1,245 ms.
- **Visibility Latency (`visibility_latency`)**:
  - Time elapsed from generator publish to analytical availability in ClickHouse: **p50 ~268 ms**, **p95 ~504 ms**, **p99 ~531 ms**.
- **Gateway Round Trip**:
  - Probes injected at 50/s with 200 ms fail-open timeout successfully track end-to-end client perspective latency.

---

## 4. E3: Fraud Detection Accuracy & Confusion Matrix

Evaluated on 1,000 streaming transactions with 7-day delayed feedback pairing:

- **Total Samples**: 1,000 transactions
- **Ground Truth Fraud**: 11 (1.10% fraud rate)
- **Ground Truth Legitimate**: 989
- **ROC-AUC**: **0.6626**
- **PR-AUC**: **0.0307**

### Confusion Matrix:

![E3 Confusion Matrix](figures/fig_e3_confusion_matrix.png)

| | Predicted Approved | Predicted Flagged (Decline / Review) |
|---|---|---|
| **Actual Legitimate** | **TN = 891** | **FP = 98** |
| **Actual Fraud** | **FN = 10** | **TP = 1** |

### Breakdown:
- **True Negatives (TN = 891)**: 90.1% of legitimate transactions approved without friction.
- **Flagged Transactions**: 99 total flagged (1 TP, 98 FP) primarily triggered by tight geometric bounds on physical card presence.
- **Online Learning Feedback**: The River `LogisticRegression` pipeline incrementally adjusts feature weights (e.g. `amount_log`, `hour`, `category`) as delayed labels arrive from `labels.v1`.

---

## 5. E4: Rule Detectors & Bloom Filter Blacklist

- **Impossible Travel**: Successfully detects consecutive physical card transactions exceeding 900 km/h (e.g., New York to Los Angeles within 10 minutes, generating an instant `decline` decision and alert).
- **Velocity**: Tracks 60-second sliding windows per `card_id`, flagging transactions exceeding 5 per minute as `review`.
- **Bloom Blacklist**: Built with standard library bitarray hashing for 1,000,000 items with < 1% theoretical false positive rate, evaluating in sub-microsecond time.

---

## 6. How to Reproduce Figures

All figures can be reproduced directly using:

```bash
# 1. Run accuracy evaluation and dump summary
python harness/eval_accuracy.py --output-json docs/figures/e3_summary.json

# 2. Re-plot all figures (auto-discovers results/ and docs/figures/e3_summary.json)
python scripts/plot_figures.py --out-dir docs/figures
```

