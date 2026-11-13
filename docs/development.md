# Development guide

For team members changing code. Start with the [README](../README.md), and see the
[runbook](../RUNBOOK.md) for operations.

## Implementation Status for Members B and C

| Who | File / Component | Deliverable | Status |
|---|---|---|---|
| B | `flink-job/job/detectors.py` | `velocity` (more than 4 in a 1 h sliding window), `impossible_travel` (Haversine > 900 km/h), and `blacklist` (BloomFilter: 1M cards, ~1% FPR). Pure Python, unit tests in `tests/unit/test_detectors.py`. | **Done** |
| B | `flink-job/job/decision.py` | `decide()` thresholds: rule hits (`blacklist`, `velocity`, `impossible_travel` -> `review`; spec D17, D20) and score (`score >= 0.65` -> `decline`, `score >= 0.10` -> `review`; spec D19). | **Done** |
| C | `flink-job/job/model.py` | `score(txn)` and `learn(label)` (online logistic regression, standard library only: running standard scaling, one-hot category, SGD with L2; see spec D16). Lazy initialization, delayed feedback FIFO buffer (50k entries) matching 7-day delayed `labels.v1`. | **Done** |
| C | `harness/eval_accuracy.py` | E3 accuracy scoring script: queries ClickHouse, calculates TP/FP/TN/FN, Precision, Recall, F1, PR-AUC, ROC-AUC. Run with `make eval-e3`. | **Done** |
| C | `scripts/plot_figures.py` | Experiment plotting script generating `fig_e1_scaling.png`, `fig_e2_latency.png`, `fig_e3_confusion_matrix.png`, `fig_e3_ablation.png`, and `fig_e4_rules_bloom.png` in `docs/figures/`. | **Done** |

The blacklist is read at operator start from `BLACKLIST_FILE` (one hashed `card_id` per
line). It is unset by default, so the filter is empty and the `blacklist` rule never fires.
Set `BLACKLIST_FILE=/data/blacklist.txt` in `.env` to turn it on (spec D20).

Member A owns the gateway simulator (`gateway/gateway.py`, `make gateway`) and the
experiment harness (`harness/sweep.py`, `make sweep`). B runs E2 and E4 with the harness,
and C runs E3. Dates and owners are in [team-plan.md](team-plan.md).

Gateway probes use `gw-` ids and `gw-card-*` cards, and they land in ClickHouse with no
labels. Filter out `transaction_id LIKE 'gw-%'` when scoring accuracy (E3).

The flow inside Flink is in `flink-job/job/main.py` (`FraudFunction`). You should not need
to touch it. To add a detector, add it to `DETECTORS` and it gets its own keyed state.

## Workflow for a change

```sh
make test lint                                  # unit + contract tests, ruff, mypy
docker compose build jobmanager && make reset && make up && make smoke   # after editing flink-job/
```

Tests to extend: `tests/unit/test_job.py` (detectors, decide), `tests/contract/` (schemas).

## Repo layout

```
contracts/      JSON Schemas + the shared `contracts` Python package (stdlib only)
generator/      replay.py: CSV to Kafka, rate limit, label delay, demo scenario
gateway/        gateway.py: probes at 50/s, waits 200 ms per decision, fails open
harness/        sweep.py: load sweep, latency capture, docker stats into results/
flink-job/      Dockerfile, submit.sh, job/{main,detectors,decision,model}.py
clickhouse/     init SQL: Kafka engines, MVs, tables, latency views
grafana/        provisioning + dashboards/build_dashboard.py, which generates fraud.json
kafka/          create-topics.sh
data/sample/    synthetic sample + the script that makes it
tests/          unit, contract, integration (smoke)
```

## Design notes worth knowing

- **PyFlink runs in thread mode** (`python.execution-mode: thread`). In the default process
  mode, every Python call crosses gRPC in batches, which measured 1–5 s latency here.
- **PyFlink has no Linux arm64 wheel**, so on Apple Silicon the Flink image compiles it
  (about 7 minutes, once). x86 machines use the wheel.
- **card_id is an HMAC** of the card number with `CARD_HASH_KEY`, not a plain SHA-256. Card
  numbers come from a small space, so a plain hash can be reversed. Personal fields are
  dropped in the generator.
- **At-least-once sinks.** Duplicates are expected after a restart. ClickHouse's
  `ReplacingMergeTree` collapses them on `transaction_id`. Query with `FINAL` for exact
  counts.
- **Decisions are written without a Kafka key** (Flink's default partitioner). Consumers
  read all partitions, so nothing depends on the key.
- Deviations from the team spec are listed in [spec.md](spec.md) section 9.

## What has been measured

On a MacBook (Apple Silicon, 11 CPU), Docker Desktop with 8 GB, `FLINK_PARALLELISM=1`, the
1,000-row sample, stub detectors. These are single runs, not the E1/E2 experiments.

| Check | Result |
|---|---|
| Decision latency at 200 events/s | p50 10 ms, p95 15 ms, p99 146 ms |
| Visibility latency (send to queryable in ClickHouse) at 200/s | p50 ~290 ms, p95 ~700 ms to 1.5 s |
| Generator, `RATE=0`, 1,000 rows | ~9,800 events/s (too short to call sustained) |
| Kill the TaskManager mid-replay | job restored from its last checkpoint; all 1,000 decisions arrived, 312 duplicates collapsed in ClickHouse |

Sustained 10k events/s (E1) and real-model latency are not measured yet.
