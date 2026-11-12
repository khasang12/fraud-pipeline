# Experiments (E1–E4)

How each experiment is run and reproduced. Results go here only after the full Sparkov
runs, generated from the harness CSVs and `eval_accuracy.py` output. Early numbers from
the 1,000-row sample (11 fraud cases, at most 100 events/s) are not reported: they are too
small for accuracy metrics and far below the 10k events/s target.

## Overview

| Experiment | Owner | Focus | Metric | Method |
|---|---|---|---|---|
| E1: Throughput | A | Scaling and container footprint under load | Events/s, CPU %, memory MiB | `make sweep` (load sweep + `docker stats`) |
| E2: Latency | B | Decision latency against the 200 ms target | p50, p95, p99 (ms) | ClickHouse `decision_latency` view + `make gateway` round trip |
| E3: Accuracy | C | Model + rules against 7-day delayed labels | Precision, recall, F1, PR-AUC, ROC-AUC, confusion matrix | `make eval-e3` (joins ClickHouse `decisions` and `labels`) |
| E4: Rules and Bloom filter | B | Detector alert rates, Bloom filter FPR | Alerts per rule, FPR | Full replay with `BLACKLIST_FILE` loaded |

## Known risks to check during the full runs

- Impossible travel uses Sparkov merchant coordinates (`merch_lat`, `merch_long`), which
  sit up to about 1 degree from the cardholder's home. Two card-present transactions
  minutes apart can exceed 900 km/h without fraud. Measured on fraudTrain: 1.55% of rows
  alert at 1.1% precision, so the rule only sends to review (spec D17).
- The model is not in Flink state (spec D14). A TaskManager restart during an E3 run
  resets it, so restart the run instead.
- `blacklist` needs a file of hashed `card_id`s (spec D15); without one E4 has no hits.

## Reproduce

```bash
# E3 summary from ClickHouse
poetry run python harness/eval_accuracy.py --output-json docs/figures/e3_summary.json

# All figures (newest results/<run> plus docs/figures/e3_summary.json)
poetry run python scripts/plot_figures.py --out-dir docs/figures
```
