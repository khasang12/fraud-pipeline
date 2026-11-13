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
| E3: Accuracy | C | Model + rules against 7-day delayed labels, plus rules-only and model-only ablation | Precision, recall, F1, PR-AUC, ROC-AUC, confusion matrix | `make eval-e3` (joins ClickHouse `decisions` and `labels`) |
| E4: Rules and Bloom filter | B | Detector alert rates, Bloom filter FPR | Alerts per rule, FPR | Full replay with `BLACKLIST_FILE` loaded |

## Known risks to check during the full runs

- Impossible travel uses Sparkov merchant coordinates (`merch_lat`, `merch_long`), which
  sit up to about 1 degree from the cardholder's home. Two card-present transactions
  minutes apart can exceed 900 km/h without fraud. Measured on fraudTrain: 1.55% of rows
  alert at 1.1% precision, so the rule only sends to review (spec D17).
- The model is not in Flink state (spec D14). A TaskManager restart during an E3 run
  resets it, so restart the run instead.
- `blacklist` needs a file of hashed `card_id`s (spec D15); without one E4 has no hits.
- Do not load `data/blacklist.txt` during an E3 run. A blacklisted card is flagged on every
  transaction, legitimate ones included, and `BLACKLIST` hard-declines: with half the fraud
  cards listed, 38% of fraudTrain rows are declined.

## E4 results (offline)

`make e4 DATA=data/raw/fraudTrain.csv` replays fraudTrain (1,296,675 rows, 0.58% fraud)
through the job's own detectors and Bloom filter, without Flink. The blacklist holds half of
the 762 fraud cards (381, seed 12). Run once with only those cards, and once with 999,000
decoy ids added to bring the filter near its 1M design load. Output:
`docs/figures/e4_summary.json`.

Bloom filter (9,585,058 bits, 7 hashes):

| Entries | FPR, 1M random probes | Unlisted real cards hit | Load time |
|---|---|---|---|
| 381 | 0.000% | 0 of 602 | about 0 s |
| 999,381 | 0.994% | 3 of 602 (2,054 rows) | 4.5 s |

The measured FPR matches the 1% design target. The bit array is 1.2 MB per operator.

Alerts per rule (rules from spec D17):

| Rule | Alerts | Share of rows | Precision |
|---|---|---|---|
| BLACKLIST | 492,752 | 38.0% | 0.77% |
| IMPOSSIBLE_TRAVEL | 20,150 | 1.55% | 1.13% |
| VELOCITY | 595 | 0.046% | 21.3% |

The filter works as designed, but a card-level blacklist has no signal on a replay: most of a
fraud card's transactions are legitimate, so precision is close to the 0.58% base rate. A
real blacklist would take effect only after the card is reported. So `BLACKLIST` sends to
review, not decline, and E1-E3 run with `BLACKLIST_FILE` unset (spec D20, issue #15).
Impossible travel is limited by the data, since Sparkov has no real travel (spec D17).

## Reproduce

```bash
# E3 summary from ClickHouse
poetry run python harness/eval_accuracy.py --output-json docs/figures/e3_summary.json

# E4 alerts per rule and Bloom FPR, offline (no stack needed)
make e4 DATA=data/raw/fraudTrain.csv

# All figures (newest results/<run> plus docs/figures/e3_summary.json)
poetry run python scripts/plot_figures.py --out-dir docs/figures
```
