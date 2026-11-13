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

## E3 results

Fresh stack (`make reset`, `make up`) at commit `cc7468a`, then all of fraudTrain
(1,296,675 rows, 7,506 fraud, 0.58%) replayed at 2,500 events/s with labels 7 days late in
event time. `BLACKLIST_FILE` unset (spec D20). Every transaction got exactly one decision,
the DLQ stayed empty, and the TaskManager did not restart (spec D14). Thresholds: review at
score >= 0.10, decline at >= 0.65 (spec D19). Output: `docs/figures/e3_summary.json`,
`fig_e3_confusion_matrix.png`, `fig_e3_ablation.png`.

Model score: PR-AUC 0.216, ROC-AUC 0.825. The scores include the first week, before any
label has arrived, so they sit slightly below the offline tuning run (PR-AUC 0.245), which
leaves that week out.

| Prediction | Precision | Recall | F1 | FPR |
|---|---|---|---|---|
| Rules only (any rule alert) | 1.66% | 4.54% | 0.024 | 1.57% |
| Model only (score >= 0.10) | 29.84% | 35.62% | 0.325 | 0.49% |
| Combined, review or decline | 9.90% | 38.76% | 0.158 | 2.05% |
| Combined, decline only | 56.45% | 3.73% | 0.070 | 0.02% |

Decisions: 1,267,281 approve (4,597 fraud missed), 28,898 review (2,629 fraud), 496 decline
(280 fraud).

The model does most of the work. The rules add 3.1 points of recall (235 frauds the model
scored below 0.10) but about 20,200 false positives, so combined precision falls from 30% to
10%. Nearly all of that cost is impossible travel: 19,908 rows flagged by it alone, 176 of
them fraud (0.9%), because Sparkov merchant coordinates are not real locations (spec D17).
Velocity alone is cheaper: 377 rows, 52 fraud (14%). The model is weak on its own as well:
its features are per transaction only, with no per-card history such as amount against the
card's average.

### Rule policy (offline)

`harness/tune_thresholds.py` replays fraudTrain through the job's detectors and model without
Flink and compares ways to combine them (1,284,569 rows scored after a 7-day warm-up, 7,455
fraud). Its "any rule reviews" row is what `decide()` does, and it matches the pipeline run
above within 2 points.

| Policy, flagged = review or decline | Flagged | Precision | Recall | F1 |
|---|---|---|---|---|
| Model only (score >= 0.10) | 8,890 | 31.6% | 37.7% | 0.344 |
| Any rule reviews (as built) | 29,182 | 10.4% | 40.7% | 0.166 |
| Travel dropped, velocity still reviews | 9,408 | 30.4% | 38.4% | 0.340 |
| Travel only with score >= 0.03 | 9,687 | 30.0% | 38.9% | 0.339 |
| Travel only with score >= 0.05 | 9,522 | 30.3% | 38.7% | 0.340 |

On this data, impossible travel should not send to review on its own: dropping it triples
precision for 2 points of recall. The prototype keeps it, because the weakness comes from
Sparkov's synthetic merchant coordinates (spec D17), not from the rule. On real card data
the rule would be expected to carry signal.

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

Figures in `docs/figures/` are committed, because `results/` is git-ignored and the report
needs the PNGs. Commit a PNG only when it comes from a full run, together with the summary
JSON or run it was drawn from.
