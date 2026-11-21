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
| E4: Rules and Bloom filter | B | Detector alert rates, Bloom filter FPR | Alerts per rule, FPR | `make e4 DATA=data/raw/fraudTrain.csv` (offline, builds its own blacklist) |

## Known risks to check during the full runs

- Impossible travel uses Sparkov merchant coordinates (`merch_lat`, `merch_long`), which
  sit up to about 1 degree from the cardholder's home. Two card-present transactions
  minutes apart can exceed 900 km/h without fraud. Measured on fraudTrain: 1.55% of rows
  alert at 1.1% precision, so the rule only sends to review (spec D17).
- The model is not in Flink state (spec D14). A TaskManager restart during an E3 run
  resets it, so restart the run instead.
- Keep `BLACKLIST_FILE` unset during E1-E3 runs (the default, spec D20). A blacklisted card
  is flagged on every transaction, legitimate ones included: with half the fraud cards
  listed, 38.0% of fraudTrain rows alert and go to review.

## E1 baseline (2026-11-13)

Setup: `main` at `cc7468a`, `FLINK_PARALLELISM=1` (one TaskManager, 3 CPUs), default
limits from `.env`, blacklist off. Docker Desktop VM on an Apple Silicon Mac with nothing
else running in the VM (another Compose project was stopped for these runs).

### Full Sparkov run

All of `fraudTrain.csv` replayed once on a fresh stack (`make reset`) at a 2,500/s target:

| Check | Result |
|---|---|
| Transactions, decisions, labels | 1,296,675 each; no duplicate decisions |
| Dead letters | 0 |
| Fraud labels | 7,506 (matches the dataset) |
| Replay time | 564 s (generator averaged 2,334/s) |
| Decisions | 1,267,281 approve, 28,898 review, 496 decline |
| Alerts | 20,150 `IMPOSSIBLE_TRAVEL`, 595 `VELOCITY` |

Decision latency was p50 30–47 ms and p95 260–400 ms in most minutes. For about 5 minutes
in the middle, p95 rose to 31 s, and the generator's send rate dropped at the same time, which
points to CPU contention in the VM (the other Compose project was still running for this run).
Whole-run p95 was 19 s because of that window, so this run is evidence for correctness, not
for latency.
E3 below scores the decisions and labels from this same run.

### Load sweep, 3 repeats

`make sweep RATES=1000,2500,5000,10000 STEP=60` on `fraudTrain.csv`, each repeat on a fresh
stack. Each step continues from the previous step's rows, so no event is replayed. Median
of 3 repeats, with the range in brackets; gateway probes are 3,000 per step at 50/s:

| Target/s | Generator achieved/s | Kept up | Decision p50 | Decision p95 | Gateway fail-open |
|---|---|---|---|---|---|
| 1,000 | 969 (925–973) | 3 of 3 | 11 ms (10–11) | 182 ms (145–1,049) | 151 (98–554) |
| 2,500 | 2,442 (2,261–2,443) | 2 of 3 | 35 ms (20–1,382) | 530 ms (308–5,915) | 674 (354–2,347) |
| 5,000 | 4,690 (4,368–4,753) | 0 of 3 | 17.7 s | 33.3 s | 2,799 |
| 10,000 | 9,391 (9,316–9,397) | 0 of 3 | 60.5 s | 113.5 s | 2,908 |

Findings:

- **Sustained capacity is about 3,000–3,300 decisions/s** at parallelism 1: rows sent minus
  the backlog left when the replay stopped, divided by the replay time, gives 2,897–3,051/s at
  5k and 3,203–3,352/s at 10k across the six runs. Labels flow alongside, so the `fraud`
  operator handles about twice that many messages.
- **2.5k/s is the edge**: it kept up in 2 of 3 repeats. 1k/s keeps up with p50 near 10 ms,
  but p95 varies from 145 ms to 1 s between repeats.
- **The generator is not the limit**: it reaches 9.3–9.4k/s while the job falls behind.
- **The bottleneck is PyFlink thread mode**: the job logic costs about 100 µs per
  transaction and label in plain Python, about 5 times less than the job achieves. Removing
  the unused watermark operators gave +58% (spec D18). Extra slots in the same TaskManager
  share one Python interpreter and its GIL, so reaching 10k/s needs more TaskManagers, which
  is the next E1 step.

Raw data (git-ignored): `results/20261113T023505Z-e1-baseline-r1/`, `...024344Z-e1-baseline-r2/`
and `...025239Z-e1-baseline-r3/`, each with `steps.csv`, `backlog.csv`, `docker_stats.csv`
and `meta.json`.

### Scaling with TaskManagers (2026-11-13)

One run per configuration on `b47103d` plus the `TM_REPLICAS` change, with the other
Compose project stopped. Every TaskManager gets the same resources: `TM_MEM=1400m`,
`TM_CPUS=2`, `TASK_SLOTS=1`, and `FLINK_PARALLELISM` equal to the number of TaskManagers. The
VM has 11 CPUs and 7.65 GiB, which caps it at 3 TaskManagers. Sweep:
`RATES=2500,5000,7500,10000 STEP=45`; gateway probes are 2,250 per step.

```bash
export TM_REPLICAS=2 FLINK_PARALLELISM=2 TASK_SLOTS=1 TM_MEM=1400m TM_CPUS=2
make reset up
make sweep LABEL=e1-scale-tm2 RATES=2500,5000,7500,10000 STEP=45
```

Sustained throughput is rows sent minus the backlog left when the replay stopped, divided by
the replay time, taken from the steps where the job fell behind:

| TaskManagers | Highest rate kept up | Sustained decisions/s | vs. 1 TM |
|---|---|---|---|
| 1 | none (fell behind even at 2.5k) | 3,046–3,425 | 1.0× |
| 2 | 5,000 | 5,620–5,794 | about 1.8× |
| 3 | 7,500 | at least 7,238 | at least 2.2× |

Per step, 3 TaskManagers:

| Target/s | Generator achieved/s | Kept up | Decision p50 | Decision p95 | Gateway fail-open |
|---|---|---|---|---|---|
| 2,500 | 2,093 | yes | 30 ms | 453 ms | 493 / 2,250 |
| 5,000 | 3,705 | yes | 11 ms | 5.2 s | 259 / 2,250 |
| 7,500 | 6,409 | yes | 630 ms | 4.3 s | 1,658 / 2,250 |
| 10,000 | 7,772 | no | 3.2 s | 14.0 s | 2,042 / 2,250 |

**Reported E1 result: at least 7,200 decisions/s with 3 TaskManagers** on one laptop
(about 3,200 per TaskManager). The team chose this over a 4-TaskManager run, which needs more
memory than the Docker VM has.

Findings:

- **Throughput scales close to linearly with TaskManagers**, which confirms the single-GIL
  limit: each TaskManager is its own Python interpreter. 3 TaskManagers reach at least
  7.2k decisions/s, against about 3.2k for one.
- **The 3-TaskManager figure is a lower bound.** At the 10k step the generator only achieved
  7,772/s because it shares the VM's 11 CPUs with three TaskManagers, Kafka and ClickHouse. The
  job processed 93% of what it received.
- **Keeping up does not mean meeting the 200 ms target.** With 3 TaskManagers, p95 was 4–5 s
  at 5k and 7.5k/s even though the backlog cleared. That is an E2 question.
- **The 1-TaskManager run fell behind at 2.5k/s**, unlike the baseline (kept up in 2 of 3).
  It had 2 CPUs and 1.4 GB instead of 3 CPUs and 2.5 GB, so the two sets of numbers are not
  directly comparable.
- **10k/s on one machine** would likely need 4 TaskManagers and more memory for the VM, or the
  generator on a separate machine. These are single runs, and `main` has since changed
  `decide()` (PR #19), which should not affect throughput.

Raw data (git-ignored): `results/20261113T031408Z-e1-scale-tm1/`, `...032216Z-e1-scale-tm2/`
and `...032828Z-e1-scale-tm3/`. Each `meta.json` records the overrides above.

Figure: `docs/figures/fig_e1_scaling.png` (processed rate and decision p95 per step, one line
per TaskManager count, drawn from these three runs).

## E2 latency (2026-11-13)

Setup: `make e2` at `b384f85` (`main` at `cd49280` plus the E2 tooling), `FLINK_PARALLELISM=1`
with one TaskManager (3 CPUs), default limits from `.env`, blacklist off. Nothing else ran in
the Docker VM. Three sweeps, each on a fresh stack (`make reset up`), of
`RATES=250,500,1000,1500,2000,2500,3000 STEP=120` over `fraudTrain.csv`, each step
continuing from the previous step's rows. The gateway sends 6,000 probes per step (50/s)
and fails open after 200 ms. Output: `docs/figures/e2_summary.json` and
`fig_e2_latency.png`.

Median of 3 repeats; decision p99 range in brackets. Burst seconds are the seconds in a
step whose decision p99 exceeded 1 s, one count per repeat:

| Rate/s | Input/s | Kept up | Decision p50 | p95 | p99 | Gateway p99 | Fail-open (of 6,000) | Visibility p50 | Burst s |
|---|---|---|---|---|---|---|---|---|---|
| 250 | 247 | 3/3 | 10 ms | 28 ms | 104 ms (50–1,218) | 91 ms | 11 | 274 ms | 12, 0, 0 |
| 500 | 495 | 3/3 | 10 ms | 34 ms | 98 ms (41–585) | 116 ms | 30 | 276 ms | 5, 0, 0 |
| 1,000 | 988 | 3/3 | 9 ms | 37 ms | 137 ms (106–1,400) | 122 ms | 20 | 274 ms | 6, 0, 0 |
| 1,500 | 1,476 | 3/3 | 10 ms | 90 ms | 488 ms (134–3,768) | 503 ms | 194 | 276 ms | 15, 0, 0 |
| 2,000 | 1,932 | 3/3 | 17 ms | 518 ms | 688 ms (283–3,673) | 696 ms | 1,434 | 285 ms | 34, 1, 0 |
| 2,500 | 2,424 | 3/3 | 41 ms | 1,589 ms | 2,394 ms (441–10,337) | 2,401 ms | 1,644 | 277 ms | 91, 16, 0 |
| 3,000 | 2,890 | 2/3 | 298 ms | 780 ms | 995 ms (821–32,822) | 1,014 ms | 4,169 | 280 ms | 2, 126, 8 |

Findings:

- **The 200 ms target holds up to 1,000 events/s.** Median p95 stays under 40 ms and
  median p99 at 98–137 ms. At 1,500/s p95 is still 90 ms but p99 (488 ms) misses the
  target.
- **The knee is between 1,500 and 2,000 events/s.** That is about 45-67% of the sustained
  3,000-3,300 transactions/s from the E1 baseline, which was measured with labels flowing
  alongside, so the job is not yet saturated: queueing delay and slow bursts grow fast as
  utilisation rises. From 2,000/s p95 exceeds 500 ms and the gateway fails open on 24% or
  more of probes.
- **Tails come in bursts, not steadily.** Slow seconds cluster in runs of several seconds,
  with no 10 s rhythm, so checkpoints are not the main cause. Repeat 1 had bursts from its
  first step on and higher CPU in every container (TaskManager 113% against 87–90%, Kafka
  100% against 78–79%), while repeats 2 and 3 had almost none below 2,500/s. The cause of
  repeat 1's bursts was not found. This is why the table reports medians.
- **Visibility latency is flat at about 275 ms** at every rate. That path (Kafka to a
  queryable ClickHouse row) is set by ClickHouse's Kafka engine flush, not by load.
- Above 2,000/s the numbers vary widely between repeats (3,000/s p99 ranged from 0.8 s to
  33 s), so they show overload, not a stable operating point.

An earlier set of 3 repeats ran while another Compose project (Kafka, Redis, LocalStack)
was also running in the VM. Its tails were several times larger, with p99 at 1,000/s of
554 ms, so it is not used here.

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

# E2 latency: 3 sweeps on fresh stacks (resets the stack) + docs/figures/e2_summary.json
make e2

# E4 alerts per rule and Bloom FPR, offline (no stack needed)
make e4 DATA=data/raw/fraudTrain.csv

# All figures: E1 from results/*-e1-scale-tm* (git-ignored), E2-E4 from docs/figures/*_summary.json
poetry run python scripts/plot_figures.py --out-dir docs/figures
```

Figures in `docs/figures/` are committed, because `results/` is git-ignored and the report
needs the PNGs. Commit a PNG only when it comes from a full run, together with the summary
JSON or run it was drawn from.
