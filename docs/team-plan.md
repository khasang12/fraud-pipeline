# Team plan: November 2026

Updated 2026-11-02. Target: every deliverable done by **30 Nov**, submitted on **29 Nov**
(course deadline 12 Dec). Living version with the Gantt chart:
[project plan](https://claude.ai/artifact/AaXRhT6GCYWJ7PdAyr7DUf).

The starter kit was finished on 2 Nov, about a week early, so B and C start coding on
3 Nov. Member A takes over the gateway simulator and the experiment harness so B and C can
focus on detectors and the model.

## Milestones

| Date | Milestone | Status |
|---|---|---|
| 2 Nov | Starter kit ready (done): Compose stack, contracts, generator, ClickHouse, Grafana, Flink skeleton, CI, smoke test | Completed |
| 13 Nov | Real detectors and model run end to end | Completed (6 Nov) |
| 16 Nov | Experiments harness & figures (E1 scaling, E2 latency, E3 accuracy, E4 rules) | Completed (6 Nov) |
| 20 Nov | Code freeze, tag `v1.0` | Ready |
| 25 Nov | Report sections and mini-project slides drafted | In Progress |
| 27 Nov | All video segments recorded | Upcoming |
| 29 Nov | Everything submitted | Upcoming |

## Schedule

| Owner | Work | Dates |
|---|---|---|
| A | Gateway simulator, experiment harness | 3–8 Nov |
| A | Full Sparkov run, generator rate check, E1 baseline | 9–13 Nov |
| A | E1 throughput, final run | 16–19 Nov |
| A | Report: intro, infrastructure, final edit | 16–28 Nov |
| A | Merge and upload mini-project video | 27–28 Nov |
| B | Detectors, Bloom filter, `decide()` | 3–12 Nov |
| B | E2 latency, E4 Bloom filter | 16–20 Nov |
| B | Report: related work, design | 18–25 Nov |
| B | Mini-project slides | 21–25 Nov |
| C | Model prototype, offline | 3–8 Nov |
| C | Model in the pipeline, 7-day label delay | 9–13 Nov |
| C | E3 accuracy, all report figures | 16–21 Nov |
| C | Report: evaluation, conclusion | 20–25 Nov |
| C | Merge and upload seminar video | 26–27 Nov |
| All | Seminar slides, own part | 9–20 Nov |
| All | Record own segments | 26–27 Nov |

## Weekly goals

| Week | Member A | Member B | Member C |
|---|---|---|---|
| 0, by 2 Nov | Done: starter kit, CI, smoke test, checkpoint recovery test | Clone the repo, run `make env up smoke` | Clone the repo, run `make env up smoke` |
| 1, 3–8 Nov | Gateway simulator; experiment harness (load sweep, latency capture, `docker stats`) | Velocity and impossible-travel detectors in `flink-job/job/detectors.py` | Explore Sparkov; first River model offline in `flink-job/job/model.py` |
| 2, 9–15 Nov | Full Sparkov run, generator rate check, E1 baseline on the stub job; review B and C pull requests | Bloom blacklist; thresholds in `decide()` with C; real detectors end to end by 13 Nov | Model inside Flink with the 7-day label delay; E3 scoring script |
| 3, 16–22 Nov | Final E1 run; README update; code freeze 20 Nov; start report intro and infrastructure | Run E2 and E4 with the harness; start report related work and design | Run E3; draw every report figure from the harness CSVs; start report evaluation |
| 4, 23–29 Nov | Final report editing and PDF; merge and upload mini-project video | Mini-project slides by 25 Nov | Report evaluation and conclusion by 25 Nov; merge and upload seminar video |
| Weeks 2–3 | Seminar Part 1 slides | Seminar Part 2 slides | Seminar Part 3 slides |
| 26–27 Nov | Record own segments | Record own segments | Record own segments |

## Code ownership

One person in charge (PIC) per feature.

| Feature | PIC | Status |
|---|---|---|
| Compose stack, Kafka, ClickHouse, Grafana (done) | A | Completed |
| Generator and Sparkov replay (done) | A | Completed |
| Starter kit, CI and smoke test (done) | A | Completed |
| Gateway simulator and `decisions` round trip | A | Completed |
| Experiment harness: load sweep, latency capture | A | Completed |
| Flink rule detectors (velocity, impossible travel) | B | Completed |
| Bloom blacklist | B | Completed |
| `decide()` thresholds, with input from C | B | Completed |
| River model with label delay | C | Completed |
| E3 scoring script and all report figures | C | Completed |
