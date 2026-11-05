# Real-time fraud detection pipeline (HK261 Group 12)

A Kappa-architecture prototype that runs on one laptop. Card transactions stream through
Kafka into a PyFlink job that decides `approve`, `review` or `decline` for each one. The
decisions go back to Kafka, and everything lands in ClickHouse for a live Grafana
dashboard.

This repo is the **starter kit** (Member A). The infrastructure, data contracts, generator,
analytics and a working Flink skeleton are done. The fraud rules (Member B) and the online
model (Member C) are stubs that approve everything. Fill them in where shown below.

Team docs: [technical spec](https://claude.ai/artifact/CED5taqjZNcZ6sRxnwuPFu) ·
[project plan](https://claude.ai/artifact/AaXRhT6GCYWJ7PdAyr7DUf) ·
[implementation spec](docs/spec.md) · [team plan](docs/team-plan.md) · [runbook](RUNBOOK.md)

## Architecture

```mermaid
flowchart LR
    gen[generator: Sparkov replay] -->|transactions.v1| kafka[(Kafka)]
    gen -->|labels.v1, 7 days later| kafka
    kafka --> flink[Flink job: rules + model]
    flink -->|decisions.v1| kafka
    flink -->|alerts.v1| kafka
    flink -->|dlq.v1| kafka
    kafka --> ch[(ClickHouse)]
    ch --> grafana[Grafana dashboard]
```

- **Decision path** (must be under 200 ms): generator or gateway, then `transactions.v1`,
  then Flink, then `decisions.v1`.
- **Analytics path** (about 1 s): ClickHouse Kafka engines, then tables, then Grafana.
- Kafka is the only link between services. Every message follows a JSON Schema in
  `contracts/schemas/`.

| Service | URL on your machine |
|---|---|
| Flink UI | http://localhost:8081 |
| Grafana | http://localhost:3000 (user `admin`, password `GRAFANA_ADMIN_PASSWORD` in `.env`) |
| ClickHouse HTTP | http://localhost:8123 (user `fraud`, password `CLICKHOUSE_PASSWORD` in `.env`) |
| Kafka (host clients) | `127.0.0.1:9094` |

All ports bind to `127.0.0.1` only.

## Quick start

Prerequisites: Docker Desktop with at least 8 GB of memory, `make`,
[Poetry](https://python-poetry.org/) 2.x, Python 3.11, and `openssl`.

```sh
make venv       # .venv with Poetry: pytest, ruff, mypy, Kafka client (host-side tests)
make env        # creates .env with random secrets (never commit it)
make up         # builds images and starts everything; the first build takes ~8 min on Apple Silicon
make smoke      # end-to-end check: 100 rows in, 100 decisions out, bad message to DLQ
```

Then open Grafana, find the **Fraud pipeline** dashboard, and run a replay:

```sh
make replay RATE=50            # the 1,000-row sample at 50 events/s
make replay LIMIT=500 RATE=0   # 500 rows as fast as possible
make demo                      # scripted impossible-travel pair (NY, then LA 10 min later)
make gateway DURATION=60       # 50 probes/s, wait 200 ms per decision, fail open; logs p50/p95/p99
make sweep LABEL=e1           # load sweep with latency and docker stats into results/ (RUNBOOK)
```

`make help` lists every target. `make down` stops the stack and keeps its data. `make reset`
stops it and **deletes all data**.

### Full dataset

The repo ships `data/sample/sparkov_sample.csv`, 1,000 synthetic rows in the Sparkov
layout. For real runs, download `fraudTrain.csv` (about 1.85M rows) from Kaggle
(`kartik2112/fraud-detection`) into `data/raw/`, which git ignores. Then:

```sh
make replay DATA_FILE=/data/raw/fraudTrain.csv RATE=1000
```

(`DATA_FILE` is a path inside the container; `./data` is mounted at `/data`.)

## Where B and C plug in

| Who | File | What to replace |
|---|---|---|
| B | `flink-job/job/detectors.py` | `velocity`, `impossible_travel`, and `blacklist` (Bloom filter). Each is `fn(txn, state) -> (alert or None, new_state)`, pure Python, unit-testable without Flink. Flink stores `state` per card with a 24 h TTL. |
| B | `flink-job/job/decision.py` | `decide()` thresholds: rule hits and score to approve/review/decline. Set them with C. |
| C | `flink-job/job/model.py` | `score(txn)` and `learn(label)` (River). Labels arrive 7 days of event time after their transaction. |
| C | E3 scoring script | Accuracy against the harness output, plus every report figure from the harness CSVs |

Member A owns the gateway simulator (`gateway/gateway.py`, `make gateway`) and the
experiment harness (`harness/sweep.py`, `make sweep`: load sweep, latency capture,
`docker stats`). B runs E2 and E4 with the harness, C runs E3. Dates and owners are in
[docs/team-plan.md](docs/team-plan.md).

Gateway probes use `gw-` ids and `gw-card-*` cards, and they land in ClickHouse with
no labels. Filter out `transaction_id LIKE 'gw-%'` when scoring accuracy (E3).

The flow inside Flink is in `flink-job/job/main.py` (`FraudFunction`). You should not need
to touch it. To add a detector, add it to `DETECTORS` and it gets its own keyed state.

Workflow for a change:

```sh
make test lint                                  # unit + contract tests, ruff, mypy
docker compose build jobmanager && make reset && make up && make smoke   # after editing flink-job/
```

Tests to extend: `tests/unit/test_job.py` (detectors, decide), `tests/contract/` (schemas).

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
- Deviations from the team spec are listed in `docs/spec.md` section 9.

## Repo layout

```
contracts/      JSON Schemas + the shared `contracts` Python package (stdlib only)
generator/      replay.py: CSV to Kafka, rate limit, label delay, demo scenario
flink-job/      Dockerfile, submit.sh, job/{main,detectors,decision,model}.py
clickhouse/     init SQL: Kafka engines, MVs, tables, latency views
grafana/        provisioning + dashboards/build_dashboard.py, which generates fraud.json
kafka/          create-topics.sh
data/sample/    synthetic sample + the script that makes it
tests/          unit, contract, integration (smoke)
```
