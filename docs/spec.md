# Fraud Detection Pipeline: Member A Implementation Spec

Date: 2026-11-02 · Owner: Kha Sang (Member A)

Source of truth for the system: team doc "Fraud Detection Pipeline – Technical Spec"
(https://claude.ai/artifact/CED5taqjZNcZ6sRxnwuPFu, rev 13). This file covers only what
Member A builds in this repo and the concrete choices the team doc leaves open. Where this
file deviates from the team doc, the deviation is listed in section 9 and needs a yes/no.

## 1. Scope

In scope (Member A):

- Docker Compose stack: Kafka (KRaft), topic init, Flink JobManager + TaskManager,
  ClickHouse, Grafana, generator.
- Shared `contracts` package and JSON Schemas for the five topics.
- Generator: Sparkov replay, label delay, demo scenario.
- ClickHouse ingestion (Kafka engine + materialized views) and the latency views.
- Grafana provisioning and the live dashboard.
- Starter kit for B and C: Flink job skeleton with stub detectors, and simple tests.
- Makefile, `.env.example`, README, CI workflow.

Out of scope (owned by others, the skeleton leaves a stub or a hook):

- Real detectors: velocity, impossible travel, Bloom blacklist (B).
- Gateway simulator (B).
- River model and label learning (C). The skeleton routes labels to a stub `learn()`.
- Experiment harness (A); E3 scoring script and report figures (C).

Done when: from a clean clone, `make up` brings every service to healthy, `make smoke`
replays 100 rows and gets 100 decisions on `decisions.v1`, and the rows show in ClickHouse
and on the Grafana dashboard.

## 2. Repository layout

```
fraud-pipeline/
  .env.example            all config; copied to .env by `make env`
  Makefile                up, down, reset, logs, lag, demo, smoke, test, lint
  docker-compose.yml
  contracts/
    schemas/*.json        JSON Schema (draft 2020-12), one per topic
    contracts/            python package: one dataclass per topic + parse/serialize
  generator/              Dockerfile, generator/*.py
  flink-job/              Dockerfile, job/main.py, job/detectors.py, job/decision.py
  clickhouse/init/        numbered .sql files, run on first start
  grafana/                grafana.ini, provisioning/, dashboards/fraud.json
  kafka/create-topics.sh
  data/sample/            sparkov_sample.csv: 1,000 synthetic rows in Sparkov format
  data/raw/               fraudTrain.csv goes here (git-ignored, downloaded manually)
  tests/unit, tests/contract, tests/integration
  .github/workflows/ci.yml
```

Python tooling: one root `pyproject.toml` managed with Poetry, venv in `.venv` (dev tools: pytest, ruff, mypy,
jsonschema). Each image installs from its own `requirements.txt`, compiled with
`uv pip compile --generate-hashes` and installed with `--require-hashes`.

## 3. Services

All services join one network. Host ports bind to `127.0.0.1` only.

| Service | Image | Host port | Healthcheck |
|---|---|---|---|
| kafka | `apache/kafka:4.3.2` | 9094 (external listener) | `kafka-broker-api-versions.sh` |
| kafka-init | `apache/kafka:4.3.2`, one-shot | none | exits 0 |
| jobmanager | built from `flink-job/` (`flink:2.2.1-java17` base) | 8081 | `curl /overview` |
| taskmanager | same image | none | process up |
| flink-submit | same image, one-shot `flink run -d -py` | none | exits 0 |
| clickhouse | `clickhouse/clickhouse-server:26.8.36.3` | 8123 | `clickhouse-client -q 'SELECT 1'` |
| grafana | `grafana/grafana:13.2.5` | 3000 | `/api/health` |
| generator | built from `generator/` (`python:3.11-slim`) | none | n/a (profile `replay`) |

Start order uses `depends_on: condition: service_healthy` (or
`service_completed_successfully` for the one-shot jobs). The generator sits in Compose profile
`replay`. `make up` starts the platform, and `make replay` / `make demo` / `make smoke` run
the generator on demand. That way, the experiments control when load starts.

Kafka: single broker, combined broker+controller, `auto.create.topics.enable=false`. Two
listeners: `kafka:9092` inside the network and `localhost:9094` for host scripts and tests.

Resource limits: every service gets `cpus` and `mem_limit` from `.env` (defaults sized for
a 16 GB laptop: Kafka 2 CPU / 2 GB, TM 4 CPU / 4 GB, JM 1 CPU / 1.5 GB, ClickHouse
2 CPU / 3 GB, Grafana 0.5 CPU / 512 MB, generator 1 CPU / 512 MB).

Volumes: `kafka-data`, `flink-checkpoints`, `clickhouse-data`, `grafana-data`.
`make reset` removes them all.

## 4. Data contracts

Topics, keys, partitions and retention exactly as in the team doc:

| Topic | Key | Partitions | Retention |
|---|---|---|---|
| transactions.v1 | card_id | 6 | 7 d |
| decisions.v1 | transaction_id | 6 | 1 d |
| alerts.v1 | card_id | 3 | 7 d |
| labels.v1 | card_id | 3 | 30 d |
| dlq.v1 | none | 1 | 7 d |

Fields are as in the team doc. Encoding rules applied everywhere:

- Timestamps: ISO 8601 UTC with milliseconds and `Z`, e.g. `2019-01-01T00:00:18.000Z`.
- `amount`: decimal string matching `^-?\d+\.\d{2}$`.
- `schema_version`: const 1 on every topic.
- Unknown fields are rejected (`additionalProperties: false`). A schema change means a new
  topic version.

`dlq.v1` record (not detailed in the team doc): `source_topic`, `raw` (original payload as a
string, cut to 10 KB), `error`, `failed_at`, `service`.

`contracts` package:

- One frozen dataclass per topic: `Transaction`, `Decision`, `Alert`, `Label`, `DeadLetter`.
- `X.from_json(str | bytes) -> X` does cheap, strict checks (required fields, types,
  formats) and raises `ContractError`. It does not call jsonschema per message, which would
  be too slow at 10k events/s inside PyFlink.
- `x.to_json() -> str` gives compact JSON with fixed key order.
- A contract test keeps the dataclasses and the JSON Schema files in agreement. CI fails if
  they drift apart.
- Pure standard library, so the Flink image and the generator share it without extra deps.
  Type-checked with `mypy --strict`.

## 5. Generator

Input: the Sparkov CSV (`fraudTrain.csv` from Kaggle, `kartik2112/fraud-detection`) at
`DATA_FILE`. Without it, the generator falls back to `data/sample/sparkov_sample.csv`.

Field mapping:

| Contract field | Sparkov source |
|---|---|
| transaction_id | `trans_num` |
| card_id | HMAC-SHA256(`CARD_HASH_KEY`, `cc_num`), hex (see deviation D1) |
| event_time | `trans_date_trans_time`, read as UTC |
| amount | `amt`, formatted to 2 decimals |
| currency | `USD` |
| merchant_id, category | `merchant`, `category` |
| channel | `online` if category ends in `_net`, else `card_present` |
| lat, lon | `merch_lat`, `merch_long` |
| produced_at | wall clock right before `produce()` |

Personal fields (`first`, `last`, `gender`, `street`, `city`, `state`, `zip`, `job`, `dob`,
customer `lat`/`long`) are dropped at read time and never held past the parser.

Behaviour:

- Streams the CSV row by row. It does not load the file into memory. It checks that event
  time never decreases. If a row's time goes backwards, the generator logs it and still
  sends the row. Out-of-order data is legal; each detector decides how to treat it (D18).
- Token-bucket rate limiter at `REPLAY_RATE` events/s (burst = 1% of the rate). Rate 0
  means as fast as possible.
- Label delay: each transaction pushes `(event_time + LABEL_DELAY, label)` onto a min-heap.
  After each send, it pops and produces every label whose `label_time` is at or before the
  current replay event time. At end of input it flushes the rest.
- `--limit N` stops after N transactions. `--scenario impossible-travel` sends a scripted
  pair for one demo card: New York, then Los Angeles 10 minutes later in event time. These
  pairs use transaction ids prefixed `demo-` so scoring can exclude them (D3).
- Producer config: `acks=all`, `enable.idempotence=true`, `compression.type=zstd`,
  `linger.ms=5`. The key is `card_id` for transactions and labels. A delivery callback
  counts failures.
- On SIGTERM or SIGINT it stops reading and calls `flush(30s)`, then exits non-zero if any
  delivery failed.
- Every 5 s it logs one JSON line with `sent`, `rate`, `failed` and `pending_labels`.

Library: `confluent-kafka` (librdkafka; it reaches 10k+/s from one Python process,
where kafka-python does not).

## 6. Flink job skeleton

Language: PyFlink DataStream API, Python 3.11 inside the Flink image.

Topology:

```
KafkaSource(transactions.v1) --parse--> Transaction --+--(DLQ side output)--> KafkaSink(dlq.v1)
                                                      |
KafkaSource(labels.v1) ------parse--> Label ----------+
                                                      v
                            connect + key_by(card_id) -> FraudFunction (KeyedCoProcessFunction)
                                                      |-- main output --> KafkaSink(decisions.v1)
                                                      |-- side output --> KafkaSink(alerts.v1)
```

- Watermarks: bounded out-of-orderness 5 s on `event_time`, idleness 30 s. Not built; see D18.
- `FraudFunction.process_element1` (transaction): it reads the per-card state, calls
  each detector and `model.score`, then `decision.decide(...)`. It emits one `Decision`,
  plus one `Alert` per rule hit.
- `FraudFunction.process_element2` (label): it calls `model.learn(label)`.
- Detectors live in `job/detectors.py` as pure functions:
  `fn(txn, state_snapshot) -> (hit: Alert | None, new_state)`. They are unit-testable
  without Flink. `FraudFunction` owns the Flink `ValueState`/`ListState` and passes plain
  Python values in and out. Stubs: velocity, impossible_travel and blacklist always return
  no hit, and the model scores 0.0. `decide()` returns `approve` with `reasons=[]`.
- State TTL 24 h on every descriptor.
- Checkpoint every 10 s, at-least-once sinks, checkpoints at `file:///flink-checkpoints`.
  Restart strategy: fixed delay, 10 attempts, 5 s.
- Parallelism from `FLINK_PARALLELISM`.
- Messages that fail to parse go to `dlq.v1` and the job keeps running.
- Connector: `flink-sql-connector-kafka-5.0.0-2.2.jar` (exists on Maven Central for Flink
  2.2), downloaded into `/opt/flink/lib` at image build. The build checks its SHA-512.

## 7. ClickHouse

Database `fraud`. For each of transactions, decisions, alerts and labels:

- `kafka_<topic>`: Kafka engine, `JSONEachRow`, all columns `String` or `Float64` as sent,
  `kafka_group_name = 'clickhouse_<topic>'`, `kafka_flush_interval_ms = 500`,
  `kafka_handle_error_mode = 'stream'` (bad rows are counted, not fatal).
- `mv_<topic>`: converts types (`parseDateTime64BestEffort`, `toDecimal64(amount, 2)`) and
  inserts into the target table.
- Target tables:
  - `transactions`: MergeTree, `ORDER BY (card_id, event_time)`, plus
    `ingested_at DateTime64(3) DEFAULT now64(3)` (D6).
  - `decisions`: ReplacingMergeTree(`decided_at`), `ORDER BY transaction_id`.
  - `alerts`: ReplacingMergeTree(`created_at`), `ORDER BY alert_id`.
  - `labels`: ReplacingMergeTree, `ORDER BY transaction_id`.
  - Every table: `TTL toDateTime(ingested_at) + INTERVAL 30 DAY`, keyed on ingest time
    because Sparkov event times are from 2019 to 2020.
- Views for E2:
  - `decision_latency`: `decisions` joined to `transactions` on `transaction_id`,
    `decided_at - produced_at` in ms.
  - `visibility_latency`: `ingested_at - produced_at` in ms.

## 8. Grafana

- `GF_PLUGINS_PREINSTALL_SYNC=grafana-clickhouse-datasource@<pinned>`. The version is pinned
  at implementation time to the newest release that is at least two weeks old.
- Data source and dashboard are provisioned from files. The dashboard JSON is in git and
  editing is disabled in the UI.
- `grafana.ini`: `min_refresh_interval = 1s`, anonymous access off. Admin credentials come
  from `.env`.
- Panels: events/s, decisions by type, decision latency p50/p95/p99, latest 20 alerts,
  ClickHouse visibility latency, DLQ count.

## 9. Deviations from the team doc (need yes/no)

| # | Team doc | This spec | Why |
|---|---|---|---|
| D1 | `card_id` = SHA-256(cc_num) | HMAC-SHA256 with `CARD_HASH_KEY` from `.env` | Card numbers come from a small space. A plain hash can be reversed by trying every card number, so it is not a real pseudonym. |
| D2 | Generator emits "each fraud label" | Emits a label for every transaction (fraud and not) | The model needs negatives to learn. It doubles the labels traffic, which is still small. |
| D3 | Demo rows "tagged" | Tag = `demo-` prefix on `transaction_id` | No schema change needed. |
| D4 | Grafana panel "consumer lag per topic" | `make lag` (kafka-consumer-groups) for now; Grafana shows ClickHouse-side metrics only | Flink's consumer lag isn't reachable from Grafana without a Prometheus + exporter, which adds two services. Add them if C needs live lag for E1. |
| D5 | `stream_flush_interval_ms` = 500 (global) | `kafka_flush_interval_ms = 500` per Kafka table | Same effect, and it is scoped to the Kafka tables only. |
| D6 | `decision_latency` = decided_at − produced_at | Same, done by joining `transactions`; plus `ingested_at` column for visibility latency | `decisions.v1` has no `produced_at`. |
| D7 | — | `dlq.v1` schema defined in section 4 | The team doc names the topic but not its fields. |

D1–D7 were approved on 2026-11-02. The ones below came up during implementation:

| # | Team doc / this spec | As built | Why |
|---|---|---|---|
| D8 | PyFlink defaults | `python.execution-mode: thread`, bundle 5 ms / 100 records, buffer timeout 5 ms | Process mode measured p50 0.8 s to 4 s at 200 events/s; thread mode p50 10 ms, p95 15 ms. |
| D9 | Connector JAR only | Also `zstd-jni-1.5.6-10.jar` in `/opt/flink/lib` | The SQL connector shades the Kafka client but not zstd-jni, so zstd batches crash the source. Keeps the team's `compression.type=zstd`. |
| D10 | Decisions/alerts keyed | Written without a Kafka key | PyFlink's `KafkaRecordSerializationSchema` has no simple per-record key from a string value. Consumers read all partitions. |
| D11 | MVs convert types | `*OrNull` parsers + `WHERE` drop malformed rows | One row that throws in an MV made ClickHouse retry the batch forever and stall the topic. |
| D12 | Requirements with hashes | Exact `==` pins, no hashes | Each image has one direct dependency; hash files for apache-flink's large dependency tree add upkeep for little gain here. |
| D13 | Resource defaults for 16 GB | Defaults for Docker Desktop with 8 GB (TM 2.5 GB, Grafana 768 MB) | Docker Desktop on the dev Mac has 8 GB. Grafana at 384 MB was OOM-killed. |
| D14 | Model state survives recovery | The model and its pending-features buffer live in a Python module global per TaskManager, not in Flink state | Keeps `model.py` free of Flink imports. After a TaskManager restart the model relearns from scratch; E3 runs must not include a restart. |
| D15 | Bloom filter of 1M blacklisted cards | Loaded at operator start from `BLACKLIST_FILE` (one hashed `card_id` per line, default `/data/blacklist.txt`); missing file = empty filter | No blacklist source exists in the dataset. Entries must be the HMAC `card_id` (D1), not raw card numbers. |
| D16 | River model | Online logistic regression in `model.py`, standard library only (running standard scaling, one-hot strings, SGD log loss with L2, intercept starting at -4) | `river.linear_model` imports `scipy.spatial._distance_pybind`. That pybind11 module deadlocks on load in PyFlink thread mode (D8), which hung every Python operator. Found with py-spy on 2026-11-12. |
| D17 | Velocity: more than 5 in 60 s; impossible travel hard-declines | Velocity: more than 4 in 1 h. Impossible travel sends to review, not decline | Offline replay of fraudTrain (1.30M rows, 0.58% fraud) through the detectors on 2026-11-12. Velocity at 60 s gave 0 alerts; at 1 h and >4 it gives 595 alerts at 21.3% precision (1.7% recall). Impossible travel gave 20,150 alerts (1.55% of rows) at 1.1% precision: consecutive card-present merchants for one card are at most 273 km apart, so Sparkov has no real travel and every alert is merchant jitter. |
| D18 | Watermarks: 5 s bounded out-of-orderness, 30 s idleness | No timestamp assigner or watermarks | Nothing in the job uses event-time watermarks (no windows, no timers), and in a process function they never reorder or drop records, so removing them changes no decision. Detectors read `event_time` from each record. The assigner added two Python operators per record. Removing it raised capacity from 2,222 to 3,514 decisions/s (200k rows of fraudTrain.csv with labels, parallelism 1, 2026-11-12). |
| D19 | `decide()` score thresholds (team doc gives none; placeholders were review 0.50, decline 0.85) | Review at score >= 0.10, decline at score >= 0.65 | Tuned with `harness/tune_thresholds.py` on all of fraudTrain, labels 7 days late, first 7 days not scored (1,284,569 scored, 7,455 fraud, PR-AUC 0.245, ROC-AUC 0.827). 0.10 has the best F1 (0.344, precision 0.32, recall 0.38, 0.69% flagged). 0.65 has the highest precision (0.68, recall 0.04); precision falls above it, and the old 0.85 caught 43 frauds. Chosen 2026-11-12; confirmed by B on 2026-11-12. |
| D20 | Bloom filter of 1M blacklisted cards, hard decline | `BLACKLIST` sends to review, not decline. `BLACKLIST_FILE` is unset by default, so E1-E3 run with an empty blacklist; only E4 tests it, offline | Sparkov has no report date, so a listed card alerts on every row, before and after its fraud. Offline on fraudTrain (2026-11-12): listing 381 of 762 fraud cards alerts on 38.0% of rows at 0.77% precision. Precision stays near the 0.58% base rate at any list size (1% of cards: 1.03% of rows at 0.61%), so a hard decline would need a business choice of list size that the data cannot support (issue #15). E4 still measures the Bloom FPR at 1M entries with decoys. |
| D21 | Impossible travel is a fraud signal | `IMPOSSIBLE_TRAVEL` still raises alerts and appears in `reasons`, but no longer sends a transaction to review; only `VELOCITY` and `BLACKLIST` do | In the full E3 run it flagged 19,908 rows on its own, 176 of them fraud (0.9%), because Sparkov merchant coordinates are not real locations (D17). Offline on fraudTrain (`harness/tune_thresholds.py`), removing it moves flagged precision from 10.4% to 30.4% and recall from 40.7% to 38.4%. Gating it on a model score of 0.03 or 0.05 gave the same F1 within 0.002, so the simpler rule was kept. B to confirm. |

## 10. Security notes

- No secrets in git: `.env` is git-ignored, and `.env.example` holds placeholders only
  (`CARD_HASH_KEY=change-me`, `GRAFANA_ADMIN_PASSWORD=change-me`). `make up` refuses to
  start while either still reads `change-me`.
- All host ports bind to `127.0.0.1`, so the stack isn't exposed on the LAN.
- Custom images run as a non-root user. Flink's image already runs as `flink`.
- Sparkov data is synthetic, but the pipeline treats it as real card data: pseudonymised
  at the source, with personal fields dropped.
- Not done, as the team doc says: TLS, SASL, secret store.

## 11. Testing

| Level | What | Command |
|---|---|---|
| Unit | HMAC card id, channel mapping, amount formatting, token bucket, label heap, stub detectors, `decide()` | `make test` |
| Contract | Every example message and every sample-CSV generator output validates against its schema; dataclass round-trip; dataclass fields match the schema | `make test` |
| Integration (smoke) | Stack up, replay 100 rows, assert 100 decisions with matching ids on `decisions.v1`, 100 rows in `fraud.transactions` | `make smoke` |

CI (GitHub Actions, `ubuntu-latest`): a lint + type + unit + contract job on every PR, plus
a smoke job that builds the images and runs `make smoke`. Target under 10 minutes. Image
layers are cached with `docker/build-push-action` + GHA cache.
