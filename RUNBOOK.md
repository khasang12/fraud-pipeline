# Runbook

How to run, check, demo, and fix the pipeline. Commands run from the repo root.

## Start and stop

| Goal | Command |
|---|---|
| First time | `make env && make up` |
| Start (data kept) | `make up` |
| Stop (data kept) | `make down` |
| Wipe everything and start clean | `make reset && make up` (**deletes Kafka, ClickHouse, Grafana and checkpoint data**) |
| Rebuild after editing `flink-job/` | `docker compose build jobmanager && make reset && make up` |

`make up` is safe to repeat. It waits for health checks and submits the Flink job only if
`fraud-pipeline` is not already running.

| Service | URL (all ports bind to `127.0.0.1` only) |
|---|---|
| Flink UI | http://localhost:8081 |
| Grafana | http://localhost:3000 (user `admin`, password `GRAFANA_ADMIN_PASSWORD` in `.env`) |
| ClickHouse HTTP | http://localhost:8123 (user `fraud`, password `CLICKHOUSE_PASSWORD` in `.env`) |
| Kafka (host clients) | `127.0.0.1:9094` |

## Send traffic

```sh
make replay RATE=50            # the 1,000-row sample at 50 events/s
make replay LIMIT=500 RATE=0   # 500 rows as fast as possible
make replay DATA_FILE=/data/raw/fraudTrain.csv RATE=1000   # full dataset, see below
make demo                      # scripted impossible-travel pair (NY, then LA 10 min later)
make gateway DURATION=60       # 50 probes/s, wait 200 ms per decision, fail open; logs p50/p95/p99
make sweep LABEL=e1            # load sweep into results/, see "Before an experiment"
make sweep LABEL=x RATES=1000,5000 STEP=60 DRY=1   # print the plan (rows per step), no Docker
```

Full dataset: download `fraudTrain.csv` from Kaggle (`kartik2112/fraud-detection`) into
`data/raw/`, which git ignores. `DATA_FILE` is a path inside the container, where `./data`
is mounted at `/data`.

## Is it healthy?

```sh
docker compose ps                 # every service Up; kafka, jobmanager, clickhouse, grafana (healthy)
make topics                       # 5 topics: transactions 6, decisions 6, alerts 3, labels 3, dlq 1
make lag                          # LAG near 0 for flink-* and clickhouse_* groups when idle
```

- Flink UI http://localhost:8081: job `fraud-pipeline` is RUNNING, and checkpoints complete
  every 10 s.
- `make smoke` is the definitive check (about 20 s).

Query ClickHouse:

```sh
set -a; . ./.env; set +a
docker compose exec clickhouse clickhouse-client --user fraud --password "$CLICKHOUSE_PASSWORD"
```

```sql
SELECT count() FROM fraud.transactions;
SELECT decision, count() FROM fraud.decisions FINAL GROUP BY decision;
SELECT quantiles(0.5, 0.95, 0.99)(latency_ms) FROM fraud.decision_latency
WHERE decided_at > now() - INTERVAL 5 MINUTE;
SELECT * FROM fraud.dlq ORDER BY ingested_at DESC LIMIT 10;   -- should stay empty
SELECT table, num_messages_read, exceptions.text[-1] FROM system.kafka_consumers;
```

## Live demo script (about 5 minutes)

1. `make reset && make up` before the audience arrives. Open the Flink UI and the Grafana
   **Fraud pipeline** dashboard. Use the normal view, not kiosk mode.
2. Show the architecture (README diagram) and the five topics (`make topics`).
3. `make replay RATE=50` for 20 s of traffic. The Grafana events/s, decisions and latency
   panels move.
4. `make demo`: the impossible-travel pair (New York, then Los Angeles 10 minutes later).
   The second transaction shows an `IMPOSSIBLE_TRAVEL` alert in **Latest 20 alerts** and
   gets a `review` decision, or `decline` if the model score alone is 0.65 or higher.
5. Fault tolerance: start `make replay RATE=50`, then run `docker compose kill taskmanager`.
   The TaskManager restarts by itself (`restart: unless-stopped`) and the job restores from
   its checkpoint. The decision count still reaches every transaction.
6. Show the DLQ: one bad message from `make smoke` lands in `fraud.dlq`, and the pipeline
   keeps running.

## Known problems and fixes

| Symptom | Cause | Fix |
|---|---|---|
| `make up` says `.env still has change-me` | secrets not set | `make env` (or edit `.env`) |
| Flink source fails with `NoClassDefFoundError ... zstd` | connector JAR lacks zstd-jni | already fixed in the image; rebuild with `docker compose build jobmanager` |
| Decision latency of seconds | PyFlink in process mode, or the job was submitted without `FLINK_PROPERTIES` | check `python.execution-mode: thread` in `docker-compose.yml`; resubmit via `make up` |
| ClickHouse table stops growing, Kafka CPU high | a row that throws in a materialized view makes the consumer retry the batch forever | the MVs use `*OrNull` + `WHERE` to skip bad rows; check `system.kafka_consumers` exceptions |
| Grafana panels empty or "No data", Grafana restarting | Grafana OOM (`docker inspect fraud-grafana-1 --format '{{.State.OOMKilled}}'`) | raise `GRAFANA_MEM` in `.env` |
| Grafana kiosk mode shows empty charts | rendering quirk in kiosk mode | use the normal dashboard view |
| Host client can't reach Kafka | client resolved `localhost` to IPv6 | use `127.0.0.1:9094` |
| Job missing after `docker compose up` recreated the JobManager | no JobManager HA; the job lives in JM memory | `make up` resubmits; it resumes from committed Kafka offsets, but keyed state starts empty |
| First `make up` slow on a Mac | PyFlink compiles from source on arm64 | one time, about 7 min; later builds use the cache |
| Job falls behind above about 3k events/s; extra `TASK_SLOTS` or `FLINK_PARALLELISM` don't help | in thread mode one TaskManager is one Python interpreter with one GIL | add TaskManagers: `TM_REPLICAS=3 TASK_SLOTS=1 FLINK_PARALLELISM=3`, see "Before an experiment" |
| Job hangs in INITIALIZING with no error | a Python dependency with a pybind11 extension (e.g. scipy) deadlocks in thread mode | keep the job's Python deps pure Python; find the frame with `py-spy dump` in the TaskManager |
| After replaying the same rows twice, earlier `decline`s turn into `approve` | per-card state is already ahead, and ClickHouse keeps the later decision | `make reset` before replaying rows the stack has already seen |

Logs: `make logs SERVICE=taskmanager` (Python errors show up in TaskManager logs). The
generator logs one JSON line every 5 s.

## Before an experiment (E1–E4)

1. Stop other Docker projects: they share the Docker VM's CPUs and skew timing.
2. `make reset && make up` so state, offsets and tables start empty.
3. To scale the job, add TaskManagers, not slots: each TaskManager is its own Python
   interpreter. With Docker's default 8 GB, three fit:

   ```sh
   export TM_REPLICAS=3 FLINK_PARALLELISM=3 TASK_SLOTS=1 TM_MEM=1400m TM_CPUS=2
   make reset up
   ```

   Shell variables override `.env`, and the sweep records them in `meta.json`. Measured:
   about 3.2k decisions/s with one TaskManager, at least 7.2k with three
   ([experiments](docs/experiments.md)).
4. Put `fraudTrain.csv` in `data/raw/`. Without it the harness falls back to the 1,000-row
   sample and every step ends early.
5. Run `make sweep LABEL=<name>`. Each step continues from the previous step's rows, so
   no event is replayed. fraudTrain has 1.3M rows, which is less than the defaults need
   (1k to 15k events/s, 2 min each), so check the plan first with `DRY=1` and override,
   for example `RATES=1000,2500,5000,10000 STEP=60`. `DATA=data/raw/<file>.csv` picks
   another file under `data/`. Use a label per configuration, such as `e4-bloom-on` and
   `e4-bloom-off`. Bloom-on needs `BLACKLIST_FILE=/data/blacklist.txt` in `.env` and
   `make blacklist`; the blacklist is off by default (spec D20).
6. Results go to `results/<UTC time>-<label>/`:
   - `meta.json`: machine, Docker resources, limits from `.env` plus shell overrides (no
     secrets), git version.
   - `steps.csv`: one row per rate: input rate, backlog when the replay stopped,
     `kept_up`, drain time, decision and visibility latency p50/p95/p99 from ClickHouse,
     gateway round trip p50/p95/p99 and fail-open count.
   - `backlog.csv`: transactions without a decision yet, every 5 s.
   - `docker_stats.csv`: CPU and memory per container, every 5 s.
7. `kept_up` means less than one second of input was waiting when the step ended. For the
   5-minute "sustained" claim in E1, run that rate alone with `STEP=300` and check that
   `backlog.csv` stays flat.
