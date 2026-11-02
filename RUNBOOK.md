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
4. `make demo`: the impossible-travel pair. Once B's rule is in, it shows in **Latest 20
   alerts**.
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

Logs: `make logs SERVICE=taskmanager` (Python errors show up in TaskManager logs). The
generator logs one JSON line every 5 s.

## Before an experiment (E1–E4)

1. `make reset && make up` so state, offsets and tables start empty.
2. Record the machine: CPU, RAM, OS, Docker memory, and the `.env` limits.
3. Raise the limits in `.env` if Docker has more memory (`TM_MEM`, `TM_CPUS`,
   `FLINK_PARALLELISM`, `TASK_SLOTS`), then `make up`.
4. Load with `make replay DATA_FILE=/data/raw/fraudTrain.csv RATE=<n>`.
5. Watch `make lag`. "Sustained" means flink-* lag stays flat for 5 minutes. Flink commits
   offsets only on checkpoints, so lag moves in 10 s steps.
6. Record `docker stats --no-stream` with every run.
