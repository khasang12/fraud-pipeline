# Member A Implementation Plan

> Historical: member A's starter-kit plan, completed. Kept as a record, not updated.

**Status 2026-11-02:** tasks 0–6 done and the TaskManager-kill check from task 7 passed. README,
RUNBOOK and CLAUDE.md are written. Still open: push to GitHub (the user creates the repo), the
first CI run, and the full Sparkov dataset run. The arm64 PyFlink spike passed: the image
compiles PyFlink 2.2.1 from source in about 7 minutes.

Spec: `docs/spec.md`. Team milestone: real detectors run end to end by 2026-11-13; code freeze 2026-11-20 ([team-plan.md](team-plan.md)). B and C need
the starter kit (task 5) before they can start, so tasks 1 to 5 come first.

Each task ends with a check that must pass before the next task starts.

## Task 0: Repo bootstrap (2 Nov)

- `git init`, `.gitignore` (`.env`, `data/raw/`, `.venv/`, `__pycache__/`), root
  `pyproject.toml` (Python 3.11, dev deps: pytest, ruff, mypy, jsonschema), `uv sync`.
- `.env.example` with every variable from the spec, placeholders for secrets.
- Makefile skeleton: `env`, `lint`, `test`.

Check: `make lint test` runs (0 tests is fine) on a fresh clone.

## Task 1: Contracts (2–3 Nov)

- `contracts/schemas/{transactions,decisions,alerts,labels,dlq}.v1.json`.
- `contracts/contracts/`: dataclasses, `from_json`, `to_json`, `ContractError`.
- `tests/contract/examples/*.json` (one valid example per topic, plus a few invalid ones).
- Tests: examples validate; invalid ones fail in both jsonschema and `from_json`; round-trip
  works; dataclass field set equals schema `properties` set.

Check: `make test` is green and `mypy --strict contracts/` is clean.

## Task 2: Kafka + topics (3 Nov)

- Compose: `kafka` (KRaft, two listeners, auto-create off, healthcheck), `kafka-init`
  running `kafka/create-topics.sh` (idempotent `--if-not-exists`, partitions and
  `retention.ms` from the spec table).
- Makefile: `up`, `down`, `reset`, `logs`, `topics`, `lag`. `up` refuses `change-me` secrets.

Check: `make up` makes kafka healthy, `make topics` lists the 5 topics with the right
partition counts, and `make reset && make up` works again.

## Task 3: Generator (3–5 Nov)

- `data/sample/sparkov_sample.csv`: 1,000 synthetic rows in the Sparkov column layout,
  made by a small seeded script (`data/sample/make_sample.py`). It includes about 1%
  fraud and a few rows out of time order. No real dataset rows go into git.
- `generator/`: CSV reader + mapping, HMAC, token bucket, label heap, scenario,
  producer with SIGTERM flush, JSON logs. Dockerfile on `python:3.11-slim`, non-root,
  hashed `requirements.txt`.
- Compose service under profile `replay`; `make replay`, `make demo`.
- Unit tests for mapping, HMAC, channel, amount, token bucket (fake clock), label heap.
- Contract test: every row of the sample CSV maps to a valid `Transaction` and `Label`.

Check: `make up && make replay LIMIT=1000` puts 1,000 messages on `transactions.v1`
(`make lag` / `kafka-get-offsets`), and the labels emitted equal the rows whose
label_time falls inside the replay plus the final flush. Measure `REPLAY_RATE=0` on this
laptop: if it is below 10k/s, raise it before going further, since E1 depends on it.

## Task 4: ClickHouse + Grafana (5–7 Nov)

- `clickhouse/init/001_db.sql` … `005_views.sql`: Kafka tables, MVs, targets, latency views.
- `grafana/`: ini, provisioned data source (plugin pinned), `dashboards/fraud.json`
  with the six panels.
- Panels that read decisions and alerts stay empty until task 5. That is expected.

Check: after `make replay LIMIT=1000`, `SELECT count() FROM fraud.transactions` returns
1000 within about 2 s; `visibility_latency` p95 is around 1 s; the Grafana dashboard loads
on `localhost:3000` with the events/s panel moving during a replay at 1s refresh.

## Task 5: Flink job skeleton = starter kit (6–9 Nov)

Highest-risk task: PyFlink 2.2.1 ships no Linux arm64 wheel.

- `flink-job/Dockerfile`: `flink:2.2.1-java17`, install Python 3.11 via `uv`, then
  `pip install apache-flink==2.2.1` (built from sdist on arm64; needs build-essential +
  JAVA_HOME). Add the Kafka connector JAR with a checksum check.
- Spike first (half a day): build the image on this Mac and run a 10-line
  PyFlink job that reads a Kafka topic. Fallback if the arm64 build fails:
  `platform: linux/amd64` for the Flink services only (works, but runs under emulation,
  so E1/E2 must then run on an x86 machine or in CI). Record the outcome in the README.
- `job/main.py` (sources, watermarks, connect, sinks, checkpointing, DLQ side output),
  `job/fraud_function.py` (state + calls), `job/detectors.py` and `job/model.py` (stubs),
  `job/decision.py` (`decide()`).
- Verify with ctx7 / the PyFlink docs how to set a per-record Kafka key in
  `KafkaRecordSerializationSchema`. If PyFlink can't do it, write decisions and alerts
  without a key and note it (consumers read all partitions, so nothing breaks).
- `jobmanager`, `taskmanager`, `flink-submit` services; checkpoint volume.
- Unit tests: each stub detector's contract (signature, no hit), `decide()` on empty
  input gives `approve`, a malformed message goes to the DLQ path (tested on the parse
  function, not the Flink runtime).

Check: `make up` brings the job to RUNNING in the Flink UI. `make replay LIMIT=100` gives
100 decisions on `decisions.v1` and in `fraud.decisions`, `decision_latency` has 100
rows, and one hand-sent bad message lands in `dlq.v1`.

## Task 6: Smoke test + CI (9–10 Nov)

- `tests/integration/test_smoke.py` (pytest marker `integration`): it assumes the stack is
  up, runs the generator with `--limit 100` on a fresh run id, consumes `decisions.v1` until
  it has 100 matching ids or 60 s pass, then checks ClickHouse counts.
- `make smoke` = `up` + wait-for-healthy + pytest -m integration.
- `.github/workflows/ci.yml`: job `checks` (ruff, mypy, unit, contract) and job `smoke`
  (build with GHA cache, `make smoke`, dump `docker compose logs` on failure).

Check: `make smoke` is green locally from `make reset`; CI is green on a PR and
under 10 min.

## Task 7: Handoff (10–12 Nov)

- README: prerequisites, Sparkov download (Kaggle UI or
  `kaggle datasets download -d kartik2112/fraud-detection`), `make` targets, the demo
  walkthrough, and where B and C plug in (file and function names).
- Kill the TaskManager during a replay and confirm the job restores from its checkpoint.
  This dry-runs the optional fault-tolerance run.
- Push to GitHub (repo created by you; public, or add the instructor as a collaborator).

Check: a teammate clones, runs `make env && make up && make smoke`, and it passes.

## Not in this plan

- Real detectors (B) and the River model (C).
- Gateway simulator and experiment harness: moved to Member A on 2 Nov, see
  [team-plan.md](team-plan.md).
- E3 scoring script and report figures (C).
- Prometheus/exporter for live Flink lag (deviation D4); add only if E1 needs it.

## Risks

| Risk | Sign | Response |
|---|---|---|
| PyFlink won't build on arm64 | Task 5 spike fails | amd64 emulation for Flink, experiments on x86 |
| Generator < 10k/s in Python | Task 3 check | Batch `produce()` calls, raise `linger.ms`, or run 2 generator processes on split partitions |
| Stack too heavy for 16 GB | OOM kills, noisy latency | Lower limits in `.env`; this Mac has 36 GB, so the experiments run here |
| Schemas change after B/C start | Contract test fails | New topic version, as the team doc says |
