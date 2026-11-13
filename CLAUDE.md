# CLAUDE.md

Guidance for Claude Code (and humans) working in this repo. Read README.md for the overview
and RUNBOOK.md for operations.

## Project

HK261 Group 12 course project: real-time fraud detection, Kappa architecture. Owners:
A (Kha Sang) = infra, contracts, generator, ClickHouse, Grafana; B (Nguyen Van Tam) = rules
in `flink-job/job/detectors.py`, `decision.py`, gateway; C (Le Duc Phuong) = model in
`flink-job/job/model.py`, experiments E1–E4. Code freeze 2026-11-20.

## Commands

- `make test` runs unit + contract tests (no Docker needed). `make lint` runs ruff + mypy --strict.
- `make up`, `make smoke` run the full stack and the end-to-end test. Run them after any change
  to `flink-job/`, `clickhouse/`, `docker-compose.yml` or `contracts/`.
- Python deps: Poetry, venv in `.venv` (`make venv`, or `poetry install`). Python 3.11 only (PyFlink 2.2 support). Run tools via `poetry run ...` or `source .venv/bin/activate`. The Flink image installs its own Python with uv internally; that is separate.
- Before committing: `make lint test`, and `make smoke` if the change touches the stack.

## Rules

- Contracts are frozen. `contracts/schemas/*.json` and the dataclasses in
  `contracts/contracts/__init__.py` must match; the contract tests enforce it. A breaking
  change means a new topic version (`*.v2`), not an edit.
- `contracts` stays standard library only. The Flink image and the generator import it.
- Detectors stay pure: `fn(txn, state) -> (alert | None, new_state)`, with no Flink imports, so
  they test without a cluster.
- Config comes only from env vars / `.env`. Never commit `.env` or secrets. `make env`
  generates them.
- Host ports bind to `127.0.0.1`. Images are pinned to exact versions, and downloaded JARs
  are pinned by checksum.
- The Grafana dashboard is generated: edit `grafana/dashboards/build_dashboard.py`, then run
  it. Do not edit `fraud.json` by hand or in the UI.
- ClickHouse materialized views must never throw on a bad row. Use `*OrNull` parsers + `WHERE`,
  or one bad message stalls ingestion for its whole topic.
- Keep the deviations table in `docs/spec.md` section 9 current when behaviour differs from
  the team spec.

## Gotchas found the hard way

- PyFlink must run with `python.execution-mode: thread`. Process mode added 1–5 s of
  latency.
- Thread mode deadlocks on pybind11 extensions (e.g. `scipy.spatial`, which River pulled in before it was removed, spec D16).
  The job sits in INITIALIZING with no error. Keep the Flink job's Python deps pure Python
  or plain C extensions, and use `py-spy dump` inside the TaskManager to find a hang.
- `flink-submit` must go through `/docker-entrypoint.sh`, or `FLINK_PROPERTIES` never reach
  the client and the Python operator settings fall back to defaults.
- The Kafka SQL connector JAR does not bundle `zstd-jni`; the image adds it.
- `docker compose up` recreating the JobManager drops the running job (no HA). `make up`
  resubmits it.
- Grafana below about 768 MB gets OOM-killed by the ClickHouse plugin under a 1–2 s refresh.
- Init SQL in `clickhouse/init/` runs only on an empty volume. To apply schema changes, run
  `make reset` or apply the DDL by hand.
- One TaskManager is one Python interpreter with one GIL, so more `TASK_SLOTS` or
  `FLINK_PARALLELISM` alone add no throughput. Add TaskManagers: `TM_REPLICAS=N
  TASK_SLOTS=1 FLINK_PARALLELISM=N` (about 3.2k decisions/s each, see RUNBOOK).
- Replaying rows the stack has already seen overwrites earlier decisions in ClickHouse
  (per-card state is ahead, and `ReplacingMergeTree` keeps the later row). `make reset`
  before re-running an experiment on the same data.
- Two Claude sessions in one checkout collided twice: a commit landed on the wrong branch
  and got pushed. Give each session its own `git worktree`.
