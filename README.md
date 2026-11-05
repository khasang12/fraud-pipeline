# Real-time fraud detection pipeline (HK261 Group 12)

A Kappa-architecture prototype that runs on one laptop. Card transactions stream through
Kafka into a PyFlink job that decides `approve`, `review` or `decline` for each one. The
decisions go back to Kafka, and everything lands in ClickHouse for a live Grafana
dashboard.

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

- **Decision path**, under 200 ms: `transactions.v1`, then Flink, then `decisions.v1`.
- **Analytics path**, about 1 s: ClickHouse Kafka engines, then tables, then Grafana.

## Quick start

Needs Docker Desktop with at least 8 GB of memory, `make`, Python 3.11,
[Poetry](https://python-poetry.org/) 2.x and `openssl`.

```sh
make venv      # host-side tools: pytest, ruff, mypy, Kafka client
make env       # .env with random secrets (never commit it)
make up        # build and start everything; first build ~8 min on Apple Silicon
make smoke     # end-to-end check
make replay RATE=50
```

Then open Grafana at http://localhost:3000 (user `admin`, password in `.env`) and find the
**Fraud pipeline** dashboard. `make help` lists every target.

For real runs, download `fraudTrain.csv` from Kaggle (`kartik2112/fraud-detection`) into
`data/raw/`. Without it, the generator uses the 1,000-row sample.

## Docs

| Doc | Read it for |
|---|---|
| [RUNBOOK.md](RUNBOOK.md) | Start, stop, health checks, demo script, fixes, running experiments |
| [docs/development.md](docs/development.md) | Where B and C plug in, change workflow, repo layout, design notes, measurements |
| [docs/team-plan.md](docs/team-plan.md) | Owners, schedule, milestones |
| [docs/spec.md](docs/spec.md) | Implementation spec and deviations from the team spec |
| [Technical spec](https://claude.ai/artifact/CED5taqjZNcZ6sRxnwuPFu) · [Project plan](https://claude.ai/artifact/AaXRhT6GCYWJ7PdAyr7DUf) | Team documents |
