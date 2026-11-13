SHELL := /bin/bash
COMPOSE := docker compose
KAFKA := $(COMPOSE) exec -T kafka /opt/kafka/bin
LIMIT ?= 0
RATE ?=
DURATION ?= 60
LABEL ?= sweep
RATES ?= 1000,2500,5000,10000,15000
STEP ?= 120

.PHONY: help venv env check-env up down reset logs ps topics lag replay gateway sweep blacklist e2 e4 demo smoke test lint sample

help:
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

venv: ## create .venv with Poetry (Python 3.11) and install dev tools
	poetry env use python3.11
	poetry install --no-interaction

env: ## create .env with random secrets (keeps an existing .env)
	@if [ -f .env ]; then echo ".env exists, leaving it"; else \
	  sed -e "s/^CARD_HASH_KEY=change-me/CARD_HASH_KEY=$$(openssl rand -hex 32)/" \
	      -e "s/^CLICKHOUSE_PASSWORD=change-me/CLICKHOUSE_PASSWORD=$$(openssl rand -hex 16)/" \
	      -e "s/^GRAFANA_ADMIN_PASSWORD=change-me/GRAFANA_ADMIN_PASSWORD=$$(openssl rand -hex 12)/" \
	      .env.example > .env && chmod 600 .env && echo "wrote .env"; fi

check-env:
	@test -f .env || { echo "no .env: run 'make env'"; exit 1; }
	@! grep -q '=change-me' .env || { echo ".env still has change-me secrets: run 'make env' or edit .env"; exit 1; }

up: check-env ## build and start the platform, wait until healthy
	$(COMPOSE) up -d --build --wait grafana taskmanager
	$(COMPOSE) run --rm flink-submit
	@$(COMPOSE) ps --format 'table {{.Service}}\t{{.Status}}'
	@echo "Flink UI http://localhost:8081  Grafana http://localhost:3000 (admin / GRAFANA_ADMIN_PASSWORD in .env)"

down: ## stop containers, keep data
	$(COMPOSE) --profile replay --profile submit down

reset: ## stop and DELETE all volumes (Kafka, checkpoints, ClickHouse, Grafana)
	$(COMPOSE) --profile replay --profile submit down -v

logs: ## follow logs (SERVICE=name for one)
	$(COMPOSE) logs -f $(SERVICE)

ps:
	$(COMPOSE) ps

topics: ## list topics with partitions
	$(KAFKA)/kafka-topics.sh --bootstrap-server kafka:9092 --describe | grep -E '^Topic:' | awk '{print $$2, $$6, $$8}'

lag: ## consumer lag for every group (Flink commits on checkpoint, every 10 s)
	$(KAFKA)/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups

replay: check-env ## replay CSV: make replay LIMIT=1000 RATE=5000
	$(COMPOSE) run --rm --build generator --limit $(LIMIT) $(if $(RATE),--rate $(RATE))

gateway: check-env ## probe decisions with fail-open: make gateway DURATION=60
	$(COMPOSE) run --rm --build gateway --duration $(DURATION)

sweep: check-env ## load sweep into results/: make sweep LABEL=e1 RATES=1000,5000 STEP=120 [DATA=data/raw/x.csv] [DRY=1]
	poetry run python harness/sweep.py --label $(LABEL) --rates $(RATES) --step-seconds $(STEP) $(if $(DATA),--data-file $(DATA)) $(if $(DRY),--dry-run)

blacklist: check-env ## E4 blacklist file: make blacklist [DATA=data/raw/fraudTrain.csv] [FRACTION=0.5] [DECOYS=0]
	set -a && . ./.env && set +a && PYTHONPATH=contracts poetry run python generator/make_blacklist.py $(if $(DATA),--data-file $(DATA)) $(if $(FRACTION),--fraction $(FRACTION)) $(if $(DECOYS),--decoys $(DECOYS))

e2: check-env ## E2 latency: 3 sweeps on fresh stacks + summary (resets the stack!): make e2 [RATES=...] [STEP=120]
	RATES=$(if $(filter command line,$(origin RATES)),$(RATES),250,500,1000,1500,2000,2500,3000) STEP=$(STEP) harness/e2_repeats.sh

e4: ## E4 offline: alerts per rule and Bloom FPR: make e4 DATA=data/raw/fraudTrain.csv
	PYTHONPATH=contracts:generator:flink-job poetry run python harness/e4_offline.py --data-file $(DATA)

eval-e3: check-env ## evaluate accuracy metrics from ClickHouse (E3)
	poetry run python harness/eval_accuracy.py

demo: check-env ## send the scripted impossible-travel pair
	$(COMPOSE) run --rm generator --scenario impossible-travel

smoke: up ## end-to-end: 100 rows in, 100 decisions out
	poetry run pytest -m integration -v

test: ## unit + contract tests
	poetry run pytest -m "not integration"

lint: ## ruff + mypy
	poetry run ruff check .
	poetry run ruff format --check .
	poetry run mypy

sample: ## regenerate data/sample/sparkov_sample.csv
	python3 data/sample/make_sample.py
