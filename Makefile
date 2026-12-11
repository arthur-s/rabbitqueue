.PHONY: up down reset-vol up-distributed down-distributed logs-workers watch venv install config init-broker reset-broker test lint run-smoke run-demo run-1h run-1h-tiered run-1h-per-tenant

PYTHON ?= python3
VENV ?= .venv
BIN := $(VENV)/bin
WORKERS ?= 3
TOPOLOGY ?= tiered

up:
	docker compose up -d

down:
	docker compose down

reset-vol:
	docker compose --profile distributed down -v

up-distributed:
	RABBITQUEUE_TOPOLOGY=$(TOPOLOGY) docker compose --profile distributed up -d --build --scale worker=$(WORKERS)

down-distributed:
	docker compose --profile distributed down

logs-workers:
	docker compose --profile distributed logs -f worker maintenance

watch:
	$(BIN)/rabbitqueue watch --topology $(TOPOLOGY)

venv:
	$(PYTHON) -m venv $(VENV)
	$(BIN)/pip install --upgrade pip
	$(BIN)/pip install -e ".[dev]"

install: venv

config:
	$(BIN)/rabbitqueue config

init-broker:
	$(BIN)/rabbitqueue broker init --topology $(TOPOLOGY)

reset-broker:
	$(BIN)/rabbitqueue broker reset --topology $(TOPOLOGY)

test:
	$(BIN)/pytest -v

lint:
	$(BIN)/ruff check src tests

run-smoke:
	$(BIN)/rabbitqueue run --profile smoke-2m --topology $(TOPOLOGY)

run-demo:
	$(BIN)/rabbitqueue run --profile demo-10m --topology $(TOPOLOGY)

run-1h:
	$(BIN)/rabbitqueue run --profile soak-1h --topology $(TOPOLOGY)

run-1h-tiered:
	$(BIN)/rabbitqueue run --profile soak-1h --topology tiered

run-1h-per-tenant:
	$(BIN)/rabbitqueue run --profile soak-1h --topology per-tenant
