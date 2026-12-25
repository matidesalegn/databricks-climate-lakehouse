# Databricks climate lakehouse. `make help` lists targets.
TARGET ?= dev
PROFILE ?=
VENV ?= .venv
BIN := $(VENV)/bin
DB := databricks $(if $(PROFILE),--profile $(PROFILE),)

.PHONY: help install test lint validate deploy run sample destroy

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

install:  ## Local dev dependencies in .venv (Python 3.11+, Java 17 for PySpark)
	python3 -m venv $(VENV)
	$(BIN)/pip install -q -e ".[dev]"

test:  ## Unit tests on local Spark (no workspace needed)
	$(BIN)/python -m pytest -q

lint:  ## Ruff
	$(BIN)/ruff check src tests scripts

validate:  ## Validate the bundle against your workspace
	$(DB) bundle validate -t $(TARGET)

deploy: validate  ## Deploy schemas, volume, pipeline, job, model and dashboard
	$(DB) bundle deploy -t $(TARGET)

# Deploys first: `make sample` leaves its 50-station cap in the deployed job, and without a new
# deploy the next "full" run would keep it.
run: deploy  ## Deploy, then run the full refresh job (land -> pipeline -> MERGE -> train)
	$(DB) bundle run ghcn_refresh -t $(TARGET)

sample:  ## Quick run on 50 stations
	$(DB) bundle deploy -t $(TARGET) --var="max_stations=50"
	$(DB) bundle run ghcn_refresh -t $(TARGET)

destroy:  ## Remove everything the bundle created (tables included)
	$(DB) bundle destroy -t $(TARGET)
