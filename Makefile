# Databricks climate lakehouse. `make help` lists targets.
TARGET ?= dev
PROFILE ?=
DB := databricks $(if $(PROFILE),--profile $(PROFILE),)

.PHONY: help install test lint validate deploy run sample destroy

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-10s %s\n", $$1, $$2}'

install:  ## Local dev dependencies (Python 3.11+, Java 17 for PySpark)
	python3 -m pip install -e ".[dev]" scikit-learn

test:  ## Unit tests on local Spark (no workspace needed)
	python3 -m pytest -q

lint:  ## Ruff
	ruff check src tests scripts

validate:  ## Validate the bundle against your workspace
	$(DB) bundle validate -t $(TARGET)

deploy: validate  ## Deploy schemas, volume, pipeline, job, model and dashboard
	$(DB) bundle deploy -t $(TARGET)

run:  ## Run the full refresh job (land -> pipeline -> MERGE -> train)
	$(DB) bundle run ghcn_refresh -t $(TARGET)

sample:  ## Quick run on 50 stations
	$(DB) bundle deploy -t $(TARGET) --var="max_stations=50"
	$(DB) bundle run ghcn_refresh -t $(TARGET)

destroy:  ## Remove everything the bundle created (tables included)
	$(DB) bundle destroy -t $(TARGET)
