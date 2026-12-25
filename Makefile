# East Africa health facility access on Spark + Sedona + H3. `make help` lists targets.
SHELL := /bin/bash
DC := docker compose
JOB := $(DC) exec -T job
# SCOPE: empty = all study countries; SCOPE=--sample for Rwanda + Burundi
SCOPE ?=
# DATA_DIR: landing zone + lake, mounted at /data in every container. Start a relative path with
# ./ because Compose takes a bare name for a named volume, and stops: this file defines none.
DATA_DIR ?= ./data
export DATA_DIR

.PHONY: help build up down reset data extract download pipeline bronze silver gold report bench sample test lint shell

help:  ## Show targets
	@grep -E '^[a-z-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-12s %s\n", $$1, $$2}'

build:  ## Build the Spark + Sedona image
	$(DC) build spark-master

data:
	@mkdir -p $(DATA_DIR)/landing $(DATA_DIR)/lake $(DATA_DIR)/spark-events docs/results benchmarks/results

up: data  ## Start the Spark cluster (master, 2 workers) and the job container
	$(DC) up -d --wait spark-master spark-worker-1 spark-worker-2 job
	@echo "Spark master http://localhost:8080   driver UI http://localhost:4040 (while a job runs)"

down:  ## Stop the cluster (keeps ./data)
	$(DC) down

reset: down  ## Delete the lake (keeps downloaded sources)
	@test -n "$(DATA_DIR)" || (echo "DATA_DIR is empty" && exit 1)
	rm -rf "$(DATA_DIR)/lake" "$(DATA_DIR)/spark-events"

extract: data  ## Overture admin areas, health places and OSM medical areas for the study area
	$(DC) run --rm fetch health-access extract-overture $(SCOPE)

download: data  ## HRSL population tiles covering the study area
	$(DC) run --rm fetch health-access download-population $(SCOPE)

bronze silver gold:  ## Run one layer on the cluster
	$(JOB) health-access $@ $(SCOPE)

pipeline:  ## bronze -> silver -> gold on the cluster
	$(JOB) health-access all $(SCOPE)

report:  ## DuckDB summary + maps into docs/results
	$(JOB) health-access report $(SCOPE)

bench:  ## Engineering experiments; results land in benchmarks/results
	$(JOB) health-access-bench $(SCOPE)

sample:  ## Rwanda + Burundi end to end: extract, download, pipeline, report
	$(MAKE) up extract download pipeline report SCOPE=--sample

test:  ## Unit + integration tests inside the image (local Spark)
	docker run --rm --entrypoint python health-access/spark-sedona:local -m pytest -q tests

lint:  ## Ruff
	ruff check src tests

shell:  ## Shell in the job container
	$(DC) exec job bash
