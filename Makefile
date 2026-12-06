DC := docker compose -f infra/docker-compose.yml
RUN := $(DC) run --rm pipeline
RUN_NODEPS := $(DC) run --rm --no-deps pipeline

.PHONY: help build up down data profile pipeline step test idempotency cqlsh cqlsh-queries evidence clean reset logs

help:            ## List targets
	@grep -E '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-15s %s\n", $$1, $$2}'

build:           ## Build the pipeline image (Python 3.11 + Java 17 + PySpark 3.5)
	$(DC) build pipeline

up:              ## Start Cassandra and wait until it is healthy
	$(DC) up -d --wait cassandra

down:            ## Stop containers (keeps the Cassandra volume)
	$(DC) down

data:            ## Extract the official dataset zip into data/landing (verified by SHA-256)
	$(RUN_NODEPS) extract

profile:         ## Landing profiling + event-time disorder (evidence/profiling)
	$(RUN_NODEPS) profile

pipeline: up     ## Run the full pipeline end to end (extracts Landing if missing)
	$(RUN) run-all

step: up         ## Run a single step: make step S=silver
	$(RUN) $(S)

test:            ## Unit tests (no Cassandra needed); report in evidence/tests/
	@mkdir -p evidence/tests
	$(DC) run --rm --no-deps --entrypoint pytest pipeline -q -p no:cacheprovider \
		--junitxml=evidence/tests/junit.xml tests | tee evidence/tests/pytest_output.txt

idempotency: up  ## Re-run the pipeline and compare counts (evidence/idempotency.md)
	$(RUN) idempotency-check

cqlsh:           ## Interactive cqlsh
	docker exec -it cpa-cassandra cqlsh

cqlsh-queries: up ## Run cql/queries.cql in cqlsh (evidence/queries/cqlsh_output.txt)
	docker exec cpa-cassandra cqlsh -f /cql/queries.cql > evidence/queries/cqlsh_output.txt
	@echo "written evidence/queries/cqlsh_output.txt"

evidence: profile pipeline idempotency cqlsh-queries test ## Pipeline + idempotency + cqlsh output + tests
	cp logs/pipeline.log evidence/logs_pipeline.jsonl

clean:           ## Remove lake, checkpoints, metadata and logs (keeps Landing and Cassandra)
	$(RUN_NODEPS) clean lake checkpoints meta logs

reset: up        ## Full reset: everything generated + Cassandra keyspace
	$(RUN) clean all

logs:            ## Tail the structured pipeline log
	tail -f logs/pipeline.log
