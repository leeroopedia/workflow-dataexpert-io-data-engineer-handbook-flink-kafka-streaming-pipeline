ENV_FILE ?= config/flink-env.env
PLATFORM ?= linux/amd64

# COLORS
GREEN  := $(shell tput -Txterm setaf 2)
YELLOW := $(shell tput -Txterm setaf 3)
WHITE  := $(shell tput -Txterm setaf 7)
RESET  := $(shell tput -Txterm sgr0)

TARGET_MAX_CHAR_NUM=20

## Show help with `make help`
help:
	@echo ''
	@echo 'Usage:'
	@echo '  $${YELLOW}make$${RESET} $${GREEN}<target>$${RESET}'
	@echo ''
	@echo 'Targets:'
	@awk '/^[a-zA-Z\-\_0-9]+:/ { \
		helpMessage = match(lastLine, /^## (.*)/); \
		if (helpMessage) { \
			helpCommand = substr($$1, 0, index($$1, ":")-1); \
			helpMessage = substr(lastLine, RSTART + 3, RLENGTH); \
			printf "  $${YELLOW}%-$(TARGET_MAX_CHAR_NUM)s$${RESET} $${GREEN}%s$${RESET}\n", helpCommand, helpMessage; \
		} \
	} \
	{ lastLine = $$0 }' $(MAKEFILE_LIST)

.PHONY: build
## Build the Flink Docker image with PyFlink and connectors
build:
	docker build --platform $(PLATFORM) -f docker/Dockerfile -t eczachly-pyflink .

.PHONY: up
## Build the image and start the Flink cluster
up:
	docker compose -f docker/docker-compose.yml --env-file $(ENV_FILE) up --build --remove-orphans -d

.PHONY: down
## Shut down the Flink cluster
down:
	docker compose -f docker/docker-compose.yml down --remove-orphans

.PHONY: job
## Submit the streaming enrichment job
job:
	docker compose -f docker/docker-compose.yml exec jobmanager ./bin/flink run -py /opt/src/jobs/streaming_job.py --pyFiles /opt/src -d

.PHONY: aggregation-job
## Submit the windowed aggregation job
aggregation-job:
	docker compose -f docker/docker-compose.yml exec jobmanager ./bin/flink run -py /opt/src/jobs/aggregation_job.py --pyFiles /opt/src -d

.PHONY: stop
## Stop all services
stop:
	docker compose -f docker/docker-compose.yml stop

.PHONY: start
## Start all services
start:
	docker compose -f docker/docker-compose.yml start

.PHONY: clean
## Stop and remove containers and dangling images
clean:
	docker compose -f docker/docker-compose.yml stop
	docker compose -f docker/docker-compose.yml rm -f
	docker images | grep "<none>" | awk '{print $$3}' | xargs -r docker rmi

.PHONY: psql
## Connect to the PostgreSQL database via psql
psql:
	docker exec -it eczachly-flink-postgres psql -U postgres -d postgres

.PHONY: init-db
## Initialize the PostgreSQL sink tables
init-db:
	docker exec -i eczachly-flink-postgres psql -U postgres -d postgres < sql/init.sql
