PROJECT ?= $(shell gcloud config get-value project 2>/dev/null)
REGION  := us-central1
STATE   := $(PROJECT)-lake-tfstate
TF      := terraform -chdir=infra
# CDC=true also creates the trading source (Cloud SQL, Kafka Connect + Debezium, simulator): ~$0.4/h more.
CDC     ?= false
TFVARS  := -var project_id=$(PROJECT) -var cdc_enabled=$(CDC)
IMAGE_REPO = $(REGION)-docker.pkg.dev/$(PROJECT)/lake-images/ingester
TRADING_REPO = $(REGION)-docker.pkg.dev/$(PROJECT)/lake-images/trading
MARTS_REPO = $(REGION)-docker.pkg.dev/$(PROJECT)/lake-images/marts

.PHONY: help catalog ci lint typecheck test test-e2e test-fast bench cdc-up cdc-down flink-up ingest-local trading tf-check bootstrap plan infra image trading-image marts-image ingester deploy up verify down logs-ingester logs-spark

help:          ## list targets
	@grep -E '^[a-z0-9-]+:.*##' $(MAKEFILE_LIST) | awk -F':.*## ' '{printf "  %-14s %s\n", $$1, $$2}'

# ---------- quality gates (same commands CI runs) ----------
ci: lint typecheck tf-check test   ## everything CI runs

lint:          ## ruff lint + format check
	uv run ruff check .
	uv run ruff format --check .

typecheck:     ## ty, every rule an error
	uv run ty check

test:          ## all tests, including local Spark + Iceberg
	AIRFLOW_HOME=$$(mktemp -d) AIRFLOW__CORE__LOAD_EXAMPLES=False uv run pytest -q

test-e2e:      ## end to end in Docker: CDC through Spark to silver, and the Flink real-time path
	AIRFLOW_HOME=$$(mktemp -d) uv run pytest -q -m e2e

test-fast:     ## unit tests only (no Spark)
	AIRFLOW_HOME=$$(mktemp -d) AIRFLOW__CORE__LOAD_EXAMPLES=False uv run pytest -q -m "not spark"

bench:         ## benchmark scale, incremental vs rebuild, small files on local Iceberg; writes docs/benchmark.md
	uv run python -m scripts.benchmark

catalog:       ## regenerate governance/CATALOG.md from the data contracts
	uv run python -c "from governance import contracts; contracts.CATALOG.write_text(contracts.render_catalog(contracts.load()))"

cdc-up:        ## local CDC stack: Postgres + Kafka + Debezium, connector registered
	docker compose up -d --wait
	uv run python -m trading.local_connector

flink-up:      ## local real-time path: the CDC stack plus Flink, with the slippage job running
	docker compose --profile flink up -d --wait --build
	uv run python -m trading.local_connector
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic coinbase.trades.raw --partitions 3
	docker compose exec jobmanager /opt/flink/jobs/job.sh start

cdc-down:      ## stop the local stack (CDC and Flink) and delete its data
	docker compose --profile flink down -v

ingest-local:  ## run the ingester against the local Kafka: live Coinbase trades for the products the simulator trades
	KAFKA_BOOTSTRAP=localhost:29092 KAFKA_AUTH=none TOPIC_RAW=coinbase.trades.raw TOPIC_DLQ=coinbase.trades.dlq \
	  PRODUCTS=BTC-USD,ETH-USD PORT=18080 uv run python -m ingest.app

trading:       ## run the paper-trading service against the local database
	DATABASE_URL=postgresql://trading:local-dev-only@localhost:15432/trading uv run python -m trading.simulator

tf-check:      ## terraform fmt + validate (in a throwaway copy, so the real backend setup is never touched)
	terraform -chdir=infra fmt -check -recursive
	@tmp=$$(mktemp -d) && mkdir $$tmp/infra && cp infra/*.tf infra/.terraform.lock.hcl $$tmp/infra/ && \
	  mkdir $$tmp/trading && cp trading/debezium.json $$tmp/trading/ && \
	  terraform -chdir=$$tmp/infra init -backend=false -input=false >/dev/null && terraform -chdir=$$tmp/infra validate

# ---------- deployment ----------
bootstrap:     ## create the Terraform state bucket (once per project)
	gcloud storage buckets describe gs://$(STATE) >/dev/null 2>&1 || \
	  gcloud storage buckets create gs://$(STATE) --location=$(REGION) --uniform-bucket-level-access --public-access-prevention
	gcloud storage buckets update gs://$(STATE) --versioning
	$(TF) init -input=false -reconfigure -backend-config="bucket=$(STATE)"

# Local state (built image tags) lives in .cache/, with the tool caches.
IMAGE_FILE := .cache/ingester-image
TRADING_IMAGE_FILE := .cache/trading-image
MARTS_IMAGE_FILE := .cache/marts-image
# $(shell), not $(wildcard): make caches directory listings, so wildcard misses a tag file written earlier in the same run.
# Keeps the running ingester: the image just built ($(IMAGE_FILE)), else the one deployed now (a CI runner has no
# image file). Without either, apply would delete the Cloud Run service. Empty only on a first-ever deploy.
CURRENT_IMAGE = $(shell cat $(IMAGE_FILE) 2>/dev/null || gcloud run services describe lake-ingester --region $(REGION) \
  --project $(PROJECT) --format='value(spec.template.spec.containers[0].image)' 2>/dev/null)
CURRENT_TRADING_IMAGE = $(shell cat $(TRADING_IMAGE_FILE) 2>/dev/null || gcloud run worker-pools describe lake-trading \
  --region $(REGION) --project $(PROJECT) --format='value(template.containers[0].image)' 2>/dev/null)
IMAGE_VAR = $(if $(CURRENT_IMAGE),-var ingester_image=$(CURRENT_IMAGE)) \
  $(if $(CURRENT_TRADING_IMAGE),-var trading_image=$(CURRENT_TRADING_IMAGE)) \
  $(if $(shell cat $(MARTS_IMAGE_FILE) 2>/dev/null),-var marts_image=$(shell cat $(MARTS_IMAGE_FILE)))

plan:          ## terraform plan against the live state (read-only)
	$(TF) init -input=false -reconfigure -backend-config="bucket=$(STATE)" >/dev/null
	$(TF) plan -input=false -no-color $(TFVARS) $(IMAGE_VAR)

infra:         ## everything but a first-time ingester (Kafka and Composer take ~25 min each, in parallel)
	$(TF) apply -input=false -auto-approve $(TFVARS) $(IMAGE_VAR)

image:         ## build the ingester image with Cloud Build; writes the tag to .cache/ingester-image
	$(eval TAG := $(shell git rev-parse --short HEAD 2>/dev/null || echo nogit)-$(shell date -u +%Y%m%d%H%M%S))
	gcloud builds submit --region=$(REGION) --config ingest/cloudbuild.yaml --substitutions=_IMAGE=$(IMAGE_REPO):$(TAG) .
	mkdir -p .cache && echo $(IMAGE_REPO):$(TAG) > $(IMAGE_FILE)

ingester:      ## deploy the Cloud Run ingester with the image just built
	$(TF) apply -input=false -auto-approve $(TFVARS) $(IMAGE_VAR) -var ingester_image=$$(cat $(IMAGE_FILE))

trading-image: ## build the trading simulator image; writes the tag to .cache/trading-image (deployed with CDC=true)
	$(eval TAG := $(shell git rev-parse --short HEAD 2>/dev/null || echo nogit)-$(shell date -u +%Y%m%d%H%M%S))
	gcloud builds submit --region=$(REGION) --config ingest/cloudbuild.yaml \
	  --substitutions=_IMAGE=$(TRADING_REPO):$(TAG),_DOCKERFILE=trading/Dockerfile .
	mkdir -p .cache && echo $(TRADING_REPO):$(TAG) > $(TRADING_IMAGE_FILE)

marts-image:   ## build the dbt marts Spark container image; writes the tag to .cache/marts-image
	$(eval TAG := $(shell git rev-parse --short HEAD 2>/dev/null || echo nogit)-$(shell date -u +%Y%m%d%H%M%S))
	gcloud builds submit --region=$(REGION) --config ingest/cloudbuild.yaml \
	  --substitutions=_IMAGE=$(MARTS_REPO):$(TAG),_DOCKERFILE=analytics/Dockerfile .
	mkdir -p .cache && echo $(MARTS_REPO):$(TAG) > $(MARTS_IMAGE_FILE)

deploy:        ## upload Spark code + DAGs as a new immutable release
	./scripts/deploy.sh

up: bootstrap infra image marts-image ingester deploy   ## full replay from nothing
	@echo "Up. Airflow: $$($(TF) output -raw airflow_uri)  — data appears within ~15 min; run 'make verify'."

verify:        ## end-to-end check through BigQuery
	./scripts/verify.sh

down:          ## destroy everything and list leftovers
	PROJECT=$(PROJECT) ./scripts/down.sh

logs-ingester: ## recent ingester logs
	gcloud logging read 'resource.type="cloud_run_revision" AND resource.labels.service_name="lake-ingester"' --limit=30 --freshness=30m --format='value(timestamp,severity,jsonPayload.event,jsonPayload)'

logs-spark:    ## recent structured logs from Spark jobs
	gcloud logging read 'resource.type="cloud_dataproc_batch" AND jsonPayload.message:"\"event\""' --limit=30 --freshness=1h --format='value(timestamp,resource.labels.batch_id,jsonPayload.message)'
