.PHONY: install ingest transform test up down docs infra-init infra-plan infra-apply infra-destroy

-include .env
export

VENV := .venv
PYTHON := $(VENV)/bin/python
DBT := $(VENV)/bin/dbt
PYTEST := $(VENV)/bin/pytest
GRAFANA_PORT ?= 3000
LOCALSTACK_PORT ?= 4566
TF_VAR_grafana_url ?= http://localhost:$(GRAFANA_PORT)
TF_VAR_localstack_endpoint ?= http://localhost:$(LOCALSTACK_PORT)
export TF_VAR_grafana_url
export TF_VAR_localstack_endpoint

TF_CMD = if command -v terraform >/dev/null 2>&1; then \
		cd infra && terraform $(1); \
	else \
		docker run --rm --network host \
			-u $$(id -u):$$(id -g) \
			-v $(CURDIR)/infra:/workspace \
			-w /workspace \
			-e HOME=/tmp \
			-e TF_VAR_grafana_url="$(TF_VAR_grafana_url)" \
			-e TF_VAR_localstack_endpoint="$(TF_VAR_localstack_endpoint)" \
			hashicorp/terraform:1.10 $(1); \
	fi

install:
	@if command -v uv >/dev/null 2>&1; then \
		uv venv --clear --python /usr/bin/python3 $(VENV); \
		uv pip install --python $(PYTHON) -e .; \
	else \
		python3 -m venv --clear $(VENV); \
		$(VENV)/bin/pip install --upgrade pip; \
		$(VENV)/bin/pip install -e .; \
	fi

ingest:
	$(PYTHON) ingestion/load_celestrak.py
	$(PYTHON) ingestion/load_ucs.py

transform:
	cd transform && $(CURDIR)/$(DBT) seed --profiles-dir . && $(CURDIR)/$(DBT) snapshot --profiles-dir . && $(CURDIR)/$(DBT) run --profiles-dir .

test:
	$(PYTEST) tests/
	@if [ -f transform/dbt_project.yml ]; then \
		cd transform && $(CURDIR)/$(DBT) test --profiles-dir .; \
	fi

up:
	docker compose up -d

down:
	docker compose down

docs:
	cd transform && $(CURDIR)/$(DBT) docs generate --profiles-dir .

infra-init:
	@$(call TF_CMD,init)

infra-plan:
	@$(call TF_CMD,plan)

infra-apply:
	@$(call TF_CMD,init)
	@$(call TF_CMD,apply -auto-approve)

infra-destroy:
	@$(call TF_CMD,destroy -auto-approve)
