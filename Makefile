.PHONY: install ingest transform test up down docs

VENV := .venv
PYTHON := $(VENV)/bin/python
DBT := $(VENV)/bin/dbt
PYTEST := $(VENV)/bin/pytest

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
