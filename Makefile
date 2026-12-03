# Convenience targets for the archive range-recovery stack.
# Docker Compose is the primary path; the `local-*` targets run the same
# uvicorn apps directly with the system Python + user-installed packages
# (used in environments without a Docker daemon).

PYTHON ?= python3
API_URL ?= http://127.0.0.1:8000
SOURCE_URL ?= http://127.0.0.1:8081
DATA_DIR ?= ./data
OID ?= demo-archive-001

.PHONY: help seed test unit compose-up compose-down compose-build demo selftest \
        consolidate-demo consolidate-selftest consolidate-resume \
        local-seed local-source local-api local-check clean

help:
	@echo "Targets:"
	@echo "  seed            Generate deterministic demo data into $(DATA_DIR)"
	@echo "  unit            Run stdlib unit tests (codec + consolidation engine)"
	@echo "  compose-build   Build both Docker images"
	@echo "  up              docker compose up --build (foreground)"
	@echo "  compose-up      docker compose up -d --build"
	@echo "  compose-down   docker compose down"
	@echo "  demo            Run scripts/demo.sh against $(API_URL)/$(SOURCE_URL)"
	@echo "  selftest        Run scripts/selftest.py against live services"
	@echo "  consolidate-demo    Run scripts/demo_consolidation.sh (duplicate sample)"
	@echo "  consolidate-selftest  59 E2E consolidation checks (concurrency/loss)"
	@echo "  consolidate-resume    38 interruption/write-failure/restart checks"
	@echo "  local-check     Seed + unit tests + start both apps + all selftests/demos"

seed:
	$(PYTHON) shard_source/seed.py --data-dir $(DATA_DIR) --object-id $(OID)

unit:
	PYTHONPATH=api $(PYTHON) -m unittest discover -s tests -v

compose-build:
	docker compose build

up:
	docker compose up --build

compose-up:
	docker compose up -d --build
	@echo "API:    http://localhost:8000  (docs /docs)"
	@echo "Source: http://localhost:8081  (fault control /faults)"

compose-down:
	docker compose down

demo:
	API_URL=$(API_URL) SOURCE_URL=$(SOURCE_URL) OBJECT_ID=$(OID) bash scripts/demo.sh

selftest:
	$(PYTHON) scripts/selftest.py --api $(API_URL) --source $(SOURCE_URL) \
	  --original $(DATA_DIR)/objects/$(OID)/object.bin

consolidate-demo:
	API_URL=$(API_URL) SOURCE_URL=$(SOURCE_URL) OBJECT_ID=demo-archive-dedup \
	  DATA_DIR=$(abspath $(DATA_DIR)) bash scripts/demo_consolidation.sh

consolidate-selftest:
	$(PYTHON) scripts/consolidate_selftest.py --api $(API_URL) --source $(SOURCE_URL) \
	  --data-dir $(abspath $(DATA_DIR)) --object-id demo-archive-dedup

consolidate-resume:
	$(PYTHON) scripts/consolidate_resume_test.py

local-seed: seed

local-source:
	DATA_DIR=$(abspath $(DATA_DIR)) OBJECT_ID=$(OID) PYTHONPATH=shard_source \
	  $(PYTHON) -m uvicorn server:app --host 127.0.0.1 --port 8081

local-api:
	MANIFEST_URL=http://127.0.0.1:8081/manifest/$(OID) \
	SHARD_SOURCE_BASE_URL=http://127.0.0.1:8081 \
	SHARD_TIMEOUT_SECONDS=2 PYTHONPATH=api \
	  $(PYTHON) -m uvicorn app.main:app --host 127.0.0.1 --port 8000

local-check:
	bash scripts/local_check.sh

clean:
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
	rm -rf .pytest_cache
