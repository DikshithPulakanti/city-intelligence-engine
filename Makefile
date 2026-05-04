.PHONY: help install install-dev lint format type-check test test-unit test-integration \
        run-pipeline run-api run-dashboard mlflow-ui clean docker-up docker-down

PYTHON   := python3.11
PIP      := $(PYTHON) -m pip
UVICORN  := uvicorn
PYTEST   := pytest
RUFF     := ruff
MYPY     := mypy

# ── Default target ────────────────────────────────────────────────────────────
help:
	@echo ""
	@echo "  City Intelligence Engine — Available Make targets"
	@echo "  ─────────────────────────────────────────────────"
	@echo "  install          Install all dependency groups via pip"
	@echo "  install-dev      Install dev + all dependency groups"
	@echo "  lint             Run ruff linter (check only)"
	@echo "  format           Run ruff formatter + auto-fix lints"
	@echo "  type-check       Run mypy static type checker"
	@echo "  test             Run full pytest suite with coverage"
	@echo "  test-unit        Run unit tests only"
	@echo "  test-integration Run integration tests only"
	@echo "  run-pipeline     Execute the main Spark + dbt pipeline"
	@echo "  run-api          Start FastAPI inference server (hot-reload)"
	@echo "  run-dashboard    Launch Streamlit dashboard"
	@echo "  mlflow-ui        Open MLflow tracking UI"
	@echo "  docker-up        Start all services via docker-compose"
	@echo "  docker-down      Stop and remove docker-compose services"
	@echo "  clean            Remove build artifacts and caches"
	@echo ""

# ── Installation ──────────────────────────────────────────────────────────────
install:
	$(PIP) install -e ".[ingestion,pipeline,models,serving,dashboard,monitoring]"

install-dev:
	$(PIP) install -e ".[all]"
	pre-commit install

# ── Code Quality ──────────────────────────────────────────────────────────────
lint:
	$(RUFF) check .

format:
	$(RUFF) format .
	$(RUFF) check --fix .

type-check:
	$(MYPY) ingestion pipeline models serving dashboard monitoring

# ── Testing ───────────────────────────────────────────────────────────────────
test:
	$(PYTEST) tests/ -v --cov=. --cov-report=term-missing --cov-report=html

test-unit:
	$(PYTEST) tests/unit/ -v -m "not integration"

test-integration:
	$(PYTEST) tests/integration/ -v -m integration

# ── Pipeline ──────────────────────────────────────────────────────────────────
run-pipeline:
	@echo "▶  Running ingestion producers..."
	$(PYTHON) -m ingestion.main
	@echo "▶  Running Spark transformations..."
	$(PYTHON) -m pipeline.spark_jobs.main
	@echo "▶  Running dbt models..."
	cd pipeline/dbt && dbt run --profiles-dir .
	@echo "✓  Pipeline complete."

# ── Serving ───────────────────────────────────────────────────────────────────
run-api:
	@echo "▶  Starting FastAPI on http://localhost:$${API_PORT:-8000}"
	$(UVICORN) serving.main:app \
		--host $${API_HOST:-0.0.0.0} \
		--port $${API_PORT:-8000} \
		--reload

# ── Dashboard ─────────────────────────────────────────────────────────────────
run-dashboard:
	@echo "▶  Launching Streamlit on http://localhost:$${STREAMLIT_PORT:-8501}"
	streamlit run dashboard/app.py \
		--server.port $${STREAMLIT_PORT:-8501} \
		--server.headless true

# ── MLflow ────────────────────────────────────────────────────────────────────
mlflow-ui:
	mlflow ui --port 5000 --host 0.0.0.0

# ── Docker ────────────────────────────────────────────────────────────────────
docker-up:
	docker compose -f infra/docker-compose.yml up -d --build

docker-down:
	docker compose -f infra/docker-compose.yml down -v

# ── Clean ─────────────────────────────────────────────────────────────────────
clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type f -name "*.pyc" -delete
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	rm -rf build/ dist/ .eggs/ .pytest_cache/ .ruff_cache/ .mypy_cache/
	rm -rf htmlcov/ .coverage coverage.xml
	rm -rf mlruns/ mlartifacts/ spark-warehouse/ derby.log metastore_db/
	@echo "✓  Workspace cleaned."
