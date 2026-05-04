# City Intelligence Engine

> **Real-time urban analytics** — fusing geospatial, socioeconomic, and behavioral signals to predict city-level trends and surface actionable insights for planners, businesses, and researchers.

![Python](https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.111-009688?style=flat-square&logo=fastapi&logoColor=white)
![Apache Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C?style=flat-square&logo=apachespark&logoColor=white)
![PyTorch](https://img.shields.io/badge/PyTorch-2.3-EE4C2C?style=flat-square&logo=pytorch&logoColor=white)
![MLflow](https://img.shields.io/badge/MLflow-2.13-0194E2?style=flat-square&logo=mlflow&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.35-FF4B4B?style=flat-square&logo=streamlit&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?style=flat-square&logo=redis&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.7-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![dbt](https://img.shields.io/badge/dbt-1.8-FF694B?style=flat-square&logo=dbt&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

---

## What Is It?

City Intelligence Engine (CIE) is an end-to-end ML platform that ingests live data streams from urban APIs (NYC Open Data, Yelp, transit feeds, weather), transforms them through a Spark + dbt pipeline, trains predictive models (Graph Neural Networks, XGBoost, LLM embeddings), serves real-time predictions via a FastAPI endpoint, and renders them on an interactive geospatial dashboard built with Kepler.gl and Streamlit.

Use cases include:
- **Neighborhood vitality scoring** — predict business churn, foot traffic, and safety trends
- **Infrastructure stress detection** — surface 311 complaint hotspots before they escalate
- **Mobility demand forecasting** — anticipate taxi/bike demand by hour and zone
- **Urban equity analysis** — identify resource deserts overlaid with demographic signals

---

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────────────┐
│                           City Intelligence Engine                               │
│                                                                                  │
│  ┌──────────────┐    ┌──────────────┐    ┌──────────────┐    ┌──────────────┐  │
│  │   Data       │    │   Pipeline   │    │   Models     │    │   Serving    │  │
│  │  Sources     │    │              │    │              │    │              │  │
│  │              │    │  ┌────────┐  │    │  ┌────────┐  │    │  ┌────────┐ │  │
│  │ NYC OpenData ├───►│  │ Kafka  │  │    │  │  GNN   │  │    │  │FastAPI │ │  │
│  │ Yelp Fusion  │    │  │Producer│  │    │  │XGBoost │  │    │  │  /v1/  │ │  │
│  │ 311 / 911    │    │  └───┬────┘  │    │  │LightGBM│  │    │  │predict │ │  │
│  │ Taxi/Bike    │    │      │       │    │  │Sentence│  │    │  └───┬────┘ │  │
│  │ Weather      │    │  ┌───▼────┐  │    │  │Transf. │  │    │      │      │  │
│  │ Census TIGER │    │  │ Spark  │  │    │  └───┬────┘  │    │  ┌───▼────┐ │  │
│  └──────────────┘    │  │  ETL   │  │    │      │       │    │  │ Redis  │ │  │
│                      │  └───┬────┘  │    │  ┌───▼────┐  │    │  │ Cache  │ │  │
│                      │      │       │    │  │ MLflow │  │    │  └───┬────┘ │  │
│                      │  ┌───▼────┐  │    │  │Registry│  │    │      │      │  │
│                      │  │  dbt   │  │    │  └────────┘  │    │  ┌───▼────┐ │  │
│                      │  │ models │  │    └──────────────┘    │  │Streamlt│ │  │
│                      │  └───┬────┘  │                        │  │Kepler  │ │  │
│                      │      │       │    ┌──────────────┐    │  │.gl Map │ │  │
│                      │  ┌───▼────┐  │    │  Monitoring  │    │  └────────┘ │  │
│                      │  │Feature │  │    │              │    └──────────────┘  │
│                      │  │ Store  │  │    │  Evidently   │                      │
│                      │  │(Redis/ │  │    │  Drift +     │                      │
│                      │  │Postgres│  │    │  Data Quality│                      │
│                      │  └────────┘  │    └──────────────┘                      │
│                      └──────────────┘                                           │
└──────────────────────────────────────────────────────────────────────────────────┘
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| **Ingestion** | Kafka, `kafka-python`, `httpx`, NYC Open Data, Yelp API |
| **Pipeline** | Apache Spark 3.5, dbt-DuckDB, Polars, Great Expectations |
| **Models** | PyTorch, PyG (GNN), XGBoost, LightGBM, SHAP, Optuna, MLflow, Transformers |
| **Serving** | FastAPI, Uvicorn, Pydantic v2, Redis |
| **Dashboard** | Streamlit, Kepler.gl, Plotly, Folium, GeoPandas, H3 |
| **Monitoring** | Evidently AI (drift + data quality) |
| **Infra** | Docker Compose, Terraform, PostgreSQL + PostGIS |
| **Dev** | Ruff, mypy, pytest, pre-commit, GitHub Actions |

---

## Project Structure

```
city-intelligence-engine/
├── ingestion/          # Kafka producers & REST API connectors
├── pipeline/           # Spark ETL jobs + dbt transformation models
├── models/             # ML model training, tuning & evaluation code
├── serving/            # FastAPI inference service + Redis caching
├── dashboard/          # Streamlit app + Kepler.gl geospatial views
├── monitoring/         # Evidently drift detection & alerting
├── infra/              # docker-compose.yml + Terraform configs
├── notebooks/          # EDA and model experiment notebooks
├── tests/              # pytest unit + integration test suite
├── data/               # Local sample data only (gitignored raw/processed)
├── .github/workflows/  # CI/CD pipelines
├── pyproject.toml      # Dependency management (PEP 621)
├── Makefile            # Developer convenience targets
└── .env.example        # Required environment variable template
```

---

## Quick Start

### Prerequisites

- Python 3.11+
- Docker & Docker Compose
- `make`

### 1 — Clone & enter the repo

```bash
git clone https://github.com/your-org/city-intelligence-engine.git
cd city-intelligence-engine
```

### 2 — Configure environment

```bash
cp .env.example .env
# Edit .env and fill in your API keys and connection strings
```

### 3 — Install dependencies

```bash
# Install all dependency groups (dev included)
make install-dev

# Or install only what you need, e.g. just serving:
pip install -e ".[serving]"
```

### 4 — Start infrastructure services

```bash
make docker-up   # Starts Kafka, Postgres, Redis, MLflow via docker-compose
```

### 5 — Run the full pipeline

```bash
make run-pipeline
```

### 6 — Start the API server

```bash
make run-api
# → http://localhost:8000/docs  (Swagger UI)
```

### 7 — Launch the dashboard

```bash
make run-dashboard
# → http://localhost:8501
```

### 8 — Open the MLflow UI

```bash
make mlflow-ui
# → http://localhost:5000
```

---

## Development

```bash
make lint          # Ruff linter (check only)
make format        # Ruff auto-format + fix
make type-check    # mypy
make test          # Full pytest suite with coverage
make test-unit     # Unit tests only
make clean         # Remove all build/cache artifacts
```

---

## Environment Variables

See [`.env.example`](.env.example) for the full list. Key variables:

| Variable | Description |
|---|---|
| `OPENAI_API_KEY` | OpenAI API key for LLM-powered features |
| `NYC_OPENDATA_APP_TOKEN` | NYC Open Data application token |
| `YELP_API_KEY` | Yelp Fusion API key |
| `MLFLOW_TRACKING_URI` | MLflow tracking server URL |
| `POSTGRES_URL` | PostgreSQL + PostGIS connection string |
| `REDIS_URL` | Redis connection string (feature store & cache) |

---

## License

MIT © City Intelligence Engine Contributors
