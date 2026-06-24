# Weather Analytics Pipeline

A production-style **ETL / ELT data pipeline** that extracts hourly weather observations from the [Open-Meteo API](https://open-meteo.com/), transforms and validates the data, loads it into a **star-schema SQLite database**, and automates the full workflow with **Apache Airflow**.

---

## Table of Contents

1. [Project Overview](#project-overview)
2. [Architecture](#architecture)
3. [Star Schema Design](#star-schema-design)
4. [Project Structure](#project-structure)
5. [Quick Start](#quick-start)
6. [Running the Pipeline](#running-the-pipeline)
7. [Airflow Setup](#airflow-setup)
8. [Running Tests](#running-tests)
9. [Configuration](#configuration)
10. [ETL vs ELT Comparison](#etl-vs-elt-comparison)
11. [Software Engineering Practices](#software-engineering-practices)

---

## Project Overview

| Item | Detail |
|------|--------|
| **Data source** | Open-Meteo public API (no API key required) |
| **Locations** | Cape Town, Johannesburg, Durban, Pretoria, Port Elizabeth |
| **Granularity** | Hourly observations |
| **Database** | SQLite (schema portable to PostgreSQL) |
| **Automation** | Apache Airflow — runs daily at 06:00 UTC |
| **Testing** | pytest with mocked HTTP and DB calls |

---

## Architecture

```
Open-Meteo API
      │
      ▼
┌─────────────┐      ┌──────────────────┐      ┌───────────────┐      ┌──────────────┐
│  Extractor  │ ───► │   Transformer    │ ───► │   Validator   │ ───► │    Loader    │
│ (HTTP/JSON) │      │ (pandas, derive) │      │ (rules/QA)   │      │  (SQLite)    │
└─────────────┘      └──────────────────┘      └───────────────┘      └──────────────┘

ELT variant:
Extractor ──► Staging Table (raw JSON) ──► SQL transforms ──► Star Schema tables
```

### Airflow task dependency chain

```
extract_task >> transform_task >> validate_task >> load_task
```

---

## Star Schema Design

### Fact Table — `fact_weather`

| Column | Type | Description |
|--------|------|-------------|
| `observation_id` | INTEGER PK | Surrogate key |
| `date_id` | INTEGER FK | References `dim_date` |
| `time_id` | INTEGER FK | References `dim_time` |
| `location_name` | TEXT FK | References `dim_location` |
| `temperature_2m` | REAL | Air temperature at 2 m height (°C) |
| `apparent_temperature` | REAL | Feels-like temperature (°C) |
| `relative_humidity_2m` | REAL | Relative humidity (%) |
| `precipitation` | REAL | Total precipitation in the hour (mm) |
| `wind_speed_10m` | REAL | Wind speed at 10 m (km/h) |
| `wind_direction_10m` | REAL | Wind direction in degrees (0–360) |
| `wind_direction_cardinal` | TEXT | Cardinal direction (N, NE, E …) |
| `surface_pressure` | REAL | Sea-level pressure (hPa) |
| `cloud_cover` | REAL | Total cloud cover (%) |
| `visibility` | REAL | Horizontal visibility (m) |
| `heat_index` | REAL | Derived feels-like for hot/humid conditions (°C) |
| `weather_code` | INTEGER FK | References `dim_weather_condition` |
| `extracted_at` | TEXT | UTC timestamp of API extraction |

### Dimension Tables

**`dim_date`** — one row per calendar date  
`date_id` (YYYYMMDD) · `full_date` · `year` · `month` · `month_name` · `day` · `quarter` · `week_number` · `day_of_week` · `is_weekend`

**`dim_time`** — one row per hour of day (0–23)  
`time_id` · `hour` · `period_of_day` (Morning / Afternoon / Evening / Night)

**`dim_location`** — one row per monitoring station  
`location_id` · `location_name` · `latitude` · `longitude` · `timezone`

**`dim_weather_condition`** — WMO weather code lookup  
`weather_code` · `description` · `category`

### Relationship Diagram

```
dim_date          dim_time          dim_location      dim_weather_condition
   │                  │                  │                       │
   └──────────────────┴──────────────────┴───────────────────────┘
                                    │
                             fact_weather
```

---

## Project Structure

```
weather_analytics/
├── config/
│   └── config.py              # All settings (API params, DB path, thresholds)
├── pipeline/
│   ├── extractor.py           # Open-Meteo API client
│   ├── transformer.py         # Pandas transformations + star-schema builders
│   ├── validator.py           # Data quality checks
│   ├── loader.py              # SQLite upsert logic
│   ├── pipeline.py            # WeatherETLPipeline class (orchestrator)
│   └── elt_pipeline.py        # WeatherELTPipeline class (ELT variant)
├── utils/
│   ├── logger.py              # Rotating file + console logger
│   └── db.py                  # SQLite connection utilities
├── dags/
│   └── weather_pipeline_dag.py  # Airflow DAG
├── sql/
│   └── schema.sql             # DDL — star schema
├── tests/
│   ├── test_extractor.py
│   ├── test_transformer.py
│   ├── test_validator.py
│   └── test_loader.py
├── logs/
│   └── pipeline.log           # Rotating log file (auto-created)
├── data/
│   └── weather_analytics.db   # SQLite database (auto-created)
├── conftest.py                # pytest path setup
├── main.py                    # CLI entry point
└── requirements.txt
```

---

## Quick Start

### 1. Clone and install

```bash
git clone <your-repo-url>
cd weather_analytics

python -m venv .venv
# Windows:
.venv\Scripts\activate
# Mac/Linux:
source .venv/bin/activate

pip install -r requirements.txt
```

### 2. Run the ETL pipeline

```bash
python main.py
```

### 3. Run the ELT variant

```bash
python main.py --elt
```

### 4. Run for a specific date

```bash
python main.py --date 2024-06-01
```

---

## Running the Pipeline

The `main.py` script is the CLI entry point.

| Flag | Effect |
|------|--------|
| *(none)* | ETL pipeline for today |
| `--elt` | ELT pipeline (raw → staging → SQL transform) |
| `--date YYYY-MM-DD` | Override the target date |

Logs are written to `logs/pipeline.log` and mirrored to the console.

---

## Airflow Setup

### Install Airflow (standalone — for local testing)

```bash
pip install "apache-airflow>=2.8.0" --constraint \
  "https://raw.githubusercontent.com/apache/airflow/constraints-2.8.0/constraints-3.11.txt"

export AIRFLOW_HOME=~/airflow
airflow db init
airflow users create --username admin --password admin \
    --firstname Air --lastname Flow --role Admin --email admin@example.com
```

### Copy the DAG

```bash
cp dags/weather_pipeline_dag.py ~/airflow/dags/
```

### Start Airflow

```bash
airflow standalone
```

Open **http://localhost:8080** → log in → find `weather_analytics_pipeline` → enable it.

### Task dependency explanation

| Task | Depends on | What it does |
|------|-----------|--------------|
| `extract_task` | — | Calls Open-Meteo API; pushes raw JSON to XCom |
| `transform_task` | `extract_task` | Pulls raw JSON; applies all transformations; pushes DataFrames to XCom |
| `validate_task` | `transform_task` | Pulls DataFrames; runs quality checks; raises on failure (blocks load) |
| `load_task` | `validate_task` | Pulls DataFrames; upserts into star-schema tables |

---

## Running Tests

```bash
# From the weather_analytics/ directory
pytest tests/ -v

# With coverage report
pytest tests/ -v --cov=pipeline --cov-report=term-missing
```

All tests mock external dependencies (HTTP requests, database connections) so no API key or live database is required.

---

## Configuration

Edit `config/config.py` to customise:

| Setting | Purpose |
|---------|---------|
| `LOCATIONS` | List of lat/lon locations to monitor |
| `HOURLY_VARIABLES` | API fields to request |
| `API_TIMEOUT` | HTTP timeout in seconds |
| `DATABASE_URL` | Override with `DATABASE_URL` env var for PostgreSQL |
| `LOG_LEVEL` | Override with `LOG_LEVEL` env var (`DEBUG`, `INFO`, `WARNING`) |
| `VALID_TEMP_RANGE` | Acceptable temperature bounds (°C) |

---

## ETL vs ELT Comparison

| Aspect | ETL (`pipeline.py`) | ELT (`elt_pipeline.py`) |
|--------|---------------------|-------------------------|
| **Transform location** | Python / pandas (in-memory) | SQL (inside the database) |
| **Staging table** | Not used | `stg_weather_raw` (raw JSON) |
| **Re-processable** | Re-run pipeline | Re-run SQL transforms on staged data |
| **Complexity** | Higher Python complexity | Higher SQL complexity |
| **Best for** | Complex business logic | Large volumes, SQL-native environments |

---

## Software Engineering Practices

| Practice | Implementation |
|----------|---------------|
| **Modular code** | Separate modules: `extractor`, `transformer`, `validator`, `loader`, `pipeline` |
| **Class-based** | `WeatherETLPipeline`, `WeatherELTPipeline`, `WeatherExtractor`, `WeatherTransformer`, `DataValidator`, `WeatherLoader` |
| **Logging** | Rotating file handler + console via `utils/logger.py` |
| **Exception handling** | API retries, HTTP errors, DB rollbacks, validation guards |
| **Unit tests** | pytest with mocked HTTP and DB — 30+ assertions across 4 test files |
| **PEP 8** | Enforced via `black` and `flake8` |
| **Data validation** | Range checks, null checks, duplicate detection, schema completeness |
| **Upsert / idempotency** | `INSERT OR REPLACE` ensures re-runs are safe |
| **Documentation** | This README + inline docstrings |
