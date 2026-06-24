"""
Airflow DAG — Weather Analytics Pipeline
=========================================
Runs daily at 06:00 UTC and orchestrates four tasks:

    extract_task → transform_task → validate_task → load_task

Each task is a PythonOperator that calls the corresponding step on
WeatherETLPipeline, passing data between tasks via XCom (JSON-serialised).
"""

from __future__ import annotations

import json
import sys
from datetime import date, datetime, timedelta
from pathlib import Path

# Make the project root importable when Airflow loads this DAG file.
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago

from pipeline.extractor import WeatherExtractor
from pipeline.loader import WeatherLoader
from pipeline.transformer import WeatherTransformer
from pipeline.validator import DataValidator
from utils.logger import get_logger

logger = get_logger("weather_dag")

# ---------------------------------------------------------------------------
# Default arguments
# ---------------------------------------------------------------------------
DEFAULT_ARGS = {
    "owner":            "weather_analytics",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          2,
    "retry_delay":      timedelta(minutes=5),
}

# ---------------------------------------------------------------------------
# Task callables
# ---------------------------------------------------------------------------

def task_extract(**context) -> None:
    """Extract raw weather records and push them to XCom."""
    logical_date: datetime = context["logical_date"]
    target_date: date = logical_date.date()

    extractor = WeatherExtractor()
    records = extractor.extract_all(target_date)

    if not records:
        raise ValueError(f"No records extracted for {target_date}.")

    context["ti"].xcom_push(key="raw_records", value=json.dumps(records, default=str))
    logger.info("extract_task pushed %d records to XCom.", len(records))


def task_transform(**context) -> None:
    """Pull raw records from XCom, transform, and push DataFrames back."""
    raw_json = context["ti"].xcom_pull(key="raw_records", task_ids="extract_task")
    records = json.loads(raw_json)

    transformer = WeatherTransformer()
    dataframes = transformer.transform(records)

    serialised = {name: df.to_json(orient="records", date_format="iso")
                  for name, df in dataframes.items()}
    context["ti"].xcom_push(key="dataframes", value=json.dumps(serialised))
    logger.info("transform_task pushed %d DataFrames to XCom.", len(serialised))


def task_validate(**context) -> None:
    """Validate transformed DataFrames; raise on failure to block the load."""
    import pandas as pd

    raw_json    = context["ti"].xcom_pull(key="raw_records", task_ids="extract_task")
    df_json_str = context["ti"].xcom_pull(key="dataframes",  task_ids="transform_task")

    records   = json.loads(raw_json)
    df_bundle = json.loads(df_json_str)
    dataframes = {name: pd.read_json(js, orient="records") for name, js in df_bundle.items()}

    validator = DataValidator()
    raw_result = validator.validate_raw_records(records)
    df_result  = validator.validate_dataframes(dataframes)

    if not raw_result.passed or not df_result.passed:
        all_errors = raw_result.errors + df_result.errors
        raise ValueError(f"Validation failed: {all_errors}")

    logger.info("validate_task passed.")


def task_load(**context) -> None:
    """Load validated DataFrames into the star schema."""
    import pandas as pd

    df_json_str = context["ti"].xcom_pull(key="dataframes", task_ids="transform_task")
    df_bundle   = json.loads(df_json_str)
    dataframes  = {name: pd.read_json(js, orient="records") for name, js in df_bundle.items()}

    loader = WeatherLoader()
    loader.create_schema()
    loader.load_all(dataframes)
    logger.info("load_task complete.")


# ---------------------------------------------------------------------------
# DAG definition
# ---------------------------------------------------------------------------
with DAG(
    dag_id="weather_analytics_pipeline",
    description="Daily ETL pipeline — Open-Meteo API → SQLite star schema",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 6 * * *",   # 06:00 UTC every day
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["weather", "etl", "analytics"],
) as dag:

    extract_task = PythonOperator(
        task_id="extract_task",
        python_callable=task_extract,
    )

    transform_task = PythonOperator(
        task_id="transform_task",
        python_callable=task_transform,
    )

    validate_task = PythonOperator(
        task_id="validate_task",
        python_callable=task_validate,
    )

    load_task = PythonOperator(
        task_id="load_task",
        python_callable=task_load,
    )

    # Task dependency chain
    extract_task >> transform_task >> validate_task >> load_task
