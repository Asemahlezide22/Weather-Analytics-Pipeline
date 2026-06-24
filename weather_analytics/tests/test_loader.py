"""Unit tests for pipeline.loader — uses a temporary in-memory SQLite database."""

from __future__ import annotations

import sqlite3
from unittest.mock import patch

import pandas as pd
import pytest

from pipeline.loader import WeatherLoader


# ---------------------------------------------------------------------------
# Patch the managed_connection to use an in-memory DB for every test
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def in_memory_db(tmp_path):
    """Redirect the loader to a fresh in-memory-style temp DB for each test."""
    db_file = tmp_path / "test_weather.db"
    with patch("pipeline.loader.managed_connection") as mock_ctx:
        conn = sqlite3.connect(str(db_file))
        conn.execute("PRAGMA foreign_keys = OFF")  # simplify FK setup in isolation

        class _CM:
            def __enter__(self):
                return conn
            def __exit__(self, *args):
                conn.commit()

        mock_ctx.return_value = _CM()
        yield conn
        conn.close()


def _sample_dataframes() -> dict[str, pd.DataFrame]:
    return {
        "dim_date": pd.DataFrame({
            "date_id":     [20240101],
            "full_date":   ["2024-01-01"],
            "year":        [2024],
            "month":       [1],
            "month_name":  ["January"],
            "day":         [1],
            "quarter":     [1],
            "week_number": [1],
            "day_of_week": ["Monday"],
            "is_weekend":  [0],
        }),
        "dim_time": pd.DataFrame({"time_id": [8], "hour": [8], "period_of_day": ["Morning"]}),
        "dim_location": pd.DataFrame({
            "location_name": ["Cape Town"],
            "latitude":      [-33.9],
            "longitude":     [18.4],
            "timezone":      ["Africa/Johannesburg"],
        }),
        "dim_weather_condition": pd.DataFrame({
            "weather_code": [0],
            "description":  ["Clear sky"],
            "category":     ["Clear"],
        }),
        "fact_weather": pd.DataFrame({
            "date_id":       [20240101],
            "time_id":       [8],
            "location_name": ["Cape Town"],
            "temperature_2m":[22.5],
            "weather_code":  [0],
            "extracted_at":  ["2024-01-01T06:00:00"],
        }),
    }


class TestWeatherLoader:

    def test_create_schema_runs_without_error(self):
        loader = WeatherLoader()
        loader.create_schema()  # should not raise

    def test_load_all_inserts_dim_date(self, in_memory_db):
        loader = WeatherLoader()
        loader.create_schema()
        loader.load_all(_sample_dataframes())
        rows = in_memory_db.execute("SELECT * FROM dim_date").fetchall()
        assert len(rows) == 1

    def test_load_all_inserts_dim_location(self, in_memory_db):
        loader = WeatherLoader()
        loader.create_schema()
        loader.load_all(_sample_dataframes())
        rows = in_memory_db.execute("SELECT * FROM dim_location").fetchall()
        assert len(rows) >= 1

    def test_load_all_inserts_fact_weather(self, in_memory_db):
        loader = WeatherLoader()
        loader.create_schema()
        loader.load_all(_sample_dataframes())
        rows = in_memory_db.execute("SELECT * FROM fact_weather").fetchall()
        assert len(rows) == 1

    def test_upsert_idempotent_on_duplicate(self, in_memory_db):
        loader = WeatherLoader()
        loader.create_schema()
        dfs = _sample_dataframes()
        loader.load_all(dfs)
        loader.load_all(dfs)  # second load — should not duplicate
        rows = in_memory_db.execute("SELECT * FROM fact_weather").fetchall()
        assert len(rows) == 1

    def test_empty_dataframe_skipped(self, in_memory_db):
        loader = WeatherLoader()
        loader.create_schema()
        dfs = _sample_dataframes()
        dfs["fact_weather"] = pd.DataFrame()  # empty
        loader.load_all(dfs)
        rows = in_memory_db.execute("SELECT * FROM fact_weather").fetchall()
        assert len(rows) == 0
