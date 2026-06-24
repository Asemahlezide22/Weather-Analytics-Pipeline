"""Unit tests for pipeline.validator."""

from __future__ import annotations

import pandas as pd
import pytest

from pipeline.validator import DataValidator


def _valid_raw_records() -> list[dict]:
    return [
        {
            "timestamp":     "2024-01-01T08:00",
            "location_name": "Cape Town",
            "latitude":      -33.9,
            "longitude":      18.4,
        }
    ]


def _valid_dataframes() -> dict[str, pd.DataFrame]:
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
            "is_weekend":  [False],
        }),
        "dim_time": pd.DataFrame({"time_id": [8], "hour": [8], "period_of_day": ["Morning"]}),
        "dim_location": pd.DataFrame({
            "location_id":   [1],
            "location_name": ["Cape Town"],
            "latitude":      [-33.9],
            "longitude":     [18.4],
        }),
        "dim_weather_condition": pd.DataFrame({"weather_code": [0], "description": ["Clear sky"], "category": ["Clear"]}),
        "fact_weather": pd.DataFrame({
            "observation_id": [1],
            "date_id":        [20240101],
            "time_id":        [8],
            "location_name":  ["Cape Town"],
            "temperature_2m": [22.5],
        }),
    }


class TestDataValidator:

    def setup_method(self):
        self.validator = DataValidator()

    # ------------------------------------------------------------------
    # Raw record tests
    # ------------------------------------------------------------------

    def test_valid_raw_records_pass(self):
        result = self.validator.validate_raw_records(_valid_raw_records())
        assert result.passed

    def test_empty_records_fail(self):
        result = self.validator.validate_raw_records([])
        assert not result.passed
        assert any("empty" in e.lower() for e in result.errors)

    def test_missing_required_key_fails(self):
        records = [{"timestamp": "2024-01-01T00:00"}]  # missing location_name etc.
        result = self.validator.validate_raw_records(records)
        assert not result.passed

    def test_null_timestamp_fails(self):
        records = [{"timestamp": None, "location_name": "X", "latitude": 0, "longitude": 0}]
        result = self.validator.validate_raw_records(records)
        assert not result.passed

    # ------------------------------------------------------------------
    # DataFrame tests
    # ------------------------------------------------------------------

    def test_valid_dataframes_pass(self):
        result = self.validator.validate_dataframes(_valid_dataframes())
        assert result.passed

    def test_missing_table_fails(self):
        dfs = _valid_dataframes()
        del dfs["fact_weather"]
        result = self.validator.validate_dataframes(dfs)
        assert not result.passed

    def test_empty_fact_fails(self):
        dfs = _valid_dataframes()
        dfs["fact_weather"] = pd.DataFrame()
        result = self.validator.validate_dataframes(dfs)
        assert not result.passed

    def test_duplicate_observation_id_fails(self):
        dfs = _valid_dataframes()
        dfs["fact_weather"] = pd.DataFrame({
            "observation_id": [1, 1],
            "date_id":        [20240101, 20240101],
            "time_id":        [8, 8],
            "location_name":  ["Cape Town", "Cape Town"],
        })
        result = self.validator.validate_dataframes(dfs)
        assert not result.passed

    def test_duplicate_date_id_fails(self):
        dfs = _valid_dataframes()
        dfs["dim_date"] = pd.DataFrame({
            "date_id":    [20240101, 20240101],
            "full_date":  ["2024-01-01", "2024-01-01"],
        })
        result = self.validator.validate_dataframes(dfs)
        assert not result.passed
