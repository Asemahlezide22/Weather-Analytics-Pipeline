"""Data quality validation for the weather analytics pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pandas as pd

from utils.logger import get_logger

logger = get_logger(__name__)


@dataclass
class ValidationResult:
    passed: bool = True
    errors: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)

    def fail(self, message: str) -> None:
        self.passed = False
        self.errors.append(message)
        logger.error("VALIDATION FAILED: %s", message)

    def warn(self, message: str) -> None:
        self.warnings.append(message)
        logger.warning("VALIDATION WARNING: %s", message)

    def summary(self) -> str:
        status = "PASSED" if self.passed else "FAILED"
        return (
            f"Validation {status} | "
            f"Errors: {len(self.errors)} | "
            f"Warnings: {len(self.warnings)}"
        )


class DataValidator:
    """Validates both raw records and transformed DataFrames."""

    # ------------------------------------------------------------------
    # Raw record validation
    # ------------------------------------------------------------------

    def validate_raw_records(self, records: list[dict[str, Any]]) -> ValidationResult:
        result = ValidationResult()

        if not records:
            result.fail("No records extracted — list is empty.")
            return result

        required_keys = {"timestamp", "location_name", "latitude", "longitude"}
        missing_keys = required_keys - records[0].keys()
        if missing_keys:
            result.fail(f"Raw records missing required keys: {missing_keys}")

        null_timestamps = sum(1 for r in records if not r.get("timestamp"))
        if null_timestamps:
            result.fail(f"{null_timestamps} records have a null 'timestamp'.")

        null_locations = sum(1 for r in records if not r.get("location_name"))
        if null_locations:
            result.warn(f"{null_locations} records have a null 'location_name'.")

        logger.info("Raw record validation: %s", result.summary())
        return result

    # ------------------------------------------------------------------
    # Transformed DataFrame validation
    # ------------------------------------------------------------------

    def validate_dataframes(self, dataframes: dict[str, pd.DataFrame]) -> ValidationResult:
        result = ValidationResult()

        expected_tables = {"dim_date", "dim_time", "dim_location", "dim_weather_condition", "fact_weather"}
        missing_tables = expected_tables - dataframes.keys()
        if missing_tables:
            result.fail(f"Missing expected DataFrames: {missing_tables}")
            return result

        self._validate_fact(dataframes["fact_weather"], result)
        self._validate_dim_date(dataframes["dim_date"], result)
        self._validate_dim_location(dataframes["dim_location"], result)

        logger.info("DataFrame validation: %s", result.summary())
        return result

    # ------------------------------------------------------------------
    # Per-table checks
    # ------------------------------------------------------------------

    @staticmethod
    def _validate_fact(df: pd.DataFrame, result: ValidationResult) -> None:
        if df.empty:
            result.fail("fact_weather is empty.")
            return

        if df["observation_id"].duplicated().any():
            result.fail("fact_weather has duplicate observation_id values.")

        null_date = df["date_id"].isna().sum()
        if null_date:
            result.fail(f"fact_weather has {null_date} rows with null date_id.")

        null_location = df["location_name"].isna().sum()
        if null_location:
            result.fail(f"fact_weather has {null_location} rows with null location_name.")

        if "temperature_2m" in df.columns:
            null_temp = df["temperature_2m"].isna().sum()
            pct = null_temp / len(df) * 100
            if pct > 20:
                result.warn(f"{pct:.1f}% of temperature_2m values are null — data may be incomplete.")

    @staticmethod
    def _validate_dim_date(df: pd.DataFrame, result: ValidationResult) -> None:
        if df.empty:
            result.fail("dim_date is empty.")
            return
        if df["date_id"].duplicated().any():
            result.fail("dim_date has duplicate date_id values.")

    @staticmethod
    def _validate_dim_location(df: pd.DataFrame, result: ValidationResult) -> None:
        if df.empty:
            result.fail("dim_location is empty.")
            return
        if df["location_id"].duplicated().any():
            result.fail("dim_location has duplicate location_id values.")
        if df["location_name"].isna().any():
            result.warn("dim_location contains rows with null location_name.")
