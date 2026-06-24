"""WeatherETLPipeline — reusable class that orchestrates Extract → Transform → Validate → Load."""

from __future__ import annotations

from datetime import date
from typing import Any

from pipeline.extractor import WeatherExtractor
from pipeline.loader import WeatherLoader
from pipeline.transformer import WeatherTransformer
from pipeline.validator import DataValidator, ValidationResult
from utils.logger import get_logger

logger = get_logger(__name__)


class WeatherETLPipeline:
    """
    End-to-end ETL pipeline for weather analytics.

    Usage
    -----
    >>> pipeline = WeatherETLPipeline()
    >>> pipeline.run()
    """

    def __init__(
        self,
        extractor: WeatherExtractor | None = None,
        transformer: WeatherTransformer | None = None,
        validator: DataValidator | None = None,
        loader: WeatherLoader | None = None,
    ) -> None:
        self.extractor   = extractor   or WeatherExtractor()
        self.transformer = transformer or WeatherTransformer()
        self.validator   = validator   or DataValidator()
        self.loader      = loader      or WeatherLoader()

    # ------------------------------------------------------------------
    # Public entry point
    # ------------------------------------------------------------------

    def run(self, target_date: date | None = None) -> bool:
        """
        Run the full ETL pipeline for the given date (defaults to today).

        Returns True on success, False if validation failed.
        """
        target_date = target_date or date.today()
        logger.info("=" * 60)
        logger.info("ETL Pipeline started for date: %s", target_date)
        logger.info("=" * 60)

        try:
            # 1. Extract
            records = self.extract(target_date)

            # 2. Validate raw
            raw_result = self.validator.validate_raw_records(records)
            if not raw_result.passed:
                logger.error("Raw data validation failed — aborting pipeline.")
                return False

            # 3. Transform
            dataframes = self.transform(records)

            # 4. Validate transformed
            df_result = self.validator.validate_dataframes(dataframes)
            if not df_result.passed:
                logger.error("Transformed data validation failed — aborting load.")
                return False

            # 5. Load
            self.load(dataframes)

            logger.info("ETL Pipeline completed successfully for %s.", target_date)
            return True

        except Exception as exc:
            logger.exception("Unhandled error in ETL pipeline: %s", exc)
            return False

    # ------------------------------------------------------------------
    # Step methods (callable individually by Airflow tasks)
    # ------------------------------------------------------------------

    def extract(self, target_date: date | None = None) -> list[dict[str, Any]]:
        logger.info("--- EXTRACT ---")
        records = self.extractor.extract_all(target_date)
        logger.info("Extracted %d records.", len(records))
        return records

    def transform(self, records: list[dict[str, Any]]) -> dict:
        logger.info("--- TRANSFORM ---")
        return self.transformer.transform(records)

    def validate(self, records: list[dict[str, Any]], dataframes: dict) -> tuple[ValidationResult, ValidationResult]:
        logger.info("--- VALIDATE ---")
        raw_result = self.validator.validate_raw_records(records)
        df_result  = self.validator.validate_dataframes(dataframes)
        return raw_result, df_result

    def load(self, dataframes: dict) -> None:
        logger.info("--- LOAD ---")
        self.loader.create_schema()
        self.loader.load_all(dataframes)
        logger.info("Load complete.")
