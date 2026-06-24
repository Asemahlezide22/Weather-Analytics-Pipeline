"""
ELT Pipeline — Extract → Load raw → Transform inside the database.

Workflow
--------
1. Extract hourly weather records from the Open-Meteo API.
2. Load raw JSON records into a staging table (stg_weather_raw).
3. Run SQL-based transformations to populate the star-schema tables from staging.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import date
from typing import Any

from config.config import STAGING_TABLE
from pipeline.extractor import WeatherExtractor
from pipeline.loader import WeatherLoader
from utils.db import managed_connection
from utils.logger import get_logger

logger = get_logger(__name__)

_CREATE_STAGING_SQL = f"""
CREATE TABLE IF NOT EXISTS {STAGING_TABLE} (
    stg_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    raw_json      TEXT    NOT NULL,
    location_name TEXT,
    observed_at   TEXT,
    loaded_at     TEXT    DEFAULT (datetime('now'))
);
"""

_TRANSFORM_FACT_SQL = f"""
INSERT OR REPLACE INTO fact_weather (
    date_id, time_id, location_name,
    temperature_2m, apparent_temperature, relative_humidity_2m,
    precipitation, wind_speed_10m, wind_direction_10m,
    surface_pressure, cloud_cover, weather_code, extracted_at
)
SELECT
    CAST(strftime('%Y%m%d', json_extract(raw_json, '$.timestamp')) AS INTEGER) AS date_id,
    CAST(strftime('%H',     json_extract(raw_json, '$.timestamp')) AS INTEGER) AS time_id,
    json_extract(raw_json, '$.location_name')          AS location_name,
    json_extract(raw_json, '$.temperature_2m')         AS temperature_2m,
    json_extract(raw_json, '$.apparent_temperature')   AS apparent_temperature,
    json_extract(raw_json, '$.relative_humidity_2m')   AS relative_humidity_2m,
    COALESCE(json_extract(raw_json, '$.precipitation'), 0) AS precipitation,
    json_extract(raw_json, '$.wind_speed_10m')         AS wind_speed_10m,
    json_extract(raw_json, '$.wind_direction_10m')     AS wind_direction_10m,
    json_extract(raw_json, '$.surface_pressure')       AS surface_pressure,
    json_extract(raw_json, '$.cloud_cover')            AS cloud_cover,
    json_extract(raw_json, '$.weather_code')           AS weather_code,
    json_extract(raw_json, '$.extracted_at')           AS extracted_at
FROM {STAGING_TABLE}
WHERE json_extract(raw_json, '$.timestamp') IS NOT NULL
  AND json_extract(raw_json, '$.location_name') IS NOT NULL;
"""

_TRANSFORM_DIM_DATE_SQL = f"""
INSERT OR IGNORE INTO dim_date (
    date_id, full_date, year, month, month_name,
    day, quarter, week_number, day_of_week, is_weekend
)
SELECT DISTINCT
    CAST(strftime('%Y%m%d', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    DATE(json_extract(raw_json, '$.timestamp')),
    CAST(strftime('%Y', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    CAST(strftime('%m', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    CASE CAST(strftime('%m', json_extract(raw_json, '$.timestamp')) AS INTEGER)
        WHEN 1 THEN 'January'  WHEN 2 THEN 'February' WHEN 3 THEN 'March'
        WHEN 4 THEN 'April'    WHEN 5 THEN 'May'       WHEN 6 THEN 'June'
        WHEN 7 THEN 'July'     WHEN 8 THEN 'August'    WHEN 9 THEN 'September'
        WHEN 10 THEN 'October' WHEN 11 THEN 'November' ELSE 'December'
    END,
    CAST(strftime('%d', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    (CAST(strftime('%m', json_extract(raw_json, '$.timestamp')) AS INTEGER) + 2) / 3,
    CAST(strftime('%W', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    CASE strftime('%w', json_extract(raw_json, '$.timestamp'))
        WHEN '0' THEN 'Sunday'    WHEN '1' THEN 'Monday'
        WHEN '2' THEN 'Tuesday'   WHEN '3' THEN 'Wednesday'
        WHEN '4' THEN 'Thursday'  WHEN '5' THEN 'Friday'
        ELSE 'Saturday'
    END,
    CASE WHEN strftime('%w', json_extract(raw_json, '$.timestamp')) IN ('0','6') THEN 1 ELSE 0 END
FROM {STAGING_TABLE}
WHERE json_extract(raw_json, '$.timestamp') IS NOT NULL;
"""

_TRANSFORM_DIM_TIME_SQL = f"""
INSERT OR IGNORE INTO dim_time (time_id, hour, period_of_day)
SELECT DISTINCT
    CAST(strftime('%H', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    CAST(strftime('%H', json_extract(raw_json, '$.timestamp')) AS INTEGER),
    CASE
        WHEN CAST(strftime('%H', json_extract(raw_json, '$.timestamp')) AS INTEGER) BETWEEN 5  AND 11 THEN 'Morning'
        WHEN CAST(strftime('%H', json_extract(raw_json, '$.timestamp')) AS INTEGER) BETWEEN 12 AND 16 THEN 'Afternoon'
        WHEN CAST(strftime('%H', json_extract(raw_json, '$.timestamp')) AS INTEGER) BETWEEN 17 AND 20 THEN 'Evening'
        ELSE 'Night'
    END
FROM {STAGING_TABLE}
WHERE json_extract(raw_json, '$.timestamp') IS NOT NULL;
"""

_TRANSFORM_DIM_LOCATION_SQL = f"""
INSERT OR IGNORE INTO dim_location (location_name, latitude, longitude, timezone)
SELECT DISTINCT
    json_extract(raw_json, '$.location_name'),
    json_extract(raw_json, '$.latitude'),
    json_extract(raw_json, '$.longitude'),
    json_extract(raw_json, '$.timezone')
FROM {STAGING_TABLE}
WHERE json_extract(raw_json, '$.location_name') IS NOT NULL;
"""


class WeatherELTPipeline:
    """
    ELT variant: raw data lands in SQLite first, SQL does the heavy lifting.
    """

    def __init__(self, extractor: WeatherExtractor | None = None) -> None:
        self.extractor = extractor or WeatherExtractor()
        self._loader = WeatherLoader()

    def run(self, target_date: date | None = None) -> bool:
        target_date = target_date or date.today()
        logger.info("=" * 60)
        logger.info("ELT Pipeline started for date: %s", target_date)
        logger.info("=" * 60)

        try:
            records = self._extract(target_date)
            self._ensure_schema()
            self._load_staging(records)
            self._transform_in_db()
            logger.info("ELT Pipeline completed successfully.")
            return True
        except Exception as exc:
            logger.exception("Unhandled error in ELT pipeline: %s", exc)
            return False

    # ------------------------------------------------------------------
    # Steps
    # ------------------------------------------------------------------

    def _extract(self, target_date: date) -> list[dict[str, Any]]:
        logger.info("ELT — Extract")
        records = self.extractor.extract_all(target_date)
        logger.info("Extracted %d records.", len(records))
        return records

    def _ensure_schema(self) -> None:
        self._loader.create_schema()
        with managed_connection() as conn:
            conn.executescript(_CREATE_STAGING_SQL)
        logger.info("Staging table verified.")

    def _load_staging(self, records: list[dict[str, Any]]) -> None:
        logger.info("ELT — Load raw to staging")
        rows = [
            (json.dumps(r), r.get("location_name"), r.get("timestamp"))
            for r in records
        ]
        sql = f"INSERT INTO {STAGING_TABLE} (raw_json, location_name, observed_at) VALUES (?, ?, ?)"
        with managed_connection() as conn:
            conn.executemany(sql, rows)
        logger.info("Loaded %d raw records into %s.", len(rows), STAGING_TABLE)

    def _transform_in_db(self) -> None:
        logger.info("ELT — Transform inside database")
        steps = [
            ("dim_date",     _TRANSFORM_DIM_DATE_SQL),
            ("dim_time",     _TRANSFORM_DIM_TIME_SQL),
            ("dim_location", _TRANSFORM_DIM_LOCATION_SQL),
            ("fact_weather", _TRANSFORM_FACT_SQL),
        ]
        with managed_connection() as conn:
            for label, sql in steps:
                conn.executescript(sql)
                logger.info("In-DB transform complete: %s", label)
