"""Load transformed DataFrames into the star-schema SQLite database."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

from utils.db import managed_connection
from utils.logger import get_logger

logger = get_logger(__name__)

# DDL is kept inline so the loader is self-contained
_CREATE_TABLES_SQL = """
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS dim_date (
    date_id      INTEGER PRIMARY KEY,
    full_date    TEXT    NOT NULL UNIQUE,
    year         INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    month_name   TEXT    NOT NULL,
    day          INTEGER NOT NULL,
    quarter      INTEGER NOT NULL,
    week_number  INTEGER NOT NULL,
    day_of_week  TEXT    NOT NULL,
    is_weekend   INTEGER NOT NULL  -- 1 = True, 0 = False
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_id        INTEGER PRIMARY KEY,
    hour           INTEGER NOT NULL UNIQUE,
    period_of_day  TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_location (
    location_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    location_name  TEXT    NOT NULL UNIQUE,
    latitude       REAL    NOT NULL,
    longitude      REAL    NOT NULL,
    timezone       TEXT
);

CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_code  INTEGER PRIMARY KEY,
    description   TEXT    NOT NULL,
    category      TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_weather (
    observation_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    date_id                  INTEGER NOT NULL REFERENCES dim_date(date_id),
    time_id                  INTEGER NOT NULL REFERENCES dim_time(time_id),
    location_name            TEXT    NOT NULL REFERENCES dim_location(location_name),
    temperature_2m           REAL,
    apparent_temperature     REAL,
    relative_humidity_2m     REAL,
    precipitation            REAL,
    wind_speed_10m           REAL,
    wind_direction_10m       REAL,
    wind_direction_cardinal  TEXT,
    surface_pressure         REAL,
    cloud_cover              REAL,
    visibility               REAL,
    heat_index               REAL,
    weather_code             INTEGER REFERENCES dim_weather_condition(weather_code),
    extracted_at             TEXT,
    UNIQUE (date_id, time_id, location_name)
);
"""


class WeatherLoader:
    """Handles all database interactions for the weather star schema."""

    def create_schema(self) -> None:
        """Create all tables if they do not already exist."""
        with managed_connection() as conn:
            conn.executescript(_CREATE_TABLES_SQL)
        logger.info("Star schema tables created / verified.")

    def load_all(self, dataframes: dict[str, pd.DataFrame]) -> None:
        """Load every dimension then the fact table in dependency order."""
        load_order = [
            ("dim_date",              self._load_dim_date),
            ("dim_time",              self._load_dim_time),
            ("dim_location",          self._load_dim_location),
            ("dim_weather_condition", self._load_dim_weather_condition),
            ("fact_weather",          self._load_fact_weather),
        ]
        for table_name, load_fn in load_order:
            df = dataframes.get(table_name)
            if df is None or df.empty:
                logger.warning("No data for %s — skipping.", table_name)
                continue
            load_fn(df)

    # ------------------------------------------------------------------
    # Dimension loaders
    # ------------------------------------------------------------------

    def _load_dim_date(self, df: pd.DataFrame) -> None:
        self._upsert(
            df=df,
            table="dim_date",
            conflict_cols=["date_id"],
            columns=["date_id", "full_date", "year", "month", "month_name",
                     "day", "quarter", "week_number", "day_of_week", "is_weekend"],
        )

    def _load_dim_time(self, df: pd.DataFrame) -> None:
        self._upsert(
            df=df,
            table="dim_time",
            conflict_cols=["time_id"],
            columns=["time_id", "hour", "period_of_day"],
        )

    def _load_dim_location(self, df: pd.DataFrame) -> None:
        self._upsert(
            df=df,
            table="dim_location",
            conflict_cols=["location_name"],
            columns=["location_name", "latitude", "longitude", "timezone"],
        )

    def _load_dim_weather_condition(self, df: pd.DataFrame) -> None:
        self._upsert(
            df=df,
            table="dim_weather_condition",
            conflict_cols=["weather_code"],
            columns=["weather_code", "description", "category"],
        )

    def _load_fact_weather(self, df: pd.DataFrame) -> None:
        fact_cols = [
            "date_id", "time_id", "location_name",
            "temperature_2m", "apparent_temperature", "relative_humidity_2m",
            "precipitation", "wind_speed_10m", "wind_direction_10m",
            "wind_direction_cardinal", "surface_pressure", "cloud_cover",
            "visibility", "heat_index", "weather_code", "extracted_at",
        ]
        available = [c for c in fact_cols if c in df.columns]
        self._upsert(
            df=df,
            table="fact_weather",
            conflict_cols=["date_id", "time_id", "location_name"],
            columns=available,
        )

    # ------------------------------------------------------------------
    # Generic upsert
    # ------------------------------------------------------------------

    def _upsert(
        self,
        df: pd.DataFrame,
        table: str,
        conflict_cols: list[str],
        columns: list[str],
    ) -> None:
        available = [c for c in columns if c in df.columns]
        df_sub = df[available].where(pd.notnull(df[available]), None)
        records = [tuple(row) for row in df_sub.itertuples(index=False, name=None)]

        conflict_clause = ", ".join(conflict_cols)
        placeholders   = ", ".join(["?"] * len(available))
        col_list       = ", ".join(available)
        sql = (
            f"INSERT OR REPLACE INTO {table} ({col_list}) "
            f"VALUES ({placeholders})"
        )

        try:
            with managed_connection() as conn:
                conn.executemany(sql, records)
            logger.info("Loaded %d rows into %s.", len(records), table)
        except sqlite3.Error as exc:
            logger.error("Failed to load %s: %s", table, exc)
            raise
