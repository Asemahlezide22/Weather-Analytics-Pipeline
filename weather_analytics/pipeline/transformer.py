"""Transform raw weather records into fact and dimension DataFrames."""

from __future__ import annotations

from datetime import datetime
from typing import Any

import pandas as pd

from config.config import (
    VALID_HUMIDITY_RANGE,
    VALID_PRECIPITATION_RANGE,
    VALID_PRESSURE_RANGE,
    VALID_TEMP_RANGE,
    VALID_WIND_SPEED_RANGE,
)
from utils.logger import get_logger

logger = get_logger(__name__)

# WMO Weather Interpretation Codes → human-readable description + category
WMO_CODES: dict[int, tuple[str, str]] = {
    0:  ("Clear sky",                        "Clear"),
    1:  ("Mainly clear",                     "Clear"),
    2:  ("Partly cloudy",                    "Cloudy"),
    3:  ("Overcast",                         "Cloudy"),
    45: ("Fog",                              "Fog"),
    48: ("Depositing rime fog",              "Fog"),
    51: ("Light drizzle",                    "Drizzle"),
    53: ("Moderate drizzle",                 "Drizzle"),
    55: ("Dense drizzle",                    "Drizzle"),
    61: ("Slight rain",                      "Rain"),
    63: ("Moderate rain",                    "Rain"),
    65: ("Heavy rain",                       "Rain"),
    71: ("Slight snowfall",                  "Snow"),
    73: ("Moderate snowfall",                "Snow"),
    75: ("Heavy snowfall",                   "Snow"),
    80: ("Slight rain showers",              "Rain"),
    81: ("Moderate rain showers",            "Rain"),
    82: ("Violent rain showers",             "Rain"),
    95: ("Thunderstorm",                     "Thunderstorm"),
    96: ("Thunderstorm with slight hail",    "Thunderstorm"),
    99: ("Thunderstorm with heavy hail",     "Thunderstorm"),
}


class WeatherTransformer:
    """Converts a list of raw API records into star-schema-ready DataFrames."""

    def transform(self, records: list[dict[str, Any]]) -> dict[str, pd.DataFrame]:
        """Run the full transformation chain and return a dict of DataFrames."""
        logger.info("Starting transformation of %d records.", len(records))

        df = pd.DataFrame(records)
        df = self._clean_column_names(df)
        df = self._parse_datetimes(df)
        df = self._cast_numerics(df)
        df = self._handle_missing(df)
        df = self._remove_duplicates(df)
        df = self._validate_ranges(df)
        df = self._add_derived_fields(df)
        df = self._standardize_location_names(df)

        result = {
            "dim_date":              self._build_dim_date(df),
            "dim_time":              self._build_dim_time(df),
            "dim_location":          self._build_dim_location(df),
            "dim_weather_condition": self._build_dim_weather_condition(),
            "fact_weather":          self._build_fact(df),
        }

        for name, frame in result.items():
            logger.info("Built %s: %d rows.", name, len(frame))

        logger.info("Transformation complete.")
        return result

    # ------------------------------------------------------------------
    # Cleaning steps
    # ------------------------------------------------------------------

    @staticmethod
    def _clean_column_names(df: pd.DataFrame) -> pd.DataFrame:
        df.columns = (
            df.columns.str.strip()
                      .str.lower()
                      .str.replace(r"\s+", "_", regex=True)
                      .str.replace(r"[^\w]", "_", regex=True)
        )
        return df

    @staticmethod
    def _parse_datetimes(df: pd.DataFrame) -> pd.DataFrame:
        df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
        df["extracted_at"] = pd.to_datetime(df["extracted_at"], errors="coerce")
        df["observation_date"] = df["timestamp"].dt.date
        df["observation_time"] = df["timestamp"].dt.time
        return df

    @staticmethod
    def _cast_numerics(df: pd.DataFrame) -> pd.DataFrame:
        numeric_cols = [
            "temperature_2m", "relative_humidity_2m", "precipitation",
            "wind_speed_10m", "wind_direction_10m", "surface_pressure",
            "apparent_temperature", "cloud_cover", "visibility",
            "latitude", "longitude",
        ]
        for col in numeric_cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")

        if "weather_code" in df.columns:
            df["weather_code"] = pd.to_numeric(df["weather_code"], errors="coerce").astype("Int64")

        return df

    @staticmethod
    def _handle_missing(df: pd.DataFrame) -> pd.DataFrame:
        critical = ["timestamp", "location_name", "latitude", "longitude"]
        before = len(df)
        df.dropna(subset=critical, inplace=True)
        dropped = before - len(df)
        if dropped:
            logger.warning("Dropped %d rows with missing critical fields.", dropped)

        fill_zero = ["precipitation"]
        for col in fill_zero:
            if col in df.columns:
                df[col] = df[col].fillna(0.0)

        return df

    @staticmethod
    def _remove_duplicates(df: pd.DataFrame) -> pd.DataFrame:
        before = len(df)
        df.drop_duplicates(subset=["timestamp", "location_name"], inplace=True)
        removed = before - len(df)
        if removed:
            logger.warning("Removed %d duplicate records.", removed)
        return df

    def _validate_ranges(self, df: pd.DataFrame) -> pd.DataFrame:
        checks = {
            "temperature_2m":     VALID_TEMP_RANGE,
            "relative_humidity_2m": VALID_HUMIDITY_RANGE,
            "wind_speed_10m":     VALID_WIND_SPEED_RANGE,
            "surface_pressure":   VALID_PRESSURE_RANGE,
            "precipitation":      VALID_PRECIPITATION_RANGE,
        }
        for col, (lo, hi) in checks.items():
            if col not in df.columns:
                continue
            mask = df[col].notna() & ((df[col] < lo) | (df[col] > hi))
            if mask.any():
                logger.warning(
                    "Nullifying %d out-of-range values in '%s' (valid: %s–%s).",
                    mask.sum(), col, lo, hi,
                )
                df.loc[mask, col] = None
        return df

    @staticmethod
    def _add_derived_fields(df: pd.DataFrame) -> pd.DataFrame:
        if "wind_direction_10m" in df.columns:
            df["wind_direction_cardinal"] = df["wind_direction_10m"].apply(
                WeatherTransformer._degrees_to_cardinal
            )
        if "temperature_2m" in df.columns and "relative_humidity_2m" in df.columns:
            df["heat_index"] = df.apply(
                lambda r: WeatherTransformer._heat_index(r["temperature_2m"], r["relative_humidity_2m"]),
                axis=1,
            )
        return df

    @staticmethod
    def _standardize_location_names(df: pd.DataFrame) -> pd.DataFrame:
        if "location_name" in df.columns:
            df["location_name"] = df["location_name"].str.strip().str.title()
        return df

    # ------------------------------------------------------------------
    # Star-schema builders
    # ------------------------------------------------------------------

    @staticmethod
    def _build_dim_date(df: pd.DataFrame) -> pd.DataFrame:
        dates = df["timestamp"].dt.normalize().drop_duplicates().dropna()
        dim = pd.DataFrame({"full_date": dates})
        dim["year"]         = dim["full_date"].dt.year
        dim["month"]        = dim["full_date"].dt.month
        dim["month_name"]   = dim["full_date"].dt.strftime("%B")
        dim["day"]          = dim["full_date"].dt.day
        dim["quarter"]      = dim["full_date"].dt.quarter
        dim["week_number"]  = dim["full_date"].dt.isocalendar().week.astype(int)
        dim["day_of_week"]  = dim["full_date"].dt.day_name()
        dim["is_weekend"]   = dim["full_date"].dt.dayofweek >= 5
        dim["full_date"]    = dim["full_date"].dt.date
        dim = dim.drop_duplicates(subset=["full_date"]).reset_index(drop=True)
        dim.insert(0, "date_id", (dim["full_date"].astype(str).str.replace("-", "")).astype(int))
        return dim

    @staticmethod
    def _build_dim_time(df: pd.DataFrame) -> pd.DataFrame:
        hours = df["timestamp"].dt.hour.drop_duplicates().dropna().sort_values()
        dim = pd.DataFrame({"hour": hours})
        dim["period_of_day"] = dim["hour"].apply(WeatherTransformer._hour_to_period)
        dim = dim.drop_duplicates(subset=["hour"]).reset_index(drop=True)
        dim.insert(0, "time_id", dim["hour"])
        return dim

    @staticmethod
    def _build_dim_location(df: pd.DataFrame) -> pd.DataFrame:
        cols = ["location_name", "latitude", "longitude", "timezone"]
        available = [c for c in cols if c in df.columns]
        dim = df[available].drop_duplicates(subset=["location_name"]).reset_index(drop=True)
        dim.insert(0, "location_id", range(1, len(dim) + 1))
        return dim

    @staticmethod
    def _build_dim_weather_condition() -> pd.DataFrame:
        rows = [
            {"weather_code": code, "description": desc, "category": cat}
            for code, (desc, cat) in WMO_CODES.items()
        ]
        return pd.DataFrame(rows)

    @staticmethod
    def _build_fact(df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        df["date_id"] = df["timestamp"].dt.strftime("%Y%m%d").astype(int)
        df["time_id"] = df["timestamp"].dt.hour

        measure_cols = [
            "temperature_2m", "apparent_temperature", "relative_humidity_2m",
            "precipitation", "wind_speed_10m", "wind_direction_10m",
            "wind_direction_cardinal", "surface_pressure", "cloud_cover",
            "visibility", "heat_index", "weather_code",
        ]
        key_cols = ["date_id", "time_id", "location_name", "extracted_at"]
        available = key_cols + [c for c in measure_cols if c in df.columns]

        fact = df[available].reset_index(drop=True)
        fact.insert(0, "observation_id", range(1, len(fact) + 1))
        return fact

    # ------------------------------------------------------------------
    # Pure helper functions
    # ------------------------------------------------------------------

    @staticmethod
    def _degrees_to_cardinal(degrees: float | None) -> str | None:
        if degrees is None or pd.isna(degrees):
            return None
        directions = ["N", "NNE", "NE", "ENE", "E", "ESE", "SE", "SSE",
                      "S", "SSW", "SW", "WSW", "W", "WNW", "NW", "NNW"]
        idx = round(degrees / (360 / len(directions))) % len(directions)
        return directions[idx]

    @staticmethod
    def _hour_to_period(hour: int) -> str:
        if 5 <= hour < 12:
            return "Morning"
        if 12 <= hour < 17:
            return "Afternoon"
        if 17 <= hour < 21:
            return "Evening"
        return "Night"

    @staticmethod
    def _heat_index(temp: float | None, humidity: float | None) -> float | None:
        if temp is None or humidity is None or pd.isna(temp) or pd.isna(humidity):
            return None
        if temp < 27:
            return round(temp, 2)
        hi = (
            -8.78469475556
            + 1.61139411 * temp
            + 2.33854883889 * humidity
            - 0.14611605 * temp * humidity
            - 0.012308094 * temp ** 2
            - 0.0164248277778 * humidity ** 2
            + 0.002211732 * temp ** 2 * humidity
            + 0.00072546 * temp * humidity ** 2
            - 0.000003582 * temp ** 2 * humidity ** 2
        )
        return round(hi, 2)
