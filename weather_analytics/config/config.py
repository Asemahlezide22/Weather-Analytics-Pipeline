"""Central configuration for the weather analytics pipeline."""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
API_BASE_URL = "https://api.open-meteo.com/v1/forecast"

LOCATIONS = [
    {"name": "Cape Town",     "latitude": -33.9249, "longitude": 18.4241,  "timezone": "Africa/Johannesburg"},
    {"name": "Johannesburg",  "latitude": -26.2041, "longitude": 28.0473,  "timezone": "Africa/Johannesburg"},
    {"name": "Durban",        "latitude": -29.8587, "longitude": 31.0218,  "timezone": "Africa/Johannesburg"},
    {"name": "Pretoria",      "latitude": -25.7479, "longitude": 28.2293,  "timezone": "Africa/Johannesburg"},
    {"name": "Port Elizabeth", "latitude": -33.9608, "longitude": 25.6022, "timezone": "Africa/Johannesburg"},
]

HOURLY_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "wind_direction_10m",
    "surface_pressure",
    "weather_code",
    "apparent_temperature",
    "cloud_cover",
    "visibility",
]

API_PARAMS_BASE = {
    "hourly": ",".join(HOURLY_VARIABLES),
    "past_days": 1,
    "forecast_days": 1,
}

API_TIMEOUT = 30  # seconds

# ---------------------------------------------------------------------------
# Database
# ---------------------------------------------------------------------------
DB_PATH = BASE_DIR / "data" / "weather_analytics.db"
DB_PATH.parent.mkdir(parents=True, exist_ok=True)

DATABASE_URL = os.getenv("DATABASE_URL", f"sqlite:///{DB_PATH}")

# Staging table for ELT
STAGING_TABLE = "stg_weather_raw"

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
LOG_DIR = BASE_DIR / "logs"
LOG_DIR.mkdir(parents=True, exist_ok=True)
LOG_FILE = LOG_DIR / "pipeline.log"
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")

# ---------------------------------------------------------------------------
# Data quality thresholds
# ---------------------------------------------------------------------------
VALID_TEMP_RANGE = (-60.0, 60.0)       # °C
VALID_HUMIDITY_RANGE = (0.0, 100.0)    # %
VALID_WIND_SPEED_RANGE = (0.0, 250.0)  # km/h
VALID_PRESSURE_RANGE = (870.0, 1084.0) # hPa
VALID_PRECIPITATION_RANGE = (0.0, 500.0)  # mm
