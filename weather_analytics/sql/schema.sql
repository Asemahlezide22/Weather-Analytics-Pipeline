-- ============================================================
-- Weather Analytics — Star Schema DDL
-- Database: SQLite (compatible with PostgreSQL with minor edits)
-- ============================================================

PRAGMA foreign_keys = ON;

-- ------------------------------------------------------------
-- DIMENSION: dim_date
-- One row per calendar date.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_id      INTEGER PRIMARY KEY,          -- surrogate key: YYYYMMDD
    full_date    TEXT    NOT NULL UNIQUE,       -- ISO date string
    year         INTEGER NOT NULL,
    month        INTEGER NOT NULL,
    month_name   TEXT    NOT NULL,
    day          INTEGER NOT NULL,
    quarter      INTEGER NOT NULL,
    week_number  INTEGER NOT NULL,
    day_of_week  TEXT    NOT NULL,
    is_weekend   INTEGER NOT NULL              -- 1 = True, 0 = False
);

-- ------------------------------------------------------------
-- DIMENSION: dim_time
-- One row per hour-of-day (0–23).
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_time (
    time_id        INTEGER PRIMARY KEY,        -- surrogate key: hour (0–23)
    hour           INTEGER NOT NULL UNIQUE,
    period_of_day  TEXT    NOT NULL            -- Morning / Afternoon / Evening / Night
);

-- ------------------------------------------------------------
-- DIMENSION: dim_location
-- One row per monitoring location.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_location (
    location_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    location_name  TEXT    NOT NULL UNIQUE,
    latitude       REAL    NOT NULL,
    longitude      REAL    NOT NULL,
    timezone       TEXT
);

-- ------------------------------------------------------------
-- DIMENSION: dim_weather_condition
-- WMO weather interpretation codes.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_weather_condition (
    weather_code  INTEGER PRIMARY KEY,
    description   TEXT    NOT NULL,
    category      TEXT    NOT NULL            -- Clear / Cloudy / Rain / Snow / etc.
);

-- ------------------------------------------------------------
-- FACT: fact_weather
-- One row per location per hour.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_weather (
    observation_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    date_id                  INTEGER NOT NULL REFERENCES dim_date(date_id),
    time_id                  INTEGER NOT NULL REFERENCES dim_time(time_id),
    location_name            TEXT    NOT NULL REFERENCES dim_location(location_name),

    -- Measurements
    temperature_2m           REAL,    -- °C  — air temperature at 2 m height
    apparent_temperature     REAL,    -- °C  — feels-like temperature
    relative_humidity_2m     REAL,    -- %   — relative humidity at 2 m
    precipitation            REAL,    -- mm  — total precipitation in the hour
    wind_speed_10m           REAL,    -- km/h — wind speed at 10 m height
    wind_direction_10m       REAL,    -- °   — wind direction (0–360)
    wind_direction_cardinal  TEXT,             -- N / NE / E / … / NW
    surface_pressure         REAL,    -- hPa — sea-level equivalent pressure
    cloud_cover              REAL,    -- %   — total cloud cover
    visibility               REAL,    -- m   — horizontal visibility
    heat_index               REAL,    -- °C  — derived from temp + humidity
    weather_code             INTEGER  REFERENCES dim_weather_condition(weather_code),

    -- Audit
    extracted_at             TEXT,             -- UTC timestamp of API call

    UNIQUE (date_id, time_id, location_name)
);

-- ------------------------------------------------------------
-- STAGING TABLE (ELT workflow)
-- Raw JSON from the API lands here before SQL transformation.
-- ------------------------------------------------------------
CREATE TABLE IF NOT EXISTS stg_weather_raw (
    stg_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    raw_json      TEXT    NOT NULL,
    location_name TEXT,
    observed_at   TEXT,
    loaded_at     TEXT    DEFAULT (datetime('now'))
);

-- ------------------------------------------------------------
-- INDEXES
-- ------------------------------------------------------------
CREATE INDEX IF NOT EXISTS idx_fact_date     ON fact_weather(date_id);
CREATE INDEX IF NOT EXISTS idx_fact_location ON fact_weather(location_name);
CREATE INDEX IF NOT EXISTS idx_fact_code     ON fact_weather(weather_code);
