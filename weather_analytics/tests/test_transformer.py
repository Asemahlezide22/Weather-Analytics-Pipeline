"""Unit tests for pipeline.transformer."""

from __future__ import annotations

import pytest

from pipeline.transformer import WeatherTransformer


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _make_records(n: int = 4) -> list[dict]:
    base = [
        {
            "timestamp":              f"2024-01-01T{str(h).zfill(2)}:00",
            "location_name":          "Cape Town",
            "latitude":               -33.9249,
            "longitude":               18.4241,
            "timezone":               "Africa/Johannesburg",
            "temperature_2m":          22.5 + h,
            "apparent_temperature":    21.0 + h,
            "relative_humidity_2m":    65.0,
            "precipitation":           0.0,
            "wind_speed_10m":          15.0,
            "wind_direction_10m":      180.0,
            "surface_pressure":       1013.0,
            "cloud_cover":             10.0,
            "visibility":           10000.0,
            "weather_code":            0,
            "extracted_at":           "2024-01-01T06:00:00",
        }
        for h in range(n)
    ]
    return base


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestWeatherTransformer:

    def setup_method(self):
        self.transformer = WeatherTransformer()

    def test_transform_returns_all_expected_tables(self):
        result = self.transformer.transform(_make_records())
        expected = {"dim_date", "dim_time", "dim_location", "dim_weather_condition", "fact_weather"}
        assert expected == result.keys()

    def test_fact_row_count_matches_input(self):
        records = _make_records(4)
        result = self.transformer.transform(records)
        assert len(result["fact_weather"]) == 4

    def test_dim_date_has_date_id(self):
        result = self.transformer.transform(_make_records())
        assert "date_id" in result["dim_date"].columns
        assert result["dim_date"]["date_id"].iloc[0] == 20240101

    def test_dim_location_contains_cape_town(self):
        result = self.transformer.transform(_make_records())
        names = result["dim_location"]["location_name"].tolist()
        assert "Cape Town" in names

    def test_duplicate_records_are_removed(self):
        records = _make_records(2)
        duplicated = records + records  # intentional duplicates
        result = self.transformer.transform(duplicated)
        # After dedup we should still have only 2 rows
        assert len(result["fact_weather"]) == 2

    def test_out_of_range_temperature_nullified(self):
        records = _make_records(1)
        records[0]["temperature_2m"] = 999.0  # clearly invalid
        result = self.transformer.transform(records)
        assert result["fact_weather"]["temperature_2m"].isna().all()

    def test_missing_critical_fields_row_dropped(self):
        records = _make_records(2)
        records[0]["timestamp"] = None  # critical field missing
        result = self.transformer.transform(records)
        assert len(result["fact_weather"]) == 1

    def test_wind_direction_cardinal_populated(self):
        records = _make_records(1)
        records[0]["wind_direction_10m"] = 0.0   # North
        result = self.transformer.transform(records)
        assert result["fact_weather"]["wind_direction_cardinal"].iloc[0] == "N"

    def test_heat_index_derived_for_hot_humid(self):
        records = _make_records(1)
        records[0]["temperature_2m"] = 35.0
        records[0]["relative_humidity_2m"] = 80.0
        result = self.transformer.transform(records)
        hi = result["fact_weather"]["heat_index"].iloc[0]
        assert hi is not None and hi > 35.0  # feels hotter than actual temp

    def test_dim_weather_condition_not_empty(self):
        result = self.transformer.transform(_make_records())
        assert len(result["dim_weather_condition"]) > 0

    def test_degrees_to_cardinal_directions(self):
        fn = WeatherTransformer._degrees_to_cardinal
        assert fn(0)   == "N"
        assert fn(90)  == "E"
        assert fn(180) == "S"
        assert fn(270) == "W"
        assert fn(None) is None

    def test_hour_to_period(self):
        fn = WeatherTransformer._hour_to_period
        assert fn(7)  == "Morning"
        assert fn(14) == "Afternoon"
        assert fn(19) == "Evening"
        assert fn(23) == "Night"
        assert fn(0)  == "Night"
