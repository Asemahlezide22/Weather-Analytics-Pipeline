"""Unit tests for pipeline.extractor — all HTTP calls are mocked."""

from __future__ import annotations

import json
from datetime import date
from unittest.mock import MagicMock, patch

import pytest
import requests

from pipeline.extractor import WeatherExtractor

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

SAMPLE_PAYLOAD = {
    "latitude":     -33.9249,
    "longitude":     18.4241,
    "timezone":     "Africa/Johannesburg",
    "hourly_units": {"temperature_2m": "°C"},
    "hourly": {
        "time":               ["2024-01-01T00:00", "2024-01-01T01:00"],
        "temperature_2m":     [22.5, 21.3],
        "relative_humidity_2m": [65.0, 70.0],
        "precipitation":      [0.0, 0.2],
        "wind_speed_10m":     [15.0, 12.0],
        "wind_direction_10m": [180.0, 200.0],
        "surface_pressure":   [1013.0, 1012.5],
        "weather_code":       [0, 1],
        "apparent_temperature": [21.0, 20.0],
        "cloud_cover":        [10.0, 20.0],
        "visibility":         [10000.0, 9500.0],
    },
}

SINGLE_LOCATION = [
    {"name": "Cape Town", "latitude": -33.9249, "longitude": 18.4241, "timezone": "Africa/Johannesburg"}
]


def _mock_response(payload: dict, status_code: int = 200) -> MagicMock:
    mock = MagicMock()
    mock.status_code = status_code
    mock.json.return_value = payload
    mock.raise_for_status = MagicMock()
    if status_code >= 400:
        mock.raise_for_status.side_effect = requests.exceptions.HTTPError(response=mock)
    return mock


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestWeatherExtractor:

    def test_extract_returns_correct_record_count(self):
        extractor = WeatherExtractor(locations=SINGLE_LOCATION)
        with patch.object(extractor.session, "get", return_value=_mock_response(SAMPLE_PAYLOAD)):
            records = extractor.extract_all(date(2024, 1, 1))
        # 2 hourly timestamps × 1 location = 2 records
        assert len(records) == 2

    def test_each_record_has_required_keys(self):
        extractor = WeatherExtractor(locations=SINGLE_LOCATION)
        with patch.object(extractor.session, "get", return_value=_mock_response(SAMPLE_PAYLOAD)):
            records = extractor.extract_all(date(2024, 1, 1))
        required = {"timestamp", "location_name", "latitude", "longitude", "timezone"}
        for record in records:
            assert required.issubset(record.keys()), f"Missing keys in record: {record}"

    def test_location_name_set_correctly(self):
        extractor = WeatherExtractor(locations=SINGLE_LOCATION)
        with patch.object(extractor.session, "get", return_value=_mock_response(SAMPLE_PAYLOAD)):
            records = extractor.extract_all(date(2024, 1, 1))
        assert all(r["location_name"] == "Cape Town" for r in records)

    def test_connection_error_returns_empty(self):
        extractor = WeatherExtractor(locations=SINGLE_LOCATION)
        with patch.object(
            extractor.session, "get",
            side_effect=requests.exceptions.ConnectionError("unreachable"),
        ):
            records = extractor.extract_all(date(2024, 1, 1))
        assert records == []

    def test_http_error_skips_location(self):
        bad_response = _mock_response({}, status_code=429)
        extractor = WeatherExtractor(locations=SINGLE_LOCATION)
        with patch.object(extractor.session, "get", return_value=bad_response):
            records = extractor.extract_all(date(2024, 1, 1))
        assert records == []

    def test_invalid_response_missing_hourly_skips(self):
        payload = {"latitude": -33.9, "longitude": 18.4}  # missing 'hourly'
        extractor = WeatherExtractor(locations=SINGLE_LOCATION)
        with patch.object(extractor.session, "get", return_value=_mock_response(payload)):
            records = extractor.extract_all(date(2024, 1, 1))
        assert records == []

    def test_validate_response_raises_on_missing_fields(self):
        with pytest.raises(ValueError, match="missing fields"):
            WeatherExtractor._validate_response({"latitude": 0, "longitude": 0})

    def test_multiple_locations_combined(self):
        locations = [
            {"name": "Cape Town",    "latitude": -33.9, "longitude": 18.4, "timezone": "Africa/Johannesburg"},
            {"name": "Johannesburg", "latitude": -26.2, "longitude": 28.0, "timezone": "Africa/Johannesburg"},
        ]
        extractor = WeatherExtractor(locations=locations)
        with patch.object(extractor.session, "get", return_value=_mock_response(SAMPLE_PAYLOAD)):
            records = extractor.extract_all(date(2024, 1, 1))
        # 2 timestamps × 2 locations = 4 records
        assert len(records) == 4
