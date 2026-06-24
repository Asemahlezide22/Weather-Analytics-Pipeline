"""Extract hourly weather observations from the Open-Meteo API."""

from __future__ import annotations

import time
from datetime import date, datetime, timezone
from typing import Any

import requests

from config.config import API_BASE_URL, API_PARAMS_BASE, API_TIMEOUT, LOCATIONS
from utils.logger import get_logger

logger = get_logger(__name__)

_RETRY_ATTEMPTS = 3
_RETRY_BACKOFF = 2  # seconds


class WeatherExtractor:
    """Fetches hourly weather data from Open-Meteo for all configured locations."""

    def __init__(self, locations: list[dict] | None = None) -> None:
        self.locations = locations or LOCATIONS
        self.session = requests.Session()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def extract_all(self, target_date: date | None = None) -> list[dict[str, Any]]:
        """Extract data for every configured location and return a flat record list."""
        target_date = target_date or date.today()
        all_records: list[dict[str, Any]] = []

        for location in self.locations:
            logger.info(
                "Extracting data for %s (lat=%.4f, lon=%.4f) on %s",
                location["name"],
                location["latitude"],
                location["longitude"],
                target_date,
            )
            raw = self._fetch_with_retry(location, target_date)
            if raw is None:
                logger.warning("Skipping %s — no data returned.", location["name"])
                continue

            records = self._parse_response(raw, location)
            logger.info("Parsed %d hourly records for %s.", len(records), location["name"])
            all_records.extend(records)

        logger.info("Extraction complete. Total records: %d.", len(all_records))
        return all_records

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _build_params(self, location: dict, target_date: date) -> dict:
        params = dict(API_PARAMS_BASE)
        params["latitude"] = location["latitude"]
        params["longitude"] = location["longitude"]
        params["timezone"] = location["timezone"]
        params["start_date"] = str(target_date)
        params["end_date"] = str(target_date)
        return params

    def _fetch_with_retry(self, location: dict, target_date: date) -> dict | None:
        params = self._build_params(location, target_date)

        for attempt in range(1, _RETRY_ATTEMPTS + 1):
            try:
                response = self.session.get(API_BASE_URL, params=params, timeout=API_TIMEOUT)
                response.raise_for_status()
                payload = response.json()
                self._validate_response(payload)
                return payload
            except requests.exceptions.ConnectionError as exc:
                logger.error("Connection error on attempt %d/%d: %s", attempt, _RETRY_ATTEMPTS, exc)
            except requests.exceptions.Timeout:
                logger.error("Request timed out on attempt %d/%d.", attempt, _RETRY_ATTEMPTS)
            except requests.exceptions.HTTPError as exc:
                logger.error("HTTP error on attempt %d/%d: %s", attempt, _RETRY_ATTEMPTS, exc)
                break  # 4xx errors won't resolve with a retry
            except ValueError as exc:
                logger.error("Invalid API response on attempt %d/%d: %s", attempt, _RETRY_ATTEMPTS, exc)
                break

            if attempt < _RETRY_ATTEMPTS:
                wait = _RETRY_BACKOFF ** attempt
                logger.info("Retrying in %d seconds...", wait)
                time.sleep(wait)

        return None

    @staticmethod
    def _validate_response(payload: dict) -> None:
        """Raise ValueError if the response is missing expected fields."""
        required = {"hourly", "hourly_units", "latitude", "longitude"}
        missing = required - payload.keys()
        if missing:
            raise ValueError(f"API response missing fields: {missing}")
        if "time" not in payload["hourly"]:
            raise ValueError("API response 'hourly' block missing 'time' array.")

    @staticmethod
    def _parse_response(payload: dict, location: dict) -> list[dict[str, Any]]:
        """Flatten the hourly arrays into one dict per timestamp."""
        hourly = payload["hourly"]
        timestamps = hourly["time"]
        variables = [k for k in hourly if k != "time"]

        records = []
        for i, ts in enumerate(timestamps):
            record: dict[str, Any] = {
                "timestamp": ts,
                "location_name": location["name"],
                "latitude": payload["latitude"],
                "longitude": payload["longitude"],
                "timezone": location["timezone"],
                "extracted_at": datetime.now(timezone.utc).isoformat(),
            }
            for var in variables:
                values = hourly[var]
                record[var] = values[i] if i < len(values) else None
            records.append(record)

        return records
