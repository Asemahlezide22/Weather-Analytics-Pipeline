"""
Entry point — run the ETL or ELT pipeline from the command line.

Usage
-----
    python main.py            # ETL pipeline for today
    python main.py --elt      # ELT pipeline for today
    python main.py --date 2024-01-15          # specific date
    python main.py --elt --date 2024-01-15    # ELT for specific date
"""

import argparse
import sys
from datetime import date

# Make sure the package root is on the path when running directly.
import os
sys.path.insert(0, os.path.dirname(__file__))

from pipeline.elt_pipeline import WeatherELTPipeline
from pipeline.pipeline import WeatherETLPipeline
from utils.logger import get_logger

logger = get_logger("main")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Weather Analytics Pipeline")
    parser.add_argument(
        "--elt",
        action="store_true",
        help="Run the ELT variant instead of the default ETL pipeline.",
    )
    parser.add_argument(
        "--date",
        type=str,
        default=None,
        help="Target date in YYYY-MM-DD format (default: today).",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()

    target_date: date | None = None
    if args.date:
        try:
            target_date = date.fromisoformat(args.date)
        except ValueError:
            logger.error("Invalid date format '%s'. Use YYYY-MM-DD.", args.date)
            return 1

    if args.elt:
        logger.info("Running ELT pipeline.")
        pipeline = WeatherELTPipeline()
    else:
        logger.info("Running ETL pipeline.")
        pipeline = WeatherETLPipeline()

    success = pipeline.run(target_date)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
