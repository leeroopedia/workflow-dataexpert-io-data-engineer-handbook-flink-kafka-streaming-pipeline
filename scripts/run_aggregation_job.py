#!/usr/bin/env python3
"""
Run the windowed aggregation job.

This entry point launches the 5-minute tumbling window aggregation pipeline
that computes hit counts per host and per host+referrer.

Usage:
    # Inside the Flink cluster (via docker compose exec):
    docker compose exec jobmanager ./bin/flink run \
        -py /opt/src/jobs/aggregation_job.py --pyFiles /opt/src -d

    # Or directly (requires PyFlink runtime):
    python scripts/run_aggregation_job.py
"""

import logging
import sys
from pathlib import Path

# Ensure the project root is on the Python path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.jobs.aggregation_job import log_aggregation

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    logger.info("Launching windowed aggregation job...")
    log_aggregation()
    logger.info("Aggregation job completed.")


if __name__ == "__main__":
    main()
