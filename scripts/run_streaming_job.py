#!/usr/bin/env python3
"""
Run the streaming enrichment job.

This is the main entry point for the Kafka-to-PostgreSQL streaming pipeline
that enriches web traffic events with geolocation data.

Usage:
    # Inside the Flink cluster (via docker compose exec):
    docker compose exec jobmanager ./bin/flink run \
        -py /opt/src/jobs/streaming_job.py --pyFiles /opt/src -d

    # Or directly (requires PyFlink runtime):
    python scripts/run_streaming_job.py
"""

import logging
import sys
from pathlib import Path

# Ensure the project root is on the Python path
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.jobs.streaming_job import log_processing

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger(__name__)


def main() -> None:
    logger.info("Launching streaming enrichment job...")
    log_processing()
    logger.info("Streaming job completed.")


if __name__ == "__main__":
    main()
