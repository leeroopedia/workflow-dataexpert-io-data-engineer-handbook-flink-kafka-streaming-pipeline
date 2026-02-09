"""
Windowed aggregation job: 5-minute tumbling window hit counts.

Consumes processed web traffic events from a Kafka topic with watermarked
event timestamps and computes two aggregations using 5-minute tumbling
windows:

1. **Host-level**: Total hit count per host per window.
2. **Host + Referrer-level**: Total hit count per host and referrer per window.

Both aggregations are written to separate PostgreSQL sink tables.
"""

import logging

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment
from pyflink.table.expressions import col, lit
from pyflink.table.window import Tumble

from src.connectors.kafka_source import create_processed_events_source_kafka
from src.connectors.postgres_sink import (
    create_aggregated_events_referrer_sink_postgres,
    create_aggregated_events_sink_postgres,
)

logger = logging.getLogger(__name__)


def log_aggregation() -> None:
    """Run the windowed aggregation pipeline.

    Pipeline stages:
        1. Configure the Flink streaming execution environment with
           checkpointing every 10 ms and parallelism of 3.
        2. Create a StreamTableEnvironment in streaming mode.
        3. Define the watermarked Kafka source table.
        4. Define two PostgreSQL sink tables for aggregated results.
        5. Execute two tumbling window aggregations:
           - Group by host: produces ``(event_hour, host, num_hits)``
           - Group by host + referrer: produces ``(event_hour, host, referrer, num_hits)``
    """
    logger.info("Starting windowed aggregation job")

    # Set up the execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10)
    env.set_parallelism(3)

    # Set up the table environment
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)

    try:
        source_table = create_processed_events_source_kafka(t_env)
        aggregated_table = create_aggregated_events_sink_postgres(t_env)
        aggregated_sink_table = create_aggregated_events_referrer_sink_postgres(t_env)

        # Aggregation 1: Hit counts grouped by host
        logger.info("Submitting host-level aggregation into %s", aggregated_table)
        t_env.from_path(source_table).window(
            Tumble.over(lit(5).minutes).on(col("window_timestamp")).alias("w")
        ).group_by(
            col("w"),
            col("host"),
        ).select(
            col("w").start.alias("event_hour"),
            col("host"),
            col("host").count.alias("num_hits"),
        ).execute_insert(aggregated_table)

        # Aggregation 2: Hit counts grouped by host + referrer
        logger.info(
            "Submitting host+referrer aggregation into %s", aggregated_sink_table
        )
        t_env.from_path(source_table).window(
            Tumble.over(lit(5).minutes).on(col("window_timestamp")).alias("w")
        ).group_by(
            col("w"),
            col("host"),
            col("referrer"),
        ).select(
            col("w").start.alias("event_hour"),
            col("host"),
            col("referrer"),
            col("host").count.alias("num_hits"),
        ).execute_insert(aggregated_sink_table).wait()

    except Exception as e:
        logger.error("Writing records from Kafka to PostgreSQL failed: %s", e)
        raise


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    log_aggregation()
