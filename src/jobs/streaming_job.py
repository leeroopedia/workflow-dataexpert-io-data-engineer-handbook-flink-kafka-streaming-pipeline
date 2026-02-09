"""
Primary streaming job: Kafka to PostgreSQL with geolocation enrichment.

Consumes raw web traffic events from a Kafka topic, enriches each event
with geolocation data derived from the client IP address using the
GetLocation UDF, and writes the enriched records to a PostgreSQL sink.

This job runs continuously and processes events in real time.
"""

import logging

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.table import EnvironmentSettings, StreamTableEnvironment

from src.connectors.kafka_source import create_events_source_kafka
from src.connectors.postgres_sink import create_processed_events_sink_postgres
from src.udfs.geolocation import get_location

logger = logging.getLogger(__name__)


def log_processing() -> None:
    """Run the streaming enrichment pipeline.

    Pipeline stages:
        1. Configure the Flink streaming execution environment with
           checkpointing every 10 seconds and parallelism of 1.
        2. Create a StreamTableEnvironment in streaming mode.
        3. Register the ``get_location`` UDF for IP geolocation enrichment.
        4. Define the Kafka source table (raw events).
        5. Define the PostgreSQL sink table (enriched events).
        6. Execute an ``INSERT INTO ... SELECT`` query that streams enriched
           events from Kafka to PostgreSQL continuously.
    """
    logger.info("Starting streaming enrichment job")

    # Set up the execution environment
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10 * 1000)
    env.set_parallelism(1)

    # Set up the table environment
    settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
    t_env = StreamTableEnvironment.create(env, environment_settings=settings)
    t_env.create_temporary_function("get_location", get_location)

    try:
        source_table = create_events_source_kafka(t_env)
        postgres_sink = create_processed_events_sink_postgres(t_env)

        logger.info("Submitting INSERT INTO %s from %s", postgres_sink, source_table)
        t_env.execute_sql(
            f"""
            INSERT INTO {postgres_sink}
            SELECT
                ip,
                event_timestamp,
                referrer,
                host,
                url,
                get_location(ip) as geodata
            FROM {source_table}
            """
        ).wait()
    except Exception as e:
        logger.error("Writing records from Kafka to PostgreSQL failed: %s", e)
        raise


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    log_processing()
