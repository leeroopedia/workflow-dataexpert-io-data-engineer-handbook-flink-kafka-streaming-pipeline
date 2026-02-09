"""
Kafka source table definitions for Flink streaming jobs.

Provides DDL-based Kafka source table creation for consuming web traffic
events from a Confluent Cloud Kafka cluster using SASL_SSL authentication.
"""

import os
from typing import Optional

from pyflink.table import StreamTableEnvironment


def create_events_source_kafka(
    t_env: StreamTableEnvironment,
    kafka_url: Optional[str] = None,
    kafka_topic: Optional[str] = None,
    kafka_group: Optional[str] = None,
    kafka_key: Optional[str] = None,
    kafka_secret: Optional[str] = None,
) -> str:
    """Create a Kafka source table for raw web traffic events.

    Defines a Flink SQL table backed by a Kafka topic containing JSON-formatted
    web traffic events. The table includes a computed column ``event_timestamp``
    derived from the raw ``event_time`` string.

    Args:
        t_env: The Flink StreamTableEnvironment to register the table in.
        kafka_url: Kafka bootstrap servers. Defaults to ``KAFKA_URL`` env var.
        kafka_topic: Kafka topic name. Defaults to ``KAFKA_TOPIC`` env var.
        kafka_group: Kafka consumer group. Defaults to ``KAFKA_GROUP`` env var.
        kafka_key: SASL username. Defaults to ``KAFKA_WEB_TRAFFIC_KEY`` env var.
        kafka_secret: SASL password. Defaults to ``KAFKA_WEB_TRAFFIC_SECRET`` env var.

    Returns:
        The registered table name (``"events"``).
    """
    kafka_url = kafka_url or os.environ.get("KAFKA_URL", "")
    kafka_topic = kafka_topic or os.environ.get("KAFKA_TOPIC", "")
    kafka_group = kafka_group or os.environ.get("KAFKA_GROUP", "")
    kafka_key = kafka_key or os.environ.get("KAFKA_WEB_TRAFFIC_KEY", "")
    kafka_secret = kafka_secret or os.environ.get("KAFKA_WEB_TRAFFIC_SECRET", "")

    table_name = "events"
    pattern = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"
    sasl_jaas = (
        "org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain."
        f'PlainLoginModule required username="{kafka_key}" password="{kafka_secret}";'
    )

    source_ddl = f"""
        CREATE TABLE {table_name} (
            url VARCHAR,
            referrer VARCHAR,
            user_agent VARCHAR,
            host VARCHAR,
            ip VARCHAR,
            headers VARCHAR,
            event_time VARCHAR,
            event_timestamp AS TO_TIMESTAMP(event_time, '{pattern}')
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = '{kafka_url}',
            'topic' = '{kafka_topic}',
            'properties.group.id' = '{kafka_group}',
            'properties.security.protocol' = 'SASL_SSL',
            'properties.sasl.mechanism' = 'PLAIN',
            'properties.sasl.jaas.config' = '{sasl_jaas}',
            'scan.startup.mode' = 'latest-offset',
            'properties.auto.offset.reset' = 'latest',
            'format' = 'json'
        );
    """
    t_env.execute_sql(source_ddl)
    return table_name


def create_processed_events_source_kafka(
    t_env: StreamTableEnvironment,
    kafka_url: Optional[str] = None,
    kafka_topic: Optional[str] = None,
    kafka_group: Optional[str] = None,
    kafka_key: Optional[str] = None,
    kafka_secret: Optional[str] = None,
) -> str:
    """Create a Kafka source table with watermarked timestamps for aggregation.

    Similar to :func:`create_events_source_kafka` but includes a ``WATERMARK``
    definition on ``window_timestamp`` for event-time windowed aggregations.
    The watermark strategy allows up to 15 seconds of late data.

    Args:
        t_env: The Flink StreamTableEnvironment to register the table in.
        kafka_url: Kafka bootstrap servers. Defaults to ``KAFKA_URL`` env var.
        kafka_topic: Kafka topic name. Defaults to ``KAFKA_TOPIC`` env var.
        kafka_group: Kafka consumer group. Defaults to ``KAFKA_GROUP`` env var.
        kafka_key: SASL username. Defaults to ``KAFKA_WEB_TRAFFIC_KEY`` env var.
        kafka_secret: SASL password. Defaults to ``KAFKA_WEB_TRAFFIC_SECRET`` env var.

    Returns:
        The registered table name (``"process_events_kafka"``).
    """
    kafka_url = kafka_url or os.environ.get("KAFKA_URL", "")
    kafka_topic = kafka_topic or os.environ.get("KAFKA_TOPIC", "")
    kafka_group = kafka_group or os.environ.get("KAFKA_GROUP", "")
    kafka_key = kafka_key or os.environ.get("KAFKA_WEB_TRAFFIC_KEY", "")
    kafka_secret = kafka_secret or os.environ.get("KAFKA_WEB_TRAFFIC_SECRET", "")

    table_name = "process_events_kafka"
    pattern = "yyyy-MM-dd''T''HH:mm:ss.SSS''Z''"
    sasl_jaas = (
        "org.apache.flink.kafka.shaded.org.apache.kafka.common.security.plain."
        f'PlainLoginModule required username="{kafka_key}" password="{kafka_secret}";'
    )

    source_ddl = f"""
        CREATE TABLE {table_name} (
            ip VARCHAR,
            event_time VARCHAR,
            referrer VARCHAR,
            host VARCHAR,
            url VARCHAR,
            geodata VARCHAR,
            window_timestamp AS TO_TIMESTAMP(event_time, '{pattern}'),
            WATERMARK FOR window_timestamp AS window_timestamp - INTERVAL '15' SECOND
        ) WITH (
            'connector' = 'kafka',
            'properties.bootstrap.servers' = '{kafka_url}',
            'topic' = '{kafka_topic}',
            'properties.group.id' = '{kafka_group}',
            'properties.security.protocol' = 'SASL_SSL',
            'properties.sasl.mechanism' = 'PLAIN',
            'properties.sasl.jaas.config' = '{sasl_jaas}',
            'scan.startup.mode' = 'latest-offset',
            'properties.auto.offset.reset' = 'latest',
            'format' = 'json'
        );
    """
    t_env.execute_sql(source_ddl)
    return table_name
