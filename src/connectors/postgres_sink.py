"""
PostgreSQL JDBC sink table definitions for Flink streaming jobs.

Provides DDL-based PostgreSQL sink table creation using the Flink JDBC
connector. Tables are registered in the Flink catalog and used as INSERT
targets for streaming and aggregation results.
"""

import os
from typing import Optional

from pyflink.table import StreamTableEnvironment


def create_processed_events_sink_postgres(
    t_env: StreamTableEnvironment,
    postgres_url: Optional[str] = None,
    postgres_user: Optional[str] = None,
    postgres_password: Optional[str] = None,
) -> str:
    """Create a PostgreSQL sink table for enriched individual events.

    Registers a Flink SQL table backed by PostgreSQL via JDBC. Each row
    represents a single web traffic event enriched with geolocation data.

    Args:
        t_env: The Flink StreamTableEnvironment to register the table in.
        postgres_url: JDBC URL. Defaults to ``POSTGRES_URL`` env var.
        postgres_user: Database username. Defaults to ``POSTGRES_USER`` env var or ``"postgres"``.
        postgres_password: Database password. Defaults to ``POSTGRES_PASSWORD`` env var or ``"postgres"``.

    Returns:
        The registered table name (``"processed_events"``).
    """
    postgres_url = postgres_url or os.environ.get("POSTGRES_URL", "")
    postgres_user = postgres_user or os.environ.get("POSTGRES_USER", "postgres")
    postgres_password = postgres_password or os.environ.get("POSTGRES_PASSWORD", "postgres")

    table_name = "processed_events"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            ip VARCHAR,
            event_timestamp TIMESTAMP(3),
            referrer VARCHAR,
            host VARCHAR,
            url VARCHAR,
            geodata VARCHAR
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{postgres_url}',
            'table-name' = '{table_name}',
            'username' = '{postgres_user}',
            'password' = '{postgres_password}',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name


def create_aggregated_events_sink_postgres(
    t_env: StreamTableEnvironment,
    postgres_url: Optional[str] = None,
    postgres_user: Optional[str] = None,
    postgres_password: Optional[str] = None,
) -> str:
    """Create a PostgreSQL sink table for host-level aggregated hit counts.

    Stores 5-minute tumbling window aggregations of web traffic grouped by
    host. Each row contains the window start time, host, and total hit count.

    Args:
        t_env: The Flink StreamTableEnvironment to register the table in.
        postgres_url: JDBC URL. Defaults to ``POSTGRES_URL`` env var.
        postgres_user: Database username. Defaults to ``POSTGRES_USER`` env var or ``"postgres"``.
        postgres_password: Database password. Defaults to ``POSTGRES_PASSWORD`` env var or ``"postgres"``.

    Returns:
        The registered table name (``"processed_events_aggregated"``).
    """
    postgres_url = postgres_url or os.environ.get("POSTGRES_URL", "")
    postgres_user = postgres_user or os.environ.get("POSTGRES_USER", "postgres")
    postgres_password = postgres_password or os.environ.get("POSTGRES_PASSWORD", "postgres")

    table_name = "processed_events_aggregated"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            event_hour TIMESTAMP(3),
            host VARCHAR,
            num_hits BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{postgres_url}',
            'table-name' = '{table_name}',
            'username' = '{postgres_user}',
            'password' = '{postgres_password}',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name


def create_aggregated_events_referrer_sink_postgres(
    t_env: StreamTableEnvironment,
    postgres_url: Optional[str] = None,
    postgres_user: Optional[str] = None,
    postgres_password: Optional[str] = None,
) -> str:
    """Create a PostgreSQL sink table for host+referrer aggregated hit counts.

    Stores 5-minute tumbling window aggregations of web traffic grouped by
    both host and referrer. Provides finer-grained traffic source analysis.

    Args:
        t_env: The Flink StreamTableEnvironment to register the table in.
        postgres_url: JDBC URL. Defaults to ``POSTGRES_URL`` env var.
        postgres_user: Database username. Defaults to ``POSTGRES_USER`` env var or ``"postgres"``.
        postgres_password: Database password. Defaults to ``POSTGRES_PASSWORD`` env var or ``"postgres"``.

    Returns:
        The registered table name (``"processed_events_aggregated_source"``).
    """
    postgres_url = postgres_url or os.environ.get("POSTGRES_URL", "")
    postgres_user = postgres_user or os.environ.get("POSTGRES_USER", "postgres")
    postgres_password = postgres_password or os.environ.get("POSTGRES_PASSWORD", "postgres")

    table_name = "processed_events_aggregated_source"
    sink_ddl = f"""
        CREATE TABLE {table_name} (
            event_hour TIMESTAMP(3),
            host VARCHAR,
            referrer VARCHAR,
            num_hits BIGINT
        ) WITH (
            'connector' = 'jdbc',
            'url' = '{postgres_url}',
            'table-name' = '{table_name}',
            'username' = '{postgres_user}',
            'password' = '{postgres_password}',
            'driver' = 'org.postgresql.Driver'
        );
    """
    t_env.execute_sql(sink_ddl)
    return table_name
