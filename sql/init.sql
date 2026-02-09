-- Initialize PostgreSQL sink tables for the Flink streaming pipeline.
-- Run this script against the PostgreSQL database before submitting jobs.

-- Table for enriched individual events (streaming job output)
CREATE TABLE IF NOT EXISTS processed_events (
    ip VARCHAR,
    event_timestamp TIMESTAMP(3),
    referrer VARCHAR,
    host VARCHAR,
    url VARCHAR,
    geodata VARCHAR
);

-- Table for host-level windowed aggregations (aggregation job output)
CREATE TABLE IF NOT EXISTS processed_events_aggregated (
    event_hour TIMESTAMP(3),
    host VARCHAR,
    num_hits BIGINT
);

-- Table for host+referrer windowed aggregations (aggregation job output)
CREATE TABLE IF NOT EXISTS processed_events_aggregated_source (
    event_hour TIMESTAMP(3),
    host VARCHAR,
    referrer VARCHAR,
    num_hits BIGINT
);
