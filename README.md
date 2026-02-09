# Flink Kafka Streaming Pipeline

> Real-time web traffic processing with Apache Flink: consume Kafka events, enrich with geolocation, and sink to PostgreSQL.

## Overview

### What is this?

A streaming data pipeline that reads live web traffic events from Apache Kafka, enriches each event with geographic location data (country, state, city) by looking up the visitor's IP address, and writes the results to a PostgreSQL database. It also includes a windowed aggregation job that computes traffic statistics every 5 minutes.

### Why use this?

Processing web traffic in real time lets you see what's happening on your site as it happens, rather than waiting for batch jobs to finish hours later. Without this pipeline, you would need to manually poll Kafka, write custom consumers, handle event-time semantics, and manage database connections yourself. This workflow packages all of that into two declarative Flink jobs.

### When to use this?

Use this when you need to:
- Process streaming events from Kafka with exactly-once semantics
- Enrich records in flight using external API calls (e.g., IP geolocation)
- Compute windowed aggregations (tumbling windows) over streaming data
- Learn Apache Flink's Table API and SQL DDL for source/sink definitions

**Example use cases:**
- Real-time web analytics dashboards showing traffic by geography
- Monitoring hit rates per host with 5-minute granularity
- Learning stream processing concepts: watermarks, checkpointing, tumbling windows
- Building a reference architecture for Kafka-to-PostgreSQL pipelines

---

## Quick Start

### Prerequisites

- [Docker](https://docs.docker.com/get-docker/) and [Docker Compose](https://docs.docker.com/compose/install/)
- `make` (optional but recommended)
- Kafka credentials for a Confluent Cloud cluster (or your own Kafka broker)
- An [ip2location.io](https://www.ip2location.io/) API key (free tier available)

### 1. Clone and configure

```bash
git clone https://github.com/leeroopedia/workflow-dataexpert-io-data-engineer-handbook-flink-kafka-streaming-pipeline.git
cd workflow-dataexpert-io-data-engineer-handbook-flink-kafka-streaming-pipeline

# Copy the example environment file and fill in your credentials
cp config/example.env config/flink-env.env
vim config/flink-env.env
```

### 2. Start the Flink cluster

```bash
make up

# Or without make:
# docker compose -f docker/docker-compose.yml --env-file config/flink-env.env up --build --remove-orphans -d
```

Wait until the [Flink UI](http://localhost:8081/) is accessible before proceeding.

### 3. Initialize the database

```bash
make init-db
```

### 4. Submit the streaming job

```bash
make job
```

### 5. (Optional) Submit the aggregation job

```bash
make aggregation-job
```

### 6. Verify

```bash
make psql
# Then in psql:
SELECT COUNT(*) FROM processed_events;
```

---

## Project Structure

```
workflow-dataexpert-io-data-engineer-handbook-flink-kafka-streaming-pipeline/
├── README.md
├── requirements.txt            # Python dependencies (apache-flink, requests, psycopg2)
├── Makefile                    # Convenience commands for build, deploy, job submission
├── config/
│   └── example.env             # Template environment file with all required variables
├── docker/
│   ├── Dockerfile              # Custom Flink image with Python 3.7, connectors, JDBC drivers
│   └── docker-compose.yml      # Flink JobManager + TaskManager service definitions
├── sql/
│   └── init.sql                # PostgreSQL DDL for all sink tables
├── src/
│   ├── __init__.py
│   ├── connectors/
│   │   ├── __init__.py
│   │   ├── kafka_source.py     # Kafka source table DDL (raw events + watermarked events)
│   │   └── postgres_sink.py    # PostgreSQL JDBC sink table DDL (events + aggregations)
│   ├── udfs/
│   │   ├── __init__.py
│   │   └── geolocation.py      # GetLocation UDF: IP → {country, state, city} via ip2location.io
│   └── jobs/
│       ├── __init__.py
│       ├── streaming_job.py    # Main pipeline: Kafka → enrich with geolocation → PostgreSQL
│       └── aggregation_job.py  # Windowed pipeline: 5-min tumbling window hit counts
└── scripts/
    ├── run_streaming_job.py    # CLI entry point for the streaming job
    └── run_aggregation_job.py  # CLI entry point for the aggregation job
```

**Why this structure?** This is a streaming ETL pipeline, so the code is organized by responsibility: `connectors/` handles source and sink definitions, `udfs/` contains Flink user-defined functions, `jobs/` holds the pipeline orchestration logic, and `docker/` isolates infrastructure configuration. This separation makes it easy to add new sources, sinks, or UDFs without modifying existing jobs.

---

## Configuration

All configuration is done through environment variables loaded from `config/flink-env.env`.

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `KAFKA_WEB_TRAFFIC_KEY` | SASL username for Kafka authentication | *(required)* |
| `KAFKA_WEB_TRAFFIC_SECRET` | SASL password for Kafka authentication | *(required)* |
| `IP_CODING_KEY` | ip2location.io API key for geolocation | *(required)* |
| `KAFKA_URL` | Kafka bootstrap servers | `pkc-rgm37.us-west-2.aws.confluent.cloud:9092` |
| `KAFKA_TOPIC` | Kafka topic to consume | `bootcamp-events-prod` |
| `KAFKA_GROUP` | Kafka consumer group ID | `web-events` |
| `POSTGRES_URL` | JDBC connection URL for PostgreSQL | `jdbc:postgresql://host.docker.internal:5432/postgres` |
| `POSTGRES_USER` | PostgreSQL username | `postgres` |
| `POSTGRES_PASSWORD` | PostgreSQL password | `postgres` |

> **Security note:** Never commit `config/flink-env.env` to version control. It is listed in `.gitignore`.

---

## Detailed Usage

### Step-by-Step Guide

#### Step 1: Configure credentials

```bash
cp config/example.env config/flink-env.env
```

Edit `config/flink-env.env` and fill in:
- `KAFKA_WEB_TRAFFIC_KEY` and `KAFKA_WEB_TRAFFIC_SECRET` — Confluent Cloud API credentials
- `IP_CODING_KEY` — free API key from [ip2location.io](https://www.ip2location.io/)
- Adjust `POSTGRES_*` settings if using an external PostgreSQL instance

#### Step 2: Build and deploy infrastructure

```bash
make up
```

This builds a custom Flink Docker image (Python 3.7 + Kafka/JDBC connectors) and starts:
- **JobManager** — Flink's coordinator, UI at [localhost:8081](http://localhost:8081/)
- **TaskManager** — 15 task slots, default parallelism 3

Wait for the TaskManager to register before proceeding (check Docker logs or Flink UI).

#### Step 3: Initialize sink tables

```bash
make init-db
```

Creates three PostgreSQL tables: `processed_events`, `processed_events_aggregated`, and `processed_events_aggregated_source`.

#### Step 4: Submit the streaming job

```bash
make job
```

This runs `src/jobs/streaming_job.py` on the Flink cluster. The job:
1. Creates a Kafka source table reading JSON web traffic events
2. Creates a PostgreSQL sink table
3. Registers the `get_location` UDF for IP enrichment
4. Executes `INSERT INTO processed_events SELECT ... get_location(ip) ... FROM events`
5. Runs continuously with checkpointing every 10 seconds

#### Step 5: Submit the aggregation job

```bash
make aggregation-job
```

This runs `src/jobs/aggregation_job.py` on the Flink cluster. The job:
1. Creates a watermarked Kafka source (15-second late event tolerance)
2. Applies 5-minute tumbling windows grouped by host → `processed_events_aggregated`
3. Applies 5-minute tumbling windows grouped by host + referrer → `processed_events_aggregated_source`
4. Runs with parallelism 3

#### Step 6: Verify and monitor

- **Flink UI**: [http://localhost:8081/#/job/running](http://localhost:8081/#/job/running)
- **Query results**:
  ```bash
  make psql
  # SELECT COUNT(*) FROM processed_events;
  # SELECT * FROM processed_events_aggregated ORDER BY event_hour DESC LIMIT 10;
  ```

### Stopping the cluster

```bash
make stop    # Stop services (preserves data)
make down    # Stop and remove containers
make clean   # Remove containers and dangling images
```

PostgreSQL data persists in a local `postgres-data/` directory across container restarts.

---

## Architecture

```
┌──────────────┐     ┌──────────────────────┐     ┌────────────┐
│  Kafka Topic │────▶│  Flink Streaming Job  │────▶│ PostgreSQL │
│  (web events)│     │  + GetLocation UDF    │     │ (enriched) │
└──────────────┘     └──────────────────────┘     └────────────┘
                              │
                              ▼
                     ┌──────────────────────┐     ┌────────────┐
                     │  Flink Aggregation   │────▶│ PostgreSQL │
                     │  (5-min tumble)      │     │ (agg hits) │
                     └──────────────────────┘     └────────────┘
```

---

## Development

### Running locally (without Docker)

Requires a local Flink runtime with PyFlink installed:

```bash
pip install -r requirements.txt
python scripts/run_streaming_job.py
```

### Code style

Python source follows standard formatting conventions. Type hints are used on all function signatures.

---

## References

- [DataExpert.io Data Engineer Handbook](https://github.com/DataExpert-io/data-engineer-handbook) — source repository (Week 4: Apache Flink Training)
- [Apache Flink Documentation](https://nightlies.apache.org/flink/flink-docs-release-1.16/)
- [Apache Flink Table API (Python)](https://nightlies.apache.org/flink/flink-docs-release-1.16/docs/dev/python/table_api_tutorial/)
- [Confluent Kafka Documentation](https://docs.confluent.io/platform/current/overview.html)
- [ip2location.io API](https://www.ip2location.io/ip2location-documentation)

---

## License

This project is for educational purposes as part of the DataExpert.io intermediate bootcamp curriculum.
