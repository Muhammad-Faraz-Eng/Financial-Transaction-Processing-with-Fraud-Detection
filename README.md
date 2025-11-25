# Financial Transaction Processing with Fraud Detection

Project Title: Financial Transaction Processing with Fraud Detection

Description: A practice-ready, modern data pipeline simulating messy financial transactions. Streaming events land in Postgres JSONB and are transformed through a Medallion architecture (RAW → BRONZE → SILVER → GOLD) using Kafka, Postgres, and dbt. Airflow has been removed from this setup to keep the footprint minimal.

Industrial-grade practice project for building a modern financial data pipeline. It simulates messy transactional events, ingests them into Postgres as JSONB, and transforms data through a Medallion architecture (RAW → BRONZE → SILVER → GOLD). The stack includes Kafka, Zookeeper, Postgres, Docker, and planned orchestration with Airflow and DBT.

## Highlights

- Synthetic streaming events with realistic messiness (NULLs, wrong types, inconsistent formats)
- RAW JSONB storage (`raw.events`) with schema initialization on container start
- BRONZE flattened relational tables with chain-style linking for complex joins
- Designed for practicing SQL joins, CTEs, window functions, views, procedures, and data quality
- Dockerized services for quick setup; Kafka UI for topic inspection

## Architecture Overview

- **Streaming**: Python Kafka producer generates events; consumer writes JSONB rows into Postgres `raw.events`
- **Medallion**:
  - RAW: unprocessed JSONB events
  - BRONZE: flattened tables (region, nation, customer, account, card, merchant, transaction, dispute, loan, fraud)
  - SILVER: cleaned, standardized, validated data (planned)
  - GOLD: aggregated, reporting-ready views and tables (planned)
- **Orchestration**: Airflow DAGs (planned) drive batch/stream transformations; DBT for BRONZE → SILVER → GOLD

## Repository Layout

```
financial-data-pipeline/
├── streaming/                 # Kafka producer & consumer
│   ├── producer/
│   └── consumer/
├── infrastructure/            # Docker Compose, Postgres init, Kafka/Zoo configs
│   ├── docker-compose.yml
│   └── postgres/init/         # schemas + tables created at startup
├── docs/                      # Architecture & project notes
├── batch/                     # Batch data generation (placeholders)
├── airflow/                   # Airflow (placeholders)
├── scripts/                   # Utility scripts
├── .env                       # Environment variables
└── README.md
```

## Prerequisites

- Docker Desktop with `docker compose`
- Optional: Python 3.10 if running producer/consumer locally

## Configuration

Create or edit the root `.env` with your settings. Example placeholders:

```
# Streaming
STREAM_INTERVAL=1
KAFKA_BOOTSTRAP_SERVERS=localhost:9093
KAFKA_TOPIC=transactions-raw
BATCH_SIZE=100

# Postgres
POSTGRES_HOST=localhost
POSTGRES_DB=finance
POSTGRES_USER=your_user
POSTGRES_PASSWORD=your_password
POSTGRES_PORT=5432
TARGET_TABLE=raw.events

# PgAdmin (optional if you add PgAdmin service)
PGADMIN_DEFAULT_EMAIL=admin@admin.com
PGADMIN_DEFAULT_PASSWORD=admin123
```

Note: Do not commit real credentials. Use local-only `.env` values.

Environment management:
- `.env` is excluded from version control via `.gitignore`
- Use `.env.example` as a template; copy to `.env` and fill local secrets

## Quick Start (Docker Compose)

1. From the `infrastructure` directory, start the stack:
   ```
   cd infrastructure
   docker compose up -d --build
   ```
2. Wait for health checks on Postgres, Zookeeper, and Kafka.
3. Inspect Kafka via UI:
   - Open `http://localhost:8085` (Kafka UI)
4. Monitor streaming services:
   ```
   docker logs -f producer
   docker logs -f consumer
   ```
5. Verify data landed in Postgres (example queries):
   ```sql
   -- count events
   SELECT COUNT(*) FROM raw.events;

   -- inspect latest raw JSON document
   SELECT event_type, data, ingestion_time
   FROM raw.events
   ORDER BY ingestion_time DESC
   LIMIT 5;
   ```

## Running Producer/Consumer Locally (Optional)

If not using Docker, install dependencies and set environment variables:

```
pip install kafka-python psycopg2-binary

# In one terminal (producer)
python streaming/producer/kafka_produce.py

# In another terminal (consumer)
python streaming/consumer/kafka_consumer.py
```

Ensure your `.env` (or shell env) provides `BATCH_SIZE`, `KAFKA_TOPIC`, `KAFKA_BOOTSTRAP_SERVERS`, `STREAM_INTERVAL`, and Postgres connection variables.

## Data Model

- RAW: `raw.events` (JSONB) seeded by streaming consumer
- BRONZE: flattened tables for chaining relationships and joins:
  - `bronze.region`, `bronze.nation`, `bronze.customer`, `bronze.account`, `bronze.card`,
    `bronze.merchant`, `bronze.transaction`, `bronze.dispute`, `bronze.loan`, `bronze.fraud`

Schemas and tables are created at Postgres container startup from `infrastructure/postgres/init/` SQL files.

## Common SQL Exercises

- Complex joins across intermediate tables (e.g., transaction → merchant → dispute)
- Window functions for ranking and aggregation
- JSONB extraction from `raw.events` into BRONZE
- Views over GOLD for BI consumption

Example window function:

```sql
SELECT merchant_id,
       DATE_TRUNC('day', event_timestamp) AS day,
       SUM(amount) AS total_amount,
       RANK() OVER (ORDER BY SUM(amount) DESC) AS merchant_rank
FROM bronze.transaction
GROUP BY merchant_id, DATE_TRUNC('day', event_timestamp);
```

## Troubleshooting

- Environment variable names must match application code. The streaming apps expect:
  - `BATCH_SIZE`, `KAFKA_TOPIC`, `KAFKA_BOOTSTRAP_SERVERS`, `STREAM_INTERVAL`
  - `POSTGRES_HOST`, `POSTGRES_DB`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_PORT`, `TARGET_TABLE`
- In Compose, ensure streaming services receive `.env` values. Add `env_file: ../.env` under `producer` and `consumer` or pass variables explicitly.
- Kafka listener: external clients use `localhost:9093` per Compose. Use `kafka:9092` from containers.
- Postgres extension `pgcrypto` is enabled to generate UUIDs for `raw.events`.

## Roadmap

- DBT models for transformations, tests, and marts
- Batch historical backfill via `batch/`

## License

MIT or project-specific; set as needed.
