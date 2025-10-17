# Airflow + Postgres ETL: openFDA Drug Adverse Events

This project spins up Apache Airflow and Postgres with Docker, then ingests the
openFDA Drug Adverse Events API, flattens nested JSON, aggregates daily counts,
and upserts into Postgres.

## Stack
- Apache Airflow (LocalExecutor)
- Postgres (metadata + analytics db)
- Python 3.11, pandas, requests

## Goals
1. Reproducible local orchestration with Docker Compose.
2. Persisted Postgres volume (analytics + airflow metadata).
3. ETL DAG: extract (openFDA) → transform → load (upsert).

## Project structure (planned)

