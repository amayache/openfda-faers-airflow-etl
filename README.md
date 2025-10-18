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

## Getting started (high level)
- Step 1: Repo scaffolding (this commit)
- Step 2: Docker Compose + env example
- Step 3: Minimal DAG to prove Airflow boots
- Step 4: Implement openFDA ETL
- Step 5: Tests, docs, hardening


## What it does
- Pulls `drug/event` records for a date window: `receivedate:[YYYYMMDD TO YYYYMMDD]`
- Flattens JSON → 3 CSVs (reports, reactions, drugs)
- Bulk loads to temp tables and upserts into public tables
- Advances a watermark (`openfda_watermarks`) for the next run
- Retries/backoff on HTTP 429/5xx; polite paging; small configurable windows


## Stack
- Apache Airflow (DAG in `dags/openfda_etl.py`)
- Postgres 16 (schema created by SQL in `postgres/initdb`)
- Python: `requests`, `pandas`, Airflow Postgres provider


## Instructions 

1. First Start DB 
```
docker compose up -d postgres
```
2.  Init Airflow
```
docker compose up -d airflow-init
```
3.  up services

```
docker compose up -d airflow-scheduler airflow-webserver
```

4.  Get Airflow Auth credentials

```
docker compose logs airflow-webserver
```

5.  Trigger the dags reserialisation

```
docker compose exec -it airflow-scheduler airflow dags reserialize
```

6. Enable the DAG in airflow UI & You're good to go


<img width="936" height="451" alt="image" src="image.png" />


7. Tweak if needed

```
OPENFDA_BASE_URL=https://api.fda.gov/drug/event.json
OPENFDA_API_KEY=   # optional but recommended
OPENFDA_PAGE_SIZE=100
OPENFDA_MAX_PAGES=1
OPENFDA_START_DATE=20150102
OPENFDA_WINDOW_DAYS=1
OPENFDA_TASK_RETRIES=2
OPENFDA_TASK_RETRY_DELAY_SEC=30
OPENFDA_HTTP_TIMEOUT_SEC=30

```