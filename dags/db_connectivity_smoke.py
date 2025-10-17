from __future__ import annotations
import os
from datetime import datetime
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook

CONN_ID = "analytics_db"
TARGET_TABLE = os.getenv("PG_TARGET_TABLE", "public.db_smoke_events")

@dag(
    dag_id="db_connectivity_smoke",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["smoke", "postgres"],
)
def pipeline():
    @task
    def create_table():
        sql = f"""
        CREATE TABLE IF NOT EXISTS {TARGET_TABLE} (
          id BIGSERIAL PRIMARY KEY,
          created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
          note TEXT
        );
        """
        PostgresHook(postgres_conn_id=CONN_ID).run(sql)

    @task
    def insert_row():
        PostgresHook(postgres_conn_id=CONN_ID).run(
            f"INSERT INTO {TARGET_TABLE}(note) VALUES ('ping DB from airflow at ' || now()::text);"
        )

    @task
    def count_rows() -> int:
        (count,) = PostgresHook(postgres_conn_id=CONN_ID).get_first(
            f"SELECT COUNT(*) FROM {TARGET_TABLE};"
        )
        print(f"Row count in {TARGET_TABLE}: {count}")
        return int(count)

    create_table() >> insert_row() >> count_rows()

pipeline()
