from datetime import datetime
from airflow.sdk import dag, task 

@dag(
    dag_id="check_airflow",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["smoke"],
)
def pipeline():
    @task
    def ping():
        print("Airflow is alive !")
    ping()

pipeline()
