from datetime import datetime, timezone
from pathlib import Path
import os

from airflow import DAG
from airflow.operators.python import PythonOperator


def verify_airflow_runtime():
    dags_dir = Path("/opt/airflow/dags")
    assert dags_dir.exists(), "DAG directory is not mounted"
    assert os.environ.get("AIRFLOW__CORE__EXECUTOR") == "LocalExecutor"
    print(f"AETHER Airflow smoke test passed at {datetime.now(timezone.utc).isoformat()}")


with DAG(
    dag_id="aether_day1_smoke_test",
    description="Day 1 infrastructure acceptance test for AETHER",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["aether", "day1", "smoke-test"],
) as dag:
    smoke_test = PythonOperator(
        task_id="verify_airflow_runtime",
        python_callable=verify_airflow_runtime,
    )
