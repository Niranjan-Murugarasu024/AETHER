import json
import os
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


WORKER_API_URL = "http://spark-worker:8765"
JOB_NAME = "validate_connections"

POLL_INTERVAL_SECONDS = 5
JOB_TIMEOUT_SECONDS = 1900


def worker_request(path, method="GET", payload=None):
    token = os.environ.get("AETHER_WORKER_API_TOKEN")

    if not token:
        raise RuntimeError("Worker API token is not configured in Airflow.")

    body = None

    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }

    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"

    request = Request(
        f"{WORKER_API_URL}{path}",
        data=body,
        headers=headers,
        method=method,
    )

    try:
        with urlopen(request, timeout=30) as response:
            return json.loads(response.read().decode("utf-8"))

    except HTTPError as exc:
        response_body = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Worker API returned HTTP {exc.code}: {response_body}"
        ) from exc

    except URLError as exc:
        raise RuntimeError(
            f"Could not connect to AETHER worker: {exc.reason}"
        ) from exc


def run_worker_validation():
    print("Submitting Day 5 worker validation job.")

    submitted = worker_request(
        "/jobs",
        method="POST",
        payload={"job": JOB_NAME},
    )

    job_id = submitted["job_id"]
    print(f"Worker job ID: {job_id}")

    deadline = time.monotonic() + JOB_TIMEOUT_SECONDS

    while time.monotonic() < deadline:
        result = worker_request(f"/jobs/{job_id}")

        status = result["status"]
        print(f"Worker job status: {status}")

        if status == "SUCCEEDED":
            print("\n========== WORKER OUTPUT ==========")
            print(result.get("stdout", ""))

            if result.get("stderr"):
                print("\n========== WORKER WARNINGS ==========")
                print(result["stderr"])

            print("DAY 5 AIRFLOW-WORKER INTEGRATION: PASS")
            return

        if status == "FAILED":
            print(result.get("stdout", ""))
            print(result.get("stderr", ""))

            raise RuntimeError(
                f"Worker validation failed. Return code: "
                f"{result.get('return_code')}"
            )

        time.sleep(POLL_INTERVAL_SECONDS)

    raise TimeoutError(
        f"Worker job {job_id} exceeded the Airflow polling timeout."
    )


with DAG(
    dag_id="aether_day5_worker_validation",
    description="Airflow orchestration of read-only AETHER worker validation",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
    tags=["aether", "day5", "worker", "validation"],
) as dag:

    validate_worker = PythonOperator(
        task_id="run_worker_validation",
        python_callable=run_worker_validation,
        execution_timeout=__import__("datetime").timedelta(
            seconds=JOB_TIMEOUT_SECONDS + 120
        ),
    )