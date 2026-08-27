from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.request
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator


DATABRICKS_HOST = os.environ["DATABRICKS_HOST"].rstrip("/")
DATABRICKS_TOKEN = os.environ["DATABRICKS_TOKEN"]
DATABRICKS_JOB_ID = int(os.environ["DATABRICKS_JOB_ID"])


def databricks_request(path: str, payload: dict | None = None) -> dict:
    url = f"{DATABRICKS_HOST}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None

    request = urllib.request.Request(
        url,
        data=data,
        headers={
            "Authorization": f"Bearer {DATABRICKS_TOKEN}",
            "Content-Type": "application/json",
        },
        method="POST" if payload is not None else "GET",
    )

    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        body = error.read().decode("utf-8")
        raise RuntimeError(f"Databricks API error: {error.code} {body}") from error


def trigger_databricks_job(**context) -> int:
    response = databricks_request(
        "/api/2.1/jobs/run-now",
        {"job_id": DATABRICKS_JOB_ID},
    )

    run_id = response["run_id"]
    print(f"Triggered Databricks job_id={DATABRICKS_JOB_ID}, run_id={run_id}")

    context["ti"].xcom_push(key="databricks_run_id", value=run_id)
    return run_id


def wait_for_databricks_run(**context) -> None:
    run_id = context["ti"].xcom_pull(
        task_ids="trigger_databricks_job",
        key="databricks_run_id",
    )

    if not run_id:
        raise RuntimeError("Missing Databricks run_id from trigger task")

    while True:
        response = databricks_request(f"/api/2.1/jobs/runs/get?run_id={run_id}")
        state = response["state"]
        life_cycle_state = state.get("life_cycle_state")
        result_state = state.get("result_state")
        state_message = state.get("state_message", "")

        print(
            f"Databricks run_id={run_id} "
            f"life_cycle_state={life_cycle_state} "
            f"result_state={result_state} "
            f"message={state_message}"
        )

        if life_cycle_state == "TERMINATED":
            if result_state == "SUCCESS":
                print(f"Databricks run_id={run_id} completed successfully")
                return

            raise RuntimeError(
                f"Databricks run failed: run_id={run_id}, "
                f"result_state={result_state}, message={state_message}"
            )

        if life_cycle_state in {"INTERNAL_ERROR", "SKIPPED"}:
            raise RuntimeError(
                f"Databricks run stopped unexpectedly: run_id={run_id}, "
                f"life_cycle_state={life_cycle_state}, message={state_message}"
            )

        time.sleep(30)


with DAG(
    dag_id="crypto_databricks_medallion_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["crypto", "databricks", "medallion"],
) as dag:
    trigger_job = PythonOperator(
        task_id="trigger_databricks_job",
        python_callable=trigger_databricks_job,
    )

    wait_for_job = PythonOperator(
        task_id="wait_for_databricks_job",
        python_callable=wait_for_databricks_run,
    )

    dbt_run = BashOperator(
        task_id="dbt_run",
        bash_command=(
            "dbt run "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /opt/airflow/dbt"
        ),
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command=(
            "dbt test "
            "--project-dir /opt/airflow/dbt "
            "--profiles-dir /opt/airflow/dbt"
        ),
    )

    trigger_job >> wait_for_job >> dbt_run >> dbt_test
