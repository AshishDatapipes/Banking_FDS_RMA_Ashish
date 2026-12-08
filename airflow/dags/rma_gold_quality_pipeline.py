#!/usr/bin/env python3

import subprocess
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator


# --------------------------------------------------
# Configuration
# --------------------------------------------------

PROJECT_DIR = Path("/opt/airflow")

SQL_SUBMISSION_SCRIPT = (
    PROJECT_DIR / "scripts/flink/submit_sql.py"
)

QUALITY_SQL_DIR = PROJECT_DIR / "sql/quality"

DEFAULT_ARGS = {
    "owner": "rma",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


# --------------------------------------------------
# Quality execution
# --------------------------------------------------

def run_quality_check(sql_filename: str) -> None:

    sql_file = QUALITY_SQL_DIR / sql_filename

    if not SQL_SUBMISSION_SCRIPT.is_file():
        raise AirflowException(
            f"SQL submission utility not found: "
            f"{SQL_SUBMISSION_SCRIPT}"
        )

    if not sql_file.is_file():
        raise AirflowException(
            f"Quality SQL file not found: {sql_file}"
        )

    command = [
        sys.executable,
        str(SQL_SUBMISSION_SCRIPT),
        str(sql_file),
    ]

    print(f"Starting quality check: {sql_filename}")

    try:
        result = subprocess.run(
            command,
            cwd=str(PROJECT_DIR),
            capture_output=True,
            text=True,
            timeout=1200,
        )

    except subprocess.TimeoutExpired:
        raise AirflowException(
            f"Quality check timed out: {sql_filename}"
        )

    if result.stdout:
        print(result.stdout)

    if result.stderr:
        print("STDERR:")
        print(result.stderr)

    if result.returncode != 0:
        raise AirflowException(
            f"Gold quality validation failed: {sql_filename}"
        )

    print(f"PASSED: {sql_filename}")


def final_quality_gate() -> None:
    print("=" * 60)
    print("RMA GOLD QUALITY PIPELINE")
    print("FINAL QUALITY GATE: PASSED")
    print("All three validation tasks completed successfully.")
    print("=" * 60)


# --------------------------------------------------
# DAG definition
# --------------------------------------------------

with DAG(
    dag_id="rma_gold_quality_pipeline",
    description=(
        "Sequential validation of RMA Gold layer "
        "reconciliation, coverage and missing accounts."
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 12, 7),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["RMA", "Gold", "Data-Quality"],
) as dag:

    start = EmptyOperator(
        task_id="start",
    )

    gold_reconciliation = PythonOperator(
        task_id="gold_reconciliation",
        python_callable=run_quality_check,
        op_kwargs={
            "sql_filename": "01_gold_reconciliation.sql"
        },
    )

    gold_account_coverage = PythonOperator(
        task_id="gold_account_coverage",
        python_callable=run_quality_check,
        op_kwargs={
            "sql_filename": "02_gold_account_coverage.sql"
        },
    )

    missing_account_validation = PythonOperator(
        task_id="missing_account_validation",
        python_callable=run_quality_check,
        op_kwargs={
            "sql_filename": "03_identify_missing_accounts.sql"
        },
    )

    final_gate = PythonOperator(
        task_id="final_quality_gate",
        python_callable=final_quality_gate,
    )

    end = EmptyOperator(
        task_id="end",
    )

    (
        start
        >> gold_reconciliation
        >> gold_account_coverage
        >> missing_account_validation
        >> final_gate
        >> end
    )
