from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator


def infrastructure_check():
    print("RMA infrastructure smoke test started.")
    print("Airflow scheduler is operational.")
    print("Python task execution is successful.")
    print("RMA smoke test completed successfully.")


with DAG(
    dag_id="rma_smoke_test",
    description="Initial RMA infrastructure smoke test",
    start_date=datetime(2026, 11, 17),
    schedule=None,
    catchup=False,
    tags=["RMA", "smoke-test"],
) as dag:

    infrastructure_check_task = PythonOperator(
        task_id="infrastructure_check",
        python_callable=infrastructure_check,
    )
