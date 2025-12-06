from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

RETRAIN_SCRIPT = "/opt/airflow/projects/vehicle_counting/retrain.py"

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 0,
}

with DAG(
    dag_id="vehicle_counting_retraining",
    default_args=default_args,
    description="Retrain YOLO model for vehicle counting and update if improved",
    schedule_interval="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
) as dag:

    run_retrain = BashOperator(
        task_id="run_retrain_script",
        bash_command=f"python3 {RETRAIN_SCRIPT}",
    )

    run_retrain
