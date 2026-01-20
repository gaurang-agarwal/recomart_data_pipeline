from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import sys

sys.path.append("/opt/airflow")
from scripts.model_trainer import run_training_pipeline

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

EXPERIMENT_NAME = "Retail_Recommender_System"
MODEL_TRACKING_URL = "sqlite:////opt/airflow/data/model/mlflow.db"


def initialize_mlflow_backend():
    import mlflow

    mlflow.set_tracking_uri(MODEL_TRACKING_URL)
    mlflow.set_experiment(EXPERIMENT_NAME)


with DAG(
    tags=["recomart", "training"],
    dag_id="recomart_training_v1",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@weekly",
    catchup=False,
) as dag:

    train_model_task = PythonOperator(
        task_id="train_svd",
        python_callable=run_training_pipeline,
        op_kwargs={
            "db_path": "/opt/airflow/data/feature_store/feature_store.db",
            "execution_date": "{{ ds }}",
            "experiment_name": EXPERIMENT_NAME,
            "model_tracking_url": MODEL_TRACKING_URL,
            "output_pdf_path": "/opt/airflow/data/reports",
        },
    )
    init_mlflow_task = PythonOperator(
        task_id="initialize_mlflow_metadata", python_callable=initialize_mlflow_backend
    )

init_mlflow_task >> train_model_task
