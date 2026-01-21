from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import sys

sys.path.append("/opt/airflow")
from scripts.ingestor import ingest_from_api, ingest_local_file
from scripts.validator import run_data_quality_validations
from scripts.feature_store import execute_feature_pipeline
from scripts.eda_generator import perform_eda
from scripts.dvc_data_versioning import track_ingestion_stage, track_feature_engineering_stage

BASE_LAKE_DIR = "/opt/airflow/data/local-lake"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    tags=["recomart", "ingestion"],
    dag_id="recomart_ingestion_v1",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
) as dag:

    task_categories = PythonOperator(
        task_id="ingest_categories",
        python_callable=ingest_local_file,
        op_kwargs={
            "file_name": "category_tree.csv",
            "base_lake_path": BASE_LAKE_DIR,
            "execution_date": "{{ ds }}",
        },
    )

    task_item_properties = PythonOperator(
        task_id="ingest_items",
        python_callable=ingest_local_file,
        op_kwargs={
            "file_name": "item_properties.csv",
            "base_lake_path": BASE_LAKE_DIR,
            "execution_date": "{{ ds }}",
        },
    )

    task_events = PythonOperator(
        task_id="ingest_events",
        python_callable=ingest_from_api,
        op_kwargs={
            "api_url": "http://host.docker.internal:8001/events",
            "file_name": "events",
            "base_lake_path": BASE_LAKE_DIR,
            "execution_date": "{{ ds }}",
        },
    )

    dq_task = PythonOperator(
        task_id="run_dq_validations",
        python_callable=run_data_quality_validations,
        op_kwargs={
            "base_path": BASE_LAKE_DIR,
            "files": {
                "category": "category_tree.csv",
                "item": "item_properties.csv",
                "events": "events.csv",
            },
            "execution_date": "{{ ds }}",
            "output_pdf_path": "/opt/airflow/data/reports",
            "fail_on_error": False,
            "airflow_run_id": "{{ run_id }}",
            "environment": "dev",
        },
    )

    eda_task = PythonOperator(
        task_id="run_eda",
        python_callable=perform_eda,
        op_kwargs={
            "base_path": BASE_LAKE_DIR,
            "input_file": "events.csv",
            "execution_date": "{{ ds }}",
            "output_dir": "/opt/airflow/data/reports",
        },
    )

    compute_features = PythonOperator(
        task_id="compute_and_store_features",
        python_callable=execute_feature_pipeline,
        op_kwargs={
            "execution_date": "{{ ds }}",
            "base_path": BASE_LAKE_DIR,
            "files": {
                "category": "category_tree.csv",
                "item": "item_properties.csv",
                "events": "events.csv",
            },
            "db_path": "/opt/airflow/data",
        },
    )

    # DVC Data Versioning Tasks
    track_ingestion_task = PythonOperator(
        task_id="track_data_ingestion",
        python_callable=track_ingestion_stage,
        op_kwargs={
            "execution_date": "{{ ds }}",
            "base_path": BASE_LAKE_DIR,
            "files": {
                "category": "category_tree.csv",
                "item": "item_properties.csv",
                "events": "events.csv",
            },
        },
    )

    track_features_task = PythonOperator(
        task_id="track_feature_engineering",
        python_callable=track_feature_engineering_stage,
        op_kwargs={
            "execution_date": "{{ ds }}",
            "db_path": "/opt/airflow/data/feature_store",
        },
    )


from airflow.operators.empty import EmptyOperator

start_node = EmptyOperator(task_id="start_pipeline")

# Updated pipeline with DVC tracking
(
    start_node
    >> [task_categories, task_item_properties]
    >> task_events
    >> track_ingestion_task
    >> dq_task
    >> eda_task
    >> compute_features
    >> track_features_task
)
