import os

SOURCE_INPUT_BASE_PATH = '/opt/airflow/data/input/raw'

def get_target_dir(base_path,source,execution_date):
    return os.path.join(base_path, source, f"ingest_date={execution_date}")