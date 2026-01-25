import pandas as pd
import requests
import os
import shutil
import logging
from datetime import datetime
import sys
import numpy as np

sys.path.append("/opt/airflow")
from scripts.pathutil import get_target_dir, SOURCE_INPUT_BASE_PATH

logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(message)s")


def ingest_from_api(api_url, file_name, base_lake_path, execution_date, **kwargs):

    path = get_target_dir(f"{base_lake_path}/raw", "api", execution_date)

    os.makedirs(path, exist_ok=True)

    filename = os.path.join(path, f"{file_name}.csv")

    offset, limit = 0, 10000
    all_records = []

    try:
        while True:
            url = f"{api_url}?offset={offset}&limit={limit}"
            response = requests.get(url, timeout=10)
            response.raise_for_status()
            data = response.json().get("data", [])

            if not data:
                break
            all_records.extend(data)
            offset += limit
        df = clean_api_ingestion(all_records)
        logging.info("---------------------loaded cleaned data-----------------")
        df.to_csv(filename, index=False)
        logging.info(f"API data saved as csv: {filename}")
        return True
    except Exception as e:
        logging.error(f"API Ingestion Failed: {e}")
        raise


def clean_api_ingestion(raw_api_data):
    """
    Standardizes raw API responses before saving to the local lake.
    """
    df = pd.DataFrame(raw_api_data)

    df.columns = df.columns.str.strip().str.lower()

    if "categoryid" in df.columns:
        df["categoryid"] = (
            pd.to_numeric(df["categoryid"], errors="coerce").fillna(-1).astype(int)
        )

    for id_col in ["itemid", "visitorid", "transactionid"]:
        if id_col in df.columns:
            df[id_col] = df[id_col].astype(str).replace(["nan", "None"], "Unknown")

    return df


def ingest_local_file(file_name, base_lake_path, execution_date, **kwargs):
    source_path = f"{SOURCE_INPUT_BASE_PATH}/{file_name}"
    if not os.path.exists(source_path):
        logging.error(f"Source path not found: {SOURCE_INPUT_BASE_PATH}")
        raise FileNotFoundError(f"Path {SOURCE_INPUT_BASE_PATH} does not exist.")

    target_dir = get_target_dir(f"{base_lake_path}/raw", "batch", execution_date)
    os.makedirs(target_dir, exist_ok=True)

    target_path = os.path.join(target_dir, file_name)

    chunked_copy(source_path, target_path)
    logging.info(f"Moved file from {source_path} to {target_path}")


def chunked_copy(source_path, dest_path, buffer_size=16 * 1024 * 1024):  # 16MB chunks
    """Copies a large file in chunks to prevent I/O errors and memory spikes."""
    # Ensure destination directory exists
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)

    with open(source_path, "rb") as fsrc:
        with open(dest_path, "wb") as fdst:
            # copyfileobj handles the internal loop for you
            shutil.copyfileobj(fsrc, fdst, length=buffer_size)

    print(f"Successfully copied {os.path.basename(source_path)} in chunks.")
