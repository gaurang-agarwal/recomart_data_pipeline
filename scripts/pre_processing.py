import os
import logging
import numpy as np
import pandas as pd
from typing import Tuple
import sys
import shutil
import matplotlib.pyplot as plt
import seaborn as sns

sys.path.append("/opt/airflow")
from scripts.pathutil import get_target_dir, SOURCE_INPUT_BASE_PATH

# Standard logging configuration
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


def load_csv(path: str) -> pd.DataFrame:
    if not os.path.exists(path):
        raise FileNotFoundError(f"{path} file not found at: {path}")

    logging.info("Loading %s", path)
    df = pd.read_csv(path)
    logging.info("%s loaded | shape=%s", path, df.shape)
    return df


def transform_events_df(
    df_events: pd.DataFrame, output_dir: str, base_filename: str = "events"
):
    """
    Final transformation function for event data.

    Transformations applied:
    1. Encode event column:
        view -> 1
        addtocart -> 2
        transaction -> 3

    2. Normalize timestamp using Min-Max scaling

    3. Populate transactionid for non-transaction events:
        view / addtocart -> 'NO_TRANSACTION'
        transaction with null -> 'UNKNOWN_TRANSACTION'
    """

    df = df_events.copy()

    logging.info("# 1. Encode categorical attribute: event")
    event_mapping = {
        "view": 1,
        "addtocart": 2,
        "transaction": 3,
    }

    df["event_encoded"] = df["event"].map(event_mapping)

    if df["event_encoded"].isnull().any():
        unknown = df[df["event_encoded"].isnull()]["event"].unique()
        raise ValueError(f"Unknown event types found: {unknown}")

    logging.info("# 2. Normalize timestamp")
    if "timestamp" in df.columns:
        ts_min = df["timestamp"].min()
        ts_max = df["timestamp"].max()

        if ts_min != ts_max:
            df["timestamp_normalized"] = (df["timestamp"] - ts_min) / (ts_max - ts_min)
        else:
            df["timestamp_normalized"] = 0.0

    logging.info("# 3. Handle transactionid for non-transaction events")
    if "transactionid" in df.columns:
        df["transactionid_transformed"] = df["transactionid"]

        # view / addtocart -> no transaction
        df.loc[df["event"].isin(["view", "addtocart"]), "transactionid_transformed"] = (
            "NO_TRANSACTION"
        )

        # transaction event but missing id
        df.loc[
            (df["event"] == "transaction") & (df["transactionid_transformed"].isnull()),
            "transactionid_transformed",
        ] = "UNKNOWN_TRANSACTION"

    logging.info("# 4. Write transformed file")
    os.makedirs(output_dir, exist_ok=True)

    output_file = os.path.join(output_dir, f"{base_filename}.csv")

    df.to_csv(output_file, index=False)

    return output_file, df


def build_interaction_matrix_and_analyze_sparsity(
    df_events: pd.DataFrame,
    output_path: str,
    generate_heatmap: bool = True,
    sample_size: int = 50,
):
    """
    Builds a user-item interaction matrix and analyzes sparsity patterns.

    Assignment-aligned objectives:
    1. Convert raw interaction logs into a structured user-item matrix
    2. Handle missing user-item interactions by assigning zero values
    3. Quantify sparsity of the interaction space
    4. Visualize sparsity patterns (optional heatmap)

    Interaction strength mapping:
        view        -> 1
        addtocart  -> 2
        transaction-> 3
    """
    logging.info(
        "---------Building user interation matrix and analyze sparsity-------------"
    )
    os.makedirs(output_path, exist_ok=True)

    df = df_events.sample(frac=0.0001, random_state=42)

    logging.info("# Step 1: Encode interaction strength")
    interaction_weight = {
        "view": 1,
        "addtocart": 2,
        "transaction": 3,
    }

    df["interaction_score"] = df["event"].map(interaction_weight)

    if df["interaction_score"].isnull().any():
        unknown_events = df[df["interaction_score"].isnull()]["event"].unique()
        raise ValueError(f"Unknown event types found: {unknown_events}")

    logging.info("# Step 2: Aggregate interactions at user-item level")
    user_item_agg = (
        df.groupby(["visitorid", "itemid"])["interaction_score"].sum().reset_index()
    )

    logging.info("# Step 3: Create user-item interaction matrix")
    # Missing interactions appear as NaN initially
    interaction_matrix = user_item_agg.pivot(
        index="visitorid",
        columns="itemid",
        values="interaction_score",
    )

    logging.info("# Step 4: Handle missing user-item interactions")
    # Explicitly represent them as 0
    interaction_matrix = interaction_matrix.fillna(0)

    logging.info("# Step 5: Sparsity calculation")
    total_possible_interactions = (
        interaction_matrix.shape[0] * interaction_matrix.shape[1]
    )

    non_zero_interactions = (interaction_matrix > 0).sum().sum()

    sparsity = 1 - (non_zero_interactions / total_possible_interactions)

    sparsity_metrics = {
        "num_users": interaction_matrix.shape[0],
        "num_items": interaction_matrix.shape[1],
        "total_possible_interactions": int(total_possible_interactions),
        "observed_interactions": int(non_zero_interactions),
        "sparsity": round(sparsity, 4),
        "density": round(1 - sparsity, 4),
    }

    # Save sparsity metrics
    with open(f"{output_path}/sparsity_metrics.txt", "w") as f:
        for k, v in sparsity_metrics.items():
            f.write(f"{k}: {v}\n")

    logging.info("# Step 6: Optional sparsity heatmap (sampled for readability)")
    if generate_heatmap:
        sample_users = interaction_matrix.index[:sample_size]
        sample_items = interaction_matrix.columns[:sample_size]

        sample_matrix = interaction_matrix.loc[sample_users, sample_items]

        plt.figure(figsize=(10, 8))
        sns.heatmap(sample_matrix > 0, cbar=False)
        plt.title("User–Item Interaction Sparsity Pattern (Sample)")
        plt.xlabel("Items")
        plt.ylabel("Users")
        plt.tight_layout()
        plt.savefig(f"{output_path}/sparsity_heatmap.png")
        plt.close()

    logging.info("# Step 7: Save interaction matrix as prepared dataset")
    interaction_matrix.to_csv(f"{output_path}/user_item_interaction_matrix.csv")

    return {
        "interaction_matrix": interaction_matrix,
        "sparsity_metrics": sparsity_metrics,
    }


def copy_files_to_cleaned(
    source_path, base_pre_processing_path, execution_date, file_name
):
    if not os.path.exists(source_path):
        logging.error(f"Source path not found: {source_path}")
        raise FileNotFoundError(f"Path {source_path} does not exist.")

    target_dir = get_target_dir(base_pre_processing_path, "batch", execution_date)
    os.makedirs(target_dir, exist_ok=True)
    target_path = os.path.join(target_dir, file_name)
    chunked_copy(source_path, target_path)


def chunked_copy(source_path, dest_path, buffer_size=16 * 1024 * 1024):  # 16MB chunks
    # Ensure destination directory exists
    os.makedirs(os.path.dirname(dest_path), exist_ok=True)

    with open(source_path, "rb") as fsrc:
        with open(dest_path, "wb") as fdst:
            shutil.copyfileobj(fsrc, fdst, length=buffer_size)


def cleaning_and_preprocessing(base_path, execution_date, files, **kwargs):

    base_pre_processing_path = f"{base_path}/cleaned"

    categories_path = f"{get_target_dir(f"{base_path}/raw","batch",execution_date)}/{files["category"]}"
    copy_files_to_cleaned(
        categories_path, base_pre_processing_path, execution_date, files["category"]
    )

    items_path = (
        f"{get_target_dir(f"{base_path}/raw","batch",execution_date)}/{files["item"]}"
    )
    copy_files_to_cleaned(
        items_path, base_pre_processing_path, execution_date, files["item"]
    )

    events_path = (
        f"{get_target_dir(f"{base_path}/raw","api",execution_date)}/{files["events"]}"
    )
    df_events = load_csv(events_path)

    transform_events_df(
        df_events,
        get_target_dir(base_pre_processing_path, "api", execution_date),
        "events",
    )

    build_interaction_matrix_and_analyze_sparsity(
        df_events=df_events,
        output_path=get_target_dir(base_pre_processing_path, "api", execution_date),
        generate_heatmap=True,
        sample_size=50,  # heatmap size
    )
