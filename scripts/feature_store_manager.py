import sqlite3
import pandas as pd
import json
import logging
import os
import yaml
from datetime import datetime, timezone
from pathlib import Path

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


class FeatureStoreManager:
    def __init__(
        self,
        db_path="data/feature_store/feature_store.db",
        registry_path="data/feature_store/metadata_registry.json",
    ):
        self.db_path = db_path
        self.table_name = "user_item_features"
        self.registry_path = registry_path
        # Ensure the feature store directory exists
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)

    def get_features_for_training(self, reference_date: str) -> pd.DataFrame:
        """
        Retrieves the latest available feature version relative to the reference_date.
        """
        conn = sqlite3.connect(self.db_path)
        try:
            # 1. Find the most recent ingestion date <= the requested run date
            version_query = f"""
                SELECT MAX(execution_date) FROM {self.table_name} 
                WHERE execution_date <= ?
            """
            cursor = conn.cursor()
            cursor.execute(version_query, (reference_date,))
            latest_version = cursor.fetchone()[0]

            if not latest_version:
                raise ValueError(
                    f"No data found in feature store on or before {reference_date}"
                )

            # 2. Retrieve that specific snapshot
            data_query = f"SELECT * FROM {self.table_name} WHERE execution_date = ?"
            df = pd.read_sql(data_query, conn, params=(latest_version,))

            logging.info(
                f"Training on version: {latest_version} (Run Date: {reference_date})"
            )

            df.attrs["data_version"] = latest_version
            return df
        finally:
            conn.close()

    def get_sample_feature_data(
        self, reference_date: str, limit: int = 10
    ) -> pd.DataFrame:
        """
        Retrieves a small sample of feature data from the feature store
        for demonstration purposes (training or inference).

        Uses execution_date-based versioning to ensure point-in-time correctness.
        """
        conn = sqlite3.connect(self.db_path)
        try:
            # 1. Resolve the correct feature version
            version_query = """
                SELECT MAX(execution_date)
                FROM user_item_features
                WHERE execution_date <= ?
            """
            cursor = conn.cursor()
            cursor.execute(version_query, (reference_date,))
            latest_version = cursor.fetchone()[0]

            if not latest_version:
                raise ValueError(
                    f"No feature version available on or before {reference_date}"
                )

            # 2. Retrieve a limited sample
            data_query = """
                SELECT *
                FROM user_item_features
                WHERE execution_date = ?
                LIMIT ?
            """
            logging.info("-------------Sample Data Retrival---------------------")
            logging.info(
                f"Executing query: {data_query} with params: {(latest_version, limit)}"
            )

            df = pd.read_sql(
                data_query,
                conn,
                params=(latest_version, limit),
            )

            # Attach version metadata for traceability
            df.attrs["data_version"] = latest_version

            return df

        finally:
            conn.close()

    def register_metadata(self, execution_date) -> None:
        """
        DELIVERABLE (Step 8): Documentation of applied transformations.

        Creates a JSON registry that logs:
        - where the data came from (lineage),
        - how features were computed (transformations_applied),
        - and what each feature in the SQLite feature store means.

        Note:
        - execution_date is used as the data version key in the DB.
        - Final feature table is 'user_item_features' in a SQLite DB.
        """

        # Normalise execution_date to 'YYYY-MM-DD' string
        if not isinstance(execution_date, str):
            execution_date_str = execution_date.strftime("%Y-%m-%d")
        else:
            execution_date_str = execution_date

        feature_specs = {
            "visitorid": {
                "dtype": "int",
                "level": "user",
                "description": "Unique identifier of the visitor/user.",
                "transformation": "Directly propagated from raw interaction logs.",
            },
            "itemid": {
                "dtype": "int",
                "level": "item",
                "description": "Unique identifier of the item/product.",
                "transformation": "Directly propagated from raw interaction logs.",
            },
            "interaction_count": {
                "dtype": "int",
                "level": "user-item",
                "description": "Total number of interaction events between a visitor and an item in the sampled data.",
                "transformation": "Grouped by (visitorid, itemid) and computed as count(event).",
            },
            "time_between_interaction": {
                "dtype": "float",
                "level": "user-item",
                "description": "Time span between the first and last interaction (in milliseconds) for a visitor-item pair.",
                "transformation": "For each (visitorid, itemid): max(timestamp) - min(timestamp).",
            },
            "item_count": {
                "dtype": "int",
                "level": "user",
                "description": "Total number of interaction events generated by a visitor (not distinct items).",
                "transformation": "For each visitorid: count(itemid) over all events.",
            },
            "property_count": {
                "dtype": "int",
                "level": "user",
                "description": "Number of distinct item property values seen by the visitor.",
                "transformation": "For each visitorid: nunique(property) over all events.",
            },
            "category_count": {
                "dtype": "int",
                "level": "user",
                "description": "Number of distinct parent categories viewed by the visitor.",
                "transformation": "For each visitorid: nunique(parentid) over all events.",
            },
            "avg_interaction_time": {
                "dtype": "float",
                "level": "user",
                "description": "Average timestamp (in milliseconds) of the visitor's interactions.",
                "transformation": "For each visitorid: mean(timestamp). Note: this is a mean of timestamps, not a duration.",
            },
            "time_on_platform": {
                "dtype": "float",
                "level": "user",
                "description": "Total active time span (in milliseconds) for the visitor in the sampled data.",
                "transformation": "For each visitorid: max(timestamp) - min(timestamp).",
            },
            "time_between_actions": {
                "dtype": "float",
                "level": "user",
                "description": "Average time (in milliseconds) between consecutive actions of a visitor.",
                "transformation": (
                    "For each visitorid: time_on_platform / (item_count - 1). "
                    "Assumes events are roughly evenly spaced."
                ),
            },
            "user_count": {
                "dtype": "int",
                "level": "item",
                "description": "Total number of interaction events recorded for the item (count of visitorid rows).",
                "transformation": "For each itemid: count(visitorid) over all events.",
            },
            "event_count": {
                "dtype": "int",
                "level": "item",
                "description": "Number of distinct event types observed for the item (e.g. view, addtocart, transaction).",
                "transformation": "For each itemid: nunique(event).",
            },
            "conversion rate": {
                "dtype": "float",
                "level": "item",
                "description": "Item-level conversion rate from add-to-cart events to transactions.",
                "transformation": (
                    "For each itemid: transaction_count / addtocart_count, where "
                    "transaction_count = sum(event == 'transaction') and "
                    "addtocart_count = sum(event == 'addtocart')."
                ),
            },
            "execution_date": {
                "dtype": "string",
                "level": "technical",
                "description": "Execution date of the pipeline; acts as the version key for all feature rows.",
                "transformation": "Injected as a constant column for all rows in this run.",
            },
        }

        # ==============================
        # High-level metadata
        # ==============================
        metadata = {
            "feature_store_name": "recomart_feature_store",
            "table_name": "user_item_features",
            "execution_date": execution_date_str,
            "last_updated": datetime.now(timezone.utc).isoformat(),
            "versioning": {
                "strategy": "execution_date",
                "field_name": "execution_date",
                "description": (
                    "Each run appends rows to the user_item_features table with an "
                    "execution_date column. This column is used to distinguish and "
                    "retrieve specific feature versions."
                ),
            },
            "lineage": {
                "source": "Local Data Lake (Retail Logs)",
                "transformation_script": "feature_store.py",
                "storage_type": "SQLite (append-only)",
            },
            "transformations_applied": [
                "Read events, items, and category CSVs from the local data lake.",
                "Joined events with item metadata on (itemid, timestamp) using a left join.",
                "Joined the result with category metadata on property = categoryid using a left join.",
                "Randomly sampled up to 100,000 rows from the merged dataset for feature computation.",
                "Computed user-level aggregates (item_count, property_count, category_count, "
                "avg_interaction_time, time_on_platform, time_between_actions).",
                "Computed item-level aggregates (user_count, event_count, view/addtocart/transaction counts, conversion rate).",
                "Computed user-item-level aggregates (interaction_count, time_between_interaction).",
                "Merged user, item, and user-item feature groups into a single user_item_features table.",
                "Appended features to the SQLite feature store with an execution_date column for versioning.",
            ],
            "features": feature_specs,
            "features_documented": list(feature_specs.keys()),
        }

        registry_dir = Path(self.registry_path).parent
        registry_dir.mkdir(parents=True, exist_ok=True)

        # Write to JSON registry
        with open(self.registry_path, "w", encoding="utf-8") as f:
            json.dump(metadata, f, indent=4)

        logging.info(
            "Step 8: Metadata registry updated for execution_date=%s",
            execution_date_str,
        )


if __name__ == "__main__":
    manager = FeatureStoreManager()

    # 1. Load the dynamic date from params.yaml
    try:
        with open("params.yaml", "r") as f:
            params = yaml.safe_load(f)
        current_date = params["ingest"]["date"]
    except (FileNotFoundError, KeyError):
        current_date = datetime.now().strftime("%Y-%m-%d")
        logging.warning(f"params.yaml not found. Defaulting to {current_date}")

    # 2. Update Metadata for this specific run
    manager.register_metadata(execution_date=current_date)
