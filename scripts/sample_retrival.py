import sys

sys.path.append("/opt/airflow")
from scripts.feature_store_manager import FeatureStoreManager

import logging

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


def retrive_feature_store_retrival(base_path: str, execution_date: any):
    fs_manager = FeatureStoreManager(
        db_path=f"{base_path}/feature_store/feature_store.db"
    )
    sample_features_df = fs_manager.get_sample_feature_data(execution_date)
    logging.info("------------- Sample Data Result -------------")
    logging.info("\n" + sample_features_df.head(10).to_string(index=False))
