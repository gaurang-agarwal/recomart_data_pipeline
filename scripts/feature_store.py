import os
import sqlite3
import logging
import calendar
import numpy as np
import pandas as pd
from typing import Tuple
import sys
sys.path.append('/opt/airflow')
from scripts.pathutil import get_target_dir,SOURCE_INPUT_BASE_PATH

# Standard logging configuration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

class FeatureStorePipeline:
    def __init__(self, db_path: str = "feature_store/feature_store.db"):
        self.db_path = db_path
        self.table_name = "user_item_features"
        # Ensure directory exists immediately
        os.makedirs(os.path.dirname(self.db_path), exist_ok=True)

    # ============================================================
    # HELPER & UTILITY METHODS
    # ============================================================

    def get_time_periods(self, hour: int) -> str:
        if 3 <= hour < 7: return 'Dawn'
        elif 7 <= hour < 12: return 'Morning'
        elif 12 <= hour < 16: return 'Afternoon'
        elif 16 <= hour < 22: return 'Evening'
        else: return 'Night'

    def add_time_features(self, df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        df["event_datetime"] = pd.to_datetime(df['timestamp'], unit='ms')
        df["day_of_week"] = df["event_datetime"].dt.weekday.apply(lambda x: calendar.day_name[x])
        df["hour"] = df["event_datetime"].dt.hour
        df["day"] = df["event_datetime"].dt.day
        df["month"] = df["event_datetime"].dt.month
        df["year"] = df["event_datetime"].dt.year
        df['minute'] = df['event_datetime'].dt.minute
        df['Day period'] = df['hour'].map(self.get_time_periods)
        return df

    # ============================================================
    # AGGREGATION LOGIC (Preserving your Notebook logic)
    # ============================================================

    def build_user_behavior(self, data: pd.DataFrame) -> pd.DataFrame:
        user_behavior = data.groupby('visitorid').agg({
            'itemid': 'count',
            'property': 'nunique',
            'parentid': 'nunique',
            'timestamp': ['min', 'max', 'mean']
        }).reset_index()

        user_behavior.columns = [
            'visitorid', 'item_count', 'property_count', 'category_count',
            'first_interaction', 'last_interaction', 'avg_interaction_time'
        ]
        user_behavior['time_on_platform'] = user_behavior['last_interaction'] - user_behavior['first_interaction']
        user_behavior['time_between_actions'] = user_behavior['time_on_platform'] / (user_behavior['item_count'] - 1)
        return user_behavior

    def build_item_popularity(self, data: pd.DataFrame) -> pd.DataFrame:
        item_popularity = data.groupby('itemid').agg({
            'visitorid': 'count',
            'event': [
                'nunique',
                lambda x: sum(x == 'view'),
                lambda x: sum(x == 'addtocart'),
                lambda x: sum(x == 'transaction')
            ]
        }).reset_index()

        item_popularity.columns = [
            'itemid', 'user_count', 'event_count', 'view_count', 'addtocart_count', 'transaction_count'
        ]
        item_popularity['conversion rate'] = item_popularity['transaction_count'] / item_popularity['addtocart_count']
        return item_popularity

    def build_user_item_interaction(self, data: pd.DataFrame) -> pd.DataFrame:
        user_item_interaction = data.groupby(['visitorid', 'itemid']).agg({
            'event': 'count',
            'timestamp': ['min', 'max']
        }).reset_index()

        user_item_interaction.columns = [
            'visitorid', 'itemid', 'interaction_count', 'first_interaction', 'last_interaction'
        ]
        user_item_interaction['time_between_interaction'] = user_item_interaction['last_interaction'] - user_item_interaction['first_interaction']
        return user_item_interaction

    # ============================================================
    # CORE PIPELINE EXECUTION
    # ============================================================

    def run(self, events_path: str, items_path: str, categories_path: str,execution_date: any) -> str:
        logging.info("Step 1: Reading input files")
        e_event = pd.read_csv(events_path)
        e_items = pd.read_csv(items_path)
        e_category = pd.read_csv(categories_path)

        logging.info("Step 2: Merging dataframes")
        # Reproducing: e_event -> e_items -> e_category
        merged_events = e_event.merge(e_items, on=['itemid', 'timestamp'], how='left') \
                               .merge(e_category, left_on='property', right_on='categoryid', how='left')

        # Timestamp conversion & time features
        e_event = self.add_time_features(e_event)
        
        data = merged_events.copy()
        if 'event_datetime_y' in data.columns:
            data = data.drop('event_datetime_y', axis=1)

        logging.info("Step 3: Sampling data (100,000 rows)")
        np.random.seed(1)
        sample_size = min(100000, len(data))
        rows_to_keep = np.random.choice(data.index, size=sample_size, replace=False)
        sample_data = data.loc[rows_to_keep]

        logging.info("Step 4: Computing feature groups")
        user_behavior = self.build_user_behavior(sample_data)
        item_popularity = self.build_item_popularity(sample_data)
        user_item_interaction = self.build_user_item_interaction(sample_data)

        logging.info("Step 5: Final feature merge")
        u_feat = user_behavior.drop(['first_interaction', 'last_interaction'], axis=1)
        i_feat = item_popularity.drop(['view_count', 'addtocart_count', 'transaction_count'], axis=1)
        inter_feat = user_item_interaction.drop(['first_interaction', 'last_interaction'], axis=1)

        features = inter_feat.merge(u_feat, on='visitorid').merge(i_feat, on='itemid')
        
        # NEW: Inject only execution_date for Step 8 Lineage
        features['execution_date'] = execution_date
        
        logging.info(f"Final feature shape with execution date: {features.shape}")

        logging.info(f"Step 6: Writing to SQLite at {self.db_path}")
        conn = sqlite3.connect(self.db_path)
        
        features.to_sql(self.table_name, conn, if_exists='append', index=False)
        conn.close()

        return 'success'

# ============================================================
# AIRFLOW ENTRY POINT
# ============================================================

def execute_feature_pipeline(base_path,execution_date,files,db_path, **kwargs):
    
    categories_path = f"{get_target_dir(base_path,"batch",execution_date)}/{files["category"]}"
    items_path = f"{get_target_dir(base_path,"batch",execution_date)}/{files["item"]}"
    events_path= f"{get_target_dir(base_path,"api",execution_date)}/{files["events"]}"

    pipeline = FeatureStorePipeline(db_path=f"{db_path}/feature_store/feature_store.db")
    return pipeline.run(events_path, items_path, categories_path,execution_date=execution_date)