import pandas as pd
import numpy as np
import os
import mlflow
import mlflow.sklearn
from typing import Tuple
import logging

# Surprise & Sklearn
from surprise import SVD, Dataset, Reader, accuracy
from surprise.model_selection import GridSearchCV
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import MinMaxScaler
from sklearn.metrics import mean_absolute_error, mean_squared_error

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.platypus import SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle
from reportlab.lib.styles import getSampleStyleSheet
from collections import defaultdict

import sys

sys.path.append("/opt/airflow")
from scripts.feature_store_manager import FeatureStoreManager

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)


def generate_training_report(output_path, metadata, metrics):
    """Generates a PDF summary of the training run."""
    os.makedirs(os.path.dirname(output_path), exist_ok=True)
    doc = SimpleDocTemplate(output_path, pagesize=A4)
    styles = getSampleStyleSheet()
    story = []

    # Title & Metadata
    story.append(Paragraph("Model Training Metrics Report", styles["Title"]))
    story.append(Spacer(1, 12))

    for key, val in metadata.items():
        story.append(Paragraph(f"<b>{key}:</b> {val}", styles["Normal"]))

    story.append(Spacer(1, 20))
    story.append(Paragraph("Performance Statistics", styles["Heading2"]))

    # Statistics Table
    data = [["Metric", "Value"]]
    for m_name, m_val in metrics.items():
        data.append([m_name, f"{m_val:.4f}"])

    table = Table(data, colWidths=[200, 100])
    table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.lightgrey),
                ("GRID", (0, 0), (-1, -1), 1, colors.black),
                ("FONTNAME", (0, 0), (-1, 0), "Helvetica-Bold"),
            ]
        )
    )
    story.append(table)

    doc.build(story)
    print(f"PDF Report saved to: {output_path}")


def precision_recall_at_k(predictions, k=5, threshold=0.6):
    """
    predictions: Surprise predictions
    k: Top-K recommendations
    threshold: rating threshold for relevance
    """
    user_est_true = defaultdict(list)

    # Group predictions by user
    for uid, iid, true_r, est, _ in predictions:
        user_est_true[uid].append((est, true_r))

    precisions = []
    recalls = []

    for uid, user_ratings in user_est_true.items():
        # Sort by estimated rating
        user_ratings.sort(key=lambda x: x[0], reverse=True)

        # Top-K items
        top_k = user_ratings[:k]

        # Relevant items
        relevant_items = [true_r for (_, true_r) in user_ratings if true_r >= threshold]

        # Recommended & relevant
        recommended_relevant = [true_r for (_, true_r) in top_k if true_r >= threshold]

        if len(top_k) > 0:
            precisions.append(len(recommended_relevant) / k)

        if len(relevant_items) > 0:
            recalls.append(len(recommended_relevant) / len(relevant_items))

    return np.mean(precisions), np.mean(recalls)


def preprocess_and_scale(
    df: pd.DataFrame,
) -> Tuple[pd.DataFrame, pd.DataFrame, MinMaxScaler]:
    """
    Implements the full preprocessing:
    - Inf/NaN handling
    - 80/20 Train-Test split
    - MinMaxScaler on interaction_count
    """
    # Clean inf/nan
    df = df.replace([np.inf, -np.inf], np.nan)
    df = df.fillna(df.median(numeric_only=True))

    # Split data
    train_df, test_df = train_test_split(df, test_size=0.2, random_state=42)

    # Scaling interaction_count
    scaler = MinMaxScaler()
    train_df["interaction_count"] = scaler.fit_transform(
        train_df[["interaction_count"]]
    )
    test_df["interaction_count"] = scaler.transform(test_df[["interaction_count"]])

    return train_df, test_df, scaler


def calculate_metrics(model, test_df, k):
    """
    - Converts test data to Surprise testset format
    - Calculates MAE, MSE, and RMSE
    """
    testset = list(
        zip(
            test_df["visitorid"].values,
            test_df["itemid"].values,
            test_df["interaction_count"].values,
        )
    )

    predictions = model.test(testset)
    precision, recall = precision_recall_at_k(predictions, k)
    actuals = test_df["interaction_count"]
    estimates = [pred.est for pred in predictions]

    mae = mean_absolute_error(actuals, estimates)
    mse = mean_squared_error(actuals, estimates)
    rmse = np.sqrt(mse)
    return mae, mse, rmse, predictions, precision, recall


def run_training_pipeline(
    db_path: str,
    execution_date: str,
    experiment_name: str,
    model_tracking_url: str,
    output_pdf_path: str,
):
    """
    The full automated pipeline including GridSearch and MLflow logging.
    """
    mlflow.set_tracking_uri(model_tracking_url)
    mlflow.set_experiment(experiment_name)
    fs_manager = FeatureStoreManager(db_path)

    with mlflow.start_run(run_name=f"SVD_Full_Pipeline_{execution_date}"):
        # Step 1: Load versioned features
        logging.info("Reading features from feature store")
        features = fs_manager.get_features_for_training(execution_date)
        data_version = features.attrs["data_version"]
        logging.info(f"Data version from reature store {data_version}")
        train_df, test_df, scaler = preprocess_and_scale(features)

        reader = Reader(rating_scale=(0, 1))
        tuning_data = Dataset.load_from_df(
            train_df[["visitorid", "itemid", "interaction_count"]], reader
        )

        logging.info(f"Starting Hyperparameter Tuning for {execution_date}...")
        param_grid = {
            "n_factors": [10, 50, 100],
            "n_epochs": [20, 50],
            "lr_all": [0.002, 0.005],
            "reg_all": [0.02, 0.1],
        }
        gs = GridSearchCV(SVD, param_grid, measures=["rmse", "mae"], cv=2, n_jobs=-1)
        gs.fit(tuning_data)

        best_params = gs.best_params["rmse"]
        best_score = gs.best_score["rmse"]

        logging.info("----Training model----")
        trainset = tuning_data.build_full_trainset()
        final_model = SVD(**best_params)
        final_model.fit(trainset)

        logging.info("----Calculating metrics----")
        k = 5
        mae, mse, rmse, preds, precision, recall = calculate_metrics(
            final_model, test_df, k
        )

        # Step 6: Log everything to MLflow
        mlflow.log_params(
            {
                "data_version": data_version,
                "pipeline_run_date": execution_date,
                **best_params,
            }
        )
        metadata = {
            "Run Date": execution_date,
            "Data Version": data_version,
            "Model Type": "SVD",
            "Training Samples": len(train_df),
        }
        report_out_path = f"{output_pdf_path}/model/{execution_date}/model_metrics.pdf"
        generate_training_report(
            report_out_path,
            metadata,
            {
                "RMSE": rmse,
                "MAE": mae,
                "MSE": mse,
                f"Precision@{k}": precision,
                f"Recall@{k}": recall,
            },
        )

        mlflow.log_metrics(
            {
                f"precision_at_{k}": precision,
                f"recall_at_{k}": recall,
                "cv_best_rmse": best_score,
                "test_rmse": rmse,
                "test_mae": mae,
                "test_mse": mse,
            }
        )
        model_name = experiment_name.lower().replace(" ", "_")
        model_info = mlflow.sklearn.log_model(
            sk_model=final_model,
            artifact_path="recommender_model",
            registered_model_name=model_name,
        )

        client = mlflow.tracking.MlflowClient()
        client.set_model_version_tag(
            name=model_name,
            version=model_info.registered_model_version,
            key="execution_date",
            value=execution_date,
        )
        logging.info(
            f"Model saved as version {model_info.registered_model_version} with tag {execution_date}"
        )

        logging.info(
            f"Pipeline Complete. Data Version: {data_version} | Test RMSE: {rmse:.4f}"
        )
