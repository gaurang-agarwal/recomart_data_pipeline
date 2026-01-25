import mlflow.sklearn
import pandas as pd
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from typing import List
import sys
import os
from datetime import date

sys.path.append("/opt")
from scripts.feature_store_manager import FeatureStoreManager

MLFLOW_TRACKING_URI = "sqlite:////opt/data/model/mlflow.db"
mlflow.set_tracking_uri(MLFLOW_TRACKING_URI)

app = FastAPI(title="Recomart SVD Prediction API")


# Global variables for model and product list
model = None
product_catalog = []


@app.on_event("startup")
def load_resources():
    global model, product_catalog

    contents = os.listdir("/opt/data/model")
    print("Contents of specific directory:", contents)
    # 1. Load the Model
    model = mlflow.sklearn.load_model("models:/retail_recommender_system/latest")

    # 2. Query the Feature Store for the Product Catalog
    # Use the same DB path your Airflow pipeline uses
    fs_manager = FeatureStoreManager("/opt/data/feature_store/feature_store.db")

    # Fetch the latest available features
    # This ensures we only recommend items the model actually knows about
    today = date.today().isoformat()
    df_features = fs_manager.get_features_for_training(reference_date=today)
    product_catalog = df_features["itemid"].unique().tolist()
    print(f"Loaded {len(product_catalog)} unique items from Feature Store.")


@app.get("/health")
def health_check():
    return {"status": "healthy", "model_loaded": model is not None}


@app.get("/recommend/{visitorid}")
def get_top_recommendations(visitorid: int, top_n: int = 5):
    if model is None:
        raise HTTPException(status_code=503, detail="Model not ready")

    predictions = []

    # Predict scores for ALL items in the catalog
    for itemid in product_catalog:
        pred = model.predict(visitorid, itemid)
        predictions.append((itemid, pred.est))
    # Sort by estimated score in descending order
    predictions.sort(key=lambda x: x[1], reverse=True)

    # Return top N results
    top_items = predictions[:top_n]

    return {
        "visitorid": visitorid,
        "recommendations": [
            {"itemid": item, "score": round(score, 4)} for item, score in top_items
        ],
    }


@app.post("/predict")
def predict(request):
    if model is None:
        raise HTTPException(status_code=503, detail="Model not loaded")

    # Surprise model.predict expects (uid, iid)
    # The 'est' field contains the predicted interaction score [0, 1]
    prediction = model.predict(str(request.visitorid), str(request.itemid))

    return {
        "visitorid": request.visitorid,
        "itemid": request.itemid,
        "estimated_interaction": round(prediction.est, 4),
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=3000)
