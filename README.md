# Recomart Data Pipeline

End-to-end data & ML pipeline for a retail recommender system (“Recomart”).
The goal of this project is to go from **raw clickstream logs** to a **versioned feature store** and **trained recommendation model**, orchestrated with Airflow and tracked with DVC.

---

## 1. Project Overview

This repository implements a data pipeline around a retail / clickstream dataset:

* **Ingestion** of raw events and batch metadata into a local data lake
* **Data quality validation** using Great Expectations
* **Cleaning & pre-processing** (encoding, timestamp normalisation, transaction ID fixes)
* **EDA** with summary plots (top items, categories, user activity, sparsity)
* **Feature engineering** into a **SQLite feature store**
* **Model training** (SVD collaborative filtering) using the feature store
* **Data versioning** with **DVC**
* **Orchestration** with **Apache Airflow** (running via Docker Compose)

This structure is designed to mirror the requirements of a real-world ML data platform assignment.

---

## 2. High-Level Architecture

The pipeline roughly follows these stages:

1. **Raw → Local Data Lake**

   * Download Kaggle clickstream data
   * Store it under `data/local-lake/raw/...`, partitioned by `ingest_date`

2. **Data Quality Validation**

   * Run Great Expectations checks on:

     * `events.csv`
     * `item_properties.csv`
     * `category_tree.csv`
   * Produce a PDF **Data Quality Report** per run

3. **Cleaning & Pre-processing**

   * Copy raw batch files into the `cleaned` zone
   * Clean and enrich `events`:

     * Encode event type (`view`, `addtocart`, `transaction`)
     * Normalise timestamps
     * Standardise `transactionid`
   * Build a **user–item interaction matrix** and compute sparsity metrics

4. **Feature Engineering / Feature Store**

   * Join events with item properties and category tree
   * Aggregate into user, item, and user–item level features
   * Persist features into `feature_store/feature_store.db` (SQLite)
   * Register lineage in `metadata_registry.json`

5. **Model Training**

   * Read features from the feature store
   * Train an SVD-based recommender (Surprise library)
   * Track experiments with MLflow (locally)

6. **Orchestration & Versioning**

   * Use **Airflow** DAG(s) to orchestrate ingestion → validation → cleaning → feature engineering → training
   * Use **DVC** to version:

     * Raw inputs
     * Feature store DB
     * Metadata registry

---

## 3. Repository Structure

```text
recomart_data_pipeline/
├── api/                     # (Optional) API or service code
├── config/                  # Configs / constants (e.g. paths, env)
├── dags/                    # Airflow DAG definitions
├── scripts/                 # Pipeline scripts (cleaning, features, training, DQ)
│   ├── validator.py         # Great Expectations data validation + DQ report
│   ├── preprocessing.py     # Cleaning & interaction matrix / sparsity
│   ├── feature_store.py     # Feature engineering logic
│   ├── feature_store_manager.py  # Orchestrates feature store build + metadata
│   └── train_model.py       # Model training pipeline using feature store
├── data/                    # Local data lake + feature store (DVC-tracked)
│   ├── local-lake/
│   │   ├── raw/             # Raw ingested data (api/batch, partitioned by date)
│   │   └── cleaned/         # Cleaned & preprocessed copies
│   └── feature_store/       # feature_store.db + metadata_registry.json
│   └── model/               # mlflow.db
│   └── reports/             # Reports generated like Data Quality, EDA Plots, Model Performance
├── mlruns/                  # Folder to track the  MLFlow runs
├── dvc.yaml                 # DVC stage definitions (build_features, etc.)
├── dvc.lock                 # Frozen snapshot of a concrete run
├── params.yaml              # Pipeline parameters (e.g., ingest.date)
├── docker-compose.yaml      # Airflow + supporting services
├── Dockerfile               # Custom Airflow image (extra deps)
├── requirements.txt         # Python dependencies
├── .env                     # Local environment settings (not committed)
└── .gitignore / .dvcignore  # Ignore rules for Git & DVC
```

---

## 4. Getting Started

### 4.1 Prerequisites

* **Docker** and **Docker Compose**
* **Python 3.9+** (if you also want to run scripts locally)
* **Kaggle account** to download the clickstream dataset
* (Optional) **DVC** and **MLflow** installed locally

```bash
pip install -r requirements.txt
```

### 4.2 Clone the repository

```bash
git clone https://github.com/gaurang-agarwal/recomart_data_pipeline.git
cd recomart_data_pipeline
```

### 4.3 Prepare data

1. Download the retail / clickstream dataset from Kaggle.
2. Place the files under the local data lake structure, for example:

```text
data/local-lake/raw/
├── api/
│   └── ingest_date=YYYY-MM-DD/
│       └── events.csv
└── batch/
    └── ingest_date=YYYY-MM-DD/
        ├── category_tree.csv
        └── item_properties.csv
```

3. Update `params.yaml` so that `ingest.date` matches the folder name.

---

## 5. Running the Pipeline with Docker & Airflow

### 5.1 Start the stack

```bash
docker-compose up -d
```

This will bring up:

* Airflow webserver & scheduler
* (Optionally) supporting services like a metadata DB / MLflow backend, depending on your compose file.

### 5.2 Open Airflow

Navigate to:

* [http://localhost:8080](http://localhost:8080)

Then:

1. Enable the main DAG (e.g. `recomart_pipeline_dag`).
2. Trigger a manual run.

The DAG should run tasks in roughly this order:

1. **ingest_raw_data** (optional if you copy manually)
2. **run_data_quality_checks**
3. **clean_and_preprocess**
4. **build_feature_store**
5. **train_recommender_model**

You can inspect logs for each task in the Airflow UI.

---

## 6. Data Versioning with DVC

This repo uses **DVC** to track and version the key data artefacts.

Typical commands:

```bash
# Rebuild features for the current ingest.date
dvc repro build_features

# Push data artefacts (raw + feature_store.db + metadata registry) to remote
dvc push

# Recreate data for a historical Git commit
git checkout <commit>
dvc checkout
```

The `dvc.lock` file ties together:

* Raw data versions (MD5 hashes of CSVs)
* Code versions (`scripts/feature_store*.py`)
* Parameters (`ingest.date`)
* Outputs (`feature_store.db`, `metadata_registry.json`)

This gives full reproducibility and lineage across pipeline runs.

---

## 7. Outputs

After a successful pipeline run you should see:

* **Cleaned data**

  * `data/local-lake/cleaned/.../events.csv`
  * Clean copies of `category_tree.csv` and `item_properties.csv`
* **EDA artefacts** (if enabled)

  * Histograms and heatmaps under an `eda/` directory
* **User–item interaction matrix & sparsity metrics**

  * `user_item_interaction_matrix.csv`
  * `sparsity_metrics.txt`
* **Feature store**

  * `data/feature_store/feature_store.db` with `user_item_features` table
* **Metadata registry**

  * `data/feature_store/metadata_registry.json` documenting lineage & feature definitions
* **Model artefacts / logs**

  * MLflow run with hyperparameters & metrics
  * Trained SVD model logged as an artifact

---

## 8. Development Notes

* The code is structured to be **modular**:

  * Reusable functions live in `scripts/`
  * Orchestration logic lives in `dags/`
* Data quality checks and feature definitions are centralised so they can be reused both in Airflow and in offline experiments.
* This repo is intended as a **teaching / assignment project** rather than a fully productionised system, it follows patters data lake zones, DVC, orchestration, and feature store.
