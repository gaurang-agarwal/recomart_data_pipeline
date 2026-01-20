# Start from your preferred version
FROM apache/airflow:3.1.5

USER root

# Install the C compiler and Python development headers
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    gcc \
    python3-dev && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

USER airflow

# Pre-install heavy ML requirements
RUN pip install --no-cache-dir \
    scikit-surprise \
    scikit-learn \
    mlflow==3.8.1 \
    reportlab \
    ydata-profiling