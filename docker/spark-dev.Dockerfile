# Development / test image for the PySpark pipeline: Python 3.12 + Java 17.
# Build:  docker build -f docker/spark-dev.Dockerfile -t trafficflow-spark-dev .
# Tests:  docker run --rm -v "$PWD:/app" trafficflow-spark-dev pytest -q
# Run:    docker run --rm -v "$PWD:/app" trafficflow-spark-dev python src/01_eda_preparation.py
FROM python:3.12-slim-bookworm

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    PYTHONUNBUFFERED=1 \
    PYTHONUTF8=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app
COPY requirements.txt requirements-dev.txt ./
RUN pip install -r requirements-dev.txt
