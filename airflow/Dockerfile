# Airflow image for the retail pipeline.
# Official Airflow 3.4.1 + Java 21 for Spark (the base image is Debian trixie, which ships Java 21)
# + the project's own packages in a separate venv,
# so Airflow's pinned dependencies and ours (pyspark, dbt, pyarrow) never clash.
# Built from the repo root: docker compose --profile airflow build
FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-21-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64

# Project venv: tasks run /opt/project-venv/bin/python and /opt/project-venv/bin/dbt.
COPY requirements.txt requirements-dev.txt /tmp/req/
COPY dbt/requirements.txt /tmp/req/dbt/requirements.txt
RUN python -m venv /opt/project-venv \
    && /opt/project-venv/bin/pip install --no-cache-dir --timeout 60 --retries 10 -r /tmp/req/requirements-dev.txt \
    && rm -rf /tmp/req
ENV PYSPARK_PYTHON=/opt/project-venv/bin/python

USER airflow
