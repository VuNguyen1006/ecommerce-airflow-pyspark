# Airflow runs the Spark driver in client deploy mode. The PySpark version
# therefore deliberately matches the Spark master/worker image in Compose.
ARG AIRFLOW_IMAGE=apache/airflow:2.10.5-python3.11
FROM ${AIRFLOW_IMAGE}

USER root

RUN apt-get update \
    && apt-get install --no-install-recommends -y openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

USER airflow

COPY requirements.txt /requirements.txt

# Reinstalling the pinned Airflow version tells pip to retain the base-image
# dependency set while adding the Spark provider and its Spark client.
RUN pip install --no-cache-dir \
      "apache-airflow==2.10.5" \
      -r /requirements.txt
