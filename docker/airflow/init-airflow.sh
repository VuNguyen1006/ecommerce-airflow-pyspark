#!/usr/bin/env bash
# Initialise the Airflow metadata schema, one administrator and the Spark
# connection. This script is deliberately safe to rerun after a restart.
set -euo pipefail

: "${AIRFLOW_ADMIN_USERNAME:?AIRFLOW_ADMIN_USERNAME must be set}"
: "${AIRFLOW_ADMIN_PASSWORD:?AIRFLOW_ADMIN_PASSWORD must be set}"
: "${AIRFLOW_ADMIN_EMAIL:?AIRFLOW_ADMIN_EMAIL must be set}"
: "${SPARK_MASTER_HOST:?SPARK_MASTER_HOST must be set}"
: "${SPARK_MASTER_PORT:?SPARK_MASTER_PORT must be set}"

airflow db migrate

if airflow users list --output json | grep -Fq '"username": "'"${AIRFLOW_ADMIN_USERNAME}"'"'; then
  echo "Airflow administrator ${AIRFLOW_ADMIN_USERNAME} already exists."
else
  airflow users create \
    --username "${AIRFLOW_ADMIN_USERNAME}" \
    --password "${AIRFLOW_ADMIN_PASSWORD}" \
    --firstname "Airflow" \
    --lastname "Administrator" \
    --role "Admin" \
    --email "${AIRFLOW_ADMIN_EMAIL}"
fi

if airflow connections get spark_default >/dev/null 2>&1; then
  echo "Airflow connection spark_default already exists."
else
  airflow connections add spark_default \
    --conn-type spark \
    --conn-host "spark://${SPARK_MASTER_HOST}" \
    --conn-port "${SPARK_MASTER_PORT}" \
    --conn-extra '{"deploy-mode":"client","spark-binary":"spark-submit"}'
fi

if airflow connections get fs_default >/dev/null 2>&1; then
  echo "Airflow connection fs_default already exists."
else
  airflow connections add fs_default \
    --conn-type fs \
    --conn-extra '{"path": ""}'
fi

echo "Airflow initialisation completed."
