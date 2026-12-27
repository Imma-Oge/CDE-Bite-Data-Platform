#!/usr/bin/env bash

# ============================================================
# CDEBite Data Platform - Docker Image Smoke Tests
# ============================================================
# Purpose:
# Validate the installed tools, Python dependencies, packaged
# project files and Airflow DAG within the custom Docker image.
#
# This script runs inside the Docker container during CI.
# It does not execute the data pipeline or connect to external
# services such as Snowflake, AWS S3 or Supabase.
# ============================================================

# Exit immediately if a command fails, an undefined variable
# is referenced, or any command in a pipeline fails.
set -euo pipefail


# ============================================================
# 1. VALIDATE INSTALLED COMPONENTS
# ============================================================

echo "=== Validating Airflow ==="
airflow version

echo "=== Validating dbt Core and Snowflake adapter ==="
/opt/dbt-venv/bin/dbt --version

echo "=== Validating PyAirbyte ==="
/opt/pyairbyte-venv/bin/python -c '
import airbyte
from importlib.metadata import version
print("PyAirbyte:", version("airbyte"))
'

echo "=== Validating AWS CLI ==="
aws --version

echo "=== Validating Airflow Snowflake provider ==="
python -c '
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from importlib.metadata import version
print("Snowflake provider:", version("apache-airflow-providers-snowflake"))
'


# ============================================================
# 2. VALIDATE PYTHON DEPENDENCY CONSISTENCY
# ============================================================
# Each Python environment is checked independently because
# Airflow, dbt and PyAirbyte use separate dependencies.

echo "=== Checking Airflow dependencies ==="
python -m pip check

echo "=== Checking dbt dependencies ==="
/opt/dbt-venv/bin/python -m pip check

echo "=== Checking PyAirbyte dependencies ==="
uv pip check --python /opt/pyairbyte-venv/bin/python


# ============================================================
# 3. VALIDATE PACKAGED PROJECT FILES
# ============================================================
# Confirm that essential application files and directories
# were successfully copied into the Docker image.

echo "=== Checking Airflow DAG ==="
test -f /opt/airflow/dags/dag_cdebite_pipeline.py

echo "=== Checking ingestion scripts ==="
test -f /opt/airflow/dags/include/ingest_supabase.py
test -f /opt/airflow/dags/include/ingest_google_sheets.py

echo "=== Checking dbt project ==="
test -f /opt/dbt_cdebite/dbt_project.yml
test -d /opt/dbt_cdebite/models

echo "=== Checking Snowflake SQL scripts ==="
test -d /opt/snowflake/sql

echo "All required project paths exist."


# ============================================================
# 4. INITIALIZE TEMPORARY AIRFLOW METADATA DATABASE
# ============================================================
# Use SQLite for isolated testing without connecting to the
# existing PostgreSQL metadata database.
# Disable example DAGs to validate only project DAGs.

export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:////tmp/airflow-ci.db"
export AIRFLOW__CORE__LOAD_EXAMPLES=False

echo "=== Initializing temporary Airflow metadata database ==="
airflow db migrate


# ============================================================
# 5. VALIDATE AIRFLOW DAG PARSING
# ============================================================
# Retrieve DAG import errors in JSON format.
# Fail the smoke test if any import errors are detected.

echo "=== Checking DAG import errors ==="

airflow dags list-import-errors --local --output json \
    > /tmp/dag_import_errors.json

python -c '
import json

with open("/tmp/dag_import_errors.json") as file:
    errors = json.load(file)

if errors:
    raise SystemExit(f"DAG import errors detected: {errors}")

print("No DAG import errors detected.")
'


# ============================================================
# 6. VALIDATE EXPECTED DAG DISCOVERY
# ============================================================
# A successful import error check alone does not guarantee
# that Airflow discovered the expected project DAG.

echo "=== Checking CDEBite DAG discovery ==="

airflow dags list --local --output json \
    > /tmp/discovered_dags.json

python -c '
import json

with open("/tmp/discovered_dags.json") as file:
    dags = json.load(file)

expected_dag = "cdebite_end_to_end_pipeline"

if not any(dag["dag_id"] == expected_dag for dag in dags):
    raise SystemExit(f"Expected DAG not found: {expected_dag}")

print(f"Successfully discovered DAG: {expected_dag}")
'


# ============================================================
# SMOKE TEST COMPLETION
# ============================================================

echo "============================================================"
echo "All CDEBite Docker image smoke tests passed successfully."
echo "============================================================"