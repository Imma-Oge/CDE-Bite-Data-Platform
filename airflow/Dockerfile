FROM apache/airflow:3.3.2

# Dependency versions
ARG AWS_CLI_VERSION=2.35.16
ARG PYAIRBYTE_PYTHON_VERSION=3.12.14

# Install system-level dependencies
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        curl \
        unzip \
    && rm -rf /var/lib/apt/lists/*

# Install AWS CLI v2
RUN curl -fsSL \
    "https://awscli.amazonaws.com/awscli-exe-linux-x86_64-${AWS_CLI_VERSION}.zip" \
    -o /tmp/awscliv2.zip \
    && unzip -q /tmp/awscliv2.zip -d /tmp \
    && /tmp/aws/install \
    && rm -rf /tmp/aws /tmp/awscliv2.zip \
    && aws --version

# Prepare directories for isolated Python environments
RUN mkdir -p \
        /opt/dbt-venv \
        /opt/pyairbyte-python \
        /opt/pyairbyte-venv \
    && chown -R airflow:0 \
        /opt/dbt-venv \
        /opt/pyairbyte-python \
        /opt/pyairbyte-venv

# Switch back to the Airflow user
USER airflow

# Install Airflow dependencies
COPY airflow/requirements.txt /tmp/requirements.txt

RUN python -m pip install --no-cache-dir \
    "apache-airflow==3.3.2" \
    -r /tmp/requirements.txt

# ============================================================
# DBT CORE
# ============================================================

# Create an isolated Python virtual environment for dbt
RUN /usr/python/bin/python -m venv /opt/dbt-venv

# Copy the locked dbt dependencies
COPY dbt_cdebite/requirements.lock /tmp/dbt-requirements.lock

# Install dbt and its locked dependencies
RUN /opt/dbt-venv/bin/python -m pip install \
    --no-cache-dir \
    --require-hashes \
    -r /tmp/dbt-requirements.lock

# ============================================================
# PYAIRBYTE
# ============================================================

# Install Python 3.12 and create an isolated PyAirbyte environment
RUN UV_CACHE_DIR=/tmp/pyairbyte-build-cache \
    UV_PYTHON_INSTALL_DIR=/opt/pyairbyte-python \
    uv venv \
    --python ${PYAIRBYTE_PYTHON_VERSION} \
    /opt/pyairbyte-venv

# Copy the locked PyAirbyte dependencies
COPY airflow/requirements-pyairbyte.lock /tmp/pyairbyte-requirements.lock

# Install PyAirbyte and its pinned dependencies
RUN UV_CACHE_DIR=/tmp/pyairbyte-build-cache \
    uv pip install \
    --python /opt/pyairbyte-venv/bin/python \
    -r /tmp/pyairbyte-requirements.lock

# Validate PyAirbyte installation and dependency consistency
RUN UV_CACHE_DIR=/tmp/pyairbyte-build-cache \
    uv pip check --python /opt/pyairbyte-venv/bin/python \
    && /opt/pyairbyte-venv/bin/python --version \
    && /opt/pyairbyte-venv/bin/python -c \
        "import airbyte; from importlib.metadata import version; print('PyAirbyte:', version('airbyte'))" \
    && rm -rf /tmp/pyairbyte-build-cache

# ============================================================
# Package application code
# ============================================================

# Airflow DAGs and ingestion scripts
COPY --chown=airflow:0 airflow/dags/ /opt/airflow/dags/

# dbt project, models, macros and tests
COPY --chown=airflow:0 dbt_cdebite/ /opt/dbt_cdebite/

# Snowflake SQL scripts
COPY --chown=airflow:0 snowflake/ /opt/snowflake/

# Allow the runtime user to write dbt-generated artifacts
RUN chmod -R g=u /opt/dbt_cdebite