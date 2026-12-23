FROM apache/airflow:3.3.2

# AWS CLI version
ARG AWS_CLI_VERSION=2.35.16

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

# Prepare directory for the isolated dbt environment
RUN mkdir -p /opt/dbt-venv \
    && chown airflow:0 /opt/dbt-venv

# Switch back to the Airflow user
USER airflow

COPY airflow/requirements.txt /tmp/requirements.txt

RUN python -m pip install --no-cache-dir \
    "apache-airflow==3.3.2" \
    -r /tmp/requirements.txt


# Create an isolated Python virtual environment for dbt
RUN /usr/python/bin/python -m venv /opt/dbt-venv

# Copy the locked dbt dependencies
COPY dbt_cdebite/requirements.lock /tmp/dbt-requirements.lock

# Install dbt and its locked dependencies
RUN /opt/dbt-venv/bin/python -m pip install \
    --no-cache-dir \
    --require-hashes \
    -r /tmp/dbt-requirements.lock