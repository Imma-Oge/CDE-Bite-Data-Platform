# Establishes a secure connection to the Supabase PostgreSQL database
# using credentials retrieved from AWS SSM Parameter Store.
# Initializes an Airflow PostgresHook and verifies database connectivity.

import json
import logging

from include.credential_management.ssm_credentials import get_ssm_credentials

logger = logging.getLogger(__name__)


def get_postgres_hook(
    aws_conn_id: str,
    region_name: str,
    parameter_name: str,
    port: int = 5432,
    sslmode: str = "require"
):
    """Construct a PostgreSQL hook using credentials from AWS SSM."""

    # Defer Airflow imports until task execution
    from airflow.sdk import Connection
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    # Retrieve PostgreSQL credentials from AWS SSM
    credentials = get_ssm_credentials(
        aws_conn_id=aws_conn_id,
        region_name=region_name,
        parameter_name=parameter_name
    )

    # Define required PostgreSQL credential fields
    required_fields = [
        "username",
        "password",
        "host",
        "database_name"
    ]

    # Check for missing or invalid credentials
    invalid_fields = [
        field for field in required_fields
        if not isinstance(credentials.get(field), str)
        or not credentials[field].strip()
    ]

    # Fail if any required credential field is invalid
    if invalid_fields:
        raise ValueError(
            f"Missing or invalid credential fields: {invalid_fields}"
        )

    # Map SSM credentials to Airflow connection fields
    postgres_connection = Connection(
        conn_id="supabase_postgres",
        conn_type="postgres",
        host=credentials["host"],
        login=credentials["username"],
        password=credentials["password"],
        schema=credentials["database_name"],
        port=port,
        extra=json.dumps({
            "sslmode": sslmode,
            "connect_timeout": 30
        })
    )

    # Initialize PostgresHook with the runtime connection
    postgres_hook = PostgresHook(
        postgres_conn_id="supabase_postgres",
        connection=postgres_connection
    )

    # Confirm successful hook initialization
    logger.info("PostgreSQL hook initialized successfully")

    # Return the configured hook
    return postgres_hook


def test_postgres_connection() -> None:
    """Test PostgreSQL connectivity using credentials from AWS SSM."""

    # Initialize PostgreSQL hook
    postgres_hook = get_postgres_hook(
        aws_conn_id="aws-s3-conn",
        region_name="eu-central-1",
        parameter_name="/production/supabase/database/credentials",
        port=5432,
        sslmode="require"
    )

    # Execute a lightweight connectivity query
    result = postgres_hook.get_first("SELECT 1;")

    # Validate the query result
    if result != (1,):
        raise ValueError("Unexpected PostgreSQL connectivity test result")

    logger.info("PostgreSQL connectivity test passed")