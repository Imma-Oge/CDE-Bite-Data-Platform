# Retrieves and deserializes credentials from AWS SSM Parameter Store
# using Airflow's SsmHook, avoiding hardcoded secrets.
# Includes a validation test for Supabase PostgreSQL credentials.

import json
import logging

logger = logging.getLogger(__name__)


def get_ssm_credentials(
    aws_conn_id: str,
    region_name: str,
    parameter_name: str
) -> dict:
    """Retrieve and deserialize JSON credentials from AWS SSM."""

    # Defer provider import until task execution
    from airflow.providers.amazon.aws.hooks.ssm import SsmHook

    # Initialize SSM hook using Airflow AWS connection
    ssm_hook = SsmHook(
        aws_conn_id=aws_conn_id,
        region_name=region_name
    )

    # Retrieve the parameter value as a JSON string
    credential_data = ssm_hook.get_parameter_value(
        parameter=parameter_name
    )

    # Deserialize JSON string into a Python object
    credentials = json.loads(credential_data)

    # Ensure the deserialized credentials are a dictionary
    if not isinstance(credentials, dict):
        raise ValueError(
            "SSM parameter must contain a JSON object"
        )

    # Log successful retrieval without exposing credentials
    logger.info(
        "Successfully retrieved credentials from SSM parameter: %s",
        parameter_name
    )

    # Return credentials to the calling function
    return credentials


def test_ssm_credentials() -> None:
    """Test SSM credential retrieval and validation."""

    # Retrieve Supabase credentials from AWS SSM
    credentials = get_ssm_credentials(
        aws_conn_id="aws-s3-conn",
        region_name="eu-central-1",
        parameter_name="/production/supabase/database/credentials"
    )

    # Define required PostgreSQL credential fields
    required_fields = [
        "username",
        "password",
        "host",
        "database_name"
    ]

    # Identify missing or invalid credential fields
    invalid_fields = [
        field for field in required_fields
        if not isinstance(credentials.get(field), str)
        or not credentials[field].strip()
    ]

    # Fail the task if any required field is invalid
    if invalid_fields:
        raise ValueError(
            f"Missing or invalid credential fields: {invalid_fields}"
        )

    # Log successful validation without exposing credentials
    logger.info("PostgreSQL credential validation passed")
    logger.info("SSM credential retrieval test passed")