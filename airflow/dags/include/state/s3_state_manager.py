# This script manages persistent ingestion state i S3 data-lake to support incremental Supabase PostgreSQL data extraction.
# Stores and retrieves watermark information across pipeline runs
# and provides a test for state persistence and retrieval.


import json
import logging

logger = logging.getLogger(__name__)


def read_state(aws_conn_id, bucket_name, state_key):
    """Retrieves ingestion state from Amazon S3."""

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    hook = S3Hook(aws_conn_id=aws_conn_id)

    if not hook.check_for_key(
        key=state_key,
        bucket_name=bucket_name
    ):
        logger.info("State file does not exist: %s", state_key)
        return None

    state_data = hook.read_key(
        key=state_key,
        bucket_name=bucket_name
    )

    state = json.loads(state_data)

    logger.info("Successfully retrieved state: %s", state_key)

    return state



def write_state(aws_conn_id, bucket_name, state_key, state):
    """Persists ingestion state to Amazon S3."""

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    hook = S3Hook(aws_conn_id=aws_conn_id)

    state_data = json.dumps(state, indent=4)

    hook.load_string(
        string_data=state_data,
        key=state_key,
        bucket_name=bucket_name,
        replace=True
    )

    logger.info("Successfully persisted state: %s", state_key)


def test_state_manager():
    
    aws_conn_id = "aws-s3-conn"
    bucket_name = "cdebite-oge-capstone-datalake"
    state_key = "connectivity_test/state_test.json"

    initial_state = read_state(
    aws_conn_id=aws_conn_id,
    bucket_name=bucket_name,
    state_key=state_key
    )

    logger.info("Initial state: %s", initial_state)

    test_state = {
        "source_table": "test_table",
        "watermark_column": "updated_at",
        "last_watermark": "2026-12-14T10:00:00+00:00"
    }

    write_state(
        aws_conn_id=aws_conn_id,
        bucket_name=bucket_name,
        state_key=state_key,
        state=test_state
    )

    retrieved_state = read_state(
        aws_conn_id=aws_conn_id,
        bucket_name=bucket_name,
        state_key=state_key
    )

    if retrieved_state != test_state:
        raise ValueError("State verification failed")

    logger.info("Retrieved state: %s", retrieved_state)
    logger.info("State manager test passed")