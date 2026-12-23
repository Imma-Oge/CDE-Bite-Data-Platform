# Loads serialized Google Sheets data into the S3 raw layer
# as Parquet files using Airflow's S3Hook.
# Also provides a reusable S3 connectivity test.

import logging

logger = logging.getLogger(__name__)


def test_s3_connection():

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    # Initialize the S3 hook
    hook = S3Hook(
        aws_conn_id="aws-s3-conn"
    )

    bucket_name = "cdebite-oge-capstone-datalake"
    object_key = "connectivity_test/airflow_test.txt"

    # Upload a test object
    hook.load_string(
        string_data="Airflow S3 connectivity test",
        key=object_key,
        bucket_name=bucket_name,
        replace=True
    )

    logger.info("Successfully uploaded test object to S3")

    # Verify that the uploaded object exists
    if not hook.check_for_key(
        key=object_key,
        bucket_name=bucket_name
    ):
        raise RuntimeError("S3 object verification failed")

    logger.info(
        "Successfully verified object: s3://%s/%s",
        bucket_name,
        object_key
    )


def load_parquet_to_s3(
    parquet_data,
    aws_conn_id,
    bucket_name,
    object_key
):
    """
    Uploads serialized Parquet data to Amazon S3.

    Args:
        parquet_data (bytes): Serialized Parquet data.
        aws_conn_id (str): Airflow AWS connection ID.
        bucket_name (str): Destination S3 bucket.
        object_key (str): Destination S3 object key.

    Returns:
        str: S3 URI of the uploaded object.
    """

    from airflow.providers.amazon.aws.hooks.s3 import S3Hook

    # Initialize the S3 hook
    hook = S3Hook(
        aws_conn_id=aws_conn_id
    )

    # Upload Parquet bytes directly to S3
    hook.load_bytes(
        bytes_data=parquet_data,
        key=object_key,
        bucket_name=bucket_name,
        replace=True
    )

    s3_uri = f"s3://{bucket_name}/{object_key}"

    logger.info(
        "Successfully uploaded Parquet file: %s",
        s3_uri
    )

    return s3_uri