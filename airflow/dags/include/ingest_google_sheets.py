"""
Extract Google Sheets records using PyAirbyte and stream
them directly to Amazon S3 as Parquet files.

Uses full-refresh extraction without persistent incremental
state or intermediate business data caching.
"""

import argparse
import logging

from pathlib import Path

import airbyte as ab
import boto3

from airbyte.destinations import get_destination
from airbyte.strategies import WriteStrategy

from source_config import (
    GOOGLE_SPREADSHEETS,
    S3_BUCKET_NAME
)


# ============================================================
# 01. LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger(__name__)


# ============================================================
# 02. CONFIGURATION
# ============================================================

GOOGLE_SHEETS_IMAGE = (
    "airbyte/source-google-sheets@sha256:"
    "d91c076516abcfff09504f5d45aa797570caeff2c9fafe9c7b18df3380875749"
)

S3_IMAGE = (
    "airbyte/destination-s3@sha256:"
    "0fa2dbfb57f8a2f31ea36ac35d348dbe115b632de3642318013f316dff17fd75"
)

S3_REGION = "us-east-2"

GOOGLE_CREDENTIALS_PATH = Path(
    "/opt/pyairbyte-secrets/google_service_account.json"
)

ALL_DATASETS = [
    config["source_dataset"]
    for config in GOOGLE_SPREADSHEETS
]


# ============================================================
# 03. RETRIEVE GOOGLE SERVICE ACCOUNT CREDENTIALS
# ============================================================

def get_google_credentials():

    return GOOGLE_CREDENTIALS_PATH.read_text(
        encoding="utf-8"
    )


# ============================================================
# 04. CONFIGURE GOOGLE SHEETS SOURCE
# ============================================================

def create_source(spreadsheet_config, credentials):

    return ab.get_source(
        "source-google-sheets",
        docker_image=GOOGLE_SHEETS_IMAGE,
        config={
            "spreadsheet_id": spreadsheet_config["spreadsheet_id"],
            "credentials": {
                "auth_type": "Service",
                "service_account_info": credentials
            }
        }
    )


# ============================================================
# 05. CONFIGURE S3 DESTINATION
# ============================================================

def create_destination(dataset, target):

    credentials = boto3.Session().get_credentials()

    if credentials is None:
        raise RuntimeError("AWS credentials not found")

    credentials = credentials.get_frozen_credentials()

    if credentials.token:
        raise RuntimeError(
            "Session token authentication has not been validated"
        )

    base_prefix = (
        "raw/google_sheets"
        if target == "raw"
        else "_pyairbyte_test/refactor/google_sheets"
    )

    bucket_path = f"{base_prefix}/{dataset}"

    return get_destination(
        "destination-s3",
        docker_image=S3_IMAGE,
        config={
            "access_key_id": credentials.access_key,
            "secret_access_key": credentials.secret_key,
            "s3_bucket_name": S3_BUCKET_NAME,
            "s3_bucket_path": bucket_path,
            "s3_bucket_region": S3_REGION,
            "format": {
                "format_type": "Parquet",
                "compression_codec": "SNAPPY"
            }
        }
    )


# ============================================================
# 06. FULL-REFRESH INGESTION
# ============================================================

def ingest_spreadsheet(config, credentials, target):

    dataset = config["source_dataset"]

    # Convert the configured sheet range to a stream name.
    stream = config["sheet_range"].strip("'")

    logger.info(
        "Starting Google Sheets ingestion: %s",
        dataset
    )

    source = create_source(config, credentials)

    destination = create_destination(dataset, target)

    destination.write(
        source,
        streams=[stream],
        cache=False,
        state_cache=False,
        write_strategy=WriteStrategy.APPEND,
        force_full_refresh=True
    )

    logger.info(
        "Google Sheets ingestion completed: %s",
        dataset
    )


# ============================================================
# 07. MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Ingest Google Sheets data into Amazon S3"
    )

    parser.add_argument(
        "--target",
        choices=["test", "raw"],
        default="test"
    )

    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=ALL_DATASETS,
        default=ALL_DATASETS
    )

    args = parser.parse_args()

    credentials = get_google_credentials()

    for config in GOOGLE_SPREADSHEETS:

        if config["source_dataset"] in args.datasets:

            ingest_spreadsheet(
                config,
                credentials,
                args.target
            )

    logger.info(
        "Google Sheets ingestion completed successfully"
    )


if __name__ == "__main__":
    main()