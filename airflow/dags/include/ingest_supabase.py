"""
Extract Supabase PostgreSQL records using PyAirbyte
and stream them directly to Amazon S3 as Parquet files.

Incremental state is persisted in DuckDB.
Intermediate business data caching is disabled.
"""

import argparse
import json
import logging
import os
from pathlib import Path

import airbyte as ab
import boto3

from airbyte.caches import DuckDBCache
from airbyte.destinations import get_destination
from airbyte.strategies import WriteStrategy
from airbyte.shared.state_providers import StateProviderBase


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

POSTGRES_IMAGE = (
    "airbyte/source-postgres@sha256:"
    "d3621798d29992319fe959a644be270e81a7d94bbdc41169873f8763236b58e7"
)

S3_IMAGE = (
    "airbyte/destination-s3@sha256:"
    "0fa2dbfb57f8a2f31ea36ac35d348dbe115b632de3642318013f316dff17fd75"
)

SSM_REGION = "eu-central-1"
SSM_PARAMETER = "/production/supabase/database/credentials"

S3_BUCKET = "cdebite-oge-capstone-datalake"
S3_REGION = "us-east-2"

INCREMENTAL_STREAMS = {
    "orders": "updated_at",
    "payments": "updated_at",
    "restaurants": "updated_at",
    "users": "updated_at"
}

FULL_REFRESH_STREAMS = [
    "couriers",
    "order_items"
]

ALL_STREAMS = [
    *INCREMENTAL_STREAMS,
    *FULL_REFRESH_STREAMS
]


# ============================================================
# 03. STATE SERIALIZATION COMPATIBILITY FIX
# ============================================================

def serialize_state_without_nulls(self):
    """
    Workaround for optional null fields rejected by
    PostgreSQL connector 3.8.13 during state validation.

    Tested with PyAirbyte 0.71.3.
    """
    return (
        "["
        + ",".join(
            artifact.model_dump_json(exclude_none=True)
            for artifact in (self._state_message_artifacts or [])
        )
        + "]"
    )


StateProviderBase.to_state_input_file_text = (
    serialize_state_without_nulls
)


# ============================================================
# 04. RETRIEVE SUPABASE CREDENTIALS
# ============================================================

def get_supabase_credentials():

    ssm = boto3.client(
        "ssm",
        region_name=SSM_REGION
    )

    response = ssm.get_parameter(
        Name=SSM_PARAMETER,
        WithDecryption=True
    )

    return json.loads(response["Parameter"]["Value"])


# ============================================================
# 05. CONFIGURE POSTGRESQL SOURCE
# ============================================================

def create_source():

    credentials = get_supabase_credentials()

    source = ab.get_source(
        "source-postgres",
        docker_image=POSTGRES_IMAGE,
        config={
            "host": credentials["host"],
            "port": int(credentials.get("port", 5432)),
            "database": credentials["database_name"],
            "username": credentials["username"],
            "password": credentials["password"],
            "schemas": ["cde_capstone_project"],
            "ssl_mode": {"mode": "require"},
            "tunnel_method": {"tunnel_method": "NO_TUNNEL"},
            "replication_method": {"method": "Standard"}
        }
    )

    for stream, cursor in INCREMENTAL_STREAMS.items():
        source.set_cursor_key(stream, cursor)

    return source


# ============================================================
# 06. CONFIGURE S3 DESTINATION
# ============================================================

def create_destination(target):

    credentials = boto3.Session().get_credentials()

    if credentials is None:
        raise RuntimeError("AWS credentials not found")

    credentials = credentials.get_frozen_credentials()

    if credentials.token:
        raise RuntimeError(
            "Session token authentication has not been validated"
        )

    bucket_path = (
        "raw/supabase"
        if target == "raw"
        else "_pyairbyte_test/refactor/supabase"
    )

    return get_destination(
        "destination-s3",
        docker_image=S3_IMAGE,
        config={
            "access_key_id": credentials.access_key,
            "secret_access_key": credentials.secret_key,
            "s3_bucket_name": S3_BUCKET,
            "s3_bucket_path": bucket_path,
            "s3_bucket_region": S3_REGION,
            "format": {
                "format_type": "Parquet",
                "compression_codec": "SNAPPY"
            }
        }
    )


# ============================================================
# 07. CONFIGURE PERSISTENT INCREMENTAL STATE
# ============================================================

def create_state_cache(target):

    state_dir = (
        Path(os.environ["AIRBYTE_PROJECT_DIR"]).parent
        / "state"
        / target
        / "supabase"
    )

    state_dir.mkdir(parents=True, exist_ok=True)

    return DuckDBCache(
        db_path=str(state_dir / "state.duckdb"),
        cache_dir=state_dir,
        cleanup=False
    )


# ============================================================
# 08. INCREMENTAL INGESTION
# ============================================================

def ingest_incremental(source, destination, streams, target):

    state_cache = create_state_cache(target)

    logger.info(
        "Starting incremental ingestion: %s",
        streams
    )

    destination.write(
        source,
        streams=streams,
        cache=False,
        state_cache=state_cache,
        write_strategy=WriteStrategy.APPEND,
        force_full_refresh=False
    )

    logger.info("Incremental ingestion completed")


# ============================================================
# 09. FULL REFRESH INGESTION
# ============================================================

def ingest_full_refresh(source, destination, streams):

    logger.info(
        "Starting full-refresh ingestion: %s",
        streams
    )

    destination.write(
        source,
        streams=streams,
        cache=False,
        state_cache=False,
        write_strategy=WriteStrategy.APPEND,
        force_full_refresh=True
    )

    logger.info("Full-refresh ingestion completed")


# ============================================================
# 10. MAIN EXECUTION
# ============================================================

def main():

    parser = argparse.ArgumentParser(
        description="Ingest Supabase data into Amazon S3"
    )

    parser.add_argument(
        "--target",
        choices=["test", "raw"],
        default="test"
    )

    parser.add_argument(
        "--streams",
        nargs="+",
        choices=ALL_STREAMS,
        default=ALL_STREAMS
    )

    args = parser.parse_args()

    source = create_source()
    destination = create_destination(args.target)

    incremental = [
        stream for stream in args.streams
        if stream in INCREMENTAL_STREAMS
    ]

    full_refresh = [
        stream for stream in args.streams
        if stream in FULL_REFRESH_STREAMS
    ]

    if incremental:
        ingest_incremental(
            source,
            destination,
            incremental,
            args.target
        )

    if full_refresh:
        ingest_full_refresh(
            source,
            destination,
            full_refresh
        )

    logger.info("Supabase ingestion completed successfully")


if __name__ == "__main__":
    main()