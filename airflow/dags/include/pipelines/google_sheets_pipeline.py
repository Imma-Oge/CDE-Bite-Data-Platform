# Coordinates the end-to-end ingestion of Google Sheets data into S3.
# Integrates extraction, structural validation, metadata enrichment,
# Parquet serialization, and loading into the raw data lake.

import logging

from include.extractors.google_sheets import extract_google_sheet
from include.utils.validation import validate_tabular_data
from include.utils.metadata import enrich_metadata
from include.utils.parquet import serialize_to_parquet
from include.loaders.s3_loader import load_parquet_to_s3

logger = logging.getLogger(__name__)


def ingest_google_sheet(
    conn_id,
    spreadsheet_id,
    sheet_range,
    source_dataset,
    aws_conn_id,
    bucket_name,
    object_key
):
    """
    Executes the end-to-end ingestion pipeline
    for a single Google spreadsheet.
    """

    logger.info(
        "Starting ingestion for dataset: %s",
        source_dataset
    )

    # 1. Extract
    data = extract_google_sheet(
        conn_id=conn_id,
        spreadsheet_id=spreadsheet_id,
        sheet_range=sheet_range
    )

    # 2. Validate
    validate_tabular_data(data)

    # 3. Enrich metadata
    enriched_data = enrich_metadata(
        data=data,
        source_system="google_sheets",
        source_dataset=source_dataset
    )

    # 4. Serialize
    parquet_data = serialize_to_parquet(
        enriched_data
    )

    # 5. Load
    s3_uri = load_parquet_to_s3(
        parquet_data=parquet_data,
        aws_conn_id=aws_conn_id,
        bucket_name=bucket_name,
        object_key=object_key
    )

    logger.info(
        "Ingestion completed for dataset: %s. Destination: %s",
        source_dataset,
        s3_uri
    )

    return s3_uri