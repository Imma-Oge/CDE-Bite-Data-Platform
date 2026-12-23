# Enriches extracted Google Sheets data with ingestion metadata
# to support data lineage, source traceability, and ingestion auditing.
# Assigns a consistent UTC timestamp to every record in the batch.

from datetime import datetime, timezone


def enrich_metadata(data, source_system, source_dataset):
    
    """
    Adds ingestion metadata to extracted tabular data.

    Args:
        data (list of list): Extracted tabular data.
        source_system (str): Originating data system.
        source_dataset (str): Name of the source dataset.

    Returns:
        list of list: Data enriched with ingestion metadata.
    """

    headers = data[0]
    rows = data[1:]

    # Generate a single UTC timestamp for the extraction
    ingested_at = datetime.now(timezone.utc).isoformat()

    # Extend the original headers
    enriched_headers = headers + [
        "_source_system",
        "_source_dataset",
        "_ingested_at"
    ]

    # Append metadata to each record
    enriched_rows = [
        row + [
            source_system,
            source_dataset,
            ingested_at
        ]
        for row in rows
    ]

    return [enriched_headers] + enriched_rows