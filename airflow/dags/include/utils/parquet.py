# Serializes data extracted from Google Sheets into Parquet format.
# Preserves source columns as strings and applies Snappy compression
# before uploading the serialized data to the S3 raw layer.

import logging

import logging

logger = logging.getLogger(__name__)


def serialize_to_parquet(data):
    """
    Serializes tabular data into Parquet format.

    Args:
        data (list of list): Tabular data containing
        headers and records.

    Returns:
        bytes: Serialized Parquet data.
    """

    import pyarrow as pa
    import pyarrow.parquet as pq

    headers = data[0]
    rows = data[1:]

    if len(headers) != len(set(headers)):
        raise ValueError(
            "Cannot safely serialize duplicate column names"
        )

    # Define the schema using string data types
    schema = pa.schema([
        (header, pa.string())
        for header in headers
    ])

    # Convert rows into dictionaries
    records = [
        dict(zip(headers, row))
        for row in rows
    ]

    # Create a PyArrow table
    table = pa.Table.from_pylist(
        records,
        schema=schema
    )

    # Create an in-memory buffer
    buffer = pa.BufferOutputStream()

    # Serialize the table into Parquet
    pq.write_table(
        table,
        buffer,
        compression="snappy"
    )

    parquet_data = buffer.getvalue().to_pybytes()

    logger.info(
        "Parquet serialization completed: %s records, %s bytes",
        table.num_rows,
        len(parquet_data)
    )

    return parquet_data