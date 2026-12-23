
# Performs structural validation of data extracted from Google Sheets to detect empty datasets, invalid headers, duplicate column names,
# and inconsistent row widths before downstream processing.


import logging
from collections import Counter

logger = logging.getLogger(__name__)


def validate_tabular_data(data):
    """
    Validates the structure of tabular data retrieved from Google Sheets.

    Args:
        data (list of list): The tabular data to validate.
    """

   # Check for empty datasets
    if not data:
        raise ValueError("Extracted dataset is empty")

    headers = data[0]
    rows = data[1:]

    # Check for empty column names
    if not headers or any(not str(col).strip() for col in headers):
        raise ValueError("Empty column names detected")

    # Check for duplicate column names
    if len(headers) != len(set(headers)):
        logger.warning("Duplicate column names detected")

    # Check for missing data records
    if not rows:
        logger.warning("Dataset contains headers but no records")

    # Check row width consistency
    expected_width = len(headers)

    row_widths = Counter(len(row) for row in rows)

    inconsistent_rows = sum(
        1 for row in rows
        if len(row) != expected_width
    )

    if inconsistent_rows:
        raise ValueError(
            f"Expected row width: {expected_width}. "
            f"Inconsistent rows: {inconsistent_rows}. "
            f"Row width distribution: {dict(row_widths)}"
        )

    logger.info(
        "Structural validation completed: %s records, %s columns",
        len(rows),
        expected_width
    )