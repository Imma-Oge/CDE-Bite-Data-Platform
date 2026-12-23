# Extracts tabular data from Google Sheets using Airflow's GSheetsHook.
# Authenticates through a configured Google Cloud connection and
# returns the specified worksheet range for downstream processing.

import logging

logger = logging.getLogger(__name__)


def extract_google_sheet(conn_id, spreadsheet_id, sheet_range):

    from airflow.providers.google.suite.hooks.sheets import GSheetsHook

    # Retrieve credentials from the Airflow connection
    hook = GSheetsHook(
        gcp_conn_id=conn_id
    )

    # Retrieve the entire worksheet
    data = hook.get_values(
        spreadsheet_id=spreadsheet_id,
        range_=sheet_range
    )

    logger.info("Successfully retrieved %s rows", len(data))

    return data