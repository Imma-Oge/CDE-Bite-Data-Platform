# This script defines an Airflow DAG for loading Google Sheets data from S3 data-lake into the Snowflake RAW layer.
# By submitting SQL scripts to Snowflake for each spreadsheet dataset, it ensures that the data is ingested into the appropriate tables.



from pendulum import datetime

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


GOOGLE_SHEETS_TABLES = [
    "courier_shifts_incentives",
    "marketing_campaigns_promos",
    "restaurant_commission_contracts",
    "support_refunds_disputes",
]


with DAG(
    dag_id="snowflake_google_sheets_loading",
    description="Load Google Sheets Parquet data from S3 into Snowflake RAW",
    start_date=datetime(2026, 12, 22),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    template_searchpath=["/opt/snowflake/sql"],
    tags=["snowflake", "raw", "loading", "google_sheets"],
) as dag:

    for table in GOOGLE_SHEETS_TABLES:

        SQLExecuteQueryOperator(
            task_id=f"load_google_sheets_{table}",
            conn_id="snowflake_conn",
            sql=f"loading/google_sheets/{table}.sql",
            autocommit=True,
        )