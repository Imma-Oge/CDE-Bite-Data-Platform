# Defines an Airflow DAG for loading clickstream data from s3 data-lake into Snowflake RAW layer
# By submitting SQL scripts to Snowflake for each clickstream dataset, it ensures that the data is ingested into the appropriate tables.



from pendulum import datetime

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


CLICKSTREAM_TABLES = [
    "app_events",
    "driver_gps_pings",
]


with DAG(
    dag_id="snowflake_clickstream_loading",
    description="Load Clickstream Parquet data from S3 into Snowflake RAW",
    start_date=datetime(2026, 12, 22),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    template_searchpath=["/opt/snowflake/sql"],
    tags=["snowflake", "raw", "loading", "clickstream"],
) as dag:

    for table in CLICKSTREAM_TABLES:

        SQLExecuteQueryOperator(
            task_id=f"load_clickstream_{table}",
            conn_id="snowflake_conn",
            sql=f"loading/clickstream/{table}.sql",
            autocommit=True,
        )