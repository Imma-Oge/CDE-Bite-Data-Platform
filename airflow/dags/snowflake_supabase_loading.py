from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator


SUPABASE_TABLES = [
    "couriers",
    "order_items",
    "orders",
    "payments",
    "restaurants",
    "users",
]


with DAG(
    dag_id="snowflake_supabase_loading",
    description="Load Supabase Parquet data from S3 into Snowflake RAW schema",
    start_date=datetime(2026, 12, 22),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    template_searchpath=["/opt/snowflake/sql"],
    tags=["snowflake", "raw", "loading"],
) as dag:

    for table in SUPABASE_TABLES:

        SQLExecuteQueryOperator(
            task_id=f"load_supabase_{table}",
            conn_id="snowflake_conn",
            sql=f"loading/supabase/{table}.sql",
            autocommit=True,
        )