#This script defines an Airflow DAG for orchestrating Google Sheets ingestion.
# It  generates ingestion tasks for configured datasets and loads full snapshots into S3



from datetime import timedelta

from airflow.sdk import DAG
from pendulum import datetime
from airflow.providers.standard.operators.python import PythonOperator

from include.source_config import (
    GOOGLE_SHEETS_CONN_ID,
    AWS_CONN_ID,
    S3_BUCKET_NAME,
    GOOGLE_SPREADSHEETS
)

from include.pipelines.google_sheets_pipeline import ingest_google_sheet


with DAG(
    dag_id="google_drive-ingestion",
    start_date=datetime(2026, 12, 13),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["ingestion", "google_sheets", "s3"]
) as dag:

    for source in GOOGLE_SPREADSHEETS:

        PythonOperator(
            task_id=f"ingest_{source['source_dataset']}",
            python_callable=ingest_google_sheet,
            op_kwargs={
                **source,
                "conn_id": GOOGLE_SHEETS_CONN_ID,
                "aws_conn_id": AWS_CONN_ID,
                "bucket_name": S3_BUCKET_NAME,
                "object_key": (
                    f"raw/google_sheets/"
                    f"{source['source_dataset']}/data.parquet"
                )
            },
            
        )