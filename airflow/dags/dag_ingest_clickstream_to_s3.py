# This script defines an Airflow DAG for ingesting clickstream Parquet files from source to the data lake.

# It executes the ingestion Bash script and prevents overlapping DAG runs.

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
import pendulum


with DAG(
    dag_id="ingest_s3_streams",
    description="Ingest clickstream Parquet files from source S3 to the data lake",
    start_date=pendulum.datetime(2026, 12, 15, tz="UTC"),
    schedule=None,
    catchup=False,
    max_active_runs=1
    
) as dag:

    ingest_clickstream = BashOperator(
        task_id="ingest_clickstream",
        bash_command="bash /opt/airflow/dags/include/scripts/ingest_clickstream.sh ",
        skip_on_exit_code=None,
        do_xcom_push=False,
    )