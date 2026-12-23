# This script efines an Airflow DAG for validating Supabase ingestion prerequisites,tests S3 state management, AWS SSM credential retrieval,
# and PostgreSQL database connectivity before ingestion.


from airflow.sdk import DAG
from pendulum import datetime
from airflow.providers.standard.operators.python import PythonOperator
from include.state.s3_state_manager import test_state_manager
from include.credential_management.ssm_credentials import test_ssm_credentials
from include.credential_management.postgres_connection import test_postgres_connection


with DAG(
    dag_id="postgres-ingestion",
    start_date=datetime(2026, 12, 14),
    schedule=None,
    
    tags=["ingestion", "supabase", "postgres"]
) as dag:

    state_manager_test = PythonOperator(
        task_id="test_state_manager",
        python_callable=test_state_manager
    
    )

    # Test SSM credential retrieval and validation
    test_ssm_task = PythonOperator(
        task_id="test_ssm_credentials",
        python_callable=test_ssm_credentials,
        
    )

    # Test PostgreSQL connectivity
    test_postgres_task = PythonOperator(
        task_id="test_postgres_connection",
        python_callable=test_postgres_connection
    )



    