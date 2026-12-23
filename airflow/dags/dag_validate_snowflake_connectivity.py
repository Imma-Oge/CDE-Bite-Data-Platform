# This script defines an Airflow DAG for validating Snowflake connectivity,
# external S3 stage access, and Parquet file readability.
# Enforces sequential validation before checking all three data sources.

from datetime import datetime

from airflow.sdk import DAG, task


with DAG(
    dag_id="test_snowflake_connection",
    description="Validate Snowflake connectivity, stage access and Parquet readability",
    start_date=datetime(2026, 12, 22),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["snowflake", "connection_test"],
) as dag:

    # ------------------------------------------------------------
    # 01. Reusable Snowflake hook
    # ------------------------------------------------------------

    def get_snowflake_hook():
        from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

        return SnowflakeHook(
            snowflake_conn_id="snowflake_conn"
        )

    # ------------------------------------------------------------
    # 02. Validate Snowflake authentication and connection
    # ------------------------------------------------------------

    @task
    def validate_connection():
        hook = get_snowflake_hook()

        result = hook.get_first("""
            SELECT
                CURRENT_USER(),
                CURRENT_ROLE(),
                CURRENT_WAREHOUSE(),
                CURRENT_DATABASE(),
                CURRENT_SCHEMA()
        """)

        print(f"Snowflake connection successful: {result}")

    # ------------------------------------------------------------
    # 03. Validate external stage access
    # ------------------------------------------------------------

    @task
    def validate_stage_access():
        hook = get_snowflake_hook()

        stages = [
            "CDEBYTE.RAW.SUPABASE_STAGE",
            "CDEBYTE.RAW.GOOGLE_SHEETS_STAGE",
            "CDEBYTE.RAW.CLICKSTREAM_STAGE",
        ]

        for stage in stages:
            files = hook.get_records(f"LIST @{stage}")

            print(f"Stage: {stage}")
            print(f"Number of files: {len(files)}")

            if not files:
                raise ValueError(f"No files found in {stage}")

            print(f"Sample file: {files[0][0]}")

    # ------------------------------------------------------------
    # 04. Reusable Parquet readability validation task
    # ------------------------------------------------------------

    @task
    def validate_parquet(source: str, path: str):
        hook = get_snowflake_hook()

        query = f"""
            SELECT
                METADATA$FILENAME,
                $1
            FROM @CDEBYTE.RAW.{path}
            (FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT')
            LIMIT 1
        """

        result = hook.get_first(query)

        if not result:
            raise ValueError(
                f"No readable records found for {source}"
            )

        print(f"Source: {source}")
        print(f"File: {result[0]}")
        print("Parquet readability: PASSED")

    # ------------------------------------------------------------
    # 05. Task instantiation
    # ------------------------------------------------------------

    connection = validate_connection()

    stage_access = validate_stage_access()

    supabase = validate_parquet.override(
        task_id="validate_supabase_parquet"
    )(
        source="supabase",
        path="SUPABASE_STAGE/couriers/",
    )

    google_sheets = validate_parquet.override(
        task_id="validate_google_sheets_parquet"
    )(
        source="google_sheets",
        path="GOOGLE_SHEETS_STAGE/courier_shifts_incentives/Sheet1/",
    )

    clickstream = validate_parquet.override(
        task_id="validate_clickstream_parquet"
    )(
        source="clickstream",
        path="CLICKSTREAM_STAGE/app_events/year=2026/month=10/day=01/",
    )

    # ------------------------------------------------------------
    # 06. Task dependencies
    # ------------------------------------------------------------

    connection >> stage_access >> [
        supabase,
        google_sheets,
        clickstream,
    ]