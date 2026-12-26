"""
End-to-end orchestration for the CDE Bite Data Platform.

Includes ingestion, business-data change detection,
conditional processing, Snowflake loading, dbt
transformations and email notifications.
"""

import pendulum

from airflow.sdk import DAG, TaskGroup

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import BranchPythonOperator
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.providers.smtp.notifications.smtp import SmtpNotifier

from airflow.timetables.trigger import CronTriggerTimetable


# ============================================================
# 01. RUNTIME CONFIGURATION
# ============================================================

PYAIRBYTE_PYTHON = "/opt/pyairbyte-venv/bin/python"

INCLUDE_DIR = "/opt/airflow/dags/include"

SNOWFLAKE_CONN_ID = "snowflake_conn"
SNOWFLAKE_SQL_DIR = "/opt/snowflake/sql"

DBT_EXECUTABLE = "/opt/dbt-venv/bin/dbt"
DBT_PROJECT_DIR = "/opt/dbt_cdebite"

SMTP_CONN_ID = "smtp_cdebite"
NOTIFICATION_EMAIL = "immaculateokoro11@gmail.com"

PIPELINE_RUN_ENV = {
    "PIPELINE_RUN_ID": "{{ run_id }}"
}


# ============================================================
# 02. DATASET CONFIGURATION
# ============================================================

SUPABASE_TABLES = [
    "couriers",
    "order_items",
    "orders",
    "payments",
    "restaurants",
    "users",
]

GOOGLE_SHEETS_TABLES = [
    "courier_shifts_incentives",
    "marketing_campaigns_promos",
    "restaurant_commission_contracts",
    "support_refunds_disputes",
]

CLICKSTREAM_TABLES = [
    "app_events",
    "driver_gps_pings",
]


# ============================================================
# 03. FAILURE NOTIFICATION
# ============================================================

failure_notification = SmtpNotifier(
    smtp_conn_id=SMTP_CONN_ID,
    from_email=NOTIFICATION_EMAIL,
    to=NOTIFICATION_EMAIL,
    subject="CDE Bite | Pipeline Task Failed",
    html_content="""
        <h2 style="color: #b91c1c;">Pipeline Execution Failure</h2>

        <p>Hello Immaculate,</p>

        <p>A required task in the CDE Bite Data Platform
        pipeline has failed.</p>

        <ul>
            <li><strong>DAG:</strong> {{ dag.dag_id }}</li>
            <li><strong>Run ID:</strong> {{ run_id }}</li>
            <li><strong>Failed task:</strong> {{ ti.task_id }}</li>
        </ul>

        <p>Dependent downstream tasks will not execute
        unless the failure is resolved.</p>

        <p><a href="{{ ti.log_url }}">View task logs</a></p>

        <hr>
        <p>Automated notification - Apache Airflow</p>
    """
)


# ============================================================
# 04. REUSABLE SNOWFLAKE LOADING GROUP
# ============================================================

def create_loading_group(source, datasets):

    with TaskGroup(
        group_id=f"load_{source}"
    ) as loading_group:

        for dataset in datasets:

            SQLExecuteQueryOperator(
                task_id=f"load_{dataset}",
                conn_id=SNOWFLAKE_CONN_ID,
                sql=f"loading/{source}/{dataset}.sql",
                autocommit=True,
                do_xcom_push=False,
            )

    return loading_group


# ============================================================
# 05. CONDITIONAL BRANCHING
# ============================================================

def choose_processing_path(ti):

    result = ti.xcom_pull(
        task_ids="detect_data_changes"
    )

    if result == "CHANGED":
        return "start_raw_loading"

    if result == "NO_NEW_DATA":
        return "notify_no_new_data"

    raise RuntimeError(
        f"Unexpected change detection result: {result!r}"
    )


# ============================================================
# 06. DAG DEFINITION
# ============================================================

with DAG(
    dag_id="cdebite_end_to_end_pipeline",
    description="Daily end-to-end CDE Bite data pipeline",

    start_date=pendulum.datetime(
        2026, 12, 26,
        tz="Africa/Lagos"
    ),

    schedule=CronTriggerTimetable(
        "0 6 * * *",
        timezone="Africa/Lagos",
        run_immediately=False,
    ),

    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,

    default_args={
        "on_failure_callback": failure_notification,
        "email_on_failure": False,
        "retries": 0,
    },

    template_searchpath=[SNOWFLAKE_SQL_DIR],

    tags=[
        "cdebite",
        "pyairbyte",
        "s3",
        "snowflake",
        "dbt",
        "monitoring",
    ],

) as dag:


    # ========================================================
    # 07. PRE-INGESTION INVENTORY
    # ========================================================

    prepare_inventory = BashOperator(
        task_id="prepare_inventory",
        bash_command=(
            f"{PYAIRBYTE_PYTHON} "
            f"{INCLUDE_DIR}/detect_data_changes.py "
            'prepare --target raw --run-id "$PIPELINE_RUN_ID"'
        ),
        env=PIPELINE_RUN_ENV,
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=False,
    )


    # ========================================================
    # 08. INGESTION
    # ========================================================

    with TaskGroup(group_id="ingestion") as ingestion:

        ingest_supabase = BashOperator(
            task_id="ingest_supabase",
            bash_command=(
                f"{PYAIRBYTE_PYTHON} "
                f"{INCLUDE_DIR}/ingest_supabase.py "
                "--target raw"
            ),
            skip_on_exit_code=None,
            do_xcom_push=False,
        )

        ingest_google_sheets = BashOperator(
            task_id="ingest_google_sheets",
            bash_command=(
                f"{PYAIRBYTE_PYTHON} "
                f"{INCLUDE_DIR}/ingest_google_sheets.py "
                "--target raw"
            ),
            skip_on_exit_code=None,
            do_xcom_push=False,
        )

        ingest_clickstream = BashOperator(
            task_id="ingest_clickstream",
            bash_command=(
                f"bash {INCLUDE_DIR}/ingest_clickstream.sh "
            ),
            skip_on_exit_code=None,
            do_xcom_push=False,
        )


    # ========================================================
    # 09. BUSINESS DATA CHANGE DETECTION
    # ========================================================

    detect_data_changes = BashOperator(
        task_id="detect_data_changes",
        bash_command=(
            f"{PYAIRBYTE_PYTHON} "
            f"{INCLUDE_DIR}/detect_data_changes.py "
            'check --target raw --run-id "$PIPELINE_RUN_ID"'
        ),
        env=PIPELINE_RUN_ENV,
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=True,
        trigger_rule="all_success",
    )

    branch_processing = BranchPythonOperator(
        task_id="branch_processing",
        python_callable=choose_processing_path,
        trigger_rule="all_success",
    )

    start_raw_loading = EmptyOperator(
        task_id="start_raw_loading"
    )


    # ========================================================
    # 10. SNOWFLAKE RAW LOADING
    # ========================================================

    with TaskGroup(
        group_id="snowflake_raw_loading"
    ) as raw_loading:

        load_supabase = create_loading_group(
            "supabase",
            SUPABASE_TABLES,
        )

        load_google_sheets = create_loading_group(
            "google_sheets",
            GOOGLE_SHEETS_TABLES,
        )

        load_clickstream = create_loading_group(
            "clickstream",
            CLICKSTREAM_TABLES,
        )


    # ========================================================
    # 11. DBT TRANSFORMATIONS
    # ========================================================

    with TaskGroup(
        group_id="dbt_transformation"
    ) as dbt_transformation:

        dbt_debug = BashOperator(
            task_id="dbt_debug",
            bash_command=f"{DBT_EXECUTABLE} debug",
            cwd=DBT_PROJECT_DIR,
            skip_on_exit_code=None,
            do_xcom_push=False,
        )

        dbt_build_staging = BashOperator(
            task_id="dbt_build_staging",
            bash_command=(
                f"{DBT_EXECUTABLE} build "
                "--select path:models/staging"
            ),
            cwd=DBT_PROJECT_DIR,
            skip_on_exit_code=None,
            do_xcom_push=False,
        )

        dbt_build_intermediate = BashOperator(
            task_id="dbt_build_intermediate",
            bash_command=(
                f"{DBT_EXECUTABLE} build "
                "--select path:models/intermediate"
            ),
            cwd=DBT_PROJECT_DIR,
            skip_on_exit_code=None,
            do_xcom_push=False,
        )

        dbt_build_marts = BashOperator(
            task_id="dbt_build_marts",
            bash_command=(
                f"{DBT_EXECUTABLE} build "
                "--select path:models/marts"
            ),
            cwd=DBT_PROJECT_DIR,
            skip_on_exit_code=None,
            do_xcom_push=False,
        )

        (
            dbt_debug
            >> dbt_build_staging
            >> dbt_build_intermediate
            >> dbt_build_marts
        )


    # ========================================================
    # 12. COMMIT SUCCESSFUL PROCESSING BASELINE
    # ========================================================

    commit_processing_baseline = BashOperator(
        task_id="commit_processing_baseline",
        bash_command=(
            f"{PYAIRBYTE_PYTHON} "
            f"{INCLUDE_DIR}/detect_data_changes.py "
            'commit --target raw --run-id "$PIPELINE_RUN_ID"'
        ),
        env=PIPELINE_RUN_ENV,
        append_env=True,
        skip_on_exit_code=None,
        do_xcom_push=False,
    )


    # ========================================================
    # 13. SUCCESS NOTIFICATION
    # ========================================================

    notify_success = EmailOperator(
        task_id="notify_success",
        conn_id=SMTP_CONN_ID,
        to=NOTIFICATION_EMAIL,
        subject="CDE Bite | Daily Pipeline Successful",
        html_content="""
            <h2 style="color: #15803d;">
                Pipeline Completed Successfully
            </h2>

            <p>Hello Immaculate,</p>

            <p>The CDE Bite Data Platform has successfully
            completed its end-to-end execution.</p>

            <ul>
                <li>Supabase ingestion: Successful</li>
                <li>Google Sheets ingestion: Successful</li>
                <li>Clickstream ingestion: Successful</li>
                <li>Snowflake RAW loading: Successful</li>
                <li>dbt staging: Successful</li>
                <li>dbt intermediate: Successful</li>
                <li>dbt marts: Successful</li>
                <li>Selected dbt data quality tests: Passed</li>
                <li>Processing baseline: Committed</li>
            </ul>

            <p><strong>Run ID:</strong> {{ run_id }}</p>

            <p>No intervention is required.</p>

            <hr>
            <p>Automated notification - Apache Airflow</p>
        """
    )


    # ========================================================
    # 14. NO NEW DATA NOTIFICATION
    # ========================================================

    notify_no_new_data = EmailOperator(
        task_id="notify_no_new_data",
        conn_id=SMTP_CONN_ID,
        to=NOTIFICATION_EMAIL,
        subject="CDE Bite | No New Data Detected",
        html_content="""
            <h2 style="color: #b45309;">
                No New Data Detected
            </h2>

            <p>Hello Immaculate,</p>

            <p>The daily CDE Bite pipeline successfully
            checked all configured data sources.</p>

            <p>No new or changed business data was
            detected compared with the last successfully
            processed baseline.</p>

            <ul>
                <li>Source ingestion checks: Successful</li>
                <li>Business-data change detection: Unchanged</li>
                <li>Snowflake RAW loading: Skipped</li>
                <li>dbt transformations: Skipped</li>
            </ul>

            <p><strong>Run ID:</strong> {{ run_id }}</p>

            <p>No intervention is required. The pipeline
            will execute at its next scheduled time.</p>

            <hr>
            <p>Automated notification - Apache Airflow</p>
        """
    )


    # ========================================================
    # 15. END-TO-END TASK DEPENDENCIES
    # ========================================================

    (
        prepare_inventory
        >> ingestion
        >> detect_data_changes
        >> branch_processing
    )

    branch_processing >> notify_no_new_data

    (
        branch_processing
        >> start_raw_loading
        >> raw_loading
        >> dbt_transformation
        >> commit_processing_baseline
        >> notify_success
    )