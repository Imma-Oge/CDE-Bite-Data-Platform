# ------------------------------------------------------------
# Snowflake service users
# ------------------------------------------------------------

# Airflow:
resource "snowflake_service_user" "airflow" {
  name              = "CDE_AIRFLOW_USER"
  login_name        = "CDE_AIRFLOW_USER"
  comment           = "Service identity for Airflow orchestration and data loading"
  default_role      = snowflake_account_role.airflow_loader.name
  default_warehouse = "CDEBYTE_WH"
  default_namespace = "CDEBYTE.RAW"
  rsa_public_key    = local.airflow_public_key
}

# dbt:
resource "snowflake_service_user" "dbt" {
  name              = "CDE_DBT_USER"
  login_name        = "CDE_DBT_USER"
  comment           = "Service identity for dbt transformations and data quality tests"
  default_role      = snowflake_account_role.dbt_transformer.name
  default_warehouse = "CDEBYTE_WH"
  default_namespace = "CDEBYTE.STAGING"
  rsa_public_key    = local.dbt_public_key
}


# ------------------------------------------------------------
# Service user role assignments
# ------------------------------------------------------------

resource "snowflake_grant_account_role" "airflow_user_role" {
  role_name = snowflake_account_role.airflow_loader.name
  user_name = snowflake_service_user.airflow.name
}

resource "snowflake_grant_account_role" "dbt_user_role" {
  role_name = snowflake_account_role.dbt_transformer.name
  user_name = snowflake_service_user.dbt.name
}