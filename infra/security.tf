# ============================================================
# SNOWFLAKE SECURITY AND ACCESS MANAGEMENT
# ============================================================

# ------------------------------------------------------------
# 01. Account roles
# ------------------------------------------------------------

resource "snowflake_account_role" "airflow_loader" {
  name    = "CDE_AIRFLOW_LOADER_ROLE"
  comment = "Role for Airflow data loading and ingestion tracking"
}

resource "snowflake_account_role" "dbt_transformer" {
  name    = "CDE_DBT_TRANSFORMER_ROLE"
  comment = "Role for dbt transformations and data quality tests"
}


# ------------------------------------------------------------
# 02. Role hierarchy
# Grant both custom roles to SYSADMIN.
# ------------------------------------------------------------

resource "snowflake_grant_account_role" "airflow_to_sysadmin" {
  role_name        = snowflake_account_role.airflow_loader.name
  parent_role_name = "SYSADMIN"
}

resource "snowflake_grant_account_role" "dbt_to_sysadmin" {
  role_name        = snowflake_account_role.dbt_transformer.name
  parent_role_name = "SYSADMIN"
}


# ------------------------------------------------------------
# 03. Warehouse access
# Allow Airflow and dbt to use the shared compute warehouse.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "warehouse_usage" {
  for_each = {
    airflow = snowflake_account_role.airflow_loader.name
    dbt     = snowflake_account_role.dbt_transformer.name
  }

  account_role_name = each.value
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "WAREHOUSE"
    object_name = snowflake_warehouse.cdebyte_wh.fully_qualified_name
  }
}


# ------------------------------------------------------------
# 04. Database access
# Allow both roles to access the CDEBYTE database.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "database_usage" {
  for_each = {
    airflow = snowflake_account_role.airflow_loader.name
    dbt     = snowflake_account_role.dbt_transformer.name
  }

  account_role_name = each.value
  privileges        = ["USAGE"]

  on_account_object {
    object_type = "DATABASE"
    object_name = snowflake_database.cdebyte.fully_qualified_name
  }
}


# ------------------------------------------------------------
# 05. Airflow schema access
# Restrict Airflow schema access to RAW and CONTROL.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "airflow_schema_usage" {
  for_each = toset([
    "RAW",
    "CONTROL"
  ])

  account_role_name = snowflake_account_role.airflow_loader.name
  privileges        = ["USAGE"]

  on_schema {
    schema_name = snowflake_schema.cdebyte_schemas[each.value].fully_qualified_name
  }
}


# ------------------------------------------------------------
# 06. dbt source schema access
# Allow dbt to access the RAW schema.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "dbt_raw_schema_usage" {
  account_role_name = snowflake_account_role.dbt_transformer.name
  privileges        = ["USAGE"]

  on_schema {
    schema_name = snowflake_schema.cdebyte_schemas["RAW"].fully_qualified_name
  }
}


# ------------------------------------------------------------
# 07. dbt transformation schema access
# Allow dbt to create tables and views in downstream schemas.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "dbt_transformation_schema_access" {
  for_each = toset([
    "STAGING",
    "INTERMEDIATE",
    "MARTS"
  ])

  account_role_name = snowflake_account_role.dbt_transformer.name

  privileges = [
    "USAGE",
    "CREATE TABLE",
    "CREATE VIEW"
  ]

  on_schema {
    schema_name = snowflake_schema.cdebyte_schemas[each.value].fully_qualified_name
  }
}


# ------------------------------------------------------------
# 08. dbt access to existing RAW tables
# Support environments containing existing RAW tables.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "dbt_existing_raw_tables" {
  account_role_name = snowflake_account_role.dbt_transformer.name
  privileges        = ["SELECT"]

  on_schema_object {
    all {
      object_type_plural = "TABLES"
      in_schema          = snowflake_schema.cdebyte_schemas["RAW"].fully_qualified_name
    }
  }
}


# ------------------------------------------------------------
# 09. dbt access to future RAW tables
# Automatically grant read access to newly created RAW tables.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "dbt_future_raw_tables" {
  account_role_name = snowflake_account_role.dbt_transformer.name
  privileges        = ["SELECT"]

  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = snowflake_schema.cdebyte_schemas["RAW"].fully_qualified_name
    }
  }
}


# ------------------------------------------------------------
# 10. Airflow external stage access
# Reference the S3 stages provisioned in database.tf.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "airflow_stage_usage" {
  for_each = snowflake_stage_external_s3.raw_stages

  account_role_name = snowflake_account_role.airflow_loader.name
  privileges        = ["USAGE"]

  on_schema_object {
    object_type = "STAGE"
    object_name = each.value.fully_qualified_name
  }
}


# ------------------------------------------------------------
# 11. Airflow file format access
# Reference the Parquet file format provisioned in database.tf.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "airflow_file_format_usage" {
  account_role_name = snowflake_account_role.airflow_loader.name
  privileges        = ["USAGE"]

  on_schema_object {
    object_type = "FILE FORMAT"
    object_name = snowflake_file_format_parquet.parquet.fully_qualified_name
  }
}


# ------------------------------------------------------------
# 12. Airflow access to existing RAW tables
# INSERT supports data loading.
# SELECT supports validation and reconciliation.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "airflow_existing_raw_tables" {
  account_role_name = snowflake_account_role.airflow_loader.name
  privileges        = ["INSERT", "SELECT"]

  on_schema_object {
    all {
      object_type_plural = "TABLES"
      in_schema          = snowflake_schema.cdebyte_schemas["RAW"].fully_qualified_name
    }
  }
}


# ------------------------------------------------------------
# 13. Airflow access to future RAW tables
# Automatically grant loading and validation privileges
# when new RAW tables are created.
# ------------------------------------------------------------

resource "snowflake_grant_privileges_to_account_role" "airflow_future_raw_tables" {
  account_role_name = snowflake_account_role.airflow_loader.name
  privileges        = ["INSERT", "SELECT"]

  on_schema_object {
    future {
      object_type_plural = "TABLES"
      in_schema          = snowflake_schema.cdebyte_schemas["RAW"].fully_qualified_name
    }
  }
}


# ------------------------------------------------------------
#14. Snowflake service user public keys
# ------------------------------------------------------------

locals {
  airflow_public_key = trimspace(
    file(pathexpand("~/.snowflake/cdebyte/airflow/cde_airflow_rsa_key.pub"))
  )

  dbt_public_key = trimspace(
    file(pathexpand("~/.snowflake/cdebyte/dbt/cde_dbt_rsa_key.pub"))
  )
}