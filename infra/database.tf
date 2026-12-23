# ============================================================
# SNOWFLAKE DATABASE INFRASTRUCTURE
# ============================================================

# ------------------------------------------------------------
# 01. Main data warehouse database
# ------------------------------------------------------------

resource "snowflake_database" "cdebyte" {
  name = "CDEBYTE"

  lifecycle {
    prevent_destroy = true
  }
}


# ------------------------------------------------------------
# 02. Architectural layers and operational control schema
# ------------------------------------------------------------

resource "snowflake_schema" "cdebyte_schemas" {
  for_each = toset([
    "RAW",
    "STAGING",
    "INTERMEDIATE",
    "MARTS",
    "CONTROL"
  ])

  database = snowflake_database.cdebyte.name
  name     = each.value

  lifecycle {
    prevent_destroy = true
  }
}


# ------------------------------------------------------------
# 03. Shared Parquet file format
# Used by all three external S3 stages.
# ------------------------------------------------------------

resource "snowflake_file_format_parquet" "parquet" {
  name        = "PARQUET_FORMAT"
  database    = snowflake_database.cdebyte.name
  schema      = snowflake_schema.cdebyte_schemas["RAW"].name
  compression = "AUTO"
}


# ------------------------------------------------------------
# 04. External S3 stages
# Each stage references its corresponding raw data prefix.
# AWS credentials are supplied through sensitive variables.
# ------------------------------------------------------------

resource "snowflake_stage_external_s3" "raw_stages" {
  for_each = {
    SUPABASE_STAGE      = "raw/supabase/cde_capstone_project/"
    GOOGLE_SHEETS_STAGE = "raw/google_sheets/"
    CLICKSTREAM_STAGE   = "raw/clickstream/"
  }

  name     = each.key
  database = snowflake_database.cdebyte.name
  schema   = snowflake_schema.cdebyte_schemas["RAW"].name

  url = "s3://${aws_s3_bucket.cdebite-oge-datalake.bucket}/${each.value}"

  credentials {
    aws_key_id     = var.stage_aws_access_key_id
    aws_secret_key = var.stage_aws_secret_access_key
  }

  file_format {
    format_name = snowflake_file_format_parquet.parquet.fully_qualified_name
  }

  comment = "External S3 stage for ${each.key}"
}