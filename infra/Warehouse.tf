# ============================================================
# Snowflake compute infrastructure
# ============================================================

# Resource monitor for monthly credit consumption.

resource "snowflake_resource_monitor" "cdebyte" {
  name         = "CDEBYTE_RESOURCE_MONITOR"
  credit_quota = 10
  frequency    = "MONTHLY"

  start_timestamp = "IMMEDIATELY"

  notify_triggers           = [75]
  suspend_trigger           = 90
  suspend_immediate_trigger = 100
}


# Shared compute warehouse for Airflow and dbt.

resource "snowflake_warehouse" "cdebyte_wh" {
  name           = "CDEBYTE_WH"
  warehouse_type = "STANDARD"
  warehouse_size = "X-Small"

  auto_suspend        = 60
  auto_resume         = true
  initially_suspended = true

  resource_monitor = snowflake_resource_monitor.cdebyte.name

  lifecycle {
    prevent_destroy = true
  }
}