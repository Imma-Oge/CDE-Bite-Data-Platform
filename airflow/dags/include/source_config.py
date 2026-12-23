# Centralizes source and destination configurations for Google Sheets
# and Supabase PostgreSQL ingestion pipelines.
# Defines connection references, ingestion strategies,
# watermark columns, and incremental lookback windows.

# Shared connection configuration
GOOGLE_SHEETS_CONN_ID = "google-sheets-conn"
AWS_CONN_ID = "aws-s3-conn"

# Destination configuration
S3_BUCKET_NAME = "cdebite-oge-capstone-datalake"

# Google Sheets source configuration
GOOGLE_SPREADSHEETS = [
    {
        "source_dataset": "courier_shifts_incentives",
        "spreadsheet_id": "1ieDeAgtFqGvbCjAayphr8RgvYvulB5x-h_WcsGQCeP4",
        "sheet_range": "'Sheet1'"
    },
    {
        "source_dataset": "marketing_campaigns_promos",
        "spreadsheet_id": "1edPV67-dQArABFaoDP5XOJe4-QZLWFvrIx1M89-Sr7g",
        "sheet_range": "'Sheet1'"
    },
    {
        "source_dataset": "restaurant_commission_contracts",
        "spreadsheet_id": "1tfmiSDxm3Brv9tkxK1g2vPc6okTQ92PHWaRjJ3oS8oQ",
        "sheet_range": "'Sheet1'"
    },
    {
        "source_dataset": "support_refunds_disputes",
        "spreadsheet_id": "12FNnO1DAnkviLJemmNevd5tISi51m0spH78lC-IqGuk",
        "sheet_range": "'Sheet1'"
    }
]



# Supabase connection configuration
POSTGRES_SSM_REGION = "eu-central-1"
POSTGRES_SSM_PARAMETER = "/production/supabase/database/credentials"
POSTGRES_PORT = 5432
POSTGRES_SSLMODE = "require"
POSTGRES_SCHEMA = "cde_capstone_project"


# PostgreSQL source configuration
POSTGRES_TABLES = [
    {
        "source_dataset": "orders",
        "source_table": "orders",
        "primary_key": "order_id",
        "ingestion_mode": "incremental",
        "watermark_column": "updated_at",
        "lookback_minutes": 60
    },
    {
        "source_dataset": "payments",
        "source_table": "payments",
        "primary_key": "payment_id",
        "ingestion_mode": "incremental",
        "watermark_column": "updated_at",
        "lookback_minutes": 60
    },
    {
        "source_dataset": "restaurants",
        "source_table": "restaurants",
        "primary_key": "restaurant_id",
        "ingestion_mode": "incremental",
        "watermark_column": "updated_at",
        "lookback_minutes": 60
    },
    {
        "source_dataset": "users",
        "source_table": "users",
        "primary_key": "user_id",
        "ingestion_mode": "incremental",
        "watermark_column": "updated_at",
        "lookback_minutes": 60
    },
    {
        "source_dataset": "order_items",
        "source_table": "order_items",
        "primary_key": "order_item_id",
        "ingestion_mode": "full_snapshot",
        "watermark_column": None,
        "lookback_minutes": None
    },
    {
        "source_dataset": "couriers",
        "source_table": "couriers",
        "primary_key": "courier_id",
        "ingestion_mode": "full_snapshot",
        "watermark_column": None,
        "lookback_minutes": None
    }
]