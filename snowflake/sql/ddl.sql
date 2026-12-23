---this script is used to generate the tables for the Raw layer of the data warehouse. it uses the infer_schema function to automatically detect the schema of the parquet files in the stage and create a table with the same structure in the raw layer.

CREATE TABLE IF NOT EXISTS raw.supabase_orders
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@supabase_stage/orders/',
            FILE_FORMAT => 'parquet_format'
        )
    )
);


REATE TABLE IF NOT EXISTS raw.supabase_couriers
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@supabase_stage/couriers/',
            FILE_FORMAT => 'parquet_format'
        )
    )
);


CREATE TABLE IF NOT EXISTS raw.supabase_order_items
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@supabase_stage/order_items/',
            FILE_FORMAT => 'parquet_format'
        )
    )
);

CREATE TABLE IF NOT EXISTS raw.supabase_payments
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@supabase_stage/payments',
            FILE_FORMAT => 'parquet_format'
        )
    )
);

CREATE TABLE IF NOT EXISTS raw.supabase_restaurants
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@supabase_stage/restaurants',
            FILE_FORMAT => 'parquet_format'
        )
    )
);

CREATE TABLE IF NOT EXISTS raw.supabase_users
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@supabase_stage/users',
            FILE_FORMAT => 'parquet_format'
        )
    )
);

-------------------------------------------------------------

CREATE TABLE IF NOT EXISTS RAW.GOOGLE_SHEETS_COURIER_SHIFTS_INCENTIVES
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@GOOGLE_SHEETS_STAGE/courier_shifts_incentives/Sheet1/',
            FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT'
        )
    )
);


CREATE TABLE IF NOT EXISTS RAW.GOOGLE_SHEETS_MARKETING_CAMPAIGNS_PROMOS
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@GOOGLE_SHEETS_STAGE/marketing_campaigns_promos/Sheet1/',
            FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT'
        )
    )
);


CREATE TABLE IF NOT EXISTS RAW.GOOGLE_SHEETS_RESTAURANT_COMMISSION_CONTRACTS
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@GOOGLE_SHEETS_STAGE/restaurant_commission_contracts/Sheet1/',
            FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT'
        )
    )
);


CREATE TABLE IF NOT EXISTS RAW.GOOGLE_SHEETS_SUPPORT_REFUNDS_DISPUTES
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@GOOGLE_SHEETS_STAGE/support_refunds_disputes/Sheet1/',
            FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT'
        )
    )
);

SHOW TABLES LIKE 'GOOGLE_SHEETS_%'
IN SCHEMA CDEBYTE.RAW;

----------------------------------------------------

CREATE TABLE IF NOT EXISTS RAW.CLICKSTREAM_APP_EVENTS
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@CLICKSTREAM_STAGE/app_events/',
            FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT'
        )
    )
);


CREATE TABLE IF NOT EXISTS RAW.CLICKSTREAM_DRIVER_GPS_PINGS
USING TEMPLATE (
    SELECT ARRAY_AGG(
        OBJECT_CONSTRUCT(*)
    ) WITHIN GROUP (ORDER BY ORDER_ID)
    FROM TABLE(
        INFER_SCHEMA(
            LOCATION => '@CLICKSTREAM_STAGE/driver_gps_pings/',
            FILE_FORMAT => 'CDEBYTE.RAW.PARQUET_FORMAT'
        )
    )
);


SHOW TABLES LIKE 'CLICKSTREAM_%'
IN SCHEMA CDEBYTE.RAW;
