WITH source AS (

    SELECT *
    FROM {{ source('supabase', 'order_items') }}

),

cleaned AS (

    SELECT
        NULLIF(TRIM(order_item_id), '') AS order_item_id,
        NULLIF(TRIM(order_id), '') AS order_id,

        NULLIF(INITCAP(TRIM(item_name)), '') AS item_name,
        NULLIF(INITCAP(TRIM(item_category)), '') AS item_category,

        CAST(quantity AS INTEGER) AS quantity,
        CAST(unit_price AS NUMBER(18, 2)) AS unit_price,
        CAST(line_total AS NUMBER(18, 2)) AS line_total,

        CAST(created_at AS TIMESTAMP_NTZ) AS created_at,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_item_id
        ORDER BY
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated