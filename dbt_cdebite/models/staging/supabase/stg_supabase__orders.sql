WITH source AS (

    SELECT *
    FROM {{ source('supabase', 'orders') }}

),

cleaned AS (

    SELECT
    
        NULLIF(TRIM(order_id), '') AS order_id,
        NULLIF(TRIM(user_id), '') AS user_id,
        NULLIF(TRIM(restaurant_id), '') AS restaurant_id,
        NULLIF(TRIM(courier_id), '') AS courier_id,

        INITCAP(
            REPLACE(TRIM(order_status), '_', ' ')
        ) AS order_status,

        NULLIF(UPPER(TRIM(promo_code)), '') AS promo_code,

        CAST(subtotal_amount AS NUMBER(18, 2)) AS subtotal_amount,
        CAST(delivery_fee AS NUMBER(18, 2)) AS delivery_fee,
        CAST(discount_amount AS NUMBER(18, 2)) AS discount_amount,
        CAST(total_amount AS NUMBER(18, 2)) AS total_amount,

        CAST(delivery_latitude AS FLOAT) AS delivery_latitude,
        CAST(delivery_longitude AS FLOAT) AS delivery_longitude,

        CAST(placed_at AS TIMESTAMP_NTZ) AS placed_at,
        CAST(preparing_at AS TIMESTAMP_NTZ) AS preparing_at,
        CAST(picked_up_at AS TIMESTAMP_NTZ) AS picked_up_at,
        CAST(delivered_at AS TIMESTAMP_NTZ) AS delivered_at,
        CAST(cancelled_at AS TIMESTAMP_NTZ) AS cancelled_at,
        CAST(updated_at AS TIMESTAMP_NTZ) AS updated_at,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY order_id
        ORDER BY
            updated_at DESC NULLS LAST,
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated