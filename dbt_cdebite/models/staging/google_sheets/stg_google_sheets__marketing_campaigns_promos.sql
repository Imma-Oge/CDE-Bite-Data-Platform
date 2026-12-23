WITH source AS (

    SELECT *
    FROM {{ source('google_sheets', 'marketing_campaigns_promos') }}

),

cleaned AS (

    SELECT
        NULLIF(TRIM(campaign_promo_id), '') AS campaign_promo_id,

        NULLIF(UPPER(TRIM(promo_code)), '') AS promo_code,

        TRIM(campaign_name) AS campaign_name,
        INITCAP(TRIM(target_city)) AS target_city,

        INITCAP(REPLACE(TRIM(discount_type), '_', ' '))
            AS discount_type,

        CAST(TRIM(discount_value) AS NUMBER(18, 2))
            AS discount_value,

        CAST(TRIM(min_order_subtotal) AS NUMBER(18, 2))
            AS min_order_subtotal,

        TO_DATE(TRIM(start_date), 'YYYY-MM-DD')
            AS start_date,

        TO_DATE(TRIM(end_date), 'YYYY-MM-DD')
            AS end_date,
        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY campaign_promo_id
        ORDER BY
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated