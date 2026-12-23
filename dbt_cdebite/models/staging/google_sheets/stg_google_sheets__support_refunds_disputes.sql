WITH source AS (

    SELECT *
    FROM {{ source('google_sheets', 'support_refunds_disputes') }}

),

cleaned AS (

    SELECT
    
        NULLIF(TRIM(ticket_id), '') AS ticket_id,


        NULLIF(
            LOWER(LTRIM(TRIM(order_id), '#')),
            ''
        ) AS order_id,


        NULLIF(
            INITCAP(REPLACE(TRIM(reason), '_', ' ')),
            ''
        ) AS reason,

        NULLIF(INITCAP(TRIM(status)), '') AS status,

        CAST(TRIM(refund_amount) AS NUMBER(18, 2))
            AS refund_amount,

        TO_TIMESTAMP_NTZ(TRIM(created_at), 'AUTO')
            AS created_at,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ticket_id
        ORDER BY
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated