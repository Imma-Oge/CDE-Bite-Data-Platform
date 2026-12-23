WITH source AS (

    SELECT *
    FROM {{ source('supabase', 'payments') }}

),

cleaned AS (

    SELECT
    
        NULLIF(TRIM(payment_id), '') AS payment_id,
        NULLIF(TRIM(order_id), '') AS order_id,
        NULLIF(TRIM(provider_txn_ref), '') AS provider_txn_ref,

    
        INITCAP(REPLACE(TRIM(payment_method), '_', ' '))
            AS payment_method,
        INITCAP(TRIM(payment_status)) AS payment_status,
        UPPER(TRIM(currency)) AS currency,

        
        CAST(amount AS NUMBER(18, 2)) AS amount,
        CAST(attempt_number AS INTEGER) AS attempt_number,

    
        CAST(created_at AS TIMESTAMP_NTZ) AS created_at,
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
        PARTITION BY payment_id
        ORDER BY
            updated_at DESC NULLS LAST,
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated