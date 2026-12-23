WITH source AS (

    SELECT *
    FROM {{ source('google_sheets', 'restaurant_commission_contracts') }}

),

cleaned AS (

    SELECT
        NULLIF(TRIM(contract_id), '') AS contract_id,
        NULLIF(TRIM(restaurant_id), '') AS restaurant_id,

        TRIM(
            REGEXP_REPLACE(
                restaurant_name,
                '#[0-9]+[[:space:]]*$',
                ''
            )
        ) AS restaurant_name,

        CAST(
            REGEXP_SUBSTR(
                TRIM(source.restaurant_name),
                '#([0-9]+)$',
                1,
                1,
                'e',
                1
            ) AS INTEGER
        ) AS restaurant_number,

        CAST(TRIM(commission_pct) AS NUMBER(5, 2))
            AS commission_pct,

        CAST(TRIM(onboarding_fee) AS NUMBER(18, 2))
            AS onboarding_fee,

        TO_DATE(TRIM(effective_from), 'YYYY-MM-DD')
            AS effective_from,

        TO_DATE(TRIM(effective_to), 'YYYY-MM-DD')
            AS effective_to,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY contract_id
        ORDER BY
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated