WITH source AS (

    SELECT *
    FROM {{ source('supabase', 'couriers') }}

),

cleaned AS (

    SELECT
        TRIM(courier_id) AS courier_id,
        TRIM(full_name) AS full_name,

        -- Standardize phone number formatting
        REGEXP_REPLACE(
            REGEXP_REPLACE(
                SPLIT_PART(LOWER(TRIM(phone_number)), 'x', 1),
                '[^0-9+]',
                ''
            ),
            '^00',
            '+'
        ) AS phone_number,

        -- Extract phone extension where available
        NULLIF(
            TRIM(SPLIT_PART(LOWER(source.phone_number), 'x', 2)),
            ''
        ) AS phone_extension,

        INITCAP(TRIM(city)) AS city,
        INITCAP(TRIM(vehicle_type)) AS vehicle_type,

        CAST(created_at AS TIMESTAMP_NTZ) AS created_at,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

dedup AS (

    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY courier_id
        ORDER BY
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM dedup