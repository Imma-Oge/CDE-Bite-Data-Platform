WITH source AS (

    SELECT *
    FROM {{ source('supabase', 'users') }}

),

cleaned AS (

    SELECT
        TRIM(user_id) AS user_id,
        TRIM(full_name) AS full_name,

        LOWER(TRIM(email)) AS email,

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
        INITCAP(TRIM(account_status)) AS account_status,

        CAST(signup_at AS TIMESTAMP_NTZ) AS signup_at,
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
        PARTITION BY user_id
        ORDER BY
            updated_at DESC NULLS LAST,
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated