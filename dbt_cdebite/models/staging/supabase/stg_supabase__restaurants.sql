WITH source AS (

    SELECT *
    FROM {{ source('supabase', 'restaurants') }}

),

cleaned AS (

    SELECT
        TRIM(restaurant_id) AS restaurant_id,

        -- Remove the trailing numeric suffix from restaurant name
        TRIM(
            REGEXP_REPLACE(restaurant_name, '#[0-9]+[[:space:]]*$', '')
        ) AS restaurant_name,

        -- Extract and preserve the numeric suffix
        CAST(
            REGEXP_SUBSTR(
                TRIM(source.restaurant_name),
                '#([0-9]+)$',
                1, 1, 'e', 1
            ) AS INTEGER
        ) AS restaurant_number,

        TRIM(street_address) AS street_address,

        INITCAP(TRIM(city)) AS city,
        INITCAP(TRIM(cuisine_type)) AS cuisine_type,

        CAST(latitude AS FLOAT) AS latitude,
        CAST(longitude AS FLOAT) AS longitude,
        CAST(avg_prep_time_mins AS INTEGER) AS avg_prep_time_mins,
        CAST(is_active AS BOOLEAN) AS is_active,

        CAST(created_at AS TIMESTAMP_NTZ) AS created_at,
        CAST(updated_at AS TIMESTAMP_NTZ) AS updated_at,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    -- Retain the latest observed version of each restaurant
    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY restaurant_id
        ORDER BY
            updated_at DESC NULLS LAST,
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated