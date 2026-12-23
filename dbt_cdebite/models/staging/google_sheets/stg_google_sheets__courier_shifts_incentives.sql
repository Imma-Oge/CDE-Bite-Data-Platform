WITH source AS (

    SELECT *
    FROM {{ source('google_sheets', 'courier_shifts_incentives') }}

),

cleaned AS (

    SELECT
        NULLIF(TRIM(shift_id), '') AS shift_id,
        NULLIF(TRIM(courier_id), '') AS courier_id,

        INITCAP(TRIM(city)) AS city,
        INITCAP(TRIM(vehicle_type)) AS vehicle_type,

        TO_TIMESTAMP_NTZ(TRIM(shift_start_ts), 'AUTO')
            AS shift_start_ts,

        TO_TIMESTAMP_NTZ(TRIM(shift_end_ts), 'AUTO')
            AS shift_end_ts,

        CAST(TRIM(base_hourly_rate) AS NUMBER(18, 2))
            AS base_hourly_rate,

        CAST(TRIM(peak_bonus_per_order) AS NUMBER(18, 2))
            AS peak_bonus_per_order,

        _airbyte_extracted_at,
        _source_filename,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY shift_id
        ORDER BY
            _airbyte_extracted_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC
    ) = 1

)

SELECT *
FROM deduplicated