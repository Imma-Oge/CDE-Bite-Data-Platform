WITH source AS (

    SELECT *
    FROM {{ source('clickstream', 'driver_gps_pings') }}

),

cleaned AS (

    SELECT
        NULLIF(TRIM(ping_id), '') AS ping_id,
        NULLIF(TRIM(courier_id), '') AS courier_id,
        NULLIF(TRIM(order_id), '') AS order_id,

        CAST(ping_timestamp AS TIMESTAMP_NTZ)
            AS ping_timestamp,

        CAST(received_at AS TIMESTAMP_NTZ)
            AS received_at,

        CAST(latitude AS FLOAT) AS latitude,
        CAST(longitude AS FLOAT) AS longitude,

        CAST(speed_kmh AS FLOAT) AS speed_kmh,

        CASE
            WHEN heading_deg = 360 THEN 0
            ELSE CAST(heading_deg AS FLOAT)
        END AS heading_deg,

        CAST(accuracy_m AS FLOAT) AS accuracy_m,

        NULLIF(
            INITCAP(REPLACE(TRIM(courier_status), '_', ' ')),
            ''
        ) AS courier_status,

        CAST(battery_pct AS INTEGER) AS battery_pct,

        TO_DATE(
            REGEXP_SUBSTR(
                _source_filename,
                'year=([0-9]{4})',
                1, 1, 'e', 1
            )
            || '-' ||
            REGEXP_SUBSTR(
                _source_filename,
                'month=([0-9]{2})',
                1, 1, 'e', 1
            )
            || '-' ||
            REGEXP_SUBSTR(
                _source_filename,
                'day=([0-9]{2})',
                1, 1, 'e', 1
            ),
            'YYYY-MM-DD'
        ) AS partition_date,

        -- Source lineage and ingestion metadata
        _source_filename,
        _source_file_row_number,
        _source_file_last_modified,
        _warehouse_scan_started_at

    FROM source

),

deduplicated AS (

    SELECT *
    FROM cleaned

    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY ping_id
        ORDER BY
            received_at ASC NULLS LAST,
            _warehouse_scan_started_at DESC,
            _source_filename DESC,
            _source_file_row_number DESC
    ) = 1

)

SELECT *
FROM deduplicated