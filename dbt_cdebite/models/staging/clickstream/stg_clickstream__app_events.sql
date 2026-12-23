WITH source AS (

    SELECT *
    FROM {{ source('clickstream', 'app_events') }}

),

cleaned AS (

    SELECT
        -- Business identifiers
        NULLIF(TRIM(event_id), '') AS event_id,
        NULLIF(TRIM(session_id), '') AS session_id,
        NULLIF(TRIM(user_id), '') AS user_id,
        NULLIF(TRIM(order_id), '') AS order_id,
        NULLIF(TRIM(restaurant_id), '') AS restaurant_id,

        NULLIF(
            INITCAP(REPLACE(TRIM(event_name), '_', ' ')),
            ''
        ) AS event_name,

        CAST(event_timestamp AS TIMESTAMP_NTZ)
            AS event_timestamp,

        CAST(ingested_at AS TIMESTAMP_NTZ)
            AS ingested_at,

        NULLIF(UPPER(TRIM(promo_code)), '') AS promo_code,

        NULLIF(INITCAP(TRIM(device_platform)), '')
            AS device_platform,

        NULLIF(TRIM(app_version), '') AS app_version,
        NULLIF(INITCAP(TRIM(city)), '') AS city,

        PARSE_JSON(source.event_properties)
            AS event_properties,

        -- Extract cart value from the parsed JSON object
        CAST(
            GET(
                PARSE_JSON(source.event_properties),
                'cart_value'
            ) AS NUMBER(18, 2)
        ) AS cart_value,

        -- Extract item count from the parsed JSON object
        CAST(
            GET(
                PARSE_JSON(source.event_properties),
                'item_count'
            ) AS INTEGER
        ) AS item_count,

        -- Derive partition date from the source filename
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
        PARTITION BY event_id
        ORDER BY
            ingested_at DESC,
            _warehouse_scan_started_at DESC,
            _source_filename DESC,
            _source_file_row_number DESC
    ) = 1

)

SELECT *
FROM deduplicated