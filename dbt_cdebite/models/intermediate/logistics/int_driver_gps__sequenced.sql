WITH gps AS (

    SELECT *
    FROM {{ ref('stg_clickstream__driver_gps_pings') }}

),

validated AS (

    SELECT
        *,

        -- Validate geographical coordinates
        COALESCE(
            latitude BETWEEN -90 AND 90
            AND longitude BETWEEN -180 AND 180,
            FALSE
        ) AS has_valid_coordinates,

        -- GPS transmission latency
        DATEDIFF(
            'second',
            ping_timestamp,
            received_at
        ) AS transmission_latency_seconds

    FROM gps

),

sequenced AS (

    SELECT
        *,

        ROW_NUMBER() OVER (
            PARTITION BY courier_id, order_id
            ORDER BY ping_timestamp NULLS LAST, ping_id
        ) AS ping_sequence_number,

        LAG(ping_timestamp) OVER (
            PARTITION BY courier_id, order_id
            ORDER BY ping_timestamp NULLS LAST, ping_id
        ) AS previous_ping_timestamp,

        LAG(latitude) OVER (
            PARTITION BY courier_id, order_id
            ORDER BY ping_timestamp NULLS LAST, ping_id
        ) AS previous_latitude,

        LAG(longitude) OVER (
            PARTITION BY courier_id, order_id
            ORDER BY ping_timestamp NULLS LAST, ping_id
        ) AS previous_longitude,

        LAG(has_valid_coordinates) OVER (
            PARTITION BY courier_id, order_id
            ORDER BY ping_timestamp NULLS LAST, ping_id
        ) AS previous_has_valid_coordinates

    FROM validated

),

movement AS (

    SELECT
        *,

        -- Time between consecutive GPS observations
        CASE
            WHEN order_id IS NOT NULL
                AND courier_id IS NOT NULL
            THEN DATEDIFF(
                'second',
                previous_ping_timestamp,
                ping_timestamp
            )
        END AS elapsed_seconds,

        -- Geographical distance between valid observations
        CASE
            WHEN order_id IS NOT NULL
                AND courier_id IS NOT NULL
                AND ping_timestamp IS NOT NULL
                AND previous_ping_timestamp IS NOT NULL
                AND has_valid_coordinates
                AND previous_has_valid_coordinates
            THEN ST_DISTANCE(
                ST_MAKEPOINT(
                    previous_longitude,
                    previous_latitude
                ),
                ST_MAKEPOINT(
                    longitude,
                    latitude
                )
            )
        END AS segment_distance_metres

    FROM sequenced

),

final AS (

    SELECT
        ping_id,
        courier_id,
        order_id,
        ping_timestamp,
        received_at,
        partition_date,

        latitude,
        longitude,
        speed_kmh,
        heading_deg,
        accuracy_m,
        courier_status,
        battery_pct,

        ping_sequence_number,
        previous_ping_timestamp,
        elapsed_seconds,

        ROUND(segment_distance_metres, 2)
            AS segment_distance_metres,

        -- Speed derived from consecutive GPS observations
        CASE
            WHEN elapsed_seconds > 0
                THEN ROUND(
                    segment_distance_metres
                    / elapsed_seconds * 3.6,
                    2
                )
        END AS calculated_speed_kmh,

        transmission_latency_seconds,
        has_valid_coordinates,

        COALESCE(
            transmission_latency_seconds < 0,
            FALSE
        ) AS has_negative_latency,

        COALESCE(
            elapsed_seconds = 0,
            FALSE
        ) AS has_zero_elapsed_time

    FROM movement

)

SELECT *
FROM final