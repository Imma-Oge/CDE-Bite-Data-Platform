WITH gps AS (

    SELECT *
    FROM {{ ref('int_driver_gps__sequenced') }}

    WHERE order_id IS NOT NULL

),

aggregated AS (

    SELECT
        order_id,

        COUNT(DISTINCT courier_id)
            AS gps_courier_count,

        COUNT(*) AS gps_ping_count,

        COUNT(segment_distance_metres)
            AS gps_segment_count,

        MIN(ping_timestamp)
            AS first_gps_ping_at,

        MAX(ping_timestamp)
            AS last_gps_ping_at,

        -- Duration covered by GPS observations
        ROUND(
            DATEDIFF(
                'second',
                MIN(ping_timestamp),
                MAX(ping_timestamp)
            ) / 60.0,
            2
        ) AS gps_tracking_duration_minutes,

        -- Total observed geographical distance
        ROUND(
            SUM(segment_distance_metres) / 1000.0,
            6
        ) AS observed_distance_km,

        -- GPS reporting frequency
        ROUND(
            AVG(elapsed_seconds),
            2
        ) AS average_ping_interval_seconds,

        MAX(elapsed_seconds)
            AS maximum_ping_interval_seconds,

        -- Device-reported speed
        ROUND(
            AVG(speed_kmh),
            2
        ) AS average_reported_speed_kmh,

        MAX(speed_kmh)
            AS maximum_reported_speed_kmh,

        -- Time-weighted speed across observed segments
        ROUND(
            SUM(
                CASE
                    WHEN elapsed_seconds > 0
                    THEN segment_distance_metres
                END
            )
            / NULLIF(
                SUM(
                    CASE
                        WHEN elapsed_seconds > 0
                            AND segment_distance_metres IS NOT NULL
                        THEN elapsed_seconds
                    END
                ),
                0
            ) * 3.6,
            2
        ) AS average_calculated_speed_kmh,

        MAX(calculated_speed_kmh)
            AS maximum_calculated_speed_kmh,

        -- GPS positional accuracy
        ROUND(
            AVG(accuracy_m),
            2
        ) AS average_gps_accuracy_metres,

        -- GPS transmission performance
        ROUND(
            AVG(transmission_latency_seconds),
            2
        ) AS average_transmission_latency_seconds,

        MAX(transmission_latency_seconds)
            AS maximum_transmission_latency_seconds,

        -- Device battery observations
        MIN(battery_pct)
            AS minimum_battery_pct,

        -- Data quality indicators
        COUNT_IF(NOT has_valid_coordinates)
            AS invalid_coordinate_count,

        COUNT_IF(has_negative_latency)
            AS negative_latency_count,

        COUNT_IF(has_zero_elapsed_time)
            AS zero_elapsed_time_count

    FROM gps

    GROUP BY order_id

),

final AS (

    SELECT
        *,

        gps_courier_count > 1
            AS has_multiple_gps_couriers,

        gps_segment_count > 0
            AS has_observed_movement_segments

    FROM aggregated

)

SELECT *
FROM final