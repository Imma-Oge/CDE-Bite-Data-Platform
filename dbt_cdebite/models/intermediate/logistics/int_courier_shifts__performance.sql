WITH shifts AS (

    SELECT *
    FROM {{ ref('stg_google_sheets__courier_shifts_incentives') }}

),

orders AS (

    SELECT
        order_id,
        courier_id,
        order_status,
        picked_up_at

    FROM {{ ref('stg_supabase__orders') }}

),

shift_metrics AS (

    SELECT
        shift_id,
        courier_id,
        city,
        vehicle_type,
        shift_start_ts,
        shift_end_ts,
        base_hourly_rate,
        peak_bonus_per_order,

        -- Scheduled shift duration
        DATEDIFF(
            'second',
            shift_start_ts,
            shift_end_ts
        ) / 3600.0 AS shift_duration_hours,

        -- Overnight shift indicator
        CAST(shift_end_ts AS DATE)
            > CAST(shift_start_ts AS DATE)
            AS is_overnight_shift

    FROM shifts

),

order_activity AS (

    SELECT
        shifts.shift_id,

        -- Orders picked up during the shift
        COUNT(orders.order_id) AS picked_up_order_count,

        -- Attributed orders subsequently delivered
        COUNT(CASE
            WHEN orders.order_status = 'Delivered' THEN 1
        END) AS delivered_order_count

    FROM shift_metrics AS shifts

    LEFT JOIN orders
        ON shifts.courier_id = orders.courier_id
        AND orders.picked_up_at >= shifts.shift_start_ts
        AND orders.picked_up_at < shifts.shift_end_ts

    GROUP BY shifts.shift_id

),

final AS (

    SELECT
        shifts.shift_id,
        shifts.courier_id,
        shifts.city,
        shifts.vehicle_type,
        shifts.shift_start_ts,
        shifts.shift_end_ts,

        ROUND(shifts.shift_duration_hours, 2)
            AS shift_duration_hours,

        shifts.is_overnight_shift,
        shifts.base_hourly_rate,
        shifts.peak_bonus_per_order,

        -- Estimated scheduled base compensation
        ROUND(
            shifts.shift_duration_hours
            * shifts.base_hourly_rate,
            2
        ) AS estimated_base_compensation,

        activity.picked_up_order_count,
        activity.delivered_order_count,

        -- Courier productivity
        ROUND(
            activity.delivered_order_count
            / NULLIF(shifts.shift_duration_hours, 0),
            2
        ) AS deliveries_per_hour,

        activity.delivered_order_count > 0
            AS has_delivery_activity

    FROM shift_metrics AS shifts

    LEFT JOIN order_activity AS activity
        ON shifts.shift_id = activity.shift_id

)

SELECT *
FROM final