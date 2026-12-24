WITH shifts AS (

    SELECT *
    FROM {{ ref('int_courier_shifts__performance') }}

),

couriers AS (

    SELECT
        courier_id,
        courier_key

    FROM {{ ref('dim_couriers') }}

),

dates AS (

    SELECT
        date_key,
        full_date

    FROM {{ ref('dim_date') }}

),

final AS (

    SELECT
        -- Fact identifier
        shifts.shift_id,

        -- Source business identifier
        shifts.courier_id,

        -- Conformed dimension foreign key
        couriers.courier_key,

        -- Role-playing date dimension keys
        start_dates.date_key
            AS shift_start_date_key,

        end_dates.date_key
            AS shift_end_date_key,

        -- Historical shift context
        shifts.city,
        shifts.vehicle_type,

        -- Shift timestamps
        shifts.shift_start_ts,
        shifts.shift_end_ts,

        CAST(shifts.shift_start_ts AS DATE)
            AS shift_start_date,

        CAST(shifts.shift_end_ts AS DATE)
            AS shift_end_date,

        DATE_TRUNC(
            'month',
            shifts.shift_start_ts
        )::DATE AS shift_reporting_month,

        -- Additive shift count
        1 AS shift_count,

        -- Scheduled working hours
        shifts.shift_duration_hours,
        shifts.is_overnight_shift,

        -- Additive overnight shift count
        CASE
            WHEN shifts.is_overnight_shift
                THEN 1
            ELSE 0
        END AS overnight_shift_count,

        -- Compensation configuration
        shifts.base_hourly_rate,
        shifts.peak_bonus_per_order,

        -- Estimated scheduled compensation
        shifts.estimated_base_compensation,

        -- Observed order activity
        shifts.picked_up_order_count,
        shifts.delivered_order_count,

        -- Productivity metrics
        shifts.deliveries_per_hour,
        shifts.has_delivery_activity,

        -- Observed activity indicators
        shifts.picked_up_order_count > 0
            AS has_pickup_activity,

        shifts.picked_up_order_count = 0
            AS has_no_observed_pickups

    FROM shifts

    LEFT JOIN couriers
        ON shifts.courier_id = couriers.courier_id

    LEFT JOIN dates AS start_dates
        ON CAST(shifts.shift_start_ts AS DATE)
            = start_dates.full_date

    LEFT JOIN dates AS end_dates
        ON CAST(shifts.shift_end_ts AS DATE)
            = end_dates.full_date

)

SELECT *
FROM final