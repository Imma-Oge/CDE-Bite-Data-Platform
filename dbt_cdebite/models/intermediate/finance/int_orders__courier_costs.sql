WITH shifts AS (

    SELECT *
    FROM {{ ref('int_courier_shifts__performance') }}

),

orders AS (

    SELECT
        order_id,
        courier_id,
        order_status,
        delivered_at

    FROM {{ ref('stg_supabase__orders') }}

),

courier_compensation AS (

    SELECT
        courier_id,

        DATE_TRUNC('month', shift_start_ts)::DATE
            AS reporting_month,

        SUM(estimated_base_compensation)
            AS total_base_compensation

    FROM shifts

    GROUP BY
        courier_id,
        reporting_month

),

courier_deliveries AS (

    SELECT
        courier_id,

        DATE_TRUNC('month', delivered_at)::DATE
            AS reporting_month,

        COUNT(*) AS delivered_order_count

    FROM orders

    WHERE order_status = 'Delivered'
        AND delivered_at IS NOT NULL
        AND courier_id IS NOT NULL

    GROUP BY
        courier_id,
        reporting_month

),

cost_allocation AS (

    SELECT
        deliveries.courier_id,
        deliveries.reporting_month,

        compensation.total_base_compensation
            / NULLIF(deliveries.delivered_order_count, 0)
            AS allocated_base_cost_per_order

    FROM courier_deliveries AS deliveries

    LEFT JOIN courier_compensation AS compensation
        ON deliveries.courier_id = compensation.courier_id
        AND deliveries.reporting_month = compensation.reporting_month

),

final AS (

    SELECT
        orders.order_id,

        DATE_TRUNC('month', orders.delivered_at)::DATE
            AS reporting_month,

        orders.order_status = 'Delivered'
            AS is_courier_cost_eligible,

        allocation.allocated_base_cost_per_order IS NOT NULL
            AS has_courier_cost_allocation,

        CASE
            WHEN orders.order_status = 'Delivered'
                THEN ROUND(
                    allocation.allocated_base_cost_per_order,
                    6
                )
            ELSE NULL
        END AS estimated_allocated_courier_base_cost

    FROM orders

    LEFT JOIN cost_allocation AS allocation
        ON orders.courier_id = allocation.courier_id
        AND DATE_TRUNC('month', orders.delivered_at)::DATE
            = allocation.reporting_month
        AND orders.order_status = 'Delivered'

)

SELECT *
FROM final