WITH orders AS (

    SELECT *
    FROM {{ ref('stg_supabase__orders') }}

),

lifecycle AS (

    SELECT
        order_id,

        -- Time from placement to preparation
        ROUND(
            DATEDIFF('second', placed_at, preparing_at) / 60.0,
            2
        ) AS time_to_preparation_minutes,

        -- Combined preparation and pickup duration
        ROUND(
            DATEDIFF('second', preparing_at, picked_up_at) / 60.0,
            2
        ) AS preparation_to_pickup_minutes,

        -- Delivery travel duration
        ROUND(
            DATEDIFF('second', picked_up_at, delivered_at) / 60.0,
            2
        ) AS pickup_to_delivery_minutes,

        -- End-to-end fulfilment duration
        ROUND(
            DATEDIFF('second', placed_at, delivered_at) / 60.0,
            2
        ) AS total_fulfilment_minutes,

        -- Time elapsed before cancellation
        ROUND(
            DATEDIFF('second', placed_at, cancelled_at) / 60.0,
            2
        ) AS time_to_cancellation_minutes,

        -- Order outcome indicators
        order_status = 'Delivered' AS is_delivered,
        order_status = 'Cancelled' AS is_cancelled

    FROM orders

)

SELECT *
FROM lifecycle