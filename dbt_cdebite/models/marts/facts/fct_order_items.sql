WITH order_items AS (

    SELECT *
    FROM {{ ref('stg_supabase__order_items') }}

),

orders AS (

    SELECT
        order_id,
        user_key,
        restaurant_key,
        courier_key,
        promotion_key,
        order_date_key,
        delivery_date_key,
        cancellation_date_key,
        order_status,
        order_city,
        currency,
        is_delivered,
        is_cancelled

    FROM {{ ref('fct_orders') }}

),

final AS (

    SELECT
        -- Fact identifier
        order_items.order_item_id,

        -- Source order identifier
        order_items.order_id,

        -- Conformed dimension foreign keys
        orders.user_key,
        orders.restaurant_key,
        orders.courier_key,
        orders.promotion_key,

        -- Role-playing date dimension keys
        orders.order_date_key,
        orders.delivery_date_key,
        orders.cancellation_date_key,

        -- Item descriptive attributes
        order_items.item_name,
        order_items.item_category,

        -- Order context
        orders.order_status,
        orders.order_city,
        orders.currency,
        orders.is_delivered,
        orders.is_cancelled,

        -- Item creation timestamp
        order_items.created_at,

        CAST(order_items.created_at AS DATE)
            AS item_created_date,

        -- Additive item measures
        1 AS order_item_count,

        order_items.quantity,

        -- Non-additive unit price
        order_items.unit_price,

        -- Additive merchandise value
        order_items.line_total

    FROM order_items

    LEFT JOIN orders
        ON order_items.order_id = orders.order_id

)

SELECT *
FROM final